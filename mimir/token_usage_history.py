"""Per-day token usage rollup for the ops dashboard.

Reads ``logs/turns.jsonl`` and aggregates each turn's ``usage`` dict
into daily totals so /ops can render a volume trend chart. Useful for
**all** deployments — subscription-quota deployments get the
utilization-% view from ``usage_history.py``, but a token-volume view
is the only relevant Usage chart for API-mode (pay-per-token)
deployments that don't have quota windows.

Output schema is a list of per-day buckets:

.. code-block:: python

    [
        {
            "date": "2026-05-23",
            "input_tokens": 250,
            "cache_creation_input_tokens": 16529,
            "cache_read_input_tokens": 313683,
            "output_tokens": 1981,
            "total_cost_usd": 0.42,   # None on subscription / non-API routes
            "turn_count": 12,
        },
        ...
    ]

Date keys are ISO calendar dates (UTC). Buckets are emitted in
chronological order (oldest first) so the chart x-axis flows
left-to-right naturally.

Anthropic-shaped usage fields (``input_tokens`` / ``output_tokens`` /
``cache_creation_input_tokens`` / ``cache_read_input_tokens``) are the
only ones aggregated. Other providers (OpenAI's ``prompt_tokens`` /
``completion_tokens``) would need separate handling; not implemented
because both production deployments (Anthropic Max + Minimax via
anthropic-compat) emit Anthropic-shaped usage.

The full Ops dashboard passes already-loaded turn records. The Usage endpoint
uses ``TokenUsageLog`` to reuse the small per-turn projection across requests.
"""

from __future__ import annotations

import json
from collections import OrderedDict, defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
from threading import Lock
from typing import Any, Iterable

from ._jsonl_tail import _tail_lines


_TOKEN_FIELDS = (
    "input_tokens",
    "cache_creation_input_tokens",
    "cache_read_input_tokens",
    "output_tokens",
)
# The largest supported turn log has 50,000 records plus 10% trim hysteresis.
_MAX_CACHED_TURNS = 60_000


@dataclass(frozen=True, slots=True)
class _TurnUsage:
    ts: datetime
    tokens: tuple[int | float, ...]
    cost: int | float | None


def _parse_ts(text: Any) -> datetime | None:
    """Parse an ISO timestamp; tolerate the ``Z`` suffix."""
    if not isinstance(text, str):
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None


def _number_or_none(value: Any) -> int | float | None:
    return value if isinstance(value, (int, float)) else None


def _project_turn(turn: dict[str, Any], ts: datetime) -> _TurnUsage:
    usage = turn.get("usage")
    if not isinstance(usage, dict):
        usage = {}
    return _TurnUsage(
        ts=ts,
        tokens=tuple(_number_or_none(usage.get(field)) or 0 for field in _TOKEN_FIELDS),
        cost=_number_or_none(turn.get("total_cost_usd")),
    )


def _decode_turn_usage(line: str) -> _TurnUsage | None:
    try:
        turn = json.loads(line)
    except json.JSONDecodeError:
        return None
    if not isinstance(turn, dict):
        return None
    ts = _parse_ts(turn.get("ts"))
    if ts is None or ts.tzinfo is None:
        return None
    return _project_turn(turn, ts)


class TokenUsageLog:
    """A bounded cache of turn projections for one Usage endpoint.

    Each request still walks the current log, newest first. A digest keys the
    projection to the line's content, not a file offset or a day window:
    appends need only decode new lines, and a trim or rewrite can't leave
    removed turns in the result. The lock prevents concurrent requests from
    decoding the same uncached lines.
    """

    def __init__(self, path: Path, *, max_records: int = _MAX_CACHED_TURNS) -> None:
        self._path = path
        self._max_records = max_records
        self._lock = Lock()
        self._records: OrderedDict[bytes, _TurnUsage | None] = OrderedDict()

    def history(self, cutoff: datetime) -> list[dict[str, Any]]:
        """Apply the same tail cutoff and oldest-first rollup as Ops."""
        newest_first: list[_TurnUsage] = []
        with self._lock:
            try:
                for line in _tail_lines(self._path):
                    line = line.strip()
                    if not line:
                        continue
                    key = sha256(line.encode("utf-8")).digest()
                    if key in self._records:
                        turn = self._records[key]
                        self._records.move_to_end(key)
                    else:
                        turn = _decode_turn_usage(line)
                        self._records[key] = turn
                        if len(self._records) > self._max_records:
                            self._records.popitem(last=False)
                    if turn is None:
                        continue
                    if turn.ts < cutoff:
                        break
                    newest_first.append(turn)
            except OSError:
                # Treat an unavailable log like the ordinary tail reader.
                pass
        return _roll_up_turns(reversed(newest_first))


def compute_token_usage_history(
    turns: Iterable[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Aggregate per-turn token usage into per-day buckets.

    ``turns`` is any iterable of TurnRecord-shaped dicts loaded from
    ``logs/turns.jsonl``. Each turn's ``usage`` dict is summed into the
    bucket keyed by the turn's ``ts`` calendar day (UTC).

    Turns with missing or non-dict ``usage`` are counted in the daily
    ``turn_count`` (they still ran) but contribute zero tokens. Turns
    with missing or unparseable ``ts`` are skipped entirely — there's
    no meaningful bucket for them.

    Cost is summed when ``total_cost_usd`` is a number; otherwise the
    bucket's ``total_cost_usd`` stays None. A bucket with cost from
    SOME turns but None from others reports the sum of what's
    available (silent partial-data is the right default; the operator
    can cross-reference total_cost_usd presence via ``turn_count``).
    """
    return _roll_up_turns(
        _project_turn(turn, ts)
        for turn in turns
        if (ts := _parse_ts(turn.get("ts") or turn.get("timestamp"))) is not None
    )


def _roll_up_turns(turns: Iterable[_TurnUsage]) -> list[dict[str, Any]]:
    buckets: dict[str, dict[str, Any]] = defaultdict(
        lambda: {
            "input_tokens": 0,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
            "output_tokens": 0,
            "total_cost_usd": None,
            "turn_count": 0,
        }
    )

    for turn in turns:
        key = turn.ts.astimezone(timezone.utc).date().isoformat()
        bucket = buckets[key]
        bucket["turn_count"] += 1

        for field, value in zip(_TOKEN_FIELDS, turn.tokens, strict=True):
            bucket[field] += int(value)
        if turn.cost is not None:
            if bucket["total_cost_usd"] is None:
                bucket["total_cost_usd"] = 0.0
            bucket["total_cost_usd"] += float(turn.cost)

    # Emit chronological order (oldest first) so the chart x-axis
    # reads naturally left-to-right.
    out: list[dict[str, Any]] = []
    for date_key in sorted(buckets.keys()):
        bucket = buckets[date_key]
        out.append({"date": date_key, **bucket})
    return out
