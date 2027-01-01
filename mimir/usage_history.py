"""Rolling subscription-quota history for the ops dashboard.

Reads ``logs/events.jsonl`` and normalizes the subscription-quota
events emitted by mimir's three poller/callback paths into a uniform,
provider-keyed time series:

- ``minimax_usage_ok`` (``mimir.minimax_usage_poller``) →
  ``provider="minimax"``
- ``oauth_usage_ok`` (Anthropic OAuth poller) →
  ``provider="anthropic"``
- ``codex_plus_usage_ok`` (``mimir.billing`` callback writer,
  emitted by ``make_codex_plus_rate_limit_callback`` once a Codex
  Plus model has been called) → ``provider="codex_plus"``

The output schema is provider → window → list[point]:

.. code-block:: python

    {
      "anthropic": {
        "five_hour":          [{"ts": "...", "utilization": 0.02, "resets_at": ...}, ...],
        "seven_day":          [...],
        "seven_day_sonnet":   [...],
        "seven_day_omelette": [...]
      },
      "minimax":    {"five_hour": [...], "seven_day": [...]},
      "codex_plus": {"five_hour": [...], "seven_day": [...]}
    }

Window naming is uniform across providers (``five_hour``,
``seven_day``, plus model-scoped sub-windows where applicable) so the
dashboard can render one chart per provider with one line per window,
without per-provider casing.

Multiple subscriptions can be active in the same deployment — e.g. an
agent using Claude Max OAuth for the chat model AND Codex Plus for
saga LLM calls. Each emits its own ``*_usage_ok`` event stream, so the
output dict carries both providers concurrently.

Downsampling: a 7-day, 3-min cadence stream is ~3360 raw points per
provider. ``compute_usage_history`` downsamples to at most
``max_points`` (default 200) via last-value-per-bucket, keeping the
chart payload small without sacrificing the recent-window shape.

The full Ops dashboard passes already-loaded events. The Usage endpoint
keeps the projected chart points in a ``QuotaUsageLog`` across requests.
"""
from __future__ import annotations

import json
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Iterator

from ._jsonl_tail import ProjectedJsonlTail
from .billing import (
    DEFAULT_BURST_ELEVATED,
    DEFAULT_BURST_TIGHT,
    DEFAULT_PACE_PROJECTION_FLOOR,
    DEFAULT_RAMP_FRACTION,
    DEFAULT_RAW_SUPPRESS_THRESHOLD,
    Severity,
    burst_multiple,
)
from .quota_windows import ALL_PROVIDERS
from .rate_limits import RateLimitSnapshot, project_window_end

# The largest supported event log has 750,000 records plus 10% trim hysteresis.
# Only quota candidates are cached; the rest of the firehose has no projection.
_MAX_CACHED_QUOTA_EVENTS = 850_000
_MAX_POINTS_PER_SERIES = 200


# ---------------------------------------------------------------------------
# Provider detection + key normalization
# ---------------------------------------------------------------------------

# Event-type → provider name. Listed explicitly (rather than pattern-matched)
# so adding a new subscription provider is a deliberate one-line change here.
_PROVIDER_BY_EVENT_TYPE: dict[str, str] = {
    "minimax_usage_ok": "minimax",
    "oauth_usage_ok": "anthropic",
    "codex_plus_usage_ok": "codex_plus",
}

_QUOTA_EVENT_FIELD = re.compile(
    r'"type"\s*:\s*"(?:' + "|".join(map(re.escape, _PROVIDER_BY_EVENT_TYPE)) + r')"'
)
_JSON_ASCII_ESCAPE = re.compile(r"\\u00([0-7][0-9a-fA-F])")


def may_be_quota_event(line: str) -> bool:
    """Prefilter JSONL before decoding; normalization still checks the actual type."""
    # The logger writes ASCII type names literally. Also accept equivalent
    # JSON escapes in logs from other writers, in either the key or the value.
    if r"\u00" in line:
        line = _JSON_ASCII_ESCAPE.sub(lambda match: chr(int(match[1], 16)), line)
    return _QUOTA_EVENT_FIELD.search(line) is not None


def active_provider_for_spec(
    model_spec: str | None,
    anthropic_base_url: str | None = None,
) -> str | None:
    """The usage_history provider key (one of the values in
    ``_PROVIDER_BY_EVENT_TYPE`` above) whose subscription quota the agent is
    actually consuming, derived from ``MIMIR_MODEL_SPEC`` (plus the Anthropic
    base URL for the Minimax-via-Anthropic-compat case). ``None`` when it
    can't be determined.

    Lets the ops Usage chart collapse to the live subscription so stale
    windows from a prior provider (e.g. Anthropic windows lingering after a
    Codex cutover) don't render their own chart — the dashboard counterpart
    of the agent-prompt projection in ``stats_block`` (chainlink #301). It
    maps the spec straight into THIS module's key namespace, which differs
    from billing's ``quota_provider_key`` (Codex is ``"openai"`` there but
    ``"codex_plus"`` here), so it deliberately doesn't reuse
    ``provider_for_quota``.
    """
    spec = (model_spec or "").strip().lower()
    base = (anthropic_base_url or "").strip().lower()
    if spec.startswith("codex-plus:"):
        return "codex_plus"
    # Minimax rides the Anthropic-compat envelope (spec ``anthropic:MiniMax-*``
    # with an api.minimax.io base URL); match it before the generic anthropic
    # branch so it isn't mis-bucketed as Anthropic.
    if "minimax" in spec or "minimax" in base:
        return "minimax"
    if spec.startswith("anthropic:") or spec.startswith("claude-code:"):
        return "anthropic"
    return None


def filter_history_to_provider(
    history: dict[str, Any],
    provider: str | None,
) -> dict[str, Any]:
    """Keep only ``provider``'s entry in a ``compute_usage_history`` dict.

    Returns ``history`` unchanged when ``provider`` is falsy or absent from
    it — an unknown / unmatched provider must never blank the chart (better
    to show everything than nothing).
    """
    if not provider or provider not in history:
        return history
    return {provider: history[provider]}


def _normalize_window_key(provider: str, raw_key: str) -> str:
    """Strip the provider prefix from window keys so the schema is uniform.

    The Minimax poller writes ``minimax_five_hour`` / ``minimax_seven_day``
    (the provider-prefixed RateLimitStore key) into the event payload.
    Anthropic OAuth and Codex Plus emit the un-prefixed names
    (``five_hour`` / ``seven_day`` plus model-scoped variants).
    Normalize Minimax to match so the dashboard's per-provider chart
    doesn't need provider-specific casing.
    """
    prefix = f"{provider}_"
    if raw_key.startswith(prefix):
        return raw_key[len(prefix):]
    return raw_key



_QUOTA_PROVIDER_BY_USAGE_PROVIDER = {
    "anthropic": "anthropic",
    "minimax": "minimax",
    "codex_plus": "openai",
}


def _window_hours(provider: str, window: str) -> float | None:
    quota_provider = _QUOTA_PROVIDER_BY_USAGE_PROVIDER.get(provider, provider)
    for spec in ALL_PROVIDERS:
        if spec.provider != quota_provider:
            continue
        for candidate in spec.windows:
            if candidate.key == window:
                return candidate.hours
    return None


def _point_projection(
    *,
    utilization: float | None,
    resets_at: int | None,
    window_hours: float | None,
    ts: str,
    parsed_ts: datetime | None,
) -> float | None:
    if utilization is None or resets_at is None or window_hours is None:
        return None
    try:
        reference_time = (parsed_ts or datetime.fromisoformat(ts.replace("Z", "+00:00"))).timestamp()
    except ValueError:
        return None
    projection = project_window_end(
        RateLimitSnapshot(
            status="allowed",
            utilization=utilization,
            resets_at=resets_at,
            observed_at=ts,
        ),
        window_hours,
        reference_time=reference_time,
    )
    return projection.on_pace_utilization if projection is not None else None


def _pressure_label(
    utilization: float | None,
    projection: float | None,
    *,
    raw_threshold: float = DEFAULT_RAW_SUPPRESS_THRESHOLD,
    burst_tight: float = DEFAULT_BURST_TIGHT,
    burst_elevated: float = DEFAULT_BURST_ELEVATED,
    ramp_fraction: float = DEFAULT_RAMP_FRACTION,
    pace_floor: float = DEFAULT_PACE_PROJECTION_FLOOR,
) -> str:
    severity = Severity.CLEAR

    if utilization is not None and utilization >= raw_threshold:
        severity = Severity.TIGHT

    if utilization is not None and projection is not None and projection >= pace_floor:
        m = burst_multiple(utilization, projection)
        if m is not None:
            elapsed_fraction = utilization / projection
            gamma = min(1.0, elapsed_fraction / ramp_fraction)
            if m < burst_tight * gamma:
                severity = max(severity, Severity.TIGHT)
            elif m < burst_elevated * gamma:
                severity = max(severity, Severity.ELEVATED)

    return severity.name.lower()

# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class UsagePoint:
    """One sample of a quota window's state at a given timestamp.

    ``projection`` is the projected end-of-window utilization if the current
    burn pace holds. ``pressure`` mirrors the arbiter's quota severity bands
    (clear / elevated / tight) for this single provider window, so the Usage
    dashboard can show the same categorical signal the scheduler uses.
    """

    ts: str  # ISO 8601 with timezone
    utilization: float | None  # 0.0 → 1.0; None if the event reported null
    resets_at: int | None  # unix epoch seconds; None if absent
    projection: float | None = None  # projected end-of-window utilization
    pressure: str = "clear"
    status: str = "allowed"
    inconsistent: bool = False
    min_utilization: float | None = None
    max_utilization: float | None = None

    def to_json(self) -> dict[str, Any]:
        return {
            "ts": self.ts,
            "utilization": self.utilization,
            "resets_at": self.resets_at,
            "projection": self.projection,
            "pressure": self.pressure,
            "status": self.status,
            "inconsistent": self.inconsistent,
            "min_utilization": self.min_utilization,
            "max_utilization": self.max_utilization,
        }


def normalize_subscription_events(
    events: Iterable[dict[str, Any]],
) -> dict[str, dict[str, list[UsagePoint]]]:
    """Turn raw events.jsonl records into provider → window → [point].

    Empty / malformed records are skipped silently. Non-quota events
    are dropped at the dispatch step (event type not in the provider
    table). Points are returned in input order; callers downstream
    sort + downsample.
    """
    out: dict[str, dict[str, list[UsagePoint]]] = defaultdict(
        lambda: defaultdict(list),
    )
    for ev in events:
        if not isinstance(ev, dict):
            continue
        provider = _subscription_provider(ev)
        ts = ev.get("timestamp")
        if provider is not None and isinstance(ts, str):
            for window, point in _window_points(ev, provider, ts):
                out[provider][window].append(point)
    # Convert nested defaultdicts to plain dicts for serialization.
    return {p: dict(w) for p, w in out.items()}


def _subscription_provider(event: dict[str, Any]) -> str | None:
    event_type = event.get("type")
    return _PROVIDER_BY_EVENT_TYPE.get(event_type) if isinstance(event_type, str) else None


def _window_points(
    event: dict[str, Any], provider: str, ts: str, *, parsed_ts: datetime | None = None,
) -> Iterator[tuple[str, UsagePoint]]:
    # All three providers use ``recorded`` to map window names to snapshots.
    # Old Codex Plus records used ``windows``; an explicitly empty ``recorded``
    # still takes precedence over that fallback.
    windows = event.get("recorded")
    if windows is None:
        windows = event.get("windows", {})
    if not isinstance(windows, dict):
        return
    for raw_key, snap in windows.items():
        if not isinstance(snap, dict):
            continue
        window = _normalize_window_key(provider, raw_key)
        util = _optional_float(snap.get("utilization"))
        resets = snap.get("resets_at")
        if resets is not None:
            try:
                resets = int(resets)
                float(resets)  # The projection can't use an integer beyond a float's range.
            except (TypeError, ValueError, OverflowError):
                resets = None
        window_hours = _window_hours(provider, window)
        projection = _point_projection(
            utilization=util, resets_at=resets, window_hours=window_hours, ts=ts, parsed_ts=parsed_ts,
        )
        yield window, UsagePoint(
            ts=ts,
            utilization=util,
            resets_at=resets,
            projection=projection,
            pressure=(
                "blocked" if snap.get("status") == "rejected"
                else _pressure_label(util, projection)
            ),
            status=str(snap.get("status") or "allowed"),
            inconsistent=snap.get("inconsistent") is True,
            min_utilization=_optional_float(snap.get("min_utilization")),
            max_utilization=_optional_float(snap.get("max_utilization")),
        )


def _optional_float(value: Any) -> float | None:
    try:
        return float(value) if value is not None else None
    except (TypeError, ValueError, OverflowError):
        return None


def _downsample_last_per_bucket(
    points: list[UsagePoint], max_points: int,
) -> list[UsagePoint]:
    """Keep the last point per uniform time bucket so the series stays
    smooth without overwhelming the chart payload.

    Picks bucket width based on the input range so a 7-day stream and
    a 1-hour stream both produce ≤max_points samples. The "last" point
    in each bucket wins — chart users care about the most recent value
    in a window, not an average.

    Edge cases:

    - Empty input → empty output.
    - len(points) ≤ max_points → return as-is (no downsampling needed).
    - Points without parseable timestamps fall back to input-order
      and rely on the caller-side max_points truncation.
    """
    if not points or len(points) <= max_points:
        return list(points)
    parsed: list[tuple[datetime, UsagePoint]] = []
    for p in points:
        try:
            dt = datetime.fromisoformat(p.ts.replace("Z", "+00:00"))
        except ValueError:
            continue
        parsed.append((dt, p))
    if not parsed:
        # Couldn't parse any timestamps — just truncate to the tail so
        # the chart at least shows the most recent samples.
        return list(points[-max_points:])
    parsed.sort(key=lambda kv: kv[0])
    start = parsed[0][0]
    end = parsed[-1][0]
    span = (end - start).total_seconds()
    if span <= 0:
        return [parsed[-1][1]]
    # Bucket size in seconds. With max_points buckets numbered 0..max-1,
    # bucket_s = span / max_points means the final point's index is
    # exactly max_points (off-by-one — span/bucket_s = max_points, not
    # max_points - 1). Clamping each index into [0, max_points - 1]
    # collapses the last sample into the trailing bucket without
    # affecting earlier ones.
    bucket_s = max(1.0, span / max_points)
    buckets: dict[int, UsagePoint] = {}
    for dt, p in parsed:
        idx = int((dt - start).total_seconds() // bucket_s)
        idx = min(idx, max_points - 1)
        buckets[idx] = p  # last write wins → most recent in the bucket
    return [buckets[k] for k in sorted(buckets.keys())]


def compute_usage_history(
    events: Iterable[dict[str, Any]],
    *,
    max_points_per_series: int = _MAX_POINTS_PER_SERIES,
) -> dict[str, dict[str, list[dict[str, Any]]]]:
    """End-to-end: normalize → downsample → JSON-ify.

    Caller is responsible for date-windowing ``events`` before passing
    them in (the ops dashboard uses ``_load_events(events_log, days)``
    for this). Output schema:

    .. code-block:: python

        {
          "<provider>": {
            "<window>": [{"ts": ..., "utilization": ..., "resets_at": ...}, ...]
          }
        }

    Providers with zero records are omitted entirely so the dashboard
    can render charts per non-empty provider — an Anthropic-OAuth-only
    deployment doesn't get an empty Codex Plus chart.
    """
    return _serialize_history(normalize_subscription_events(events), max_points_per_series)


def _serialize_history(
    normalized: dict[str, dict[str, list[UsagePoint]]], max_points_per_series: int,
) -> dict[str, dict[str, list[dict[str, Any]]]]:
    result: dict[str, dict[str, list[dict[str, Any]]]] = {}
    for provider, windows in normalized.items():
        out_windows: dict[str, list[dict[str, Any]]] = {}
        for window, points in windows.items():
            ds = _downsample_last_per_bucket(points, max_points_per_series)
            if ds:
                out_windows[window] = [p.to_json() for p in ds]
        if out_windows:
            result[provider] = out_windows
    return result


@dataclass(frozen=True, slots=True)
class _QuotaEvent:
    ts: datetime
    provider: str | None
    points: tuple[tuple[str, UsagePoint], ...]


def _decode_quota_event(line: str) -> _QuotaEvent | None:
    if not may_be_quota_event(line):
        return None
    try:
        event = json.loads(line)
    except json.JSONDecodeError:
        return None
    if not isinstance(event, dict) or not isinstance(timestamp := event.get("timestamp"), str):
        return None
    try:
        ts = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    except ValueError:
        return None
    if ts.tzinfo is None:
        return None
    provider = _subscription_provider(event)
    # Keep the cutoff marker even if a candidate has no usable points.
    points = tuple(_window_points(event, provider, timestamp, parsed_ts=ts)) if provider is not None else ()
    return _QuotaEvent(ts, provider, points)


class QuotaUsageLog:
    """Quota chart projections shared by requests to one Usage endpoint."""

    def __init__(self, path: Path, *, max_records: int = _MAX_CACHED_QUOTA_EVENTS) -> None:
        self._tail = ProjectedJsonlTail(path, _decode_quota_event, max_records=max_records)

    def history(self, cutoff: datetime) -> dict[str, dict[str, list[dict[str, Any]]]]:
        normalized: dict[str, dict[str, list[UsagePoint]]] = defaultdict(lambda: defaultdict(list))
        for event in self._tail.records_since(cutoff):
            if event.provider is not None:
                for window, point in event.points:
                    normalized[event.provider][window].append(point)
        return _serialize_history(normalized, _MAX_POINTS_PER_SERIES)
