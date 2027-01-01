"""Unit tests for ``mimir.usage_history``.

Covers the three subscription-event shapes (minimax / anthropic OAuth /
codex plus), the provider→window→series output schema, the multi-
provider deployment case (Anthropic OAuth + Codex Plus active in the
same agent), and the downsample-to-max-points behavior.
"""
from __future__ import annotations

import json
import time
from datetime import datetime, timedelta, timezone

import pytest

from mimir import config, usage_history
from mimir.event_logger import EventLogger
from mimir.ops_dashboard import _load_events
from mimir.usage_history import (
    QuotaUsageLog,
    UsagePoint,
    active_provider_for_spec,
    compute_usage_history,
    filter_history_to_provider,
    may_be_quota_event,
    normalize_subscription_events,
)


def _ts(minutes_ago: int) -> str:
    return (
        datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)
    ).isoformat()


def _future_epoch(hours: float) -> int:
    return int(time.time() + hours * 3600)


def _minimax_event(ts: str, five_h: float, seven_d: float) -> dict:
    return {
        "timestamp": ts,
        "type": "minimax_usage_ok",
        "recorded": {
            "minimax_five_hour": {
                "utilization": five_h,
                "resets_at": _future_epoch(1),
                "status": "allowed",
            },
            "minimax_seven_day": {
                "utilization": seven_d,
                "resets_at": _future_epoch(24),
                "status": "allowed",
            },
        },
    }


def _anthropic_event(
    ts: str, five_h: float, seven_d: float, sonnet: float = 0.04,
) -> dict:
    return {
        "timestamp": ts,
        "type": "oauth_usage_ok",
        "recorded": {
            "five_hour": {
                "utilization": five_h,
                "resets_at": _future_epoch(1),
                "status": "allowed",
            },
            "seven_day": {
                "utilization": seven_d,
                "resets_at": _future_epoch(24),
                "status": "allowed",
            },
            "seven_day_sonnet": {
                "utilization": sonnet,
                "resets_at": _future_epoch(24),
                "status": "allowed",
            },
        },
    }


def _codex_event(ts: str, five_h: float, seven_d: float) -> dict:
    return {
        "timestamp": ts,
        "type": "codex_plus_usage_ok",
        "recorded": {
            "five_hour": {
                "utilization": five_h,
                "resets_at": _future_epoch(1),
                "status": "allowed",
            },
            "seven_day": {
                "utilization": seven_d,
                "resets_at": _future_epoch(24),
                "status": "allowed",
            },
        },
    }


def _write_quota_events(path, events):
    path.write_text("".join(json.dumps(event) + "\n" for event in events), encoding="utf-8")


def _fresh_quota_history(path, days=7):
    return compute_usage_history(_load_events(path, days, line_filter=may_be_quota_event))


@pytest.mark.parametrize("change", ["append", "trim", "truncate", "complete_line"])
def test_quota_cache_matches_fresh_after_log_changes(tmp_path, change):
    path = tmp_path / "events.jsonl"
    first = _anthropic_event(_ts(90), 0.1, 0.2)
    second = _minimax_event(_ts(30), 0.3, 0.4)
    _write_quota_events(path, [first, second])
    writer = EventLogger(path, "usage-test", max_events=1)
    cutoff = datetime.now(timezone.utc) - timedelta(days=7)
    new_line = json.dumps(_codex_event(_ts(10), 0.5, 0.6))
    if change == "complete_line":
        with path.open("a", encoding="utf-8") as stream:
            stream.write(new_line[:-10])
    cache = QuotaUsageLog(path)
    before = _fresh_quota_history(path)
    assert cache.history(cutoff) == before

    if change == "append":
        writer.log_sync("oauth_usage_ok", recorded={"five_hour": {"utilization": 0.9}})
    elif change == "trim":
        writer._trim_sync()
        assert len(_load_events(path, 7)) == 1
    elif change == "truncate":
        with path.open("r+b") as stream:
            stream.truncate(len(json.dumps(first)) + 1)
    else:
        with path.open("a", encoding="utf-8") as stream:
            stream.write(new_line[-10:] + "\n")

    after = _fresh_quota_history(path)
    assert after != before
    for _ in range(2):
        assert cache.history(cutoff) == after


@pytest.mark.parametrize(("field", "value"), [
    ("resets_at", float("inf")), ("resets_at", 10 ** 400),
    ("utilization", 10 ** 400), ("min_utilization", 10 ** 400), ("max_utilization", 10 ** 400),
], ids=["infinite_reset", "huge_reset", "huge_utilization", "huge_minimum", "huge_maximum"])
def test_quota_cache_survives_out_of_range_numbers(tmp_path, field, value):
    """The record that ends the walk is projected too, so it must not raise."""
    path = tmp_path / "events.jsonl"
    old = _anthropic_event(_ts(8 * 24 * 60), 0.1, 0.2)
    old["recorded"]["five_hour"][field] = value
    recent = _minimax_event(_ts(10), 0.3, 0.4)
    _write_quota_events(path, [old, recent])
    cutoff = datetime.now(timezone.utc) - timedelta(days=7)
    assert QuotaUsageLog(path).history(cutoff) == compute_usage_history([recent])

    points = compute_usage_history([old])["anthropic"]["five_hour"]
    assert [point[field] for point in points] == [None]


def test_quota_cache_backfills_once_then_reapplies_moving_cutoffs(tmp_path, monkeypatch):
    now = datetime.now(timezone.utc)
    path = tmp_path / "events.jsonl"
    times = [now - timedelta(hours=age) for age in (192, 96, 23, 4)]
    events = [_anthropic_event(ts.isoformat(), i / 10, 0.5) for i, ts in enumerate(times)]
    _write_quota_events(path, events)
    one_day = _fresh_quota_history(path, days=1)
    seven_days = _fresh_quota_history(path, days=7)
    rolled_forward = compute_usage_history(events[-1:])
    projected = []
    window_points = usage_history._window_points

    def track_projection(event, provider, ts, **kwargs):
        projected.append(ts)
        return window_points(event, provider, ts, **kwargs)

    monkeypatch.setattr(usage_history, "_window_points", track_projection)
    cache = QuotaUsageLog(path)
    for days, expected in [(1, one_day), (7, seven_days), (1, one_day), (7, seven_days)]:
        assert cache.history(now - timedelta(days=days)) == expected
    assert cache.history(now + timedelta(hours=5) - timedelta(days=1)) == rolled_forward
    assert projected == [ts.isoformat() for ts in reversed(times)]


def test_quota_cache_is_bounded_and_keeps_only_chart_fields(tmp_path):
    assert usage_history._MAX_CACHED_QUOTA_EVENTS > config._EVENTS_CAP_MAX * 1.1
    path = tmp_path / "events.jsonl"
    events = [_anthropic_event(_ts(500 - i), i / 1000, 0.5) for i in range(300)]
    events[-1]["session_id"] = "unrelated private session id"
    events[-1]["recorded"]["five_hour"]["detail"] = "unrelated snapshot metadata"
    _write_quota_events(path, events)
    cache = QuotaUsageLog(path, max_records=2)
    cutoff = datetime.now(timezone.utc) - timedelta(days=7)
    expected = _fresh_quota_history(path)
    assert len(expected["anthropic"]["five_hour"]) <= 200
    for _ in range(2):
        assert cache.history(cutoff) == expected
        assert len(cache._tail._records) == 2
    assert "unrelated" not in repr(cache._tail._records)


def test_quota_cache_keeps_cutoff_markers_even_without_points(tmp_path):
    path = tmp_path / "events.jsonl"
    first = _anthropic_event(_ts(30), 0.1, 0.2)
    second = _minimax_event(_ts(10), 0.3, 0.4)
    # A prefilter candidate that isn't a top-level quota event still ended
    # the old Usage walk when its timestamp was outside the window.
    marker = {"timestamp": _ts(8 * 24 * 60), "type": "tool_call", "nested": {"type": first["type"]}}
    _write_quota_events(path, [first])
    cutoff = datetime.now(timezone.utc) - timedelta(days=7)
    cache = QuotaUsageLog(path)
    assert cache.history(cutoff) == compute_usage_history([first])

    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(marker) + "\n" + json.dumps(second) + "\n")

    expected = _fresh_quota_history(path)
    assert expected == compute_usage_history([second])
    assert cache.history(cutoff) == expected


# ---- normalize_subscription_events --------------------------------------


def test_normalize_minimax_strips_provider_prefix():
    # minimax poller stores RateLimitStore keys (``minimax_five_hour``)
    # in the event payload; usage_history strips the prefix so the
    # output uses uniform window names.
    events = [_minimax_event(_ts(0), 0.27, 0.11)]
    out = normalize_subscription_events(events)
    assert set(out["minimax"].keys()) == {"five_hour", "seven_day"}
    pt = out["minimax"]["five_hour"][0]
    assert pt.utilization == pytest.approx(0.27)
    assert pt.resets_at is not None


def test_normalize_anthropic_keeps_all_subwindows():
    events = [_anthropic_event(_ts(0), 0.02, 0.18, sonnet=0.04)]
    out = normalize_subscription_events(events)
    # Three sub-windows on Anthropic OAuth: aggregate + model-scoped.
    assert set(out["anthropic"].keys()) == {
        "five_hour", "seven_day", "seven_day_sonnet",
    }
    assert out["anthropic"]["seven_day_sonnet"][0].utilization == pytest.approx(0.04)


def test_normalize_codex_plus():
    events = [_codex_event(_ts(0), 0.10, 0.30)]
    out = normalize_subscription_events(events)
    assert set(out["codex_plus"].keys()) == {"five_hour", "seven_day"}


def test_normalize_codex_rejected_and_inconsistent_dashboard_state():
    event = _codex_event(_ts(0), 0.20, 0.95)
    event["recorded"]["seven_day"].update(
        status="rejected",
        inconsistent=True,
        min_utilization=0.0,
        max_utilization=1.0,
    )
    point = compute_usage_history([event])["codex_plus"]["seven_day"][0]
    assert point["status"] == "rejected"
    assert point["pressure"] == "blocked"
    assert point["inconsistent"] is True
    assert point["min_utilization"] == 0.0
    assert point["max_utilization"] == 1.0


def test_normalize_multi_provider_deployment():
    # User-stated case: Opus on Anthropic Max OAuth for chat + Codex
    # Plus for saga LLM calls. BOTH providers appear in the output.
    events = [
        _anthropic_event(_ts(2), 0.05, 0.20),
        _codex_event(_ts(1), 0.15, 0.40),
        _anthropic_event(_ts(0), 0.06, 0.20),
    ]
    out = normalize_subscription_events(events)
    assert set(out.keys()) == {"anthropic", "codex_plus"}
    assert len(out["anthropic"]["five_hour"]) == 2
    assert len(out["codex_plus"]["five_hour"]) == 1


def test_normalize_computes_projection_and_pressure():
    now = datetime.now(timezone.utc)
    events = [
        {
            "timestamp": now.isoformat(),
            "type": "codex_plus_usage_ok",
            "recorded": {
                "seven_day": {
                    "utilization": 0.50,
                    "resets_at": int((now + timedelta(days=5)).timestamp()),
                    "status": "allowed",
                }
            },
        }
    ]

    point = normalize_subscription_events(events)["codex_plus"]["seven_day"][0]

    assert point.projection == pytest.approx(1.75, rel=0.02)
    assert point.pressure == "tight"


# ---- active_provider_for_spec + filter_history_to_provider (#280) --------


def test_active_provider_codex_plus():
    assert active_provider_for_spec("codex-plus:gpt-5.4") == "codex_plus"


def test_active_provider_minimax_via_anthropic_compat():
    # Minimax rides the ``anthropic:`` spec prefix; detect by name / base URL
    # before the generic anthropic branch.
    assert active_provider_for_spec(
        "anthropic:MiniMax-M3", "https://api.minimax.io/anthropic"
    ) == "minimax"
    assert active_provider_for_spec("anthropic:MiniMax-M2.7") == "minimax"


def test_active_provider_anthropic_and_claude_code():
    assert active_provider_for_spec("anthropic:claude-opus-4-8") == "anthropic"
    assert active_provider_for_spec("claude-code:claude-sonnet-4-6") == "anthropic"


def test_active_provider_unknown_returns_none():
    # Plain OpenAI has no subscription poller; empty/None can't be resolved.
    assert active_provider_for_spec("openai:gpt-4o") is None
    assert active_provider_for_spec("") is None
    assert active_provider_for_spec(None) is None


def test_filter_history_keeps_only_active():
    hist = {
        "anthropic": {"five_hour": [1]},
        "codex_plus": {"five_hour": [2]},
    }
    assert filter_history_to_provider(hist, "codex_plus") == {
        "codex_plus": {"five_hour": [2]},
    }


def test_filter_history_noop_on_none_or_absent():
    # None (unknown active) or a provider not in the dict must never blank
    # the chart — return everything rather than nothing.
    hist = {"anthropic": {"five_hour": [1]}, "codex_plus": {"five_hour": [2]}}
    assert filter_history_to_provider(hist, None) == hist
    assert filter_history_to_provider(hist, "minimax") == hist


def test_normalize_drops_unknown_event_types():
    events = [
        {"timestamp": _ts(0), "type": "turn_finished"},
        {"timestamp": _ts(0), "type": "saga_session_started"},
        _minimax_event(_ts(0), 0.1, 0.05),
    ]
    out = normalize_subscription_events(events)
    assert set(out.keys()) == {"minimax"}


def test_normalize_skips_malformed_records():
    events = [
        None,  # non-dict
        {"type": "minimax_usage_ok"},  # missing timestamp
        {"timestamp": _ts(0), "type": "minimax_usage_ok"},  # missing recorded
        {  # malformed snapshot (utilization is a string)
            "timestamp": _ts(0),
            "type": "minimax_usage_ok",
            "recorded": {"minimax_five_hour": {"utilization": "bad", "resets_at": 1}},
        },
        _minimax_event(_ts(0), 0.1, 0.05),  # one good record at the end
    ]
    out = normalize_subscription_events(events)
    assert len(out["minimax"]["five_hour"]) == 2
    # Malformed utilization comes through as None; good record has 0.1.
    utils = [p.utilization for p in out["minimax"]["five_hour"]]
    assert None in utils
    assert pytest.approx(0.1) in utils


def test_normalize_tolerates_legacy_windows_key():
    # Codex Plus's older quota_capture_ok event used ``windows`` instead
    # of ``recorded``. We tolerate either so historical data isn't lost
    # if the writer gets renamed forward.
    legacy = {
        "timestamp": _ts(0),
        "type": "codex_plus_usage_ok",
        "windows": {
            "five_hour": {"utilization": 0.5, "resets_at": 100},
        },
    }
    out = normalize_subscription_events([legacy])
    assert out["codex_plus"]["five_hour"][0].utilization == pytest.approx(0.5)


def test_normalize_explicit_empty_recorded_does_not_fall_back():
    # If a record carries an explicit empty ``recorded`` dict, treat it
    # as "no data this tick" rather than silently falling back to a
    # populated ``windows`` field. Realistic when both writers fire on
    # the same event and one of them legitimately captured nothing.
    rec = {
        "timestamp": _ts(0),
        "type": "codex_plus_usage_ok",
        "recorded": {},
        "windows": {
            "five_hour": {"utilization": 0.99, "resets_at": 100},
        },
    }
    out = normalize_subscription_events([rec])
    # ``recorded`` is present-and-empty → nothing emitted; ``windows``
    # is NOT consulted as a fallback.
    assert out == {}


# ---- compute_usage_history (end-to-end + downsampling) ------------------


def test_compute_usage_history_emits_serializable_json():
    out = compute_usage_history([_minimax_event(_ts(0), 0.27, 0.11)])
    # JSON-serializable: every leaf must be primitive (no UsagePoint).
    point = out["minimax"]["five_hour"][0]
    assert isinstance(point, dict)
    assert point["utilization"] == pytest.approx(0.27)
    assert point["resets_at"] is not None
    assert point["projection"] is not None
    assert point["pressure"] in {"clear", "elevated", "tight"}
    assert isinstance(point["ts"], str)


def test_compute_usage_history_omits_empty_providers():
    # Only Minimax events present → only "minimax" key in output. An
    # Anthropic-OAuth-only deployment doesn't get an empty Codex Plus
    # chart rendered.
    out = compute_usage_history([_minimax_event(_ts(0), 0.27, 0.11)])
    assert set(out.keys()) == {"minimax"}


def test_compute_usage_history_downsamples_below_cap():
    # 600 raw points spread evenly across an hour. With
    # max_points_per_series=200 we expect ≤200 in the output.
    events = []
    for m in range(600):
        events.append(_minimax_event(_ts(m), 0.5, 0.2))
    out = compute_usage_history(events, max_points_per_series=200)
    assert len(out["minimax"]["five_hour"]) <= 200
    # Should keep meaningful detail — not collapse to a single point.
    assert len(out["minimax"]["five_hour"]) > 10


def test_compute_usage_history_passes_through_below_cap():
    # 50 raw points and cap of 200 → all 50 returned, no bucketing loss.
    events = [_minimax_event(_ts(m), 0.5, 0.2) for m in range(50)]
    out = compute_usage_history(events, max_points_per_series=200)
    assert len(out["minimax"]["five_hour"]) == 50


def test_downsample_keeps_last_value_per_bucket():
    # Two timestamps within the same bucket — only the LATER one
    # should survive (last-value-per-bucket). Encoded by giving them
    # different utilization values and asserting the later one wins.
    base = datetime.now(timezone.utc)
    early = base - timedelta(minutes=10)
    late = base
    events = [
        _minimax_event(early.isoformat(), 0.1, 0.05),
        _minimax_event(late.isoformat(), 0.9, 0.5),
    ]
    out = compute_usage_history(events, max_points_per_series=1)
    # max_points=1 forces both into the same bucket → late wins.
    assert out["minimax"]["five_hour"][0]["utilization"] == pytest.approx(0.9)
