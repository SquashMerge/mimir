"""Tests for ``mimir/token_usage_history.py``."""

from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import fields
from datetime import UTC, datetime, timedelta, timezone
from threading import Event
from types import SimpleNamespace

import pytest

from mimir import _jsonl_tail, config, token_usage_history
from mimir.ops_dashboard import _load_turns
from mimir.token_usage_history import TokenUsageLog, compute_token_usage_history
from mimir.turn_logger import TurnLogger
from tests.timing import HANG_GUARD_SECONDS


def _turn(
    ts: str,
    *,
    input_tokens: int = 0,
    output_tokens: int = 0,
    cache_creation_input_tokens: int = 0,
    cache_read_input_tokens: int = 0,
    total_cost_usd: float | None = None,
) -> dict:
    """Build a minimal TurnRecord-shaped dict."""
    return {
        "ts": ts,
        "usage": {
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "cache_creation_input_tokens": cache_creation_input_tokens,
            "cache_read_input_tokens": cache_read_input_tokens,
        },
        "total_cost_usd": total_cost_usd,
    }


def test_empty_input_returns_empty_list():
    """No turns → no buckets."""
    assert compute_token_usage_history([]) == []


def test_single_turn_creates_single_day_bucket():
    """One turn → one bucket with that turn's tokens."""
    turns = [_turn(
        "2026-05-23T12:00:00+00:00",
        input_tokens=10,
        output_tokens=2000,
        cache_creation_input_tokens=500,
        cache_read_input_tokens=50000,
        total_cost_usd=0.42,
    )]
    out = compute_token_usage_history(turns)
    assert len(out) == 1
    bucket = out[0]
    assert bucket["date"] == "2026-05-23"
    assert bucket["input_tokens"] == 10
    assert bucket["output_tokens"] == 2000
    assert bucket["cache_creation_input_tokens"] == 500
    assert bucket["cache_read_input_tokens"] == 50000
    assert bucket["total_cost_usd"] == pytest.approx(0.42)
    assert bucket["turn_count"] == 1


def test_multiple_turns_same_day_sum_into_one_bucket():
    """Turns on the same UTC date aggregate into a single bucket."""
    turns = [
        _turn("2026-05-23T08:00:00+00:00", input_tokens=100, output_tokens=500),
        _turn("2026-05-23T16:00:00+00:00", input_tokens=200, output_tokens=700),
    ]
    out = compute_token_usage_history(turns)
    assert len(out) == 1
    bucket = out[0]
    assert bucket["input_tokens"] == 300
    assert bucket["output_tokens"] == 1200
    assert bucket["turn_count"] == 2


def test_turns_across_days_create_separate_buckets():
    """Buckets are emitted chronologically (oldest first)."""
    turns = [
        _turn("2026-05-25T08:00:00+00:00", input_tokens=300),
        _turn("2026-05-23T08:00:00+00:00", input_tokens=100),
        _turn("2026-05-24T08:00:00+00:00", input_tokens=200),
    ]
    out = compute_token_usage_history(turns)
    assert [b["date"] for b in out] == ["2026-05-23", "2026-05-24", "2026-05-25"]
    assert [b["input_tokens"] for b in out] == [100, 200, 300]


def test_turn_with_no_usage_dict_still_counted():
    """A turn that errored mid-flight has no ``usage`` but still ran —
    its turn_count contribution surfaces in the chart's tooltip even
    though its token contribution is zero."""
    turns = [
        {"ts": "2026-05-23T12:00:00+00:00"},  # no usage key
        {"ts": "2026-05-23T13:00:00+00:00", "usage": None},  # explicit None
    ]
    out = compute_token_usage_history(turns)
    assert len(out) == 1
    assert out[0]["turn_count"] == 2
    assert out[0]["input_tokens"] == 0
    assert out[0]["output_tokens"] == 0


def test_turn_with_missing_ts_skipped():
    """No usable bucket for an unparseable ts — record is dropped, not
    silently aggregated into the wrong day."""
    turns = [
        _turn("2026-05-23T12:00:00+00:00", input_tokens=100),
        {"usage": {"input_tokens": 999}},  # no ts at all
        {"ts": "bogus", "usage": {"input_tokens": 999}},  # unparseable ts
    ]
    out = compute_token_usage_history(turns)
    assert len(out) == 1
    assert out[0]["input_tokens"] == 100


def test_cost_aggregates_only_when_present():
    """Cost is None unless at least one turn in the bucket has a
    numeric ``total_cost_usd``. Partial-data turns sum what's available."""
    turns = [
        _turn("2026-05-23T08:00:00+00:00", input_tokens=100, total_cost_usd=0.10),
        _turn("2026-05-23T16:00:00+00:00", input_tokens=200, total_cost_usd=0.20),
        _turn("2026-05-23T22:00:00+00:00", input_tokens=50, total_cost_usd=None),
    ]
    out = compute_token_usage_history(turns)
    assert out[0]["total_cost_usd"] == pytest.approx(0.30)


def test_cost_none_when_no_turn_has_cost():
    """Subscription-only deployments have ``total_cost_usd=None`` on
    every turn — the bucket's cost should stay None, not 0.0."""
    turns = [
        _turn("2026-05-23T08:00:00+00:00", input_tokens=100, total_cost_usd=None),
        _turn("2026-05-23T16:00:00+00:00", input_tokens=200, total_cost_usd=None),
    ]
    out = compute_token_usage_history(turns)
    assert out[0]["total_cost_usd"] is None


def test_ts_uses_z_suffix_handled():
    """ISO timestamps with ``Z`` instead of ``+00:00`` parse correctly."""
    turns = [_turn("2026-05-23T12:00:00Z", input_tokens=42)]
    out = compute_token_usage_history(turns)
    assert len(out) == 1
    assert out[0]["date"] == "2026-05-23"
    assert out[0]["input_tokens"] == 42


def test_non_utc_ts_converted_to_utc_date():
    """A turn at 2026-05-23T23:00:00-05:00 is actually 2026-05-24T04:00 UTC,
    so it lands in the 2026-05-24 bucket."""
    turns = [_turn("2026-05-23T23:00:00-05:00", input_tokens=100)]
    out = compute_token_usage_history(turns)
    assert len(out) == 1
    assert out[0]["date"] == "2026-05-24"


def test_non_dict_usage_silently_skipped():
    """A turn with a malformed (non-dict) ``usage`` field shouldn't
    crash; it just contributes zero tokens but still counts as a turn."""
    turns = [
        {"ts": "2026-05-23T12:00:00+00:00", "usage": "bogus-string"},
        {"ts": "2026-05-23T13:00:00+00:00", "usage": 12345},
    ]
    out = compute_token_usage_history(turns)
    assert len(out) == 1
    assert out[0]["turn_count"] == 2
    assert out[0]["input_tokens"] == 0


def _log_turn(days_ago: float, *, seq: int, input_tokens: int) -> dict:
    ts = (datetime.now(timezone.utc) - timedelta(days=days_ago)).isoformat()
    return {
        **_turn(ts, input_tokens=input_tokens, output_tokens=2, total_cost_usd=0.1),
        "seq": seq,
        "events": [{"type": "tool_call", "args": "large trace " * 1_000}],
    }


def _write_turns(path, turns, mode="w"):
    with path.open(mode, encoding="utf-8") as stream:
        for turn in turns:
            stream.write(json.dumps(turn) + "\n")


def test_turn_cache_only_decodes_new_content_on_refresh_or_append(tmp_path, monkeypatch):
    path = tmp_path / "turns.jsonl"
    first_turn = _log_turn(0.4, seq=1, input_tokens=5)
    second_turn = _log_turn(0.2, seq=2, input_tokens=123)
    _write_turns(path, [first_turn])
    cutoff = datetime.now(timezone.utc) - timedelta(days=7)
    decode = token_usage_history._decode_turn_usage
    decoded = []

    def track_decode(line):
        decoded.append(line)
        return decode(line)

    monkeypatch.setattr(token_usage_history, "_decode_turn_usage", track_decode)
    cache = TokenUsageLog(path)
    assert cache.history(cutoff) == compute_token_usage_history([first_turn])
    assert cache.history(cutoff) == compute_token_usage_history([first_turn])
    assert decoded == [json.dumps(first_turn)]

    _write_turns(path, [second_turn, second_turn], mode="a")
    # Identical bytes at distinct offsets still count as separate turns.
    assert cache.history(cutoff) == compute_token_usage_history([first_turn, second_turn, second_turn])
    assert decoded == [json.dumps(first_turn), json.dumps(second_turn), json.dumps(second_turn)]
    assert len(cache._tail._records) == 3
    for _, turn in cache._tail._records:
        assert {field.name for field in fields(turn)} == {"ts", "tokens", "cost"}


@pytest.mark.parametrize("change", ["trim", "replace", "truncate", "truncate_regrow", "remove"])
def test_turn_cache_matches_fresh_after_log_changes(tmp_path, change):
    path = tmp_path / "turns.jsonl"
    turns = [_log_turn(0.4, seq=1, input_tokens=100), _log_turn(0.3, seq=2, input_tokens=200)]
    _write_turns(path, turns)
    cutoff = datetime.now(timezone.utc) - timedelta(days=7)
    cache = TokenUsageLog(path)
    before = cache.history(cutoff)
    assert before == compute_token_usage_history(turns)

    if change == "trim":
        TurnLogger(path, max_turns=1)._trim_sync()
        assert len(_load_turns(path, 7)) == 1
    elif change == "replace":
        replacement = path.with_suffix(".tmp")
        updated_usage = {**turns[0]["usage"], "input_tokens": 999}
        _write_turns(replacement, [{**turns[0], "usage": updated_usage}, turns[1]])
        assert replacement.stat().st_size == path.stat().st_size
        replacement.replace(path)
    elif change == "truncate":
        with path.open("r+b") as stream:
            stream.truncate(len(json.dumps(turns[0])) + 1)
    elif change == "truncate_regrow":
        inode = path.stat().st_ino
        size = path.stat().st_size
        _write_turns(path, [*turns[1:], _log_turn(0.2, seq=3, input_tokens=2222)])
        assert path.stat().st_ino == inode
        assert path.stat().st_size > size
    else:
        path.unlink()

    fresh = compute_token_usage_history(_load_turns(path, 7))
    assert fresh != before
    assert cache.history(cutoff) == fresh


def test_turn_cache_reapplies_rolling_cutoff_and_window_length(tmp_path):
    now = datetime.now(timezone.utc)
    path = tmp_path / "turns.jsonl"
    _write_turns(path, [
        _turn((now - timedelta(days=3)).isoformat(), input_tokens=100),
        _turn((now - timedelta(hours=20)).isoformat(), input_tokens=200),
        _turn((now - timedelta(hours=4)).isoformat(), input_tokens=300),
    ])
    cache = TokenUsageLog(path)
    for days in (1, 7, 1, 7):
        assert cache.history(now - timedelta(days=days)) == compute_token_usage_history(
            _load_turns(path, days),
        )
    # Move the cutoff with no change to the file or requested window length.
    result = cache.history(now + timedelta(hours=5) - timedelta(days=1))
    assert sum(day["input_tokens"] for day in result) == 300


@pytest.mark.parametrize(("existing", "appends"), [(4, (1, 3)), (0, (3,))])
def test_turn_cache_bound_does_not_shorten_chart(tmp_path, existing, appends):
    path = tmp_path / "turns.jsonl"
    turns = [_log_turn(0.3, seq=seq, input_tokens=seq) for seq in range(1, existing + 1)]
    _write_turns(path, turns)
    cache = TokenUsageLog(path, max_records=2)
    cutoff = datetime.now(UTC) - timedelta(days=7)
    assert cache.history(cutoff) == compute_token_usage_history(turns)
    for count in appends:
        appended = [_log_turn(0.2, seq=10 + i, input_tokens=100 + i) for i in range(count)]
        _write_turns(path, appended, mode="a")
        turns.extend(appended)
        for _ in range(2):
            assert cache.history(cutoff) == compute_token_usage_history(turns)
            assert len(cache._tail._records) == 2


@pytest.mark.parametrize("matching", [0, 1])
def test_turn_cache_rereads_nothing_after_reaching_the_start_of_the_log(tmp_path, monkeypatch, matching):
    """Without a record older than the cutoff, the walk ends at the start of the file."""
    path = tmp_path / "turns.jsonl"
    path.write_text('{"type": "other"}\n' * 2_000, encoding="utf-8")
    turns = [_log_turn(0.3, seq=1, input_tokens=10)] * matching
    _write_turns(path, turns, mode="a")
    cutoff = datetime.now(UTC) - timedelta(days=7)
    cache = TokenUsageLog(path)
    assert cache.history(cutoff) == compute_token_usage_history(turns)
    read_range = _jsonl_tail._read_range
    lengths = []

    def track_read(stream, offset, length):
        lengths.append(length)
        return read_range(stream, offset, length)

    monkeypatch.setattr(_jsonl_tail, "_read_range", track_read)
    assert cache.history(cutoff) == compute_token_usage_history(turns)
    assert sum(lengths) <= 2 * _jsonl_tail._CHECK_BYTES


def test_turn_cache_recovers_from_a_failed_read_during_an_append(tmp_path, monkeypatch):
    first, second, third = [_log_turn(0.4 - i / 10, seq=i, input_tokens=i) for i in range(1, 4)]
    path = tmp_path / "turns.jsonl"
    cutoff = datetime.now(UTC) - timedelta(days=7)
    read_range = _jsonl_tail._read_range
    reads = 0

    def fail_one_read(stream, offset, length):
        nonlocal reads
        reads += 1
        if reads == failing_read:
            raise OSError("read failed")
        return read_range(stream, offset, length)

    # Fail each read of the refresh in turn, until one refresh needs no more reads.
    for failing_read in range(1, 50):
        monkeypatch.setattr(_jsonl_tail, "_read_range", read_range)
        _write_turns(path, [first])
        cache = TokenUsageLog(path)
        assert cache.history(cutoff) == compute_token_usage_history([first])
        _write_turns(path, [second, third], mode="a")
        reads = 0
        monkeypatch.setattr(_jsonl_tail, "_read_range", fail_one_read)
        cache.history(cutoff)
        if reads < failing_read:
            break
        assert cache.history(cutoff) == compute_token_usage_history([first, second, third])
    assert 3 < failing_read < 49


def test_turn_cache_discards_a_read_of_a_log_that_shrinks(tmp_path, monkeypatch):
    path = tmp_path / "turns.jsonl"
    first, second = [_log_turn(0.4 - i / 10, seq=i, input_tokens=i) for i in range(1, 3)]
    _write_turns(path, [first, second])
    cutoff = datetime.now(UTC) - timedelta(days=7)
    cache = TokenUsageLog(path)
    read_range = _jsonl_tail._read_range

    def shrink_before_read(stream, offset, length):
        # The reader has already taken the file's size.
        monkeypatch.setattr(_jsonl_tail, "_read_range", read_range)
        _write_turns(path, [first])
        return read_range(stream, offset, length)

    monkeypatch.setattr(_jsonl_tail, "_read_range", shrink_before_read)
    assert cache.history(cutoff) == []
    assert cache.history(cutoff) == compute_token_usage_history([first])


def test_turn_cache_raises_an_unexpected_error_and_recovers(tmp_path, monkeypatch):
    path = tmp_path / "turns.jsonl"
    first, second = [_log_turn(0.4 - i / 10, seq=i, input_tokens=i) for i in range(1, 3)]
    _write_turns(path, [first])
    cutoff = datetime.now(UTC) - timedelta(days=7)
    decode = token_usage_history._decode_turn_usage
    failing = False

    def decode_or_fail(line):
        if failing:
            raise RuntimeError("projection bug")
        return decode(line)

    monkeypatch.setattr(token_usage_history, "_decode_turn_usage", decode_or_fail)
    cache = TokenUsageLog(path)
    assert cache.history(cutoff) == compute_token_usage_history([first])
    _write_turns(path, [second], mode="a")
    failing = True
    with pytest.raises(RuntimeError, match="projection bug"):
        cache.history(cutoff)
    failing = False
    assert cache.history(cutoff) == compute_token_usage_history([first, second])


def test_turn_cache_holds_the_largest_supported_log():
    assert token_usage_history._MAX_CACHED_TURNS > config._TURNS_CAP_MAX * 1.1


@pytest.mark.parametrize("changed_check", ["device", "inode", "head", "tail"])
def test_turn_cache_validates_each_file_identity_check(tmp_path, monkeypatch, changed_check):
    path = tmp_path / "turns.jsonl"
    turns = [_log_turn(0.4 - i / 10, seq=i, input_tokens=i) for i in range(1, 4)]
    # Put turn 3's usage in the final probe block instead of ahead of its trace.
    turns[-1] = {"events": turns[-1]["events"], **turns[-1]}
    _write_turns(path, turns)
    cutoff = datetime.now(UTC) - timedelta(days=7)
    cache = TokenUsageLog(path)
    assert cache.history(cutoff) == compute_token_usage_history(turns)
    original = path.read_bytes()
    original_stat = path.stat()

    index = {"head": 0, "tail": 2}.get(changed_check, 1)
    turns[index]["usage"]["input_tokens"] = 9
    target = path.with_suffix(".tmp") if changed_check == "inode" else path
    _write_turns(target, turns)
    if changed_check == "inode":
        target.replace(path)
        assert path.stat().st_ino != original_stat.st_ino
    else:
        assert path.stat().st_ino == original_stat.st_ino
    if changed_check == "device":
        # Represent the same inode number on a different device without mounts.
        stat = SimpleNamespace(
            st_dev=original_stat.st_dev + 1, st_ino=original_stat.st_ino, st_size=original_stat.st_size,
        )
        monkeypatch.setattr(_jsonl_tail, "os", SimpleNamespace(fstat=lambda _: stat))

    modified = path.read_bytes()
    check_bytes = _jsonl_tail._CHECK_BYTES
    assert len(modified) == len(original)
    assert (modified[:check_bytes] != original[:check_bytes]) == (changed_check == "head")
    assert (modified[-check_bytes:] != original[-check_bytes:]) == (changed_check == "tail")
    assert cache.history(cutoff) == compute_token_usage_history(turns)


@pytest.mark.parametrize("ending", ["partial", "valid", "invalidated"])
def test_turn_cache_replays_only_the_unterminated_last_line(tmp_path, ending):
    path = tmp_path / "turns.jsonl"
    first = _log_turn(0.3, seq=1, input_tokens=10)
    second = _log_turn(0.2, seq=2, input_tokens=20)
    third = _log_turn(0.1, seq=3, input_tokens=30)
    _write_turns(path, [first])
    last_line = json.dumps(second)
    fragment = last_line[:-5] if ending == "partial" else last_line
    with path.open("a", encoding="utf-8") as stream:
        stream.write(fragment)
    cache = TokenUsageLog(path)
    cutoff = datetime.now(UTC) - timedelta(days=7)
    before = [first] if ending == "partial" else [first, second]
    for _ in range(2):
        assert cache.history(cutoff) == compute_token_usage_history(before)

    with path.open("a", encoding="utf-8") as stream:
        if ending == "invalidated":
            stream.write("torn")
        stream.write(last_line[len(fragment):] + "\n" + json.dumps(third) + "\n")
    after = [first, third] if ending == "invalidated" else [first, second, third]
    for _ in range(2):
        assert cache.history(cutoff) == compute_token_usage_history(after)


@pytest.mark.parametrize("change", ["append", "trim"])
def test_turn_cache_reads_one_snapshot_during_a_concurrent_write(tmp_path, monkeypatch, change):
    path = tmp_path / "turns.jsonl"
    first, second, third = [_log_turn(0.4 - i / 10, seq=i, input_tokens=i) for i in range(1, 4)]
    _write_turns(path, [first])
    writer = TurnLogger(path, max_turns=1)
    cache = TokenUsageLog(path)
    cutoff = datetime.now(UTC) - timedelta(days=7)
    assert cache.history(cutoff) == compute_token_usage_history([first])
    writer._append_line(json.dumps(second))
    writer_action = writer._trim_sync if change == "trim" else lambda: writer._append_line(json.dumps(third))

    read_range = _jsonl_tail._read_range

    def write_during_read(stream, offset, length):
        # The reader has already opened the file and snapshotted its size.
        monkeypatch.setattr(_jsonl_tail, "_read_range", read_range)
        writer_action()
        return read_range(stream, offset, length)

    monkeypatch.setattr(_jsonl_tail, "_read_range", write_during_read)
    assert cache.history(cutoff) == compute_token_usage_history([first, second])
    after = [second] if change == "trim" else [first, second, third]
    for _ in range(2):
        assert cache.history(cutoff) == compute_token_usage_history(after)


def test_turn_cache_skips_the_same_records_as_ops(tmp_path):
    path = tmp_path / "turns.jsonl"
    now = datetime.now(UTC)

    def ago(**delta):
        return (now - timedelta(**delta)).isoformat()

    lines = [
        json.dumps(_turn(ago(days=2), input_tokens=1)),
        # A backdated record ends the tail walk, as in _load_turns.
        json.dumps(_turn(ago(days=30), input_tokens=2)),
        "[]",
        "null",
        "{torn",
        json.dumps({"ts": 5, "usage": {"input_tokens": 3}}),
        json.dumps({"ts": now.replace(tzinfo=None).isoformat(), "usage": {"input_tokens": 4}}),
        json.dumps({"timestamp": ago(hours=3), "usage": {"input_tokens": 5}}),
        json.dumps(_turn(ago(hours=2), input_tokens="6", total_cost_usd="7")),
        json.dumps(_turn(ago(hours=1), input_tokens=8)),
        json.dumps(_turn(ago(minutes=1), input_tokens=9))[:-20],
    ]
    path.write_text("\n".join(lines), encoding="utf-8")
    cache = TokenUsageLog(path)
    fresh = compute_token_usage_history(_load_turns(path, 7))
    assert sum(day["turn_count"] for day in fresh) == 2
    # Text isn't a token count or a cost.
    assert sum(day["input_tokens"] for day in fresh) == 8
    assert all(day["total_cost_usd"] is None for day in fresh)
    for _ in range(2):
        assert cache.history(now - timedelta(days=7)) == fresh


def test_concurrent_turn_cache_updates_never_overlap(tmp_path, monkeypatch):
    path = tmp_path / "turns.jsonl"
    turns = [_log_turn(0.3, seq=1, input_tokens=10)]
    _write_turns(path, turns)
    cutoff = datetime.now(UTC) - timedelta(days=7)
    decode = token_usage_history._decode_turn_usage
    first_decoding = Event()
    second_arrived = Event()
    decoded = []

    class ObservedLock:
        def __enter__(self):
            if first_decoding.is_set():
                # Let the first request finish once the second reaches the lock.
                second_arrived.set()
            lock.acquire()

        def __exit__(self, *_):
            lock.release()

    def decode_waiting_for_the_other_request(line):
        decoded.append(line)
        if first_decoding.is_set():
            # Without the lock, the second request reaches this same cache miss.
            second_arrived.set()
        else:
            first_decoding.set()
            assert second_arrived.wait(HANG_GUARD_SECONDS), "second request did not reach the cache"
        return decode(line)

    monkeypatch.setattr(token_usage_history, "_decode_turn_usage", decode_waiting_for_the_other_request)
    cache = TokenUsageLog(path)
    lock = cache._tail._lock
    monkeypatch.setattr(cache._tail, "_lock", ObservedLock())
    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(cache.history, cutoff)
        assert first_decoding.wait(HANG_GUARD_SECONDS), "first request did not start decoding"
        second = executor.submit(cache.history, cutoff)
        results = [request.result(timeout=HANG_GUARD_SECONDS) for request in (first, second)]

    assert results == [compute_token_usage_history(turns)] * 2
    assert len(decoded) == 1
