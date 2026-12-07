"""Cgroup counters are optional host evidence, never a prerequisite."""

from __future__ import annotations

from pathlib import Path

import pytest

from mimir_cultivate import oom


def test_oom_delta(memory_events):
    before = oom.read_oom_kill()
    memory_events.write_text("oom_kill 5\n")
    assert oom.oom_kill_delta(before) == 2
    report = oom.oom_report(2)
    assert report["oom_killed"] == 2
    assert report["diagnostics"] == report["summary"] == oom.OOM_DIAGNOSTIC
    assert "during this run" in report["diagnostics"]
    assert "not a code failure" not in report["diagnostics"]
    assert "If this run's own output shows no compiler or test error" in report["diagnostics"]
    assert report["remediation_guidance"] == oom.OOM_REMEDIATION


@pytest.mark.parametrize("contents", ["", "oom 4\n", "oom_kill invalid", "oom_kill -1",
                                      "oom_kill", "oom_kill 1 extra", "\udcff"])
def test_oom_bad_counter_unknown(memory_events, contents):
    memory_events.write_bytes(contents.encode("utf-8", "surrogateescape"))
    assert oom.read_oom_kill() is None
    assert oom.oom_kill_delta(3) == 0
    assert oom.oom_report(0) == {}


@pytest.mark.parametrize("failure", ["missing", "unreadable"])
def test_oom_unavailable_unknown(memory_events, monkeypatch, failure):
    if failure == "missing":
        memory_events.unlink()
    else:
        original = Path.read_text

        def unreadable(path, *args, **kwargs):
            if path == memory_events:
                raise PermissionError("fixture")
            return original(path, *args, **kwargs)

        monkeypatch.setattr(Path, "read_text", unreadable)
    assert oom.read_oom_kill() is None
    assert oom.oom_report(oom.oom_kill_delta(3)) == {}


def test_oom_no_increase_or_unknown_baseline(memory_events):
    assert oom.oom_kill_delta(3) == 0
    assert oom.oom_kill_delta(5) == 0  # cgroup replaced/reset
    assert oom.oom_kill_delta(None) == 0


def test_oom_report_preserves_diagnostics_without_duplicate_notice():
    own = "error[E0308]: mismatched types\n"
    report = oom.oom_report(2, diagnostics=own)
    assert report["diagnostics"] == report["summary"] == oom.OOM_DIAGNOSTIC + "\n" + own
    assert oom.oom_report(2, diagnostics=report["diagnostics"]) == report
