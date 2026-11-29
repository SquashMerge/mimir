from __future__ import annotations

import json

import pytest

from github_poller_test_support import poller
from mimir_cultivate.worklink.run_state import WorklinkRunState, clear_run_state, save_run_state


def _own_pr(home, *, number=7):
    run = WorklinkRunState(
        issue_id=2252, attempt=1, backend="opencode", compute_name="local_subprocess",
        handle_substrate="controller", handle_identifier="123", branch="worklink/2252",
        base_ref="main", local_base="main", repo="/checkout",
        repo_url="https://github.com/owner/repo.git", test_command=None,
        started_at="2026-11-29T03:43:00Z", phase="ci_wait",
    )
    save_run_state(home, run)
    evidence = home / "state/worklink/evidence/2252-1.json"
    evidence.parent.mkdir(parents=True)
    evidence.write_text(json.dumps({
        "issue": run.issue_id, "attempt": run.attempt, "branch": run.branch,
        "pr_url": f"https://github.com/owner/repo/pull/{number}",
        "head_sha": "a" * 40, "status": "completed",
    }))
    return run


@pytest.mark.parametrize("event_type", [
    "pr_ci_failure", "pr_mergeability_rebase", "pr_mergeability_conflicting",
    "pr_changes_requested_stale", "pr_review", "pr_review_comment", "issue_comment",
])
def test_remediation_dispatch_dropped_with_visible_ownership_note(tmp_path, monkeypatch, capsys, event_type):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    run = _own_pr(tmp_path)
    extras = dict(
        event_type=event_type, repo="owner/repo", number=7, head_sha="b" * 40,
        author="same-bot-as-worklink", pr_state="open",
    )
    poller._emit("rebase, test and push", **extras)
    captured = capsys.readouterr()
    notice = json.loads(captured.out)
    assert notice["signal"] == "pr_remediation_worklink_owned"
    assert "Worklink owns this PR" in notice["reason"]
    assert "prompt" not in notice
    assert "Worklink owns this PR" in captured.err

    clear_run_state(tmp_path, run.issue_id)
    poller._emit("rebase, test and push", **extras)
    event = json.loads(capsys.readouterr().out)
    assert "rebase, test and push" in event["prompt"]
    assert event["event_type"] == event_type


def test_unowned_pr_remediation_dispatch_is_unchanged(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    _own_pr(tmp_path, number=8)
    poller._emit("unowned remediation", event_type="pr_ci_failure", repo="owner/repo", number=7, head_sha="a" * 40)
    assert "unowned remediation" in json.loads(capsys.readouterr().out)["prompt"]
