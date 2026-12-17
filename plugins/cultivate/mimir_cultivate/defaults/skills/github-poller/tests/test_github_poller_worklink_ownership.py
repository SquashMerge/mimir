from __future__ import annotations

from datetime import UTC, datetime, timedelta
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
        remediation=True, event_type=event_type, repo="owner/repo", number=7, head_sha="b" * 40,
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


def test_inactive_worklink_run_does_not_fence_other_pr(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    _own_pr(tmp_path, number=8)
    poller._emit("remediation", remediation=True, event_type="pr_ci_failure",
                 repo="owner/repo", number=7, head_sha="a" * 40)
    assert "remediation" in json.loads(capsys.readouterr().out)["prompt"]


def test_active_worklink_run_does_not_fence_review_conversation(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    _own_pr(tmp_path)
    poller._emit("Reply to the thread", event_type="pr_review_comment", repo="owner/repo",
                 number=7, head_sha="a" * 40)
    assert "Reply to the thread" in json.loads(capsys.readouterr().out)["prompt"]


@pytest.mark.parametrize("previously_debounced", [False, True])
def test_pr_remediation_changes_requested_can_triage_while_worklink_owns_pr(
    tmp_path, monkeypatch, capsys, previously_debounced,
):
    from mimir_cultivate.worklink.pr_ownership import record_review_handoff

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", "bot")
    run = _own_pr(tmp_path)
    head, base = "a" * 40, "b" * 40
    url = "https://github.com/owner/repo/pull/7"
    pr = {
        "number": 7, "html_url": url, "title": "A Worklink fix",
        "user": {"login": "bot"}, "head": {"sha": head, "ref": "worklink/2252",
                                         "repo": {"full_name": "owner/repo"}},
        "base": {"ref": "main"},
    }
    reviews = [{
        "user": {"login": "reviewer"}, "state": "CHANGES_REQUESTED",
        "commit_id": head, "submitted_at": "2026-12-08T14:51:00Z",
    }]
    now = datetime(2026, 12, 8, 14, 52, tzinfo=UTC)

    def api(endpoint, token):
        if endpoint.endswith("/reviews"):
            return reviews
        if "/commits/" in endpoint:
            return {"commit": {"committer": {"date": "2026-12-08T13:49:00Z"}}}
        return [pr]

    monkeypatch.setattr(poller, "_gh_api", api)
    monkeypatch.setattr(poller, "_remediation_logs", lambda *a: "")
    monkeypatch.setattr(poller, "_review_recovery_state", lambda *a, **kw: None)
    prior = {}
    if previously_debounced:
        prior["7"] = {"head_sha": head, "base_sha": base, "attempts": 1, "last_reminded_at": now.isoformat()}
    count, cursor = poller._check_own_changes_requested("owner/repo", "token", "bot", prior, now=now)
    if previously_debounced:
        assert count == 0 and cursor == prior
    else:
        assert count == 1
        event = json.loads(capsys.readouterr().out)
        assert event["event_type"] == "pr_changes_requested_stale" and event["pr_remediation_review"]

    handoff = now + timedelta(seconds=1)
    record_review_handoff(tmp_path, url, head, handoff.isoformat())
    clear_run_state(tmp_path, run.issue_id)
    count, cursor = poller._check_own_changes_requested("owner/repo", "token", "bot", cursor, now=handoff)
    assert count == 1
    assert cursor["7"]["rearmed_at"] == handoff.isoformat()
    assert json.loads(capsys.readouterr().out)["event_type"] == "pr_changes_requested_stale"

    count, repeated = poller._check_own_changes_requested("owner/repo", "token", "bot", cursor, now=handoff)
    assert count == 0 and repeated == cursor
