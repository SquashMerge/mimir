from __future__ import annotations

import json
import hashlib
import os
from pathlib import Path
import subprocess
import sys
from typing import Sequence

import pytest

pytest.importorskip("mimir_cultivate", reason="repository-bound merge closure requires Cultivate")

from mimir_cultivate.worklink import merge_closure as closure
from mimir_cultivate.worklink import dispatch_failures
from mimir_cultivate.worklink.dispatch_failures import (
    autonomous_dispatch_block_reason,
    dispatch_failure_state_dir,
    load_failure_state,
)


@pytest.fixture(autouse=True)
def selected_repository_provider(monkeypatch: pytest.MonkeyPatch):
    from mimir.plugins.core import policy_scope
    from mimir.plugins.manager import load_plugins

    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    with policy_scope(load_plugins(enable="cultivate").policy):
        yield


HISTORICAL_IDS = (1295, 1296, 1297, 1298, 1299, 1300, 1301, 1762, 1780, 1781, 1766)
PR_URL = "https://github.com/example/project/pull/42"
MERGED_AT = "2026-09-20T12:00:00Z"
MERGE_SHA = "abcdef1234567890"


def cp(returncode: int = 0, stdout: str = "", stderr: str = "") -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess([], returncode, stdout, stderr)


def configured_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path]:
    home = tmp_path / "home"
    repo = tmp_path / "repo"
    home.mkdir(parents=True)
    repo.mkdir()
    (home / "worklink.yaml").write_text("repository: example/project\n", encoding="utf-8")
    (home / "repositories.yaml").write_text(
        "repositories:\n"
        "  - slug: example/project\n"
        f"    root: {repo}\n"
        "    mode: rw\n"
        "    origin: https://github.com/example/project.git\n"
        "    base_branch: main\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("WORKLINK_REPO", str(repo))
    monkeypatch.delenv("MIMIR_WORKLINK_REPO", raising=False)
    return home, repo


def git_runner(repo: Path):
    def run(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if list(args)[-2:] == ["rev-parse", "--show-toplevel"]:
            return cp(stdout=f"{repo}\n")
        if list(args)[-3:] == ["remote", "get-url", "origin"]:
            return cp(stdout="https://github.com/example/project.git\n")
        return cp(1, stderr="unexpected git command")

    return run


class Tracker:
    def __init__(
        self,
        issue_id: int,
        *,
        labels: set[str] | None = None,
        comments: list[str] | None = None,
        comment_visible: bool = True,
        close_visible: bool = True,
    ) -> None:
        self.issue_id = issue_id
        self.status = "open"
        self.labels = labels or {"worklink:review"}
        self.comments = comments or []
        self.comment_visible = comment_visible
        self.close_visible = close_visible
        self.description = ""
        self.calls: list[list[str]] = []

    def snapshot(self) -> dict[str, object]:
        return {
            "id": self.issue_id,
            "number": self.issue_id,
            "status": self.status,
            "closed": self.status == "closed",
            "labels": sorted(self.labels),
            "comments": list(self.comments),
            "parent_id": None,
            "description": self.description,
        }

    def __call__(self, args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        args = list(args)
        self.calls.append(args)
        command = args[1:]
        if command[:2] == ["issue", "list"]:
            rows = [{"id": self.issue_id}] if self.status == "open" else []
            return cp(stdout=json.dumps(rows))
        if command[:2] == ["issue", "show"]:
            return cp(stdout=json.dumps(self.snapshot()))
        if command[:2] == ["issue", "comment"]:
            if self.comment_visible:
                self.comments.append(command[3])
            return cp()
        if command[:2] == ["issue", "close"]:
            if self.close_visible:
                self.status = "closed"
            return cp()
        if command[:2] == ["issue", "unlabel"]:
            self.labels.discard(command[3])
            return cp()
        if command[:2] == ["locks", "list"]:
            return cp(stdout='{"locks":[]}')
        return cp(1, stderr="unexpected tracker command")


def forge(issue_id: int, *, body: str | None = None, state: str = "closed", merged: bool = True,
          base: str = "main", slug: str = "example/project", merge_sha: str | None = None,
          head_sha: str = "a" * 40):
    payload = {
        "number": 42,
        "html_url": PR_URL,
        "body": body if body is not None else f"Closes chainlink-{issue_id}.\n\nWorklink evidence.",
        "state": state,
        "draft": False,
        "merged": merged,
        "merged_at": MERGED_AT if merged else None,
        "merge_commit_sha": MERGE_SHA if merged else merge_sha,
        "base": {"repo": {"full_name": slug}, "ref": base},
        "head": {"sha": head_sha},
    }

    def run(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        assert list(args) == ["gh", "api", "repos/example/project/pulls/42"]
        return cp(stdout=json.dumps(payload))

    return run


def evidence(home: Path, issue_id: int, *, url: str = PR_URL, attempt: int = 1,
             status: str = "completed", base_ref: str = "main", review_ready: bool | None = None) -> Path:
    directory = home / "state" / "worklink" / "evidence"
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{issue_id}-{attempt}.json"
    payload = {
        "issue": issue_id,
        "attempt": attempt,
        "status": status,
        "pr_url": url,
        "base_ref": base_ref,
    }
    if review_ready is not None:
        payload["review_ready"] = review_ready
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def unresolved_reasons(home: Path) -> list[str]:
    notices = load_failure_state(dispatch_failure_state_dir(home))["merge_reconciliations"]["notices"]
    return [entry["reason"] for entry in notices.values() if not entry["resolved"]]


@pytest.mark.parametrize("base", ["main", "feature/plugins", "release/next"])
def test_any_branch_merge_closes_with_actual_base_and_tombstone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, base: str,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 2014, base_ref=base)
    tracker = Tracker(2014)

    outcomes = closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(2014, base=base),
        git_runner=git_runner(repo),
    )

    assert [outcome.issue_id for outcome in outcomes] == [2014]
    assert f"completion base {base}." in tracker.comments[-1]
    assert [call[2] for call in tracker.calls if call[1:3] in (
        ["issue", "comment"], ["issue", "close"], ["issue", "unlabel"],
    )] == ["comment", "close", "unlabel"]
    intent = next(iter(load_failure_state(dispatch_failure_state_dir(home))[
        "merge_reconciliations"]["intents"].values()))
    assert intent["result_finalized"] is True
    assert intent["audit_text"] == tracker.comments[-1]


def test_verified_merge_closure_reclaims_outputs_immediately(tmp_path, monkeypatch):
    home, repo = configured_home(tmp_path, monkeypatch)

    def git(*args):
        subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True)

    git("init", "-qb", "main")
    git("remote", "add", "origin", "https://github.com/example/project.git")
    (repo / ".gitignore").write_text("target/\n")
    git("add", ".gitignore")
    git("-c", "user.name=Test", "-c", "user.email=test@example.test", "commit", "-qm", "base")
    attempt = repo / ".worklink/2014-1"
    (repo / ".worklink").mkdir()
    git("clone", "-q", str(repo), str(attempt))
    source = attempt / "source.py"
    source.write_text("Retained source\n")
    (attempt / "target").mkdir()
    (attempt / "target/build").write_text("build output")
    record = evidence(home, 2014)
    tracker = Tracker(2014)

    def reconcile(*, dry_run=False):
        return closure.reconcile_merged_leaves(
            home, chainlink_runner=tracker, gh_runner=forge(2014),
            git_runner=git_runner(repo), dry_run=dry_run,
        )

    assert reconcile(dry_run=True)
    assert (attempt / "target/build").exists()
    assert reconcile()
    assert tracker.status == "closed"
    assert not (attempt / "target").exists()
    assert source.read_text() == "Retained source\n"
    assert (attempt / ".git/HEAD").exists()
    assert record.exists()


@pytest.mark.parametrize(("target", "pr_base", "evidence_base"), [
    ("feature/plugins", "main", "feature/plugins"),
    ("main", "feature/plugins", "main"),
    ("../invalid", "release/next", "feature/plugins"),
])
def test_merge_does_not_compare_target_or_evidence_base(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, target: str,
    pr_base: str, evidence_base: str,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 2000, base_ref=evidence_base)
    tracker = Tracker(2000)
    tracker.description = f"Worklink notes:\n- Target branch: {target}\n"
    assert [item.issue_id for item in closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(2000, base=pr_base),
        git_runner=git_runner(repo),
    )] == [2000]
    assert tracker.status == "closed"
    assert unresolved_reasons(home) == []
    assert f"completion base {pr_base}." in tracker.comments[-1]


@pytest.mark.parametrize("base", ["main", "feature/plugins", "release/next"])
def test_open_pr_has_only_held_pr_notice_and_no_tracker_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, base: str,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 2449, base_ref="different/evidence")
    tracker = Tracker(2449)
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker,
        gh_runner=forge(2449, state="open", merged=False, base=base),
        git_runner=git_runner(repo),
    ) == []
    assert unresolved_reasons(home) == ["pr_open"]
    assert dispatch_failures.pending_merge_reconciliation_notices(
        dispatch_failure_state_dir(home)
    ) == []
    assert tracker.status == "open"
    assert not [call for call in tracker.calls if call[1:3] in (
        ["issue", "comment"], ["issue", "close"], ["issue", "unlabel"],
    )]


def test_closed_unmerged_nondefault_base_archives_without_notice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    path = evidence(home, 2012, base_ref="feature/plugins")
    tracker = Tracker(2012)
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker,
        gh_runner=forge(2012, state="closed", merged=False, base="feature/plugins"),
        git_runner=git_runner(repo),
    ) == []
    assert unresolved_reasons(home) == []
    assert tracker.status == "open"
    assert path.with_suffix(".json.closed-unmerged").exists()


def test_pending_intent_revalidates_nondefault_branch_merge_before_close(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    path = evidence(home, 2006, base_ref="feature/plugins")
    tracker = Tracker(2006)
    _, audit = _seed_intent(
        home, 2006, path, stage="audit_confirmed", base_ref="feature/plugins",
    )
    tracker.comments.append(audit)
    assert [item.issue_id for item in closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(2006, base="feature/plugins"),
        git_runner=git_runner(repo),
    )] == [2006]
    assert [call[2] for call in tracker.calls if call[1:3] in (
        ["issue", "comment"], ["issue", "close"], ["issue", "unlabel"],
    )] == ["close", "unlabel"]


def test_pending_intent_does_not_compare_target_or_evidence_base(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    path = evidence(home, 2007, base_ref="main")
    tracker = Tracker(2007)
    tracker.description = "Worklink notes:\n- Target branch: main\n"
    _, audit = _seed_intent(
        home, 2007, path, stage="audit_confirmed", base_ref="feature/plugins",
    )
    tracker.comments.append(audit)
    assert [item.issue_id for item in closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(2007, base="feature/plugins"),
        git_runner=git_runner(repo),
    )] == [2007]
    assert tracker.status == "closed"
    assert unresolved_reasons(home) == []
    assert tracker.comments == [audit]


@pytest.mark.parametrize("issue_id", HISTORICAL_IDS)
def test_canonical_historical_leaf_closes_audit_first(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, issue_id: int,
) -> None:
    """Historical IDs are synthetic positive fixtures, not payload replays."""
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, issue_id)
    tracker = Tracker(issue_id)

    outcomes = closure.reconcile_merged_leaves(
        home,
        chainlink_runner=tracker,
        gh_runner=forge(issue_id),
        git_runner=git_runner(repo),
    )

    assert [outcome.issue_id for outcome in outcomes] == [issue_id]
    mutations = [call[2] for call in tracker.calls if call[1] == "issue" and call[2] in {"comment", "close", "unlabel"}]
    assert mutations == ["comment", "close", "unlabel"]
    audit = tracker.comments[-1]
    assert audit.startswith("WORKLINK_CLOSED v1 ")
    assert f"Chainlink #{issue_id} complete via PR {PR_URL}." in audit
    assert f"Merged at {MERGED_AT}; merge commit {MERGE_SHA}; completion base main." in audit
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(issue_id), git_runner=git_runner(repo),
    ) == []
    rerun_mutations = [
        call[2] for call in tracker.calls
        if call[1] == "issue" and call[2] in {"comment", "close", "unlabel"}
    ]
    assert rerun_mutations == ["comment", "close", "unlabel"]


def test_reconciler_close_retires_incident_and_unblocks_dispatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    issue_id = 1790
    evidence(home, issue_id)
    tracker = Tracker(issue_id)
    state_dir = dispatch_failure_state_dir(home)
    dispatch_failures.record_failure(
        state_dir, issue_id=issue_id, attempt=1, exit_status=1,
        error="worker timed out", log_path="worker.log",
    )

    outcomes = closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(issue_id),
        git_runner=git_runner(repo),
    )

    assert [outcome.issue_id for outcome in outcomes] == [issue_id]
    assert load_failure_state(state_dir)["issues"][str(issue_id)]["active"] is False
    assert autonomous_dispatch_block_reason(state_dir, issue_id) is None


def test_reconciler_close_does_not_retire_a_newer_incident(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    issue_id = 1791
    evidence(home, issue_id)
    tracker = Tracker(issue_id)
    state_dir = dispatch_failure_state_dir(home)
    old = dispatch_failures.record_failure(
        state_dir, issue_id=issue_id, attempt=1, exit_status=1,
        error="old failure", log_path="old.log",
    )
    exact_resolver = dispatch_failures.resolve_failure_if_current

    def fail_again_before_resolution(
        target_dir: Path, target_issue_id: int, signature: str, occurrence_id: str,
    ) -> bool:
        dispatch_failures.record_failure(
            target_dir, issue_id=target_issue_id, attempt=2, exit_status=1,
            error="new failure", log_path="new.log",
        )
        return exact_resolver(
            target_dir, target_issue_id, signature, occurrence_id,
        )

    monkeypatch.setattr(closure, "resolve_failure_if_current", fail_again_before_resolution)

    outcomes = closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(issue_id),
        git_runner=git_runner(repo),
    )

    current = load_failure_state(state_dir)["issues"][str(issue_id)]
    assert [outcome.issue_id for outcome in outcomes] == [issue_id]
    assert current["active"] is True
    assert current["signature"] != old["signature"]
    assert autonomous_dispatch_block_reason(state_dir, issue_id) is not None


def test_closed_issue_sweep_retires_incident_idempotently(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    issue_id = 1792
    tracker = Tracker(issue_id, labels={"triage"})
    tracker.status = "closed"
    state_dir = dispatch_failure_state_dir(home)
    dispatch_failures.record_failure(
        state_dir, issue_id=issue_id, attempt=1, exit_status=1,
        error="manually closed work failed", log_path=None,
    )

    for _ in range(2):
        assert closure.reconcile_merged_leaves(
            home, chainlink_runner=tracker, gh_runner=lambda args: cp(1),
            git_runner=git_runner(repo),
        ) == []

    assert load_failure_state(state_dir)["issues"][str(issue_id)]["active"] is False
    assert autonomous_dispatch_block_reason(state_dir, issue_id) is None
    assert not [call for call in tracker.calls if call[1:3] == ["issue", "show"]]


def test_closed_issue_sweep_leaves_open_incident_active(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    issue_id = 1793
    tracker = Tracker(issue_id, labels={"triage"})
    state_dir = dispatch_failure_state_dir(home)
    dispatch_failures.record_failure(
        state_dir, issue_id=issue_id, attempt=1, exit_status=1,
        error="still actionable", log_path=None,
    )

    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=lambda args: cp(1),
        git_runner=git_runner(repo),
    ) == []

    assert load_failure_state(state_dir)["issues"][str(issue_id)]["active"] is True
    assert autonomous_dispatch_block_reason(state_dir, issue_id) is not None


def test_closed_issue_sweep_bounds_retirements_and_tracker_calls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    state_dir = dispatch_failure_state_dir(home)
    issue_ids = (1794, 1795, 1796)
    for issue_id in issue_ids:
        dispatch_failures.record_failure(
            state_dir, issue_id=issue_id, attempt=1, exit_status=1,
            error=f"failure {issue_id}", log_path=None,
        )
    calls: list[list[str]] = []

    def tracker(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        command = list(args)
        calls.append(command)
        assert command[1:3] == ["issue", "list"]
        return cp(stdout="[]")

    monkeypatch.setattr(closure, "MAX_INCIDENT_RETIREMENTS_PER_SWEEP", 2)

    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=lambda args: cp(1),
        git_runner=git_runner(repo),
    ) == []

    entries = load_failure_state(state_dir)["issues"]
    assert [entries[str(issue_id)]["active"] for issue_id in issue_ids] == [False, False, True]
    assert len(calls) == 1


@pytest.mark.parametrize("body", ["", "Closes chainlink-1295.\n\nLegacy body.", "Partial work remains. Fixes #7"])
def test_body_is_not_closure_input(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, body: str,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 1295, review_ready=True)
    tracker = Tracker(1295)
    assert [item.issue_id for item in closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(1295, body=body),
        git_runner=git_runner(repo),
    )] == [1295]


def test_null_body_closes_from_publication(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 1295, review_ready=True)
    tracker = Tracker(1295)
    base_forge = forge(1295, body="")

    def null_body_forge(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        payload = json.loads(base_forge(args).stdout)
        payload["body"] = None
        return cp(stdout=json.dumps(payload))

    assert [item.issue_id for item in closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=null_body_forge, git_runner=git_runner(repo),
    )] == [1295]


@pytest.mark.parametrize(("status", "ready"), [("failed", False), ("failed", True), ("completed", False)])
def test_unready_latest_attempt_cannot_close(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: str, ready: bool,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 1295, attempt=1, review_ready=True)
    evidence(home, 1295, attempt=2, status=status, review_ready=ready)
    tracker = Tracker(1295)
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(1295, body=""), git_runner=git_runner(repo),
    ) == []
    assert tracker.status == "open"


@pytest.mark.parametrize(("status", "label", "outcome", "reason"), [
    ("completed", "worklink:in-progress", None, None),
    ("blocked", "worklink:blocked", "ready_actor_unattested",
     "CI was not observed: ready PR actor reviewer is not trusted or attestation unavailable"),
    ("blocked", "worklink:blocked", "pr_closed_or_merged",
     f"CI was not observed for {PR_URL} at head {'a' * 40}: CI PR is closed or merged"),
])
def test_merged_ci_phase_leaf_closes_and_clears_lifecycle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: str, label: str,
    outcome: str | None, reason: str | None,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    path = evidence(home, 2069, status=status, review_ready=False if status == "blocked" else None)
    payload = json.loads(path.read_text())
    payload.update(gate_mode="ci", head_sha="a" * 40)
    if outcome:
        payload.update(ci_outcome=outcome, blocked_reason=reason)
    path.write_text(json.dumps(payload))
    tracker = Tracker(2069, labels={label})
    assert [outcome.issue_id for outcome in closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(2069), git_runner=git_runner(repo),
    )] == [2069]
    assert tracker.status == "closed"
    assert label not in tracker.labels
    assert unresolved_reasons(home) == []


@pytest.mark.parametrize("outcome", ["review_changes_requested", "ci_starved_exhausted"])
def test_ci_yielded_publication_closes_after_head_advances(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outcome: str,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    path = evidence(home, 2069, status="blocked", review_ready=False)
    payload = json.loads(path.read_text())
    path.write_text(json.dumps({**payload, "gate_mode": "ci", "head_sha": "a" * 40,
                                "ci_outcome": outcome, "blocked_reason": "CI hold yielded"}))
    tracker = Tracker(2069, labels={"worklink:blocked"})
    run = git_runner(repo)
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(2069, state="open", merged=False, head_sha="b" * 40),
        git_runner=run,
    ) == []
    assert tracker.status == "open" and "worklink:blocked" in tracker.labels

    assert [outcome.issue_id for outcome in closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(2069, head_sha="b" * 40), git_runner=run,
    )] == [2069]
    assert tracker.status == "closed" and "worklink:blocked" not in tracker.labels


def test_ci_yield_does_not_qualify_different_pr(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    path = evidence(home, 2069, url="https://github.com/example/project/pull/43", status="blocked", review_ready=False)
    path.write_text(json.dumps({**json.loads(path.read_text()), "gate_mode": "ci", "head_sha": "b" * 40,
                                "ci_outcome": "review_changes_requested"}))
    tracker = Tracker(2069, labels={"worklink:blocked"})
    with pytest.raises(closure.ClosureReadError, match="^association_changed$"):
        closure._revalidate(
            home, 2069, PR_URL, repository=closure.resolve_completion_repository(home, runner=git_runner(repo)),
            gh_bin="gh", chainlink_runner=tracker, gh_runner=forge(2069),
        )
    assert tracker.status == "open" and "worklink:blocked" in tracker.labels


@pytest.mark.parametrize("defect", [
    "not_merged", "head", "missing_outcome", "unrelated_outcome", "review_ready", "gate", "other_label", "competing_label",
])
def test_ci_phase_merge_refuses_unqualified_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, defect: str,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    path = evidence(home, 2069, status="blocked", review_ready=False)
    payload = json.loads(path.read_text())
    payload.update(gate_mode="ci", head_sha="a" * 40, ci_outcome="ready_actor_unattested",
                   blocked_reason="ready PR actor reviewer is not trusted or attestation unavailable")
    if defect == "head":
        payload["head_sha"] = "b" * 40
    if defect == "missing_outcome":
        del payload["ci_outcome"]
    if defect == "unrelated_outcome":
        payload.update(ci_outcome="error", blocked_reason="Unrelated failure")
    if defect == "review_ready":
        payload["review_ready"] = True
    if defect == "gate":
        payload["gate_mode"] = "local"
    path.write_text(json.dumps(payload))
    labels = ({"worklink:ready"} if defect == "other_label" else
              {"worklink:blocked", "worklink:ready"} if defect == "competing_label" else
              {"worklink:blocked"})
    tracker = Tracker(2069, labels=labels)
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(2069, state="open", merged=False) if defect == "not_merged" else forge(2069),
        git_runner=git_runner(repo),
    ) == []
    assert tracker.status == "open"


def test_publication_url_is_authoritative(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 1295, url="https://github.com/example/project/pull/43", review_ready=True)
    tracker = Tracker(1295, comments=[f"draft PR opened: {PR_URL}"])
    issue = closure.IssueSnapshot(1295, "open", frozenset({"worklink:review"}), tuple(tracker.comments), None)
    association = closure.discover_associations(home, issue)
    pr = closure.read_pr_snapshot(PR_URL, gh_bin="gh", runner=forge(1295, body=""))
    repository = closure.resolve_completion_repository(home, runner=git_runner(repo))
    assert closure._validate_qualification(
        issue=issue, pr=pr, association=association, repository=repository,
    ) == "association_changed"
    assert tracker.status == "open"


def test_evidence_association_selects_latest_publication(tmp_path: Path) -> None:
    issue = closure.IssueSnapshot(7, "open", frozenset({"worklink:review"}), (), None)
    evidence(tmp_path, 7, url=PR_URL, attempt=1)
    evidence(tmp_path, 7, url="https://github.com/example/project/pull/43", attempt=2)
    association = closure.discover_associations(tmp_path, issue)
    assert association.reason is None
    assert association.pr_url == "https://github.com/example/project/pull/43"


@pytest.mark.parametrize("invalid", [None, "pr_url", "review_ready"])
def test_lease_wait_ending_is_unpublished_and_does_not_poison_later_merge(tmp_path, invalid):
    issue = closure.IssueSnapshot(7, "open", frozenset({"worklink:review"}), (), None)
    path = evidence(tmp_path, 7, attempt=1, url=None, review_ready=False)
    payload = json.loads(path.read_text())
    payload["status"] = "lease_wait"
    if invalid is not None:
        payload[invalid] = PR_URL if invalid == "pr_url" else True
    path.write_text(json.dumps(payload))
    latest = evidence(tmp_path, 7, attempt=2, url=PR_URL, review_ready=True)
    if invalid is not None:
        with pytest.raises(closure.ClosureReadError, match="lease wait release cannot"):
            closure.discover_associations(tmp_path, issue)
    else:
        association = closure.discover_associations(tmp_path, issue)
        assert association.pr_url == PR_URL
        assert association.completed_evidence_paths == (latest,)


def test_latest_attempt_uses_number_not_filename_order(tmp_path: Path) -> None:
    issue = closure.IssueSnapshot(7, "open", frozenset({"worklink:review"}), (), None)
    evidence(tmp_path, 7, attempt=2, url=PR_URL, review_ready=True)
    latest = "https://github.com/example/project/pull/43"
    evidence(tmp_path, 7, attempt=10, url=latest, review_ready=True)
    assert closure.discover_associations(tmp_path, issue).pr_url == latest


@pytest.mark.parametrize("defect", [
    "filename", "json", "issue", "attempt", "status", "url", "base",
])
def test_malformed_active_evidence_refuses_without_tracker_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, defect: str,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    path = evidence(home, 7)
    if defect == "filename":
        path.rename(path.with_name("7-not-an-attempt.json"))
    elif defect == "json":
        path.write_text("{", encoding="utf-8")
    else:
        payload = json.loads(path.read_text(encoding="utf-8"))
        field, value = {
            "issue": ("issue", 8),
            "attempt": ("attempt", 2),
            "status": ("status", "unknown"),
            "url": ("pr_url", "https://github.com/example/project/pull/042"),
            "base": ("base_ref", 42),
        }[defect]
        payload[field] = value
        path.write_text(json.dumps(payload), encoding="utf-8")
    tracker = Tracker(7)
    forge_called = False

    def gh(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        nonlocal forge_called
        forge_called = True
        return cp()

    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=gh, git_runner=git_runner(repo),
    ) == []
    assert not forge_called
    assert not [
        call for call in tracker.calls
        if call[1:3] in (["issue", "comment"], ["issue", "close"], ["issue", "unlabel"])
    ]
    notices = load_failure_state(
        dispatch_failure_state_dir(home)
    )["merge_reconciliations"]["notices"]
    assert len([entry for entry in notices.values() if not entry["resolved"]]) == 1


def test_duplicate_active_evidence_with_same_url_remains_qualifying(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 8, attempt=1)
    evidence(home, 8, attempt=2)
    tracker = Tracker(8)

    outcomes = closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(8), git_runner=git_runner(repo),
    )

    assert [outcome.issue_id for outcome in outcomes] == [8]
    assert [
        call[2] for call in tracker.calls
        if call[1] == "issue" and call[2] in {"comment", "close", "unlabel"}
    ] == ["comment", "close", "unlabel"]


def test_comment_associations_are_not_authority(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    tracker = Tracker(9, comments=[f"WORKLINK_EVIDENCE issue=9 attempt=1 pr_url={PR_URL}"])
    outcomes = closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker,
        gh_runner=forge(9, body="Ordinary mention of chainlink #9."),
        git_runner=git_runner(repo),
    )
    assert outcomes == []
    assert tracker.status == "open"
    notices = load_failure_state(dispatch_failure_state_dir(home))["merge_reconciliations"]["notices"]
    assert not notices


def test_unrelated_open_issue_is_silently_excluded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    tracker = Tracker(8, labels={"triage"})
    called = False

    def unexpected_forge(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        nonlocal called
        called = True
        return cp(1)

    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=unexpected_forge,
        git_runner=git_runner(repo),
    ) == []
    assert not called
    state = load_failure_state(dispatch_failure_state_dir(home))
    assert state["merge_reconciliations"]["notices"] == {}


def test_open_pr_records_facts_and_waits_for_repeated_reconciliation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 12)
    tracker = Tracker(12)
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker,
        gh_runner=forge(12, state="open", merged=False, merge_sha=MERGE_SHA),
        git_runner=git_runner(repo),
    ) == []
    assert tracker.status == "open"
    assert (home / "state" / "worklink" / "evidence" / "12-1.json").is_file()
    state = load_failure_state(dispatch_failure_state_dir(home))
    notice = next(iter(state["merge_reconciliations"]["notices"].values()))
    assert notice["reason"] == "pr_open"
    assert notice["retriable"] is True
    assert notice["observations"] == 1
    assert notice["facts"] == {
        "pr_url": PR_URL, "pr_state": "open", "pr_draft": False,
        "pr_head_sha": "a" * 40, "pr_base_ref": "main",
        "pr_merge_commit_sha": None, "pr_merged_at": None,
        "issue_lifecycle_labels": ["worklink:review"],
    }
    assert dispatch_failures.pending_merge_reconciliation_notices(
        dispatch_failure_state_dir(home)
    ) == []
    for _ in range(dispatch_failures.MERGE_RETRY_PASSES - 1):
        closure.reconcile_merged_leaves(
            home, chainlink_runner=tracker,
            gh_runner=forge(12, state="open", merged=False), git_runner=git_runner(repo),
        )
    assert [entry["delivery_key"] for entry in
            dispatch_failures.pending_merge_reconciliation_notices(
                dispatch_failure_state_dir(home))] == [notice["delivery_key"]]


def test_persistent_identity_mismatch_is_terminal_and_deduplicated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 121)
    tracker = Tracker(121)
    for _ in range(2):
        closure.reconcile_merged_leaves(
            home, chainlink_runner=tracker,
            gh_runner=forge(121, slug="other/project"), git_runner=git_runner(repo),
        )
    state_dir = dispatch_failure_state_dir(home)
    [notice] = dispatch_failures.pending_merge_reconciliation_notices(state_dir)
    assert notice["reason"] == "repository_identity_mismatch"
    assert notice["retriable"] is False
    assert notice["facts"]["pr_state"] == "merged"
    assert notice["facts"]["pr_merge_commit_sha"] == MERGE_SHA
    assert notice["facts"]["pr_merged_at"] == MERGED_AT
    assert notice["facts"]["issue_lifecycle_labels"] == ["worklink:review"]
    assert dispatch_failures.mark_merge_reconciliation_notified(state_dir, notice["delivery_key"])
    closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(121, slug="other/project"),
        git_runner=git_runner(repo),
    )
    assert dispatch_failures.pending_merge_reconciliation_notices(state_dir) == []


def test_active_attempt_is_silent_and_forge_read_failures_are_held_for_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 122)
    tracker = Tracker(122, labels={"worklink:in-progress"})
    state_dir = dispatch_failure_state_dir(home)
    closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(122), git_runner=git_runner(repo),
    )
    # Main's active-attempt publication ownership suppresses this notice
    # entirely; only the later forge-read failure is held for retry.
    assert not load_failure_state(state_dir)["merge_reconciliations"]["notices"]
    assert dispatch_failures.pending_merge_reconciliation_notices(state_dir) == []

    tracker.labels = {"worklink:review"}
    def failing_forge(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        return cp(1, stderr="temporary forge failure")

    closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=failing_forge, git_runner=git_runner(repo),
    )
    notices = load_failure_state(state_dir)["merge_reconciliations"]["notices"].values()
    [retry] = [item for item in notices if not item["resolved"]]
    assert retry["reason"] == "reconciliation_read_failed"
    assert retry["retriable"] is True
    assert retry["facts"]["pr_url"] == PR_URL
    assert retry["facts"]["pr_state"] is None
    assert dispatch_failures.pending_merge_reconciliation_notices(state_dir) == []


def test_closed_unmerged_archives_only_completed_unique_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    path = evidence(home, 13)
    tracker = Tracker(13)
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker,
        gh_runner=forge(13, state="closed", merged=False, merge_sha=MERGE_SHA),
        git_runner=git_runner(repo),
    ) == []
    assert not path.exists()
    assert path.with_suffix(".json.closed-unmerged").is_file()


@pytest.mark.parametrize("defect", ["number", "url", "merged_at", "sha", "base"])
def test_invalid_pr_reads_refuse(defect: str) -> None:
    payload = {
        "number": 42, "html_url": PR_URL, "body": "Closes chainlink #14.",
        "state": "closed", "merged": True, "merged_at": MERGED_AT,
        "merge_commit_sha": MERGE_SHA,
        "base": {"repo": {"full_name": "example/project"}, "ref": "main"},
    }
    field, value = {
        "number": ("number", 43),
        "url": ("html_url", PR_URL + "?x=1"),
        "merged_at": ("merged_at", "yesterday"),
        "sha": ("merge_commit_sha", "nope"),
        "base": ("base", None),
    }[defect]
    payload[field] = value
    with pytest.raises(closure.ClosureReadError):
        closure.read_pr_snapshot(PR_URL, gh_bin="gh", runner=lambda args: cp(stdout=json.dumps(payload)))


@pytest.mark.parametrize(("ledger_slug", "forge_slug"), [
    ("squashmerge/mimir", "SquashMerge/mimir"),
    ("SquashMerge/mimir", "squashmerge/mimir"),
])
def test_pr_snapshot_accepts_only_repo_casing_difference(ledger_slug: str, forge_slug: str) -> None:
    ledger = f"https://github.com/{ledger_slug}/pull/7"
    payload = {
        "number": 7, "html_url": f"https://github.com/{forge_slug}/pull/7",
        "state": "closed", "merged": True, "merged_at": MERGED_AT,
        "merge_commit_sha": MERGE_SHA,
        "base": {"repo": {"full_name": forge_slug}, "ref": "main"},
    }

    def read() -> closure.PrSnapshot:
        return closure.read_pr_snapshot(ledger, gh_bin="gh", runner=lambda args: cp(stdout=json.dumps(payload)))

    assert read().number == 7  # Replacing the URL comparison with exact equality fails here.
    for url in (
        f"https://github.com/{forge_slug}-old/pull/7",
        f"https://github.com/{forge_slug}/pull/8",
        f"https://other.example/{forge_slug}/pull/7",
    ):
        payload["html_url"] = url
        with pytest.raises(closure.ClosureReadError, match="identity mismatch"):
            read()
    payload["html_url"] = f"https://github.com/{forge_slug}/pull/7"
    for number in (True, 7.0, 8):
        payload["number"] = number
        with pytest.raises(closure.ClosureReadError, match="identity mismatch"):
            read()


@pytest.mark.parametrize(("issue_id", "pr_number"), [(2090, 8), (2091, 7)])
def test_lowercase_notice_reconciles_canonical_case_merge_without_renotification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, issue_id: int, pr_number: int,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    (home / "worklink.yaml").write_text("repository: squashmerge/mimir\n")
    (home / "repositories.yaml").write_text(
        "repositories:\n  - slug: squashmerge/mimir\n"
        f"    root: {repo}\n    mode: rw\n"
        "    origin: https://github.com/SquashMerge/mimir.git\n"
        "    base_branch: main\n"
    )
    ledger_url = f"https://github.com/squashmerge/mimir/pull/{pr_number}"
    evidence(home, issue_id, url=ledger_url)
    state_dir = dispatch_failure_state_dir(home)
    notice = dispatch_failures.record_merge_reconciliation_notice(
        state_dir, issue_id=issue_id, repository="squashmerge/mimir", pr_url=ledger_url,
        reason="reconciliation_read_failed", detail="PR snapshot identity mismatch",
    )
    dispatch_failures.mark_merge_reconciliation_notified(state_dir, notice["delivery_key"])
    tracker = Tracker(issue_id)

    def gh(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        assert list(args) == ["gh", "api", f"repos/squashmerge/mimir/pulls/{pr_number}"]
        payload = {
            "number": pr_number,
            "html_url": f"https://github.com/SquashMerge/mimir/pull/{pr_number}",
            "state": "closed", "merged": True, "merged_at": MERGED_AT,
            "merge_commit_sha": MERGE_SHA,
            "base": {"repo": {"full_name": "SquashMerge/mimir"}, "ref": "main"},
        }
        return cp(stdout=json.dumps(payload))

    def git(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if list(args)[-2:] == ["rev-parse", "--show-toplevel"]:
            return cp(stdout=f"{repo}\n")
        if list(args)[-3:] == ["remote", "get-url", "origin"]:
            return cp(stdout="https://github.com/SquashMerge/mimir.git\n")
        return cp(1)

    assert [outcome.issue_id for outcome in closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=gh, git_runner=git,
    )] == [issue_id]
    assert tracker.status == "closed"
    assert unresolved_reasons(home) == []
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=gh, git_runner=git,
    ) == []
    notices = load_failure_state(state_dir)["merge_reconciliations"]["notices"]
    assert list(notices) == [notice["delivery_key"]]
    assert notices[notice["delivery_key"]]["notified"] is True


def test_unmerged_pr_with_merged_at_refuses() -> None:
    payload = {
        "number": 42, "html_url": PR_URL, "body": "Closes chainlink #14.",
        "state": "open", "merged": False, "merged_at": MERGED_AT,
        "merge_commit_sha": MERGE_SHA,
        "base": {"repo": {"full_name": "example/project"}, "ref": "main"},
    }

    with pytest.raises(
        closure.ClosureReadError, match="unmerged PR snapshot contains merge identity",
    ):
        closure.read_pr_snapshot(
            PR_URL, gh_bin="gh", runner=lambda args: cp(stdout=json.dumps(payload)),
        )


@pytest.mark.parametrize("defect", ["missing_merged_at", "missing_sha", "open"])
def test_merged_pr_requires_closed_state_and_complete_identity(defect: str) -> None:
    payload = {
        "number": 42, "html_url": PR_URL, "body": "Closes chainlink #14.",
        "state": "closed", "merged": True, "merged_at": MERGED_AT,
        "merge_commit_sha": MERGE_SHA,
        "base": {"repo": {"full_name": "example/project"}, "ref": "main"},
    }
    if defect == "open":
        payload["state"] = "open"
    else:
        payload.pop({"missing_merged_at": "merged_at", "missing_sha": "merge_commit_sha"}[defect])

    with pytest.raises(closure.ClosureReadError, match="merged PR snapshot is incomplete"):
        closure.read_pr_snapshot(
            PR_URL, gh_bin="gh", runner=lambda args: cp(stdout=json.dumps(payload)),
        )


def test_repository_binding_still_refuses_before_tracker_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 15, base_ref="release")
    tracker = Tracker(15)
    monkeypatch.setenv("WORKLINK_REPO", str(tmp_path / "other"))
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(15, base="release"),
        git_runner=git_runner(repo),
    ) == []
    assert tracker.status == "open"
    assert tracker.calls == []


@pytest.mark.parametrize("foreign_identity", ["pr_repository", "base_repository"])
def test_foreign_pr_or_base_repository_refuses_without_tracker_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, foreign_identity: str,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    issue_id = 45
    pr_slug = "foreign/project" if foreign_identity == "pr_repository" else "example/project"
    base_slug = "foreign/project" if foreign_identity == "base_repository" else "example/project"
    pr_url = f"https://github.com/{pr_slug}/pull/42"
    evidence(home, issue_id, url=pr_url)
    tracker = Tracker(issue_id)
    payload = {
        "number": 42,
        "html_url": pr_url,
        "body": f"Closes chainlink-{issue_id}.",
        "state": "closed",
        "merged": True,
        "merged_at": MERGED_AT,
        "merge_commit_sha": MERGE_SHA,
        "base": {"repo": {"full_name": base_slug}, "ref": "main"},
    }

    def gh(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        assert list(args) == ["gh", "api", f"repos/{pr_slug}/pulls/42"]
        return cp(stdout=json.dumps(payload))

    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=gh, git_runner=git_runner(repo),
    ) == []
    assert not [
        call for call in tracker.calls
        if call[1:3] in (["issue", "comment"], ["issue", "close"], ["issue", "unlabel"])
    ]
    notices = load_failure_state(
        dispatch_failure_state_dir(home)
    )["merge_reconciliations"]["notices"]
    assert [entry["reason"] for entry in notices.values() if not entry["resolved"]] == [
        "repository_identity_mismatch"
    ]


def test_local_origin_mismatch_records_trust_refusal_before_tracker_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    tracker = Tracker(46)

    def wrong_origin(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if list(args)[-2:] == ["rev-parse", "--show-toplevel"]:
            return cp(stdout=f"{repo}\n")
        if list(args)[-3:] == ["remote", "get-url", "origin"]:
            return cp(stdout="https://github.com/other/project.git\n")
        return cp(1)

    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(46), git_runner=wrong_origin,
    ) == []
    assert tracker.calls == []
    notices = load_failure_state(
        dispatch_failure_state_dir(home)
    )["merge_reconciliations"]["notices"]
    assert [entry["reason"] for entry in notices.values() if not entry["resolved"]] == [
        "repository_trust_failed"
    ]


def test_parented_leaf_qualifies_and_epic_refuses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 16)
    tracker = Tracker(16)
    original = tracker.snapshot
    tracker.snapshot = lambda: {**original(), "parent_id": 2}  # type: ignore[method-assign]
    assert [item.issue_id for item in closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(16), git_runner=git_runner(repo),
    )] == [16]

    home2, repo2 = configured_home(tmp_path / "second", monkeypatch)
    evidence(home2, 17)
    epic = Tracker(17, labels={"worklink:review", "worklink:epic"})
    assert closure.reconcile_merged_leaves(
        home2, chainlink_runner=epic, gh_runner=forge(17), git_runner=git_runner(repo2),
    ) == []


@pytest.mark.parametrize("label", [
    "worklink:ready", "worklink:in-progress", "worklink:blocked",
])
def test_every_competing_lifecycle_label_refuses_before_forge_or_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, label: str,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    tracker = Tracker(47, labels={"worklink:review", label})
    forge_called = False

    def gh(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        nonlocal forge_called
        forge_called = True
        return cp()

    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=gh, git_runner=git_runner(repo),
    ) == []
    assert not forge_called
    assert not [
        call for call in tracker.calls
        if call[1:3] in (["issue", "comment"], ["issue", "close"], ["issue", "unlabel"])
    ]
    notices = load_failure_state(
        dispatch_failure_state_dir(home)
    )["merge_reconciliations"]["notices"]
    assert [entry["reason"] for entry in notices.values() if not entry["resolved"]] == [
        f"competing_lifecycle_label:{label}"
    ]


def test_dry_run_is_read_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 18)
    tracker = Tracker(18)
    assert len(closure.reconcile_merged_leaves(
        home, dry_run=True, chainlink_runner=tracker,
        gh_runner=forge(18), git_runner=git_runner(repo),
    )) == 1
    assert tracker.status == "open"
    assert not (home / "state" / "pollers").exists()
    assert not (home / "state" / "worklink" / "merge-closure.lock").exists()


def test_audit_uncertainty_never_reposts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 19)
    tracker = Tracker(19, comment_visible=False)
    for _ in range(2):
        assert closure.reconcile_merged_leaves(
            home, chainlink_runner=tracker, gh_runner=forge(19), git_runner=git_runner(repo),
        ) == []
    comments = [call for call in tracker.calls if call[1:3] == ["issue", "comment"]]
    closes = [call for call in tracker.calls if call[1:3] == ["issue", "close"]]
    assert len(comments) == 1
    assert closes == []


def test_close_uncertainty_never_replays_open_issue(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 20)
    tracker = Tracker(20, close_visible=False)
    for _ in range(2):
        assert closure.reconcile_merged_leaves(
            home, chainlink_runner=tracker, gh_runner=forge(20), git_runner=git_runner(repo),
        ) == []
    closes = [call for call in tracker.calls if call[1:3] == ["issue", "close"]]
    assert len(closes) == 1


def test_pending_recovery_with_empty_open_queue(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 21)
    tracker = Tracker(21, close_visible=False)
    closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(21), git_runner=git_runner(repo),
    )
    tracker.status = "closed"
    assert [item.issue_id for item in closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(21), git_runner=git_runner(repo),
    )] == [21]


def test_strict_tracker_snapshots() -> None:
    base = {
        "id": 22, "status": "open", "closed": False,
        "labels": ["worklink:review"], "comments": [], "parent_id": None,
    }
    assert closure.parse_issue_snapshot(base, expected_issue_id=22).issue_id == 22
    assert closure.parse_issue_snapshot({**base, "description": None}, expected_issue_id=22).issue_id == 22
    for field in ("status", "labels", "comments", "parent_id"):
        malformed = dict(base)
        malformed.pop(field)
        with pytest.raises(closure.ClosureReadError):
            closure.parse_issue_snapshot(malformed, expected_issue_id=22)


def _seed_intent(
    home: Path,
    issue_id: int,
    evidence_path: Path,
    *,
    stage: str,
    uncertainty: str | None = None,
    finalized: bool = False,
    base_ref: str = "main",
) -> tuple[str, str]:
    source_digest = hashlib.sha256(evidence_path.read_bytes()).hexdigest()
    identity = json.dumps([1, issue_id, "example/project", 42], separators=(",", ":"))
    key = hashlib.sha256(identity.encode()).hexdigest()
    audit = (
        f"WORKLINK_CLOSED v1 {key}\n"
        f"Chainlink #{issue_id} complete via PR {PR_URL}.\n"
        f"Merged at {MERGED_AT}; merge commit {MERGE_SHA}; completion base {base_ref}."
    )
    entry = {
        "intent_key": key,
        "issue_id": issue_id,
        "repository": "example/project",
        "pr_number": 42,
        "pr_url": PR_URL,
        "base_ref": base_ref,
        "merge_commit_sha": MERGE_SHA,
        "merged_at": MERGED_AT,
        "audit_text": audit,
        "source_digests": [source_digest],
        "stage": stage,
        "result_finalized": finalized,
    }
    if uncertainty is not None:
        entry["uncertainty"] = uncertainty
    state_dir = dispatch_failure_state_dir(home)
    with dispatch_failures.merge_reconciliation_transaction(state_dir) as reconciliations:
        reconciliations["intents"][key] = entry
    return key, audit


@pytest.mark.parametrize(
    ("stage", "initial_status", "marker", "uncertainty", "review_label", "actions", "result"),
    [
        ("discovered", "open", False, None, True, ["comment", "close", "unlabel"], True),
        ("audit_started", "open", True, None, True, ["close", "unlabel"], True),
        ("audit_started", "open", False, None, True, [], False),
        ("audit_confirmed", "open", True, None, True, ["close", "unlabel"], True),
        ("close_started", "open", True, None, True, [], False),
        ("close_started", "closed", True, None, True, ["unlabel"], True),
        ("closed_verified", "closed", True, None, True, ["unlabel"], True),
        ("cleanup_pending", "closed", True, None, True, ["unlabel"], True),
        ("cleanup_pending", "closed", True, None, False, [], True),
        ("uncertain", "open", True, "audit_outcome_uncertain", True, ["close", "unlabel"], True),
        ("uncertain", "closed", True, "close_outcome_uncertain", True, ["unlabel"], True),
    ],
)
def test_intent_stage_and_external_call_crash_boundaries(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    stage: str,
    initial_status: str,
    marker: bool,
    uncertainty: str | None,
    review_label: bool,
    actions: list[str],
    result: bool,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    path = evidence(home, 30)
    tracker = Tracker(30, labels={"worklink:review"} if review_label else {"done"})
    _, audit = _seed_intent(
        home, 30, path, stage=stage, uncertainty=uncertainty,
    )
    tracker.status = initial_status
    if marker:
        tracker.comments.append(audit)

    outcomes = closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(30), git_runner=git_runner(repo),
    )

    actual_actions = [
        call[2] for call in tracker.calls
        if call[1] == "issue" and call[2] in {"comment", "close", "unlabel"}
    ]
    assert actual_actions == actions
    assert bool(outcomes) is result
    ledger = load_failure_state(dispatch_failure_state_dir(home))["merge_reconciliations"]
    persisted = next(iter(ledger["intents"].values()))
    if result:
        assert persisted["stage"] == "finalized"
        assert persisted["result_finalized"] is True
    elif stage in {"audit_started", "close_started"}:
        assert persisted["stage"] == "uncertain"


def test_finalized_tombstone_never_recloses_reopened_issue(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    path = evidence(home, 31)
    tracker = Tracker(31)
    _, audit = _seed_intent(home, 31, path, stage="finalized", finalized=True)
    tracker.comments.append(audit)
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(31), git_runner=git_runner(repo),
    ) == []
    assert not [call for call in tracker.calls if call[1:3] in (["issue", "comment"], ["issue", "close"], ["issue", "unlabel"])]


def test_associated_non_review_candidate_is_visible_but_unrelated_is_not(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 32)
    tracker = Tracker(32, labels={"triage"})
    closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(32), git_runner=git_runner(repo),
    )
    notices = load_failure_state(dispatch_failure_state_dir(home))["merge_reconciliations"]["notices"]
    assert [entry["reason"] for entry in notices.values() if not entry["resolved"]] == [
        "review_lifecycle_required"
    ]


def test_in_progress_unpublished_association_has_no_notice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 2092, url=None, status="failed")
    tracker = Tracker(2092, labels={"worklink:in-progress"})

    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker,
        gh_runner=lambda args: pytest.fail("unpublished PR must not be read"),
        git_runner=git_runner(repo),
    ) == []
    assert not load_failure_state(dispatch_failure_state_dir(home))["merge_reconciliations"]["notices"]
    assert tracker.status == "open"


def test_in_progress_published_pr_waits_for_review_then_reconciles(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 2096)
    tracker = Tracker(2096, labels={"worklink:in-progress"})
    state_dir = dispatch_failure_state_dir(home)

    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker,
        gh_runner=lambda args: pytest.fail("active attempt owns PR publication"),
        git_runner=git_runner(repo),
    ) == []
    assert not load_failure_state(state_dir)["merge_reconciliations"]["notices"]
    tracker.labels = {"worklink:review"}
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker,
        gh_runner=forge(2096, state="open", merged=False), git_runner=git_runner(repo),
    ) == []
    [notice] = load_failure_state(state_dir)["merge_reconciliations"]["notices"].values()
    assert notice["reason"] == "pr_open"
    assert notice["retriable"] is True
    assert notice["facts"]["pr_state"] == "open"
    assert notice["facts"]["issue_lifecycle_labels"] == ["worklink:review"]
    assert dispatch_failures.pending_merge_reconciliation_notices(state_dir) == []
    assert [outcome.issue_id for outcome in closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(2096), git_runner=git_runner(repo),
    )] == [2096]
    assert load_failure_state(state_dir)["merge_reconciliations"]["notices"][notice["delivery_key"]]["resolved"] is True
    assert dispatch_failures.pending_merge_reconciliation_notices(state_dir) == []


def test_non_progress_merged_pr_without_review_notices(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 2097)
    tracker = Tracker(2097, labels={"triage"})
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(2097), git_runner=git_runner(repo),
    ) == []
    assert unresolved_reasons(home) == ["review_lifecycle_required"]
    assert tracker.status == "open"


@pytest.mark.parametrize("already_notified", [False, True])
def test_prepublication_notice_resolves_at_review_without_delivery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, already_notified: bool,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    tracker = Tracker(2092, labels={"worklink:in-progress"})
    state_dir = dispatch_failure_state_dir(home)
    old = dispatch_failures.record_merge_reconciliation_notice(
        state_dir, issue_id=2092, repository="example/project", pr_url=None,
        reason="review_lifecycle_required", detail="publication pending",
    )
    if already_notified:
        assert dispatch_failures.mark_merge_reconciliation_notified(state_dir, old["delivery_key"])
    evidence(home, 2092)
    tracker.labels = {"worklink:review"}

    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker,
        gh_runner=forge(2092, state="open", merged=False), git_runner=git_runner(repo),
    ) == []
    notices = load_failure_state(state_dir)["merge_reconciliations"]["notices"]
    assert notices[old["delivery_key"]]["resolved"] is True
    assert notices[old["delivery_key"]]["notified"] is already_notified
    assert dispatch_failures.pending_merge_reconciliation_notices(state_dir) == []


@pytest.mark.parametrize("config", ["repositories", "worklink"])
def test_malformed_yaml_records_trust_refusal_before_tracker_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, config: str,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    (home / f"{config}.yaml").write_text("broken: [", encoding="utf-8")
    tracker = Tracker(33)
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(33), git_runner=git_runner(repo),
    ) == []
    assert tracker.calls == []
    notices = load_failure_state(dispatch_failure_state_dir(home))["merge_reconciliations"]["notices"]
    assert [entry["reason"] for entry in notices.values() if not entry["resolved"]] == [
        "repository_trust_failed"
    ]


def test_non_finite_config_numeric_records_trust_refusal_before_tracker_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    (home / "worklink.yaml").write_text(
        "repository: example/project\ndefaults:\n  timeout_s: .inf\n",
        encoding="utf-8",
    )
    tracker = Tracker(48)
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(48), git_runner=git_runner(repo),
    ) == []
    assert tracker.calls == []
    notices = load_failure_state(
        dispatch_failure_state_dir(home)
    )["merge_reconciliations"]["notices"]
    assert [entry["reason"] for entry in notices.values() if not entry["resolved"]] == [
        "repository_trust_failed"
    ]


@pytest.mark.parametrize("failure", [OSError("path unavailable"), RuntimeError("symlink loop")])
def test_environment_repository_path_resolution_failure_is_durable_and_visible(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: Exception,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    broken = tmp_path / "broken-environment-path"
    monkeypatch.setenv("WORKLINK_REPO", str(broken))
    original_resolve = Path.resolve

    def resolve(path: Path, *args, **kwargs):
        if path == broken:
            raise failure
        return original_resolve(path, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", resolve)
    tracker = Tracker(49)
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(49), git_runner=git_runner(repo),
    ) == []
    assert tracker.calls == []
    notices = load_failure_state(
        dispatch_failure_state_dir(home)
    )["merge_reconciliations"]["notices"]
    assert [entry["reason"] for entry in notices.values() if not entry["resolved"]] == [
        "repository_trust_failed"
    ]


@pytest.mark.parametrize("payload", [
    {"issues": "not-a-list"},
    [{}],
    [{"id": 1, "number": 2}],
    [{"id": 0}],
])
def test_malformed_open_inventory_is_visible_and_stops_before_issue_or_forge_reads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, payload: object,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    calls = []

    def tracker(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        return cp(stdout=json.dumps(payload))

    forge_called = False

    def gh(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        nonlocal forge_called
        forge_called = True
        return cp()

    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=gh, git_runner=git_runner(repo),
    ) == []
    assert len(calls) == 1
    assert not forge_called
    notices = load_failure_state(dispatch_failure_state_dir(home))["merge_reconciliations"]["notices"]
    assert [entry["reason"] for entry in notices.values() if not entry["resolved"]] == [
        "tracker_inventory_failed"
    ]


def test_non_finite_tracker_numeric_is_visible_and_stops_before_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    calls = []

    def tracker(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        return cp(stdout='[{"id": Infinity}]')

    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(50), git_runner=git_runner(repo),
    ) == []
    assert len(calls) == 1
    notices = load_failure_state(
        dispatch_failure_state_dir(home)
    )["merge_reconciliations"]["notices"]
    assert [entry["reason"] for entry in notices.values() if not entry["resolved"]] == [
        "tracker_inventory_failed"
    ]


def test_malformed_issue_snapshot_is_visible_and_stops_before_forge_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 33)
    tracker = Tracker(33)
    original = tracker.__call__

    def malformed(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if list(args)[1:3] == ["issue", "show"]:
            tracker.calls.append(list(args))
            return cp(stdout=json.dumps({"id": 33, "labels": ["worklink:review"]}))
        return original(args)

    forge_called = False

    def gh(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        nonlocal forge_called
        forge_called = True
        return cp()

    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=malformed, gh_runner=gh, git_runner=git_runner(repo),
    ) == []
    assert not forge_called
    assert not [call for call in tracker.calls if call[1:3] in (["issue", "comment"], ["issue", "close"], ["issue", "unlabel"])]
    notices = load_failure_state(dispatch_failure_state_dir(home))["merge_reconciliations"]["notices"]
    assert any(not entry["resolved"] for entry in notices.values())


def test_already_closed_issue_without_intent_is_untouched(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 44)
    tracker = Tracker(44)
    tracker.status = "closed"
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(44), git_runner=git_runner(repo),
    ) == []
    assert len(tracker.calls) == 1


@pytest.mark.parametrize("pr_state", ["open", "closed_unmerged"])
def test_open_and_unmerged_reevaluation_resolve_superseded_notices(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, pr_state: str,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    path = evidence(home, 34)
    state_dir = dispatch_failure_state_dir(home)
    old = dispatch_failures.record_merge_reconciliation_notice(
        state_dir, issue_id=34, repository="example/project", pr_url=PR_URL,
        reason="old_refusal", detail="superseded",
    )
    tracker = Tracker(34)
    gh = (
        forge(34, state="open", merged=False)
        if pr_state == "open" else forge(34, state="closed", merged=False)
    )
    closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=gh, git_runner=git_runner(repo),
    )
    notice = load_failure_state(state_dir)["merge_reconciliations"]["notices"][old["delivery_key"]]
    assert notice["resolved"] is True
    if pr_state == "closed_unmerged":
        assert path.with_suffix(".json.closed-unmerged").exists()


def test_changed_refusal_resolves_prior_and_keeps_current_unresolved(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 35)
    state_dir = dispatch_failure_state_dir(home)
    old = dispatch_failures.record_merge_reconciliation_notice(
        state_dir, issue_id=35, repository="example/project", pr_url=PR_URL,
        reason="old_refusal", detail="superseded",
    )
    tracker = Tracker(35, labels={"worklink:review", "worklink:epic"})
    closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(35), git_runner=git_runner(repo),
    )
    notices = load_failure_state(state_dir)["merge_reconciliations"]["notices"]
    assert notices[old["delivery_key"]]["resolved"] is True
    current = [entry for entry in notices.values() if not entry["resolved"]]
    assert [entry["reason"] for entry in current] == ["epic_not_leaf"]


def test_merge_between_sweeps_is_reconciled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 36)
    tracker = Tracker(36)
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker,
        gh_runner=forge(36, state="open", merged=False), git_runner=git_runner(repo),
    ) == []
    assert [item.issue_id for item in closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(36), git_runner=git_runner(repo),
    )] == [36]


class FailingTracker(Tracker):
    def __init__(self, *args, fail_action: str, raises: bool = False, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.fail_action = fail_action
        self.raises = raises

    def __call__(self, args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        action = list(args)[2] if len(args) > 2 and list(args)[1] == "issue" else ""
        if action == self.fail_action:
            self.calls.append(list(args))
            if self.raises:
                raise OSError(f"{action} transport failed")
            return cp(1, stderr=f"{action} failed")
        return super().__call__(args)


@pytest.mark.parametrize(("action", "raises"), [
    ("comment", False), ("comment", True), ("close", False), ("close", True),
])
def test_comment_and_close_command_failures_become_uncertain_without_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, action: str, raises: bool,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 37)
    tracker = FailingTracker(37, fail_action=action, raises=raises)
    for _ in range(2):
        assert closure.reconcile_merged_leaves(
            home, chainlink_runner=tracker, gh_runner=forge(37), git_runner=git_runner(repo),
        ) == []
    calls = [call for call in tracker.calls if call[1:3] == ["issue", action]]
    assert len(calls) == 1
    entry = next(iter(load_failure_state(
        dispatch_failure_state_dir(home)
    )["merge_reconciliations"]["intents"].values()))
    assert entry["stage"] == "uncertain"
    expected = "audit_outcome_uncertain" if action == "comment" else "close_outcome_uncertain"
    assert entry["uncertainty"] == expected


def test_cleanup_failure_retries_only_while_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    path = evidence(home, 38)
    tracker = FailingTracker(38, fail_action="unlabel")
    _, audit = _seed_intent(home, 38, path, stage="closed_verified")
    tracker.status = "closed"
    tracker.comments.append(audit)
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(38), git_runner=git_runner(repo),
    ) == []
    tracker.fail_action = "never"
    assert [item.issue_id for item in closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(38), git_runner=git_runner(repo),
    )] == [38]
    tracker.status = "open"
    tracker.labels.add("worklink:review")
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker, gh_runner=forge(38), git_runner=git_runner(repo),
    ) == []
    assert len([call for call in tracker.calls if call[1:3] == ["issue", "unlabel"]]) == 2


def test_forge_failure_is_visible_and_never_reaches_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 39)
    tracker = Tracker(39)
    assert closure.reconcile_merged_leaves(
        home, chainlink_runner=tracker,
        gh_runner=lambda args: cp(1, stderr="forge unavailable"),
        git_runner=git_runner(repo),
    ) == []
    assert not [call for call in tracker.calls if call[1:3] in (["issue", "comment"], ["issue", "close"], ["issue", "unlabel"])]
    notices = load_failure_state(dispatch_failure_state_dir(home))["merge_reconciliations"]["notices"]
    assert any(not entry["resolved"] for entry in notices.values())


@pytest.mark.parametrize("defect", [
    "issue", "repository", "number", "url", "base", "sha", "time", "digest",
    "audit", "stage", "result", "uncertainty",
])
def test_semantically_corrupt_intent_halts_before_tracker_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, defect: str,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    path = evidence(home, 40)
    key, _ = _seed_intent(home, 40, path, stage="discovered")
    state_dir = dispatch_failure_state_dir(home)
    with dispatch_failures.failure_state_transaction(state_dir) as state:
        entry = state["merge_reconciliations"]["intents"][key]
        field, value = {
            "issue": ("issue_id", 0),
            "repository": ("repository", "Example/Project"),
            "number": ("pr_number", 0),
            "url": ("pr_url", PR_URL + "/extra"),
            "base": ("base_ref", "bad base"),
            "sha": ("merge_commit_sha", "not-a-sha"),
            "time": ("merged_at", "2026-09-20T12:00:00"),
            "digest": ("source_digests", ["bad"]),
            "audit": ("audit_text", "wrong"),
            "stage": ("stage", "invented"),
            "result": ("result_finalized", True),
            "uncertainty": ("uncertainty", "close_outcome_uncertain"),
        }[defect]
        entry[field] = value
    tracker = Tracker(40)
    with pytest.raises(OSError, match="merge reconciliation state unavailable"):
        closure.reconcile_merged_leaves(
            home, chainlink_runner=tracker, gh_runner=forge(40), git_runner=git_runner(repo),
        )
    assert not [call for call in tracker.calls if call[1:3] in (["issue", "comment"], ["issue", "close"], ["issue", "unlabel"])]


def test_ambiguous_unresolved_intents_halt_before_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    path = evidence(home, 41)
    key, _ = _seed_intent(home, 41, path, stage="discovered")
    state_dir = dispatch_failure_state_dir(home)
    with dispatch_failures.failure_state_transaction(state_dir) as state:
        first = state["merge_reconciliations"]["intents"][key]
        second = dict(first, pr_number=43, pr_url="https://github.com/example/project/pull/43")
        identity = json.dumps([1, 41, "example/project", 43], separators=(",", ":"))
        second_key = hashlib.sha256(identity.encode()).hexdigest()
        second["intent_key"] = second_key
        second["audit_text"] = (
            f"WORKLINK_CLOSED v1 {second_key}\n"
            f"Chainlink #41 complete via PR {second['pr_url']}.\n"
            f"Merged at {MERGED_AT}; merge commit {MERGE_SHA}; completion base main."
        )
        state["merge_reconciliations"]["intents"][second_key] = second
    tracker = Tracker(41)
    with pytest.raises(OSError, match="ambiguous unresolved issue intent"):
        closure.reconcile_merged_leaves(
            home, chainlink_runner=tracker, gh_runner=forge(41), git_runner=git_runner(repo),
        )
    assert not [call for call in tracker.calls if call[1:3] in (["issue", "comment"], ["issue", "close"], ["issue", "unlabel"])]


def test_durability_failure_halts_before_external_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 42)
    state_dir = dispatch_failure_state_dir(home)
    dispatch_failures.pending_merge_reconciliation_notices(state_dir)
    monkeypatch.setattr(
        dispatch_failures, "_fsync_failure_state",
        lambda state_dir: (_ for _ in ()).throw(OSError("fsync failed")),
    )
    tracker = Tracker(42)
    with pytest.raises(OSError, match="fsync failed"):
        closure.reconcile_merged_leaves(
            home, chainlink_runner=tracker, gh_runner=forge(42), git_runner=git_runner(repo),
        )
    assert not [call for call in tracker.calls if call[1:3] in (["issue", "comment"], ["issue", "close"], ["issue", "unlabel"])]


@pytest.mark.parametrize("corruption", ["version", "json", "namespace"])
def test_malformed_durability_halts_before_external_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, corruption: str,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    evidence(home, 43)
    state_dir = dispatch_failure_state_dir(home)
    dispatch_failures.pending_merge_reconciliation_notices(state_dir)
    if corruption == "json":
        (state_dir / dispatch_failures.STATE_FILE).write_text("{", encoding="utf-8")
    else:
        with dispatch_failures.failure_state_transaction(state_dir) as state:
            if corruption == "version":
                state["version"] = 2
            else:
                state["merge_reconciliations"] = {"intents": [], "notices": {}}
    tracker = Tracker(43)
    with pytest.raises(OSError):
        closure.reconcile_merged_leaves(
            home, chainlink_runner=tracker, gh_runner=forge(43), git_runner=git_runner(repo),
        )
    assert not [call for call in tracker.calls if call[1:3] in (["issue", "comment"], ["issue", "close"], ["issue", "unlabel"])]


def test_overlapping_process_sweeps_are_serialized(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo = configured_home(tmp_path, monkeypatch)
    journal = tmp_path / "journal"
    script = r'''
import os, subprocess, sys, time
from pathlib import Path
from mimir_cultivate.worklink.merge_closure import reconcile_merged_leaves
from mimir.plugins.core import policy_scope
from mimir.plugins.manager import load_plugins
home, repo, journal = map(Path, sys.argv[1:])
def cp(out=""):
    return subprocess.CompletedProcess([], 0, out, "")
def git(args):
    if args[-2:] == ["rev-parse", "--show-toplevel"]:
        with journal.open("a") as handle:
            handle.write(f"start {os.getpid()}\n"); handle.flush(); os.fsync(handle.fileno())
        time.sleep(.25)
        with journal.open("a") as handle:
            handle.write(f"end {os.getpid()}\n"); handle.flush(); os.fsync(handle.fileno())
        return cp(str(repo) + "\n")
    return cp("https://github.com/example/project.git\n")
def chainlink(args):
    return cp("[]")
with policy_scope(load_plugins(enable="cultivate").policy):
    reconcile_merged_leaves(home, chainlink_runner=chainlink, gh_runner=lambda a: cp("{}"), git_runner=git)
'''
    env = {**os.environ, "WORKLINK_REPO": str(repo)}
    processes = [
        subprocess.Popen(
            [sys.executable, "-c", script, str(home), str(repo), str(journal)],
            env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        for _ in range(2)
    ]
    # Child imports can be slow under a fully parallel suite; the journal
    # assertions below, rather than this hang guard, prove serialization.
    outputs = [process.communicate(timeout=90) for process in processes]
    assert [(process.returncode, stderr) for process, (_, stderr) in zip(processes, outputs)] == [
        (0, ""), (0, ""),
    ]
    events = journal.read_text(encoding="utf-8").splitlines()
    assert [event.split()[0] for event in events] == ["start", "end", "start", "end"]
    assert events[0].split()[1] == events[1].split()[1]
    assert events[2].split()[1] == events[3].split()[1]
    assert events[0].split()[1] != events[2].split()[1]


# chainlink #1304 integrated-acceptance repair: the two production defects the
# factory's own acceptance review caught against a green suite.


@pytest.mark.parametrize("number_value", [True, 1.0])
def test_pr_identity_rejects_values_that_merely_compare_equal(number_value: object) -> None:
    """True == 1 and 1.0 == 1; an identity check must reject both.

    Equality alone admitted a bool or float where the forge must have returned
    an integer, so a snapshot could satisfy the identity gate without being the
    pull request that was asked for.
    """
    url = "https://github.com/example/project/pull/1"
    payload = {
        "number": number_value, "html_url": url, "body": "Closes chainlink #14.",
        "state": "closed", "merged": True, "merged_at": MERGED_AT,
        "merge_commit_sha": MERGE_SHA,
        "base": {"repo": {"full_name": "example/project"}, "ref": "main"},
    }
    with pytest.raises(closure.ClosureReadError):
        closure.read_pr_snapshot(url, gh_bin="gh", runner=lambda args: cp(stdout=json.dumps(payload)))


def test_pr_identity_still_admits_a_genuine_integer_number() -> None:
    """The guard must reject the type, not the value: a real int still passes."""
    url = "https://github.com/example/project/pull/1"
    payload = {
        "number": 1, "html_url": url, "body": "Closes chainlink #14.",
        "state": "closed", "merged": True, "merged_at": MERGED_AT,
        "merge_commit_sha": MERGE_SHA,
        "base": {"repo": {"full_name": "example/project"}, "ref": "main"},
    }
    snapshot = closure.read_pr_snapshot(
        url, gh_bin="gh", runner=lambda args: cp(stdout=json.dumps(payload)),
    )
    assert snapshot.number == 1


def _seed_pending_intent(home: Path, issue_id: int, *, stage: str) -> str:
    """Persist one unfinalised intent at *stage*, as a prior pass would leave it."""
    state_dir = dispatch_failure_state_dir(home)
    key = hashlib.sha256(
        json.dumps([1, issue_id, "example/project", 42], separators=(",", ":")).encode()
    ).hexdigest()
    closure._persist_intent(state_dir, key, {
        "intent_key": key,
        "issue_id": issue_id,
        "repository": "example/project",
        "pr_number": 42,
        "pr_url": PR_URL,
        "base_ref": "main",
        "merge_commit_sha": MERGE_SHA,
        "merged_at": MERGED_AT,
        "audit_text": (
            f"WORKLINK_CLOSED v1 {key}\n"
            f"Chainlink #{issue_id} complete via PR {PR_URL}.\n"
            f"Merged at {MERGED_AT}; merge commit {MERGE_SHA}; completion base main."
        ),
        "source_digests": [],
    })
    closure._update_intent(state_dir, key, stage=stage)
    return key


def _tracker_failing_only_on_issue_show(issue_id: int):
    """Inventory succeeds; reading the issue fails, as a degraded tracker does.

    Failing every call instead stops the sweep at inventory, which is a
    different defect and would not reach the recovery path under test.
    """
    inventory = Tracker(issue_id)

    def run(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if list(args)[1:3] == ["issue", "show"]:
            return cp(returncode=1, stderr="tracker unavailable")
        return inventory(args)

    return run


@pytest.mark.parametrize("stage", ["close_started", "closed_verified", "cleanup_pending"])
def test_recovery_read_failure_records_a_notice_instead_of_escaping(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stage: str,
) -> None:
    """A second read failure in the verified-close recovery path must not escape.

    The recovery branch re-reads the very sources whose failure put it there. An
    unguarded failure propagated out of _process_intent and aborted the entire
    reconciliation pass, leaving no durable record of why and skipping every
    other issue in the batch.
    """
    home, repo = configured_home(tmp_path, monkeypatch)
    issue_id = 1295
    evidence(home, issue_id)
    _seed_pending_intent(home, issue_id, stage=stage)

    outcomes = closure.reconcile_merged_leaves(
        home,
        chainlink_runner=_tracker_failing_only_on_issue_show(issue_id),
        gh_runner=forge(issue_id),
        git_runner=git_runner(repo),
    )

    assert outcomes == []
    notices = load_failure_state(dispatch_failure_state_dir(home))["merge_reconciliations"]["notices"]
    reasons = [entry["reason"] for entry in notices.values() if not entry["resolved"]]
    assert reasons, "a read failure during recovery must leave a durable notice"
    assert all(reason.endswith("_read_failed") or reason == "intent_revalidation_failed" for reason in reasons), reasons


@pytest.mark.parametrize("number_value", [True, 1.0])
def test_reconciler_rejects_non_integer_pr_identity_without_tracker_mutation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    number_value: object,
) -> None:
    """Malformed forge identity is refused at the reconciler boundary.

    This complements the parser-level regression above by proving that a value
    equal to pull request 1 cannot reach any tracker mutation and leaves the
    durable reconciliation surface populated for an operator.
    """
    home, repo = configured_home(tmp_path, monkeypatch)
    issue_id = 1295
    pr_url = "https://github.com/example/project/pull/1"
    evidence(home, issue_id, url=pr_url)
    tracker = Tracker(issue_id)
    payload = {
        "number": number_value,
        "html_url": pr_url,
        "body": f"Closes chainlink-{issue_id}.",
        "state": "closed",
        "merged": True,
        "merged_at": MERGED_AT,
        "merge_commit_sha": MERGE_SHA,
        "base": {"repo": {"full_name": "example/project"}, "ref": "main"},
    }

    def malformed_forge(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        assert list(args) == ["gh", "api", "repos/example/project/pulls/1"]
        return cp(stdout=json.dumps(payload))

    for _ in range(2):
        assert closure.reconcile_merged_leaves(
            home,
            chainlink_runner=tracker,
            gh_runner=malformed_forge,
            git_runner=git_runner(repo),
        ) == []

    assert tracker.status == "open"
    assert not [
        call for call in tracker.calls
        if call[1:3] in (["issue", "comment"], ["issue", "close"], ["issue", "unlabel"])
    ]
    notices = load_failure_state(
        dispatch_failure_state_dir(home)
    )["merge_reconciliations"]["notices"]
    unresolved = [entry for entry in notices.values() if not entry["resolved"]]
    assert len(unresolved) == 1
    assert unresolved[0]["reason"] == "reconciliation_read_failed"
    assert unresolved[0]["detail"] == "PR snapshot identity mismatch"


class _SequencedIssueReadTracker(Tracker):
    """Fail selected production-boundary issue reads while retaining mutations."""

    def __init__(self, issue_id: int, *, fail_show_calls: set[int]) -> None:
        super().__init__(issue_id)
        self.fail_show_calls = fail_show_calls
        self.show_calls = 0

    def __call__(self, args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        command = list(args)
        if command[1:3] == ["issue", "show"]:
            self.show_calls += 1
            if self.show_calls in self.fail_show_calls:
                self.calls.append(command)
                return cp(returncode=1, stderr="tracker unavailable")
        return super().__call__(command)


def _recovery_fixture(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    stage: str,
    fail_show_calls: set[int],
) -> tuple[Path, Path, _SequencedIssueReadTracker]:
    home, repo = configured_home(tmp_path, monkeypatch)
    issue_id = 1295
    evidence_path = evidence(home, issue_id)
    tracker = _SequencedIssueReadTracker(issue_id, fail_show_calls=fail_show_calls)
    _, audit = _seed_intent(home, issue_id, evidence_path, stage=stage)
    tracker.status = "closed"
    tracker.comments.append(audit)
    return home, repo, tracker


def test_close_recovery_fallback_read_failure_is_visible_without_replaying_close(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo, tracker = _recovery_fixture(
        tmp_path, monkeypatch, stage="close_started", fail_show_calls={1, 2, 3, 4},
    )

    for _ in range(2):
        assert closure.reconcile_merged_leaves(
            home,
            chainlink_runner=tracker,
            gh_runner=forge(1295),
            git_runner=git_runner(repo),
        ) == []

    assert not [
        call for call in tracker.calls
        if call[1:3] in (["issue", "comment"], ["issue", "close"], ["issue", "unlabel"])
    ]
    notices = load_failure_state(
        dispatch_failure_state_dir(home)
    )["merge_reconciliations"]["notices"]
    unresolved = [entry for entry in notices.values() if not entry["resolved"]]
    assert [entry["reason"] for entry in unresolved] == ["close_recovery_read_failed"]


def test_pre_cleanup_read_failure_is_visible_without_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo, tracker = _recovery_fixture(
        tmp_path, monkeypatch, stage="closed_verified", fail_show_calls={3, 6},
    )

    for _ in range(2):
        assert closure.reconcile_merged_leaves(
            home,
            chainlink_runner=tracker,
            gh_runner=forge(1295),
            git_runner=git_runner(repo),
        ) == []

    assert not [
        call for call in tracker.calls
        if call[1:3] in (["issue", "comment"], ["issue", "close"], ["issue", "unlabel"])
    ]
    state = load_failure_state(dispatch_failure_state_dir(home))["merge_reconciliations"]
    assert next(iter(state["intents"].values()))["stage"] == "closed_verified"
    unresolved = [entry for entry in state["notices"].values() if not entry["resolved"]]
    assert [entry["reason"] for entry in unresolved] == ["cleanup_read_failed"]


def test_post_unlabel_read_failure_is_visible_and_cleanup_is_not_duplicated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo, tracker = _recovery_fixture(
        tmp_path, monkeypatch, stage="closed_verified", fail_show_calls={4},
    )

    assert closure.reconcile_merged_leaves(
        home,
        chainlink_runner=tracker,
        gh_runner=forge(1295),
        git_runner=git_runner(repo),
    ) == []
    state = load_failure_state(dispatch_failure_state_dir(home))["merge_reconciliations"]
    assert next(iter(state["intents"].values()))["stage"] == "cleanup_pending"
    unresolved = [entry for entry in state["notices"].values() if not entry["resolved"]]
    assert [entry["reason"] for entry in unresolved] == ["cleanup_read_failed"]
    assert len([call for call in tracker.calls if call[1:3] == ["issue", "unlabel"]]) == 1

    outcomes = closure.reconcile_merged_leaves(
        home,
        chainlink_runner=tracker,
        gh_runner=forge(1295),
        git_runner=git_runner(repo),
    )

    assert [outcome.issue_id for outcome in outcomes] == [1295]
    assert len([call for call in tracker.calls if call[1:3] == ["issue", "unlabel"]]) == 1


def test_close_recovery_fallback_pr_read_failure_is_visible_without_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo, tracker = _recovery_fixture(
        tmp_path, monkeypatch, stage="close_started", fail_show_calls=set(),
    )
    good_forge = forge(1295)
    pr_reads = 0

    def fail_fallback_pr_read(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        nonlocal pr_reads
        pr_reads += 1
        if pr_reads == 2:
            return cp(returncode=1, stderr="forge unavailable during recovery")
        return good_forge(args)

    assert closure.reconcile_merged_leaves(
        home,
        chainlink_runner=tracker,
        gh_runner=fail_fallback_pr_read,
        git_runner=git_runner(repo),
    ) == []

    assert pr_reads == 2
    assert not [
        call for call in tracker.calls
        if call[1:3] in (["issue", "comment"], ["issue", "close"], ["issue", "unlabel"])
    ]
    notices = load_failure_state(
        dispatch_failure_state_dir(home)
    )["merge_reconciliations"]["notices"]
    unresolved = [entry for entry in notices.values() if not entry["resolved"]]
    assert len(unresolved) == 1
    assert unresolved[0]["reason"] == "close_recovery_read_failed"


def test_close_recovery_fallback_association_failure_is_visible_without_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home, repo, tracker = _recovery_fixture(
        tmp_path, monkeypatch, stage="close_started", fail_show_calls=set(),
    )
    evidence_path = home / "state" / "worklink" / "evidence" / "1295-1.json"
    good_forge = forge(1295)
    pr_reads = 0

    def corrupt_before_fallback_discovery(
        args: Sequence[str],
    ) -> subprocess.CompletedProcess[str]:
        nonlocal pr_reads
        pr_reads += 1
        result = good_forge(args)
        if pr_reads == 1:
            # Initial association discovery has completed. The fallback PR read
            # still succeeds, then the later production discovery reads this
            # malformed active evidence and must be caught visibly.
            evidence_path.write_text("{", encoding="utf-8")
        return result

    assert closure.reconcile_merged_leaves(
        home,
        chainlink_runner=tracker,
        gh_runner=corrupt_before_fallback_discovery,
        git_runner=git_runner(repo),
    ) == []

    assert pr_reads == 2
    assert not [
        call for call in tracker.calls
        if call[1:3] in (["issue", "comment"], ["issue", "close"], ["issue", "unlabel"])
    ]
    notices = load_failure_state(
        dispatch_failure_state_dir(home)
    )["merge_reconciliations"]["notices"]
    unresolved = [entry for entry in notices.values() if not entry["resolved"]]
    assert len(unresolved) == 1
    assert unresolved[0]["reason"] == "close_recovery_read_failed"


def test_issue_snapshot_carries_description_for_the_backstop() -> None:
    payload = {
        "id": 5, "status": "open", "labels": [], "comments": [], "parent_id": None,
        "description": "Goal: x",
    }
    assert closure.parse_issue_snapshot(payload, expected_issue_id=5).description == "Goal: x"
    del payload["description"]
    assert closure.parse_issue_snapshot(payload, expected_issue_id=5).description == ""
    payload["description"] = 7
    assert closure.parse_issue_snapshot(payload, expected_issue_id=5).description == ""
