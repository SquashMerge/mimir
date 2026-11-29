"""Remediation must not race an active leaf's CI gate or repair publication."""

from __future__ import annotations

from dataclasses import replace
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from mimir.plugins.core import policy_scope
from mimir.plugins.manager import load_plugins
from mimir_cultivate import forge, repository
from mimir_cultivate.worklink.pr_ownership import remediation_ownership_refusal
from mimir_cultivate.worklink.publication_release import publication_release_path
from mimir_cultivate.worklink.run_state import (
    WorklinkRunState, clear_run_state, run_state_path, save_run_state,
)
from tests.test_repo_tools import _git, _repo_scope_and_state


def _own_pr(home, *, repo="owner/repo", number=7, head="a" * 40, branch="worklink/7", phase="ci_wait"):
    run = WorklinkRunState(
        issue_id=2252, attempt=1, backend="opencode", compute_name="local_subprocess",
        handle_substrate="controller", handle_identifier="123", branch=branch,
        base_ref="main", local_base="main", repo="/checkout",
        repo_url=f"https://github.com/{repo}.git", test_command=None,
        started_at="2026-11-29T03:43:00Z", phase=phase,
    )
    save_run_state(home, run)
    evidence_path = home / "state/worklink/evidence/2252-1.json"
    evidence_path.parent.mkdir(parents=True)
    # Worklink writes completed evidence before waiting for CI. It is not release.
    evidence_path.write_text(json.dumps({
        "issue": 2252, "attempt": 1, "branch": branch,
        "pr_url": f"https://github.com/{repo}/pull/{number}",
        "head_sha": head, "status": "completed",
    }))
    return run, evidence_path


@pytest.mark.parametrize("phase", ["ci_wait", "spawned", "claiming"])
def test_active_run_owns_publication_through_gate_and_repairs(tmp_path, monkeypatch, phase):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    _own_pr(tmp_path, phase=phase)
    refusal = remediation_ownership_refusal("OWNER/Repo", 7)
    assert "Worklink owns this PR" in refusal
    assert "issue 2252, attempt 1" in refusal
    assert "aaaaaaaaaaaa" in refusal
    assert "Base drift belongs to Worklink" in refusal
    assert remediation_ownership_refusal("owner/repo", 8) is None
    assert remediation_ownership_refusal("another/repo", 7) is None


@pytest.mark.parametrize("release", ["ready", "blocked", "terminal", "salvaged"])
def test_released_publications_are_not_owned(tmp_path, monkeypatch, release):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    run, evidence_path = _own_pr(tmp_path)
    if release == "salvaged":
        path = publication_release_path(tmp_path, evidence_path)
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps({"pr_url": "https://github.com/owner/repo/pull/7"}))
    else:
        # All normal terminal paths retire this pointer; the evidence remains.
        clear_run_state(tmp_path, run.issue_id)
    assert remediation_ownership_refusal("owner/repo", 7) is None


def test_old_attempt_does_not_own_pr_for_new_run(tmp_path, monkeypatch):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    run, _ = _own_pr(tmp_path)
    save_run_state(tmp_path, replace(run, attempt=2))
    assert remediation_ownership_refusal("owner/repo", 7) is None


@pytest.mark.parametrize("invalid", ["run", "evidence", "head", "identity"])
def test_unverifiable_ownership_withholds_remediation(tmp_path, monkeypatch, invalid):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    run, evidence_path = _own_pr(tmp_path)
    if invalid == "run":
        run_state_path(tmp_path, run.issue_id).write_text("{")
    elif invalid == "evidence":
        evidence_path.write_text("{")
    else:
        evidence = json.loads(evidence_path.read_text())
        evidence["head_sha" if invalid == "head" else "attempt"] = None
        evidence_path.write_text(json.dumps(evidence))
    assert "could not be verified" in remediation_ownership_refusal("owner/repo", 7)


def test_unreadable_runs_directory_withholds_remediation(tmp_path, monkeypatch):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))

    def unreadable(_path):
        raise PermissionError("ownership state unavailable")

    monkeypatch.setattr(Path, "iterdir", unreadable)
    assert "could not be verified" in remediation_ownership_refusal("owner/repo", 7)


def test_release_for_another_pr_does_not_release_owned_pr(tmp_path, monkeypatch):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    _, evidence_path = _own_pr(tmp_path)
    path = publication_release_path(tmp_path, evidence_path)
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"pr_url": "https://github.com/owner/repo/pull/8"}))
    assert "Worklink owns" in remediation_ownership_refusal("owner/repo", 7)


def test_checkout_stops_before_forge_or_lease_acquisition(tmp_path, monkeypatch, caplog):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    _own_pr(tmp_path)
    monkeypatch.setattr(forge, "_client_for_repository", lambda *_: pytest.fail("forge accessed"))
    monkeypatch.setattr(repository, "acquire_pr_checkout_lease", lambda *_a, **_kw: pytest.fail("lease acquired"))
    result = repository.checkout_scoped_pr("owner/repo", 7, SimpleNamespace(context=None))
    assert result["status"] == "stopped"
    assert "Worklink owns this PR" in result["message"]
    assert "Worklink owns this PR" in caplog.text


@pytest.mark.parametrize("operation", [
    repository.GitRebase(), repository.GitMerge(), repository.GitCommit(("tracked.txt",), "remediation"),
    repository.GitPush(), repository.GitStage(("tracked.txt",)),
    repository.GitRebaseAbort(), repository.GitMergeAbort(),
], ids=["rebase", "merge", "commit", "push", "stage", "rebase_abort", "merge_abort"])
def test_existing_remediation_lease_cannot_write_owned_pr(tmp_path, monkeypatch, operation):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", "mimir-bot")
    origin, _, scope, state = _repo_scope_and_state(
        tmp_path, advance_base=True, event_type="pr_mergeability_rebase",
        pull_request_author="mimir-bot",
    )
    with policy_scope(load_plugins(enable="cultivate").policy):
        tools = repository.RepoGitTools(state)
        # Ownership starts after a remediation turn has already acquired a lease.
        _own_pr(tmp_path, head=scope.observed_head_sha, branch=scope.head_ref)
        before = _git(state.checkout_lease.path, "status", "--porcelain=v1")
        calls = []

        def runner(argv, **kwargs):
            calls.append(argv)
            return repository._bounded_subprocess_runner(argv, **kwargs)

        tools._runner = runner
        with pytest.raises(repository.GitRefusal) as raised:
            tools.execute(operation)
        assert raised.value.code == "worklink_pr_owned"
        assert not any(
            command in argv for argv in calls
            for command in ("rebase", "merge", "commit", "push", "add", "fetch")
        )
        assert _git(state.checkout_lease.path, "rev-parse", "HEAD") == scope.observed_head_sha
        assert _git(state.checkout_lease.path, "status", "--porcelain=v1") == before
        assert _git(origin, "rev-parse", scope.destination_ref) == scope.observed_head_sha
        assert tools.execute(repository.GitStatus()).ok  # Inspection still allowed.


def test_rebase_proceeds_after_worklink_releases_pr(tmp_path, monkeypatch):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", "mimir-bot")
    _, _, scope, state = _repo_scope_and_state(
        tmp_path, advance_base=True, event_type="pr_mergeability_rebase",
        pull_request_author="mimir-bot",
    )
    run, _ = _own_pr(tmp_path, head=scope.observed_head_sha, branch=scope.head_ref)
    with policy_scope(load_plugins(enable="cultivate").policy):
        with pytest.raises(repository.GitRefusal, match="Worklink owns"):
            repository.RepoGitTools(state).execute(repository.GitRebase())
        clear_run_state(tmp_path, run.issue_id)
        assert repository.RepoGitTools(state).execute(repository.GitRebase()).ok
    assert _git(state.checkout_lease.path, "rev-parse", "HEAD") != scope.observed_head_sha
    assert _git(state.checkout_lease.path, "merge-base", "HEAD", scope.observed_base_sha) == scope.observed_base_sha


def test_changed_event_head_does_not_release_ownership(tmp_path, monkeypatch):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    _, _, scope, state = _repo_scope_and_state(tmp_path)
    # A previous repair head, or a foreign push, must not bypass ownership.
    _own_pr(tmp_path, head="b" * 40, branch=scope.head_ref)
    with policy_scope(load_plugins(enable="cultivate").policy):
        with pytest.raises(repository.GitRefusal, match="Worklink owns"):
            repository.RepoGitTools(state).execute(repository.GitCommit(("tracked.txt",), "do not mask foreign push"))
