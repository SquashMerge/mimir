"""Remediation must not race an active leaf's CI gate or repair publication."""

from __future__ import annotations

from dataclasses import asdict, replace
from datetime import UTC, datetime
import json
from pathlib import Path
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest

from mimir.plugins.core import policy_scope
from mimir.plugins.manager import load_plugins
from mimir_cultivate import forge, repository
from mimir_cultivate.worklink import pr_ownership as ownership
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


def test_merge_proceeds_after_worklink_releases_pr(tmp_path, monkeypatch):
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
        assert repository.RepoGitTools(state).execute(repository.GitMerge()).ok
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


def test_pr_remediation_ledger_is_not_a_model_file_target(tmp_path, monkeypatch):
    from mimir.access_control import ToolRegistry
    from mimir.readonly_backend import WriteGuardBackend
    from tests.test_access_control import _trusted_operator_write_auth

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    directory = ownership.pr_control_directory(tmp_path)
    auth = _trusted_operator_write_auth(admin=True)
    registry = ToolRegistry()
    backend = WriteGuardBackend(root_dir=tmp_path, writable_dirs=["state", ".mimir"])

    def refused(path):
        target = "/" + path.relative_to(tmp_path).as_posix()
        for tool in ("write_file", "edit_file", "replace_file", "read_file"):
            decision = registry.authorize_tool(
                tool, auth, enforce=False, target_channel=target, arguments={"file_path": target},
            )
            assert decision.reason == "protected_memory_proposal_path", (tool, path, decision)
            assert not decision.allowed
        assert backend.write(target, "forged").error
        assert backend.edit(target, "real", "forged").error
        assert backend.read(target).error

    refused(directory / "not-created.json")
    assert ownership.admit_or_attach(
        tmp_path, "owner/repo", 7, head_repo="owner/repo", head_ref="refs/heads/worklink/7",
        delivery_id="real", order={"request": "real"}, expires=int(time.time()) + 60,
    ) == "queued"
    ordinary = tmp_path / "state/worklink"
    ordinary.mkdir(parents=True)
    ordinary_decision = registry.authorize_tool(
        "write_file", auth, enforce=False, target_channel="/state/worklink/evidence.json",
        arguments={"file_path": "/state/worklink/evidence.json"},
    )
    assert ordinary_decision.allowed, ordinary_decision.reason
    assert not backend.write("/state/worklink/evidence.json", "real").error
    assert not backend.edit("/state/worklink/evidence.json", "real", "edited").error

    for name in (ownership.LEDGER, "pr-control.lock"):
        path = directory / name
        refused(path)
        alias = ordinary / "via-symlink"
        alias.symlink_to(path)
        refused(alias)
        alias.unlink()
        alias.hardlink_to(path)
        refused(alias)
        alias.unlink()
    assert ownership.resolve_pr_owner(tmp_path, "owner/repo", 7).owner_id == "real"


def _submit(home, delivery="real", *, number=7, order=None):
    return ownership.admit_or_attach(
        home, "OWNER/Repo", number, head_repo="owner/repo", head_ref=f"refs/heads/worklink/{number}",
        delivery_id=delivery, order=order or {"reviewed_sha": "a" * 40, "request": delivery},
        expires=int(time.time()) + 300,
    )


def test_pr_remediation_editable_state_is_not_authority_after_restart(tmp_path, monkeypatch):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    run, evidence_path = _own_pr(tmp_path)
    assert _submit(tmp_path) == "deferred"
    assert ownership.resolve_pr_owner(tmp_path, "owner/repo", 7) is None
    clear_run_state(tmp_path, run.issue_id)
    assert _submit(tmp_path) == "queued"
    claims = SimpleNamespace(active_worklink_lock_count=lambda **_: 0)
    running = ownership.try_arm_pr(tmp_path, "owner/repo", 7, claims=claims, cap=1,
                                   controller_identity={"pid": 123, "start_ticks": 456})
    assert running["slot"]
    ownership.update_pr_owner(
        tmp_path, "owner/repo", 7, owner_id="real", generation=1, phase="publishing",
        cas={"expected": "a" * 40}, ci={"head": "b" * 40},
    )
    before = ownership.read_pr_ledger(tmp_path)
    forged = {"owner_id": "forged", "phase": "terminal", "order": {"request": "forged"},
              "cas": {"expected": "e" * 40}, "ci": {"head": "f" * 40, "green": True}}
    for path in (evidence_path, evidence_path.parent.parent / ownership.LEDGER,
                 evidence_path.parent.parent / "ci-starved" / "2252.json"):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(forged))
    release = publication_release_path(tmp_path, evidence_path)
    release.parent.mkdir(parents=True, exist_ok=True)
    release.write_text(json.dumps({"pr_url": "https://github.com/owner/repo/pull/7"}))
    with pytest.raises(ownership.PRControlError, match="no longer owned"):
        ownership.update_pr_owner(tmp_path, "owner/repo", 7, owner_id="forged", generation=1, phase="terminal")
    with pytest.raises(ownership.PRControlError, match="identity changed"):
        _submit(tmp_path, order={"request": "forged"})
    assert ownership.read_pr_ledger(tmp_path) == before
    projection = ownership.resolve_pr_owner(tmp_path, "owner/repo", 7, delivery_id="real")
    assert asdict(projection) == {"owner_kind": "pr", "owner_id": "real", "phase": "publishing",
                                  "delivery_disposition": "queued"}
    restarted = subprocess.run(
        [sys.executable, "-c",
         "import json, os; from pathlib import Path; "
         "from mimir_cultivate.worklink.pr_ownership import read_pr_ledger; "
         "print(json.dumps(read_pr_ledger(Path(os.environ['MIMIR_HOME']))))"],
        capture_output=True, text=True, check=True,
    )
    assert json.loads(restarted.stdout) == before
    assert _submit(tmp_path, "follow-up") == "attached"  # Cap is full; attach still works.
    ownership.update_pr_owner(tmp_path, "owner/repo", 7, owner_id="real", generation=1,
                              phase="parked_ci", ci={"head": "b" * 40, "deadline": "later"})
    assert _submit(tmp_path, "parked-follow-up") == "attached"
    assert ownership.charged_pr_slots(ownership.read_pr_ledger(tmp_path)) == 0
    ownership.update_pr_owner(tmp_path, "owner/repo", 7, owner_id="real", generation=1,
                              phase="terminal", covered=("follow-up",))
    assert ownership.resolve_pr_owner(tmp_path, "owner/repo", 7, delivery_id="follow-up") == (
        ownership.PROwner("pr", "parked-follow-up", "queued", "consumed")
    )


def test_pr_remediation_ledger_atomic_abort_and_invalid_identity(tmp_path):
    assert ownership.read_pr_ledger(tmp_path)["prs"] == {}
    assert not ownership.pr_control_directory(tmp_path).exists()
    assert _submit(tmp_path) == "queued"
    directory = ownership.pr_control_directory(tmp_path)
    ledger = directory / ownership.LEDGER
    assert directory.stat().st_mode & 0o777 == 0o700
    assert ledger.stat().st_mode & 0o777 == (directory / "pr-control.lock").stat().st_mode & 0o777 == 0o600
    before = ledger.read_bytes()
    with pytest.raises(RuntimeError, match="injected failure"):
        with ownership.pr_ledger_transaction(tmp_path) as state:
            state["prs"].clear()
            raise RuntimeError("injected failure")
    assert ledger.read_bytes() == before
    ledger.write_text('{"version":1,"version":1}')
    with pytest.raises(ownership.PRControlError):
        _submit(tmp_path, "cannot-repair-by-writing")
    ledger.unlink()
    decoy = tmp_path / "decoy.json"
    decoy.write_bytes(before)
    ledger.symlink_to(decoy)
    with pytest.raises(OSError):
        _submit(tmp_path, "cannot-follow-symlink")
    assert decoy.read_bytes() == before


def test_pr_remediation_leaf_open_crash_gap_and_protected_ci(tmp_path):
    from mimir_cultivate.worklink.ci_gate import StarvedReruns
    from mimir_cultivate.worklink.ci_recovery import (
        checkpoint_path, load_checkpoint, load_starved_reruns, save_checkpoint, save_starved_reruns,
    )
    from mimir_cultivate.worklink.claims import ClaimRecord
    from mimir_cultivate.worklink.evidence import WorklinkEvidence
    from mimir_cultivate.worklink.orchestrator import _leaf_publication

    url = "https://github.com/owner/repo/pull/7"
    attempts = []

    def open_then_lose_receipt():
        attempts.append(url)
        assert _submit(tmp_path) == "deferred"
        raise ConnectionError("provider reply lost after open")

    with pytest.raises(ConnectionError, match="provider reply lost"):
        with _leaf_publication(tmp_path, 2252, 1) as intent:
            intent.open_pr(tmp_path, "owner/repo", "worklink/7", 2252, 1, open_then_lose_receipt,
                           head_repo="owner/repo")
    (tmp_path / "state/worklink/publications/2252.json").unlink()
    with pytest.raises(ownership.PRControlError, match="pending provider effect"):
        with _leaf_publication(tmp_path, 2252, 1) as intent:
            intent.open_pr(tmp_path, "owner/repo", "worklink/7", 2252, 1, open_then_lose_receipt,
                           head_repo="owner/repo")
    assert attempts == [url]
    assert ownership.resolve_pr_owner(
        tmp_path, "owner/repo", 7, head_repo="owner/repo", head_ref="refs/heads/worklink/7",
    ) == ownership.PROwner("leaf", "2252/1", "publishing")
    assert _submit(tmp_path) == "deferred"

    # The controller recovered the one authenticated provider result.
    ownership.bind_leaf_publication(tmp_path, 2252, 1, url)
    assert not ownership.read_pr_ledger(tmp_path)["pending_leaves"]
    assert ownership.resolve_pr_owner(tmp_path, "owner/repo", 7).owner_id == "2252/1"
    assert _submit(tmp_path) == "attached"
    now = datetime.now(UTC)
    claim = ClaimRecord(2252, 1, "controller", now)
    run = WorklinkRunState(
        2252, 1, "opencode", "local_subprocess", "controller", "123", "worklink/7",
        "main", "main", str(tmp_path), "https://github.com/owner/repo.git",
        None, now.isoformat(), checkout=str(tmp_path), phase="ci_wait",
    )
    evidence = WorklinkEvidence(
        issue=2252, attempt=1, backend=run.backend, branch=run.branch, checkout=run.checkout,
        started_at=run.started_at, finished_at=now.isoformat(), files_changed=["fix.py"],
        diff_stat="1 file", commands=[], tests=None, pr_url=url, status="ci_waiting",
        builder_complete=True, gate_mode="ci", head_sha="a" * 40,
    )
    save_checkpoint(tmp_path, run, claim, evidence, protect_bound_leaf=True, starved_reruns=StarvedReruns())
    checkpoint = checkpoint_path(tmp_path, 2252)
    assert load_checkpoint(checkpoint, authority_home=tmp_path)[2].head_sha == "a" * 40
    save_starved_reruns(checkpoint, StarvedReruns(counts={"suite": 1}, rerun_jobs={123}),
                       authority_home=tmp_path)
    assert load_starved_reruns(checkpoint, authority_home=tmp_path).rerun_jobs == {123}
    forged = json.loads(checkpoint.read_text())
    forged["starved_reruns"] = {"counts": {}, "jobs": []}
    checkpoint.write_text(json.dumps(forged))
    with pytest.raises(ownership.PRControlError, match="differs"):
        load_checkpoint(checkpoint, authority_home=tmp_path)
    with pytest.raises(ownership.PRControlError, match="no matching"):
        ownership.verify_leaf_ci(tmp_path, 2252, 2, url, "b" * 64)
    ownership.finish_leaf_publication(tmp_path, 2252, 1, url)
    assert ownership.resolve_pr_owner(tmp_path, "owner/repo", 7, delivery_id="real") == (
        ownership.PROwner("pr", "real", "queued", "queued")
    )
