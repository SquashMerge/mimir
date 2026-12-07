"""Controller loss during published CI observation is not builder interruption."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
import json
import os
import subprocess
from types import SimpleNamespace

import pytest

from mimir_cultivate.worklink import ci_gate, ci_recovery, compute, control, orchestrator, run_state
from mimir_cultivate.worklink.backends.base import LaunchHandle, RawResult, WorkOrder
from mimir_cultivate.worklink.backends.registry import WorklinkConfig, WorklinkDefaults
from mimir_cultivate.worklink.claims import ChainlinkClaims, ClaimRecord
from mimir_cultivate.worklink.compute import ComputeResult
from mimir_cultivate.worklink.evidence import TestResult, WorklinkEvidence, validate_evidence
from mimir_cultivate.worklink.execution_policy import ExecutionPolicy
from mimir_cultivate.worklink.run_state import load_run_state, save_run_state
from mimir_cultivate.worklink.safe_git import ControllerGitPublication
from test_ci_live_guards import mutate
from test_worklink_ci_gate import B, PR, Forge, check


@pytest.fixture
def restart_rig(tmp_path, monkeypatch):
    home = tmp_path.resolve()
    checkout = home / "checkout"
    checkout.mkdir()

    def git(*args):
        return subprocess.run(
            ["git", "-C", str(checkout), *args], capture_output=True,
            text=True, check=True, timeout=30,
        ).stdout.strip()

    git("init", "-q", "-b", "main")
    git("config", "user.name", "Controller")
    git("config", "user.email", "controller@example.test")
    git("config", "commit.gpgsign", "false")
    git("remote", "add", "origin", "https://github.com/acme/widget.git")
    (checkout / "fix.py").write_text("base\n")
    git("add", "fix.py")
    git("commit", "-qm", "base")
    branch = "issue/2050-a1"
    git("switch", "-qc", branch)
    fd = os.open(checkout, os.O_RDONLY | os.O_DIRECTORY)
    try:
        publication = ControllerGitPublication.capture(
            fd, checkout, branch, home / "state/worklink/publication",
        )
    finally:
        os.close(fd)
    now = datetime.now(UTC)
    claim = ClaimRecord(2050, 1, "agent", now)
    forge = Forge({})
    forge.comments = [claim.to_comment()]
    events, cancellations = [], []

    def runner(args, **kwargs):
        if args[:2] == ["git", "-C"]:
            return subprocess.run(args, capture_output=True, text=True, timeout=30)
        return forge(args, **kwargs)

    @dataclass(frozen=True)
    class Spec:
        repo_url: str = "https://github.com/acme/widget.git"
        base_ref: str = "main"
        timeout_s: int = 5
        backend_config: dict | None = None
        factory_credential_settings: tuple = ()
        execution: ExecutionPolicy = ExecutionPolicy()

    class Backend:
        name = "opencode"

        def work_spec(self, *args, **kwargs):
            return Spec(backend_config={"test_env": {}})

        async def interpret(self, *args):
            return RawResult(0, None, "success", None, builder_complete=True)

    class Compute:
        def __init__(self, **kwargs):
            pass

        async def launch(self, *args):
            pytest.fail("CI restart must not launch or resume a builder")

        async def cancel(self, handle):
            cancellations.append(("cancel", handle.opencode_session_id))

        async def cleanup(self, handle):
            cancellations.append(("cleanup", handle.opencode_session_id))

    evidence = WorklinkEvidence(
        issue=2050, attempt=1, backend="opencode", branch=branch, checkout=str(checkout),
        started_at=now.isoformat(), finished_at=now.isoformat(), files_changed=["fix.py"],
        diff_stat="1 file", commands=[], tests=TestResult("focused tests", exit_code=0),
        pr_url=None, status="completed", gate_mode="ci", builder_complete=True,
    )

    async def observe(**kwargs):
        return validate_evidence(evidence)

    def push(*args, **kwargs):
        sha = kwargs["publication"].run("rev-parse", "HEAD", check=True).stdout.strip()
        forge.head = sha
        forge.heads[sha] = [{**check(None), "status": "queued", "head_sha": sha}]
        forge.current[sha] = 0

    issue = orchestrator.IssueContext(2050, "Fix", "body", set())
    backend = Backend()
    worker = orchestrator.WorklinkRunner(home=home, repo=checkout, runner=runner,
        registry=SimpleNamespace(get=lambda name: backend, get_compute=lambda name: Compute()))
    monkeypatch.setattr(orchestrator, "observe_evidence", observe)
    monkeypatch.setattr(orchestrator, "_git_push", push)
    monkeypatch.setattr(orchestrator, "_open_pr", lambda *a, **kw: PR)
    monkeypatch.setattr(orchestrator.ChainlinkIssueReader, "read", lambda *a: issue)
    monkeypatch.setattr(orchestrator, "_log_event", lambda name, **kw: events.append((name, kw)))
    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *a: runner)
    monkeypatch.setattr(WorklinkConfig, "load",
        lambda *a: WorklinkConfig(defaults=WorklinkDefaults(ci_wait_timeout_s=3600)))
    monkeypatch.setattr(compute, "OpenCodeDaemonComputeBackend", Compute)
    from mimir_cultivate.worklink.worker_client import WorkerClient
    monkeypatch.setattr(WorkerClient, "for_path_checkout", lambda *a, **kw: object())
    # Model the dead controller without borrowing the test runner's PID.
    monkeypatch.setattr(orchestrator, "process_is_alive", lambda state: False)
    monkeypatch.setattr(control, "process_is_alive", lambda state: False)
    monkeypatch.setattr(run_state, "process_is_alive", lambda state: False)
    monkeypatch.setattr(orchestrator, "WorklinkRunner", lambda **kw: worker)
    (checkout / "fix.py").write_text("published fix\n")
    rig = SimpleNamespace(
        home=home, checkout=checkout, publication=publication, claim=claim, forge=forge,
        worker=worker, events=events, cancellations=cancellations, with_session=True,
    )

    async def start():
        claims = ChainlinkClaims(agent_id=claim.agent_id, runner=runner, home_path=home)
        lease = orchestrator.CheckoutLease(
            2050, 1, checkout, checkout, branch, "main", local_base="main",
            isolated_checkout=True, worker_authorized=True,
        )
        return await worker._finalize(
            issue=issue, claims=claims, claim_record=claim, attempt=1,
            config=WorklinkConfig.load(home / "worklink.yaml"), backend=backend,
            compute=Compute(), compute_result=ComputeResult(0, "", "", handle=LaunchHandle(
                "opencode_daemon", "ses_published", opencode_session_id="ses_published",
                launch_generation="generation",
            ) if rig.with_session else None),
            order=WorkOrder(issue_id=2050, checkout=checkout, prompt="fix", rules=None, timeout_s=5),
            lease=lease, spec=Spec(backend_config={"test_env": {}}), started=now,
            test_cmd=None, root_dirty_before=(), runner=runner, publication=publication,
            terminal_release=orchestrator._TerminalClaimRelease(claims, home, 2050, 1),
            gate_mode="ci",
        )

    rig.start = start
    yield rig
    publication.close()


async def crash_during_wait(rig, monkeypatch):
    """Use production publication/checkpointing, then lose only the waiter."""
    entered = asyncio.Event()
    proceed = asyncio.Event()

    async def pending(*args, **kwargs):
        entered.set()
        await proceed.wait()
        pytest.fail("interrupted waiter unexpectedly resumed")

    with monkeypatch.context() as patch:
        patch.setattr(orchestrator, "wait_for_ci", pending)
        task = asyncio.create_task(rig.start())
        try:
            await asyncio.wait_for(entered.wait(), 5)
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    rig.publication.close()
    state = load_run_state(rig.home, 2050)
    assert state.phase == "ci_wait" and state.ci_deadline_at is not None
    saved, claim, evidence = ci_recovery.load_checkpoint(ci_recovery.checkpoint_path(rig.home, 2050))
    assert saved == state and claim == rig.claim
    assert evidence.head_sha == rig.forge.head and evidence.pr_url == PR
    return state


def update_checkpoint_state(rig, state):
    save_run_state(rig.home, state)
    path = ci_recovery.checkpoint_path(rig.home, 2050)
    data = json.loads(path.read_text())
    data["state"] = state.to_json()
    path.write_text(json.dumps(data))
    return path


@pytest.mark.asyncio
@pytest.mark.parametrize("entry", ["boot", "reaper"])
@pytest.mark.parametrize("with_session", [True, False])
async def test_ci_wait_restart_resumes_then_green(restart_rig, monkeypatch, entry, with_session):
    rig = restart_rig
    rig.with_session = with_session
    state = await crash_during_wait(rig, monkeypatch)
    deadline = (datetime.now(UTC) + timedelta(seconds=45)).isoformat()
    path = update_checkpoint_state(rig, replace(state, ci_deadline_at=deadline))
    observed = []
    original_wait = orchestrator.wait_for_ci

    async def green(*args, **kwargs):
        resumed_state = load_run_state(rig.home, 2050)
        assert resumed_state.ci_deadline_at == deadline
        assert rig.forge.locks and len([c for c in rig.forge.comments if c.startswith("WORKLINK_CLAIM")]) == 1
        assert 0 < kwargs["timeout_s"] <= 45  # Not another configured hour.
        assert args[2:4] == (PR, rig.forge.head)
        assert not any(name == "worklink_dispatch_failed" for name, _ in rig.events)
        observed.append(True)
        rig.forge.heads[rig.forge.head] = [{**check("success"), "head_sha": rig.forge.head}]
        return await original_wait(*args, **kwargs)

    monkeypatch.setattr(orchestrator, "wait_for_ci", green)
    if entry == "boot":
        from mimir_cultivate import server
        children = []
        monkeypatch.setenv("WORKLINK_REPO", str(rig.checkout))

        def spawn(*args, **kwargs):
            children.append(asyncio.create_task(rig.worker.reattach(2050, autonomous=True)))
            return SimpleNamespace(pid=12345)

        assert server.reattach_inflight_worklink_runs(rig.home, popen=spawn) == [2050]
        result = await children[0]
        assert result.status == "completed" and result.review_ready
    else:
        await ci_recovery.resume_for_home(rig.home)
    assert observed == [True] and rig.forge.ready
    assert rig.forge.labels == {"worklink:review"}
    assert not rig.forge.locks and load_run_state(rig.home, 2050) is None
    assert not path.exists()
    assert rig.cancellations == ([("cancel", "ses_published"), ("cleanup", "ses_published")] if with_session else [])
    assert not rig.worker._incident_owner.attempted
    final = json.loads((rig.home / "state/worklink/evidence/2050-1.json").read_text())
    assert final["attempt"] == 1 and final["head_sha"] == rig.forge.head


@pytest.mark.asyncio
async def test_ci_wait_restart_again_retains_checkpoint_and_reservation(restart_rig, monkeypatch):
    rig = restart_rig
    original = await crash_during_wait(rig, monkeypatch)
    entered, proceed = asyncio.Event(), asyncio.Event()

    async def pending(*args, **kwargs):
        entered.set()
        await proceed.wait()

    with monkeypatch.context() as patch:
        patch.setattr(orchestrator, "wait_for_ci", pending)
        task = asyncio.create_task(rig.worker.reattach(2050, autonomous=True))
        try:
            await asyncio.wait_for(entered.wait(), 5)
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    state = load_run_state(rig.home, 2050)
    assert state is not None and state.ci_deadline_at == original.ci_deadline_at
    assert state.opencode_session_id is None  # Quiescence was already verified.
    assert rig.forge.locks and not rig.worker._incident_owner.attempted
    saved, _, _ = ci_recovery.load_checkpoint(ci_recovery.checkpoint_path(rig.home, 2050))
    assert saved == state
    rig.forge.heads[rig.forge.head] = [{**check("success"), "head_sha": rig.forge.head}]
    result = await rig.worker.reattach(2050, autonomous=True)
    assert result.status == "completed" and result.review_ready


@pytest.mark.asyncio
async def test_ci_wait_restart_expired_deadline_is_not_extended(restart_rig, monkeypatch):
    rig = restart_rig
    state = await crash_during_wait(rig, monkeypatch)
    state = replace(state, ci_deadline_at=(datetime.now(UTC) - timedelta(seconds=1)).isoformat())
    path = update_checkpoint_state(rig, state)
    wait = orchestrator.wait_for_ci
    observed = []

    async def expired(*args, **kwargs):
        assert kwargs["timeout_s"] == 0
        observed.append(True)
        return await wait(*args, **kwargs)

    monkeypatch.setattr(orchestrator, "wait_for_ci", expired)
    result = await rig.worker.reattach(2050, autonomous=True)
    assert observed == [True] and result.status == "ci_waiting"
    assert ci_recovery.load_checkpoint(path)[0].ci_deadline_at == state.ci_deadline_at
    assert not rig.worker._incident_owner.attempted and not rig.forge.ready


@pytest.mark.asyncio
async def test_restart_while_building_keeps_interruption_semantics(restart_rig, monkeypatch):
    import uuid

    rig = restart_rig
    state = await crash_during_wait(rig, monkeypatch)
    state = replace(state, phase="spawned", handle_substrate="local_subprocess",
        handle_identifier=str(uuid.uuid4()), shim_pid=99999, process_start_ticks=1,
        ci_deadline_at=None)
    save_run_state(rig.home, state)

    async def no_ci_resume(*args, **kwargs):
        raise AssertionError("building restart entered CI-only recovery")

    monkeypatch.setattr(type(rig.worker), "resume_starved_ci", no_ci_resume)
    result = await rig.worker.reattach(2050, autonomous=True)
    assert result.status == "failed" and "worker shim identity is stale" in result.reason
    assert rig.worker._incident_owner.attempted
    assert load_run_state(rig.home, 2050) is None and not rig.forge.ready
    assert rig.cancellations == [("cancel", "ses_published"), ("cleanup", "ses_published")]


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", [
    "head", "closed", "merged", "missing", "publication", "private_head", "repo",
    "claim", "labels", "revoked_labels", "lock", "state", "deadline", "substrate",
])
async def test_ci_wait_restart_fails_closed(restart_rig, monkeypatch, fault):
    rig = restart_rig
    state = await crash_during_wait(rig, monkeypatch)
    path = ci_recovery.checkpoint_path(rig.home, 2050)
    data = json.loads(path.read_text())
    if fault == "head":
        rig.forge.head = B
    elif fault in {"closed", "merged"}:
        rig.forge.state = fault.upper()
    elif fault == "missing":
        path.unlink()
    elif fault == "publication":
        data["publication"] = None
    elif fault == "repo":
        data["publication"]["repo_slug"] = "foreign/repo"
    elif fault == "private_head":
        captured = ci_recovery.reattach_publication(rig.home, 2050)
        try:
            captured.run("commit", "--allow-empty", "-qm", "moved", check=True)
        finally:
            captured.close()
    elif fault == "claim":
        rig.forge.comments = [replace(rig.claim, agent_id="foreign").to_comment()]
    elif fault == "labels":
        rig.forge.labels.clear()
    elif fault == "revoked_labels":
        rig.forge.labels.add("worklink:ready")
    elif fault == "lock":
        rig.forge.locks.clear()
    elif fault == "state":
        data["state"]["started_at"] = "2026-01-01T00:00:00+00:00"
    elif fault == "deadline":
        state = replace(state, ci_deadline_at=None)
        save_run_state(rig.home, state)
        data["state"] = state.to_json()
    elif fault == "substrate":
        state = replace(state, handle_substrate="local_subprocess")
        save_run_state(rig.home, state)
        data["state"] = state.to_json()
    if fault != "missing":
        path.write_text(json.dumps(data))

    async def unauthorized_wait(*args, **kwargs):
        raise AssertionError("invalid restart entered CI observation")

    monkeypatch.setattr(orchestrator, "wait_for_ci", unauthorized_wait)
    result = await rig.worker.reattach(2050, autonomous=True)
    assert result.status == "failed"
    assert not rig.forge.ready and not rig.forge.reruns
    assert any("WORKLINK_FAILED CI wait interrupted" in comment for comment in rig.forge.comments)
    assert load_run_state(rig.home, 2050) is None
    assert rig.worker._incident_owner.attempted


@pytest.mark.asyncio
async def test_ci_wait_restart_resume_path_mutant(restart_rig, monkeypatch):
    mutate(monkeypatch, type(restart_rig.worker), "_reattach_under_issue_lock",
        'if state.phase == "ci_wait":', "if False:")
    with pytest.raises(AssertionError):
        await test_ci_wait_restart_resumes_then_green(restart_rig, monkeypatch, "boot", True)


@pytest.mark.asyncio
async def test_ci_wait_restart_deadline_reset_mutant(restart_rig, monkeypatch):
    mutate(monkeypatch, type(restart_rig.worker), "resume_starved_ci",
        "ci_deadline_at=state.ci_deadline_at if _restart_state is not None else None,", "ci_deadline_at=None,")
    with pytest.raises(AssertionError):
        await test_ci_wait_restart_resumes_then_green(restart_rig, monkeypatch, "boot", True)


@pytest.mark.asyncio
async def test_ci_wait_restart_requires_publication_mutant(restart_rig, monkeypatch):
    mutate(monkeypatch, type(restart_rig.worker), "resume_starved_ci",
        'if _restart_state is not None or live.outcome in {"red", "conflicting"}:',
        'if live.outcome in {"red", "conflicting"}:')
    with pytest.raises(AssertionError):
        await test_ci_wait_restart_fails_closed(restart_rig, monkeypatch, "publication")


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["closed", "merged"])
async def test_ci_wait_restart_open_pr_guard_mutant(restart_rig, monkeypatch, fault):
    mutate(monkeypatch, ci_gate, "_pr_state_data", 'if data["state"] != "OPEN":', "if False:")
    with pytest.raises(AssertionError):
        await test_ci_wait_restart_fails_closed(restart_rig, monkeypatch, fault)


@pytest.mark.asyncio
@pytest.mark.parametrize("entry", ["boot", "reaper"])
async def test_ci_wait_live_controller_is_left_owned(restart_rig, monkeypatch, entry):
    from mimir_cultivate import server

    rig = restart_rig
    state = await crash_during_wait(rig, monkeypatch)
    monkeypatch.setattr(run_state, "process_is_alive", lambda state: True)

    async def no_reattach(*args, **kwargs):
        raise AssertionError("live controller must keep sole ownership")

    monkeypatch.setattr(type(rig.worker), "reattach", no_reattach)
    if entry == "boot":
        monkeypatch.setenv("WORKLINK_REPO", str(rig.checkout))
        assert server.reattach_inflight_worklink_runs(rig.home,
            popen=lambda *a, **kw: pytest.fail("live CI waiter dispatched")) == []
    else:
        await ci_recovery.resume_for_home(rig.home)
    assert load_run_state(rig.home, 2050) == state
    assert rig.forge.locks and not rig.cancellations


@pytest.mark.asyncio
@pytest.mark.parametrize("entry", ["boot", "reaper"])
async def test_ci_wait_live_controller_guard_mutants(restart_rig, monkeypatch, entry):
    from mimir_cultivate import server

    if entry == "boot":
        mutate(monkeypatch, server, "reattach_inflight_worklink_runs",
            "and process_is_alive(state)", "and False")
    else:
        mutate(monkeypatch, ci_recovery, "reconcile_checkpoint", "if process_is_alive(retained):", "if False:")
    with pytest.raises((AssertionError, pytest.fail.Exception)):
        await test_ci_wait_live_controller_is_left_owned(restart_rig, monkeypatch, entry)


@pytest.mark.asyncio
async def test_ci_wait_reaper_starts_siblings_without_waiting_for_ci(restart_rig, monkeypatch):
    rig = restart_rig
    state = await crash_during_wait(rig, monkeypatch)
    save_run_state(rig.home, replace(state, issue_id=2051))
    first, second = asyncio.Event(), asyncio.Event()

    async def reconcile(home, issue_id):
        if issue_id == 2050:
            first.set()
            await second.wait()
        else:
            await first.wait()
            second.set()

    monkeypatch.setattr(ci_recovery, "reconcile_checkpoint", reconcile)
    await asyncio.wait_for(ci_recovery.resume_for_home(rig.home), 5)
    assert first.is_set() and second.is_set()


@pytest.mark.asyncio
@pytest.mark.parametrize("fault,guard", [
    ("head", 'live.outcome == "moved"'),
    ("private_head", 'publication.run("rev-parse", "HEAD", check=True).stdout.strip() != evidence.head_sha'),
    ("repo", "str(publication.repo_slug).casefold() != repo_slug.casefold()"),
    ("state", "state != _restart_state"),
    ("deadline", "state.ci_deadline_at is None"),
    ("substrate", 'state.handle_substrate != "controller"'),
    ("claim", "latest.agent_id != claim.agent_id"),
    ("labels", "not labels.intersection(waiting_labels)"),
    ("revoked_labels", 'labels.intersection({"worklink:blocked", "worklink:ready", "worklink:review"})'),
    ("lock", "not claims._lock_still_held_by(claim)"),
])
async def test_ci_wait_restart_guard_mutants(restart_rig, monkeypatch, fault, guard):
    mutate(monkeypatch, type(restart_rig.worker), "resume_starved_ci", guard, "False")
    with pytest.raises(AssertionError):
        await test_ci_wait_restart_fails_closed(restart_rig, monkeypatch, fault)
