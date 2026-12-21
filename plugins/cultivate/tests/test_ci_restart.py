"""Controller loss during published CI observation is not builder interruption."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
import json
import os
import shutil
import stat
import subprocess
from types import SimpleNamespace

import pytest

from mimir_cultivate.worklink import ci_gate, ci_recovery, compute, control, orchestrator, run_state, safe_git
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


# The Worklink lock claimant a real Chainlink reports as each lock's agent_id.
TRACKER = "tracker"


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
    # Since #2379 (b02414ba5) a protected leaf binds its CI wait to the exact
    # tracker receipt, so the fake tracker reports what Chainlink does: the
    # configured claimant and a fresh stamp per acquired lock.
    monkeypatch.setenv("MIMIR_WORKLINK_AGENT_ID", TRACKER)
    reservations = iter(range(1, 1000))
    forge.locks["2050"].update(agent_id=TRACKER, claimed_at="reservation-0")

    def runner(args, **kwargs):
        if args[:2] == ["git", "-C"]:
            return subprocess.run(args, capture_output=True, text=True, timeout=30)
        result = forge(args, **kwargs)
        if args[1:3] == ["locks", "claim"] and "already hold" not in result.stdout:
            forge.locks[args[3]].update(agent_id=TRACKER, claimed_at=f"reservation-{next(reservations)}")
        return result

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


def write_checkpoint(rig, data):
    """Persist a checkpoint the way save_checkpoint does.

    Since #2379 the PR ledger's copy is the authority for a protected leaf (the
    file is its projection), so a changed checkpoint goes to both, bound to its
    new identity, keeping the tracker reservation the wait recorded.
    """
    from mimir_cultivate.worklink.pr_ownership import mark_leaf_ci, read_pr_ledger

    mark_leaf_ci(
        rig.home, 2050, 1, PR, head=data["evidence"]["head_sha"], deadline=data["state"]["ci_deadline_at"],
        checkpoint=ci_recovery._checkpoint_identity(data), payload=data,
        remote_claim=read_pr_ledger(rig.home)["remote_claims"].get("2050"),
    )
    path = ci_recovery.checkpoint_path(rig.home, 2050)
    path.write_text(json.dumps(data))
    return path


def remove_checkpoint(rig):
    """Lose the checkpoint itself: the protected ledger copy and its file."""
    from mimir_cultivate.worklink.pr_ownership import pr_ledger_transaction

    with pr_ledger_transaction(rig.home) as ledger:
        ledger["leaf_bindings"]["2050/1"]["payload"] = None
    ci_recovery.checkpoint_path(rig.home, 2050).unlink()


def update_checkpoint_state(rig, state):
    save_run_state(rig.home, state)
    path = ci_recovery.checkpoint_path(rig.home, 2050)
    data = json.loads(path.read_text())
    data["state"] = state.to_json()
    return write_checkpoint(rig, data)


def renumber_metadata(metadata):
    """Model host-mount inode renumbering, preserving private contents/modes."""
    before = metadata.stat()
    retained = metadata.with_name(metadata.name + "-old")
    metadata.rename(retained)
    shutil.copytree(retained, metadata)
    after = metadata.stat()
    assert (before.st_dev, before.st_ino) != (after.st_dev, after.st_ino)


def reattach_capture(rig, capture):
    fd = os.open(rig.checkout, os.O_RDONLY | os.O_DIRECTORY)
    try:
        return ControllerGitPublication.reattach(
            fd, capture, branch=rig.publication.branch,
            metadata_root=rig.home / "state/worklink/publication",
        )
    finally:
        os.close(fd)


def test_publication_capture_has_private_identity_token(restart_rig):
    rig = restart_rig
    capture = rig.publication.recovery_state()
    metadata = rig.publication.metadata_path
    token = metadata / "identity-token"
    assert len(bytes.fromhex(capture["metadata_token"])) == 32
    assert token.read_text() == capture["metadata_token"]
    assert metadata.stat().st_uid == token.stat().st_uid == os.geteuid()
    assert stat.S_IMODE(metadata.stat().st_mode) == 0o700
    assert stat.S_IMODE(token.stat().st_mode) == 0o600


@pytest.mark.parametrize("fault", [
    "directory_owner", "directory_mode", "directory_symlink", "path",
    "token_owner", "token_mode", "token_symlink", "token_directory", "token_fifo",
    "token_changed", "token_trailing", "token_missing", "recreated",
    "invalid_capture", "checkout", "git", "object",
])
def test_publication_reattach_refuses_metadata_tampering(restart_rig, monkeypatch, fault):
    rig = restart_rig
    capture = rig.publication.recovery_state()
    metadata = rig.publication.metadata_path
    token = metadata / "identity-token"
    fifo_fd = -1
    if fault == "directory_mode":
        metadata.chmod(0o750)
    elif fault == "token_mode":
        token.chmod(0o640)
    elif fault in {"directory_owner", "token_owner"}:
        identity = (metadata if fault == "directory_owner" else token).stat()
        original = os.fstat

        def wrong_owner(fd):
            value = original(fd)
            if (value.st_dev, value.st_ino) == (identity.st_dev, identity.st_ino):
                fields = list(value)
                fields[4] = os.geteuid() + 1
                return os.stat_result(fields)
            return value

        monkeypatch.setattr(os, "fstat", wrong_owner)
    elif fault == "directory_symlink":
        retained = metadata.with_name(metadata.name + "-old")
        metadata.rename(retained)
        metadata.symlink_to(retained, target_is_directory=True)
    elif fault == "path":
        # A valid private token at another path is not this publication.
        retained = metadata.with_name("foreign-publication")
        metadata.rename(retained)
        capture["metadata_path"] = str(retained)
    elif fault == "token_changed":
        token.write_text(("0" if capture["metadata_token"][0] != "0" else "1")
                         + capture["metadata_token"][1:])
    elif fault == "token_trailing":
        with token.open("a") as output:
            output.write("x")
    elif fault in {"token_symlink", "token_directory", "token_fifo", "token_missing"}:
        retained = token.with_name("retained-token")
        token.rename(retained)
        if fault == "token_symlink":
            token.symlink_to(retained)
        elif fault == "token_directory":
            token.mkdir(mode=0o600)
        elif fault == "token_fifo":
            os.mkfifo(token, 0o600)
            # A special file can supply the correct bytes; identity must still
            # require a regular controller-private token file.
            fifo_fd = os.open(token, os.O_RDWR | os.O_NONBLOCK)
            os.write(fifo_fd, capture["metadata_token"].encode())
    elif fault == "recreated":
        renumber_metadata(metadata)
        token.unlink()  # Otherwise identical Git metadata cannot replace identity.
    elif fault == "invalid_capture":
        capture["metadata_token"] = "invalid"
        token.write_text("invalid")
    else:
        capture[f"{fault}_identity"]["inode"] += 1
    try:
        with pytest.raises((safe_git.SafeGitError, OSError)):
            with reattach_capture(rig, capture):
                pass
    finally:
        if fifo_fd >= 0:
            os.close(fifo_fd)


@pytest.mark.parametrize("fault,old,new", [
    ("directory_owner", "value.st_uid != os.geteuid() or", ""),
    ("directory_mode", "stat.S_IMODE(value.st_mode) != 0o700", "False"),
    ("invalid_capture",
     "not isinstance(expected, str) or _METADATA_TOKEN.fullmatch(expected) is None", "False"),
    ("token_owner", "or value.st_uid != os.geteuid()", ""),
    ("token_mode", "or stat.S_IMODE(value.st_mode) != 0o600", ""),
    ("token_fifo", "not stat.S_ISREG(value.st_mode)", "False"),
    ("token_symlink", "os.O_NOFOLLOW |", ""),
    ("token_changed", "not secrets.compare_digest(os.read(token_fd, 65), expected.encode(\"ascii\"))", "False"),
    ("token_trailing", "os.read(token_fd, 65)", "os.read(token_fd, 64)"),
])
def test_publication_metadata_guard_mutants(restart_rig, monkeypatch, fault, old, new):
    mutate(monkeypatch, safe_git, "_validate_metadata_token", old, new)
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        test_publication_reattach_refuses_metadata_tampering(restart_rig, monkeypatch, fault)


@pytest.mark.asyncio
@pytest.mark.parametrize("entry", ["boot", "reaper"])
@pytest.mark.parametrize("with_session,slot_wait", [(True, False), (False, False), (False, True)])
@pytest.mark.parametrize("renumbered", [False, True])
async def test_ci_wait_restart_resumes_then_green(
    restart_rig, monkeypatch, entry, with_session, renumbered, slot_wait,
):
    rig = restart_rig
    rig.with_session = with_session
    state = await crash_during_wait(rig, monkeypatch)
    deadline = (datetime.now(UTC) + timedelta(seconds=45)).isoformat()
    state = replace(state, ci_deadline_at=deadline)
    path = update_checkpoint_state(rig, state)
    if slot_wait:
        save_run_state(rig.home, replace(state, phase="ci_slot_wait"))
    if renumbered:
        renumber_metadata(rig.publication.metadata_path)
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


# Captured before restart_rig replaces it with a recording double.
DaemonCompute = compute.OpenCodeDaemonComputeBackend


async def dead_protected_wait(rig, monkeypatch):
    """A protected leaf's CI wait whose controller died, retaining its builder session."""
    rig.with_session = True
    state = await crash_during_wait(rig, monkeypatch)
    assert state.opencode_session_id == "ses_published"
    state = replace(state, ci_deadline_at=(datetime.now(UTC) + timedelta(seconds=45)).isoformat())
    update_checkpoint_state(rig, state)
    return state


def protected_payload(rig):
    from mimir_cultivate.worklink.pr_ownership import leaf_ci_recoveries

    return leaf_ci_recoveries(rig.home)[2050]


def green_ci(rig, monkeypatch, observed):
    wait = orchestrator.wait_for_ci

    async def green(*args, **kwargs):
        observed.append("wait")
        rig.forge.heads[rig.forge.head] = [{**check("success"), "head_sha": rig.forge.head}]
        return await wait(*args, **kwargs)

    monkeypatch.setattr(orchestrator, "wait_for_ci", green)


def tracker_snapshot(rig):
    return json.dumps([sorted(rig.forge.labels), rig.forge.locks, rig.forge.comments], sort_keys=True)


@pytest.mark.asyncio
async def test_ci_slot_wait_recovery_requires_exact_checkpoint(restart_rig, monkeypatch):
    rig = restart_rig
    state = await dead_protected_wait(rig, monkeypatch)
    deadline = datetime.fromisoformat(state.ci_deadline_at) + timedelta(seconds=1)
    mismatched = replace(state, phase="ci_slot_wait", ci_deadline_at=deadline.isoformat())
    save_run_state(rig.home, mismatched)
    before = tracker_snapshot(rig)

    def unexpected_ci(*args, **kwargs):
        pytest.fail("a mismatched slot waiter entered CI recovery")

    monkeypatch.setattr(ci_gate, "_snapshot", unexpected_ci)
    result = await ci_recovery.reconcile_checkpoint(rig.home, 2050)
    assert result.status == "refused"
    assert "cannot verify its retained reservation" in result.reason
    assert load_run_state(rig.home, 2050) == mismatched
    assert tracker_snapshot(rig) == before and not rig.cancellations


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["cancel", "cleanup", "daemon_unreachable", "unverifiable_handle"])
async def test_ci_wait_reaper_refuses_unproven_session_quiescence(restart_rig, monkeypatch, fault):
    from mimir_cultivate.worklink.dispatch_failures import current_failure_record, dispatch_failure_state_dir
    from mimir_cultivate.worklink.worker_client import WorkerClient

    rig = restart_rig
    state = await dead_protected_wait(rig, monkeypatch)
    path = ci_recovery.checkpoint_path(rig.home, 2050)
    checkpoint, payload, tracker = path.read_bytes(), protected_payload(rig), tracker_snapshot(rig)
    recording_compute, bind = compute.OpenCodeDaemonComputeBackend, WorkerClient.for_path_checkout
    snapshot, wait = ci_gate._snapshot, orchestrator.wait_for_ci
    attempts = []

    class UnverifiedSession:
        def __init__(self, **kwargs):
            pass

        async def cancel(self, handle):
            attempts.append(("cancel", handle.opencode_session_id))
            if fault == "cancel":
                raise compute.ComputeCleanupError(handle, "session still active after cancellation")

        async def cleanup(self, handle):
            attempts.append(("cleanup", handle.opencode_session_id))
            raise compute.ComputeCleanupError(handle, "session release unverified")

    class UnreachableDaemon:
        async def session_cancel(self, handle):
            attempts.append(("cancel", handle.opencode_session_id))
            raise ConnectionRefusedError("worker daemon socket refused the connection")

    def unverifiable(*args, **kwargs):
        raise ValueError("retained checkout identity cannot be verified")

    if fault == "daemon_unreachable":
        # The production daemon adapter, so its own error mapping is exercised.
        monkeypatch.setattr(compute, "OpenCodeDaemonComputeBackend", DaemonCompute)
        monkeypatch.setattr(WorkerClient, "for_path_checkout", lambda *a, **kw: UnreachableDaemon())
    elif fault == "unverifiable_handle":
        monkeypatch.setattr(WorkerClient, "for_path_checkout", unverifiable)
    else:
        monkeypatch.setattr(compute, "OpenCodeDaemonComputeBackend", UnverifiedSession)

    async def no_wait(*args, **kwargs):
        raise AssertionError("CI wait resumed beside an unproven builder session")

    def no_snapshot(*args, **kwargs):
        raise AssertionError("CI continuation observed live CI before session quiescence was proven")

    monkeypatch.setattr(orchestrator, "wait_for_ci", no_wait)
    monkeypatch.setattr(ci_gate, "_snapshot", no_snapshot)
    result = await ci_recovery.reconcile_checkpoint(rig.home, 2050)
    assert result.status == "refused" and result.incident_recorded, result
    assert "cannot prove its retained builder session quiescent" in result.reason
    assert "operator action required" in result.reason
    assert attempts == {
        "cancel": [("cancel", "ses_published")],
        "cleanup": [("cancel", "ses_published"), ("cleanup", "ses_published")],
        "daemon_unreachable": [("cancel", "ses_published")],
        "unverifiable_handle": [],
    }[fault]
    # Nothing was resumed, retired, released or relabelled.
    assert not rig.forge.ready and not rig.forge.reruns and tracker_snapshot(rig) == tracker
    assert load_run_state(rig.home, 2050) == state
    assert path.read_bytes() == checkpoint and protected_payload(rig) == payload
    assert "retired_sessions" not in payload and not rig.cancellations
    # The refusal is an operator incident.
    assert rig.worker._incident_owner.attempted
    incident = current_failure_record(dispatch_failure_state_dir(rig.home), 2050)
    assert incident is not None and incident["failure_kind"] == "operator_required"
    assert incident["attempt"] == 1 and "session quiescent" in incident["terminal_error"]
    names = [name for name, _ in rig.events]
    assert "worklink_ci_resume_quiescence_unverified" in names and "worklink_ci_resume_refused" in names

    # Once the daemon can prove quiescence, the next reaper tick continues.
    monkeypatch.setattr(compute, "OpenCodeDaemonComputeBackend", recording_compute)
    monkeypatch.setattr(WorkerClient, "for_path_checkout", bind)
    monkeypatch.setattr(ci_gate, "_snapshot", snapshot)
    monkeypatch.setattr(orchestrator, "wait_for_ci", wait)
    observed = []
    green_ci(rig, monkeypatch, observed)
    await ci_recovery.resume_for_home(rig.home)
    assert observed == ["wait"] and rig.forge.ready and rig.forge.labels == {"worklink:review"}
    assert rig.cancellations == [("cancel", "ses_published"), ("cleanup", "ses_published")]
    assert not rig.forge.locks and load_run_state(rig.home, 2050) is None and not path.exists()


@pytest.mark.asyncio
async def test_ci_wait_reaper_honours_recorded_session_retirement(restart_rig, monkeypatch):
    rig = restart_rig
    await dead_protected_wait(rig, monkeypatch)
    read = orchestrator.ChainlinkIssueReader.read
    lost = []

    def controller_lost_after_proof(*args):
        if not lost:
            lost.append(True)
            raise RuntimeError("controller lost after proving session quiescence")
        return read(*args)

    monkeypatch.setattr(orchestrator.ChainlinkIssueReader, "read", controller_lost_after_proof)
    first = await ci_recovery.reconcile_checkpoint(rig.home, 2050)
    assert first.status == "refused" and lost, first
    assert rig.cancellations == [("cancel", "ses_published"), ("cleanup", "ses_published")]
    proof = protected_payload(rig)
    assert proof["retired_sessions"] == [["ses_published", "generation"]]
    assert json.loads(ci_recovery.checkpoint_path(rig.home, 2050).read_text()) == proof
    # The interrupted continuation left the dead wait, its session pointer and reservation.
    assert load_run_state(rig.home, 2050).opencode_session_id == "ses_published"
    assert rig.forge.locks and not rig.forge.ready
    observed = []
    green_ci(rig, monkeypatch, observed)
    await ci_recovery.resume_for_home(rig.home)
    assert observed == ["wait"] and rig.forge.ready and rig.forge.labels == {"worklink:review"}
    # The recorded proof is honoured: the retired session is not cancelled again.
    assert rig.cancellations == [("cancel", "ses_published"), ("cleanup", "ses_published")]
    assert not rig.forge.locks and load_run_state(rig.home, 2050) is None
    assert not rig.worker._incident_owner.attempted


@pytest.mark.asyncio
async def test_ci_wait_reaper_retirement_proof_is_session_exact(restart_rig, monkeypatch):
    rig = restart_rig
    await dead_protected_wait(rig, monkeypatch)
    # Proof for another session, or another launch of this one, proves nothing here.
    ci_recovery.record_retired_ci_sessions(
        rig.home, 2050, {("ses_other", "generation"), ("ses_published", "relaunched")},
    )
    observed = []
    green_ci(rig, monkeypatch, observed)
    await ci_recovery.resume_for_home(rig.home)
    assert observed == ["wait"] and rig.forge.ready
    assert rig.cancellations == [("cancel", "ses_published"), ("cleanup", "ses_published")]


@pytest.mark.asyncio
async def test_ci_wait_reaper_retires_checkpoint_session_without_run_pointer(restart_rig, monkeypatch):
    rig = restart_rig
    await dead_protected_wait(rig, monkeypatch)
    # The protected checkpoint, not only the run pointer, names the session.
    run_state.run_state_path(rig.home, 2050).unlink()
    observed = []
    green_ci(rig, monkeypatch, observed)
    await ci_recovery.resume_for_home(rig.home)
    assert observed == ["wait"] and rig.forge.ready
    assert rig.cancellations == [("cancel", "ses_published"), ("cleanup", "ses_published")]


@pytest.mark.asyncio
async def test_ci_wait_reaper_retires_run_pointer_session_the_checkpoint_does_not_name(restart_rig, monkeypatch):
    rig = restart_rig
    state = await dead_protected_wait(rig, monkeypatch)
    # The retained run pointer is a repair builder's, corroborated by the protected
    # checkpoint (previous_run), and names a session its state does not.
    repair = replace(
        state, compute_name="opencode_daemon", handle_substrate="opencode_daemon",
        handle_identifier="ses_repair", process_start_ticks=None, phase="spawned",
        opencode_session_id="ses_repair", launch_generation="repair", ci_deadline_at=None,
    )
    data = json.loads(ci_recovery.checkpoint_path(rig.home, 2050).read_text())
    data["previous_run"] = repair.to_json()
    write_checkpoint(rig, data)
    save_run_state(rig.home, repair)
    payload, tracker = protected_payload(rig), tracker_snapshot(rig)
    recording_compute, wait = compute.OpenCodeDaemonComputeBackend, orchestrator.wait_for_ci
    attempts = []

    class RepairSessionUnverified:
        def __init__(self, **kwargs):
            pass

        async def cancel(self, handle):
            attempts.append(("cancel", handle.opencode_session_id))

        async def cleanup(self, handle):
            attempts.append(("cleanup", handle.opencode_session_id))
            if handle.opencode_session_id == "ses_repair":
                raise compute.ComputeCleanupError(handle, "session release unverified")

    async def no_wait(*args, **kwargs):
        raise AssertionError("CI wait resumed beside the run pointer's unproven builder session")

    monkeypatch.setattr(compute, "OpenCodeDaemonComputeBackend", RepairSessionUnverified)
    monkeypatch.setattr(orchestrator, "wait_for_ci", no_wait)
    result = await ci_recovery.reconcile_checkpoint(rig.home, 2050)
    # The run pointer's session is cancelled and cleaned up; unverified, nothing continues.
    assert result.status == "refused" and result.incident_recorded, result
    assert "cannot prove its retained builder session quiescent" in result.reason
    assert {("cancel", "ses_repair"), ("cleanup", "ses_repair")} <= set(attempts), attempts
    assert not rig.forge.ready and not rig.forge.reruns and tracker_snapshot(rig) == tracker
    assert load_run_state(rig.home, 2050) == repair and protected_payload(rig) == payload
    assert "retired_sessions" not in payload and not rig.cancellations

    # Once the daemon verifies it, the next tick retires both sessions and resumes.
    monkeypatch.setattr(compute, "OpenCodeDaemonComputeBackend", recording_compute)
    monkeypatch.setattr(orchestrator, "wait_for_ci", wait)
    observed = []
    green_ci(rig, monkeypatch, observed)
    await ci_recovery.resume_for_home(rig.home)
    assert observed == ["wait"] and rig.forge.ready and rig.forge.labels == {"worklink:review"}
    retired = {session: [op for op, named in rig.cancellations if named == session]
               for _, session in rig.cancellations}
    assert retired == {"ses_repair": ["cancel", "cleanup"], "ses_published": ["cancel", "cleanup"]}, retired
    assert not rig.forge.locks and load_run_state(rig.home, 2050) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("file_copy", ["stale", "removed"])
async def test_ci_wait_reaper_retirement_proof_is_durable_in_the_protected_ledger(
    restart_rig, monkeypatch, file_copy,
):
    rig = restart_rig
    await dead_protected_wait(rig, monkeypatch)
    path = ci_recovery.checkpoint_path(rig.home, 2050)
    unproven = path.read_bytes()
    read = orchestrator.ChainlinkIssueReader.read
    lost = []

    def controller_lost_after_proof(*args):
        if not lost:
            lost.append(True)
            raise RuntimeError("controller lost after proving session quiescence")
        return read(*args)

    monkeypatch.setattr(orchestrator.ChainlinkIssueReader, "read", controller_lost_after_proof)
    first = await ci_recovery.reconcile_checkpoint(rig.home, 2050)
    assert first.status == "refused" and lost, first
    assert rig.cancellations == [("cancel", "ses_published"), ("cleanup", "ses_published")]
    # The protected ledger copy is the authority readers load; the proof is bound there.
    assert ci_recovery.retired_ci_sessions(protected_payload(rig)) == {("ses_published", "generation")}
    # The file is only its projection: a crash between the ledger update and the
    # file write leaves the pre-proof copy, or the copy is lost.
    if file_copy == "stale":
        path.write_bytes(unproven)
    else:
        path.unlink()
    observed = []
    green_ci(rig, monkeypatch, observed)
    await ci_recovery.resume_for_home(rig.home)
    assert observed == ["wait"] and rig.forge.ready and rig.forge.labels == {"worklink:review"}
    # The ledger's proof is honoured: the retired session is not cancelled again.
    assert rig.cancellations == [("cancel", "ses_published"), ("cleanup", "ses_published")]
    assert not rig.forge.locks and load_run_state(rig.home, 2050) is None and not path.exists()
    assert not rig.worker._incident_owner.attempted


@pytest.mark.asyncio
async def test_ci_wait_reaper_proves_quiescence_before_any_continuation_step(restart_rig, monkeypatch):
    rig = restart_rig
    await dead_protected_wait(rig, monkeypatch)
    order = []
    session_compute = compute.OpenCodeDaemonComputeBackend

    class OrderedSession(session_compute):
        async def cancel(self, handle):
            order.append("cancel")
            await super().cancel(handle)

        async def cleanup(self, handle):
            order.append("cleanup")
            await super().cleanup(handle)

    def step(module, name, label):
        original = getattr(module, name)

        def observed(*args, **kwargs):
            order.append(label)
            return original(*args, **kwargs)

        monkeypatch.setattr(module, name, observed)

    finalize = type(rig.worker)._finalize

    async def observed_finalize(self, **kwargs):
        order.append("finalize")
        return await finalize(self, **kwargs)

    monkeypatch.setattr(compute, "OpenCodeDaemonComputeBackend", OrderedSession)
    step(ci_recovery, "record_retired_ci_sessions", "proof")
    step(ci_recovery, "merged_checkpoint_commit", "pr_state")
    step(ci_gate, "_snapshot", "snapshot")
    step(ci_recovery, "reattach_publication", "publication")
    step(orchestrator.ChainlinkIssueReader, "read", "issue")
    monkeypatch.setattr(type(rig.worker), "_finalize", observed_finalize)
    green_ci(rig, monkeypatch, order)
    await ci_recovery.resume_for_home(rig.home)
    assert rig.forge.ready, order
    assert order[:3] == ["cancel", "cleanup", "proof"], order
    assert {"pr_state", "snapshot", "issue", "publication", "finalize", "wait"} <= set(order[3:]), order
    assert "cancel" not in order[3:] and "cleanup" not in order[3:]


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
    "head", "closed", "merged", "missing", "publication", "metadata_token", "private_head", "repo",
    "claim", "labels", "revoked_labels", "lock", "state", "deadline", "substrate",
])
async def test_ci_wait_restart_fails_closed(restart_rig, monkeypatch, fault):
    rig = restart_rig
    state = await crash_during_wait(rig, monkeypatch)
    path = ci_recovery.checkpoint_path(rig.home, 2050)
    data = json.loads(path.read_text())
    original = json.loads(path.read_text())
    if fault == "head":
        rig.forge.head = B
    elif fault in {"closed", "merged"}:
        rig.forge.state = fault.upper()
    elif fault == "missing":
        remove_checkpoint(rig)
    elif fault == "publication":
        data["publication"] = None
    elif fault == "metadata_token":
        (rig.publication.metadata_path / "identity-token").write_text("0" * 64)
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
    if fault != "missing" and data != original:
        write_checkpoint(rig, data)
    checkpoint = path.read_bytes() if fault != "missing" else None

    async def unauthorized_wait(*args, **kwargs):
        raise AssertionError("invalid restart entered CI observation")

    monkeypatch.setattr(orchestrator, "wait_for_ci", unauthorized_wait)
    result = await rig.worker.reattach(2050, autonomous=True)
    assert result.status == "failed"
    assert not rig.forge.ready and not rig.forge.reruns
    assert any("WORKLINK_FAILED CI wait interrupted" in comment for comment in rig.forge.comments)
    assert load_run_state(rig.home, 2050) is None
    assert rig.worker._incident_owner.attempted
    if checkpoint is not None:
        assert path.read_bytes() == checkpoint


@pytest.mark.asyncio
async def test_ci_wait_restart_checkpoint_retention_mutant(restart_rig, monkeypatch):
    mutate(monkeypatch, type(restart_rig.worker), "_reattach_under_issue_lock",
        "terminal_release.label_transition_applied = True",
        'self.home.joinpath("state/worklink/ci-starved", f"{issue_id}.json").unlink(missing_ok=True)\n'
        "        terminal_release.label_transition_applied = True")
    with pytest.raises(FileNotFoundError):
        await test_ci_wait_restart_fails_closed(restart_rig, monkeypatch, "metadata_token")


@pytest.mark.asyncio
async def test_ci_wait_restart_resume_path_mutant(restart_rig, monkeypatch):
    mutate(monkeypatch, type(restart_rig.worker), "_reattach_under_issue_lock",
        'if state.phase in {"ci_wait", "ci_slot_wait"}:', "if False:")
    with pytest.raises(AssertionError):
        await test_ci_wait_restart_resumes_then_green(restart_rig, monkeypatch, "boot", False, False, True)


@pytest.mark.asyncio
async def test_ci_wait_restart_deadline_reset_mutant(restart_rig, monkeypatch):
    mutate(monkeypatch, type(restart_rig.worker), "resume_starved_ci",
        "ci_deadline_at=state.ci_deadline_at if _restart_state is not None or restarting_protected else None,",
        "ci_deadline_at=None,")
    with pytest.raises(AssertionError):
        await test_ci_wait_restart_resumes_then_green(restart_rig, monkeypatch, "boot", True, False, False)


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
@pytest.mark.parametrize("phase", ["ci_wait", "ci_slot_wait"])
async def test_ci_wait_live_controller_is_left_owned(restart_rig, monkeypatch, entry, phase):
    from mimir_cultivate import server

    rig = restart_rig
    state = await crash_during_wait(rig, monkeypatch)
    state = replace(state, phase=phase)
    save_run_state(rig.home, state)
    monkeypatch.setattr(run_state, "process_is_alive", lambda state: True)

    async def no_reattach(*args, **kwargs):
        raise AssertionError("live controller must keep sole ownership")

    # Since #2379 the reaper continues a protected leaf's wait through
    # resume_starved_ci rather than reattach; neither may take it over.
    monkeypatch.setattr(type(rig.worker), "reattach", no_reattach)
    monkeypatch.setattr(type(rig.worker), "resume_starved_ci", no_reattach)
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
@pytest.mark.parametrize("phase", ["ci_wait", "ci_slot_wait"])
async def test_ci_wait_live_controller_guard_mutants(restart_rig, monkeypatch, entry, phase):
    from mimir_cultivate import server

    if entry == "boot":
        mutate(monkeypatch, server, "reattach_inflight_worklink_runs",
            "and process_is_alive(state)", "and False")
    else:
        mutate(monkeypatch, ci_recovery, "reconcile_checkpoint", "if process_is_alive(retained):", "if False:")
    with pytest.raises((AssertionError, pytest.fail.Exception)):
        await test_ci_wait_live_controller_is_left_owned(restart_rig, monkeypatch, entry, phase)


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
    ("claim", "not same_ci_claim(latest, claim)"),
    ("labels", "not labels.intersection(waiting_labels)"),
    ("revoked_labels", 'labels.intersection({"worklink:ready", "worklink:review"})'),
    ("lock", "not claims._lock_still_held_by(claim)"),
])
async def test_ci_wait_restart_guard_mutants(restart_rig, monkeypatch, fault, guard):
    mutate(monkeypatch, type(restart_rig.worker), "resume_starved_ci", guard, "False")
    with pytest.raises(AssertionError):
        await test_ci_wait_restart_fails_closed(restart_rig, monkeypatch, fault)
