"""Operator recovery may release only a dead epic's own reservation."""
from __future__ import annotations

import argparse
import asyncio
from contextlib import nullcontext
from dataclasses import replace
import fcntl
import json
import os
import subprocess
from types import SimpleNamespace

import pytest

from mimir_cultivate import commands
from mimir_cultivate.worklink import (
    autonomy, control, daemon_config, daemon_health, daemon_service, daemon_sessions, identities,
)
from mimir_cultivate.worklink.backends.base import LaunchHandle
from mimir_cultivate.worklink.claims import ChainlinkClaims, _CLAIM_CRITICAL_SECTION
from mimir_cultivate.worklink.daemon_client import OpenCodeDaemonClient
from mimir_cultivate.worklink.factory_state import (
    FactoryRecordError, FactoryRunRecord, factory_issue_resource_lock, factory_process_is_verified_dead,
    load_factory_record, save_factory_record,
)
from mimir_cultivate.worklink.worker_client import WorkerClient
from tests.worklink_daemon_fixtures import FakeOpenCodeDaemon, SyntheticFault


@pytest.fixture
def retained_epic(tmp_path, monkeypatch):
    monkeypatch.delenv("MIMIR_WORKLINK_AGENT_ID", raising=False)
    agent = tmp_path / ".chainlink/agent.json"
    agent.parent.mkdir()
    agent.write_text(
        '{"agent_id": "cultivate-worklink", "machine_id": "test-machine", "description": ""}'
    )
    handle = LaunchHandle("opencode_daemon", "ses_epic", opencode_session_id="ses_epic",
                          launch_generation="fixture-generation")
    record = FactoryRunRecord(
        run_id="chainlink-17", issue_id=17, attempt=3, repository="owner/repo",
        base_ref="main", branch="feature/epic", launcher="/fixture/factory.js",
        sandbox=str(tmp_path / "checkout/.factory-sandboxes/chainlink-17"),
        session="ses_epic", opencode_session_id="ses_epic",
        session_checkout=str(tmp_path / "checkout"), handle=handle, children_reaped=True,
        status=None, observed_at=None, controller_phase="parked",
    )
    save_factory_record(tmp_path, record)
    lock = {"issue_id": 17, "agent_id": "cultivate-worklink",
            "claimed_at": "2026-12-07T14:10:00Z"}
    calls, operations, events = [], [], []
    state = SimpleNamespace(lock=lock, release_code=0, record=record,
                            calls=calls, operations=operations, events=events, table_shape="list")

    def assert_fenced():
        with factory_issue_resource_lock(tmp_path, 17) as acquired:
            assert not acquired, "recovery must hold the issue lease"
        with (tmp_path / "state/worklink/chainlink-claim.lock").open("a") as peer:
            with pytest.raises(BlockingIOError):
                fcntl.flock(peer, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def run(argv):
        calls.append(argv)
        if argv[1:3] == ["locks", "list"]:
            locks = [state.lock] if state.lock is not None else []
            if state.table_shape == "mapping":
                locks = {"17": state.lock} if state.lock is not None else {}
            return subprocess.CompletedProcess(argv, 0, json.dumps({
                "locks": locks,
            }), "")
        assert_fenced()
        if argv[1:3] == ["locks", "release"]:
            if getattr(state, "expected_proof", None) is not None:
                saved = load_factory_record(tmp_path, record.run_id)
                assert saved.children_reaped
                assert saved.reaped_by_daemon_generation == state.expected_proof
            if not state.release_code:
                state.lock = None
            return subprocess.CompletedProcess(argv, state.release_code, "", "")
        return subprocess.CompletedProcess(argv, 0, "", "")

    async def recover(handle, **kwargs):
        assert handle == record.handle
        assert_fenced()
        operations.append(kwargs)

    async def no_restart_proof(handle, **kwargs):
        assert handle == record.handle
        assert_fenced()
        return None, None

    monkeypatch.setattr(control, "_runner", lambda home: run)
    monkeypatch.setattr(autonomy, "chainlink_bin", lambda: "fixture-chainlink")
    monkeypatch.setattr(identities, "get_identities", lambda: SimpleNamespace(worklink_uid=os.geteuid()))
    state.client_factory = WorkerClient.for_path_checkout
    monkeypatch.setattr(WorkerClient, "for_path_checkout", lambda *a, **kw: SimpleNamespace(
        session_resume=recover, session_rearm=recover, session_release_quiescent=recover,
        session_rearm_after_restart=no_restart_proof,
    ))
    monkeypatch.setattr("mimir.event_logger.init_logger", lambda *a, **kw: None)
    monkeypatch.setattr(commands, "log_durable_event_sync",
                        lambda name, **data: events.append((name, data)))
    state.run = run
    state.assert_fenced = assert_fenced
    return state


def recover(home, action, *, attempt=3, confirmed=True, daemon_restarted=False):
    return commands._recover_session(argparse.Namespace(
        home=home, issue_id=17, attempt=attempt, confirm_quiescent=confirmed,
        worklink_action=action, sync_base=False, daemon_restarted=daemon_restarted,
    ))


@pytest.mark.parametrize("action", ["resume-session", "rearm-session"])
@pytest.mark.parametrize("table_shape", ["list", "mapping"])
def test_dead_epic_own_claim_recovery(tmp_path, retained_epic, action, table_shape):
    state = retained_epic
    state.table_shape = table_shape
    if table_shape == "mapping":
        state.lock.pop("issue_id")
    assert recover(tmp_path, action) == 0
    assert len(state.operations) == 1
    assert state.lock is None
    assert state.events == [("worklink_epic_lock_reclaimed", {
        "issue_id": 17, "attempt": 3, "claimant": "cultivate-worklink",
        "previous_claimed_at": "2026-12-07T14:10:00Z",
    })]
    assert [argv[1:] for argv in state.calls if argv[1:3] == ["locks", "release"]] == [
        ["locks", "release", "17"],
    ]
    assert state.calls[-1][1:] == ["issue", "label", "17", "worklink:ready"]
    assert load_factory_record(tmp_path, state.record.run_id) == state.record


@pytest.mark.parametrize("action", ["resume-session", "rearm-session"])
@pytest.mark.parametrize("condition", [
    "live-controller", "unsafe-lease", "foreign", "unknown-claimant", "unknown-factory",
    "wrong-attempt", "unconfirmed", "unconfigured-claimant",
])
def test_epic_claim_recovery_refuses_without_mutation(
    tmp_path, retained_epic, capsys, action, condition,
):
    state = retained_epic
    if condition == "foreign":
        state.lock["agent_id"] = "mimir-worklink"
    elif condition in {"unknown-claimant", "unconfigured-claimant"}:
        state.lock.pop("agent_id")
        if condition == "unconfigured-claimant":
            (tmp_path / ".chainlink/agent.json").unlink()
    elif condition == "unknown-factory":
        save_factory_record(tmp_path, replace(state.record, children_reaped=False))
    elif condition == "unsafe-lease":
        lease = tmp_path / "state/worklink/factory-issue-17.lock"
        lease.write_text("")
        lease.chmod(0o644)
    before = load_factory_record(tmp_path, state.record.run_id)
    with factory_issue_resource_lock(tmp_path, 17) if condition == "live-controller" else nullcontext():
        assert recover(tmp_path, action, attempt=4 if condition == "wrong-attempt" else 3,
                       confirmed=condition != "unconfirmed") == 1
    error = capsys.readouterr().err
    assert {
        "wrong-attempt": "retained_attempt_mismatch",
        "unconfirmed": "operator_confirmation_required",
    }.get(condition, "issue has an active claim") in error
    assert not state.operations
    assert not state.events
    assert state.lock is not None
    assert all(argv[1:3] == ["locks", "list"] for argv in state.calls)
    assert load_factory_record(tmp_path, state.record.run_id) == before


def test_epic_claim_recovery_checks_every_factory_record(tmp_path, retained_epic, capsys):
    save_factory_record(tmp_path, replace(
        retained_epic.record, run_id="other-retained-run", children_reaped=False,
        sandbox=str(tmp_path / "checkout/.factory-sandboxes/other-retained-run"),
        source_reference="https://example.invalid/source",
    ))
    assert recover(tmp_path, "resume-session") == 1
    assert "issue has an active claim" in capsys.readouterr().err
    assert not retained_epic.operations
    assert not retained_epic.events


def test_release_session_does_not_take_over_epic_claim(tmp_path, retained_epic, capsys):
    assert recover(tmp_path, "release-session") == 1
    assert "issue has an active claim" in capsys.readouterr().err
    assert not retained_epic.operations
    assert not retained_epic.events


@pytest.mark.parametrize("action", ["resume-session", "rearm-session"])
def test_epic_recovery_without_claim_still_works(tmp_path, retained_epic, action):
    retained_epic.lock = None
    assert recover(tmp_path, action) == 0
    assert len(retained_epic.operations) == 1
    assert not retained_epic.events
    assert not any(argv[1:3] == ["locks", "release"] for argv in retained_epic.calls)


@pytest.mark.parametrize("action", ["resume-session", "rearm-session"])
def test_unclaimed_legacy_epic_requires_verified_daemon_absence(
    tmp_path, retained_epic, monkeypatch, capsys, action,
):
    state = retained_epic
    state.lock = None
    record = replace(state.record, handle=replace(state.record.handle, launch_generation=None),
                     children_reaped=False)
    record_path = save_factory_record(tmp_path, record)
    before = record_path.read_bytes()

    async def probe(handle, *, sync_base_run_id):
        assert handle == record.handle
        assert sync_base_run_id is None
        state.assert_fenced()
        state.operations.append("restart-probe")
        return None, None

    async def ordinary_recovery(handle):
        assert handle == record.handle
        state.operations.append("ordinary-recovery")

    monkeypatch.setattr(WorkerClient, "for_path_checkout", lambda *a, **kw: SimpleNamespace(
        session_rearm_after_restart=probe, session_resume=ordinary_recovery, session_rearm=ordinary_recovery,
    ))

    assert recover(tmp_path, action, daemon_restarted=True) == 1
    assert "legacy daemon session absence unverified" in capsys.readouterr().err
    assert state.operations == ["restart-probe"]
    assert state.calls and all(argv[1:3] == ["locks", "list"] for argv in state.calls)
    assert record_path.read_bytes() == before


@pytest.mark.parametrize("action", ["resume-session", "rearm-session"])
@pytest.mark.parametrize("case,flag,success", [
    ("same", False, False),
    ("same", True, False),
    ("new", False, True),
    ("new-unclaimed", False, True),
    ("new-session-present", False, False),
    ("legacy", False, False),
    ("legacy-already-reaped", False, False),
    ("legacy-session-present", True, False),
    ("legacy", True, True),
    ("legacy-release-retry", True, True),
    ("bad-current-generation", False, False),
    ("bad-previous-generation", False, False),
    ("daemon-error", True, False),
])
async def test_epic_recovery_after_daemon_restart(tmp_path, retained_epic, monkeypatch, action, case, flag, success):
    state = retained_epic
    previous = "8296dcc5-3dcd-4795-8ebc-fb480b4803ce"
    current = previous if case == "same" else "f70e2b86-73ad-459f-aa15-44e61758665a"
    if case == "bad-current-generation":
        current = "invalid"
    if case == "bad-previous-generation":
        previous = "invalid"
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    info = checkout.stat()
    root = tmp_path / "daemon"
    (root / "sessions").mkdir(parents=True)
    monkeypatch.setattr(daemon_config, "DAEMON_ROOT", str(root))
    monkeypatch.setattr(daemon_service, "RuntimePaths", lambda: SimpleNamespace(daemon=root))
    monkeypatch.setattr(daemon_service, "read_json", lambda *a, **kw: {"launch_generation": current})
    monkeypatch.setattr(identities, "assert_worklink_identity", lambda _: None)
    monkeypatch.setattr(WorkerClient, "for_path_checkout", state.client_factory)
    async with FakeOpenCodeDaemon() as daemon:
        monkeypatch.setattr(daemon_health, "load_api", lambda *a, **kw: {
            "url": daemon.base_url, "username": daemon.username, "password": daemon.password,
        })
        sid = "ses_missing"
        if case.endswith("session-present"):
            async with OpenCodeDaemonClient(**daemon.connection) as client:
                sid = (await client.create_session(directory=str(checkout), model={"providerID": "openai", "id": "x"},
                                                   permissions=[]))["data"]["id"]
        daemon.requests.clear()
        if case == "daemon-error":
            daemon.faults[("GET", f"/api/session/{sid}")].append(SyntheticFault(status=500))
        legacy = case.startswith("legacy")
        record = replace(state.record, session=sid, opencode_session_id=sid, lock_session=sid,
                         handle=LaunchHandle("opencode_daemon", sid, opencode_session_id=sid,
                                             launch_generation=None if legacy else previous),
                         children_reaped=case == "legacy-already-reaped", controller_phase="failed",
                         controller_error="daemon session quiescence unverified; retain checkout and recovery state")
        save_factory_record(tmp_path, record)
        assert not factory_process_is_verified_dead(load_factory_record(tmp_path, record.run_id))
        if case == "new-unclaimed":
            state.lock = None
        if success:
            state.expected_proof = current
        loop = asyncio.get_running_loop()

        async def rpc(self, operation, payload):
            state.assert_fenced()
            state.operations.append(operation)
            assert operation == "session_rearm"
            request = {"op": operation, "issue": self.issue_id, "attempt": self.attempt,
                       "path": str(self.path_checkout), "device": info.st_dev, "inode": info.st_ino, **payload}
            return await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(
                daemon_sessions._executor_operation(request), loop))

        monkeypatch.setattr(WorkerClient, "_session_rpc", rpc)
        if case == "legacy-release-retry":
            state.release_code = 1
            assert await asyncio.to_thread(recover, tmp_path, action, daemon_restarted=True) == 1
            assert state.lock is not None
            assert not any(argv[-1] == "worklink:ready" for argv in state.calls)
            state.release_code = 0
        # A retry uses the persisted proof without a new attestation or RPC.
        assert await asyncio.to_thread(
            recover, tmp_path, action, daemon_restarted=flag and case != "legacy-release-retry",
        ) == (0 if success else 1)
        saved = load_factory_record(tmp_path, record.run_id)
        assert saved == (replace(record, children_reaped=True, reaped_by_daemon_generation=current)
                         if success else record)
        assert factory_process_is_verified_dead(saved) is success
        assert (state.lock is None) is success
        assert any(argv[-1] == "worklink:ready" for argv in state.calls) is success
        assert state.operations == ([] if legacy and not flag else ["session_rearm"])
        assert not any(method == "POST" for method, *_ in daemon.requests)


@pytest.mark.parametrize("defect", ["unreaped", "no-handle", "non-daemon", "same-generation", "invalid-generation"])
def test_factory_reap_evidence_requires_retired_daemon_binding(retained_epic, defect):
    payload = retained_epic.record.to_json()
    payload["reaped_by_daemon_generation"] = "f70e2b86-73ad-459f-aa15-44e61758665a"
    if defect == "unreaped":
        payload["children_reaped"] = False
    elif defect == "no-handle":
        payload["handle"] = None
    elif defect == "non-daemon":
        payload["handle"] = {"substrate": "local_subprocess", "identifier": "123", "process_start_ticks": 42,
                             "shim_pid": None}
        payload.update(session=None, opencode_session_id=None, lock_session=None)
    elif defect == "same-generation":
        payload["handle"]["launch_generation"] = payload["reaped_by_daemon_generation"]
    else:
        payload["reaped_by_daemon_generation"] = "invalid"
    with pytest.raises(FactoryRecordError, match="daemon retirement"):
        FactoryRunRecord.from_json(payload)


@pytest.mark.parametrize("changed", ["foreign", "new-claim", "missing", "release-failed", "retry-foreign"])
def test_epic_claim_release_revalidates_under_mutex(tmp_path, retained_epic, capsys, monkeypatch, changed):
    state = retained_epic
    original_run = state.run
    reads = 0
    releases = 0

    def run(argv):
        nonlocal reads, releases
        if argv[1:3] == ["locks", "list"]:
            reads += 1
            if (reads == 2 and changed == "foreign") or (reads == 3 and changed == "retry-foreign"):
                state.lock = {**state.lock, "agent_id": "another-worker"}
            elif reads == 2 and changed == "new-claim":
                state.lock = {**state.lock, "claimed_at": "2026-12-07T21:32:00Z"}
            elif reads == 2 and changed == "missing":
                state.lock = None
        if argv[1:3] == ["locks", "release"] and changed == "retry-foreign":
            releases += 1
            if releases == 1:
                state.calls.append(argv)
                return subprocess.CompletedProcess(argv, 1, "", "another git process seems to be running")
        return original_run(argv)

    monkeypatch.setattr(control, "_runner", lambda home: run)
    monkeypatch.setattr("mimir_cultivate.worklink.claims.time.sleep", lambda delay: None)
    if changed == "release-failed":
        state.release_code = 1
    assert recover(tmp_path, "resume-session") == 1
    expected = "claim release failed" if changed == "release-failed" else "issue has an active claim"
    assert expected in capsys.readouterr().err
    assert not any(name == "worklink_epic_lock_reclaimed" for name, _ in state.events)
    assert not any(argv[1] == "issue" for argv in state.calls)
    assert len([argv for argv in state.calls if argv[1:3] == ["locks", "release"]]) == (
        1 if changed in {"release-failed", "retry-foreign"} else 0
    )


@pytest.mark.parametrize("configured, claimant", [("cultivate-worklink", "another-worker"), (None, None)])
def test_epic_claim_release_helper_never_releases_foreign_claim(
    tmp_path, monkeypatch, configured, claimant,
):
    """The helper must deny even when its caller supplied a foreign or unknown snapshot."""
    if configured is None:
        monkeypatch.delenv("MIMIR_WORKLINK_AGENT_ID", raising=False)
    else:
        monkeypatch.setenv("MIMIR_WORKLINK_AGENT_ID", configured)
    foreign = {"issue_id": 17, "agent_id": claimant, "claimed_at": "prior"}
    calls = []

    def run(argv):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 0, json.dumps({"locks": [foreign]}), "")

    claims = ChainlinkClaims(agent_id="operator", runner=run, home_path=tmp_path)
    with control._claim_mutex(tmp_path):
        token = _CLAIM_CRITICAL_SECTION.set(True)
        try:
            with pytest.raises(ValueError, match="issue has an active claim"):
                claims.release_epic_claim_for_recovery(17, 3, previous_lock=foreign)
        finally:
            _CLAIM_CRITICAL_SECTION.reset(token)
    assert len(calls) == 1


@pytest.mark.parametrize("locks", [
    [{"issue_id": 17, "agent_id": "cultivate-worklink"}] * 2,
    [{"issue_id": 17, "agent_id": "cultivate-worklink"}, {"issue_id": "unknown"}],
    [{"issue_id": 17}],
    {"17": True},
])
def test_epic_claim_recovery_rejects_ambiguous_lock_table(locks):
    def run(argv):
        return subprocess.CompletedProcess(argv, 0, json.dumps({"locks": locks}), "")

    with pytest.raises(ValueError):
        commands._require_no_active_claim(17, run, "chainlink", allowed_claimant="cultivate-worklink")
