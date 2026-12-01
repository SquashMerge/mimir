"""Retained epic operator recovery: real Git and synthetic daemon, no live services."""
from __future__ import annotations

import argparse
import asyncio
from dataclasses import replace
import json
import inspect
import os
import stat
import sys
from pathlib import Path
import subprocess
import textwrap
import tempfile
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

pytest.importorskip("mimir_cultivate")

from mimir_cultivate import commands
from mimir_cultivate.worklink import autonomy, control, identities, session_base_sync
from mimir_cultivate.worklink.backends import feature_factory
from mimir_cultivate.worklink.backends.base import LaunchHandle, SessionRequest
from mimir_cultivate.worklink.daemon_client import DaemonClientError, OpenCodeDaemonClient
from mimir_cultivate.worklink.daemon_sessions import SessionController
from mimir_cultivate.worklink.dispatch_failures import (
    current_failure_record, dispatch_failure_state_dir, record_failure,
)
from mimir_cultivate.worklink.factory_state import FactoryRunRecord, save_factory_record
from mimir_cultivate.worklink.worker_client import WorkerClient
from tests.worklink_daemon_fixtures import FakeOpenCodeDaemon
from tests.stat_helpers import stat_with

SOURCE = "https://github.com/example/project/issues/989"


def git(path, *args, check=True):
    return subprocess.run(["git", "-C", str(path), *args], check=check, capture_output=True, text=True,
                          env={**os.environ, "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null",
                               "GIT_AUTHOR_NAME": "Fixture", "GIT_AUTHOR_EMAIL": "fixture@example.invalid",
                               "GIT_COMMITTER_NAME": "Fixture", "GIT_COMMITTER_EMAIL": "fixture@example.invalid"})


@pytest.fixture
def recovery_home():
    # FD-anchored privileged-path tests must be able to open every ancestor.
    # The inherited daemon TMPDIR can be traverse-only for the builder uid.
    with tempfile.TemporaryDirectory(prefix="retained-resume-", dir="/tmp") as directory:
        yield Path(directory)


@pytest.fixture
def retained_repo(recovery_home, monkeypatch):
    tmp_path = recovery_home
    monkeypatch.setattr(identities, "get_identities", lambda: SimpleNamespace(
        mimir_uid=os.geteuid(), worklink_uid=os.geteuid()))
    checkout = tmp_path / "7-6/checkout"
    sandbox = checkout / ".factory-sandboxes/989"
    sandbox.mkdir(parents=True)
    checkout.parent.chmod(0o750)
    mapping = checkout.parent / "factory-source.json"
    mapping.write_text(json.dumps({"issue_id": 7, "attempt": 6, "run_id": "989",
                                   "source_reference": SOURCE}))
    mapping.chmod(0o640)
    origin = tmp_path / "origin"
    origin.mkdir()
    git(origin, "init", "-b", "main")
    (origin / ".gitignore").write_text(".factory/\n.factory-sandboxes/\n")
    (origin / "verify.sh").write_text("old verify\n")
    git(origin, "add", ".")
    git(origin, "commit", "-m", "base")
    point = git(origin, "rev-parse", "HEAD").stdout.strip()
    git(sandbox, "clone", str(origin), ".")
    git(sandbox, "checkout", "-b", "feature/989")
    (sandbox / "slice.py").write_text("merged slice\n")
    git(sandbox, "add", ".")
    git(sandbox, "commit", "-m", "merged slice")
    tip = git(sandbox, "rev-parse", "HEAD").stdout.strip()
    manifest = sandbox / ".factory/989/run.json"
    manifest.parent.mkdir(parents=True)
    manifest.write_text(json.dumps({
        "run_id": "989", "worktree": ".", "pr_base": "main", "branch": "feature/989",
        "slices": [{"id": "root", "depends_on": [], "base_ref": point,
                    "status": "merged", "merge_commit": tip}],
    }))
    return SimpleNamespace(checkout=checkout, sandbox=sandbox, origin=origin, point=point,
                           tip=tip, manifest=manifest, mapping=mapping, home=tmp_path)


async def wire_recovery(repo, monkeypatch, daemon, daemon_client):
    controller = await SessionController.create(
        daemon_client, getattr(repo, "controller_home", repo.home) / "controller.json",
        request=SessionRequest("epic", {"providerID": "openai", "id": "fixture"},
                               f"--autonomous --max-retries 5 {SOURCE}"),
        issue_id=7, attempt=6, generation="fixture-generation", checkout=repo.checkout,
        environment={"MIMIR_WORK_ITEM_JSON": json.dumps({
            "run_id": "989", "worklink_issue_id": 7, "source": {"url": SOURCE}})}, timeout_s=60)
    sid = controller.record.opencode_session_id
    daemon.finish(sid, outcome="interrupted")
    handle = LaunchHandle("opencode_daemon", sid, opencode_session_id=sid,
                          launch_generation="fixture-generation")
    record = FactoryRunRecord(
        run_id="989", issue_id=7, attempt=6, repository="example/project", base_ref="main",
        branch="feature/989", launcher="/opt/factory/bin/factory.js", sandbox=str(repo.sandbox),
        session=sid, opencode_session_id=sid, handle=handle, status=None, observed_at=None,
        controller_phase="parked", session_checkout=str(repo.checkout), source_reference=SOURCE)
    save_factory_record(repo.home, record)
    # Keep the real worker-client resume validation; replace only executor transport.
    owner_loop = asyncio.get_running_loop()
    async def rpc(self, operation, payload):
        assert payload["opencode_session_id"] == sid
        assert payload["generation"] == handle.launch_generation
        operation = controller.recover_epic(
            issue=self.issue_id, attempt=self.attempt, action=operation,
            sync_base=payload.get("sync_base") is True)
        return await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(operation, owner_loop))
    monkeypatch.setattr(WorkerClient, "_session_rpc", rpc)
    calls = []
    def run(argv):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 0, "[]", "")
    monkeypatch.setattr(control, "_runner", lambda home: run)
    monkeypatch.setattr(autonomy, "chainlink_bin", lambda: "fixture-chainlink")
    return controller, record, calls


def recovery_args(repo, action="resume-session", sync_base=False):
    parser = argparse.ArgumentParser()
    commands.add_argparse(parser.add_subparsers())
    return parser.parse_args(["worklink", action, "7", "--attempt", "6", "--confirm-quiescent",
                              "--home", str(repo.home), *(["--sync-base"] if sync_base else [])])


@pytest.mark.parametrize("action", ["resume-session", "release-session"])
@pytest.mark.parametrize("binding", ["source", "canonical", "unrelated", "wrong-source", "wrong-attempt",
                                    "wrong-issue", "missing", "unresolved"])
async def test_retained_source_session_binding(retained_repo, monkeypatch, action, binding):
    repo = retained_repo
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        controller, record, calls = await wire_recovery(repo, monkeypatch, daemon, client)
        if binding == "canonical":
            # Load through the normal record loader, including the canonical filename.
            from mimir_cultivate.worklink.factory_state import factory_record_path
            factory_record_path(repo.home, "989").unlink()
            canonical = replace(record, run_id="chainlink-7",
                                sandbox=str(repo.checkout / ".factory-sandboxes/chainlink-7"),
                                source_reference=None)
            save_factory_record(repo.home, canonical)
        elif binding == "unrelated":
            from mimir_cultivate.worklink.factory_state import factory_record_path
            factory_record_path(repo.home, "989").unlink()
            save_factory_record(repo.home, replace(record, run_id="990",
                                sandbox=str(repo.checkout / ".factory-sandboxes/990")))
        elif binding in {"wrong-source", "wrong-attempt", "wrong-issue"}:
            item = json.loads(repo.mapping.read_text())
            key, value = {"unrelated": ("run_id", "990"), "wrong-source": ("source_reference", SOURCE + "0"),
                          "wrong-attempt": ("attempt", 5), "wrong-issue": ("issue_id", 8)}[binding]
            item[key] = value
            repo.mapping.write_text(json.dumps(item))
        elif binding == "missing":
            repo.mapping.unlink()
        elif binding == "unresolved":
            save_factory_record(repo.home, replace(record, source_unresolved=True))
        result = await asyncio.to_thread(commands._recover_session, recovery_args(repo, action))
        success = binding in {"source", "canonical"}
        assert result == (0 if success else 1)
        prompts = [body for _, route, _, body in daemon.requests if route.endswith("/prompt")]
        assert len(prompts) == int(success and action == "resume-session")
        if binding == "source" and prompts:
            assert "factory run 989 " in prompts[0]["text"]
        assert any(argv[-1] == "worklink:ready" for argv in calls) == (success and action == "resume-session")
        assert controller.path.exists() == (not success or action != "release-session")


@pytest.mark.parametrize("scenario", ["clean", "conflict", "unchanged", "control-plane", "factory-refusal",
                                     "bad-evidence", "no-flag", "live", "merge-timeout", "race"])
async def test_resume_session_operator_base_sync(retained_repo, monkeypatch, capsys, scenario):
    repo = retained_repo
    if scenario in {"conflict", "merge-timeout"}:
        (repo.sandbox / "verify.sh").write_text("slice version\n")
        git(repo.sandbox, "add", ".")
        git(repo.sandbox, "commit", "-m", "slice changes verify")
    if scenario != "unchanged":
        (repo.origin / (".factory.json" if scenario == "control-plane" else "verify.sh")).write_text("fixed verify\n")
        git(repo.origin, "add", ".")
        git(repo.origin, "commit", "-m", "base fix")
    target = git(repo.origin, "rev-parse", "HEAD").stdout.strip()
    before = git(repo.sandbox, "rev-parse", "HEAD").stdout.strip()
    tree_before = git(repo.sandbox, "rev-parse", "HEAD^{tree}").stdout.strip()
    factory_calls = []
    git_calls = []
    real_run = feature_factory._run_bounded
    def run(argv, **kwargs):
        if argv[0] != "node":
            git_calls.append(argv)
            result = real_run(argv, **kwargs)
            if scenario == "merge-timeout" and "--no-ff" in argv:
                assert result.returncode
                raise subprocess.TimeoutExpired(argv, 60)
            return result
        factory_calls.append(argv)
        head = git(repo.sandbox, "rev-parse", "HEAD").stdout.strip()
        assert argv == [
            "node", "/fixture/factory.js", "sync-base", "989", "--merge-commit", head,
            "--reason", "operator resume-session --sync-base", "--repo", str(repo.sandbox), "--json"]
        assert git(repo.sandbox, "rev-list", "--parents", "-n", "1", head).stdout.split() == [head, before, target]
        assert (repo.sandbox / "verify.sh").read_text() == "fixed verify\n"
        if scenario == "race":
            item = daemon.enqueue(record.session, "input arrived during verify")
            daemon.deliver(record.session, item["id"])
        return subprocess.CompletedProcess(argv, 1 if scenario == "factory-refusal" else 0,
            json.dumps({"run_id": "989", "base_sync": {"merge_commit": head},
                        "branch_point": "0" * 40 if scenario == "bad-evidence" else target}).encode(),
            b"https://credential:secret@example.invalid")
    monkeypatch.setattr(feature_factory, "_run_bounded", run)
    monkeypatch.setattr(feature_factory, "resolve_factory_entrypoint", lambda path: Path("/fixture/factory.js"))
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        controller, record, calls = await wire_recovery(repo, monkeypatch, daemon, client)
        state_dir = dispatch_failure_state_dir(repo.home)
        record_failure(state_dir, issue_id=7, attempt=6, exit_status=1, error="verify unavailable",
                       log_path=None, run_id="989", work_started=True)
        if scenario == "live":
            await client.prompt(record.session, "still working")
        requests_before = len(daemon.requests)
        result = await asyncio.to_thread(commands._recover_session,
                                        recovery_args(repo, sync_base=scenario != "no-flag"))
        success = scenario in {"clean", "no-flag"}
        assert result == (0 if success else 1)
        prompts = [body for _, route, _, body in daemon.requests[requests_before:] if route.endswith("/prompt")]
        assert len(prompts) == int(success)
        assert any(argv[-1] == "worklink:ready" for argv in calls) == success
        assert len(factory_calls) == int(scenario in {"clean", "factory-refusal", "bad-evidence", "race"})
        incident = current_failure_record(state_dir, 7)
        assert (incident is None) is success
        if incident is not None:
            assert incident["active"] is True
        if scenario == "no-flag":
            assert git_calls == []
        assert not (repo.sandbox / ".git/MERGE_HEAD").exists()
        assert git(repo.sandbox, "status", "--porcelain").stdout == ""
        evidence = repo.home / "state/worklink/evidence/7-6-base-sync.json"
        if scenario == "clean":
            assert json.loads(evidence.read_text()) == {
                "issue_id": 7, "attempt": 6, "run_id": "989", "branch_point": target,
                "merge_commit": git(repo.sandbox, "rev-parse", "HEAD").stdout.strip()}
        else:
            assert not evidence.exists()
        if scenario not in {"clean", "factory-refusal", "bad-evidence", "race"}:
            assert git(repo.sandbox, "rev-parse", "HEAD").stdout.strip() == before
            assert git(repo.sandbox, "rev-parse", "HEAD^{tree}").stdout.strip() == tree_before
        if not success:
            expected = {"conflict": "base_sync_merge_conflict", "unchanged": "base_sync_base_not_advanced",
                        "control-plane": "base_sync_control_plane_changed", "factory-refusal": "base_sync_factory_refused",
                        "bad-evidence": "base_sync_evidence_invalid", "live": "retained_running",
                        "merge-timeout": "base_sync_merge_refused",
                        "race": "base_sync_session_not_quiescent"}[scenario]
            output = capsys.readouterr().err
            assert expected in output
            assert "credential" not in output and "secret" not in output
        assert controller.record.operator_resume == ("admitted" if success else "none")


def test_release_session_does_not_accept_sync_base(retained_repo):
    with pytest.raises(SystemExit):
        recovery_args(retained_repo, "release-session", sync_base=True)


@pytest.mark.parametrize("guard", ["identity", "mapping", "manifest-run", "escape", "symlink", "missing-worktree",
                                    "point", "dirty", "branch", "merge-in-progress", "diverged-base", "synced-point"])
def test_operator_base_sync_qualification(retained_repo, monkeypatch, guard):
    repo = retained_repo
    record = SimpleNamespace(factory_run_id="989", checkout_path=str(repo.checkout), issue_id=7, attempt=6)
    manifest = json.loads(repo.manifest.read_text())
    reason = {
        "identity": "base_sync_identity_invalid", "mapping": "base_sync_binding_invalid",
        "manifest-run": "base_sync_worktree_invalid", "escape": "base_sync_worktree_invalid",
        "symlink": "base_sync_worktree_invalid", "point": "base_sync_branch_point_invalid",
        "missing-worktree": "base_sync_worktree_invalid",
        "dirty": "base_sync_worktree_not_clean", "branch": "base_sync_worktree_not_clean",
        "merge-in-progress": "base_sync_worktree_not_clean", "diverged-base": "base_sync_base_not_advanced",
        "synced-point": "base_sync_base_not_advanced",
    }[guard]
    if guard == "identity":
        monkeypatch.setattr(identities, "get_identities", lambda: SimpleNamespace(worklink_uid=os.geteuid() + 1))
    elif guard == "mapping":
        repo.mapping.write_text(json.dumps({"issue_id": 8, "attempt": 6, "run_id": "989"}))
    elif guard == "manifest-run":
        manifest["run_id"] = "990"
    elif guard == "escape":
        manifest["worktree"] = str(repo.origin)
    elif guard == "symlink":
        (repo.sandbox / "linked").symlink_to(repo.sandbox, target_is_directory=True)
        manifest["worktree"] = "linked"
    elif guard == "missing-worktree":
        manifest["worktree"] = "missing"
    elif guard == "point":
        manifest["slices"][0]["base_ref"] = "main"
    elif guard == "dirty":
        (repo.sandbox / "verify.sh").write_text("uncommitted work\n")
    elif guard == "branch":
        manifest["branch"] = "feature/other"
    elif guard == "merge-in-progress":
        (repo.sandbox / ".git/MERGE_HEAD").write_text(repo.point + "\n")
    elif guard == "diverged-base":
        git(repo.origin, "checkout", "--orphan", "replacement")
        git(repo.origin, "commit", "-m", "unrelated base")
        git(repo.origin, "branch", "-M", "main")
    elif guard == "synced-point":
        (repo.origin / "verify.sh").write_text("previous sync fix\n")
        git(repo.origin, "add", ".")
        git(repo.origin, "commit", "-m", "previous sync")
        manifest["base_syncs"] = [{"base": git(repo.origin, "rev-parse", "HEAD").stdout.strip()}]
    repo.manifest.write_text(json.dumps(manifest))
    with pytest.raises(DaemonClientError, match=reason):
        session_base_sync.operator_base_sync(record, repo.home / "controller.json")


@pytest.mark.parametrize("path", [".gitignore", ".factory.json", ".factory/other"])
def test_operator_base_sync_control_plane_paths(retained_repo, path):
    repo = retained_repo
    destination = repo.origin / path
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text("upstream control change\n")
    git(repo.origin, "add", "-f", path)
    git(repo.origin, "commit", "-m", "control plane change")
    record = SimpleNamespace(factory_run_id="989", checkout_path=str(repo.checkout), issue_id=7, attempt=6)
    with pytest.raises(DaemonClientError, match="base_sync_control_plane_changed"):
        session_base_sync.operator_base_sync(record, repo.home / "controller.json")
    assert git(repo.sandbox, "rev-parse", "HEAD").stdout.strip() == repo.tip


@pytest.mark.parametrize("response", [
    {"resumed": True},
    {"resumed": False, "base_sync": {"merge_commit": "a" * 40, "branch_point": "b" * 40}},
    {"resumed": True, "base_sync": {"merge_commit": "a" * 40}},
    {"resumed": True, "base_sync": {"merge_commit": "bad", "branch_point": "b" * 40}},
])
async def test_sync_resume_response_fails_closed(retained_repo, monkeypatch, response):
    peer = WorkerClient.for_path_checkout(retained_repo.checkout, issue_id=7, attempt=6, run_uid=os.geteuid())
    async def rpc(*args):
        return response
    monkeypatch.setattr(peer, "_session_rpc", rpc)
    with pytest.raises(RuntimeError, match="retained_resume_unverified"):
        await peer.session_resume(LaunchHandle("opencode_daemon", "ses_fixture",
            opencode_session_id="ses_fixture", launch_generation="fixture"), sync_base=True)


@pytest.mark.parametrize("defect", ["substrate", "session", "generation"])
async def test_sync_resume_handle_fails_closed(retained_repo, monkeypatch, defect):
    peer = WorkerClient.for_path_checkout(retained_repo.checkout, issue_id=7, attempt=6, run_uid=os.geteuid())
    async def rpc(*args):
        return {"resumed": True, "base_sync": {"merge_commit": "a" * 40, "branch_point": "b" * 40}}
    monkeypatch.setattr(peer, "_session_rpc", rpc)
    handle = LaunchHandle("local_subprocess" if defect == "substrate" else "opencode_daemon", "ses_fixture",
                          opencode_session_id="ses_other" if defect == "session" else "ses_fixture",
                          launch_generation=None if defect == "generation" else "fixture")
    with pytest.raises(ValueError, match="invalid daemon session handle"):
        await peer.session_resume(handle, sync_base=True)


@pytest.mark.parametrize("operation,value", [
    ("session_resume", False), ("session_resume", 1), ("session_resume", "true"),
    ("session_release_quiescent", True), ("session_create", True),
])
def test_sync_base_rpc_is_explicit_resume_only(operation, value):
    from mimir_cultivate.worklink.worker_exec import _handle_session
    request = dict.fromkeys(("version", "op", "executor_identity", "issue", "attempt", "device", "inode",
                             "path", "generation", "opencode_session_id"), "fixture")
    request.update(op=operation, sync_base=value)
    with pytest.raises(RuntimeError, match="exact contract"):
        _handle_session(None, request, [123])


def test_sync_resume_executor_keeps_contained_uid_and_extended_budget(retained_repo, monkeypatch):
    from mimir_cultivate.worklink import daemon_service, worker_exec
    from mimir_cultivate.worklink.worker_client import SESSION_BASE_SYNC_TIMEOUT_S
    checkout = retained_repo.checkout
    info = checkout.stat()
    generation = "00000000-0000-4000-8000-000000000001"
    monkeypatch.setattr(worker_exec, "_validate_checkout", lambda *args: None)
    monkeypatch.setattr(worker_exec, "get_identities", lambda: SimpleNamespace(
        mimir_uid=os.geteuid(), worklink_uid=os.geteuid(), worklink_gid=os.getegid()))
    monkeypatch.setattr(daemon_service, "read_json", lambda *args, **kwargs: {
        "version": 1, "launch_generation": generation, "bot_token": "fixture-token", "publishing_identity": None})
    run = Mock(return_value=SimpleNamespace(returncode=0, stdout=b'{"resumed":true}'))
    monkeypatch.setattr(worker_exec.subprocess, "run", run)
    request = {
        "version": 1, "op": "session_resume", "executor_identity": worker_exec.EXECUTOR_PROTOCOL_IDENTITY,
        "path": str(checkout), "issue": 7, "attempt": 6, "device": info.st_dev, "inode": info.st_ino,
        "generation": generation, "opencode_session_id": "ses_fixture", "sync_base": True,
    }
    fd = os.open(checkout, os.O_RDONLY | os.O_DIRECTORY)
    try:
        worker_exec._handle_session(Mock(), request, [fd])
    finally:
        os.close(fd)
    assert run.call_args.args[0] == [daemon_service.UID_HELPER, "worklink", daemon_service.PYTHON,
                                   "-I", "-m", "mimir_cultivate.worklink.daemon_sessions"]
    assert json.loads(run.call_args.kwargs["input"]) == request
    assert run.call_args.kwargs["timeout"] == SESSION_BASE_SYNC_TIMEOUT_S
    assert run.call_args.kwargs["env"]["GH_TOKEN"] == "fixture-token"
    assert "OPENAI_API_KEY" not in run.call_args.kwargs["env"]


@pytest.mark.parametrize("sync_base", [False, True])
async def test_resume_client_wire_opt_in_and_budget(retained_repo, monkeypatch, sync_base):
    from mimir_cultivate.worklink.daemon_config import SESSION_RPC_TIMEOUT_S
    from mimir_cultivate.worklink.worker_client import SESSION_BASE_SYNC_TIMEOUT_S
    peer = WorkerClient.for_path_checkout(retained_repo.checkout, issue_id=7, attempt=6, run_uid=os.geteuid())
    evidence = {"merge_commit": "a" * 40, "branch_point": "b" * 40}
    response = {"resumed": True, **({"base_sync": evidence} if sync_base else {})}
    sock = SimpleNamespace(sendmsg=Mock(), recv=lambda size: json.dumps(response).encode(), close=Mock())
    connect = Mock(return_value=sock)
    monkeypatch.setattr(peer, "_connect", connect)
    result = await peer.session_resume(LaunchHandle("opencode_daemon", "ses_fixture",
        opencode_session_id="ses_fixture", launch_generation="fixture"), sync_base=sync_base)
    packet = json.loads(sock.sendmsg.call_args.args[0][0])
    assert packet.get("sync_base") is (True if sync_base else None)
    connect.assert_called_once_with(SESSION_BASE_SYNC_TIMEOUT_S + 15 if sync_base else SESSION_RPC_TIMEOUT_S)
    assert result == (evidence if sync_base else None)


def mutant(function, before, after):
    """Change one production guard in memory; monkeypatch restores it per test."""
    source = textwrap.dedent(inspect.getsource(function))
    assert source.count(before) == 1
    namespace = dict(function.__globals__)
    exec(compile(source.replace(before, after), "<session-recovery-mutant>", "exec"), namespace)
    return namespace[function.__name__]


@pytest.fixture
def reclaimed_repo(retained_repo, monkeypatch):
    """Real retained modes, modeled chown/worker DAC (also runs without root).

    The worker has only its own gid, never the controller's group. Ownership
    syscalls are modeled like executor uid tests; chmod and no-follow opens are
    real. Teardown restores modes before pytest removes the fixture.
    """
    from mimir_cultivate.worklink import worker_exec

    repo = retained_repo
    ids = SimpleNamespace(mimir_uid=os.geteuid() + 100, worklink_uid=os.geteuid(),
                          worklink_gid=os.getegid())
    controller_gid = os.getegid() + 100
    monkeypatch.setattr(identities, "get_identities", lambda: ids)
    monkeypatch.setattr(worker_exec, "get_identities", lambda: ids)
    monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(repo.home))
    # Production shape is <root>/<repo>/<issue>-<attempt>/checkout.
    root = repo.home / "repo"
    root.mkdir()
    root.chmod(0o755)
    repo.checkout.parent.rename(root / "7-6")
    old_checkout = repo.checkout
    for name in ("checkout", "sandbox", "manifest", "mapping"):
        path = getattr(repo, name)
        setattr(repo, name, root / "7-6" / path.relative_to(old_checkout.parent))
    runtime = repo.checkout.parent / ".factory-runtime"
    runtime.mkdir()
    (runtime / "session.db").write_text("retained")
    repo.checkout.parent.chmod(0o2750)
    repo.checkout.chmod(0o2770)
    repo.manifest.chmod(0o600)
    repo.mapping.chmod(0o640)
    real_stat, real_fstat, real_open = os.stat, os.fstat, os.open
    owners = {}
    paths = [repo.home, root, repo.checkout.parent, *repo.checkout.parent.rglob("*")]
    modes = {path: stat.S_IMODE(path.lstat().st_mode) for path in paths}
    repo.home.chmod(0o755)  # Fixture contains separate worker controller state too.
    for path in paths:
        info = path.lstat()
        owners[info.st_dev, info.st_ino] = (ids.mimir_uid, controller_gid)
    def modeled(info):
        uid, gid = owners.get((info.st_dev, info.st_ino), (info.st_uid, info.st_gid))
        return stat_with(info, st_uid=uid, st_gid=gid)
    monkeypatch.setattr(os, "stat", lambda *a, **kw: modeled(real_stat(*a, **kw)))
    monkeypatch.setattr(os, "fstat", lambda fd: modeled(real_fstat(fd)))
    def chown_info(info, uid, gid):
        old = modeled(info)
        owners[info.st_dev, info.st_ino] = (
            old.st_uid if uid == -1 else uid, old.st_gid if gid == -1 else gid)
    monkeypatch.setattr(os, "fchown", lambda fd, uid, gid: chown_info(real_fstat(fd), uid, gid))
    monkeypatch.setattr(os, "chown", lambda path, uid, gid, **kw:
                        chown_info(real_stat(path, **kw), uid, gid))
    role = ["controller"]
    def absolute(path, dir_fd=None):
        if isinstance(path, int):
            return Path(os.readlink(f"/proc/self/fd/{path}"))
        path = Path(path)
        return path if path.is_absolute() else (
            Path(os.readlink(f"/proc/self/fd/{dir_fd}")) if dir_fd is not None else Path.cwd()) / path
    def allows(path, mode):
        info = modeled(real_stat(path, follow_symlinks=False))
        shift = 6 if info.st_uid == ids.worklink_uid else 3 if info.st_gid == ids.worklink_gid else 0
        return ((info.st_mode >> shift) & mode) == mode
    def access(path, mode, *, dir_fd=None, **kwargs):
        return allows(absolute(path, dir_fd), mode)
    monkeypatch.setattr(os, "access", access)
    def opened(path, flags, *args, dir_fd=None, **kwargs):
        target = absolute(path, dir_fd)
        if role[0] == "worker":
            for parent in target.parents:
                if not allows(parent, os.X_OK):
                    raise PermissionError("modeled worker traversal denied")
            needed = (os.R_OK | os.W_OK if flags & os.O_RDWR
                      else os.W_OK if flags & os.O_WRONLY else os.R_OK)
            checked = target.parent if flags & os.O_CREAT and not target.exists() else target
            if not allows(checked, needed):
                raise PermissionError("modeled worker open denied")
        return real_open(path, flags, *args, dir_fd=dir_fd, **kwargs)
    monkeypatch.setattr(os, "open", opened)
    info = repo.checkout.stat()
    repo.restore_request = {"path": str(repo.checkout), "issue": 7, "attempt": 6,
                            "device": info.st_dev, "inode": info.st_ino, "run_uid": ids.worklink_uid}
    repo.role, repo.ids, repo.owners = role, ids, owners
    repo.controller_home = repo.home / "daemon"
    repo.controller_home.mkdir(mode=0o700)
    try:
        yield repo
    finally:
        role[0] = "controller"
        for path, mode in modes.items():
            if path.exists() and not path.is_symlink():
                path.chmod(mode)


def restore_reclaimed(repo):
    from mimir_cultivate.worklink import worker_exec
    fd = worker_exec._open_factory_checkout(repo.restore_request, restore_retained=True)
    os.close(fd)


def executor_restore_reclaimed(repo, monkeypatch, operation="session_resume"):
    """Exercise the real path-addressed resume wiring; fake only helper transport."""
    from mimir_cultivate.worklink import daemon_service, worker_exec
    generation = "00000000-0000-4000-8000-000000000001"
    with monkeypatch.context() as patch:
        patch.setattr(daemon_service, "read_json", lambda *args, **kwargs: {
            "version": 1, "launch_generation": generation, "bot_token": "fixture-token",
            "publishing_identity": None})
        patch.setattr(worker_exec.subprocess, "run",
                      Mock(return_value=SimpleNamespace(returncode=0, stdout=b'{"resumed":true}')))
        request = {key: value for key, value in repo.restore_request.items() if key != "run_uid"}
        request.update(version=1, op=operation, generation=generation,
                       executor_identity=worker_exec.EXECUTOR_PROTOCOL_IDENTITY,
                       opencode_session_id="ses_fixture")
        fds = []
        try:
            worker_exec._handle_session(Mock(), request, fds)
        finally:
            for fd in fds:
                os.close(fd)


@pytest.mark.parametrize("operation", ["session_release", "session_rearm", "session_release_quiescent"])
def test_only_resume_restores_reclaimed(reclaimed_repo, monkeypatch, operation):
    before = reclaimed_repo.manifest.stat()
    with pytest.raises(RuntimeError, match="isolation boundary is invalid"):
        executor_restore_reclaimed(reclaimed_repo, monkeypatch, operation)
    after = reclaimed_repo.manifest.stat()
    assert (before.st_uid, before.st_gid, before.st_mode) == (after.st_uid, after.st_gid, after.st_mode)


def test_restore_never_rewalks_exposed_boundary(reclaimed_repo):
    repo = reclaimed_repo
    info = repo.checkout.parent.stat()
    repo.owners[info.st_dev, info.st_ino] = (repo.ids.mimir_uid, repo.ids.worklink_gid)
    before = repo.manifest.stat()
    with pytest.raises(RuntimeError, match="checkout ownership or mode is invalid"):
        restore_reclaimed(repo)
    after = repo.manifest.stat()
    assert (before.st_uid, before.st_gid, before.st_mode) == (after.st_uid, after.st_gid, after.st_mode)


def test_restore_refuses_inaccessible_ancestor(reclaimed_repo):
    repo = reclaimed_repo
    repo.checkout.parent.parent.chmod(0o700)
    before = repo.manifest.stat()
    with pytest.raises(RuntimeError, match="retained_checkout_access_invalid: ancestor"):
        restore_reclaimed(repo)
    after = repo.manifest.stat()
    assert (before.st_uid, before.st_gid, before.st_mode) == (after.st_uid, after.st_gid, after.st_mode)


@pytest.mark.parametrize("sync_base", [False, True])
async def test_resume_reclaimed_permissions(reclaimed_repo, monkeypatch, sync_base):
    repo = reclaimed_repo
    (repo.origin / "verify.sh").write_text("fixed verify\n")
    git(repo.origin, "add", ".")
    git(repo.origin, "commit", "-m", "base fix")
    target = git(repo.origin, "rev-parse", "HEAD").stdout.strip()
    real_run = feature_factory._run_bounded
    calls = []
    def run(argv, **kwargs):
        calls.append(argv)
        if argv[0] != "node":
            return real_run(argv, **kwargs)
        head = git(repo.sandbox, "rev-parse", "HEAD").stdout.strip()
        assert "--merge-commit" in argv
        return subprocess.CompletedProcess(argv, 0, json.dumps({
            "run_id": "989", "branch_point": target, "base_sync": {"merge_commit": head}}).encode(), b"")
    monkeypatch.setattr(feature_factory, "_run_bounded", run)
    monkeypatch.setattr(feature_factory, "resolve_factory_entrypoint", lambda path: Path("/fixture/factory.js"))
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        controller, _, _ = await wire_recovery(repo, monkeypatch, daemon, client)
        before = controller.path.read_bytes()
        lock = controller.path.with_suffix(".lock")
        lock.write_text("stable lock")
        lock.chmod(0o600)
        # Access really fails in the worker's modeled uid/group before repair.
        repo.role[0] = "worker"
        with pytest.raises(DaemonClientError, match="retained_checkout_access_invalid: checkout"):
            session_base_sync.require_retained_checkout_access(controller.record)
        repo.role[0] = "controller"
        executor_restore_reclaimed(repo, monkeypatch)
        assert controller.path.read_bytes() == before
        assert stat.S_IMODE(controller.path.stat().st_mode) == 0o600
        assert lock.read_text() == "stable lock"
        assert stat.S_IMODE(lock.stat().st_mode) == 0o600
        assert repo.mapping.stat().st_uid == repo.ids.mimir_uid
        assert stat.S_IMODE(repo.mapping.stat().st_mode) == 0o640
        repo.role[0] = "worker"
        result = await controller.recover_epic(issue=7, attempt=6, action="session_resume", sync_base=sync_base)
        assert result["resumed"] is True
        assert controller.record.operator_resume == "admitted"
        assert any("--no-ff" in argv for argv in calls) == sync_base
        assert any("sync-base" in argv for argv in calls) == sync_base
        assert repo.manifest.stat().st_uid == repo.ids.worklink_uid
        assert repo.manifest.stat().st_mode & 0o007 == 0


@pytest.mark.parametrize("sync_base", [False, True])
async def test_resume_access_failure_is_state_free(reclaimed_repo, monkeypatch, sync_base):
    repo = reclaimed_repo
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        controller, _, _ = await wire_recovery(repo, monkeypatch, daemon, client)
        restore_reclaimed(repo)
        # A controller-protected manifest in an otherwise transferred tree
        # cannot be silently opened up or bypassed by either resume mode.
        info = repo.manifest.stat()
        repo.owners[info.st_dev, info.st_ino] = (repo.ids.mimir_uid, repo.ids.worklink_gid + 100)
        repo.manifest.chmod(0o600)
        before, record = controller.path.read_bytes(), controller.record
        head = git(repo.sandbox, "rev-parse", "HEAD").stdout
        calls = Mock(side_effect=AssertionError("sync started before access check"))
        monkeypatch.setattr(feature_factory, "_run_bounded", calls)
        repo.role[0] = "worker"
        with pytest.raises(DaemonClientError, match="retained_checkout_access_invalid: run_state"):
            await controller.recover_epic(issue=7, attempt=6, action="session_resume", sync_base=sync_base)
        assert controller.path.read_bytes() == before
        assert controller.record == record
        assert controller.record.operator_resume == "none"
        assert git(repo.sandbox, "rev-parse", "HEAD").stdout == head
        calls.assert_not_called()
        assert not any(route.endswith("/prompt") for _, route, _, _ in daemon.requests)


@pytest.mark.parametrize("defect", ["boundary-owner", "boundary-mode", "checkout-owner",
                                     "checkout-worker-writable", "checkout-world-writable",
                                     "entry-owner", "worker-writable", "world-writable",
                                     "mapping-owner", "mapping-fifo", "mapping-link", "mapping-mode", "identity"])
def test_reclaimed_restore_refuses_unsafe_tree(reclaimed_repo, defect):
    repo = reclaimed_repo
    target = (repo.checkout.parent if defect.startswith("boundary") else repo.checkout
              if defect.startswith("checkout") else repo.mapping if defect.startswith("mapping") else repo.manifest)
    if defect.endswith("owner"):
        info = target.stat()
        repo.owners[info.st_dev, info.st_ino] = (repo.ids.worklink_uid, repo.ids.worklink_gid + 100)
    elif defect == "boundary-mode":
        target.chmod(0o2770)
    elif defect.endswith("worker-writable"):
        info = target.stat()
        repo.owners[info.st_dev, info.st_ino] = (repo.ids.mimir_uid, repo.ids.worklink_gid)
        target.chmod(0o2770 if target.is_dir() else 0o660)
    elif defect.endswith("world-writable"):
        target.chmod(0o2772 if target.is_dir() else 0o606)
    elif defect == "mapping-link":
        os.link(repo.mapping, repo.home / "mapping-alias")
    elif defect == "mapping-mode":
        repo.mapping.chmod(0o660)
    elif defect == "mapping-fifo":
        repo.mapping.unlink()
        os.mkfifo(repo.mapping, 0o640)
        info = repo.mapping.stat()
        repo.owners[info.st_dev, info.st_ino] = (repo.ids.mimir_uid, repo.ids.worklink_gid + 100)
    elif defect == "identity":
        repo.restore_request["inode"] += 1
    before = repo.manifest.stat()
    with pytest.raises(RuntimeError, match="retained_checkout_access_invalid:"):
        restore_reclaimed(repo)
    after = repo.manifest.stat()
    assert (before.st_uid, before.st_gid, before.st_mode) == (after.st_uid, after.st_gid, after.st_mode)


@pytest.mark.parametrize("entry", ["checkout", "runtime", "mapping"])
def test_reclaimed_restore_refuses_control_path_symlinks(reclaimed_repo, entry):
    repo = reclaimed_repo
    target = {"checkout": repo.checkout, "runtime": repo.checkout.parent / ".factory-runtime",
              "mapping": repo.mapping}[entry]
    saved = target.with_name(target.name + "-saved")
    target.rename(saved)
    target.symlink_to(saved, target_is_directory=entry != "mapping")
    before = repo.manifest if entry != "checkout" else saved / ".factory-sandboxes/989/.factory/989/run.json"
    info = before.stat()
    with pytest.raises(OSError):
        restore_reclaimed(repo)
    assert before.stat().st_mode == info.st_mode
    assert before.stat().st_uid == info.st_uid
    target.unlink()
    saved.rename(target)


def test_reclaimed_restore_refuses_directory_replacement(reclaimed_repo, monkeypatch):
    repo = reclaimed_repo
    original = os.fstat
    raced = [False]
    def race(fd):
        info = original(fd)
        path = os.readlink(f"/proc/self/fd/{fd}")
        if path == str(repo.manifest.parent) and not raced[0]:
            raced[0] = True
            return stat_with(info, st_ino=info.st_ino + 1)
        return info
    monkeypatch.setattr(os, "fstat", race)
    with pytest.raises(RuntimeError, match="checkout_identity"):
        restore_reclaimed(repo)
    assert repo.manifest.stat().st_uid == repo.ids.mimir_uid


@pytest.mark.parametrize("defect", ["directory-write", "file-write", "hardlink", "fifo",
                                     "state-symlink", "sandbox-symlink"])
async def test_worker_resume_access_guards(reclaimed_repo, monkeypatch, defect):
    repo = reclaimed_repo
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        controller, _, _ = await wire_recovery(repo, monkeypatch, daemon, client)
        restore_reclaimed(repo)
        if defect == "directory-write":
            repo.sandbox.chmod(0o2550)
        elif defect == "file-write":
            repo.manifest.chmod(0o440)
        elif defect == "hardlink":
            os.link(repo.manifest, repo.manifest.with_name("alias"))
        elif defect == "fifo":
            repo.manifest.unlink()
            os.mkfifo(repo.manifest, 0o600)
        elif defect == "state-symlink":
            saved = repo.manifest.with_name("saved.json")
            repo.manifest.rename(saved)
            repo.manifest.symlink_to(saved)
        else:
            saved = repo.sandbox.with_name("saved")
            repo.sandbox.rename(saved)
            repo.sandbox.symlink_to(saved, target_is_directory=True)
        before = controller.path.read_bytes()
        repo.role[0] = "worker"
        with pytest.raises(DaemonClientError, match="retained_checkout_access_invalid"):
            await controller.recover_epic(issue=7, attempt=6, action="session_resume")
        assert controller.path.read_bytes() == before


def test_reclaimed_restore_does_not_follow_links(reclaimed_repo):
    repo = reclaimed_repo
    outside = repo.home / "private"
    outside.write_text("controller secret")
    outside.chmod(0o600)
    before = outside.stat()
    (repo.checkout / "outside-link").symlink_to(outside)
    os.link(outside, repo.checkout / "outside-hardlink")
    for path in (outside, repo.checkout / "outside-link"):
        info = path.lstat()
        repo.owners[info.st_dev, info.st_ino] = (repo.ids.mimir_uid, repo.ids.worklink_gid + 100)
    before = outside.stat()
    restore_reclaimed(repo)
    after = outside.stat()
    assert (before.st_uid, before.st_gid, before.st_mode) == (after.st_uid, after.st_gid, after.st_mode)
    assert outside.read_text() == "controller secret"
    assert (repo.checkout / "outside-hardlink").stat().st_ino != before.st_ino


def test_reported_reclaimed_operator_command_uses_validated_restore(reclaimed_repo, monkeypatch):
    from mimir_cultivate.worklink.autonomy import _RECLAIMED_ATTEMPT_RESTORE_SCRIPT

    repo = reclaimed_repo
    before = repo.manifest.stat()
    monkeypatch.setattr(sys, "argv", ["-c", str(repo.checkout.parent)])
    exec(compile(_RECLAIMED_ATTEMPT_RESTORE_SCRIPT, "<operator-repair>", "exec"), {})
    assert repo.manifest.stat().st_uid == repo.ids.worklink_uid
    assert repo.checkout.parent.stat().st_gid == repo.ids.worklink_gid
    assert repo.manifest.stat().st_ino == before.st_ino
    assert repo.mapping.stat().st_uid == repo.ids.mimir_uid
    assert stat.S_IMODE(repo.checkout.parent.stat().st_mode) == 0o2750


@pytest.mark.parametrize("defect", ["boundary-mode", "entry-owner", "worker-writable"])
def test_reported_reclaimed_operator_command_refuses_unsafe_tree(reclaimed_repo, monkeypatch, defect):
    from mimir_cultivate.worklink.autonomy import _RECLAIMED_ATTEMPT_RESTORE_SCRIPT

    repo = reclaimed_repo
    if defect == "boundary-mode":
        repo.checkout.parent.chmod(0o2770)
    else:
        info = repo.manifest.stat()
        repo.owners[info.st_dev, info.st_ino] = (
            repo.ids.worklink_uid if defect == "entry-owner" else repo.ids.mimir_uid,
            repo.ids.worklink_gid)
        if defect == "worker-writable":
            repo.manifest.chmod(0o660)
    before = repo.manifest.stat()
    monkeypatch.setattr(sys, "argv", ["-c", str(repo.checkout.parent)])
    with pytest.raises(RuntimeError):
        exec(compile(_RECLAIMED_ATTEMPT_RESTORE_SCRIPT, "<operator-repair>", "exec"), {})
    after = repo.manifest.stat()
    assert (before.st_uid, before.st_gid, before.st_mode) == (after.st_uid, after.st_gid, after.st_mode)


@pytest.mark.parametrize("sync_base", [False, True])
async def test_skip_retained_restoration_mutation_killed(reclaimed_repo, monkeypatch, sync_base):
    from mimir_cultivate.worklink import worker_exec
    monkeypatch.setattr(worker_exec, "_handle_session", mutant(worker_exec._handle_session,
        'restore_retained=request["op"] == "session_resume"', "restore_retained=False"))
    with pytest.raises(RuntimeError, match="retained_checkout_access_invalid"):
        await test_resume_reclaimed_permissions(reclaimed_repo, monkeypatch, sync_base)


def test_resume_restoration_scope_mutation_killed(reclaimed_repo, monkeypatch):
    from mimir_cultivate.worklink import worker_exec
    monkeypatch.setattr(worker_exec, "_handle_session", mutant(worker_exec._handle_session,
        'restore_retained=request["op"] == "session_resume"', "restore_retained=True"))
    with pytest.raises(pytest.fail.Exception):
        test_only_resume_restores_reclaimed(reclaimed_repo, monkeypatch, "session_release")


def test_exposed_boundary_restoration_mutation_killed(reclaimed_repo, monkeypatch):
    from mimir_cultivate.worklink import worker_exec
    monkeypatch.setattr(worker_exec, "_open_factory_checkout", mutant(worker_exec._open_factory_checkout,
        "restore_retained and boundary.st_gid != identities.worklink_gid", "restore_retained"))
    with pytest.raises(pytest.fail.Exception):
        test_restore_never_rewalks_exposed_boundary(reclaimed_repo)


def test_ancestor_access_mutation_killed(reclaimed_repo, monkeypatch):
    from mimir_cultivate.worklink import worker_exec
    monkeypatch.setattr(worker_exec, "_open_factory_checkout", mutant(worker_exec._open_factory_checkout,
        'raise RuntimeError("retained_checkout_access_invalid: ancestor")', "pass"))
    with pytest.raises(pytest.fail.Exception):
        test_restore_refuses_inaccessible_ancestor(reclaimed_repo)


@pytest.mark.parametrize("sync_base", [False, True])
async def test_dispatch_before_access_mutation_killed(reclaimed_repo, monkeypatch, sync_base):
    monkeypatch.setattr(SessionController, "recover_epic", mutant(SessionController.recover_epic,
        "require_retained_checkout_access(self.record)",
        'self._persist(operator_resume="dispatching")\n        require_retained_checkout_access(self.record)'))
    with pytest.raises(AssertionError):
        await test_resume_access_failure_is_state_free(reclaimed_repo, monkeypatch, sync_base)


@pytest.mark.parametrize("guard,defect", [
    ("boundary", "boundary-mode"), ("boundary", "boundary-owner"),
    ("checkout_identity", "identity"), ("source_mapping", "mapping-mode"),
    ("source_mapping", "mapping-link"), ("source_mapping", "mapping-owner"),
    ("source_mapping", "mapping-fifo"),
])
def test_restore_boundary_mutations_killed(reclaimed_repo, monkeypatch, guard, defect):
    from mimir_cultivate.worklink import worker_exec
    monkeypatch.setattr(worker_exec, "_open_factory_checkout", mutant(worker_exec._open_factory_checkout,
        f'raise RuntimeError("retained_checkout_access_invalid: {guard}")', "pass"))
    with pytest.raises((AssertionError, pytest.fail.Exception)):
        test_reclaimed_restore_refuses_unsafe_tree(reclaimed_repo, defect)


@pytest.mark.parametrize("defect", ["entry-owner", "worker-writable", "world-writable"])
def test_restore_tree_mutations_killed(reclaimed_repo, monkeypatch, defect):
    from mimir_cultivate.worklink import checkout
    before = 'raise RuntimeError("retained_checkout_access_invalid: checkout_owner")'
    # Root and entry guards share a label; mutate the entry guard only.
    original = checkout._preflight_controller_tree
    source = textwrap.dedent(inspect.getsource(original))
    assert source.count(before) == 2
    namespace = dict(original.__globals__)
    index = source.rindex(before)
    exec(compile(source[:index] + source[index:].replace(before, "pass", 1),
                 "<retained-tree-mutant>", "exec"), namespace)
    monkeypatch.setattr(checkout, "_preflight_controller_tree", namespace[original.__name__])
    with pytest.raises((AssertionError, pytest.fail.Exception)):
        test_reclaimed_restore_refuses_unsafe_tree(reclaimed_repo, defect)


@pytest.mark.parametrize("defect", ["checkout-owner", "checkout-worker-writable", "checkout-world-writable"])
def test_restore_tree_root_mutations_killed(reclaimed_repo, monkeypatch, defect):
    from mimir_cultivate.worklink import checkout
    original = checkout._preflight_controller_tree
    before = 'raise RuntimeError("retained_checkout_access_invalid: checkout_owner")'
    source = textwrap.dedent(inspect.getsource(original))
    namespace = dict(original.__globals__)
    exec(compile(source.replace(before, "pass", 1), "<retained-root-mutant>", "exec"), namespace)
    monkeypatch.setattr(checkout, original.__name__, namespace[original.__name__])
    with pytest.raises((AssertionError, pytest.fail.Exception)):
        test_reclaimed_restore_refuses_unsafe_tree(reclaimed_repo, defect)


def test_restore_race_mutation_killed(reclaimed_repo, monkeypatch):
    from mimir_cultivate.worklink import checkout
    monkeypatch.setattr(checkout, "_preflight_controller_tree", mutant(checkout._preflight_controller_tree,
        'raise RuntimeError("retained_checkout_access_invalid: checkout_identity")', "pass"))
    with pytest.raises(pytest.fail.Exception):
        test_reclaimed_restore_refuses_directory_replacement(reclaimed_repo, monkeypatch)


@pytest.mark.parametrize("entry", ["checkout", "runtime", "mapping"])
def test_restore_no_follow_mutations_killed(reclaimed_repo, monkeypatch, entry):
    from mimir_cultivate.worklink import worker_exec
    original = worker_exec._open_factory_checkout
    source = textwrap.dedent(inspect.getsource(original)).replace(" | os.O_NOFOLLOW", "")
    namespace = dict(original.__globals__)
    exec(compile(source, "<restore-no-follow-mutant>", "exec"), namespace)
    monkeypatch.setattr(worker_exec, original.__name__, namespace[original.__name__])
    with pytest.raises(pytest.fail.Exception):
        test_reclaimed_restore_refuses_control_path_symlinks(reclaimed_repo, entry)


@pytest.mark.parametrize("guard,defect", [
    ("raise PermissionError", "directory-write"),
    ("raise PermissionError", "hardlink"), ("raise PermissionError", "fifo"),
])
async def test_worker_access_mutations_killed(reclaimed_repo, monkeypatch, guard, defect):
    original = session_base_sync.require_retained_checkout_access
    # Mutate the relevant directory-DAC or regular/unlinked-file denial.
    source = textwrap.dedent(inspect.getsource(original))
    index = source.index(guard) if defect == "directory-write" else source.rindex(guard)
    namespace = dict(original.__globals__)
    exec(compile(source[:index] + source[index:].replace(guard, "pass", 1),
                 "<worker-access-mutant>", "exec"), namespace)
    monkeypatch.setattr(session_base_sync, original.__name__, namespace[original.__name__])
    with pytest.raises(pytest.fail.Exception):
        await test_worker_resume_access_guards(reclaimed_repo, monkeypatch, defect)


@pytest.mark.parametrize("defect", ["state-symlink", "sandbox-symlink"])
async def test_worker_no_follow_mutations_killed(reclaimed_repo, monkeypatch, defect):
    original = session_base_sync.require_retained_checkout_access
    source = textwrap.dedent(inspect.getsource(original)).replace(" | os.O_NOFOLLOW", "")
    namespace = dict(original.__globals__)
    exec(compile(source, "<worker-no-follow-mutant>", "exec"), namespace)
    monkeypatch.setattr(session_base_sync, original.__name__, namespace[original.__name__])
    with pytest.raises(pytest.fail.Exception):
        await test_worker_resume_access_guards(reclaimed_repo, monkeypatch, defect)


async def test_worker_write_access_mutation_killed(reclaimed_repo, monkeypatch):
    original = session_base_sync.require_retained_checkout_access
    monkeypatch.setattr(session_base_sync, original.__name__, mutant(original, "os.O_RDWR", "os.O_RDONLY"))
    with pytest.raises(pytest.fail.Exception):
        await test_worker_resume_access_guards(reclaimed_repo, monkeypatch, "file-write")


@pytest.mark.parametrize("mutation,scenario", [
    ("canonical-only", "source"), ("allow-unrelated", "unrelated"), ("allow-unresolved", "unresolved"),
    ("ignore-source", "wrong-source"),
])
async def test_retained_source_binding_mutations_killed(retained_repo, monkeypatch, mutation, scenario):
    before, after = {
        "canonical-only": ('if (not bound_run or record.handle is None',
                           'if (record.run_id != f"chainlink-{args.issue_id}" or record.handle is None'),
        "allow-unrelated": ("if (not bound_run or record.handle is None", "if (False or record.handle is None"),
        "allow-unresolved": ("and not record.source_unresolved", "and True"),
        "ignore-source": ("record.run_id, record.source_reference)", "record.run_id)"),
    }[mutation]
    monkeypatch.setattr(commands, "_recover_session", mutant(commands._recover_session, before, after))
    with pytest.raises(AssertionError):
        await test_retained_source_session_binding(retained_repo, monkeypatch, "resume-session", scenario)


@pytest.mark.parametrize("mutation,scenario", [
    ("skip-abort", "conflict"), ("ignore-control", "control-plane"),
    ("ignore-factory", "factory-refusal"), ("ignore-evidence", "bad-evidence"),
    ("skip-timeout-abort", "merge-timeout"), ("ignore-unadvanced", "unchanged"),
])
async def test_base_sync_flow_mutations_killed(retained_repo, monkeypatch, capsys, mutation, scenario):
    before, after = {
        "skip-abort": ('git("merge", "--abort", reason="base_sync_abort_refused")\n            raise DaemonClientError("base_sync_merge_conflict")',
                       'pass\n            raise DaemonClientError("base_sync_merge_conflict")'),
        "ignore-control": ('raise DaemonClientError("base_sync_control_plane_changed")', "pass"),
        "ignore-factory": ('raise DaemonClientError("base_sync_factory_refused")', "pass"),
        "ignore-evidence": ('raise DaemonClientError("base_sync_evidence_invalid")', "pass"),
        "skip-timeout-abort": ('git("merge", "--abort", reason="base_sync_abort_refused")\n            raise DaemonClientError("base_sync_merge_refused")',
                               'pass\n            raise DaemonClientError("base_sync_merge_refused")'),
        "ignore-unadvanced": ('raise DaemonClientError("base_sync_base_not_advanced")', "pass"),
    }[mutation]
    monkeypatch.setattr(session_base_sync, "operator_base_sync",
                        mutant(session_base_sync.operator_base_sync, before, after))
    with pytest.raises(AssertionError):
        await test_resume_session_operator_base_sync(retained_repo, monkeypatch, capsys, scenario)


@pytest.mark.parametrize("guard,reason", [
    ("identity", "base_sync_identity_invalid"), ("mapping", "base_sync_binding_invalid"),
    ("manifest-run", "base_sync_worktree_invalid"), ("escape", "base_sync_worktree_invalid"),
    ("symlink", "base_sync_worktree_invalid"), ("missing-worktree", "base_sync_worktree_invalid"),
    ("point", "base_sync_branch_point_invalid"),
    ("dirty", "base_sync_worktree_not_clean"), ("branch", "base_sync_worktree_not_clean"),
    ("merge-in-progress", "base_sync_worktree_not_clean"), ("diverged-base", "base_sync_base_not_advanced"),
])
def test_base_sync_qualification_mutations_killed(retained_repo, monkeypatch, guard, reason):
    before = f'raise DaemonClientError("{reason}")'
    monkeypatch.setattr(session_base_sync, "operator_base_sync",
                        mutant(session_base_sync.operator_base_sync, before, "pass"))
    with pytest.raises((AssertionError, pytest.fail.Exception)):
        test_operator_base_sync_qualification(retained_repo, monkeypatch, guard)


async def test_sync_response_guard_mutation_killed(retained_repo, monkeypatch):
    original = WorkerClient.session_resume
    # Only bypass the sync-response guard, not the default resume response guard.
    before = 'raise RuntimeError("retained_resume_unverified")\n    return response["base_sync"]'
    monkeypatch.setattr(WorkerClient, "session_resume", mutant(
        original, before, 'pass\n    return response["base_sync"]'))
    with pytest.raises(pytest.fail.Exception):
        await test_sync_resume_response_fails_closed(retained_repo, monkeypatch, {
            "resumed": False, "base_sync": {"merge_commit": "a" * 40, "branch_point": "b" * 40}})


@pytest.mark.parametrize("defect", ["substrate", "session", "generation"])
async def test_sync_handle_guard_mutation_killed(retained_repo, monkeypatch, defect):
    monkeypatch.setattr(WorkerClient, "session_resume", mutant(WorkerClient.session_resume,
        'raise ValueError("invalid daemon session handle")', "pass"))
    with pytest.raises(pytest.fail.Exception):
        await test_sync_resume_handle_fails_closed(retained_repo, monkeypatch, defect)


def test_sync_rpc_scope_mutation_killed(monkeypatch):
    from mimir_cultivate.worklink import worker_exec
    monkeypatch.setattr(worker_exec, "_handle_session", mutant(worker_exec._handle_session,
        'request["op"] == "session_resume" and request.get("sync_base") is True',
        'request["op"] == "session_resume" or request.get("sync_base") is True'))
    with pytest.raises(AssertionError):
        test_sync_base_rpc_is_explicit_resume_only("session_release_quiescent", True)


def test_sync_rpc_opt_in_mutation_killed(monkeypatch):
    from mimir_cultivate.worklink import worker_exec
    monkeypatch.setattr(worker_exec, "_handle_session", mutant(worker_exec._handle_session,
        'request.get("sync_base") is True', 'bool(request.get("sync_base"))'))
    with pytest.raises(AssertionError):
        test_sync_base_rpc_is_explicit_resume_only("session_resume", 1)


def test_synced_branch_point_mutation_killed(retained_repo, monkeypatch):
    monkeypatch.setattr(session_base_sync, "operator_base_sync", mutant(session_base_sync.operator_base_sync,
        'syncs[-1]["base"] if syncs else root["base_ref"]', 'root["base_ref"]'))
    with pytest.raises(AssertionError):
        test_operator_base_sync_qualification(retained_repo, monkeypatch, "synced-point")


async def test_sync_quiescence_recheck_mutation_killed(retained_repo, monkeypatch, capsys):
    monkeypatch.setattr(SessionController, "recover_epic", mutant(SessionController.recover_epic,
        'raise DaemonClientError("base_sync_session_not_quiescent")', "pass"))
    with pytest.raises(AssertionError):
        await test_resume_session_operator_base_sync(retained_repo, monkeypatch, capsys, "race")


@pytest.mark.parametrize("layer", ["command", "controller"])
async def test_base_sync_requires_opt_in_mutation_killed(retained_repo, monkeypatch, capsys, layer):
    if layer == "command":
        monkeypatch.setattr(commands, "_recover_session", mutant(commands._recover_session,
            'args.worklink_action == "resume-session" and getattr(args, "sync_base", False)', "True"))
    else:
        monkeypatch.setattr(SessionController, "recover_epic", mutant(SessionController.recover_epic,
            "if sync_base:", "if True:"))
    with pytest.raises(AssertionError):
        await test_resume_session_operator_base_sync(retained_repo, monkeypatch, capsys, "no-flag")


def test_base_sync_git_failure_is_fixed_and_credential_free(retained_repo, monkeypatch):
    real_run = feature_factory._run_bounded
    def run(argv, **kwargs):
        if "fetch" in argv:
            return subprocess.CompletedProcess(argv, 1, b"", b"https://credential:secret@example.invalid")
        return real_run(argv, **kwargs)
    monkeypatch.setattr(feature_factory, "_run_bounded", run)
    record = SimpleNamespace(factory_run_id="989", checkout_path=str(retained_repo.checkout), issue_id=7, attempt=6)
    with pytest.raises(DaemonClientError) as exc:
        session_base_sync.operator_base_sync(record, retained_repo.home / "controller.json")
    assert exc.value.reason == "base_sync_fetch_refused"
    assert str(exc.value) == "OpenCode daemon base_sync_fetch_refused"


def test_base_sync_git_failure_mutation_killed(retained_repo, monkeypatch):
    monkeypatch.setattr(session_base_sync, "operator_base_sync", mutant(session_base_sync.operator_base_sync,
        "if checked and result.returncode:", "if False:"))
    with pytest.raises(AssertionError):
        test_base_sync_git_failure_is_fixed_and_credential_free(retained_repo, monkeypatch)
