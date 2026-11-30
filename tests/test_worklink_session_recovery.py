"""Retained epic operator recovery: real Git and synthetic daemon, no live services."""
from __future__ import annotations

import argparse
import asyncio
from dataclasses import replace
import json
import inspect
import os
from pathlib import Path
import subprocess
import textwrap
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

SOURCE = "https://github.com/example/project/issues/989"


def git(path, *args, check=True):
    return subprocess.run(["git", "-C", str(path), *args], check=check, capture_output=True, text=True,
                          env={**os.environ, "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null",
                               "GIT_AUTHOR_NAME": "Fixture", "GIT_AUTHOR_EMAIL": "fixture@example.invalid",
                               "GIT_COMMITTER_NAME": "Fixture", "GIT_COMMITTER_EMAIL": "fixture@example.invalid"})


@pytest.fixture
def retained_repo(tmp_path, monkeypatch):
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
        daemon_client, repo.home / "controller.json",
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
