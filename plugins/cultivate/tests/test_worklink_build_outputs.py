"""Retained output reclamation and discriminating safety-guard mutations."""

from __future__ import annotations

from contextlib import contextmanager
import importlib
import inspect
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import textwrap
import threading
from types import FunctionType, SimpleNamespace

import pytest

from mimir_cultivate import commands
from mimir_cultivate.repository import RepositoryInventory
from mimir_cultivate.worklink import (
    autonomy, build_outputs as outputs, checkout, factory_state, identities, publication_checkout,
    merge_closure, orchestrator, run_state, safe_git, worker_client, worker_exec,
)


def git(path, *args):
    return subprocess.run(
        ["git", "-C", str(path), *args], check=True, capture_output=True, text=True,
    ).stdout


def tracker_response(args, *, status="open", labels=(), locks=(), issue=7):
    if args[1:3] == ["locks", "list"]:
        payload = {"locks": list(locks)}
    else:
        assert args[1:3] == ["issue", "show"]
        payload = {
            "id": issue, "status": status, "labels": list(labels), "comments": [], "parent_id": None,
        }
    return subprocess.CompletedProcess(args, 0, json.dumps(payload), "")


@pytest.fixture
def rig(monkeypatch):
    # The real executor containment check must list its ancestors. Deployment
    # TMPDIR can have search-only parents; don't weaken the production check.
    with tempfile.TemporaryDirectory(prefix="build-output-test-", dir="/tmp") as directory:
        tmp_path = Path(directory)
        monkeypatch.delenv("WORKLINK_REPO", raising=False)
        monkeypatch.delenv("MIMIR_WORKLINK_REPO", raising=False)
        monkeypatch.setattr(checkout, "_cultivate_selected", lambda: False)
        monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(tmp_path / "worker-checkouts"))
        home = tmp_path / "home"
        home.mkdir()
        repo = tmp_path / "repo"
        repo.mkdir()
        git(repo, "init", "-q", "-b", "main")
        git(repo, "config", "user.name", "Test")
        git(repo, "config", "user.email", "test@example.test")
        git(repo, "remote", "add", "origin", str(repo))
        (repo / ".gitignore").write_text("target/\nnode_modules/\ncustom-build/\nevidence/\n")
        (repo / "source.py").write_text("source\n")
        git(repo, "add", ".")
        git(repo, "commit", "-qm", "base")
        attempt = tmp_path / ".worklink" / "repo" / "7-1"
        attempt.parent.mkdir(parents=True)
        git(repo, "clone", "-q", str(repo), str(attempt))
        git(attempt, "checkout", "-qb", "issue/7-a1")
        for name in ("target", "node_modules", "custom-build", "evidence"):
            (attempt / name).mkdir()
            (attempt / name / "keep-or-delete").write_bytes(b"x" * 8192)
        (attempt / "untracked.txt").write_text("preserve me")
        evidence = home / "state/worklink/evidence/7-1.json"
        evidence.parent.mkdir(parents=True)
        evidence.write_text(json.dumps({"issue": 7, "attempt": 1, "status": "blocked"}))
        events = []
        tracker = {"status": "open", "labels": [], "locks": []}
        monkeypatch.setattr(autonomy, "_log_best_effort", lambda event, **fields: events.append((event, fields)))
        monkeypatch.setattr(outputs, "_cleanup_runner", lambda home: lambda args: tracker_response(args, **tracker))
        yield SimpleNamespace(home=home, repo=repo, attempt=attempt, evidence=evidence, events=events, tracker=tracker)


def sweep(rig, *, remove=True, runner=None):
    return outputs.retained_build_outputs(rig.home, rig.repo, remove=remove, runner=runner)


def assert_outputs_kept(rig):
    assert (rig.attempt / "target/keep-or-delete").exists()
    assert (rig.attempt / "node_modules/keep-or-delete").exists()


def inventory(rig, names):
    (rig.home / "repositories.yaml").write_text(
        json.dumps({"repositories": [{
            "slug": "test/repo", "root": str(rig.repo), "mode": "rw",
            "origin": "https://github.com/test/repo.git", "base_branch": "main",
            "build_output_dirs": names,
        }]}),
    )


@pytest.mark.parametrize("status", ["completed", "merged", "closed", "blocked", "failed", "stopped"])
def test_terminal_outputs_removed_source_git_evidence_preservation_kept(rig, status):
    rig.evidence.write_text(json.dumps({"issue": 7, "attempt": 1, "status": status}))
    before = sweep(rig, remove=False)
    assert before["retained_bytes"] >= before["build_output_bytes"] > 0, (before, rig.events)
    assert before["attempts"] == 1
    assert_outputs_kept(rig)
    result = sweep(rig)
    assert result["unavailable"] == 0, rig.events
    assert not (rig.attempt / "target").exists()
    assert not (rig.attempt / "node_modules").exists()
    assert (rig.attempt / ".git/HEAD").exists()
    assert (rig.attempt / "source.py").read_text() == "source\n"
    assert (rig.attempt / "untracked.txt").read_text() == "preserve me"
    assert (rig.attempt / "evidence/keep-or-delete").exists()
    assert rig.evidence.exists()
    event, fields = rig.events[-1]
    assert event == "worklink_build_outputs_removed"
    assert fields["attempt"] == 1
    assert fields["directories"] == ["target", "node_modules"]
    assert fields["bytes_freed"] == before["build_output_bytes"]
    after = sweep(rig, remove=False)
    assert before["retained_bytes"] - after["retained_bytes"] >= fields["bytes_freed"]
    sweep(rig)
    assert len(rig.events) == 1
    assert "untracked.txt" in git(rig.attempt, "ls-files", "--others", "--exclude-standard")


def test_existing_backlog_swept_before_ttl(rig):
    assert autonomy.prune_stale_attempt_checkouts_for_home(rig.home, repo=rig.repo) == []
    assert rig.attempt.exists()
    assert not (rig.attempt / "target").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["leaf", "factory"])
async def test_ended_run_triggers_cleanup_without_waiting_for_reaper(rig, monkeypatch, kind):
    async def ended(*args, **kwargs):
        return orchestrator.WorklinkRunResult(7, 1, "blocked")

    runner = orchestrator.WorklinkRunner(rig.home, rig.repo)
    monkeypatch.setattr(orchestrator.WorklinkRunner,
                        "_run_under_issue_lock" if kind == "leaf" else "_run_factory_070", ended)
    result = await (runner.run(7) if kind == "leaf" else runner.run_epic(7))
    assert result.status == "blocked"
    assert not (rig.attempt / "target").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["leaf", "factory"])
@pytest.mark.parametrize("status", ["refused", "blocked", "failed"])
async def test_no_attempt_admitted_does_not_start_cleanup(rig, monkeypatch, kind, status):
    from mimir_cultivate.worklink.control import _claim_mutex

    async def not_admitted(*args, **kwargs):
        return orchestrator.WorklinkRunResult(7, None, status)

    def unexpected_sweep(*args, **kwargs):
        pytest.fail("admission without an attempt must not acquire the claim lock again")

    monkeypatch.setattr(orchestrator.WorklinkRunner,
                        "_run_under_issue_lock" if kind == "leaf" else "_run_factory_070", not_admitted)
    monkeypatch.setattr(outputs, "retained_build_outputs", unexpected_sweep)
    runner = orchestrator.WorklinkRunner(rig.home, rig.repo)
    # Reconciliation can attempt admission while holding this lock. Keep
    # the sweep tripwire above so a regression fails instead of deadlocking.
    with _claim_mutex(rig.home):
        result = await (runner.run(7) if kind == "leaf" else runner.run_epic(7))
    assert result.attempt is None
    assert result.status == status
    assert_outputs_kept(rig)


@pytest.mark.parametrize("status", ["refused", "blocked", "failed"])
def test_factory_wrapper_without_admitted_attempt_does_not_sweep(rig, monkeypatch, status):
    from mimir_cultivate.worklink.control import _claim_mutex

    monkeypatch.setattr(orchestrator, "_run_worklink_epic_under_lease",
                        lambda **kwargs: orchestrator.WorklinkRunResult(7, None, status))

    def unexpected_sweep(*args, **kwargs):
        pytest.fail("factory admission without an attempt must not sweep")

    monkeypatch.setattr(outputs, "retained_build_outputs", unexpected_sweep)
    with _claim_mutex(rig.home):
        result = orchestrator.run_worklink_epic(home=rig.home, repo=rig.repo, issue_id=7)
    assert result.attempt is None
    assert result.status == status
    assert_outputs_kept(rig)


def state(rig, *, checkout_path=None):
    return run_state.WorklinkRunState(
        issue_id=7, attempt=2, backend="opencode", compute_name="local",
        handle_substrate="controller", handle_identifier=str(os.getpid()), branch="issue/7-a2",
        base_ref="main", local_base="main", repo=str(rig.repo), repo_url="",
        test_command=None, started_at="2026-12-06T00:00:00+00:00",
        checkout=str(checkout_path or rig.attempt),
    )


@pytest.mark.parametrize("kind", ["running", "reused", "no-checkout", "malformed", "ci-hold"])
def test_running_or_resumable_checkout_untouched(rig, monkeypatch, kind):
    worktree = refused_slice(rig.attempt, "broken", run_id="7")
    cargo_cache(worktree)
    if kind == "malformed":
        directory = run_state.runs_dir(rig.home)
        directory.mkdir(parents=True)
        (directory / "7.json").write_text("{")
    elif kind == "ci-hold":
        from mimir_cultivate.worklink import ci_recovery
        monkeypatch.setattr(ci_recovery, "retained_checkouts", lambda home: {rig.attempt})
    else:
        from dataclasses import replace
        record = state(rig)
        if kind == "reused":
            record = replace(record, issue_id=8, checkout=str(rig.attempt / "nested"))
        if kind == "no-checkout":
            record = replace(record, checkout="")
        run_state.save_run_state(rig.home, record)
    sweep(rig)
    assert_outputs_kept(rig)
    assert (worktree / "target/build").exists()


@pytest.mark.parametrize("kind", ["nonignored", "symlink", "tracked", "staged", "head-deleted"])
def test_unsafe_target_refused(rig, kind):
    if kind == "nonignored":
        (rig.attempt / ".gitignore").write_text("node_modules/\n")
    elif kind == "symlink":
        outside = rig.attempt.parent / "outside"
        (rig.attempt / "target").rename(outside)
        (rig.attempt / "target").symlink_to(outside, target_is_directory=True)
    else:
        git(rig.attempt, "add", "-f", "target/keep-or-delete")
        if kind != "staged":
            git(rig.attempt, "-c", "user.name=Test", "-c", "user.email=test@example.test",
                "commit", "-qm", "track output")
        if kind == "head-deleted":
            git(rig.attempt, "rm", "--cached", "target/keep-or-delete")
    sweep(rig)
    assert (rig.attempt / "target/keep-or-delete").exists()
    if kind == "symlink":
        assert (outside / "keep-or-delete").exists()
    assert not (rig.attempt / "node_modules").exists()


def test_custom_directory_and_empty_opt_out(rig):
    inventory(rig, ["custom-build"])
    sweep(rig)
    assert not (rig.attempt / "custom-build").exists()
    assert_outputs_kept(rig)
    inventory(rig, [])
    sweep(rig)
    assert_outputs_kept(rig)


def test_hidden_custom_output_directory(rig):
    (rig.attempt / ".generated").mkdir()
    (rig.attempt / ".generated/artifact").write_text("rebuildable")
    with (rig.attempt / ".gitignore").open("a") as ignore:
        ignore.write(".generated/\n")
    inventory(rig, [".generated"])
    sweep(rig)
    assert not (rig.attempt / ".generated").exists()
    assert_outputs_kept(rig)


def test_nested_symlink_and_external_hardlink_do_not_free_or_change_peer(rig):
    outside = rig.repo / "outside-data"
    outside.write_bytes(b"peer" * 4096)
    peer_size = outside.stat().st_blocks * 512
    (rig.attempt / "target/link").symlink_to(outside)
    os.link(outside, rig.attempt / "target/hardlink")
    usage = sweep(rig, remove=False)
    sweep(rig)
    assert outside.read_bytes() == b"peer" * 4096
    assert rig.events[-1][1]["bytes_freed"] == usage["build_output_bytes"] - peer_size


def test_checkout_symlink_to_base_is_refused(rig):
    for name in ("target", "node_modules"):
        (rig.repo / name).mkdir()
        (rig.repo / name / "keep-or-delete").write_text("base output")
    (rig.attempt / "checkout").symlink_to(rig.repo, target_is_directory=True)
    sweep(rig)
    assert (rig.repo / "target/keep-or-delete").exists()
    assert_outputs_kept(rig)


@pytest.mark.parametrize("kind", ["symlink", "fifo"])
def test_untrusted_index_type_is_refused(rig, kind):
    index = rig.attempt / ".git/index"
    data = index.read_bytes()
    index.rename(index.with_suffix(".original"))
    fd = None
    if kind == "symlink":
        index.symlink_to(index.with_suffix(".original"))
    else:
        os.mkfifo(index)
        fd = os.open(index, os.O_RDWR | os.O_NONBLOCK)
        os.write(fd, data)
    try:
        sweep(rig)
        assert_outputs_kept(rig)
    finally:
        if fd is not None:
            os.close(fd)


@pytest.mark.parametrize("command", ["ls-tree", "ls-files", "check-ignore"])
def test_git_query_failure_is_fail_closed(rig, monkeypatch, command):
    original = safe_git.ControllerGitPublication.run

    def run(self, *args, **kwargs):
        if args[0] == command:
            return subprocess.CompletedProcess(args, 128, "", "unreadable")
        return original(self, *args, **kwargs)

    monkeypatch.setattr(safe_git.ControllerGitPublication, "run", run)
    sweep(rig)
    assert_outputs_kept(rig)


@pytest.mark.parametrize("name", [
    ".", "..", "../target", "/target", "nested/target", "target/*", "target?",
    ".git", ".factory", ".factory-runtime", ".factory-sandboxes", ".worklink", "evidence", "checkout", "", None,
])
def test_inventory_refuses_unsafe_output_names(rig, name):
    inventory(rig, [name])
    with pytest.raises(ValueError, match="build_output_dirs"):
        RepositoryInventory.load(rig.home / "repositories.yaml")
    assert_outputs_kept(rig)


def test_default_output_anchors_match_project_formatting():
    from mimir_cultivate.worklink.format_worker import _PROJECT_BUILD_DIRECTORIES
    assert outputs.DEFAULT_BUILD_OUTPUT_DIRS == _PROJECT_BUILD_DIRECTORIES


def test_config_describe_reports_retained_disk_usage(rig, capsys):
    inventory(rig, ["target", "node_modules"])
    assert commands._config_describe(SimpleNamespace(
        home=rig.home, deployment=None, github_token_file=None,
    )) == 0
    output = capsys.readouterr().out
    expected = sweep(rig, remove=False)
    assert f"{expected['retained_bytes']} bytes" in output
    assert f"build output: {expected['build_output_bytes']} bytes" in output
    assert_outputs_kept(rig)


@pytest.mark.parametrize("status", ["running", "ci_waiting", "ci_runner_starved", "unknown"])
def test_nonterminal_evidence_never_authorizes_cleanup(rig, status):
    rig.evidence.write_text(json.dumps({"issue": 7, "attempt": 1, "status": status}))
    sweep(rig)
    assert_outputs_kept(rig)


@pytest.mark.parametrize("kind", ["issue", "attempt", "corrupt"])
def test_invalid_terminal_evidence_never_authorizes_cleanup(rig, kind):
    evidence = {"issue": 7, "attempt": 1, "status": "blocked"}
    if kind != "corrupt":
        evidence[kind] += 1
    rig.evidence.write_text("{" if kind == "corrupt" else json.dumps(evidence))
    sweep(rig)
    assert_outputs_kept(rig)


@pytest.mark.parametrize("outcome", ["closed", "blocked", "failed", "stopped", "merged", "ready", "error"])
def test_legacy_attempt_needs_terminal_issue_outcome(rig, outcome):
    rig.evidence.unlink()

    def runner(args):
        shown = tracker_response(args, status="closed" if outcome == "closed" else "open",
                                 labels=[f"worklink:{outcome}"])
        if args[1:3] == ["issue", "show"] and outcome == "error":
            shown.returncode = 1
        return shown

    sweep(rig, runner=runner)
    if outcome in {"ready", "error"}:
        assert_outputs_kept(rig)
    else:
        assert not (rig.attempt / "target").exists()


@pytest.mark.parametrize("marker", ["exact", "different-attempt", "corrupt"])
def test_operator_stopped_attempt_cleanup(rig, marker):
    from mimir_cultivate.worklink import control
    rig.evidence.unlink()
    control._mark_operator_stop(rig.home, 7, 1 if marker == "exact" else 2)
    if marker == "corrupt":
        control._operator_stop_path(rig.home, 7).write_text("{")
    sweep(rig)
    if marker == "exact":
        assert not (rig.attempt / "target").exists()
    else:
        assert_outputs_kept(rig)


def factory_record(rig, monkeypatch, **changes):
    archived = changes.pop("archived", False)
    record = SimpleNamespace(
        sandbox=str(rig.attempt), children_reaped=True, controller_phase="terminal",
        status=SimpleNamespace(is_terminal=True), issue_id=7, attempt=1, run_id="chainlink-7",
    )
    for name, value in changes.items():
        setattr(record, name, value)
    if record.status is not None and not hasattr(record.status, "is_parked"):
        record.status.is_parked = False
    monkeypatch.setattr(factory_state, "factory_process_is_verified_dead", lambda record: True)
    monkeypatch.setattr(factory_state, "list_factory_records", lambda *a, **kw: SimpleNamespace(
        failures=[], records=[record] if kw.get("archived", False) == archived else [],
    ))
    return record


@pytest.mark.parametrize("phase", ["terminal", "failed", "stopped"])
def test_quiescent_retained_factory_authorizes_cleanup(rig, monkeypatch, phase):
    rig.evidence.unlink()
    factory_record(rig, monkeypatch, controller_phase=phase, status=SimpleNamespace(is_terminal=phase == "terminal"))
    sweep(rig)
    assert not (rig.attempt / "target").exists()


@pytest.mark.parametrize("kind", ["global-lock", "issue-lock", "factory-record", "ci-record"])
def test_unreadable_or_locked_ownership_is_fail_closed(rig, monkeypatch, kind):
    from contextlib import contextmanager
    from mimir_cultivate.worklink import ci_recovery

    @contextmanager
    def unavailable(*args, **kwargs):
        yield False

    if kind in {"global-lock", "issue-lock"}:
        monkeypatch.setattr(factory_state, "factory_checkout_interlock" if kind == "global-lock"
                            else "factory_issue_resource_lock", unavailable)
    elif kind == "factory-record":
        monkeypatch.setattr(factory_state, "list_factory_records", lambda *a, **kw: SimpleNamespace(
            records=[], failures=["unreadable"],
        ))
    else:
        def corrupt(home):
            raise ValueError("bad checkpoint")
        monkeypatch.setattr(ci_recovery, "retained_checkouts", corrupt)
    sweep(rig)
    assert_outputs_kept(rig)


@pytest.mark.parametrize("proof", ["live", "children", "phase", "status"])
def test_factory_quiescence_required(rig, monkeypatch, proof):
    factory_record(rig, monkeypatch, children_reaped=proof != "children",
                   controller_phase="running" if proof == "phase" else "terminal",
                   status=SimpleNamespace(is_terminal=proof != "status"))
    monkeypatch.setattr(factory_state, "factory_process_is_verified_dead", lambda record: proof != "live")
    sweep(rig)
    assert_outputs_kept(rig)


def worker_rig(rig, monkeypatch, *, nested=False):
    root = Path(os.environ["WORKLINK_CHECKOUT_ROOT"])
    destination = root / "repo/7-1"
    destination.parent.mkdir(parents=True)
    destination.parent.chmod(0o750)
    root.chmod(0o750)
    if nested:
        destination.mkdir(mode=0o750)
        destination = destination / "checkout"
    rig.attempt.rename(destination)
    rig.attempt = destination
    monkeypatch.setattr(publication_checkout, "get_identities", lambda: SimpleNamespace(
        mimir_uid=os.getuid(), worklink_uid=65534, worklink_gid=os.getgid(),
    ))
    monkeypatch.setattr(identities, "get_identities", lambda: SimpleNamespace(worklink_uid=os.geteuid()))
    calls = []

    class Socket:
        response = None

        def sendmsg(self, payload, ancillary):
            request = json.loads(payload[0])
            fds = list(ancillary[0][2])
            calls.append(request)
            worker_exec._handle_build_outputs(self, request, fds)

        def recv(self, size):
            return self.response

        def close(self):
            pass

    monkeypatch.setattr(worker_client.WorkerClient, "_connect", lambda *a: Socket())
    monkeypatch.setattr(worker_exec, "_send", lambda connection, response: (
        setattr(connection, "response", json.dumps(response).encode()) if connection is not None else None
    ))
    return calls


@pytest.mark.parametrize("distinct_uid", [
    False, pytest.param(True, marks=pytest.mark.skipif(os.geteuid() != 0, reason="requires root for chown")),
])
def test_worker_owned_outputs_removed_through_executor(rig, monkeypatch, distinct_uid):
    calls = worker_rig(rig, monkeypatch)
    if distinct_uid:
        for name in ("target", "node_modules"):
            os.chown(rig.attempt / name / "keep-or-delete", 65534, 65534)
            os.chown(rig.attempt / name, 65534, 65534)
            (rig.attempt / name).chmod(0o700)
    result = sweep(rig)
    assert result["unavailable"] == 0, rig.events
    assert calls and calls[0]["op"] == "build_outputs"
    assert calls[0]["remove"] is True
    assert not (rig.attempt / "target").exists()
    assert (rig.attempt / ".git/HEAD").exists()


@pytest.mark.parametrize("case", [
    "outside", "inode", "symlink", "contract", "stale", "fd", "extra-fd", "type", "different-attempt",
])
def test_executor_refuses_unsafe_removal(rig, monkeypatch, case):
    worker_rig(rig, monkeypatch)
    path = rig.repo if case == "outside" else rig.attempt
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    target = path / "target"
    if case == "outside":
        target.mkdir()
        (target / "keep-or-delete").write_text("base output")
    identity = target.stat()
    selected = {"name": "target", "device": identity.st_dev, "inode": identity.st_ino}
    request = {
        "version": 1, "op": "build_outputs",
        "executor_identity": worker_client.EXECUTOR_PROTOCOL_IDENTITY,
        "issue": 7, "attempt": 1, "device": os.fstat(fd).st_dev, "inode": os.fstat(fd).st_ino,
        "directories": [selected], "remove": True,
    }
    if case == "inode":
        selected["inode"] += 1
    elif case == "symlink":
        target.rename(target.with_name("outside"))
        target.symlink_to(target.with_name("outside"), target_is_directory=True)
    elif case == "contract":
        request["extra"] = True
    elif case == "stale":
        request["executor_identity"] = "old"
    elif case == "type":
        request["remove"] = 1
    elif case == "different-attempt":
        request["attempt"] = 2
    try:
        with pytest.raises((RuntimeError, OSError)):
            worker_exec._handle_build_outputs(
                None, request, [] if case == "fd" else [fd, fd] if case == "extra-fd" else [fd],
            )
    finally:
        os.close(fd)
    assert (target / "keep-or-delete").exists()


def test_symlink_safe_rmtree_required(rig, monkeypatch):
    monkeypatch.setattr(outputs.shutil.rmtree, "avoids_symlink_attacks", False)
    sweep(rig)
    assert_outputs_kept(rig)


def test_foreign_legacy_checkout_requires_executor(rig, monkeypatch):
    original = os.fstat

    def foreign(fd):
        value = original(fd)
        if Path(os.readlink(f"/proc/self/fd/{fd}")) == rig.attempt:
            fields = list(value)
            fields[4] += 1
            return os.stat_result(fields)
        return value

    monkeypatch.setattr(outputs.os, "fstat", foreign)
    sweep(rig)
    assert_outputs_kept(rig)


def mutate(monkeypatch, module, function, old, new):
    wrapped = getattr(module, function)
    original = inspect.unwrap(wrapped)
    source = textwrap.dedent(inspect.getsource(original))
    assert old in source
    namespace = dict(original.__globals__)
    exec(compile(source.replace(old, new, 1), "<unsafe-build-output-mutant>", "exec"), namespace)
    compiled = inspect.unwrap(namespace[function])
    mutant = FunctionType(compiled.__code__, original.__globals__, argdefs=compiled.__defaults__)
    mutant.__kwdefaults__ = compiled.__kwdefaults__
    monkeypatch.setattr(module, function, contextmanager(mutant) if wrapped is not original else mutant)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["leaf", "factory"])
async def test_no_admitted_attempt_cleanup_guard_mutations_are_killed(rig, monkeypatch, kind):
    mutate(monkeypatch, orchestrator.WorklinkRunner, "run" if kind == "leaf" else "run_epic",
           " and result.attempt is not None", "")
    with pytest.raises(pytest.fail.Exception):
        await test_no_attempt_admitted_does_not_start_cleanup(rig, monkeypatch, kind, "refused")


def test_factory_wrapper_admission_guard_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, orchestrator, "run_worklink_epic", "if result.attempt is None:", "if False:")
    with pytest.raises(pytest.fail.Exception):
        test_factory_wrapper_without_admitted_attempt_does_not_sweep(rig, monkeypatch, "refused")


@pytest.mark.parametrize("guard", ["ignored", "index", "head"])
def test_git_guard_mutations_are_killed(rig, monkeypatch, guard):
    if guard == "ignored":
        mutate(monkeypatch, outputs, "_selected_outputs", "ignored.returncode != 0 or ", "")
    elif guard == "index":
        mutate(monkeypatch, outputs, "_operate_checkout", "git.use_checkout_index()", "pass")
    else:
        mutate(monkeypatch, outputs, "_selected_outputs",
               'path == name or path.startswith(name + "/")', "False")
    with pytest.raises(AssertionError):
        test_unsafe_target_refused(
            rig, {"ignored": "nonignored", "index": "staged", "head": "head-deleted"}[guard],
        )


@pytest.mark.parametrize("kind", ["running", "reused", "no-checkout", "malformed", "ci-hold"])
def test_running_guard_mutations_are_killed(rig, monkeypatch, kind):
    if kind == "malformed":
        old, new = 'if len(list(runs_dir(home).glob("*.json"))) != len(states):', "if False:"
    else:
        old = ('if (any(state.issue_id == issue for state in states)\n'
               '                            or any(_overlaps(child.resolve(), path) for path in protected)):')
        new = "if False:"
    mutate(monkeypatch, outputs, "retained_build_outputs", old, new)
    with pytest.raises(AssertionError):
        test_running_or_resumable_checkout_untouched(rig, monkeypatch, kind)


@pytest.mark.parametrize("proof,old,new", [
    ("live", "not factory_process_is_verified_dead(record)", "False"),
    ("children", "or not record.children_reaped", ""),
    ("phase", "if record.controller_phase not in", "if False and record.controller_phase not in"),
    ("status", 'if record.controller_phase == "terminal" and (', "if False and ("),
])
def test_factory_guard_mutations_are_killed(rig, monkeypatch, proof, old, new):
    mutate(monkeypatch, outputs, "_terminal", old, new)
    with pytest.raises(AssertionError):
        test_factory_quiescence_required(rig, monkeypatch, proof)


@pytest.mark.parametrize("kind,old,new", [
    ("global-lock", "if not acquired:", "if False:"),
    ("issue-lock", "if not locked:", "if False:"),
    ("factory-record", "if any(listing.failures for listing, _ in listings):", "if False:"),
    ("ci-record", "protected.update(retained_checkouts(home))", "pass"),
])
def test_ownership_guard_mutations_are_killed(rig, monkeypatch, kind, old, new):
    mutate(monkeypatch, outputs, "retained_build_outputs", old, new)
    with pytest.raises(AssertionError):
        test_unreadable_or_locked_ownership_is_fail_closed(rig, monkeypatch, kind)


@pytest.mark.parametrize("field,old", [
    ("issue", 'evidence.get("issue") == issue and '),
    ("attempt", 'evidence.get("attempt") == attempt\n                and '),
])
def test_evidence_identity_mutations_are_killed(rig, monkeypatch, field, old):
    mutate(monkeypatch, outputs, "_terminal", old, "")
    with pytest.raises(AssertionError):
        test_invalid_terminal_evidence_never_authorizes_cleanup(rig, field)


def test_terminal_guard_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, outputs, "retained_build_outputs",
           "or not _terminal(home, child, checkout, records, run)", "")
    with pytest.raises(AssertionError):
        test_nonterminal_evidence_never_authorizes_cleanup(rig, "ci_waiting")


def test_foreign_owner_guard_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, outputs, "_operate_checkout", "if os.fstat(fd).st_uid != os.geteuid():", "if False:")
    with pytest.raises(AssertionError):
        test_foreign_legacy_checkout_requires_executor(rig, monkeypatch)


def test_symlink_safe_guard_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, outputs, "operate_outputs",
           "if remove and not shutil.rmtree.avoids_symlink_attacks:", "if False:")
    with pytest.raises(AssertionError):
        test_symlink_safe_rmtree_required(rig, monkeypatch)


@pytest.mark.parametrize("case,old,new", [
    ("outside", "validate_reclaim_checkout(fds[0], request, build_outputs=True)", "pass"),
    ("stale", "_validate_executor_identity(request)", "pass"),
    ("contract", "set(request) != _IDENTITY_FIELDS | {", "False and set(request) != _IDENTITY_FIELDS | {"),
    ("type", 'or type(request["remove"]) is not bool', ""),
    ("extra-fd", "or len(fds) != 1", ""),
])
def test_executor_boundary_mutations_are_killed(rig, monkeypatch, case, old, new):
    mutate(monkeypatch, worker_exec, "_handle_build_outputs", old, new)
    with pytest.raises(pytest.fail.Exception):
        test_executor_refuses_unsafe_removal(rig, monkeypatch, case)


def test_executor_attempt_identity_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, publication_checkout, "validate_reclaim_checkout",
           'or parts[1] != f"{issue}-{attempt}"', "")
    with pytest.raises(pytest.fail.Exception):
        test_executor_refuses_unsafe_removal(rig, monkeypatch, "different-attempt")


def test_production_factory_wrapper_reclaims_after_releasing_leases(rig, monkeypatch):
    monkeypatch.setattr(orchestrator, "_run_worklink_epic_under_lease",
                        lambda **kwargs: orchestrator.WorklinkRunResult(7, 1, "blocked"))
    result = orchestrator.run_worklink_epic(home=rig.home, repo=rig.repo, issue_id=7)
    assert result.status == "blocked"
    assert not (rig.attempt / "target").exists()


def test_base_repository_and_pr_lease_are_not_candidates(rig):
    lease = rig.attempt.parent / "pr-lease-7"
    lease.mkdir()
    for path in (lease, rig.repo):
        (path / "target").mkdir()
        (path / "target/keep").write_text("not an attempt")
    sweep(rig)
    assert (lease / "target/keep").exists()
    assert (rig.repo / "target/keep").exists()
    assert not (rig.attempt / "target").exists()


@pytest.mark.parametrize("kind", ["selection", "opened"])
def test_output_identity_change_is_refused(rig, monkeypatch, kind):
    target = rig.attempt / "target"
    selected = {"name": "target", "device": target.stat().st_dev, "inode": target.stat().st_ino}
    if kind == "selection":
        selected["inode"] += 1
    else:
        original = os.open
        replaced = False

        def changed(path, flags, *args, **kwargs):
            nonlocal replaced
            if path == "target" and not replaced:
                replaced = True
                target.rename(rig.attempt / "original-target")
                target.mkdir()
                (target / "keep").write_text("different output")
            return original(path, flags, *args, **kwargs)

        monkeypatch.setattr(outputs.os, "open", changed)
    fd = os.open(rig.attempt, outputs._FLAGS)
    try:
        with pytest.raises(RuntimeError, match="identity changed"):
            outputs.operate_outputs(fd, [selected], remove=True)
    finally:
        os.close(fd)
    assert target.is_dir()


def test_opened_identity_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, outputs, "operate_outputs",
           'if (opened.st_dev, opened.st_ino) != (item["device"], item["inode"]):', "if False:")
    with pytest.raises(pytest.fail.Exception):
        test_output_identity_change_is_refused(rig, monkeypatch, "opened")


def test_checkout_ancestor_nofollow_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, outputs, "_open_path",
           'walk_flags = _FLAGS | getattr(os, "O_PATH", 0)',
           'walk_flags = (_FLAGS & ~os.O_NOFOLLOW) | getattr(os, "O_PATH", 0)')
    with pytest.raises(AssertionError):
        test_checkout_symlink_to_base_is_refused(rig)


@pytest.mark.parametrize("kind,old,new", [
    ("symlink", "os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK", "os.O_RDONLY | os.O_NONBLOCK"),
    ("fifo", "if not stat.S_ISREG(os.fstat(fd).st_mode):", "if False:"),
])
def test_index_type_mutations_are_killed(rig, monkeypatch, kind, old, new):
    mutate(monkeypatch, safe_git.ControllerGitPublication, "use_checkout_index", old, new)
    with pytest.raises(AssertionError):
        test_untrusted_index_type_is_refused(rig, kind)


@pytest.mark.parametrize("guard,old,new", [
    ("head", "if head_paths.returncode != 0:", "if False:"),
    ("tracked", "tracked.returncode != 0 or ", ""),
    ("ignored", "ignored.returncode != 0 or ", ""),
])
def test_git_error_guard_mutations_are_killed(rig, monkeypatch, guard, old, new):
    mutate(monkeypatch, outputs, "_selected_outputs", old, new)
    with pytest.raises(AssertionError):
        test_git_query_failure_is_fail_closed(
            rig, monkeypatch, {"head": "ls-tree", "tracked": "ls-files", "ignored": "check-ignore"}[guard],
        )


def test_evidence_status_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, outputs, "_terminal",
           'and evidence.get("status") in {"completed", "blocked", "failed", "stopped", "merged", "closed"}',
           "and True")
    with pytest.raises(AssertionError):
        test_nonterminal_evidence_never_authorizes_cleanup(rig, "running")


@pytest.mark.parametrize("name,old", [
    ("nested/target", 'or re.fullmatch(r"[A-Za-z0-9_.-]+", name) is None'),
    (".", 'or name == "."'),
    ("..", 'or ".." in name'),
    (".git", "or name in _PROTECTED_DIRECTORIES"),
])
def test_inventory_guard_mutations_are_killed(rig, monkeypatch, name, old):
    mutate(monkeypatch, outputs, "validate_build_output_dirs", old, "")
    with pytest.raises(pytest.fail.Exception):
        test_inventory_refuses_unsafe_output_names(rig, name)


@pytest.mark.parametrize("value", ["target", ["target"] * 129])
def test_inventory_requires_bounded_list(value):
    with pytest.raises(ValueError):
        outputs.validate_build_output_dirs(value)


@pytest.mark.parametrize("value,old", [
    ("target", "not isinstance(value, (list, tuple)) or "),
    (["target"] * 129, "len(value) > 128 or "),
])
def test_inventory_contract_mutations_are_killed(monkeypatch, value, old):
    mutate(monkeypatch, outputs, "validate_build_output_dirs", old, "")
    with pytest.raises(pytest.fail.Exception):
        test_inventory_requires_bounded_list(value)


def test_worker_operation_real_fd_wire_roundtrip(rig, monkeypatch):
    send = worker_exec._send
    worker_rig(rig, monkeypatch)
    monkeypatch.setattr(worker_exec, "_send", send)
    threads = []

    def connect(*args):
        client, executor = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        client.settimeout(5)
        thread = threading.Thread(target=worker_exec.handle_connection, args=(executor,))
        thread.start()
        threads.append(thread)
        return client

    monkeypatch.setattr(worker_client.WorkerClient, "_connect", connect)
    try:
        usage = sweep(rig, remove=False)
        assert usage["retained_bytes"] >= usage["build_output_bytes"] > 0, rig.events
        result = sweep(rig)
        assert result["unavailable"] == 0, rig.events
        assert not (rig.attempt / "target").exists()
    finally:
        for thread in threads:
            thread.join(timeout=10)
            assert not thread.is_alive()


def test_hardlinks_between_outputs_counted_once(rig):
    before = sweep(rig, remove=False)
    os.link(rig.attempt / "target/keep-or-delete", rig.attempt / "node_modules/peer")
    usage = sweep(rig, remove=False)
    assert usage["build_output_bytes"] == before["build_output_bytes"]
    sweep(rig)
    assert rig.events[-1][1]["bytes_freed"] == usage["build_output_bytes"]


def test_failed_issue_lookup_does_not_authorize_with_partial_terminal_output(rig):
    rig.evidence.unlink()
    def runner(args):
        shown = tracker_response(args, status="closed")
        if args[1:3] == ["issue", "show"]:
            shown.returncode = 1
        return shown
    sweep(rig, runner=runner)
    assert_outputs_kept(rig)


def test_failed_lookup_guard_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, merge_closure, "_checked_json", "if result.returncode != 0:", "if False:")
    with pytest.raises(AssertionError):
        test_failed_issue_lookup_does_not_authorize_with_partial_terminal_output(rig)


def test_custom_directory_resolves_inventory_worklink_base(rig):
    inventory(rig, ["custom-build"])
    path = rig.home / "repositories.yaml"
    data = json.loads(path.read_text())
    entry = data["repositories"][0]
    entry["worklink_base"] = str(rig.repo)
    entry["root"] = str(rig.repo.parent / "source-repo")
    path.write_text(json.dumps(data))
    sweep(rig)
    assert not (rig.attempt / "custom-build").exists()
    assert_outputs_kept(rig)


@pytest.mark.parametrize("name", ["../outside-target", ".git"])
def test_executor_output_names_are_independently_validated(rig, name):
    target = rig.attempt / name
    if name != ".git":
        target.mkdir()
        (target / "keep").write_text("outside checkout")
    value = target.stat()
    fd = os.open(rig.attempt, outputs._FLAGS)
    try:
        with pytest.raises(ValueError):
            outputs.operate_outputs(fd, [{"name": name, "device": value.st_dev, "inode": value.st_ino}], remove=True)
    finally:
        os.close(fd)
    assert target.is_dir()


@pytest.mark.parametrize("name", ["../outside-target", ".git"])
def test_executor_output_name_guard_mutations_are_killed(rig, monkeypatch, name):
    mutate(monkeypatch, outputs, "operate_outputs", 'validate_build_output_dirs([item["name"]])', "pass")
    with pytest.raises(pytest.fail.Exception):
        test_executor_output_names_are_independently_validated(rig, name)


def test_worker_routing_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, outputs, "_operate_checkout",
           "if checkout.is_relative_to(worklink_checkout_root()):", "if False:")
    with pytest.raises(AssertionError):
        test_worker_owned_outputs_removed_through_executor(rig, monkeypatch, False)


def published_observation(kind):
    evidence = {"pr_url": "https://github.com/test/repo/pull/7", "head_sha": "a" * 40}
    data = {"state": "OPEN", "headRefOid": "a" * 40, "statusCheckRollup": [{
        "__typename": "CheckRun", "status": "COMPLETED", "conclusion": "SUCCESS",
    }]}
    if kind in {"queued", "in_progress"}:
        data["statusCheckRollup"][0]["status"] = kind.upper()
    elif kind == "context_pending":
        data["statusCheckRollup"] = [{"__typename": "StatusContext", "state": "PENDING"}]
    elif kind == "context_done":
        data["statusCheckRollup"] = [{"__typename": "StatusContext", "state": "SUCCESS"}]
    elif kind == "failed":
        data["statusCheckRollup"][0]["conclusion"] = "FAILURE"
    elif kind == "unknown_conclusion":
        data["statusCheckRollup"][0]["conclusion"] = "UNKNOWN"
    elif kind == "empty":
        data["statusCheckRollup"] = []
    elif kind == "malformed":
        data["statusCheckRollup"] = ["success"]
    elif kind == "head":
        data["headRefOid"] = "b" * 40
    elif kind == "sha":
        evidence["head_sha"] = data["headRefOid"] = "invalid"
    elif kind == "url":
        evidence["pr_url"] = "https://example.test/repo/pull/7"
    elif kind == "state":
        data["state"] = "UNKNOWN"
    elif kind in {"MERGED", "CLOSED"}:
        data["state"] = kind
    return evidence, data


@pytest.mark.parametrize("kind", [
    "green", "failed", "context_done", "MERGED", "CLOSED", "queued", "in_progress",
    "context_pending", "unknown_conclusion", "empty", "malformed", "head", "sha", "url", "state", "error",
])
def test_published_cleanup_requires_finished_head_bound_ci(rig, kind):
    evidence, data = published_observation(kind)
    rig.evidence.write_text(json.dumps({"issue": 7, "attempt": 1, "status": "completed", **evidence}))

    def runner(args):
        if args[0] == "gh":
            return subprocess.CompletedProcess(args, int(kind == "error"), json.dumps(data), "")
        return tracker_response(args)

    sweep(rig, runner=runner)
    if kind in {"green", "failed", "context_done", "MERGED", "CLOSED"}:
        assert not (rig.attempt / "target").exists()
    else:
        assert_outputs_kept(rig)


def test_controller_ci_completion_does_not_require_live_forge_read(rig):
    rig.evidence.write_text(json.dumps({
        "issue": 7, "attempt": 1, "status": "completed",
        "pr_url": "https://github.com/test/repo/pull/7",
        "gate_mode": "ci", "head_sha": "a" * 40, "ci_checks": [["test", "success"]],
    }))
    def runner(args):
        assert args[0] != "gh", "recorded CI completion must not need a forge read"
        return tracker_response(args)
    sweep(rig, runner=runner)
    assert not (rig.attempt / "target").exists()


@pytest.mark.parametrize("kind,old,new", [
    ("url", "if not isinstance(pr, str) or re.fullmatch(", "if False and re.fullmatch("),
    ("head", 'or data.get("headRefOid") != sha', ""),
    ("sha", "or not valid_sha", ""),
    ("state", 'data.get("state") != "OPEN" or ', ""),
    ("empty", " or not checks:", ":"),
    ("in_progress", 'and row.get("status") == "COMPLETED"', ""),
    ("unknown_conclusion", '"STARTUP_FAILURE", "STALE",', '"STARTUP_FAILURE", "STALE", "UNKNOWN",'),
    ("context_pending", '{"SUCCESS", "FAILURE", "ERROR"}', '{"SUCCESS", "FAILURE", "ERROR", "PENDING"}'),
    ("error", "if shown.returncode != 0:", "if False:"),
])
def test_publication_ci_guard_mutations_are_killed(rig, monkeypatch, kind, old, new):
    mutate(monkeypatch, outputs, "_published_finished", old, new)
    with pytest.raises(AssertionError):
        test_published_cleanup_requires_finished_head_bound_ci(rig, kind)


@pytest.mark.parametrize("kind", ["pending", "empty", "head"])
def test_incomplete_controller_ci_evidence_cannot_retire_publication(rig, kind):
    evidence, data = published_observation("queued")
    evidence.update(gate_mode="ci", ci_checks=[["test", "queued"]])
    if kind == "empty":
        evidence["ci_checks"] = []
    elif kind == "head":
        evidence["ci_checks"] = [["test", "success"]]
        evidence.pop("head_sha")
    rig.evidence.write_text(json.dumps({"issue": 7, "attempt": 1, "status": "completed", **evidence}))

    def runner(args):
        if args[0] == "gh":
            return subprocess.CompletedProcess(args, 0, json.dumps(data), "")
        return tracker_response(args)

    sweep(rig, runner=runner)
    assert_outputs_kept(rig)


@pytest.mark.parametrize("kind,old,new", [
    ("pending", 'row[1] in {"success", "neutral", "skipped"}', "True"),
    ("empty", "and checks and all(", "and all("),
    ("head", "if valid_sha and ", "if "),
])
def test_recorded_ci_guard_mutations_are_killed(rig, monkeypatch, kind, old, new):
    mutate(monkeypatch, outputs, "_published_finished", old, new)
    with pytest.raises(AssertionError):
        test_incomplete_controller_ci_evidence_cannot_retire_publication(rig, kind)


def artifact(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("retained contents\n")
    return path


def slice_worktree(root, relative, branch):
    worktree = root / relative
    worktree.parent.mkdir(parents=True, exist_ok=True)
    git(root, "worktree", "add", "-qb", branch, str(worktree))
    artifact(worktree / "target/build")
    return worktree


def sandbox_checkout(rig):
    sandbox = rig.attempt / ".factory-sandboxes/chainlink-7"
    sandbox.parent.mkdir(parents=True)
    git(rig.attempt, "clone", "-q", str(rig.repo), str(sandbox))
    artifact(sandbox / "target/build")
    return sandbox


def cargo_cache(worktree):
    artifact(worktree / "target/CACHEDIR.TAG").write_text(
        "Signature: 8a477f597d28d172789f06886806bc55\n"
        "# This file is a cache directory tag created by cargo.\n",
    )


def slice_admin(worktree):
    return Path((worktree / ".git").read_text().strip().removeprefix("gitdir: "))


def refused_slice(sandbox, name, *, run_id="chainlink-7"):
    worktree = slice_worktree(sandbox, f".factory/worktrees/{run_id}/{name}", f"slice/{name}")
    admin = slice_admin(worktree)
    admin.rename(admin.with_name(f"saved-{admin.name}"))
    return worktree


@pytest.mark.parametrize("kind", ["missing", "redirected", "foreign", "foreign-common", "foreign-index"])
def test_refused_slice_reclaims_cargo_cache_without_git(rig, monkeypatch, kind):
    requests = worker_rig(rig, monkeypatch, nested=True)
    rig.evidence.unlink()
    rig.tracker["status"] = "closed"
    sandbox = sandbox_checkout(rig)
    worktree = slice_worktree(sandbox, ".factory/worktrees/chainlink-7/slice", "slice")
    healthy = slice_worktree(sandbox, ".factory/chainlink-7/worktrees/healthy", "healthy")
    cargo_cache(worktree)
    assert git(worktree, "check-ignore", "target/build").strip() == "target/build"
    admin = slice_admin(worktree)
    common_git = sandbox / ".git"
    if kind in {"missing", "redirected"}:
        saved = admin.rename(admin.with_name("saved-slice"))
        if kind == "redirected":
            admin.symlink_to(saved, target_is_directory=True)
    foreign_path = {"foreign": admin, "foreign-common": common_git, "foreign-index": admin / "index"}.get(kind)
    worker_uid = os.geteuid() + 1
    original_stat = os.fstat
    monkeypatch.setattr(identities, "get_identities", lambda: SimpleNamespace(worklink_uid=worker_uid))

    def fstat(fd):
        value = original_stat(fd)
        path = Path(os.readlink(f"/proc/self/fd/{fd}"))
        if path.is_relative_to(common_git) and path != foreign_path:
            fields = list(value)
            fields[4] = worker_uid
            return os.stat_result(fields)
        return value

    monkeypatch.setattr(os, "fstat", fstat)

    initialize = safe_git._initialize_metadata

    def without_refused_git(*args, **kwargs):
        if any(Path(os.readlink(f"/proc/self/fd/{fd}")) == worktree for fd in kwargs["pass_fds"]):
            pytest.fail("Git must not run against the refused worktree's metadata")
        return initialize(*args, **kwargs)

    monkeypatch.setattr(safe_git, "_initialize_metadata", without_refused_git)
    result = sweep(rig)

    assert result["attempts"] == 1
    for root in (rig.attempt, sandbox, worktree):
        assert not (root / "target").exists()
        assert (root / ".git").exists()
        assert (root / "source.py").read_text() == "source\n"
    # A refusal specific to one slice doesn't block Git in a sibling.
    assert (healthy / "target").exists() is (kind == "foreign-common")
    assert len(requests) == (3 if kind == "foreign-common" else 4)


@pytest.mark.parametrize("kind,module,function,old,new,failure", [
    ("missing", outputs, "_operate_checkout", "selected = _tagged_cargo_target(fd)", "selected = []", AssertionError),
    ("foreign", safe_git, "inspect_linked_worktree", "require_owner(fd)\n", "pass\n", pytest.fail.Exception),
    ("foreign-common", safe_git, "inspect_linked_worktree", "require_owner(common_git_fd)", "pass", pytest.fail.Exception),
    ("foreign-index", safe_git, "inspect_linked_worktree", "require_owner(index_fd)", "pass", pytest.fail.Exception),
    ("missing", outputs, "_linked_checkout_git", "get_identities().worklink_uid", "os.geteuid()", AssertionError),
])
def test_refused_slice_reclaim_mutations_are_killed(rig, monkeypatch, kind, module, function, old, new, failure):
    # Replacing the worker UID with the controller UID leaves the healthy
    # worker-owned slice refused. Removing a metadata probe admits unsafe Git.
    mutate(monkeypatch, module, function, old, new)
    with pytest.raises(failure):
        test_refused_slice_reclaims_cargo_cache_without_git(rig, monkeypatch, kind)


def test_reclaimed_cargo_cache_still_reports_metadata_refusal(rig):
    rig.tracker["status"] = "closed"
    worktree = refused_slice(sandbox_checkout(rig), "broken")
    target = worktree / "target"
    reason = "linked worktree metadata is unavailable or unsafe"

    for _ in range(2):
        # Recreate the cache so both ticks exercise the reclaim-and-report path.
        artifact(target / "build")
        cargo_cache(worktree)
        result = sweep(rig)

        assert not target.exists()
        assert result["unavailable"] == 1, "reclaimed slice's refusal must count as unavailable"
        assert [
            (fields["checkout"], fields["reason"])
            for event, fields in rig.events
            if event == "worklink_build_outputs_cleanup_failed"
        ] == [(str(worktree), reason)]


def test_reclaimed_cargo_cache_unreported_refusal_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, outputs, "_operate_checkout", "refusal = str(exc)", "refusal = None")
    with pytest.raises(AssertionError, match="reclaimed slice's refusal must count as unavailable"):
        test_reclaimed_cargo_cache_still_reports_metadata_refusal(rig)


def test_refusal_logged_once_per_attempt_and_reason(rig):
    rig.tracker["status"] = "closed"
    sandbox = sandbox_checkout(rig)
    broken = refused_slice(sandbox, "broken")
    second = rig.attempt.with_name("7-2")
    git(rig.repo, "clone", "-q", str(rig.repo), str(second))
    refused_slice(second, "broken", run_id="7")

    def failures():
        return [(fields["attempt"], fields["reason"]) for event, fields in rig.events
                if event == "worklink_build_outputs_cleanup_failed"]

    missing = "linked worktree metadata is unavailable or unsafe"
    assert sweep(rig)["unavailable"] == 2
    assert sorted(failures()) == [(1, missing), (2, missing)]
    assert not (sandbox / "target").exists()
    assert (broken / "target/build").exists()
    assert sweep(rig)["unavailable"] == 2
    assert sorted(failures()) == [(1, missing), (2, missing)]
    refused_slice(sandbox, "also-broken")
    assert sweep(rig)["unavailable"] == 3
    assert sorted(failures()) == [(1, missing), (2, missing)]
    (broken / ".git").write_text("bad pointer\n")
    sweep(rig)
    assert len(failures()) == 3
    assert failures()[-1] == (1, "linked checkout has no Git directory pointer")


def test_repeated_refusal_guard_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, outputs, "retained_build_outputs", "if key not in _reported_worktree_refusals:", "if True:")
    with pytest.raises(AssertionError):
        test_refusal_logged_once_per_attempt_and_reason(rig)


@pytest.mark.parametrize("kind", ["invalid-tag", "tag-symlink", "target-symlink", "opt-out", "measure", "not-slice"])
def test_refused_metadata_does_not_authorize_other_output(rig, monkeypatch, kind):
    rig.tracker["status"] = "closed"
    sweep(rig)
    if kind == "not-slice":
        worktree = rig.attempt.with_name("7-2")
        git(rig.repo, "worktree", "add", "-qb", "issue/7-a2", str(worktree))
        (worktree / ".git").write_text("bad pointer\n")
        artifact(worktree / "target/build")
    else:
        worktree = refused_slice(rig.attempt, "broken", run_id="7")
    cargo_cache(worktree)
    target = worktree / "target"
    node_modules = artifact(worktree / "node_modules/build")
    if kind == "invalid-tag":
        (target / "CACHEDIR.TAG").write_text("not a cache tag\n")
    elif kind == "tag-symlink":
        saved = (target / "CACHEDIR.TAG").rename(worktree / "saved-tag")
        (target / "CACHEDIR.TAG").symlink_to(saved)
    elif kind == "target-symlink":
        saved = target.rename(rig.attempt.parent / "outside")
        target.symlink_to(saved, target_is_directory=True)
        read_regular_file = safe_git._read_regular_file

        def no_external_tag(fd, name):
            if name == "CACHEDIR.TAG":
                pytest.fail("must not open a cache through a symlink")
            return read_regular_file(fd, name)

        monkeypatch.setattr(safe_git, "_read_regular_file", no_external_tag)
    elif kind == "opt-out":
        inventory(rig, ["node_modules"])

    result = sweep(rig, remove=kind != "measure")

    assert result["build_output_bytes"] == 0
    assert (target / "build").exists()
    assert node_modules.exists()
    if kind == "target-symlink":
        assert target.is_symlink()


@pytest.mark.parametrize("kind,module,function,old,new", [
    ("invalid-tag", outputs, "_tagged_cargo_target",
     'if not _read_regular_file(target_fd, "CACHEDIR.TAG").startswith(_CACHE_DIRECTORY_SIGNATURE):', "if False:"),
    ("tag-symlink", safe_git, "_read_regular_file", "os.O_NOFOLLOW | os.O_NONBLOCK", "os.O_NONBLOCK"),
    ("opt-out", outputs, "_operate_checkout", 'remove and "target" in names', "remove"),
    ("measure", outputs, "_operate_checkout", 'remove and "target" in names', '"target" in names'),
    ("not-slice", outputs, "_operate_checkout",
     '\n                            and checkout.is_relative_to(common_checkout / ".factory")', ""),
])
def test_refused_metadata_fallback_guard_mutations_are_killed(rig, monkeypatch, kind, module, function, old, new):
    mutate(monkeypatch, module, function, old, new)
    with pytest.raises(AssertionError):
        test_refused_metadata_does_not_authorize_other_output(rig, monkeypatch, kind)


def test_refused_metadata_target_nofollow_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, outputs, "_tagged_cargo_target", 'os.open("target", _FLAGS, dir_fd=fd)',
           'os.open("target", _FLAGS & ~os.O_NOFOLLOW, dir_fd=fd)')
    with pytest.raises(pytest.fail.Exception):
        test_refused_metadata_does_not_authorize_other_output(rig, monkeypatch, "target-symlink")


@pytest.mark.parametrize("worker", [False, True])
def test_terminal_attempt_prunes_checkout_sandbox_and_slice_outputs(rig, monkeypatch, worker):
    if worker:
        requests = worker_rig(rig, monkeypatch, nested=True)
    rig.evidence.unlink()
    rig.tracker.update(status="closed", labels=["worklink:review"])
    sandbox = sandbox_checkout(rig)
    roots = [
        rig.attempt, sandbox,
        slice_worktree(sandbox, ".factory/worktrees/chainlink-7/backend", "slice/backend"),
        slice_worktree(sandbox, ".factory/chainlink-7/worktrees/frontend", "slice/frontend"),
        slice_worktree(rig.attempt, ".factory/worktrees/7/legacy", "slice/legacy"),
        slice_worktree(rig.attempt, ".factory/7/worktrees/legacy-old", "slice/legacy-old"),
    ]
    evidence = artifact(rig.attempt / "evidence/target/build")
    source = artifact(rig.attempt / "src/target/sample.txt")
    manifest = artifact(sandbox / ".factory/chainlink-7/run.json")
    archived = artifact(rig.attempt / ".factory/.parked/chainlink-7/target/build")
    bundle = artifact(rig.attempt / ".factory/.parked/chainlink-7/recovery.bundle")
    runtime = artifact(rig.attempt.parent / ".factory-runtime/data/opencode.db")
    outside = artifact(rig.attempt.parent / "outside/target/build")
    (sandbox / "target/outside").symlink_to(outside.parent, target_is_directory=True)

    result = sweep(rig)

    assert result["unavailable"] == 0, rig.events
    assert result["attempts"] == 1
    for root in roots:
        assert not (root / "target").exists()
        assert (root / ".git").exists()
        assert (root / "source.py").read_text() == "source\n"
    for kept in (evidence, source, manifest, archived, bundle, runtime, outside):
        assert kept.read_text() == "retained contents\n"
    if worker:
        assert len(requests) == len(roots)


def test_legacy_linked_checkout_uses_its_own_index_and_head(rig):
    linked = rig.attempt.with_name("7-2")
    git(rig.repo, "worktree", "add", "-qb", "issue/7-a2", str(linked))
    artifact(linked / "target/build")
    rig.tracker["status"] = "closed"
    assert sweep(rig)["attempts"] == 2
    assert not (linked / "target").exists()
    assert (linked / ".git").is_file()


@pytest.mark.parametrize("kind", ["head", "staged"])
def test_slice_worktree_preserves_tracked_target_content(rig, kind):
    sandbox = sandbox_checkout(rig)
    worktree = slice_worktree(sandbox, ".factory/worktrees/chainlink-7/slice", "slice")
    cargo_cache(worktree)
    git(worktree, "add", "-f", "target/build")
    if kind == "head":
        git(worktree, "-c", "user.name=Test", "-c", "user.email=test@example.test",
            "commit", "-qm", "track source in target")
        git(worktree, "rm", "--cached", "target/build")
    sweep(rig)
    assert (worktree / "target/build").exists()
    assert not (sandbox / "target").exists()


def test_symlinked_sandboxes_and_slice_ancestors_are_skipped(rig):
    outside = rig.attempt.parent / "outside"
    git(rig.repo, "clone", "-q", str(rig.repo), str(outside))
    external = artifact(outside / "target/build")
    external_slice = slice_worktree(outside, ".factory/worktrees/chainlink-7/slice", "slice")
    sandbox = sandbox_checkout(rig)
    (sandbox.parent / "symlink").symlink_to(outside, target_is_directory=True)
    layout = sandbox / ".factory/worktrees"
    layout.mkdir(parents=True)
    (layout / "chainlink-7").symlink_to(external_slice.parent, target_is_directory=True)
    (rig.attempt / ".factory").symlink_to(outside / ".factory", target_is_directory=True)

    sweep(rig)

    assert not (sandbox / "target").exists()
    assert external.exists()
    assert (external_slice / "target/build").exists()


@pytest.mark.parametrize("kind", ["in-progress", "ci-waiting", "ci-runner-starved", "review", "retained-claim"])
def test_live_tracker_state_excludes_attempt_even_with_terminal_evidence(rig, kind):
    rig.tracker["labels"] = [f"worklink:{kind}" if kind != "retained-claim" else "worklink:blocked"]
    if kind == "retained-claim":
        rig.tracker["locks"] = [{"issue_id": 7}]
    sandbox = sandbox_checkout(rig)
    worktree = refused_slice(sandbox, "broken")
    cargo_cache(worktree)
    assert sweep(rig)["attempts"] == 0
    assert_outputs_kept(rig)
    assert (sandbox / "target/build").exists()
    assert (worktree / "target/build").exists()


@pytest.mark.parametrize("kind,guard", [
    ("in-progress", '"worklink:in-progress", '),
    ("ci-waiting", '"worklink:ci-waiting", '),
    ("ci-runner-starved", ', "worklink:ci-runner-starved"'),
    ("review", 'if snapshot.is_open and "worklink:review" in snapshot.labels:'),
    ("retained-claim", "issue in claimed or "),
])
def test_live_tracker_guard_mutations_are_killed(rig, monkeypatch, kind, guard):
    function = "retained_build_outputs" if kind == "retained-claim" else "_terminal"
    mutate(monkeypatch, outputs, function, guard, "if False:" if kind == "review" else "")
    with pytest.raises(AssertionError):
        test_live_tracker_state_excludes_attempt_even_with_terminal_evidence(rig, kind)


def test_unidentified_claims_fail_closed(rig):
    rig.tracker["locks"] = [{"agent_id": "someone"}]
    sweep(rig)
    assert_outputs_kept(rig)


def test_unknown_claim_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, outputs, "retained_build_outputs", "require_identity=True", "require_identity=False")
    with pytest.raises(AssertionError):
        test_unidentified_claims_fail_closed(rig)


def test_unreadable_live_claim_inventory_fails_closed(rig):
    rig.tracker["status"] = "closed"

    def runner(args):
        shown = tracker_response(args, **rig.tracker)
        if args[1:3] == ["locks", "list"]:
            shown.returncode = 1
        return shown

    sweep(rig, runner=runner)
    assert_outputs_kept(rig)


def test_unreadable_claim_inventory_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, outputs, "retained_build_outputs",
           "reason=str(exc))\n            return None", "reason=str(exc))\n            return set()")
    with pytest.raises(AssertionError):
        test_unreadable_live_claim_inventory_fails_closed(rig)


def test_immediate_cleanup_is_scoped_to_the_transitioning_issue(rig):
    other_attempt = rig.attempt.with_name("8-1")
    git(rig.repo, "clone", "-q", str(rig.repo), str(other_attempt))
    other_output = artifact(other_attempt / "target/build")

    def runner(args):
        issue = int(args[3]) if args[1:3] == ["issue", "show"] else 7
        return tracker_response(args, issue=issue, status="closed")

    outputs.reclaim_issue_build_outputs(rig.home, rig.repo, 7, runner=runner)

    assert not (rig.attempt / "target").exists()
    assert other_output.exists()


def test_immediate_issue_scope_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, outputs, "retained_build_outputs",
           "if issue_id is not None and issue != issue_id:", "if False:")
    with pytest.raises(AssertionError):
        test_immediate_cleanup_is_scoped_to_the_transitioning_issue(rig)


def test_factory_parked_status_protects_even_after_controller_failure(rig, monkeypatch):
    factory_record(rig, monkeypatch, controller_phase="failed",
                   status=SimpleNamespace(is_terminal=False, is_parked=True))
    sweep(rig)
    assert_outputs_kept(rig)


def test_factory_parked_status_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, outputs, "_terminal", "if record.status is not None and record.status.is_parked:", "if False:")
    with pytest.raises(AssertionError):
        test_factory_parked_status_protects_even_after_controller_failure(rig, monkeypatch)


@pytest.mark.parametrize("obsolete_status", [False, True])
def test_factory_archive_transition_prunes_the_exact_attempt(rig, monkeypatch, obsolete_status):
    from mimir_cultivate.worklink.control import archive_worklink_factory_records

    rig.evidence.unlink()
    monkeypatch.setenv("WORKLINK_REPO", str(rig.repo))
    sandbox = sandbox_checkout(rig)
    worktree = slice_worktree(sandbox, ".factory/worktrees/chainlink-7/slice", "slice")
    record = factory_state.FactoryRunRecord(
        run_id="chainlink-7", issue_id=7, attempt=1, repository="test/repo",
        base_ref="main", branch="issue/7-a1", launcher="/opt/factory", sandbox=str(sandbox),
        session=None, handle=None, status=None, observed_at=None,
        controller_phase="parked", children_reaped=True,
    )
    original = factory_state.save_factory_record(rig.home, record)
    if obsolete_status:
        data = record.to_json()
        data["status"] = {"legacy": "cached status predated current schema"}
        original.write_text(json.dumps(data))
    record_bytes = original.read_bytes()
    sweep(rig)
    assert_outputs_kept(rig)
    assert (worktree / "target/build").exists()

    archived, = archive_worklink_factory_records(rig.home, 7)

    assert not (rig.attempt / "target").exists()
    assert not (sandbox / "target").exists()
    assert not (worktree / "target").exists()
    assert archived.read_bytes() == record_bytes
    assert factory_state.list_factory_records(
        rig.home, archived=True, archived_metadata_only=True,
    ).records == (record,)


@pytest.mark.parametrize("kind", ["issue", "attempt", "sandbox", "still-running"])
def test_factory_archive_requires_matching_quiescent_ownership(rig, monkeypatch, kind):
    rig.evidence.unlink()
    factory_record(rig, monkeypatch, archived=True, issue_id=8 if kind == "issue" else 7,
                   attempt=2 if kind == "attempt" else 1,
                   sandbox=str(rig.attempt / "unrelated") if kind == "sandbox" else str(rig.attempt))
    if kind == "still-running":
        monkeypatch.setattr(factory_state, "factory_process_is_verified_dead", lambda record: False)
    sweep(rig)
    assert_outputs_kept(rig)


@pytest.mark.parametrize("kind,condition,replacement", [
    ("issue", "(record.issue_id, record.attempt)", "(issue, record.attempt)"),
    ("attempt", "(record.issue_id, record.attempt)", "(record.issue_id, attempt)"),
    ("sandbox", ' or sandbox not in {\n                checkout, checkout / ".factory-sandboxes" / record.run_id,\n            }', ""),
    ("still-running", "not factory_process_is_verified_dead(record) or ", ""),
])
def test_factory_archive_guard_mutations_are_killed(rig, monkeypatch, kind, condition, replacement):
    mutate(monkeypatch, outputs, "_terminal", condition, replacement)
    with pytest.raises(AssertionError):
        test_factory_archive_requires_matching_quiescent_ownership(rig, monkeypatch, kind)


@pytest.mark.asyncio
@pytest.mark.parametrize("free_gib,alert", [(199, True), (200, False), (201, False)])
async def test_reaper_sweeps_out_of_band_closures_and_alerts_below_disk_floor(
    rig, monkeypatch, free_gib, alert,
):
    from mimir_cultivate import scheduler
    from mimir_cultivate.worklink import ci_recovery

    rig.evidence.unlink()
    rig.tracker["status"] = "closed"
    sandbox = sandbox_checkout(rig)
    (rig.home / "worklink.yaml").write_text("defaults:\n  workspace_min_free_gib: 200\n")
    monkeypatch.setenv("WORKLINK_REPO", str(rig.repo))
    monkeypatch.setattr(os, "fstatvfs", lambda fd: SimpleNamespace(f_frsize=4096, f_bavail=free_gib * 2**18))
    monkeypatch.setattr(autonomy, "reap_stale_claims_for_home",
                        lambda home: SimpleNamespace(reaped=[], examined=0, skipped=0, skipped_issue_ids=[]))
    monkeypatch.setattr(autonomy, "close_merged_chainlinks_for_home", lambda home: [])
    monkeypatch.setattr(autonomy, "report_foreign_owned_git_objects_for_home", lambda *a, **kw: [])
    monkeypatch.setattr(ci_recovery, "adopt_legacy_starved", lambda home: None)

    async def noop(*args, **kwargs):
        pass

    monkeypatch.setattr(ci_recovery, "resume_for_home", noop)
    monkeypatch.setattr(scheduler, "log_event", noop)
    notices = []

    async def notice(text):
        notices.append(text)
        return True

    monkeypatch.setattr(importlib.import_module("mimir.tools.operator_alert"), "send_operator_notice", notice)
    fire = scheduler.add_reaper_job(SimpleNamespace(register_callable=lambda **kw: kw["fn"]), rig.home)

    await fire()

    assert not (rig.attempt / "target").exists()
    assert not (sandbox / "target").exists()
    assert bool(notices) is alert
    if alert:
        assert notices == ["Worklink workspace disk space is low: 199.0 GiB free, floor 200 GiB."]


@pytest.mark.parametrize("kind", [
    "missing-prefix", "foreign-pointer", "backlink", "symlink-backlink", "commondir",
    "symlink-index", "fifo-index", "symlink-ref-parent", "not-linked",
])
def test_invalid_slice_git_metadata_preserves_the_output(rig, kind):
    sandbox = sandbox_checkout(rig)
    relative = ".factory/worktrees/chainlink-7/slice"
    worktree = sandbox / relative
    writer = None
    if kind == "not-linked":
        worktree.parent.mkdir(parents=True)
        git(rig.repo, "clone", "-q", str(rig.repo), str(worktree))
        artifact(worktree / "target/build")
    else:
        slice_worktree(sandbox, relative, "slice")
        pointer = worktree / ".git"
        admin = Path(pointer.read_text().strip().removeprefix("gitdir: "))
        if kind == "missing-prefix":
            pointer.write_text(f"{admin}\n")
        elif kind == "foreign-pointer":
            outside = rig.attempt.parent / "another-repo/.git/worktrees" / admin.name
            pointer.write_text(f"gitdir: {outside}\n")
        elif kind == "backlink":
            other = slice_worktree(sandbox, ".factory/worktrees/chainlink-7/other", "other")
            pointer.write_text((other / ".git").read_text())
        elif kind == "symlink-backlink":
            backlink = admin / "gitdir"
            backlink.rename(admin / "saved-gitdir")
            backlink.symlink_to("saved-gitdir")
        elif kind == "commondir":
            (admin / "commondir").write_text("/another/repo/.git\n")
        elif kind in {"symlink-index", "fifo-index"}:
            index = admin / "index"
            saved = index.rename(admin / "saved-index")
            if kind == "symlink-index":
                index.symlink_to(saved.name)
            else:
                os.mkfifo(index)
                writer = os.open(index, os.O_RDWR | os.O_NONBLOCK)
                os.write(writer, saved.read_bytes())
        else:
            refs = sandbox / ".git/refs"
            refs.rename(refs.with_name("saved-refs"))
            refs.symlink_to("saved-refs", target_is_directory=True)
    try:
        sweep(rig)
    finally:
        if writer is not None:
            os.close(writer)
    assert (worktree / "target/build").exists()
    if kind != "symlink-ref-parent":
        assert not (sandbox / "target").exists()


@pytest.mark.parametrize("kind,module,function,old,new", [
    ("missing-prefix", outputs, "_linked_checkout_git", 'if not pointer.startswith("gitdir: "):', "if False:"),
    ("foreign-pointer", outputs, "_linked_checkout_git", 'if admin.parent != base / ".git" / "worktrees":', "if False:"),
    ("backlink", safe_git, "inspect_linked_worktree",
     'if Path(os.path.abspath(admin / backlink)) != checkout / ".git":', "if False:"),
    ("symlink-backlink", safe_git, "_read_regular_file",
     "os.O_NOFOLLOW | os.O_NONBLOCK", "os.O_NONBLOCK"),
    ("commondir", safe_git, "inspect_linked_worktree",
     'if _read_regular_file(admin_fd, "commondir").strip() != b"../..":', "if False:"),
    ("symlink-index", safe_git, "inspect_linked_worktree",
     '"index", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK', '"index", os.O_RDONLY | os.O_NONBLOCK'),
    ("fifo-index", safe_git, "inspect_linked_worktree", "if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):", "if False:"),
    ("symlink-ref-parent", safe_git, "_read_regular_file",
     "os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW", "os.O_DIRECTORY | os.O_CLOEXEC"),
    ("not-linked", outputs, "_operate_checkout",
     'if not linked and checkout.is_relative_to(common_checkout / ".factory"):', "if False:"),
])
def test_invalid_slice_git_metadata_mutations_are_killed(rig, monkeypatch, kind, module, function, old, new):
    mutate(monkeypatch, module, function, old, new)
    with pytest.raises(AssertionError):
        test_invalid_slice_git_metadata_preserves_the_output(rig, kind)


@pytest.mark.parametrize("kind", ["checkout", "target", "descendant"])
@pytest.mark.parametrize("refused", [False, True])
def test_mounted_tree_is_not_pruned(rig, monkeypatch, kind, refused):
    sandbox = sandbox_checkout(rig)
    worktree = refused_slice(sandbox, "broken") if refused else sandbox
    if refused:
        rig.tracker["status"] = "closed"
        cargo_cache(worktree)
    target = artifact(worktree / "target/subdir/build")
    mount = {"checkout": worktree, "target": target.parents[1], "descendant": target.parent}[kind]
    original = outputs.checkout_mount_id

    def mount_id(fd):
        path = Path(os.readlink(f"/proc/self/fd/{fd}"))
        return "other mount" if path.is_relative_to(mount) else original(fd)

    monkeypatch.setattr(outputs, "checkout_mount_id", mount_id)
    sweep(rig)
    assert target.exists()


@pytest.mark.parametrize("kind,function,guard", [
    ("checkout", "_operate_checkout", "if mount_id is not None and checkout_mount_id(fd) != mount_id:"),
    ("target", "directory_bytes", "if mount_id is not None and checkout_mount_id(directory) != mount_id:"),
    ("descendant", "directory_bytes", "if mount_id is not None and checkout_mount_id(directory) != mount_id:"),
])
@pytest.mark.parametrize("refused", [False, True])
def test_mount_containment_mutations_are_killed(rig, monkeypatch, kind, function, guard, refused):
    mutate(monkeypatch, outputs, function, guard, "if False:")
    with pytest.raises(AssertionError):
        test_mounted_tree_is_not_pruned(rig, monkeypatch, kind, refused)


@pytest.mark.parametrize("relative", [
    "src/chainlink-7",
    ".factory-sandboxes/.parked",
    ".factory/.parked/chainlink-7/slice",
    "archive/worktrees/chainlink-7/slice",
    ".factory/worktrees/chainlink-7/slice/evidence",
    ".factory/chainlink-7/evidence/slice",
    ".factory/worktrees/.parked/slice",
    ".factory-sandboxes/chainlink-7/.factory/worktrees/other-run/slice",
])
def test_executor_refuses_non_checkout_factory_paths(rig, monkeypatch, relative):
    worker_rig(rig, monkeypatch, nested=True)
    directory = rig.attempt / relative
    target = artifact(directory / "target/build")
    fd = os.open(directory, outputs._FLAGS)
    try:
        checkout_info, target_info = os.fstat(fd), target.parent.stat()
        request = {
            "version": 1, "op": "build_outputs",
            "executor_identity": worker_client.EXECUTOR_PROTOCOL_IDENTITY,
            "issue": 7, "attempt": 1, "device": checkout_info.st_dev, "inode": checkout_info.st_ino,
            "directories": [{"name": "target", "device": target_info.st_dev, "inode": target_info.st_ino}],
            "remove": True,
        }
        with pytest.raises(RuntimeError, match="checkout shape is invalid"):
            worker_exec._handle_build_outputs(None, request, [fd])
    finally:
        os.close(fd)
    assert target.exists()


@pytest.mark.parametrize("relative,old,new", [
    ("src/chainlink-7", 'parts[:1] == (".factory-sandboxes",) and ', ""),
    (".factory-sandboxes/.parked", "if not _valid_record_run_id(sandbox_run):", "if False:"),
    ("archive/worktrees/chainlink-7/slice", ' or parts[0] != ".factory"', ""),
    (".factory/worktrees/chainlink-7/slice/evidence", "len(parts) != 4 or ", ""),
    (".factory/chainlink-7/evidence/slice", 'elif parts[2] == "worktrees":', "elif True:"),
    (".factory/worktrees/.parked/slice", "_valid_record_run_id(run) and ", ""),
    (".factory-sandboxes/chainlink-7/.factory/worktrees/other-run/slice",
     " and (sandbox_run is None or run == sandbox_run)", ""),
])
def test_executor_factory_shape_mutations_are_killed(rig, monkeypatch, relative, old, new):
    mutate(monkeypatch, publication_checkout, "_build_output_checkout", old, new)
    with pytest.raises(pytest.fail.Exception):
        test_executor_refuses_non_checkout_factory_paths(rig, monkeypatch, relative)


def test_executor_refuses_mounted_slice_checkout(rig, monkeypatch):
    worker_rig(rig, monkeypatch, nested=True)
    sandbox = sandbox_checkout(rig)
    worktree = slice_worktree(sandbox, ".factory/worktrees/chainlink-7/slice", "slice")
    original = outputs.checkout_mount_id

    def mount_id(fd):
        path = Path(os.readlink(f"/proc/self/fd/{fd}"))
        return "other mount" if path.is_relative_to(worktree) else original(fd)

    monkeypatch.setattr(outputs, "checkout_mount_id", mount_id)
    fd = os.open(worktree, outputs._FLAGS)
    try:
        target = worktree / "target"
        target_info = target.stat()
        with pytest.raises(RuntimeError, match="crosses the attempt's mount boundary"):
            worker_client.WorkerClient(None).build_outputs(
                fd, issue=7, attempt=1, remove=True,
                directories=[{"name": "target", "device": target_info.st_dev, "inode": target_info.st_ino}],
            )
    finally:
        os.close(fd)
    assert (worktree / "target/build").exists()


def test_executor_mount_boundary_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, publication_checkout, "validate_reclaim_checkout",
           "if mount_id is not None and checkout_mount_id(current) != mount_id:", "if False:")
    with pytest.raises(pytest.fail.Exception):
        test_executor_refuses_mounted_slice_checkout(rig, monkeypatch)
