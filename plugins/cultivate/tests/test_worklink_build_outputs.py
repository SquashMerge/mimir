"""Retained-output reclamation, safety boundaries, and discriminating mutations."""

from __future__ import annotations

import inspect
import json
import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
from types import FunctionType, SimpleNamespace

import pytest

from mimir_cultivate import commands
from mimir_cultivate.repository import RepositoryInventory
from mimir_cultivate.worklink import (
    autonomy, build_outputs as outputs, checkout, factory_state, publication_checkout,
    orchestrator, run_state, safe_git, worker_client, worker_exec,
)


def git(path, *args):
    return subprocess.run(
        ["git", "-C", str(path), *args], check=True, capture_output=True, text=True,
    ).stdout


@pytest.fixture
def rig(monkeypatch):
    # Real no-follow containment checks need readable ancestors. Deployment
    # TMPDIR can have search-only parents (as in publication-reclaim tests).
    with tempfile.TemporaryDirectory(prefix="build-output-test-", dir="/tmp") as directory:
        yield seed(Path(directory), monkeypatch)


def seed(tmp_path, monkeypatch):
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
    directory = home / "state/worklink/evidence"
    directory.mkdir(parents=True)
    evidence = directory / "7-1.json"
    evidence.write_text(json.dumps({"issue": 7, "attempt": 1, "status": "blocked"}))
    events = []
    monkeypatch.setattr(autonomy, "_log_best_effort", lambda event, **fields: events.append((event, fields)))
    return SimpleNamespace(home=home, repo=repo, attempt=attempt, evidence=evidence, events=events)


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


def test_terminal_outputs_removed_source_git_evidence_preservation_kept(rig):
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
    # Preservation still sees all its inputs, not the removed ignored outputs.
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
    if kind == "malformed":
        directory = run_state.runs_dir(rig.home)
        directory.mkdir(parents=True)
        (directory / "7.json").write_text("{")
    elif kind == "ci-hold":
        from mimir_cultivate.worklink import ci_recovery
        monkeypatch.setattr(ci_recovery, "retained_checkouts", lambda home: {rig.attempt})
    else:
        record = state(rig)
        if kind == "reused":
            from dataclasses import replace
            record = replace(record, issue_id=8, checkout=str(rig.attempt / "nested"))
        if kind == "no-checkout":
            from dataclasses import replace
            record = replace(record, checkout="")
        run_state.save_run_state(rig.home, record)
    sweep(rig)
    assert_outputs_kept(rig)


@pytest.mark.parametrize("kind", ["nonignored", "symlink", "tracked", "staged", "head-deleted"])
def test_unsafe_target_refused(rig, kind):
    if kind == "nonignored":
        (rig.attempt / ".gitignore").write_text("node_modules/\n")
    elif kind == "symlink":
        outside = rig.attempt.parent / "outside"
        (rig.attempt / "target").rename(outside)
        (rig.attempt / "target").symlink_to(outside, target_is_directory=True)
    elif kind in {"tracked", "staged", "head-deleted"}:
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
    # A valid attempt boundary cannot make an external checkout disposable.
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
    ".git", ".factory-runtime", ".factory-sandboxes", "evidence", "checkout", "", None,
])
def test_inventory_refuses_unsafe_output_names(rig, name):
    inventory(rig, [name])
    with pytest.raises(ValueError, match="build_output_dirs"):
        RepositoryInventory.load(rig.home / "repositories.yaml")
    assert_outputs_kept(rig)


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
        return subprocess.CompletedProcess(args, 1 if outcome == "error" else 0, json.dumps({
            "status": "closed" if outcome == "closed" else "open",
            "labels": [f"worklink:{outcome}"],
        }), "")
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
    sweep(rig, runner=lambda args: subprocess.CompletedProcess(
        args, 0, '{"status":"open","labels":["worklink:ready"]}', "",
    ))
    if marker == "exact":
        assert not (rig.attempt / "target").exists()
    else:
        assert_outputs_kept(rig)


@pytest.mark.parametrize("phase", ["terminal", "failed", "stopped"])
def test_quiescent_retained_factory_authorizes_cleanup(rig, monkeypatch, phase):
    rig.evidence.unlink()
    record = SimpleNamespace(
        sandbox=str(rig.attempt), children_reaped=True, controller_phase=phase,
        status=SimpleNamespace(is_terminal=phase == "terminal"),
    )
    monkeypatch.setattr(factory_state, "factory_process_is_verified_dead", lambda record: True)
    monkeypatch.setattr(factory_state, "list_factory_records", lambda *a, **kw: SimpleNamespace(
        failures=[], records=[] if kw.get("archived") else [record],
    ))
    sweep(rig, runner=lambda args: pytest.fail("terminal factory must not require a Chainlink lookup"))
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
    record = SimpleNamespace(
        sandbox=str(rig.attempt), children_reaped=proof != "children",
        controller_phase="running" if proof == "phase" else "terminal",
        status=SimpleNamespace(is_terminal=proof != "status"),
    )
    monkeypatch.setattr(factory_state, "factory_process_is_verified_dead", lambda record: proof != "live")
    monkeypatch.setattr(factory_state, "list_factory_records", lambda *a, **kw: SimpleNamespace(
        failures=[], records=[] if kw.get("archived") else [record],
    ))
    sweep(rig)
    assert_outputs_kept(rig)


def worker_rig(rig, monkeypatch):
    root = Path(os.environ["WORKLINK_CHECKOUT_ROOT"])
    destination = root / "repo/7-1"
    destination.parent.mkdir(parents=True)
    destination.parent.chmod(0o750)
    root.chmod(0o750)
    rig.attempt.rename(destination)
    rig.attempt = destination
    monkeypatch.setattr(publication_checkout, "get_identities", lambda: SimpleNamespace(
        mimir_uid=os.getuid(), worklink_uid=65534, worklink_gid=os.getgid(),
    ))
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
    assert result["unavailable"] == 0
    assert calls and calls[0]["op"] == "build_outputs"
    assert calls[0]["remove"] is True
    assert not (rig.attempt / "target").exists()
    assert (rig.attempt / ".git/HEAD").exists()


@pytest.mark.parametrize("case", ["outside", "inode", "symlink", "contract", "stale", "fd"])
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
    try:
        with pytest.raises((RuntimeError, OSError)):
            worker_exec._handle_build_outputs(None, request, [] if case == "fd" else [fd])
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
    source = inspect.getsource(getattr(module, function))
    assert old in source
    namespace = dict(vars(module))
    exec(compile(source.replace(old, new, 1), "<unsafe-build-output-mutant>", "exec"), namespace)
    compiled = namespace[function]
    mutant = FunctionType(compiled.__code__, vars(module), argdefs=compiled.__defaults__)
    mutant.__kwdefaults__ = compiled.__kwdefaults__
    monkeypatch.setattr(module, function, mutant)


@pytest.mark.parametrize("guard", ["ignored", "index", "head"])
def test_git_guard_mutations_are_killed(rig, monkeypatch, guard):
    if guard == "ignored":
        mutate(monkeypatch, outputs, "_selected_outputs", "ignored.returncode != 0 or ", "")
    elif guard == "index":
        mutate(monkeypatch, outputs, "_operate_checkout", "git.use_checkout_index()", "pass")
    else:
        mutate(monkeypatch, outputs, "_operate_checkout",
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
    ("phase", "or record.controller_phase not in", "or False and record.controller_phase not in"),
    ("status", 'if record.controller_phase == "terminal" and (', "if False and ("),
])
def test_factory_guard_mutations_are_killed(rig, monkeypatch, proof, old, new):
    mutate(monkeypatch, outputs, "_terminal", old, new)
    with pytest.raises(AssertionError):
        test_factory_quiescence_required(rig, monkeypatch, proof)


@pytest.mark.parametrize("kind,old,new", [
    ("global-lock", "if not acquired:", "if False:"),
    ("issue-lock", "if not locked:", "if False:"),
    ("factory-record", "if any(listing.failures for listing in listings):", "if False:"),
    ("ci-record", "protected.update(retained_checkouts(home))", "pass"),
])
def test_ownership_guard_mutations_are_killed(rig, monkeypatch, kind, old, new):
    mutate(monkeypatch, outputs, "retained_build_outputs", old, new)
    with pytest.raises(AssertionError):
        test_unreadable_or_locked_ownership_is_fail_closed(rig, monkeypatch, kind)


@pytest.mark.parametrize("kind", ["issue", "attempt", "status"])
def test_terminal_evidence_guard_mutations_are_killed(rig, monkeypatch, kind):
    if kind == "status":
        old, new = 'or evidence.get("status") not in', 'or False and evidence.get("status") not in'
    else:
        old, new = f'evidence.get("{kind}") != {kind}', "False"
    mutate(monkeypatch, outputs, "_terminal", old, new)
    with pytest.raises(AssertionError):
        if kind == "status":
            test_nonterminal_evidence_never_authorizes_cleanup(rig, "running")
        else:
            test_invalid_terminal_evidence_never_authorizes_cleanup(rig, kind)


@pytest.mark.parametrize("guard", ["containment", "identity", "contract", "protocol"])
def test_executor_guard_mutations_are_killed(rig, monkeypatch, guard):
    if guard == "containment":
        mutate(monkeypatch, worker_exec, "_handle_build_outputs",
               "validate_reclaim_checkout(fds[0], request)", "pass")
    elif guard == "identity":
        mutate(monkeypatch, outputs, "operate_outputs",
               '(value.st_dev, value.st_ino) != (\n            item["device"], item["inode"],\n        )',
               "False")
    elif guard == "contract":
        mutate(monkeypatch, worker_exec, "_handle_build_outputs",
               'set(request) != _IDENTITY_FIELDS | {', 'False and set(request) != _IDENTITY_FIELDS | {')
    else:
        mutate(monkeypatch, worker_exec, "_handle_build_outputs",
               "_validate_executor_identity(request)", "pass")
    with pytest.raises(pytest.fail.Exception):
        # pytest.raises in the regression must fail when the unsafe operation
        # silently succeeds. The terminal test itself also checks the peer.
        test_executor_refuses_unsafe_removal(
            rig, monkeypatch, {
                "containment": "outside", "identity": "inode", "contract": "contract", "protocol": "stale",
            }[guard],
        )


def test_no_follow_guard_mutation_is_killed(rig, monkeypatch):
    monkeypatch.setattr(outputs, "_FLAGS", outputs._FLAGS & ~os.O_NOFOLLOW)
    with pytest.raises(AssertionError):
        test_checkout_symlink_to_base_is_refused(rig)


@pytest.mark.parametrize("guard,name", [
    ('or re.fullmatch(r"[A-Za-z0-9_.-]+", name) is None', "/target"),
    ("or name in _PROTECTED_DIRECTORIES", ".git"),
    ('or name == "."', "."),
    ('or ".." in name', ".."),
])
def test_output_name_guard_mutation_is_killed(rig, monkeypatch, guard, name):
    mutate(monkeypatch, outputs, "validate_build_output_dirs", guard, "")
    with pytest.raises(pytest.fail.Exception):
        test_inventory_refuses_unsafe_output_names(rig, name)


def test_foreign_owner_guard_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, outputs, "_operate_checkout",
           "if os.fstat(fd).st_uid != os.geteuid():", "if False:")
    with pytest.raises(AssertionError):
        test_foreign_legacy_checkout_requires_executor(rig, monkeypatch)


def test_symlink_safe_rmtree_guard_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, outputs, "operate_outputs",
           "if remove and not shutil.rmtree.avoids_symlink_attacks:", "if False:")
    with pytest.raises(AssertionError):
        test_symlink_safe_rmtree_required(rig, monkeypatch)


def test_executor_routing_guard_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, outputs, "_operate_checkout",
           "if checkout.is_relative_to(worklink_checkout_root()):", "if False:")
    with pytest.raises(AssertionError):
        test_worker_owned_outputs_removed_through_executor(rig, monkeypatch, False)


def test_live_path_overlap_guard_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, outputs, "_overlaps",
           "return left == right or left in right.parents or right in left.parents", "return False")
    with pytest.raises(AssertionError):
        test_running_or_resumable_checkout_untouched(rig, monkeypatch, "reused")


@pytest.mark.parametrize("command", ["ls-tree", "ls-files"])
def test_git_query_error_guard_mutations_are_killed(rig, monkeypatch, command):
    if command == "ls-tree":
        mutate(monkeypatch, outputs, "_operate_checkout", "if head_paths.returncode != 0:", "if False:")
    else:
        mutate(monkeypatch, outputs, "_selected_outputs", "tracked.returncode != 0 or ", "")
    with pytest.raises(AssertionError):
        test_git_query_failure_is_fail_closed(rig, monkeypatch, command)


@pytest.mark.parametrize("guard", ["read-error", "labels"])
def test_legacy_outcome_guard_mutations_are_killed(rig, monkeypatch, guard):
    if guard == "read-error":
        mutate(monkeypatch, outputs, "_terminal",
               "if shown.returncode != 0:\n        return False",
               "if shown.returncode != 0:\n        return True")
    else:
        mutate(monkeypatch, outputs, "_terminal",
               'labels.intersection({"worklink:blocked", "worklink:failed", "worklink:stopped", "worklink:merged"})',
               "labels")
    with pytest.raises(AssertionError):
        test_legacy_attempt_needs_terminal_issue_outcome(rig, "error" if guard == "read-error" else "ready")


@pytest.mark.parametrize("kind", ["symlink", "fifo"])
def test_private_index_guard_mutations_are_killed(rig, monkeypatch, kind):
    source = textwrap.dedent(inspect.getsource(safe_git.ControllerGitPublication.use_checkout_index))
    old, new = (
        ("os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK", "os.O_RDONLY | os.O_NONBLOCK")
        if kind == "symlink" else ("if not stat.S_ISREG(os.fstat(fd).st_mode):", "if False:")
    )
    assert old in source
    namespace = dict(vars(safe_git))
    exec(compile(source.replace(old, new), "<unsafe-index-mutant>", "exec"), namespace)
    monkeypatch.setattr(safe_git.ControllerGitPublication, "use_checkout_index", namespace["use_checkout_index"])
    with pytest.raises(AssertionError):
        test_untrusted_index_type_is_refused(rig, kind)


def test_terminal_factory_default_mutation_is_killed(rig, monkeypatch):
    mutate(monkeypatch, outputs, "_terminal", "terminal_factory = False", "terminal_factory = True")
    with pytest.raises(AssertionError):
        test_nonterminal_evidence_never_authorizes_cleanup(rig, "running")
