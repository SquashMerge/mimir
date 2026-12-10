"""Real-checkout regressions for worker-private publication/preservation files."""

from __future__ import annotations

import json
import os
from pathlib import Path
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import traceback
from types import SimpleNamespace

import pytest

from mimir_cultivate.worklink import (
    checkout as checkout_mod, factory_ownership, orchestrator, preserved, publication_checkout,
    worker_client, worker_exec,
)
from mimir_cultivate.worklink.factory_state import FactoryRunRecord
from mimir_cultivate.worklink.identities import WorklinkIdentities
from mimir_cultivate.worklink.safe_git import ControllerGitPublication, SafeGitError


def git(repo, *args):
    return subprocess.run(
        ["git", "-C", str(repo), *args], capture_output=True, text=True, check=True,
    ).stdout.strip()


def seed(root, shape="leaf"):
    operator = root / "operator"
    operator.mkdir()
    git(operator, "init", "-q", "-b", "main")
    git(operator, "config", "user.name", "Controller")
    git(operator, "config", "user.email", "controller@example.test")
    (operator / "tracked.json").write_text('{"base": true}\n')
    git(operator, "add", ".")
    git(operator, "commit", "-qm", "base")
    git(operator, "remote", "add", "origin", str(operator))
    path = root / "checkouts" / "repo" / "7-1"
    if shape != "leaf":
        path /= "checkout"
    if shape == "sandbox":
        path /= ".factory-sandboxes/run-7"
    path.parent.mkdir(parents=True)
    for parent in path.parents:
        if parent == root:
            break
        parent.chmod(0o750)
    subprocess.run(["git", "clone", "--no-hardlinks", "-q", str(operator), str(path)], check=True)
    git(path, "checkout", "-qb", "issue/7-a1")
    for directory in (path, *[p for p in path.rglob("*") if p.is_dir()]):
        directory.chmod(0o2770)
    return operator, path


def builder_write(path, *, uid=None, gid=None):
    def drop():
        os.setgroups([])
        os.setgid(gid)
        os.setuid(uid)

    subprocess.run(
        [os.path.realpath(sys.executable), "-c",
         "import os; from pathlib import Path; os.umask(0o077); "
         "Path('tracked.json').unlink(); "
         "Path('tracked.json').write_text('{\"changed\": true}\\n'); "
         "Path('captures').mkdir(mode=0o700); "
         "Path('captures/native.json').write_text('{\"capture\": true}\\n')"],
        cwd=path, check=True, preexec_fn=drop if uid is not None else None,
    )
    assert stat.S_IMODE((path / "tracked.json").stat().st_mode) == 0o600
    assert stat.S_IMODE((path / "captures/native.json").stat().st_mode) == 0o600


def exercise(root, operator, path, operation):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        publication = ControllerGitPublication.capture(fd, operator, "issue/7-a1", root / "metadata")
    finally:
        os.close(fd)
    with publication:
        # Malicious worker config/hooks never become controller execution.
        marker = root / "hook-ran"
        hook = path / ".git/hooks/pre-commit"
        hook.write_text(f"#!/bin/sh\ntouch {marker}\n")
        hook.chmod(0o700)
        git(path, "config", "core.fsmonitor", f"touch {marker}; false")
        if operation == "publication":
            orchestrator._commit_checkout_changes(
                path, orchestrator.IssueContext(7, "Capture fixtures", "", set()),
                runner=lambda args: subprocess.run(args, capture_output=True, text=True),
                publication=publication, subject="Capture fixtures",
            )
            assert publication.run("show", "HEAD:captures/native.json", check=True).stdout == '{"capture": true}\n'
            assert publication.run("show", "HEAD:tracked.json", check=True).stdout == '{"changed": true}\n'
            assert publication.run("status", "--porcelain", check=True).stdout == ""
        else:
            record = preserved.preserve_attempt(
                home=root / "home", trusted_repo=operator, checkout=path, branch="issue/7-a1",
                issue_id=7, attempt=1, base_candidates=("main",), reason="blocked",
                runner=lambda args: subprocess.run(args, capture_output=True, text=True),
                publication=publication,
            )
            assert record is not None and record.ref and record.error is None, record
            assert set(record.files) == {"tracked.json", "captures/native.json"}
            assert record.omitted_paths == []
            assert git(operator, "show", f"{record.ref}:captures/native.json") == '{"capture": true}'
            assert git(operator, "show", f"{record.ref}:tracked.json") == '{"changed": true}'
        assert not marker.exists()
        identities = publication_checkout.get_identities()
        for entry in path.rglob("*"):
            metadata = entry.lstat()
            if entry.is_dir():
                assert stat.S_IMODE(metadata.st_mode) == 0o2770
            elif entry.is_file():
                assert metadata.st_uid == identities.mimir_uid
                assert metadata.st_gid == identities.worklink_gid
                assert metadata.st_mode & 0o060 == 0o060
                assert metadata.st_mode & 0o007 == 0


@pytest.fixture
def rig(monkeypatch):
    identities = SimpleNamespace(
        mimir_uid=os.getuid(), worklink_uid=os.getuid(), worklink_gid=os.getgid(),
    )
    for module in (publication_checkout, worker_exec):
        monkeypatch.setattr(module, "get_identities", lambda: identities)
    threads = []

    def connect(self, timeout_s=None):
        controller, executor = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        controller.settimeout(10)
        thread = threading.Thread(target=worker_exec.handle_connection, args=(executor,))
        thread.start()
        threads.append(thread)
        return controller

    # Replace transport only: real wire contract, validation, normalization and Git.
    monkeypatch.setattr(worker_client.WorkerClient, "_connect", connect)
    # The fixture executor is unprivileged locally; unlike root it cannot open
    # every read-protected ancestor of an inherited deployment TMPDIR.
    with tempfile.TemporaryDirectory(prefix="publication-reclaim-", dir="/tmp") as directory:
        root = Path(directory)
        monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(root / "checkouts"))
        yield root
        for thread in threads:
            thread.join(10)
            assert not thread.is_alive()


@pytest.fixture
def factory_ownership_rig(rig, monkeypatch):
    if sys.platform != "linux":
        pytest.skip("factory ownership repair uses Linux O_PATH and AT_EMPTY_PATH")
    operator, sandbox = seed(rig, "sandbox")
    sandbox = sandbox.rename(sandbox.with_name("chainlink-7"))
    outer = sandbox.parent.parent
    outer.chmod(0o2770)
    outer.parent.chmod(0o2750)
    uid, gid = os.getuid(), os.getgid()
    accounts = WorklinkIdentities(mimir_uid=uid + 10, worklink_uid=uid, worklink_gid=gid)
    for module in (worker_client.identities, worker_exec, publication_checkout, orchestrator):
        monkeypatch.setattr(module, "get_identities", lambda: accounts)

    # The local executor lacks CAP_CHOWN. Overlay only ownership metadata for
    # the test's inodes; retain real path traversal, O_PATH, chown and Git.
    overrides = {}
    stat_path, stat_link, stat_fd = os.stat, os.lstat, os.fstat
    chown_open_entry = factory_ownership._chown_open_entry

    def key(info):
        return info.st_dev, info.st_ino

    def overlay(info):
        fields = overrides.get(key(info))
        if fields is None:
            return info
        values = list(info)
        values[2], values[4], values[5] = fields
        return os.stat_result(values)

    def set_metadata(path, *, owner=accounts.mimir_uid, group=gid, device=None):
        info = stat_path(path, follow_symlinks=False)
        overrides[key(info)] = (info.st_dev if device is None else device, owner, group)

    def transfer(fd, owner, group):
        chown_open_entry(fd, owner, group)
        overrides.pop(key(stat_fd(fd)), None)

    for ancestor in outer.parents:
        if stat_path(ancestor).st_uid == uid and ancestor != Path("/"):
            set_metadata(ancestor)
    client = worker_client.WorkerClient.for_factory_checkout(outer, issue_id=7, attempt=1)
    with monkeypatch.context() as metadata:
        metadata.setattr(os, "fstat", lambda fd: overlay(stat_fd(fd)))
        metadata.setattr(os, "stat", lambda *a, **kw: overlay(stat_path(*a, **kw)))
        metadata.setattr(os, "lstat", lambda *a, **kw: overlay(stat_link(*a, **kw)))
        metadata.setattr(factory_ownership, "_chown_open_entry", transfer)
        yield operator, sandbox, client, accounts, set_metadata


@pytest.mark.parametrize("stage", ["retired", "live", "post-claim"])
def test_factory_recovery_normalizes_legacy_preservation_before_git(factory_ownership_rig, stage):
    from datetime import UTC, datetime
    from mimir_cultivate.worklink.claims import ClaimRecord

    operator, sandbox, _, accounts, set_metadata = factory_ownership_rig
    for repo in (operator, sandbox):
        git(repo, "remote", "set-url", "origin", "https://github.com/owner/repo.git")
    outside = operator / "outside"
    outside.write_text("unrelated\n")
    set_metadata(outside)
    link = sandbox / "tracked-link"
    link.symlink_to(outside)
    mixed = (sandbox, sandbox / ".git", sandbox / ".git/HEAD", sandbox / "tracked.json", link)
    for path in mixed:
        set_metadata(path)
    record = FactoryRunRecord(
        run_id=sandbox.name, issue_id=7, attempt=1, repository="owner/repo", base_ref="main",
        branch="issue/7-a1", launcher="/fixture/factory.js", sandbox=str(sandbox), session="fixture",
        children_reaped=stage != "live", handle=None, status=None, observed_at=None, controller_phase="parked",
    )

    def run(argv, **kwargs):
        if argv[2] == str(sandbox):
            assert stage == "retired", "the read-only ownership check must refuse a mixed sandbox"
            assert all(path.lstat().st_uid == accounts.worklink_uid for path in mixed)
        return subprocess.run(argv, capture_output=True, text=True, **kwargs)

    recovery = dict(
        runner=orchestrator.WorklinkRunner(home=operator, repo=operator, agent_id="fixture"),
        issue=orchestrator.IssueContext(7, "Epic", "", {"worklink:epic"}), retained=record,
        launcher=Path(record.launcher), repo_slug="owner/repo", base="main", command_runner=run,
    )
    if stage == "retired":
        assert orchestrator._verify_factory_recovery_target(**recovery) == sandbox
    else:
        with pytest.raises(factory_ownership.FactorySandboxOwnershipError, match="different uid"):
            if stage == "live":
                orchestrator._verify_factory_recovery_target(**recovery)
            else:
                orchestrator._verify_factory_recovery_binding(
                    **recovery, claim_record=ClaimRecord(7, 2, "fixture", datetime.now(UTC)),
                    claims=SimpleNamespace(agent_id="fixture", _lock_still_held_by=lambda claim: True),
                )
        assert all(path.lstat().st_uid == accounts.mimir_uid for path in mixed)
    assert link.readlink() == outside
    assert outside.lstat().st_uid == accounts.mimir_uid


@pytest.mark.parametrize(("case", "reason"), [
    ("live", "different uid"),
    ("live-root", "different uid"),
    ("owner", "unexpected owner"),
    ("group", "unexpected filesystem or group"),
    ("device", "unexpected filesystem or group"),
    ("hardlink", "foreign-owned hard link"),
    ("fifo", "special entry"),
    ("git-link", "real directory"),
    ("nested-git-link", "symlink or special .git"),
    ("sandbox-link", "cannot open or repair"),
    ("parent-link", "cannot open or repair"),
    ("parent-owner", "unexpected ownership"),
    ("parent-group", "unexpected ownership"),
    ("parent-device", "unexpected ownership"),
    ("sandbox-device", "identity or filesystem changed"),
    ("sandbox-replaced", "identity or filesystem changed"),
    ("wrong-run", "not the admitted run"),
    ("private-boundary", "cannot open or repair"),
])
def test_factory_ownership_refuses_unsafe_repair(factory_ownership_rig, monkeypatch, case, reason):
    operator, sandbox, client, accounts, set_metadata = factory_ownership_rig
    foreign = sandbox / ".git"
    set_metadata(foreign)
    entry = sandbox / "tracked.json"
    if case == "live-root":
        foreign = sandbox
        set_metadata(sandbox / ".git", owner=accounts.worklink_uid)
        set_metadata(foreign)
    elif case == "owner":
        set_metadata(entry, owner=accounts.mimir_uid + 1)
    elif case == "group":
        set_metadata(entry, group=accounts.worklink_gid + 1)
    elif case == "device":
        set_metadata(entry, device=entry.stat().st_dev + 1)
    elif case == "hardlink":
        outside = operator / "shared"
        os.link(entry, outside)
        set_metadata(outside)
    elif case == "fifo":
        os.mkfifo(sandbox / "unsupported")
    elif case in {"git-link", "sandbox-link", "parent-link"}:
        link = {"git-link": foreign, "sandbox-link": sandbox, "parent-link": sandbox.parent}[case]
        original = link.rename(link.with_name(link.name + "-original"))
        foreign = original / foreign.relative_to(link)
        link.symlink_to(original, target_is_directory=True)
        if case == "sandbox-link":
            lstat = Path.lstat
            monkeypatch.setattr(Path, "lstat", lambda path: lstat(original if path == sandbox else path))
    elif case == "nested-git-link":
        (sandbox / "nested").mkdir()
        (sandbox / "nested/.git").symlink_to(operator / ".git", target_is_directory=True)
    elif case == "parent-owner":
        set_metadata(sandbox.parent, owner=accounts.mimir_uid + 1)
    elif case == "parent-group":
        set_metadata(sandbox.parent, group=accounts.worklink_gid + 1)
    elif case in {"parent-device", "sandbox-device"}:
        device = sandbox.stat().st_dev + 1
        for path in (sandbox, *sandbox.rglob("*")):
            set_metadata(path, owner=path.stat().st_uid, device=device)
        if case == "parent-device":
            set_metadata(sandbox.parent, device=device)
    elif case == "sandbox-replaced":
        info = sandbox.lstat()
        lstat = Path.lstat
        monkeypatch.setattr(Path, "lstat", lambda path: SimpleNamespace(
            st_dev=info.st_dev, st_ino=info.st_ino + 1,
        ) if path == sandbox else lstat(path))
    elif case == "wrong-run":
        sandbox = sandbox.rename(sandbox.with_name("another-run"))
        foreign = sandbox / ".git"
    elif case == "private-boundary":
        sandbox.parents[2].chmod(0o2700)
        set_metadata(sandbox.parents[1])
    with pytest.raises(factory_ownership.FactorySandboxOwnershipError, match=reason) as failure:
        client.ensure_factory_sandbox_owner(sandbox, repair=case not in {"live", "live-root"})
    assert "factory_sandbox_ownership_invalid" in str(failure.value)
    assert "restore worklink:worklink" in str(failure.value)
    assert foreign.lstat().st_uid == accounts.mimir_uid


def test_factory_preservation_keeps_worker_ownership(factory_ownership_rig):
    _, sandbox, client, accounts, _ = factory_ownership_rig
    builder_write(sandbox)
    fd = os.open(sandbox, os.O_RDONLY | os.O_DIRECTORY)
    try:
        assert client.reclaim_checkout(fd, issue=7, attempt=1) == []
    finally:
        os.close(fd)
    for path in (sandbox, sandbox / ".git", sandbox / ".git/index", sandbox / "captures/native.json"):
        assert path.stat().st_uid == accounts.worklink_uid
        assert path.stat().st_mode & stat.S_IRGRP


def test_factory_sandbox_ownership_accepts_bound_source_run(factory_ownership_rig):
    _, sandbox, client, accounts, set_metadata = factory_ownership_rig
    sandbox = sandbox.rename(sandbox.with_name("external-run"))
    source = sandbox.parents[2] / "factory-source.json"
    source.write_text(json.dumps({"issue_id": 7, "attempt": 1, "run_id": sandbox.name,
                                  "source_reference": "https://github.com/source/repo/issues/17"}))
    source.chmod(0o640)
    set_metadata(source)
    set_metadata(sandbox / ".git")
    client.ensure_factory_sandbox_owner(sandbox, repair=True)
    assert (sandbox / ".git").stat().st_uid == accounts.worklink_uid
    assert source.stat().st_uid == accounts.mimir_uid


def test_factory_git_only_uses_controller_for_private_outer_clone(factory_ownership_rig, monkeypatch):
    _, sandbox, _, _, _ = factory_ownership_rig
    outer = sandbox.parent.parent
    worker_calls = []
    controller_calls = []

    def worker(path, argv, **kwargs):
        worker_calls.append((path, argv))
        return subprocess.CompletedProcess(argv, 0, b"worker", b"")

    def controller(argv):
        controller_calls.append(argv)
        return subprocess.CompletedProcess(argv, 0, "controller", "")

    monkeypatch.setattr(worker_client, "run_factory_control", worker)
    git_run = orchestrator._factory_git_runner(controller)
    outer_args = ["git", "-C", str(outer), "status"]
    sandbox_args = ["git", "-C", str(sandbox), "status"]
    assert git_run(outer_args).stdout == "worker"
    outer.parent.chmod(0o2700)
    assert git_run(outer_args).stdout == "controller"
    assert git_run(sandbox_args).stdout == "worker"
    assert worker_calls == [(outer, outer_args), (outer, sandbox_args)]
    assert controller_calls == [outer_args]


@pytest.mark.parametrize("operation", ["publication", "preservation"])
@pytest.mark.parametrize("shape", ["leaf", "factory", "sandbox"])
def test_worker_0600_files_are_reclaimed_on_a_real_checkout(rig, operation, shape):
    operator, path = seed(rig, shape)
    builder_write(path)
    exercise(rig, operator, path, operation)


@pytest.mark.skipif(os.geteuid() != 0, reason="distinct worker/controller uids require root")
@pytest.mark.parametrize("operation", ["publication", "preservation"])
def test_distinct_worker_uid_0600_files_are_reclaimed(monkeypatch, operation):
    """Real controller UID and Git, talking only to a fixture-owned root executor."""
    controller_uid, worker_uid, group = 31001, 31002, 31003
    identities = SimpleNamespace(mimir_uid=controller_uid, worklink_uid=worker_uid, worklink_gid=group)
    for module in (publication_checkout, worker_exec):
        monkeypatch.setattr(module, "get_identities", lambda: identities)
    # A private standalone root avoids widening pytest's own temporary tree.
    with tempfile.TemporaryDirectory(prefix="reclaim-uids-", dir="/tmp") as directory:
        root = Path(directory)
        operator, path = seed(root)
        for entry in (root, *root.rglob("*")):
            os.chown(entry, controller_uid, group)
            if entry.is_dir():
                entry.chmod(0o2750 if entry == root or entry in path.parents else 0o2770)
            else:
                entry.chmod(0o660)
        builder_write(path, uid=worker_uid, gid=group)
        assert (path / "captures/native.json").stat().st_uid == worker_uid
        monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(root / "checkouts"))
        address = root / "executor.sock"
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        listener.bind(str(address))
        listener.listen()
        os.chown(address, 0, group)
        address.chmod(0o660)
        monkeypatch.setattr(worker_client, "DEFAULT_EXECUTOR_SOCKET", address)
        ready_r, ready_w = os.pipe()
        error_r, error_w = os.pipe()
        child = os.fork()
        if child == 0:
            os.close(ready_w)
            os.close(error_r)
            listener.close()
            try:
                os.read(ready_r, 1)
                os.setgroups([group])
                os.setgid(group)
                os.setuid(controller_uid)
                os.chdir(root)
                (root / "controller-home").mkdir()
                os.environ["HOME"] = str(root / "controller-home")
                os.environ["GIT_CONFIG_GLOBAL"] = "/dev/null"
                os.environ["GIT_CONFIG_NOSYSTEM"] = "1"
                with pytest.raises(PermissionError):
                    (path / "captures/native.json").read_bytes()
                exercise(root, operator, path, operation)
            except BaseException:
                os.write(error_w, traceback.format_exc().encode()[-4000:])
                os._exit(1)
            os._exit(0)
        os.close(ready_r)
        os.close(error_w)

        def serve():
            connection, _ = listener.accept()
            worker_exec.handle_connection(connection)

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        os.write(ready_w, b"1")
        os.close(ready_w)
        try:
            _, status = os.waitpid(child, 0)
            error = os.read(error_r, 16000).decode()
            assert os.waitstatus_to_exitcode(status) == 0, error
            thread.join(10)
            assert not thread.is_alive()
        finally:
            os.close(error_r)
            listener.close()


@pytest.mark.parametrize("failure", ["tracked.json", "captures/native.json"])
def test_failed_reclaim_preserves_readable_work_and_names_unreadable_paths(rig, monkeypatch, failure):
    operator, path = seed(rig)
    builder_write(path)
    original_entry = checkout_mod._normalize_entry_fd
    original_open = Path.open

    def denied_entry(fd, name, *args, **kwargs):
        if Path(os.readlink(f"/proc/self/fd/{fd}")) / name == path / failure:
            raise PermissionError(failure)
        return original_entry(fd, name, *args, **kwargs)

    def denied_open(target, *args, **kwargs):
        if target == path / failure:
            raise PermissionError(failure)
        return original_open(target, *args, **kwargs)

    monkeypatch.setattr(checkout_mod, "_normalize_entry_fd", denied_entry)
    monkeypatch.setattr(Path, "open", denied_open)
    record = preserved.preserve_attempt(
        home=rig / "home", trusted_repo=operator, checkout=path, branch="issue/7-a1",
        issue_id=7, attempt=1, base_candidates=("main",), reason="original blocker",
        runner=lambda args: subprocess.run(args, capture_output=True, text=True),
    )
    assert record.ref and record.error is None
    assert record.omitted_paths == [failure]
    assert failure in record.reason and "original blocker" in record.reason
    readable = ({"tracked.json", "captures/native.json"} - {failure}).pop()
    assert readable in record.files
    assert json.loads(git(operator, "show", f"{record.ref}:{readable}"))


def test_refresh_is_after_reclaim_and_fails_closed(rig, monkeypatch):
    operator, path = seed(rig)
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        publication = ControllerGitPublication.capture(fd, operator, "issue/7-a1", rig / "metadata")
    finally:
        os.close(fd)
    with publication:
        calls = []
        original = publication_checkout.reclaim_for_publication

        def reclaim(fd):
            calls.append("reclaim")
            return original(fd)

        def run(*args, **kwargs):
            assert calls == ["reclaim"]
            assert args == ("update-index", "-q", "--refresh")
            return subprocess.CompletedProcess(args, 128, "", "index locked")

        monkeypatch.setattr(publication_checkout, "reclaim_for_publication", reclaim)
        monkeypatch.setattr(publication, "run", run)
        with pytest.raises(SafeGitError, match="index refresh failed"):
            publication.reclaim_checkout()


def test_publication_refuses_failed_reclaim_before_staging(rig, monkeypatch):
    _, path = seed(rig)
    calls = []

    def run(*args):
        calls.append(args)
        pytest.fail("publication staged after a failed reclaim")

    publication = SimpleNamespace(reclaim_checkout=lambda: ["private.json"], run=run)
    with pytest.raises(orchestrator.WorklinkError, match="private.json"):
        orchestrator._commit_checkout_changes(
            path, orchestrator.IssueContext(7, "Fixtures", "", set()),
            runner=lambda args: pytest.fail("unsafe worker Git"), publication=publication,
        )
    assert calls == []


def test_reclaim_does_not_follow_symlinks_or_modify_hardlink_peers(rig):
    _, path = seed(rig)
    outside = rig / "outside"
    outside.write_text("do not change\n")
    outside.chmod(0o600)
    before = outside.stat()
    (path / "link").symlink_to(outside)
    os.link(outside, path / "hardlink")
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        assert publication_checkout.reclaim_directory(fd) == []
    finally:
        os.close(fd)
    after = outside.stat()
    assert (before.st_uid, before.st_gid, before.st_mode) == (after.st_uid, after.st_gid, after.st_mode)
    assert (path / "hardlink").stat().st_ino != after.st_ino
    assert stat.S_IMODE((path / "hardlink").stat().st_mode) == 0o660
    assert (path / "link").is_symlink()


@pytest.mark.parametrize("kind", ["directory", "file", "symlink", "hardlink"])
def test_reclaim_refuses_changed_entries_before_chown(rig, monkeypatch, kind):
    _, path = seed(rig)
    target = path / "entry"
    if kind == "directory":
        target.mkdir()
    elif kind == "symlink":
        target.symlink_to(rig / "outside")
    else:
        target.write_text("original\n")
        if kind == "hardlink":
            os.link(target, rig / "outside")
    original_fstat, original_stat = os.fstat, os.stat
    observations = []

    def changed(value):
        fields = list(value)
        fields[1] += 1
        return os.stat_result(fields)

    def fstat(fd):
        value = original_fstat(fd)
        if Path(os.readlink(f"/proc/self/fd/{fd}")) == target:
            observations.append(True)
            # Isolate the copy's source check from the later replacement check.
            if kind != "hardlink" or len(observations) == 1:
                return changed(value)
        return value

    def lstat(name, **kwargs):
        value = original_stat(name, **kwargs)
        if name == "entry":
            observations.append(True)
            if len(observations) == 2:
                return changed(value)
        return value

    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        with monkeypatch.context() as patch:
            patch.setattr(checkout_mod.os, "stat", lstat if kind == "symlink" else original_stat)
            patch.setattr(checkout_mod.os, "fstat", original_fstat if kind == "symlink" else fstat)
            patch.setattr(checkout_mod.os, "chown", lambda *a, **kw: pytest.fail("changed entry chowned"))
            patch.setattr(checkout_mod.os, "fchown", lambda *a: pytest.fail("changed entry chowned"))
            with pytest.raises(RuntimeError, match="entry changed during normalization"):
                checkout_mod._normalize_entry_fd(
                    fd, "entry", os.getuid(), os.getgid(), reclaim_special=True,
                    failed_paths=[], prefix="",
                )
    finally:
        os.close(fd)


@pytest.mark.parametrize("case", [
    "outside", "shape", "issue", "attempt", "device", "inode", "fd",
    "owner", "ancestor_owner", "ancestor_group_write", "ancestor_world_write", "symlink",
    "depth", "repo_name", "sandbox_parent", "sandbox_name", "reopened",
])
def test_privileged_reclaim_rejects_wrong_boundary_before_mutation(rig, monkeypatch, case):
    _, path = seed(rig)
    target = path
    request = {"issue": 7, "attempt": 1}
    if case == "outside":
        target = rig / "outside"
        target.mkdir()
    elif case == "shape":
        path.chmod(0o750)
        target = path / "nested"
        target.mkdir()
    elif case == "depth":
        path.chmod(0o750)
        target = path / "checkout" / "nested"
        target.mkdir(parents=True)
    elif case == "repo_name":
        path.parent.rename(path.parent.with_name("repo@"))
        target = path.parent.with_name("repo@") / path.name
    elif case in {"sandbox_parent", "sandbox_name"}:
        path.chmod(0o750)
        target = path / "checkout" / (
            "other" if case == "sandbox_parent" else ".factory-sandboxes"
        ) / ("run@" if case == "sandbox_name" else "run")
        target.mkdir(parents=True)
    elif case in {"issue", "attempt"}:
        request[case] += 1
    elif case in {"ancestor_owner", "owner"}:
        real_fstat = os.fstat

        def foreign(fd):
            value = real_fstat(fd)
            if stat.S_ISDIR(value.st_mode) and Path(os.readlink(f"/proc/self/fd/{fd}")) == (
                path if case == "owner" else path.parent
            ):
                fields = list(value)
                fields[4] = os.getuid() + 100
                return os.stat_result(fields)
            return value

        monkeypatch.setattr(publication_checkout.os, "fstat", foreign)
    elif case.startswith("ancestor_"):
        path.parent.chmod(0o770 if case == "ancestor_group_write" else 0o702)
    elif case == "symlink":
        original = path.parent
        moved = original.with_name("moved")
        original.rename(moved)
        original.symlink_to(moved, target_is_directory=True)
        target = moved / path.name
    fd = os.open(target, os.O_RDONLY | os.O_DIRECTORY)
    try:
        value = os.fstat(fd)
        request.update(device=value.st_dev, inode=value.st_ino)
        if case in {"device", "inode"}:
            request[case] += 1
        if case == "fd":
            real_fstat = os.fstat

            def changed(received):
                value = real_fstat(received)
                if received == fd:
                    fields = list(value)
                    fields[1] += 1
                    return os.stat_result(fields)
                return value

            monkeypatch.setattr(publication_checkout.os, "fstat", changed)
        if case == "symlink":
            # Model an ancestor replacement after /proc resolved the pinned FD.
            real_readlink = os.readlink
            monkeypatch.setattr(
                publication_checkout.os, "readlink",
                lambda link, **kw: str(path) if link == f"/proc/self/fd/{fd}" else real_readlink(link, **kw),
            )
        if case == "reopened":
            real_readlink = os.readlink

            def replace_after_resolution(link, **kwargs):
                resolved = real_readlink(link, **kwargs)
                if link == f"/proc/self/fd/{fd}":
                    path.rename(path.with_name("retired"))
                    path.mkdir(mode=0o2770)
                return resolved

            monkeypatch.setattr(publication_checkout.os, "readlink", replace_after_resolution)
        with pytest.raises((RuntimeError, OSError)):
            publication_checkout.validate_reclaim_checkout(fd, request)
    finally:
        if case in {"fd", "owner", "ancestor_owner"}:
            monkeypatch.setattr(publication_checkout.os, "fstat", real_fstat)
        if case in {"symlink", "reopened"}:
            monkeypatch.setattr(publication_checkout.os, "readlink", real_readlink)
        os.close(fd)


@pytest.mark.parametrize("case", ["contract", "fds", "extra_fds", "stale"])
def test_reclaim_request_contract_is_fail_closed(rig, monkeypatch, case):
    _, path = seed(rig)
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    request = {
        "version": 1, "op": "reclaim_checkout",
        "executor_identity": worker_client.EXECUTOR_PROTOCOL_IDENTITY,
        "issue": 7, "attempt": 1, "device": os.fstat(fd).st_dev, "inode": os.fstat(fd).st_ino,
    }
    monkeypatch.setattr(publication_checkout, "reclaim_directory", lambda fd: pytest.fail("unsafe reclaim"))
    if case == "contract":
        request["path"] = str(path)
    if case == "stale":
        request["executor_identity"] = "old-executor"
    try:
        with pytest.raises(RuntimeError):
            worker_exec._handle_reclaim_checkout(
                None, request, [] if case == "fds" else [fd, fd] if case == "extra_fds" else [fd],
            )
    finally:
        os.close(fd)


def test_reclaim_client_rejects_unconfirmed_repair(rig, monkeypatch):
    _, path = seed(rig)
    monkeypatch.setattr(worker_client.WorkerClient, "_connect", lambda *args: SimpleNamespace(
        sendmsg=lambda *args: None,
        recv=lambda *args: b'{"status": "error", "failed_paths": []}',
        close=lambda: None,
    ))
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        with pytest.raises(RuntimeError, match="publication reclaim failed"):
            worker_client.WorkerClient(None).reclaim_checkout(fd, issue=7, attempt=1)
    finally:
        os.close(fd)


def test_reclaim_failure_report_is_bounded_without_silently_dropping_the_rest(rig, monkeypatch):
    _, path = seed(rig)
    paths = [f"captures/{number}/" + "\u2603" * 200 for number in range(400)]
    monkeypatch.setattr(publication_checkout, "reclaim_directory", lambda fd, **kwargs: paths)
    responses = []
    monkeypatch.setattr(worker_exec, "_send", lambda connection, response: responses.append(response))
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    request = {
        "version": 1, "op": "reclaim_checkout",
        "executor_identity": worker_client.EXECUTOR_PROTOCOL_IDENTITY,
        "issue": 7, "attempt": 1, "device": os.fstat(fd).st_dev, "inode": os.fstat(fd).st_ino,
    }
    try:
        worker_exec._handle_reclaim_checkout(None, request, [fd])
    finally:
        os.close(fd)
    response, = responses
    sample = response["failed_paths"]
    assert len(json.dumps(response).encode()) < 64_000
    assert sample[0] == paths[0]
    assert sample[-1] == f"[{len(paths) - len(sample) + 1} additional unreclaimed paths]"
