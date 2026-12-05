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
    checkout as checkout_mod, orchestrator, preserved, publication_checkout, worker_client, worker_exec,
)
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
    monkeypatch.setattr(publication_checkout, "reclaim_directory", lambda fd: paths)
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
