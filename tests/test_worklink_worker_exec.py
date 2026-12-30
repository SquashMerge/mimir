from __future__ import annotations

import array
import asyncio
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import pwd
import shutil
from types import SimpleNamespace
import signal
import socket
import stat
import struct
import subprocess
import sys
import threading
import time
import uuid
from unittest.mock import Mock, call

import pytest

from tests.timing import SUBPROCESS_HANG_GUARD_SECONDS

pytest.importorskip("mimir_cultivate", reason="Worklink executor belongs to Cultivate")

from mimir_cultivate.worklink.checkout import CheckoutAuthorization, _mint_checkout_authorization
from mimir_cultivate.worklink.worker_client import (
    EXECUTOR_PROTOCOL_IDENTITY,
    MAX_PROJECTION_BYTES,
    StaleWorkerExecutorError,
    WorkerClient,
    WorkerProcess,
    WorkerProjection,
    verify_executor_identity,
)
import mimir_cultivate.worklink.worker_exec as worker_exec
from mimir_cultivate.worklink import identities
from mimir_cultivate.worklink.execution_policy import OPENCODE_FACTORY
from mimir_cultivate import install_identity
from tests.stat_helpers import stat_with


def _issued(tmp_path: Path) -> Path:
    path = tmp_path / "checkouts" / ("a" * 64) / "41-2" / "checkout"
    path.mkdir(parents=True)
    return path


def _authorization(path: Path) -> CheckoutAuthorization:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    return _mint_checkout_authorization(path, 41, 2, fd)


@pytest.fixture
def attempt_deletion(monkeypatch):
    import tempfile
    from concurrent.futures import ThreadPoolExecutor

    # A trusted ancestry, independent of the worker-writable checkout hosting
    # pytest. Only identities and socket peer setup are substituted.
    with tempfile.TemporaryDirectory(prefix="attempt-delete-", dir="/tmp") as temporary:
        root = Path(temporary) / "worklink"
        checkout = root / "repo" / "41-2"
        checkout.mkdir(parents=True)
        checkout.chmod(0o2770)
        root.chmod(0o750)
        checkout.parent.chmod(0o750)
        sibling = checkout.with_name("41-3")
        sibling.mkdir()
        sibling.chmod(0o2770)
        (sibling / "canary").write_text("sibling")
        outside = Path(temporary) / "outside"
        outside.mkdir()
        (outside / "canary").write_text("outside")
        ids = identities.WorklinkIdentities(os.geteuid(), os.geteuid() + 1, os.getegid())
        monkeypatch.setattr(worker_exec, "get_identities", lambda: ids)
        monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(root))
        client = WorkerClient.for_path_checkout(checkout, issue_id=41, attempt=2, run_uid=ids.worklink_uid)
        pending = []
        with ThreadPoolExecutor(max_workers=1) as pool:
            def connect(timeout):
                local, remote = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
                local.settimeout(timeout)
                pending.append(pool.submit(worker_exec.handle_connection, remote))
                return local
            monkeypatch.setattr(client, "_connect", connect)
            yield SimpleNamespace(root=root, checkout=checkout, sibling=sibling, outside=outside,
                                  client=client, identities=ids, request={
                "version": 1, "op": "delete_attempt", "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
                "path": str(checkout), "issue": 41, "attempt": 2,
            })
            for future in pending:
                future.result(timeout=10)


def test_attempt_delete_removes_worker_content_without_following_links_or_siblings(attempt_deletion):
    boundary = attempt_deletion
    cache = boundary.checkout / "__pycache__"
    cache.mkdir(mode=0o700)
    (cache / "poller.cpython-311.pyc").write_bytes(b"worker bytecode")
    (boundary.checkout / "external").symlink_to(boundary.outside, target_is_directory=True)
    (boundary.checkout / "file-link").symlink_to(boundary.outside / "canary")
    (boundary.checkout / "missing").symlink_to(boundary.outside / "absent")

    boundary.client.delete_attempt()
    boundary.client.delete_attempt()  # Idempotent after successful cleanup.

    assert not boundary.checkout.exists()
    assert boundary.checkout.parent.is_dir()
    assert (boundary.sibling / "canary").read_text() == "sibling"
    assert (boundary.outside / "canary").read_text() == "outside"


@pytest.mark.parametrize("defect", ["fields", "fds", "identity", "issue", "attempt", "path_type", "nul",
    "outside", "relative", "noncanonical", "parent", "nested", "repository", "dotdot", "sibling"])
def test_attempt_delete_refuses_invalid_contract_and_scope(attempt_deletion, defect):
    boundary = attempt_deletion
    request = dict(boundary.request)
    fds = []
    outside_attempt = boundary.outside / "repo" / "41-2"
    outside_attempt.mkdir(parents=True)
    outside_attempt.chmod(0o2770)
    outside_attempt.parent.chmod(0o750)
    boundary.outside.chmod(0o750)
    if defect == "repository":
        invalid = boundary.root / "bad repo" / "41-2"
        invalid.mkdir(parents=True)
        invalid.parent.chmod(0o750)
        invalid.chmod(0o2770)
    if defect == "dotdot":
        (boundary.root.parent / "41-2").mkdir(mode=0o2770)
        (boundary.root.parent / "41-2").chmod(0o2770)
    if defect == "fields":
        request["extra"] = True
    elif defect == "fds":
        fds = [1]
    elif defect == "identity":
        request["executor_identity"] = "old-executor"
    elif defect in {"issue", "attempt"}:
        request[defect] = 0
    else:
        request["path"] = {
            "path_type": None, "nul": "\x00", "outside": str(outside_attempt),
            "relative": "repo/41-2", "noncanonical": str(boundary.checkout) + "/",
            "parent": str(boundary.checkout.parent), "nested": str(boundary.checkout / "nested"),
            "repository": str(boundary.root / "bad repo" / "41-2"),
            "dotdot": str(boundary.root / ".." / "41-2"), "sibling": str(boundary.sibling),
        }[defect]
    reason = ("exact contract" if defect in {"fields", "fds"} else
              "stale root executor" if defect == "identity" else
              "positive integer" if defect in {"issue", "attempt"} else
              "path is invalid" if defect in {"path_type", "nul"} else
              "outside the Worklink root" if defect in {"outside", "relative"} else
              "shape is invalid")
    with pytest.raises(RuntimeError, match=reason):
        worker_exec._handle_delete_attempt(Mock(), request, fds)
    assert boundary.checkout.is_dir()
    assert outside_attempt.is_dir()
    assert (boundary.sibling / "canary").read_text() == "sibling"
    assert (boundary.outside / "canary").read_text() == "outside"


@pytest.mark.parametrize("defect", ["symlink", "file", "owner", "group", "mode"])
def test_attempt_delete_refuses_invalid_checkout_metadata(attempt_deletion, monkeypatch, defect):
    boundary = attempt_deletion
    real_stat = os.stat
    if defect in {"symlink", "file"}:
        boundary.checkout.rmdir()
        if defect == "symlink":
            boundary.outside.chmod(0o2770)
            boundary.checkout.symlink_to(boundary.outside, target_is_directory=True)
        else:
            boundary.checkout.write_text("not a directory")
            boundary.checkout.chmod(0o2770)
    else:
        def observed(path, *args, **kwargs):
            info = real_stat(path, *args, **kwargs)
            if path == "41-2" and kwargs.get("dir_fd") is not None:
                change = {"owner": {"st_uid": boundary.identities.mimir_uid + 10},
                          "group": {"st_gid": boundary.identities.worklink_gid + 10},
                          "mode": {"st_mode": stat.S_IFDIR | 0o2777}}[defect]
                return stat_with(info, **change)
            return info
        monkeypatch.setattr(os, "stat", observed)
    with pytest.raises(RuntimeError, match="ownership or mode"):
        worker_exec._handle_delete_attempt(Mock(), boundary.request, [])
    assert (boundary.outside / "canary").read_text() == "outside"


@pytest.mark.parametrize("defect", ["owner", "world_write", "worker_group_write"])
@pytest.mark.parametrize("ancestor", ["repository", "root"])
def test_attempt_delete_refuses_worker_writable_ancestors(attempt_deletion, monkeypatch, defect, ancestor):
    boundary = attempt_deletion
    target = boundary.checkout.parent if ancestor == "repository" else boundary.root
    inode = target.stat().st_ino
    real_fstat = os.fstat
    def observed(fd):
        info = real_fstat(fd)
        if info.st_ino == inode:
            change = {"owner": {"st_uid": boundary.identities.worklink_uid},
                      "world_write": {"st_mode": stat.S_IFDIR | 0o702},
                      "worker_group_write": {"st_mode": stat.S_IFDIR | 0o770}}[defect]
            return stat_with(info, **change)
        return info
    monkeypatch.setattr(os, "fstat", observed)
    with pytest.raises(RuntimeError, match="ancestor is worker-writable"):
        worker_exec._handle_delete_attempt(Mock(), boundary.request, [])
    assert boundary.checkout.exists()


def test_attempt_delete_never_follows_ancestor_symlink(attempt_deletion):
    boundary = attempt_deletion
    parent = boundary.checkout.parent
    relocated = boundary.outside / "relocated"
    parent.rename(relocated)
    parent.symlink_to(relocated, target_is_directory=True)
    with pytest.raises(OSError):
        worker_exec._handle_delete_attempt(Mock(), boundary.request, [])
    assert (relocated / "41-2").is_dir()
    assert (relocated / "41-3" / "canary").read_text() == "sibling"


def test_attempt_delete_requires_symlink_safe_walker(attempt_deletion, monkeypatch):
    monkeypatch.setattr(shutil.rmtree, "avoids_symlink_attacks", False)
    with pytest.raises(RuntimeError, match="symlink-safe"):
        worker_exec._handle_delete_attempt(Mock(), attempt_deletion.request, [])
    assert attempt_deletion.checkout.is_dir()


@pytest.mark.parametrize(("defect", "message"), [
    ("ordinary_namespace", "requires a remediation allocation"),
    ("correlation", "attempt deletion shape is invalid"),
    ("stale_executor", "stale root executor"),
    ("outside", "outside the Worklink root"),
    ("ancestor_symlink", "Not a directory"),
    ("ancestor_writable", "unsafe or replaceable ancestor"),
    ("checkout_symlink", "Not a directory"),
    ("parent_replaced", "parent changed during retirement"),
    ("checkout_replaced", "identity, ownership or mode changed"),
    ("checkout_owner", "identity, ownership or mode changed"),
    ("checkout_group", "identity, ownership or mode changed"),
    ("checkout_mode", "identity, ownership or mode changed"),
    ("checkout_acl", "does not support extended access ACLs"),
    ("missing_fds", "requires the exact contract"),
    ("extra_field", "requires the exact contract"),
    ("no_safe_walker", "requires no-follow directory removal"),
])
def test_exact_pr_retire_refuses_unsafe_removal(attempt_deletion, monkeypatch, defect, message):
    from mimir_cultivate.worklink import checkout as checkout_module

    boundary = attempt_deletion
    monkeypatch.setattr(checkout_module, "get_identities", lambda: boundary.identities)
    boundary.root.parent.chmod(0o755)
    boundary.outside.chmod(0o755)
    namespace = boundary.checkout.parent
    if defect != "ordinary_namespace":
        renamed = namespace.with_name("pr-remediation-" + "a" * 64)
        namespace.rename(renamed)
        namespace = renamed
    checkout = namespace / boundary.checkout.name
    (checkout / "original").touch()
    parent_fd = os.open(namespace, os.O_RDONLY | os.O_DIRECTORY)
    checkout_fd = os.open(checkout, os.O_RDONLY | os.O_DIRECTORY)
    try:
        if defect in {"outside", "ancestor_symlink", "parent_replaced"}:
            moved = boundary.outside / namespace.name
            namespace.rename(moved)
            if defect == "outside":
                checkout = moved / checkout.name
            elif defect == "ancestor_symlink":
                namespace.symlink_to(moved, target_is_directory=True)
            else:
                namespace.mkdir(mode=0o750)
                (moved / checkout.name).rename(checkout)
        elif defect in {"checkout_replaced", "checkout_symlink"}:
            moved = boundary.outside / checkout.name
            checkout.rename(moved)
            if defect == "checkout_replaced":
                checkout.mkdir()
                checkout.chmod(0o2770)
                (checkout / "replacement").touch()
            else:
                checkout.symlink_to(moved, target_is_directory=True)
        elif defect == "no_safe_walker":
            monkeypatch.setattr(shutil.rmtree, "avoids_symlink_attacks", False)
        elif defect == "ancestor_writable":
            namespace.chmod(0o773)
        elif defect == "checkout_mode":
            checkout.chmod(0o2777)
        elif defect in {"checkout_owner", "checkout_group"}:
            original = checkout.stat()
            fstat = os.fstat

            def changed_identity(fd):
                observed = fstat(fd)
                if os.path.samestat(observed, original):
                    if defect == "checkout_owner":
                        return stat_with(observed, st_uid=boundary.identities.worklink_uid)
                    return stat_with(observed, st_gid=boundary.identities.worklink_gid + 1)
                return observed

            monkeypatch.setattr(os, "fstat", changed_identity)
        elif defect == "checkout_acl":
            original = checkout.stat()
            getxattr = os.getxattr

            def extended_acl(path, name):
                if os.path.samestat(os.stat(path), original) and name == "system.posix_acl_access":
                    return b"acl"
                return getxattr(path, name)

            monkeypatch.setattr(os, "getxattr", extended_acl)

        request = {**boundary.request, "path": str(checkout), "op": "retire_pr_checkout"}
        if defect == "correlation":
            request["attempt"] += 1
        elif defect == "stale_executor":
            request["executor_identity"] = "stale-executor"
        elif defect == "extra_field":
            request["unexpected"] = True
        fds = [] if defect == "missing_fds" else [parent_fd, checkout_fd]
        with pytest.raises((OSError, RuntimeError), match=message):
            worker_exec._handle_delete_attempt(Mock(), request, fds)
        assert os.listdir(checkout_fd) == ["original"]
        if defect == "checkout_replaced":
            assert (checkout / "replacement").exists()
        assert (boundary.outside / "canary").read_text() == "outside"
    finally:
        os.close(checkout_fd)
        os.close(parent_fd)


@pytest.mark.parametrize("hold", [
    "record", "record_symlink", "same_daemon", "record_without_generation", "unknown_daemon", "previous_daemon",
    "job_deadline", "record_without_deadline",
    "admission", "unreadable", "fresh", "lock_mode",
    "lock_owner", "lock_hardlink", "lock_fifo", "lock_replaced", "partial", "nonfinite_cutoff", "integer_cutoff", None,
])
def test_pr_checkout_prune_requires_session_absence_through_deletion(attempt_deletion, monkeypatch, hold):
    from mimir_cultivate.worklink import checkout as checkout_module, daemon_service

    boundary = attempt_deletion
    monkeypatch.setattr(checkout_module, "get_identities", lambda: boundary.identities)
    # The socket fixture stands in for the root executor. Make its test session
    # state controllable by the invoking UID, including on unprivileged CI.
    monkeypatch.setattr(worker_exec, "get_identities", lambda: SimpleNamespace(
        worklink_uid=os.geteuid(), worklink_gid=os.getegid(),
    ))
    namespace = boundary.root / checkout_module.pr_remediation_namespace("owner/repo", "order-1")
    boundary.checkout.parent.rename(namespace)
    path = namespace / boundary.checkout.name
    boundary.root.parent.chmod(0o755)
    boundary.outside.chmod(0o755)
    changed = path / "uncommitted"
    changed.write_bytes(b"local edit" * 1024)
    link = path / "external"
    link.symlink_to(boundary.outside, target_is_directory=True)
    expected_bytes = sum(p.lstat().st_blocks * 512 for p in (path, changed, link))
    expiry = time.time() - 60
    mtime = expiry + 10 if hold == "fresh" else expiry - 10
    os.utime(path, (mtime, mtime))
    if hold == "nonfinite_cutoff":
        expiry = float("inf")
    elif hold == "integer_cutoff":
        expiry = int(expiry)
    boundary.client.path_checkout = path

    daemon = boundary.root.parent / "daemon"
    sessions = daemon / "sessions"
    sessions.mkdir(mode=0o700, parents=True)
    monkeypatch.setattr(daemon_service, "RuntimePaths", lambda: SimpleNamespace(daemon=daemon))
    # Use a deployed controller record name, independent of the pruning code.
    key = hashlib.sha256(f"{path}:41:2".encode()).hexdigest()
    record = sessions / f"{key}.json"
    lock_file = sessions / f"{key}.lock"
    lock = None
    if hold == "record":
        record.write_text("unreleased session state can be unreadable")
    elif hold in {
        "same_daemon", "record_without_generation", "unknown_daemon", "previous_daemon",
        "job_deadline", "record_without_deadline",
    }:
        # The record outlives the daemon that ran the session on a persistent volume.
        ran = {"same_daemon": "current", "record_without_generation": None}.get(hold, "previous")
        deadline = {"job_deadline": 60, "record_without_deadline": None}.get(hold, -60)
        states = {record: {
            "version": 1, "launch_generation": ran,
            "deadline_at_ms": deadline and int((time.time() + deadline) * 1000),
        }}
        if hold != "unknown_daemon":
            states[daemon / "launch.json"] = {"version": 1, "launch_generation": "current"}
        daemon.chmod(0o700)
        for state_file, state in states.items():
            state_file.write_text(json.dumps(state))
            state_file.chmod(0o600)
    elif hold == "record_symlink":
        record.symlink_to(boundary.outside / "missing")
    elif hold == "admission":
        lock = os.open(lock_file, os.O_CREAT | os.O_RDWR, 0o600)
        fcntl.flock(lock, fcntl.LOCK_EX)
    elif hold == "unreadable":
        sessions.chmod(0o755)
    elif hold == "lock_fifo":
        os.mkfifo(lock_file, 0o600)
    elif hold and hold.startswith("lock_"):
        lock_file.touch(mode=0o600)
        if hold == "lock_mode":
            lock_file.chmod(0o644)
        elif hold == "lock_hardlink":
            os.link(lock_file, sessions / "second-lock-name")
        elif hold == "lock_owner":
            original = lock_file.stat()
            fstat = os.fstat

            def wrong_owner(fd):
                info = fstat(fd)
                return stat_with(info, st_uid=os.geteuid() + 1) if os.path.samestat(info, original) else info

            monkeypatch.setattr(os, "fstat", wrong_owner)
        elif hold == "lock_replaced":
            flock = fcntl.flock
            original = lock_file.stat()

            def replace_lock(fd, operation):
                flock(fd, operation)
                if os.path.samestat(os.fstat(fd), original):
                    lock_file.rename(sessions / "previous-lock")
                    lock_file.touch(mode=0o600)

            monkeypatch.setattr(fcntl, "flock", replace_lock)

    rmtree = checkout_module._pr_rmtree
    partial_failed = False

    def checked_rmtree(parent, name):
        nonlocal partial_failed
        if hold != "lock_replaced":
            with lock_file.open("rb") as stream:
                with pytest.raises(BlockingIOError):
                    fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if hold == "partial" and not partial_failed:
            changed.unlink()
            partial_failed = True
            raise PermissionError("checkout could not be fully removed")
        rmtree(parent, name)

    monkeypatch.setattr(checkout_module, "_pr_rmtree", checked_rmtree)
    parent = os.open(namespace, os.O_RDONLY | os.O_DIRECTORY)
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        if hold == "partial":
            with pytest.raises(RuntimeError, match="did not confirm"):
                boundary.client.prune_pr_checkout(parent, fd, cutoff=expiry)
            assert not changed.exists() and path.exists()
            assert boundary.client.prune_pr_checkout(parent, fd, cutoff=expiry) > 0
            assert not path.exists()
        elif hold in {None, "previous_daemon"}:
            assert boundary.client.prune_pr_checkout(parent, fd, cutoff=expiry) == expected_bytes
            assert not path.exists()
        else:
            with pytest.raises(RuntimeError, match="did not confirm"):
                boundary.client.prune_pr_checkout(parent, fd, cutoff=expiry)
            assert changed.exists()
        assert (boundary.outside / "canary").read_text() == "outside"
    finally:
        if lock is not None:
            os.close(lock)
        os.close(fd)
        os.close(parent)


@pytest.mark.parametrize("changes", [
    {"path": "/different-checkout"}, {"status": "skipped"}, {"freed_bytes": True}, {"freed_bytes": -1},
])
def test_pr_checkout_prune_requires_confirmed_deletion(attempt_deletion, monkeypatch, changes):
    client = attempt_deletion.client
    response = {"status": "deleted", "path": str(client.path_checkout), "freed_bytes": 4096, **changes}
    monkeypatch.setattr(client, "_delete_attempt", lambda *_a, **_kw: response)
    with pytest.raises(RuntimeError, match="did not confirm"):
        client.prune_pr_checkout(1, 2, cutoff=1.0)


@pytest.mark.parametrize("response", [{"status": "deleted", "path": "/sibling"},
    {"status": "ok"}, {"error": "deletion denied"}, None])
def test_attempt_delete_client_requires_exact_success(attempt_deletion, monkeypatch, response):
    channel = Mock()
    channel.recv.return_value = json.dumps(response).encode()
    monkeypatch.setattr(attempt_deletion.client, "_connect", lambda timeout: channel)
    with pytest.raises(RuntimeError, match="attempt deletion failed"):
        attempt_deletion.client.delete_attempt()
    channel.close.assert_called_once()
    assert json.loads(channel.send.call_args.args[0]) == attempt_deletion.request
    assert attempt_deletion.checkout.is_dir()


@pytest.mark.asyncio
async def test_session_rpc_carries_checkout_fd_and_bound_handle(tmp_path, monkeypatch):
    from mimir_cultivate.worklink.backends.base import LaunchHandle

    checkout = _issued(tmp_path)
    packets = []

    class Channel:
        def sendmsg(self, buffers, ancillary):
            request = json.loads(buffers[0])
            packets.append(request)
            fd = ancillary[0][2][0]
            assert os.fstat(fd).st_ino == checkout.stat().st_ino

        def recv(self, size):
            return b'{"opencode_session_id":"ses_owned","execution_state":"started","cancellation_state":"none","error_detail":null}'

        def close(self):
            pass

    with _authorization(checkout) as authorization:
        client = WorkerClient(authorization)
        monkeypatch.setattr(client, "_connect", lambda *args: Channel())
        handle = LaunchHandle("opencode_daemon", "ses_owned", opencode_session_id="ses_owned", launch_generation="generation")
        outcome = await client.session_observe(handle)
    assert outcome.execution_state == "started"
    assert packets == [{
        "version": 1, "op": "session_observe", "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
        "issue": 41, "attempt": 2, "device": checkout.stat().st_dev, "inode": checkout.stat().st_ino,
        "path": str(checkout), "generation": "generation", "opencode_session_id": "ses_owned",
        "stdout_limit": 64 * 1024 * 1024,
    }]


@pytest.fixture(params=[
    pytest.param(({}, None), id="unset"),
    pytest.param(({"MIMIR_HEAVY_LOCK_FILE": ""}, None), id="empty"),
    pytest.param(({"MIMIR_HEAVY_LOCK_TIMEOUT": "bad", "MIMIR_HEAVY_TIER": "bad"}, None),
                 id="options-without-lock"),
    pytest.param(({"MIMIR_HEAVY_LOCK_FILE": "/locks/heavy.lock"}, None), id="lock-only"),
    pytest.param(({"MIMIR_HEAVY_LOCK_FILE": "/locks/heavy.lock",
                   "MIMIR_HEAVY_LOCK_TIMEOUT": "00060", "MIMIR_HEAVY_TIER": "medium"}, None),
                 id="full-medium"),
    pytest.param(({"MIMIR_HEAVY_LOCK_FILE": "/locks/heavy.lock", "MIMIR_HEAVY_TIER": "large"}, None),
                 id="large"),
    *[
        pytest.param(({"MIMIR_HEAVY_LOCK_FILE": value}, "MIMIR_HEAVY_LOCK_FILE"), id=name)
        for name, value in (
            ("relative", "heavy.lock"), ("unnormalized", "/locks/../heavy.lock"),
            ("controller-home", "/home/mimir"), ("controller-child", "/home/mimir/heavy.lock"),
        )
    ],
    *[
        pytest.param(({"MIMIR_HEAVY_LOCK_FILE": "/locks/heavy.lock", name: value}, name), id=label)
        for label, name, value in (
            ("timeout-syntax", "MIMIR_HEAVY_LOCK_TIMEOUT", "60.0"),
            ("timeout-range", "MIMIR_HEAVY_LOCK_TIMEOUT", "59"),
            ("timeout-length", "MIMIR_HEAVY_LOCK_TIMEOUT", "100000"),
            ("tier", "MIMIR_HEAVY_TIER", "small"),
        )
    ],
])
def session_lease(request, monkeypatch):
    for name in tuple(os.environ):
        if name.startswith("MIMIR_HEAVY_"):
            monkeypatch.delenv(name)
    lease, invalid = request.param
    for name, value in lease.items():
        monkeypatch.setenv(name, value)
    # Neither lease-bypass hints nor unrelated ambient values may cross exec.
    monkeypatch.setenv("MIMIR_HEAVY_LOCK_HELD", "1")
    monkeypatch.setenv("MIMIR_HEAVY_UNKNOWN", "not-allowlisted")
    monkeypatch.setenv("MIMIR_API_KEY", "fixture-controller-secret")
    monkeypatch.setenv("UNRELATED_CONTROLLER_SETTING", "private")
    return (lease if lease.get("MIMIR_HEAVY_LOCK_FILE") else {}), invalid


@pytest.mark.parametrize("retry_settings", [
    pytest.param(None, id="cargo-defaults"),
    pytest.param({"CARGO_NET_RETRY": "7", "CARGO_HTTP_TIMEOUT": "20"}, id="cargo-operator"),
])
def test_session_executor_clean_exec_uses_only_launch_snapshot(
    tmp_path, monkeypatch, session_lease, retry_settings,
):
    from mimir_cultivate.worklink import daemon_service

    # Pin the allowlisted retry inputs independently of the host environment.
    # Keep the exact environment assertion below: unrelated ambient settings
    # and credentials must still be excluded from the helper's clean exec.
    for name in ("CARGO_NET_RETRY", "CARGO_HTTP_TIMEOUT"):
        monkeypatch.delenv(name, raising=False)
    if retry_settings is not None:
        for name, value in retry_settings.items():
            monkeypatch.setenv(name, value)
    expected_retries = (
        {"CARGO_NET_RETRY": "5", "CARGO_HTTP_TIMEOUT": "30"}
        if retry_settings is None else retry_settings
    )

    checkout = tmp_path / "checkout"
    checkout.mkdir()
    fd = os.open(checkout, os.O_RDONLY | os.O_DIRECTORY)
    generation = str(uuid.uuid4())
    token = "fixture-" + "launch-token"
    monkeypatch.setenv("OPENAI_API_KEY", "fixture-" + "provider-secret")
    monkeypatch.setenv("GH_TOKEN", "fixture-" + "ambient-token")
    monkeypatch.setattr(worker_exec, "_validate_checkout", Mock())
    normalize = Mock()
    monkeypatch.setattr(worker_exec, "_normalize_checkout_fd", normalize)
    monkeypatch.setattr(daemon_service, "read_json", lambda *args, **kwargs: {
        "version": 1, "launch_generation": generation, "bot_token": token, "publishing_identity": None,
    })
    run = Mock(return_value=SimpleNamespace(returncode=0, stdout=b'{"opencode_session_id":"ses_owned"}'))
    monkeypatch.setattr(worker_exec.subprocess, "run", run)
    connection = Mock()
    request = {"version": 1, "executor_identity": EXECUTOR_PROTOCOL_IDENTITY, "op": "session_create",
               "issue": 41, "attempt": 2, "device": checkout.stat().st_dev, "inode": checkout.stat().st_ino,
               "path": str(checkout), "generation": generation, "request": {}, "timeout_s": 60,
               "pass_env": {}, "git_settings": []}
    lease, invalid = session_lease
    try:
        if invalid:
            with pytest.raises(ValueError, match=invalid):
                worker_exec._handle_session(connection, request, [fd])
        else:
            worker_exec._handle_session(connection, request, [fd])
    finally:
        os.close(fd)
    if invalid:
        run.assert_not_called()
        connection.send.assert_not_called()
        return
    assert run.call_args.args[0] == [daemon_service.UID_HELPER, "worklink", daemon_service.PYTHON,
                                     "-I", "-m", "mimir_cultivate.worklink.daemon_sessions"]
    assert run.call_args.kwargs["env"] == {
        "PATH": "/usr/local/bin:/usr/bin:/bin", "LANG": "C.UTF-8", "GH_TOKEN": token, "GITHUB_TOKEN": token,
        **lease,
        **expected_retries,
    }
    assert json.loads(run.call_args.kwargs["input"]) == request
    assert run.call_args.kwargs["cwd"] == "/"
    assert "preexec_fn" not in run.call_args.kwargs
    assert run.call_args.kwargs["stderr"] is subprocess.DEVNULL
    normalize.assert_called_once_with(fd, owner_uid=identities.get_identities().worklink_uid,
                                      group_gid=identities.get_identities().worklink_gid)


@pytest.mark.parametrize("operation", ["session_create", "session_observe", "session_cancel", "session_release"])
def test_session_executor_rejects_open_contract(operation):
    with pytest.raises(RuntimeError, match="exact contract"):
        worker_exec._handle_session(Mock(), {"op": operation, "url": "http://foreign"}, [])


@pytest.fixture
async def session_boundary(tmp_path, monkeypatch):
    """Real executor, native-helper shim, controller, HTTP and capability FDs.

    Both fixture accounts map to this unprivileged test account. Only native
    identity/peer setup is substituted: checkout validation, normalization,
    private records, HTTP, output sinks and execution are production code.
    """
    from concurrent.futures import ThreadPoolExecutor
    from mimir_cultivate.worklink import daemon_service
    from tests.worklink_daemon_fixtures import FakeOpenCodeDaemon

    uid, gid = os.geteuid(), os.getegid()
    ids = identities.WorklinkIdentities(uid, uid, gid)
    monkeypatch.setattr(worker_exec, "get_identities", lambda: ids)
    monkeypatch.setattr(identities, "get_identities", lambda: ids)
    checkout = _issued(tmp_path)
    checkout.parent.chmod(0o700)
    checkout.chmod(0o2770)
    (checkout / "marker").write_text("ordinary command on issued checkout")
    (checkout / "marker").chmod(0o600)
    monkeypatch.setattr(worker_exec, "ENABLED_CHECKOUT_ROOT", tmp_path / "checkouts")
    homes = tmp_path / "homes"
    homes.mkdir()
    monkeypatch.setattr(worker_exec, "HOME_ROOT", homes)
    def native_identity(fd):
        os.setsid()
        os.fchdir(fd)
    monkeypatch.setattr(worker_exec, "_drop_worker", native_identity)
    root, run = tmp_path / "daemon", tmp_path / "run"
    for path in (root, root / "sessions", root / "tmp", run, run / "agent"):
        path.mkdir(mode=0o700)
    generation = str(uuid.uuid4())
    paths = daemon_service.RuntimePaths(daemon=root, run=run)
    for path, value in ((paths.snapshot, {"version": 1, "launch_generation": generation,
                                        "bot_token": None, "publishing_identity": None}),
                        (root / "launch.json", {"version": 1, "launch_generation": generation, "telemetry_state": "off"})):
        path.write_text(json.dumps(value))
        path.chmod(0o600)
    monkeypatch.setattr(daemon_service, "RuntimePaths", lambda: paths)
    async with FakeOpenCodeDaemon() as daemon:
        paths.api.write_text(json.dumps({"version": 1, "url": daemon.base_url,
                                         "username": daemon.username, "password": daemon.password}))
        paths.api.chmod(0o600)
        shim = tmp_path / "native-helper"
        shim.write_text(f'''#!{sys.executable}
import os
from pathlib import Path
from mimir_cultivate.worklink import daemon_config, daemon_health, daemon_service, daemon_sessions, identities
paths = daemon_service.RuntimePaths(daemon=Path({str(root)!r}), run=Path({str(run)!r}))
daemon_service.RuntimePaths = lambda: paths
daemon_config.DAEMON_ROOT = {str(root)!r}
daemon_health.DAEMON_URL = {daemon.base_url!r}
ids = identities.WorklinkIdentities(os.geteuid(), os.geteuid(), os.getegid())
identities.get_identities = lambda: ids
def fixture_identity(value):
    assert os.geteuid() == value.worklink_uid and os.getegid() == value.worklink_gid
identities.assert_worklink_identity = fixture_identity
fault = paths.daemon / "create-timeout"
if fault.exists():
    import asyncio
    from mimir_cultivate.worklink import jobs
    from mimir_cultivate.worklink.daemon_client import DaemonClientError
    async def stall_job_start(*args, **kwargs):
        mode = fault.read_text()
        if mode == "no-jobs":
            return {{}}
        if mode == "job-readiness":
            raise jobs.JobServiceReadyTimeout("session job service readiness timed out after 60.0s; stderr: fixture startup")
        if mode == "in-process":
            raise TimeoutError("job service startup timed out")
        if mode == "http-timeout":
            raise DaemonClientError("transport failure", transport_type="SocketTimeoutError", transport_timeout=True)
        print("checkpoint persisted", flush=True)
        await asyncio.Future()
    jobs.start_service = stall_job_start
raise SystemExit(daemon_sessions.main())
''')
        shim.chmod(0o700)
        monkeypatch.setattr(daemon_service, "UID_HELPER", str(shim))
        monkeypatch.setattr(daemon_service, "PYTHON", sys.executable)
        pending = []
        with ThreadPoolExecutor(max_workers=4) as pool, _authorization(checkout) as authorization:
            client = WorkerClient(authorization)
            def native_peer(*args):
                local, remote = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
                local.settimeout(35)
                pending.append(pool.submit(worker_exec.handle_connection, remote))
                return local
            monkeypatch.setattr(client, "_connect", native_peer)
            yield SimpleNamespace(client=client, checkout=checkout, generation=generation, daemon=daemon,
                                  records=root / "sessions", identities=ids, connect=native_peer)
            for future in pending:
                await asyncio.to_thread(future.result, 35)


async def _boundary_create(boundary):
    from dataclasses import asdict
    from mimir_cultivate.worklink.backends.base import LaunchHandle, SessionRequest

    response = await boundary.client._session_rpc("session_create", {
        "generation": boundary.generation, "request": asdict(SessionRequest(
            "leaf", {"providerID": "openai", "id": "synthetic"}, "fixture prompt", ("git *", "pytest *"))),
        "timeout_s": 60, "pass_env": {}, "git_settings": [],
    })
    sid = response["opencode_session_id"]
    return LaunchHandle("opencode_daemon", sid, opencode_session_id=sid, launch_generation=boundary.generation)


@pytest.mark.parametrize("failure", [
    "process-killed", "in-process", "http-timeout", "job-readiness", "after-dispatch", "lost-response",
    "invalid-recovery", "invalid-absence",
])
async def test_session_create_timeout_after_checkpoint_never_enters_wait(session_boundary, monkeypatch, failure):
    import select
    from unittest.mock import AsyncMock

    from mimir_cultivate.worklink import daemon_gate
    from mimir_cultivate.worklink.backends.base import SessionAdmissionError, SessionNotAdmittedError, SessionRequest
    from mimir_cultivate.worklink.compute import OpenCodeDaemonComputeBackend, WorkSpec

    boundary = session_boundary
    monkeypatch.setattr(daemon_gate, "prepare_daemon_health",
                        lambda env: {"ok": True, "launch_generation": boundary.generation})
    invalid_recovery = failure in {"invalid-recovery", "invalid-absence"}
    modes = {"after-dispatch": "no-jobs", "invalid-recovery": "in-process",
             "invalid-absence": "in-process", "lost-response": "in-process"}
    (boundary.records.parent / "create-timeout").write_text(modes.get(failure, failure))
    loop = asyncio.get_running_loop()

    async def finish(sid):
        boundary.daemon.finish(sid)

    real_run = subprocess.run
    operations = []

    def run(argv, **kwargs):
        packet = json.loads(kwargs["input"])
        operation = packet["op"]
        operations.append((operation, packet.get("opencode_session_id")))
        if invalid_recovery and operation == "session_observe":
            process = real_run(argv, **kwargs)
            response = json.loads(process.stdout)
            if failure == "invalid-absence":
                response["admission_state"] = "absent"
            del response["retained_admission_state"]
            return subprocess.CompletedProcess(argv, 0, stdout=json.dumps(response).encode())
        if operation != "session_create" or invalid_recovery or failure in {"in-process", "http-timeout", "job-readiness"}:
            return real_run(argv, **kwargs)
        if failure == "after-dispatch":
            process = real_run(argv, **kwargs)
            sid = json.loads(process.stdout)["opencode_session_id"]
            asyncio.run_coroutine_threadsafe(finish(sid), loop).result(timeout=10)
            raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
        if failure == "lost-response":
            process = real_run(argv, **kwargs)
            assert json.loads(process.stdout) == {"session_timeout": "create"}
            return subprocess.CompletedProcess(argv, 1, stdout=b"")
        launch = {name: kwargs[name] for name in ("env", "cwd", "stdout", "stderr", "pass_fds")}
        with subprocess.Popen(argv, stdin=subprocess.PIPE, **launch) as process:
            try:
                process.stdin.write(kwargs["input"])
                process.stdin.close()
                assert select.select([process.stdout], [], [], SUBPROCESS_HANG_GUARD_SECONDS)[0]
                assert process.stdout.readline() == b"checkpoint persisted\n"
                path, = boundary.records.glob("*.json")
                record = json.loads(path.read_text())
                assert (record["admission_state"], record["input_id"]) == ("created", None)
            finally:
                if process.poll() is None:
                    process.kill()
                process.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS)
            raise subprocess.TimeoutExpired(argv, kwargs["timeout"])

    monkeypatch.setattr(worker_exec.subprocess, "run", run)
    backend = OpenCodeDaemonComputeBackend(client=boundary.client)
    wait = AsyncMock(side_effect=AssertionError("never enter the build wait loop"))
    monkeypatch.setattr(backend, "wait", wait)
    spec = WorkSpec(41, 2, "", "main", "issue/41", "build", None, "", "opencode", 600,
                    local_checkout=boundary.checkout, session_request=SessionRequest(
                        "leaf", {"providerID": "openai", "id": "fixture"}, "build", ("git *",)))
    expected = SessionAdmissionError if invalid_recovery or failure == "after-dispatch" else SessionNotAdmittedError
    with pytest.raises(expected) as raised:
        await backend.wait(await backend.launch(spec), spec.timeout_s)
    wait.assert_not_called()
    if failure != "lost-response":
        assert "timed out" in str(raised.value)
    if failure == "job-readiness":
        assert "readiness timed out after 60.0s; stderr: fixture startup" in str(raised.value)
    assert operations[:2] == [("session_create", None), ("session_observe", None)]
    if invalid_recovery:
        assert raised.value.uncertain and not raised.value.quiescent and raised.value.handle is None
        assert len(operations) == 2
        monkeypatch.setattr(worker_exec.subprocess, "run", real_run)
        handle = await boundary.client.session_recover_admission(boundary.generation)
        await backend.cancel(handle)
        await backend.cleanup(handle)
    else:
        assert isinstance(raised.value, SessionNotAdmittedError) is (failure != "after-dispatch")
        assert raised.value.quiescent
        sid = raised.value.handle.identifier
        assert operations[2:] == [("session_cancel", sid), ("session_release", sid)]
        retired, = boundary.records.glob("*.retired.json")
        record = json.loads(retired.read_text())
        assert record["admission_state"] == ("admitted" if failure == "after-dispatch" else "created")
        assert record["cancellation_state"] == "verified"
    assert sum(route.endswith("/prompt") for _, route, _, _ in boundary.daemon.requests) == (
        1 if failure == "after-dispatch" else 0)


@pytest.mark.parametrize("scenario", [
    "transient", "exhausted", "transport-lost", "missing", "mismatch", "reply-mismatch",
    "invalid", "invalid-timeout", "wrong-operation-timeout", "invalid-transport", "invalid-admission",
    "malformed-error", "invalid-error-fields", "extra-field",
])
async def test_session_observe_retries_only_helper_timeouts(session_boundary, monkeypatch, scenario):
    from mimir_cultivate.worklink import compute
    from mimir_cultivate.worklink.daemon_config import SESSION_HELPER_TIMEOUT_S

    boundary = session_boundary
    handle = compute.LaunchHandle("opencode_daemon", "ses_owned", opencode_session_id="ses_owned",
                                  launch_generation=boundary.generation)
    observed = []
    cancellations = []
    success = {"opencode_session_id": handle.identifier, "execution_state": "succeeded", "cancellation_state": "none"}
    first_response = {
        "transport-lost": {"transport_lost": True},
        "reply-mismatch": {**success, "opencode_session_id": "ses_foreign"},
        "invalid": {"opencode_session_id": handle.identifier, "cancellation_state": "none"},
        "invalid-timeout": {"session_timeout": "helper", "extra": True},
        "wrong-operation-timeout": {"session_timeout": "create"},
        "invalid-transport": {"transport_lost": 1},
        "invalid-admission": {**success, "execution_state": "not_admitted",
                              "error_detail": {"type": "backend_error", "message": "fixture error"}},
        "malformed-error": {**success, "error_detail": []},
        "invalid-error-fields": {**success, "error_detail": {"type": 1, "message": "fixture error"}},
        "extra-field": {**success, "transport_lost": True},
    }

    def run(argv, **kwargs):
        packet = json.loads(kwargs["input"])
        if packet["op"] == "session_cancel":
            cancellations.append(packet["opencode_session_id"])
            return subprocess.CompletedProcess(argv, 0, stdout=b'{"cancellation_state":"verified"}')
        assert packet["op"] == "session_observe"
        observed.append(kwargs["timeout"])
        timeout_count = {"exhausted": 3, "transient": 1}.get(scenario, 0)
        if len(observed) <= timeout_count:
            raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
        if len(observed) == 1 and scenario in {"missing", "mismatch"}:
            error_type = "FileNotFoundError" if scenario == "missing" else "ValueError"
            return subprocess.CompletedProcess(argv, 1, stdout=json.dumps({"failure": {"class": error_type}}).encode())
        reply = first_response.get(scenario, success) if len(observed) == 1 else success
        return subprocess.CompletedProcess(argv, 0, stdout=json.dumps(reply).encode())

    delays = []

    async def backoff(seconds):
        delays.append(seconds)

    monkeypatch.setattr(worker_exec.subprocess, "run", run)
    monkeypatch.setattr(compute, "asyncio", SimpleNamespace(
        get_running_loop=asyncio.get_running_loop, timeout=asyncio.timeout, sleep=backoff))
    backend = compute.OpenCodeDaemonComputeBackend(client=boundary.client)
    result = await backend.wait(handle, 30)
    if scenario in {"transient", "transport-lost"}:
        assert result.exit_code == 0
        assert result.session_outcome.execution_state == "succeeded"
        assert delays == ([1] if scenario == "transient" else [0.1])
        assert observed == [SESSION_HELPER_TIMEOUT_S] * 2
    elif scenario == "exhausted":
        assert result.exit_code == 1
        assert result.session_error.type == "session_observe_helper_timeout"
        assert "helper timed out under load; observation retries exhausted" in result.session_error.message
        assert delays == [1, 2]
        assert observed == [SESSION_HELPER_TIMEOUT_S] * 3
    else:
        assert result.exit_code == 1
        assert not result.timed_out
        assert result.session_outcome.execution_state == "incomplete"
        assert result.session_error.type == "backend_error"
        assert observed == [SESSION_HELPER_TIMEOUT_S]
        assert delays == []
    assert cancellations == ([] if result.exit_code == 0 else [handle.identifier])


async def test_session_executor_lease_reaches_builder_environment(session_boundary, session_lease):
    """Cross worker_exec -> clean helper subprocess -> daemon environment RPC."""
    boundary = session_boundary
    lease, invalid = session_lease
    if invalid:
        with pytest.raises(RuntimeError, match=invalid):
            await _boundary_create(boundary)
        assert not boundary.daemon.sessions
        assert not list(boundary.records.iterdir())
        return

    handle = await _boundary_create(boundary)
    try:
        environment = boundary.daemon.sessions[handle.identifier].environment
        assert {key: value for key, value in environment.items() if key.startswith("MIMIR_HEAVY_")} == lease
        for name in ("MIMIR_API_KEY", "UNRELATED_CONTROLLER_SETTING"):
            assert name not in environment
    finally:
        await boundary.client.session_cancel(handle)
        await boundary.client.session_release(handle)


async def test_spawn_factory_crosses_executor_and_retires_before_checkout_cleanup(
    session_boundary, tmp_path, monkeypatch,
):
    from mimir_cultivate import contained_checkout
    from mimir_cultivate.worklink import checkout as checkout_module
    from tests.test_contained_checkout import _repo
    from mimir_cultivate.worklink.backends.base import SessionRequest
    from dataclasses import asdict

    boundary = session_boundary
    monkeypatch.setattr(contained_checkout, "get_identities", lambda: boundary.identities)
    root = tmp_path / "opencode-checkouts"
    root.mkdir(mode=0o771)
    monkeypatch.setattr(contained_checkout, "OPENCODE_CHECKOUT_ROOT", root)
    monkeypatch.setattr(checkout_module, "_OPENCODE_CHECKOUT_ROOT", root)
    monkeypatch.setattr(worker_exec, "OPENCODE_CHECKOUT_ROOT", root)
    source = _repo(tmp_path)
    issued = contained_checkout.create_opencode_checkout(source, default_cwd=source)
    try:
        scope, attempt = issued.path.parent.parent, issued.path.parent
        assert stat.S_IMODE(scope.stat().st_mode) == 0o710
        assert scope.stat().st_gid == boundary.identities.worklink_gid
        assert stat.S_IMODE(attempt.stat().st_mode) == 0o700
        client = WorkerClient(issued.capability)
        monkeypatch.setattr(client, "_connect", boundary.connect)
        response = await client._session_rpc("session_create", {
            "generation": boundary.generation, "request": asdict(SessionRequest(
                "spawn", {"providerID": "proof", "id": "model"}, "build")),
            "timeout_s": 30, "pass_env": {}, "git_settings": [],
        })
        handle = client._admission_handle(response, boundary.generation)
        assert stat.S_IMODE(attempt.stat().st_mode) == 0o710
        create = next(body for method, path, _, body in boundary.daemon.requests
                      if method == "POST" and path == "/api/session")
        assert create["location"] == {"directory": str(issued.path)}
        boundary.daemon.finish(handle.identifier)
        assert (await client.session_observe(handle)).execution_state == "succeeded"
        await client.session_cancel(handle)
        await client.session_release(handle)
    finally:
        issued.close()
    assert not scope.exists()


async def test_epic_operator_checkout_lifecycle_refuses_unrecorded_locations(session_boundary, monkeypatch, request):
    import tempfile
    from dataclasses import replace
    from mimir_cultivate.worklink import daemon_health, daemon_service
    from mimir_cultivate.worklink.backends.base import WorkOrder
    from mimir_cultivate.worklink.backends.feature_factory import FeatureFactoryBackend
    from mimir_cultivate.worklink.compute import OpenCodeDaemonComputeBackend
    from mimir_cultivate.worklink.session_diagnostics import SessionOperationError

    boundary = session_boundary
    daemon_service.RuntimePaths().snapshot.write_text(json.dumps({
        "version": 1, "launch_generation": boundary.generation,
        "bot_token": "generation-bot-token", "publishing_identity": "generation-bot",
    }))
    monkeypatch.setenv("GH_TOKEN", "wrong-ambient-token")
    monkeypatch.setenv("FACTORY_PUBLISHING_IDENTITY", "wrong-ambient-identity")
    errors = []
    active_operations = {}
    trace_lock = threading.Lock()
    operation = worker_exec._handle_session

    def observed(connection, payload, fds):
        operation_key = threading.get_ident()
        call = (payload["op"], payload["path"])
        with trace_lock:
            active_operations[operation_key] = call
        try:
            return operation(connection, payload, fds)
        except Exception as exc:
            with trace_lock:
                errors.append((*call, str(exc)))
            raise
        finally:
            with trace_lock:
                del active_operations[operation_key]

    def lifecycle_diagnostics():
        with trace_lock:
            running = sorted(active_operations.values())
            executor_errors = list(errors)
        records = {}
        for path in boundary.records.glob("*.json"):
            try:
                record = json.loads(path.read_text())
                records[str(path)] = {key: record.get(key) for key in (
                    "execution_state", "cancellation_state", "deadline_at_ms", "cleanup_processes", "cleanup_error",
                )}
            except (OSError, ValueError) as exc:
                records[str(path)] = str(exc)
        sessions = {
            sid: {"active": state.active, "outcome": state.info.get("outcome"),
                  "inbox": [item["id"] for item in state.inbox]}
            for sid, state in boundary.daemon.sessions.items()
        }
        shells = [sid for sid, shell in boundary.daemon.shells.items() if shell["status"] == "running"]
        return (f"controller evidence at {boundary.records}: {records}; "
                f"daemon sessions={sessions}, running shells={shells}; "
                f"executor operations still running={running}, errors={executor_errors}")

    monkeypatch.setattr(worker_exec, "_handle_session", observed)
    temporary = tempfile.TemporaryDirectory(prefix="epic-executor-", dir="/tmp")
    request.addfinalizer(temporary.cleanup)
    root = Path(temporary.name) / "factory-checkouts"
    outer = root / "repo/41-2/checkout"
    sandbox = outer / ".factory-sandboxes/chainlink-41"
    sandbox.mkdir(parents=True)
    root.chmod(0o750)
    (root / "repo").chmod(0o750)
    outer.chmod(0o2770)
    outer.parent.chmod(0o2700)
    monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(root))
    monkeypatch.setattr(daemon_health, "daemon_health", lambda env: {"ok": True, "launch_generation": boundary.generation})
    client = WorkerClient.for_path_checkout(outer, issue_id=41, attempt=2, run_uid=boundary.identities.worklink_uid)
    monkeypatch.setattr(client, "_connect", boundary.connect)
    # Launch, the three denied RPCs, and final observation start fresh helpers.
    # This is a hang guard; keep main's 180-second floor for their shared budget.
    session_budget_s = max(180, SUBPROCESS_HANG_GUARD_SECONDS)
    spec = FeatureFactoryBackend().work_spec(WorkOrder(41, outer, "ignored", None, session_budget_s,
        {"MIMIR_MODEL_SPEC": "codex-plus:gpt-test#high", "MIMIR_WORK_ITEM_JSON":
         json.dumps({"run_id": "chainlink-41", "title": "epic", "body": "build"})}),
        attempt=2, repo_url="repo", base_ref="main", branch="feature/chainlink-41", test_command="pytest")
    settings = (("credential.helper", ""), ("credential.helper", "!fixture-helper"),
                ("user.name", "Fixture Bot"), ("user.email", "fixture@example.invalid"))
    spec = replace(spec, factory_credential_settings=settings)
    backend = OpenCodeDaemonComputeBackend(client=client)
    try:
        handle = await backend.launch(spec)
    except RuntimeError as exc:
        pytest.fail(f"synthetic executor refused epic: {exc}; {lifecycle_diagnostics()}")
    create = next(body for method, path, _, body in boundary.daemon.requests if method == "POST" and path == "/api/session")
    assert create["location"] == {"directory": str(outer)}
    assert create["model"] == {"providerID": "openai", "id": "gpt-test", "variant": "high"}
    assert create["permissions"] == [{"action": "external_directory", "resource": "*", "effect": "deny"},
        {"action": "question", "resource": "*", "effect": "deny"},
        *[{"action": "read", "resource": name, "effect": "deny"} for name in (".env", "**/.env", "**/.env.*")]]
    environment = boundary.daemon.sessions[handle.identifier].environment
    assert environment["GH_TOKEN"] == environment["GITHUB_TOKEN"] == "generation-bot-token"
    assert environment["FACTORY_PUBLISHING_IDENTITY"] == "generation-bot"
    assert environment["GIT_CONFIG_GLOBAL"] == "/dev/null"
    assert environment["GIT_CONFIG_NOSYSTEM"] == "1"
    assert [(environment[f"GIT_CONFIG_KEY_{i}"], environment[f"GIT_CONFIG_VALUE_{i}"])
            for i in range(int(environment["GIT_CONFIG_COUNT"]))] == [("safe.directory", str(outer)), *settings]
    assert next(body for _, path, _, body in boundary.daemon.requests if path.endswith("/command")) == {
        "name": "feature", "text": "--autonomous --max-retries 5 chainlink-41"}
    unrecorded = WorkerClient.for_path_checkout(sandbox, issue_id=41, attempt=2,
                                               run_uid=boundary.identities.worklink_uid)
    monkeypatch.setattr(unrecorded, "_connect", boundary.connect)
    # The sandbox exists, but it has no controller record for this handle.
    requests = len(boundary.daemon.requests)
    with pytest.raises(RuntimeError, match=r"^session executor operation failed: session operation failed \(FileNotFoundError\)"):
        await unrecorded.session_observe(handle)
    for unrecorded_operation in (unrecorded.session_cancel, unrecorded.session_release):
        with pytest.raises(SessionOperationError) as refusal:
            await unrecorded_operation(handle)
        assert refusal.value.operation == unrecorded_operation.__name__
        assert refusal.value.error_type == "FileNotFoundError"
        assert refusal.value.message
    assert len(boundary.daemon.requests) == requests
    boundary.daemon.finish(handle.identifier)
    result = await backend.wait(handle, spec.timeout_s)
    outcome = result.session_outcome
    assert outcome.execution_state == "succeeded", (
        f"epic {handle.identifier}: execution={outcome.execution_state}, cancellation={outcome.cancellation_state}, "
        f"timed_out={result.timed_out}, error={outcome.error}; {lifecycle_diagnostics()}"
    )
    assert result.handle.opencode_session_id == handle.identifier
    await backend.cancel(handle)
    await backend.cleanup(handle)
    _assert_session_retired(SimpleNamespace(checkout=outer, records=boundary.records,
                                          generation=boundary.generation), handle)
    assert stat.S_IMODE(outer.parent.stat().st_mode) == 0o2750


@pytest.mark.parametrize("relative", ["checkout/.factory-sandboxes/chainlink-41",
    "checkout/.factory-sandboxes/chainlink-42", "checkout/.factory-sandboxes/41", "arbitrary", ".", "../41-3/checkout"])
async def test_epic_creation_refuses_nested_sandbox_and_non_attempt_paths(session_boundary, tmp_path, monkeypatch, relative, request):
    import tempfile
    from dataclasses import asdict
    from mimir_cultivate.worklink.backends.base import SessionRequest

    # A valid factory boundary must not have pytest's worker-writable ancestors:
    # otherwise an ancestor refusal masks mutations of the attempt path check.
    temporary = tempfile.TemporaryDirectory(prefix="epic-refusals-", dir="/tmp")
    request.addfinalizer(temporary.cleanup)
    root = Path(temporary.name) / "factory-checkouts"
    path = root / "repo/41-2" / relative
    path.mkdir(parents=True)
    root.chmod(0o750)
    (root / "repo").chmod(0o750)
    path = path.resolve()
    outer = root / "repo/41-2/checkout"
    outer.mkdir(exist_ok=True)
    outer.chmod(0o2770)
    outer.parent.chmod(0o2700)
    if path != outer:
        path.chmod(0o2770)
    if relative == "../41-3/checkout":
        path.parent.chmod(0o2700)
    monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(root))
    client = WorkerClient.for_path_checkout(path, issue_id=41, attempt=2, run_uid=session_boundary.identities.worklink_uid)
    monkeypatch.setattr(client, "_connect", session_boundary.connect)
    with pytest.raises(RuntimeError, match="session executor"):
        await client._session_rpc("session_create", {"generation": session_boundary.generation,
            "request": asdict(SessionRequest("epic", {"providerID": "openai", "id": "test"},
                                             "--autonomous --max-retries 5 chainlink-41")),
            "timeout_s": 30, "pass_env": {}, "git_settings": []})
    assert not any(path == "/api/session" for _, path, _, _ in session_boundary.daemon.requests)


async def test_epic_creation_refuses_leaf_checkout_fd(session_boundary):
    from dataclasses import asdict
    from mimir_cultivate.worklink.backends.base import SessionRequest

    with pytest.raises(RuntimeError, match="session executor"):
        await session_boundary.client._session_rpc("session_create", {
            "generation": session_boundary.generation,
            "request": asdict(SessionRequest("epic", {"providerID": "openai", "id": "test"},
                                            "--autonomous --max-retries 5 chainlink-41")),
            "timeout_s": 30, "pass_env": {}, "git_settings": [],
        })
    assert not any(path == "/api/session" for _, path, _, _ in session_boundary.daemon.requests)


def _assert_session_retired(boundary, handle):
    witnesses = list(boundary.records.glob(f"*.{handle.opencode_session_id}.retired.json"))
    assert len(witnesses) == 1
    witness = witnesses[0]
    record = json.loads(witness.read_text())
    assert record["opencode_session_id"] == handle.opencode_session_id
    assert record["launch_generation"] == handle.launch_generation
    assert record["cancellation_state"] == "verified" and record["stop_requested"]
    assert record["checkout_path"] == str(boundary.checkout)
    assert stat.S_IMODE(witness.stat().st_mode) == 0o600
    assert all(path.name.endswith(".retired.json") for path in boundary.records.glob("*.json"))


async def _ordinary_boundary_command(boundary):
    from mimir.output_capture import open_output_pair

    stdout, stderr = open_output_pair(None, 1024, None, 1024)
    try:
        proc = await boundary.client.launch(local_checkout=boundary.checkout,
            argv=["/bin/sh", "-c", "cat marker"], env={"PATH": "/usr/bin:/bin"},
            identifier=str(uuid.uuid4()), timeout_s=5, stdout_sink=stdout, stderr_sink=stderr)
        assert await proc.wait() == 0
        assert stdout.read_bounded()[0] == b"ordinary command on issued checkout"
    finally:
        stdout.close()
        stderr.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("mutation", [None, "issue", "inode", "mode", "outside"])
async def test_path_addressed_leaf_session_uses_existing_checkout_guard(session_boundary, tmp_path, monkeypatch, mutation):
    boundary = session_boundary
    root = tmp_path / "leaf-root"
    checkout = root / "repository" / "2125-1"
    checkout.mkdir(parents=True)
    checkout.chmod(0o2770)
    monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(root))
    client = WorkerClient.for_path_checkout(checkout, issue_id=2125, attempt=1,
                                           run_uid=boundary.identities.worklink_uid)
    monkeypatch.setattr(client, "_connect", boundary.connect)
    leaf = SimpleNamespace(**{**vars(boundary), "client": client, "checkout": checkout})
    handle = await _boundary_create(leaf)
    assert stat.S_IMODE(checkout.stat().st_mode) == 0o2770
    assert checkout.stat().st_uid == boundary.identities.mimir_uid
    if mutation == "issue":
        client.issue_id = 2126
    elif mutation == "mode":
        checkout.chmod(0o2777)
    elif mutation == "outside":
        outside = tmp_path / "outside"
        outside.mkdir()
        client.path_checkout = outside
    if mutation:
        if mutation == "inode":
            with pytest.raises(RuntimeError):
                await client._session_rpc("session_observe", {
                    "generation": boundary.generation, "opencode_session_id": handle.identifier,
                    "inode": checkout.stat().st_ino + 1})
        else:
            with pytest.raises(RuntimeError):
                await client.session_observe(handle)
    else:
        boundary.daemon.finish(handle.identifier)
        assert (await client.session_observe(handle)).execution_state == "succeeded"
    client.issue_id, client.path_checkout = 2125, checkout
    checkout.chmod(0o2770)
    await client.session_cancel(handle)
    await client.session_release(handle)


@pytest.mark.asyncio
@pytest.mark.parametrize("verified", [True, False])
async def test_operator_stop_preserves_correlation_until_waiter_finalizes(session_boundary, tmp_path, monkeypatch, verified):
    from mimir_cultivate.worklink.control import stop_worklink
    from mimir_cultivate.worklink.run_state import WorklinkRunState, load_run_state, save_run_state
    from tests.worklink_daemon_fixtures import SyntheticFault

    boundary = session_boundary
    handle = await _boundary_create(boundary)
    home = tmp_path / "agent-home"
    home.mkdir()
    state = WorklinkRunState(41, 2, "opencode", "opencode_daemon", "opencode_daemon", handle.identifier,
                            "issue/41-a2", "main", "main", str(tmp_path), "offline", "uv run pytest",
                            "2026-11-12T00:00:00+00:00", checkout=str(boundary.checkout),
                            opencode_session_id=handle.identifier, launch_generation=boundary.generation)
    save_run_state(home, state)
    monkeypatch.setattr(WorkerClient, "for_path_checkout", classmethod(lambda cls, *args, **kwargs: boundary.client))
    from mimir_cultivate.worklink.compute import OpenCodeDaemonComputeBackend
    observed, resume = asyncio.Event(), asyncio.Event()
    original_observe = boundary.client.session_observe
    async def pause_after_first_observation(owned, **kwargs):
        outcome = await original_observe(owned, **kwargs)
        if not observed.is_set():
            observed.set()
            await resume.wait()
        return outcome
    monkeypatch.setattr(boundary.client, "session_observe", pause_after_first_observation)
    waiter = asyncio.create_task(OpenCodeDaemonComputeBackend(client=boundary.client).wait(handle, 30))
    try:
        await asyncio.wait_for(observed.wait(), 10)
        if not verified:
            route = f"/api/session/{handle.identifier}/interrupt"
            boundary.daemon.faults[("POST", route)].append(SyntheticFault(status=401))
        result = await asyncio.to_thread(stop_worklink, home, 41,
                                        runner=lambda argv: subprocess.CompletedProcess(argv, 0, "", ""))
        assert result.stopped is verified
        retained = load_run_state(home, 41)
        assert retained is not None and retained.opencode_session_id == handle.identifier
        assert not result.state_cleared and not result.claim_released
        assert list(boundary.records.glob("*.json"))
        assert boundary.daemon.sessions[handle.identifier].active is not verified
        if not verified:
            assert "opencode.interrupt (DaemonClientError, HTTP 401)" in result.reason
            await boundary.client.session_cancel(handle)
        resume.set()
        outcome = await asyncio.wait_for(waiter, 10)
        assert outcome.exit_code != 0 and not outcome.timed_out
        assert outcome.session_outcome.execution_state == "interrupted"
        assert outcome.handle.opencode_session_id == handle.identifier
    finally:
        resume.set()
        if not waiter.done():
            waiter.cancel()
        await asyncio.gather(waiter, return_exceptions=True)
    await boundary.client.session_release(handle)
    _assert_session_retired(boundary, handle)


@pytest.mark.asyncio
async def test_real_session_boundary_and_generic_command_survive_transfer_and_release(session_boundary):
    boundary = session_boundary
    await _ordinary_boundary_command(boundary)
    handle = await _boundary_create(boundary)
    assert stat.S_IMODE(boundary.checkout.parent.stat().st_mode) == 0o710
    assert boundary.checkout.stat().st_uid == boundary.identities.worklink_uid
    assert stat.S_IMODE((boundary.checkout / "marker").stat().st_mode) == 0o660
    await _ordinary_boundary_command(boundary)
    boundary.daemon.sessions[handle.identifier].messages.append({
        "id": "msg_output", "type": "assistant", "time": {"created": 2}, "agent": "build",
        "model": {"providerID": "openai", "id": "synthetic"},
        "content": [{"type": "text", "text": "fixture output"}],
    })
    boundary.daemon.finish(handle.identifier)
    outcome = await boundary.client.session_observe(handle)
    assert outcome.execution_state == "succeeded" and outcome.stdout == "fixture output"
    await boundary.client.session_cancel(handle)
    await boundary.client.session_release(handle)
    _assert_session_retired(boundary, handle)
    assert list(boundary.records.glob("*.home")) == []
    requests = len(boundary.daemon.requests)
    await boundary.client.session_cancel(handle)
    await boundary.client.session_release(handle)
    assert len(boundary.daemon.requests) == requests
    await _ordinary_boundary_command(boundary)


@pytest.mark.asyncio
async def test_retired_executor_handle_cannot_release_current_repair(session_boundary):
    boundary = session_boundary
    initial = await _boundary_create(boundary)
    boundary.daemon.finish(initial.identifier)
    await boundary.client.session_release(initial)
    _assert_session_retired(boundary, initial)
    repair = await _boundary_create(boundary)
    homes = list(boundary.records.glob("*.home"))
    assert len(homes) == 1
    requests = len(boundary.daemon.requests)
    await boundary.client.session_cancel(initial)
    await boundary.client.session_release(initial)
    assert len(boundary.daemon.requests) == requests
    assert homes[0].exists()
    assert boundary.daemon.sessions[repair.identifier].active
    assert (await boundary.client.session_observe(repair)).execution_state == "started"
    await boundary.client.session_cancel(repair)
    await boundary.client.session_release(repair)
    _assert_session_retired(boundary, repair)
    assert list(boundary.records.glob("*.home")) == []
    assert sum(route.endswith("/prompt") for _, route, _, _ in boundary.daemon.requests) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("field,value", [("attempt", 3), ("device", 999999), ("inode", 1),
                                        ("path", "/unissued/checkout"), ("generation", "foreign"),
                                        ("opencode_session_id", "ses_foreign")])
async def test_real_session_boundary_rejects_wrong_bindings(session_boundary, field, value):
    handle = await _boundary_create(session_boundary)
    with pytest.raises(RuntimeError):
        await session_boundary.client._session_rpc("session_observe", {
            "generation": handle.launch_generation, "opencode_session_id": handle.identifier, field: value,
        })
    assert list(session_boundary.records.glob("*.json"))
    await session_boundary.client.session_cancel(handle)
    await session_boundary.client.session_release(handle)


@pytest.mark.asyncio
@pytest.mark.parametrize("field,value", [("attempt", 3), ("device", 999999), ("inode", 1), ("generation", "foreign")])
async def test_real_create_refuses_invalid_binding_before_admission(session_boundary, field, value):
    from dataclasses import asdict
    from mimir_cultivate.worklink.backends.base import SessionRequest

    boundary = session_boundary
    with pytest.raises(RuntimeError):
        await boundary.client._session_rpc("session_create", {
            "generation": boundary.generation, "request": asdict(SessionRequest(
                "leaf", {"providerID": "openai", "id": "synthetic"}, "fixture", ("git *",))),
            "timeout_s": 60, "pass_env": {}, "git_settings": [], field: value,
        })
    assert boundary.daemon.sessions == {}
    assert stat.S_IMODE(boundary.checkout.parent.stat().st_mode) == 0o700


@pytest.mark.asyncio
@pytest.mark.parametrize("defect", ["owner", "checkout_mode", "boundary_mode"])
async def test_transferred_checkout_still_rejects_wrong_owner_and_modes(session_boundary, monkeypatch, defect):
    boundary = session_boundary
    handle = await _boundary_create(boundary)
    if defect == "owner":
        monkeypatch.setattr(worker_exec, "get_identities", lambda: identities.WorklinkIdentities(
            boundary.identities.mimir_uid, boundary.identities.worklink_uid + 1, boundary.identities.worklink_gid))
    elif defect == "checkout_mode":
        boundary.checkout.chmod(0o755)
    else:
        boundary.checkout.parent.chmod(0o770)
    with pytest.raises(RuntimeError):
        await _ordinary_boundary_command(boundary)
    # Restore native fixture state before verifying release through the same RPC.
    monkeypatch.setattr(worker_exec, "get_identities", lambda: boundary.identities)
    boundary.checkout.chmod(0o2770)
    boundary.checkout.parent.chmod(0o710)
    await boundary.client.session_release(handle)


@pytest.mark.asyncio
async def test_real_session_boundary_racing_cancel_and_unverified_retention(session_boundary):
    from mimir_cultivate.worklink.session_diagnostics import SessionOperationError
    from tests.worklink_daemon_fixtures import SyntheticFault

    boundary = session_boundary
    boundary.daemon.auto_deliver = False
    boundary.daemon.delete_race = True
    handle = await _boundary_create(boundary)
    await boundary.client.session_cancel(handle)
    assert not boundary.daemon.sessions[handle.identifier].active
    assert boundary.daemon.sessions[handle.identifier].inbox == []
    await boundary.client.session_release(handle)
    boundary.daemon.auto_deliver = True
    handle = await _boundary_create(boundary)
    route = f"/api/session/{handle.identifier}/interrupt"
    for _ in range(2):
        boundary.daemon.faults[("POST", route)].append(SyntheticFault(status=401))
    for operation in (boundary.client.session_cancel, boundary.client.session_release):
        with pytest.raises(SessionOperationError, match="opencode.interrupt.*HTTP 401") as refusal:
            await operation(handle)
        assert refusal.value.status == 401
        assert refusal.value.message
    assert list(boundary.records.glob("*.json")) and list(boundary.records.glob("*.home"))
    assert boundary.daemon.sessions[handle.identifier].active
    await boundary.client.session_release(handle)


@pytest.mark.asyncio
@pytest.mark.parametrize("stdout_limit", [None, 2])
async def test_output_fd_overflow_is_not_silent_success(tmp_path, monkeypatch, stdout_limit):
    from mimir_cultivate.worklink import compute
    from mimir_cultivate.worklink.backends.base import LaunchHandle

    monkeypatch.setattr(compute, "_worklink_output_limits", lambda: (2 if stdout_limit is None else 1024 * 1024, 2))
    packets = []
    class Channel:
        def sendmsg(self, buffers, ancillary):
            request = json.loads(buffers[0])
            packets.append(request["op"])
            if request["op"] == "session_observe":
                assert request["stdout_limit"] == 2
                os.write(ancillary[0][2][1], "éx".encode())
        def recv(self, size):
            if packets[-1] == "session_cancel":
                return b'{"cancellation_state":"verified"}'
            return b'{"opencode_session_id":"ses_owned","execution_state":"succeeded","cancellation_state":"none","error_detail":null}'
        def close(self):
            pass
    with _authorization(_issued(tmp_path)) as authorization:
        client = WorkerClient(authorization)
        monkeypatch.setattr(client, "_connect", lambda *args: Channel())
        handle = LaunchHandle("opencode_daemon", "ses_owned", opencode_session_id="ses_owned", launch_generation="generation")
        result = await compute.OpenCodeDaemonComputeBackend(client=client, stdout_limit=stdout_limit).wait(handle, 5)
    assert result.output_overflow and result.exit_code != 0
    assert result.stdout == "é"
    assert packets == ["session_observe", "session_cancel"]


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [True, 0, -1, 67108865, 1.5, "1024"])
async def test_session_observation_rejects_invalid_output_limit(tmp_path, monkeypatch, limit):
    from mimir_cultivate.worklink.backends.base import LaunchHandle

    with _authorization(_issued(tmp_path)) as authorization:
        client = WorkerClient(authorization)
        def unexpected_connect(*args):
            pytest.fail("invalid output bound reached executor")
        monkeypatch.setattr(client, "_connect", unexpected_connect)
        handle = LaunchHandle("opencode_daemon", "ses_owned", opencode_session_id="ses_owned", launch_generation="generation")
        with pytest.raises(ValueError, match="stdout limit"):
            await client.session_observe(handle, stdout_limit=limit)


def test_checkout_authorization_cannot_be_constructed_by_a_client(tmp_path: Path) -> None:
    path = _issued(tmp_path)
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        with pytest.raises(TypeError, match="issued by the checkout factory"):
            CheckoutAuthorization(path, 41, 2, fd)
    finally:
        os.close(fd)


def test_worker_projection_has_fixed_destination_json_and_size_contract() -> None:
    for path in (".config/opencode/opencode.json", ".local/share/opencode/auth.json", "arbitrary.json"):
        for document in (b"{}", b"invalid", b" " * (MAX_PROJECTION_BYTES + 1)):
            with pytest.raises(ValueError, match="destination"):
                WorkerProjection(path, document)


def test_worker_clients_resolve_the_default_socket_at_call_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, synthetic_worklink_identities,
) -> None:
    socket_path = tmp_path / "executor.sock"
    checkout = tmp_path / ".worklink" / "repo" / "41-2"
    monkeypatch.setattr("mimir_cultivate.worklink.worker_client.DEFAULT_EXECUTOR_SOCKET", socket_path)
    monkeypatch.setattr(identities, "get_identities", lambda: synthetic_worklink_identities)

    assert WorkerClient(None).socket_path == socket_path
    assert WorkerClient.for_path_checkout(
        checkout, issue_id=41, attempt=2, run_uid=1002,
    ).socket_path == socket_path
    assert WorkerClient.for_factory_checkout(
        checkout, issue_id=41, attempt=2,
    ).socket_path == socket_path


def test_client_rejects_non_uuid_home_and_invalid_commands(tmp_path: Path) -> None:
    path = _issued(tmp_path)
    with _authorization(path) as checkout:
        client = WorkerClient(checkout)
        with pytest.raises(ValueError, match="UUIDv4"):
            asyncio.run(client.launch(local_checkout=path, argv=["true"], env={}, identifier="job", timeout_s=1))
        identifier = str(uuid.uuid4())
        with pytest.raises(ValueError, match="HOME"):
            asyncio.run(client.launch(local_checkout=path, argv=["true"], env={"HOME": "/tmp"}, identifier=identifier, timeout_s=1))
        with pytest.raises(ValueError, match="non-empty"):
            asyncio.run(client.launch(local_checkout=path, argv=[], env={}, identifier=identifier, timeout_s=1))


@pytest.mark.asyncio
async def test_client_authenticates_root_before_sending_fds(tmp_path: Path, monkeypatch) -> None:
    path = _issued(tmp_path)
    sent: list[object] = []

    class Peer:
        def connect(self, path: str) -> None:
            pass

        def getsockopt(self, *args: object) -> bytes:
            return struct.pack("3i", 123, 1001, 1001)

        def sendmsg(self, *args: object) -> None:
            sent.append(args)

        def close(self) -> None:
            pass

    monkeypatch.setattr(socket, "SO_PEERCRED", getattr(socket, "SO_PEERCRED", 17), raising=False)
    monkeypatch.setattr(socket, "socket", lambda *args: Peer())
    with _authorization(path) as checkout:
        with pytest.raises(RuntimeError, match="not root"):
            await WorkerClient(checkout).launch(
                local_checkout=path,
                argv=["true"],
                env={},
                identifier=str(uuid.uuid4()),
                timeout_s=1,
            )
    assert sent == []


@pytest.mark.asyncio
async def test_client_reports_executor_peer_uid_refusal(tmp_path: Path, monkeypatch) -> None:
    path = _issued(tmp_path)

    class Peer:
        def connect(self, _path: str) -> None:
            pass

        def getsockopt(self, *args: object) -> bytes:
            return struct.pack("3i", 123, 0, 0)

        def sendmsg(self, *args: object) -> None:
            pass

        def recv(self, _size: int) -> bytes:
            return json.dumps({
                "id": None,
                "error": "worker executor refused peer uid 1000; required mimir uid is 1001",
            }).encode()

        def close(self) -> None:
            pass

    monkeypatch.setattr(socket, "SO_PEERCRED", getattr(socket, "SO_PEERCRED", 17), raising=False)
    monkeypatch.setattr(socket, "socket", lambda *args: Peer())
    with _authorization(path) as checkout:
        with pytest.raises(RuntimeError, match="peer uid 1000.*mimir uid is 1001"):
            await WorkerClient(checkout).launch(
                local_checkout=path,
                argv=["true"],
                env={},
                identifier=str(uuid.uuid4()),
                timeout_s=1,
            )


@pytest.mark.asyncio
@pytest.mark.parametrize("factory", [False, True])
async def test_path_client_requests_worker_uid_and_projects_provider_documents(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, factory: bool,
    synthetic_worklink_identities,
) -> None:
    checkout = tmp_path / ".worklink" / "repo" / "41-2"
    checkout.mkdir(parents=True)
    requests: list[dict[str, object]] = []
    fd_counts: list[int] = []
    instance_id = str(uuid.uuid4())
    process_epoch = f"{uuid.uuid4()}:42"

    class Peer:
        def connect(self, _path: str) -> None:
            pass

        def getsockopt(self, *args: object) -> bytes:
            return struct.pack("3i", 123, 0, 0)

        def sendmsg(self, buffers: list[bytes], ancillary: list[tuple[int, int, bytes]]) -> None:
            requests.append(json.loads(buffers[0]))
            rights = ancillary[0][2]
            fd_counts.append(len(rights))

        def recv(self, _size: int) -> bytes:
            return json.dumps({
                "id": requests[0]["id"],
                "status": "started",
                "pid": 123,
                "process_start_ticks": 456,
                "executor_instance_id": instance_id,
                "executor_process_epoch": process_epoch,
            }).encode()

        def close(self) -> None:
            pass

    monkeypatch.setattr(socket, "SO_PEERCRED", getattr(socket, "SO_PEERCRED", 17), raising=False)
    monkeypatch.setattr(socket, "socket", lambda *args: Peer())
    monkeypatch.setattr(identities, "get_identities", lambda: synthetic_worklink_identities)
    client = (
        WorkerClient.for_factory_checkout(checkout, issue_id=41, attempt=2)
        if factory else WorkerClient.for_path_checkout(
            checkout, issue_id=41, attempt=2, run_uid=1002
        )
    )
    process = await client.launch(
        local_checkout=checkout,
        argv=["python3", "-c", "pass"],
        env={},
        projections=[],
        identifier=str(uuid.uuid4()),
        timeout_s=30,
    )
    process._socket.close()

    request = requests[0]
    assert process.process_start_ticks == 456
    assert process.executor_instance_id == instance_id
    assert process.executor_process_epoch == process_epoch
    assert request["op"] == ("launch_factory" if factory else "launch_path")
    assert request["path"] == str(checkout)
    assert request["run_uid"] == (synthetic_worklink_identities.worklink_uid if factory else 1002)
    assert set(request) == worker_exec._PATH_LAUNCH_FIELDS
    assert fd_counts == [2]
    assert request["projections"] == []
    assert request["retirement"] == "process"


@pytest.mark.asyncio
async def test_identity_probe_accepts_matching_image_executor(monkeypatch) -> None:
    sent: list[dict[str, object]] = []

    class Peer:
        def connect(self, _path: str) -> None:
            pass

        def getsockopt(self, *args: object) -> bytes:
            return struct.pack("3i", 123, 0, 0)

        def send(self, payload: bytes) -> None:
            sent.append(json.loads(payload))

        def recv(self, _size: int) -> bytes:
            return json.dumps({
                "status": "identity",
                "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
                "mode": "source",
                "source_commit": "a" * 40,
                "checkout_root": "/workspace/.worklink",
            }).encode()

        def close(self) -> None:
            pass

    monkeypatch.setattr(socket, "SO_PEERCRED", getattr(socket, "SO_PEERCRED", 17), raising=False)
    monkeypatch.setattr(socket, "socket", lambda *args: Peer())

    assert await verify_executor_identity(Path("/executor.sock")) == {"mode": "source", "source_commit": "a" * 40}

    assert sent == [{
        "version": 1,
        "op": "identity",
        "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
    }]


@pytest.mark.asyncio
async def test_identity_probe_refuses_missing_or_malformed_source_commit(monkeypatch) -> None:
    class Peer:
        def connect(self, _path: str) -> None:
            pass

        def getsockopt(self, *args: object) -> bytes:
            return struct.pack("3i", 123, 0, 0)

        def send(self, _payload: bytes) -> None:
            pass

        def recv(self, _size: int) -> bytes:
            return json.dumps({
                "status": "identity",
                "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
                "mode": "source",
                "source_commit": "dirty-or-unpinned",
            }).encode()

        def close(self) -> None:
            pass

    monkeypatch.setattr(socket, "SO_PEERCRED", getattr(socket, "SO_PEERCRED", 17), raising=False)
    monkeypatch.setattr(socket, "socket", lambda *args: Peer())

    with pytest.raises(StaleWorkerExecutorError, match="stale root executor image"):
        await verify_executor_identity(Path("/executor.sock"))


def test_executor_identity_reports_image_recorded_source_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    source_commit = tmp_path / "executor-source-commit"
    source_commit.write_text("b" * 40 + "\n", encoding="ascii")
    monkeypatch.setattr(worker_exec, "EXECUTOR_SOURCE_COMMIT_PATH", source_commit)

    assert worker_exec._executor_source_commit() == "b" * 40

    source_commit.write_text("dirty\n", encoding="ascii")
    with pytest.raises(RuntimeError, match="invalid recorded source commit"):
        worker_exec._executor_source_commit()


@pytest.mark.asyncio
async def test_identity_probe_requires_complete_pypi_pair(monkeypatch) -> None:
    pair = {name: {"version": "1.2", "wheel": f"{name.replace('-', '_')}-1.2-py3-none-any.whl", "sha256": "a" * 64}
            for name in install_identity.PROJECTS}
    response = {"status": "identity", "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
                "checkout_root": str(worker_exec.worklink_checkout_root()), "mode": "pypi", "distributions": pair}

    class Peer:
        def send(self, _data):
            pass

        def recv(self, _size):
            return json.dumps(response).encode()

        def close(self):
            pass

    monkeypatch.setattr(WorkerClient, "_connect", lambda self: Peer())
    assert await verify_executor_identity() == {"mode": "pypi", "distributions": pair}
    for altered in ({"distributions": {"mimir-agent": pair["mimir-agent"]}},
                    {"distributions": {**pair, "mimir-cultivate": {**pair["mimir-cultivate"], "version": "2.0"}}},
                    {"mode": "source"}):
        response.update(altered)
        with pytest.raises(StaleWorkerExecutorError):
            await verify_executor_identity()


def test_executor_identity_reads_verified_pypi_pair(tmp_path, monkeypatch) -> None:
    marker = tmp_path / "executor-install-identity.json"
    marker.touch()
    monkeypatch.setattr(install_identity, "EXECUTOR_MARKER", marker)
    expected = {"mode": "pypi", "distributions": {"mimir-agent": {}, "mimir-cultivate": {}}}
    monkeypatch.setattr(install_identity, "executor_identity", lambda: expected)
    observed = []

    class Connection:
        def send(self, data):
            observed.append(json.loads(data))

    worker_exec._handle_identity(Connection(), {"version": 1, "op": "identity", "executor_identity": EXECUTOR_PROTOCOL_IDENTITY}, [])
    assert observed[0]["mode"] == "pypi"
    assert observed[0]["distributions"] == expected["distributions"]


@pytest.mark.asyncio
async def test_client_names_stale_old_launch_contract_with_timeout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = _issued(tmp_path)
    requests: list[dict[str, object]] = []

    class Peer:
        def connect(self, _path: str) -> None:
            pass

        def getsockopt(self, *args: object) -> bytes:
            return struct.pack("3i", 123, 0, 0)

        def sendmsg(self, buffers: list[bytes], _ancillary: object) -> None:
            requests.append(json.loads(buffers[0]))

        def recv(self, _size: int) -> bytes:
            return json.dumps({
                "id": requests[0]["id"],
                "error": "launch request must carry the exact contract and three FDs",
            }).encode()

        def close(self) -> None:
            pass

    monkeypatch.setattr(socket, "SO_PEERCRED", getattr(socket, "SO_PEERCRED", 17), raising=False)
    monkeypatch.setattr(socket, "socket", lambda *args: Peer())
    with _authorization(path) as checkout:
        with pytest.raises(StaleWorkerExecutorError, match="rebuild the image and restart"):
            await WorkerClient(checkout).launch(
                local_checkout=path,
                argv=["true"],
                env={},
                identifier=str(uuid.uuid4()),
                timeout_s=30,
            )

    old_launch_fields = {
        "version", "op", "id", "issue", "attempt", "device", "inode",
        "argv", "env", "projections",
    }
    assert set(requests[0]) == old_launch_fields | {
        "home_projection_profile",
        "retirement",
        "timeout_s",
        "stdout_limit",
        "stderr_limit",
        "executor_identity",
    }
    assert requests[0]["timeout_s"] == 30
    assert requests[0]["stdout_limit"] == 1
    assert requests[0]["stderr_limit"] == 1


@pytest.mark.asyncio
async def test_path_client_names_unsupported_operation_as_stale_executor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    checkout = tmp_path / ".worklink" / "repo" / "41-2"
    checkout.mkdir(parents=True)

    class Peer:
        def connect(self, _path: str) -> None:
            pass

        def getsockopt(self, *args: object) -> bytes:
            return struct.pack("3i", 123, 0, 0)

        def sendmsg(self, _buffers: list[bytes], _ancillary: object) -> None:
            pass

        def recv(self, _size: int) -> bytes:
            return json.dumps({
                "id": None,
                "error": "unsupported worker operation",
            }).encode()

        def close(self) -> None:
            pass

    monkeypatch.setattr(socket, "SO_PEERCRED", getattr(socket, "SO_PEERCRED", 17), raising=False)
    monkeypatch.setattr(socket, "socket", lambda *args: Peer())
    client = WorkerClient.for_path_checkout(
        checkout, issue_id=41, attempt=2, run_uid=1002
    )

    with pytest.raises(StaleWorkerExecutorError, match="rebuild the image and restart"):
        await client.launch(
            local_checkout=checkout,
            argv=["true"],
            env={},
            identifier=str(uuid.uuid4()),
            timeout_s=30,
        )


@pytest.mark.asyncio
async def test_worker_process_requires_identity_bound_terminal_result(monkeypatch) -> None:
    identifier = str(uuid.uuid4())

    class Peer:
        def recv(self, size: int) -> bytes:
            return json.dumps({"id": str(uuid.uuid4()), "status": "terminal", "exit_code": 0}).encode()

        def close(self) -> None:
            pass

    process = WorkerProcess(identifier, 12, Peer())
    with pytest.raises(RuntimeError, match="invalid terminal"):
        await process.wait()


@pytest.mark.asyncio
@pytest.mark.parametrize("proof", [None, False, 1, "true", True])
async def test_worker_process_requires_executor_descendant_proof(proof):
    identifier = str(uuid.uuid4())

    class Peer:
        closed = False

        def recv(self, size):
            return json.dumps({
                "id": identifier, "status": "terminal", "exit_code": 0,
                "timed_out": False, "output_overflow": False,
                "stdout_bytes": 0, "stderr_bytes": 0, "children_reaped": proof,
            }).encode()

        def close(self):
            self.closed = True

    peer = Peer()
    process = WorkerProcess(identifier, 123, peer, _requires_children_reaped=True)
    if proof is True:
        assert await process.wait() == 0
        assert process.children_reaped and peer.closed
    else:
        with pytest.raises(RuntimeError, match="did not verify descendant retirement"):
            await process.wait()
        assert process.returncode is None
        assert not process.children_reaped and not peer.closed


def test_supervisor_stop_request_is_idempotent():
    packets = []

    class Peer:
        def send(self, packet, flags):
            packets.append(packet)

    process = worker_exec._FactoryProcess(None, Peer(), lambda packet: None)
    process.request_stop()
    deadline = process.stop_deadline
    process.request_stop()
    assert packets == [b"stop"]
    assert process.stop_deadline == deadline


def test_validate_checkout_refuses_arbitrary_and_replaced_fds(tmp_path: Path, monkeypatch) -> None:
    root = tmp_path / "checkouts"
    issued = _issued(tmp_path)
    monkeypatch.setattr(worker_exec, "ENABLED_CHECKOUT_ROOT", root)
    monkeypatch.setattr(
        worker_exec,
        "get_identities",
        lambda: SimpleNamespace(
            mimir_uid=os.getuid(), worklink_uid=os.getuid(), worklink_gid=os.getgid()
        ),
    )
    issued.chmod(0o2770)
    issued.parent.chmod(0o700)

    def request(fd: int) -> dict[str, object]:
        observed = os.fstat(fd)
        return {
            "device": observed.st_dev,
            "inode": observed.st_ino,
            "issue": 41,
            "attempt": 2,
        }

    arbitrary = tmp_path / "other" / ("a" * 64) / "41-2" / "checkout"
    arbitrary.mkdir(parents=True)
    old = tmp_path / "old-issued"
    issued.rename(old)
    issued.mkdir()
    for path in (arbitrary, old):
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        monkeypatch.setattr(worker_exec.os, "readlink", lambda _name, path=path: str(path))
        try:
            with pytest.raises(RuntimeError, match="exact issued"):
                worker_exec._validate_checkout(fd, request(fd))
        finally:
            os.close(fd)

    issued.chmod(0o2770)
    issued.parent.chmod(0o750)
    fd = os.open(issued, os.O_RDONLY | os.O_DIRECTORY)
    monkeypatch.setattr(worker_exec.os, "readlink", lambda _name: str(issued))
    try:
        with pytest.raises(RuntimeError, match="isolation boundary"):
            worker_exec._validate_checkout(fd, request(fd))
    finally:
        os.close(fd)


def test_path_checkout_accepts_group_checkout_without_0700_boundary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / ".worklink"
    checkout = root / "repo" / "41-2"
    checkout.mkdir(parents=True)
    checkout.chmod(0o2770)
    checkout.parent.chmod(0o755)
    monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(root))
    monkeypatch.setattr(
        worker_exec,
        "get_identities",
        lambda: SimpleNamespace(
            mimir_uid=os.getuid(), worklink_uid=1002, worklink_gid=os.getgid()
        ),
    )

    fd = worker_exec._open_path_checkout({
        "path": str(checkout),
        "issue": 41,
        "attempt": 2,
        "run_uid": 1002,
    })
    try:
        observed = os.fstat(fd)
        expected = os.stat(checkout)
        assert (observed.st_dev, observed.st_ino) == (expected.st_dev, expected.st_ino)
        assert stat.S_IMODE(checkout.parent.stat().st_mode) == 0o755
    finally:
        os.close(fd)


def test_retired_home_projection_is_refused_before_any_write(tmp_path: Path, monkeypatch) -> None:
    document = json.dumps({"payload": "x" * 10000})
    real_write = os.write
    writes: list[int] = []

    def partial(fd: int, data: object) -> int:
        view = memoryview(data)
        count = min(17, len(view))
        writes.append(count)
        return real_write(fd, view[:count])

    monkeypatch.setattr(worker_exec.os, "write", partial)
    monkeypatch.setattr(worker_exec.os, "chown", lambda *args, **kwargs: None)
    with pytest.raises(RuntimeError, match="projection"):
        worker_exec._project_home(
            tmp_path, [{"path": ".config/opencode/opencode.json", "document": document}])
    target = tmp_path / ".config/opencode/opencode.json"
    assert not target.exists()
    assert writes == []


def test_repo_test_uv_cache_seed_copies_cache_and_tolerates_missing_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest,
) -> None:
    source = tmp_path / "shared"
    source.mkdir()
    # Restore our read-only fixture so worker-side gate cleanup can remove it.
    request.addfinalizer(lambda: source.chmod(0o755))
    (source / "seed.whl").write_text("cached", encoding="utf-8")
    (source / "seed-link.whl").symlink_to("seed.whl")
    # Set the modes explicitly rather than inheriting the process umask. The
    # seeder rejects a group- or other-writable source, which is the property it
    # exists to enforce, and the contained repo_test runner executes as the
    # worklink account with umask 0002 -- so an inherited 0664 makes this
    # fixture fail the very check it is meant to exercise. Only the real bits
    # matter here; the symlink's own mode is not inspected.
    (source / "seed.whl").chmod(0o444)
    source.chmod(0o555)
    monkeypatch.setattr(worker_exec, "REPO_TEST_UV_CACHE", source)

    destination = worker_exec._seed_repo_test_uv_cache(tmp_path / "home")
    request.addfinalizer(lambda: destination.chmod(0o755))

    assert (destination / "seed.whl").read_text(encoding="utf-8") == "cached"
    assert not (destination / "seed-link.whl").is_symlink()
    assert (destination / "seed-link.whl").read_text(encoding="utf-8") == "cached"
    assert not (source / "miss.whl").exists()

    monkeypatch.setattr(worker_exec, "REPO_TEST_UV_CACHE", tmp_path / "absent")
    missing_destination = worker_exec._seed_repo_test_uv_cache(tmp_path / "cold-home")
    assert missing_destination == tmp_path / "cold-home" / ".cache" / "uv"
    assert not missing_destination.exists()


def _identity_can_access(path: Path, uid: int, gid: int, permissions: int) -> bool:
    observed = path.stat(follow_symlinks=False)
    shift = 6 if observed.st_uid == uid else 3 if observed.st_gid == gid else 0
    return ((stat.S_IMODE(observed.st_mode) >> shift) & permissions) == permissions


@pytest.mark.skipif(not Path("/proc").is_dir(), reason="requires procfs")
def test_uv_execution_copy_normalizes_for_runner_without_relaxing_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "boundary" / "checkout"
    nested = source / "nested"
    nested.mkdir(parents=True)
    readable = nested / "readable.txt"
    readable.write_text("runner input", encoding="utf-8")
    executable = source / "run"
    executable.write_text("#!/bin/sh\n", encoding="utf-8")
    external = tmp_path / "external"
    external.write_text("outside", encoding="utf-8")
    link = source / "link"
    link.symlink_to(external)
    source.chmod(0o700)
    nested.chmod(0o700)
    readable.chmod(0o600)
    executable.chmod(0o700)
    external.chmod(0o600)

    # The execution copy is owned by the RUNNER, so the runner is this process --
    # an unprivileged test cannot chown to any other uid. The CONTROLLER is the
    # foreign identity here, which is the inverse of the pre-ownership-change model.
    runner_uid = os.getuid()
    runner_gid = os.getgid()
    controller_uid = os.getuid() + 1
    # An identity that shares only the group, used to prove normalization still
    # widens group access rather than relying on ownership alone.
    group_only_uid = os.getuid() + 1
    source_before = {
        path.relative_to(source): stat.S_IMODE(path.stat(follow_symlinks=False).st_mode)
        for path in (source, *source.rglob("*"))
    }
    # This is the measured pre-normalization copy: copytree preserves the 0700
    # boundary mode, so an identity represented only by its group cannot traverse it.
    unnormalized = tmp_path / "unnormalized"
    shutil.copytree(source, unnormalized, symlinks=True)
    assert not _identity_can_access(unnormalized, group_only_uid, runner_gid, 0o5)

    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setattr(
        worker_exec,
        "get_identities",
        lambda: SimpleNamespace(
            mimir_uid=controller_uid, worklink_uid=runner_uid, worklink_gid=runner_gid
        ),
    )
    source_fd = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    try:
        execution_fd = worker_exec._execution_checkout_fd(["uv", "run"], source_fd, home)
    finally:
        os.close(source_fd)
    os.close(execution_fd)

    project = home / "project"
    copied_readable = project / "nested" / "readable.txt"
    copied_executable = project / "run"
    copied_link = project / "link"
    # The runner OWNS the copy: that is what lets a repository's own provisioning
    # chmod a tracked file, which group-write alone can never confer.
    assert project.stat().st_uid == runner_uid
    assert _identity_can_access(project, runner_uid, runner_gid, 0o5)
    assert _identity_can_access(project / "nested", runner_uid, runner_gid, 0o5)
    assert _identity_can_access(copied_readable, runner_uid, runner_gid, 0o4)
    # Normalization still widens group access, not just owner access.
    assert _identity_can_access(project, group_only_uid, runner_gid, 0o5)
    assert _identity_can_access(copied_readable, group_only_uid, runner_gid, 0o4)
    assert copied_readable.read_text(encoding="utf-8") == "runner input"
    assert stat.S_IMODE(copied_readable.stat().st_mode) == 0o660
    assert stat.S_IMODE(copied_executable.stat().st_mode) == 0o770
    assert all(
        stat.S_IMODE(path.stat(follow_symlinks=False).st_mode) & 0o007 == 0
        for path in (project, project / "nested", copied_readable, copied_executable)
    )
    assert copied_link.is_symlink()
    assert copied_link.readlink() == external
    assert external.read_text(encoding="utf-8") == "outside"
    assert stat.S_IMODE(external.stat().st_mode) == 0o600
    assert {
        path.relative_to(source): stat.S_IMODE(path.stat(follow_symlinks=False).st_mode)
        for path in (source, *source.rglob("*"))
    } == source_before
    assert stat.S_IMODE(source.stat().st_mode) == 0o700
    assert not _identity_can_access(source, group_only_uid, runner_gid, 0o5)

    worker_exec._cleanup_home(home)
    assert not home.exists()


def test_cleanup_home_tolerates_entry_removed_concurrently(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    home.mkdir()
    victim = home / "worker.lock"
    victim.write_text("lock\n")
    real_unlink = os.unlink
    raced = False

    def unlink(path: str | bytes, *, dir_fd: int | None = None) -> None:
        nonlocal raced
        if not raced and os.fsdecode(path) == victim.name:
            raced = True
            real_unlink(path, dir_fd=dir_fd)
        real_unlink(path, dir_fd=dir_fd)

    monkeypatch.setattr(worker_exec.os, "unlink", unlink)
    worker_exec._cleanup_home(home)

    assert raced
    assert not home.exists()


@pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="requires Linux procfs")
def test_repo_test_local_runner_selects_fd_sourced_execution_copy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "checkout"
    source.mkdir()
    monkeypatch.setattr(worker_exec, "HOME_ROOT", tmp_path)
    monkeypatch.setattr(worker_exec.os, "chown", lambda *_args: None)
    copied = Mock(return_value=29)
    monkeypatch.setattr(worker_exec, "_copy_execution_checkout", copied)
    source_fd = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    try:
        boundary = worker_exec._repo_test_execution_boundary(source_fd)
        result = worker_exec._execution_checkout_fd(
            ["./.venv/bin/pytest", "-q"], source_fd, tmp_path / "home",
            checkout_root=worker_exec.REPO_TEST_CHECKOUT_ROOT,
        )
        assert result == 29
        copied.assert_called_once_with(source_fd, boundary / "project")
        assert not (tmp_path / "home").exists()
    finally:
        os.close(source_fd)


def test_execution_copy_is_owned_by_the_runner_not_the_controller(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    synthetic_worklink_identities,
) -> None:
    """The ephemeral execution tree must be chowned to the uid that runs in it.

    ``chmod`` is owner-only, so a controller-owned copy cannot complete any
    provisioning step that sets a mode on a file the runner did not create --
    ``npm ci`` marking a workspace ``bin`` executable is the case that surfaced
    this. Nothing reads this copy back, so runner ownership costs no reach.
    """
    identities = synthetic_worklink_identities
    assert identities.worklink_uid != identities.mimir_uid
    owners: list[tuple[int, int]] = []
    monkeypatch.setattr(
        worker_exec.shutil,
        "copytree",
        lambda source, destination, *, symlinks: None,
    )
    monkeypatch.setattr(worker_exec.os, "open", lambda *_args, **_kwargs: 29)
    monkeypatch.setattr(
        worker_exec,
        "_normalize_checkout_fd",
        lambda _fd, *, owner_uid, group_gid: owners.append((owner_uid, group_gid)),
    )

    result = worker_exec._copy_execution_checkout(17, tmp_path / "project")

    assert result == 29
    assert owners == [(identities.worklink_uid, identities.worklink_gid)]


@pytest.mark.skipif(not Path("/proc").is_dir(), reason="requires procfs")
def test_repo_test_execution_copy_is_fd_sourced_for_checkout_local_runner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "boundary" / "checkout"
    venv = source / ".venv" / "bin"
    venv.mkdir(parents=True)
    runner = venv / "pytest"
    runner.write_text("#!/bin/sh\necho fd-anchored\n", encoding="utf-8")
    source.chmod(0o2770)
    (source / ".venv").chmod(0o2770)
    venv.chmod(0o2770)
    runner.chmod(0o770)
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setattr(worker_exec, "HOME_ROOT", tmp_path)
    monkeypatch.setattr(
        worker_exec,
        "get_identities",
        lambda: SimpleNamespace(
            mimir_uid=os.getuid(), worklink_uid=os.getuid(), worklink_gid=os.getgid()
        ),
    )

    source_fd = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    try:
        project = worker_exec._repo_test_execution_boundary(source_fd) / "project"
        execution_fd = worker_exec._execution_checkout_fd(
            ["./.venv/bin/pytest", "-q"],
            source_fd,
            home,
            checkout_root=worker_exec.REPO_TEST_CHECKOUT_ROOT,
        )
    finally:
        os.close(source_fd)
    try:
        assert os.path.samefile(f"/proc/self/fd/{execution_fd}", project)
        assert not os.path.samefile(f"/proc/self/fd/{execution_fd}", source)
        completed = subprocess.run(
            ["./.venv/bin/pytest", "-q"],
            preexec_fn=lambda: os.fchdir(execution_fd),
            capture_output=True,
            text=True,
            check=False,
        )
        assert (completed.returncode, completed.stdout, completed.stderr) == (
            0,
            "fd-anchored\n",
            "",
        )
    finally:
        os.close(execution_fd)

    copied_venv = project / ".venv"
    copied_runner = copied_venv / "bin" / "pytest"
    assert stat.S_IMODE(copied_venv.stat().st_mode) == 0o2770
    assert stat.S_IMODE(copied_runner.stat().st_mode) == 0o770
    assert stat.S_IMODE(copied_venv.stat().st_mode) & 0o007 == 0
    assert stat.S_IMODE(copied_runner.stat().st_mode) & 0o007 == 0


@pytest.fixture
def repo_test_execution_tree(tmp_path, monkeypatch):
    """Real issued-checkout validation and launches, without requiring root."""
    roots = tmp_path / "repo-test-checkouts"
    roots.mkdir()
    homes = tmp_path / "homes"
    homes.mkdir()
    monkeypatch.setattr(worker_exec, "REPO_TEST_CHECKOUT_ROOT", roots)
    monkeypatch.setattr(worker_exec, "HOME_ROOT", homes)
    monkeypatch.setattr(worker_exec, "get_identities", lambda: SimpleNamespace(
        mimir_uid=os.getuid(), worklink_uid=os.getuid(), worklink_gid=os.getgid(),
    ))
    monkeypatch.setattr(
        worker_exec, "_drop_launch_worker",
        lambda fd, *_args: (os.setsid(), os.fchdir(fd)),
    )

    def issue(attempt):
        source = roots / ("a" * 64) / f"41-{attempt}" / "checkout"
        source.mkdir(parents=True)
        source.parent.chmod(0o700)
        source.chmod(0o2770)
        (source / "tracked").write_text("source\n")
        return source

    def request(source, operation="launch"):
        observed = source.stat()
        return {
            "version": 1, "op": operation,
            "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
            "issue": 41, "attempt": int(source.parent.name.split("-")[1]),
            "device": observed.st_dev, "inode": observed.st_ino,
        }

    def launch(source, command, *, timeout=5, connection=None):
        identifier = str(uuid.uuid4())
        payload = {
            **request(source), "id": identifier,
            "argv": ["/bin/sh", "-c", command],
            "env": {"PATH": "/usr/bin:/bin"}, "projections": [],
            "home_projection_profile": "none", "retirement": "process",
            "timeout_s": timeout, "stdout_limit": 4096, "stderr_limit": 4096,
        }
        connection = connection or Mock()
        with (tmp_path / f"{identifier}.out").open("w+b") as stdout, (
            tmp_path / f"{identifier}.err"
        ).open("w+b") as stderr:
            fds = [os.open(source, os.O_RDONLY | os.O_DIRECTORY), stdout.fileno(), stderr.fileno()]
            try:
                worker_exec._handle_launch(connection, payload, fds)
            finally:
                os.close(fds[0])
            stdout.seek(0)
            output = stdout.read()
        packets = [json.loads(call.args[0]) for call in connection.send.call_args_list]
        assert packets[-1]["status"] == "terminal"
        assert not (homes / identifier).exists()
        return packets[-1], output

    return SimpleNamespace(issue=issue, request=request, launch=launch, homes=homes)


@pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="requires Linux procfs")
def test_repo_test_launches_share_one_execution_tree_and_isolate_calls(repo_test_execution_tree):
    fixture = repo_test_execution_tree
    source, other = fixture.issue(1), fixture.issue(2)
    controller = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(controller, fcntl.LOCK_SH)
        first, _ = fixture.launch(source, (
            "mkdir -p tests/mcp/node_modules target; "
            "echo installed > tests/mcp/node_modules/x; echo built > target/artifact; "
            "chmod +x tracked; echo home-only > \"$HOME/private\""
        ))
        assert first["exit_code"] == 0
        worker_exec._sweep_repo_test_execution_trees()
        second, _ = fixture.launch(source, (
            "test -f tests/mcp/node_modules/x && test -f target/artifact && "
            "test -x tracked && test ! -e \"$HOME/private\""
        ))
        assert second["exit_code"] == 0
        assert first["id"] != second["id"]
        isolated, _ = fixture.launch(other, "test ! -e tests/mcp/node_modules/x && test ! -e target")
        assert isolated["exit_code"] == 0
        assert not (source / "tests").exists()
        assert not (source / "target").exists()
        assert source.stat().st_uid == os.getuid()
        assert not (source / "tracked").stat().st_mode & stat.S_IXUSR
        boundary = worker_exec._repo_test_execution_boundary(controller)
        assert (boundary / "project").stat().st_uid == os.getuid()
        fcntl.flock(controller, fcntl.LOCK_UN)
        worker_exec._handle_close_repo_test(Mock(), fixture.request(source, "close_repo_test"), [controller])
        assert not boundary.exists()
        # Close is idempotent and late launches are denied, rather than creating
        # a fresh tree after the controller has already cleaned up.
        worker_exec._handle_close_repo_test(Mock(), fixture.request(source, "close_repo_test"), [controller])
        with pytest.raises(RuntimeError, match="checkout is closed"):
            fixture.launch(source, "exit 0")
    finally:
        os.close(controller)
    worker_exec._sweep_repo_test_execution_trees()
    assert not list(fixture.homes.iterdir())


@pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="requires Linux procfs")
@pytest.mark.parametrize("command,timeout", [("exit 0", 5), ("exit 7", 5), ("sleep 30", 0.05)])
def test_repo_test_execution_tree_closes_after_terminal_results(repo_test_execution_tree, command, timeout):
    fixture = repo_test_execution_tree
    source = fixture.issue(1)
    fd = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_SH)
        terminal, _ = fixture.launch(source, command, timeout=timeout)
        assert terminal["timed_out"] == (timeout < 1)
        boundary = worker_exec._repo_test_execution_boundary(fd)
        assert boundary.exists()
        fcntl.flock(fd, fcntl.LOCK_UN)
        worker_exec._handle_close_repo_test(Mock(), fixture.request(source, "close_repo_test"), [fd])
        assert not boundary.exists()
    finally:
        os.close(fd)


@pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="requires Linux procfs")
def test_repo_test_execution_tree_sweep_waits_for_controller_and_launch(repo_test_execution_tree, monkeypatch):
    fixture = repo_test_execution_tree
    source = fixture.issue(1)
    controller = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    launch = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(controller, fcntl.LOCK_SH)
        fcntl.flock(launch, fcntl.LOCK_SH)
        project_fd = worker_exec._execution_checkout_fd(
            ["npm"], launch, fixture.homes / "unused",
            checkout_root=worker_exec.REPO_TEST_CHECKOUT_ROOT,
        )
        os.close(project_fd)
        boundary = worker_exec._repo_test_execution_boundary(controller)
        worker_exec._sweep_repo_test_execution_trees()
        assert boundary.exists()
        os.close(controller)  # abrupt controller loss, no cleanup hook
        controller = -1
        worker_exec._sweep_repo_test_execution_trees()
        assert boundary.exists()
        with pytest.raises(BlockingIOError):
            worker_exec._handle_close_repo_test(Mock(), fixture.request(source, "close_repo_test"), [launch])
        assert boundary.exists()
        os.close(launch)
        launch = -1
        worker_exec._sweep_repo_test_execution_trees()
        assert not boundary.exists()
        worker_exec._sweep_repo_test_execution_trees()
    finally:
        for fd in (controller, launch):
            if fd >= 0:
                os.close(fd)


@pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="requires Linux procfs")
def test_repo_test_running_launch_activity_survives_controller_snapshot_removal(
    repo_test_execution_tree, tmp_path, monkeypatch,
):
    import shlex

    fixture = repo_test_execution_tree
    source = fixture.issue(1)
    controller = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    fcntl.flock(controller, fcntl.LOCK_SH)
    boundary = worker_exec._repo_test_execution_boundary(controller)
    release = tmp_path / "release-launch"
    real_wait = worker_exec._wait_with_output_limits
    swept = []

    def wait(proc, *args):
        nonlocal controller
        try:
            assert proc.poll() is None
            assert (boundary / "project/tracked").exists()
            os.close(controller)
            controller = -1
            # Model checkout cleanup after controller loss. The source-inode
            # launch lease can no longer protect the tree: only the activity
            # lock acquired by the real _handle_launch path can stop this sweep.
            shutil.rmtree(source.parent)
            worker_exec._sweep_repo_test_execution_trees()
            assert (boundary / "project/tracked").exists()
            assert proc.poll() is None
            swept.append(True)
        finally:
            release.touch()
        return real_wait(proc, *args)

    monkeypatch.setattr(worker_exec, "_wait_with_output_limits", wait)
    try:
        terminal, _ = fixture.launch(source, (
            f"while test ! -f {shlex.quote(str(release))}; do sleep 0.01; done; test -f tracked"
        ))
        assert swept == [True]
        assert terminal["exit_code"] == 0
        assert not terminal["timed_out"]
        assert boundary.exists()
        worker_exec._sweep_repo_test_execution_trees()
        assert not boundary.exists()
    finally:
        if controller >= 0:
            os.close(controller)


@pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="requires Linux procfs")
def test_repo_test_execution_tree_close_refuses_other_checkout_root(repo_test_execution_tree, monkeypatch):
    fixture = repo_test_execution_tree
    source = fixture.issue(1)
    fd = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    try:
        monkeypatch.setattr(worker_exec, "_validate_checkout", lambda *_args: worker_exec.OPENCODE_CHECKOUT_ROOT)
        with pytest.raises(RuntimeError, match="disposable repository snapshot"):
            worker_exec._handle_close_repo_test(Mock(), fixture.request(source, "close_repo_test"), [fd])
        assert not (source.parent / ".execution-closed").exists()
    finally:
        os.close(fd)


def test_repo_test_close_client_transfers_exact_issued_identity(tmp_path, monkeypatch):
    fd = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
    sock = Mock()
    sock.recv.return_value = b'{"status":"closed"}'
    client = WorkerClient(None)
    connect = Mock(return_value=sock)
    monkeypatch.setattr(client, "_connect", connect)
    try:
        client.close_repo_test(fd, issue=41, attempt=7)
        connect.assert_called_once_with(120)
        payload, ancillary = sock.sendmsg.call_args.args
        observed = os.fstat(fd)
        assert json.loads(payload[0]) == {
            "version": 1, "op": "close_repo_test", "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
            "issue": 41, "attempt": 7, "device": observed.st_dev, "inode": observed.st_ino,
        }
        assert ancillary == [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", [fd]))]
        sock.close.assert_called_once()
        sock.recv.return_value = b'{"error":"launch still active"}'
        with pytest.raises(RuntimeError, match="cleanup failed"):
            client.close_repo_test(fd, issue=41, attempt=7)
    finally:
        os.close(fd)


@pytest.mark.parametrize("invalid", ["field", "extra", "fds"])
def test_repo_test_execution_tree_close_rejects_invalid_contract(monkeypatch, invalid):
    request = {
        "version": 1, "op": "close_repo_test", "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
        "issue": 41, "attempt": 7, "device": 1, "inode": 2,
    }
    fds = [17]
    if invalid == "field":
        request.pop("inode")
    elif invalid == "extra":
        request["path"] = "/caller/path"
    else:
        fds = []
    validate = Mock(side_effect=AssertionError("invalid contract reached checkout validation"))
    monkeypatch.setattr(worker_exec, "_validate_checkout", validate)
    with pytest.raises(RuntimeError, match="exact contract"):
        worker_exec._handle_close_repo_test(Mock(), request, fds)
    validate.assert_not_called()


@pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="requires Linux procfs")
def test_repo_test_execution_tree_cancel_retires_launch_before_close(repo_test_execution_tree):
    fixture = repo_test_execution_tree
    source = fixture.issue(1)
    connection = Mock()
    connection.send.side_effect = BrokenPipeError("controller disconnected")
    with pytest.raises(BrokenPipeError):
        fixture.launch(source, "sleep 30", connection=connection)
    fd = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    try:
        boundary = worker_exec._repo_test_execution_boundary(fd)
        assert boundary.exists()
        worker_exec._handle_close_repo_test(Mock(), fixture.request(source, "close_repo_test"), [fd])
        assert not boundary.exists()
    finally:
        os.close(fd)


@pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="requires Linux procfs")
def test_repo_test_execution_tree_lease_handoff_has_no_sweep_gap(repo_test_execution_tree, monkeypatch):
    fixture = repo_test_execution_tree
    source = fixture.issue(1)
    terminal, _ = fixture.launch(source, "echo installed > setup-output")
    assert terminal["exit_code"] == 0
    real_close = os.close
    observed = source.stat()
    swept = False

    def close(fd):
        nonlocal swept
        info = os.fstat(fd)
        real_close(fd)
        if not swept and (info.st_dev, info.st_ino) == (observed.st_dev, observed.st_ino):
            # The controller is gone. Sweep exactly when the received source FD
            # closes, before any subsequent instruction can acquire a new lease.
            swept = True
            worker_exec._sweep_repo_test_execution_trees()

    monkeypatch.setattr(worker_exec.os, "close", close)
    terminal, _ = fixture.launch(source, "test -f setup-output")
    assert swept
    assert terminal["exit_code"] == 0


@pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="requires Linux procfs")
@pytest.mark.parametrize("interruption", ["no_metadata", "partial_metadata", "partial_copy", "missing_source", "replaced_source"])
def test_repo_test_execution_tree_restart_sweep(repo_test_execution_tree, interruption):
    fixture = repo_test_execution_tree
    source = fixture.issue(1)
    fd = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    boundary = worker_exec._repo_test_execution_boundary(fd)
    project_fd = worker_exec._execution_checkout_fd(
        ["npm"], fd, fixture.homes / "unused", checkout_root=worker_exec.REPO_TEST_CHECKOUT_ROOT,
    )
    os.close(project_fd)
    os.close(fd)
    replacement = -1
    if interruption == "no_metadata":
        (boundary / "source.json").unlink()
    elif interruption == "partial_metadata":
        (boundary / "source.json").write_text("{")
    elif interruption == "partial_copy":
        shutil.rmtree(boundary / "project")
    elif interruption in {"missing_source", "replaced_source"}:
        shutil.rmtree(source)
        if interruption == "replaced_source":
            source.mkdir()
            replacement = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
            fcntl.flock(replacement, fcntl.LOCK_SH)
            # Ensure identity mismatch even on a filesystem reusing this inode.
            record = json.loads((boundary / "source.json").read_text())
            record["inode"] = -1
            (boundary / "source.json").write_text(json.dumps(record))
    try:
        worker_exec._sweep_repo_test_execution_trees()
        assert not boundary.exists()
    finally:
        if replacement >= 0:
            os.close(replacement)


@pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="requires Linux procfs")
def test_repo_test_execution_tree_sweep_preserves_active_tree_without_source(repo_test_execution_tree):
    fixture = repo_test_execution_tree
    source = fixture.issue(1)
    fd = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    project_fd = worker_exec._execution_checkout_fd(
        ["npm"], fd, fixture.homes / "unused", checkout_root=worker_exec.REPO_TEST_CHECKOUT_ROOT,
    )
    activity = os.open("..", os.O_RDONLY | os.O_DIRECTORY, dir_fd=project_fd)
    fcntl.flock(activity, fcntl.LOCK_SH)
    boundary = worker_exec._repo_test_execution_boundary(fd)
    os.close(project_fd)
    os.close(fd)
    shutil.rmtree(source)
    try:
        worker_exec._sweep_repo_test_execution_trees()
        assert boundary.exists()
    finally:
        os.close(activity)
    worker_exec._sweep_repo_test_execution_trees()
    assert not boundary.exists()


@pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="requires Linux procfs")
@pytest.mark.parametrize("invalid", [
    "owner", "root", "scope", "attempt", "name", "depth", "boundary_name", "unissued_root",
])
def test_repo_test_execution_tree_sweep_refuses_untrusted_evidence(repo_test_execution_tree, monkeypatch, invalid):
    fixture = repo_test_execution_tree
    source = fixture.issue(1)
    fd = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    boundary = worker_exec._repo_test_execution_boundary(fd)
    project_fd = worker_exec._execution_checkout_fd(
        ["npm"], fd, fixture.homes / "unused", checkout_root=worker_exec.REPO_TEST_CHECKOUT_ROOT,
    )
    os.close(project_fd)
    os.close(fd)
    if invalid == "boundary_name":
        renamed = boundary.with_name("repo-test-not-issued")
        boundary.rename(renamed)
        boundary = renamed
    elif invalid == "owner":
        monkeypatch.setattr(worker_exec.os, "geteuid", lambda: os.getuid() + 1)
    else:
        record = json.loads((boundary / "source.json").read_text())
        parts = list(source.parts)
        if invalid == "root":
            monkeypatch.setattr(worker_exec, "_issued_checkout_relative", lambda _path: (
                worker_exec.OPENCODE_CHECKOUT_ROOT, source.relative_to(worker_exec.REPO_TEST_CHECKOUT_ROOT),
            ))
        elif invalid == "scope":
            parts[-3] = "unissued-scope"
        elif invalid == "attempt":
            parts[-2] = "unissued-attempt"
        elif invalid == "depth":
            parts.append("nested")
        elif invalid == "unissued_root":
            parts = list((fixture.homes / "foreign").parts)
        else:
            parts[-1] = "not-checkout"
        record["path"] = str(Path(*parts))
        (boundary / "source.json").write_text(json.dumps(record))
    worker_exec._sweep_repo_test_execution_trees()
    assert boundary.exists()


@pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="requires Linux procfs")
def test_repo_test_execution_tree_refuses_unlinked_checkout(repo_test_execution_tree):
    fixture = repo_test_execution_tree
    source = fixture.issue(1)
    fd = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    shutil.rmtree(source)
    try:
        with pytest.raises(RuntimeError, match="checkout is closed"):
            worker_exec._execution_checkout_fd(
                ["npm"], fd, fixture.homes / "unused",
                checkout_root=worker_exec.REPO_TEST_CHECKOUT_ROOT,
            )
        assert not list(fixture.homes.iterdir())
    finally:
        os.close(fd)


@pytest.mark.parametrize("identity", [
    "stale-controller-protocol",
    "worklink-executor-v14-exited-worker-cancel",
    "worklink-executor-v15-bounded-control-output",
])
def test_executor_rejects_mismatched_launch_protocol_identity(identity) -> None:
    request = {
        "version": 1,
        "op": "launch",
        "executor_identity": identity,
        "id": str(uuid.uuid4()),
        "issue": 41,
        "attempt": 2,
        "device": 1,
        "inode": 2,
        "argv": ["true"],
        "env": {},
        "projections": [], "home_projection_profile": "none", "retirement": "process",
        "timeout_s": 30,
        "stdout_limit": 100,
        "stderr_limit": 100,
    }

    with pytest.raises(RuntimeError, match=worker_exec._STALE_EXECUTOR_DIAGNOSTIC):
        worker_exec._handle_launch(object(), request, [-1, -1, -1])


def test_leaf_git_environment_trusts_only_the_validated_checkout(tmp_path: Path) -> None:
    checkout = tmp_path / "issued"
    env = {"PATH": "/usr/bin:/bin"}
    worker_exec._leaf_git_environment(env, checkout)
    assert env == {
        "PATH": "/usr/bin:/bin",
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_COUNT": "1",
        "GIT_CONFIG_KEY_0": "safe.directory",
        "GIT_CONFIG_VALUE_0": str(checkout),
    }


@pytest.mark.parametrize("name,value", [
    ("GIT_CONFIG", "/tmp/hostile-config"),
    ("GIT_CONFIG_COUNT", "2"),
    ("GIT_CONFIG_KEY_1", "safe.directory"),
    ("GIT_CONFIG_PARAMETERS", "'safe.directory=*'"),
    ("GIT_CONFIG_GLOBAL", "/tmp/hostile-config"),
])
def test_leaf_git_environment_rejects_supplied_git_config(
    tmp_path: Path, name: str, value: str,
) -> None:
    env = {name: value}
    with pytest.raises(RuntimeError, match="assigned by the executor"):
        worker_exec._leaf_git_environment(env, tmp_path / "issued")
    assert env == {name: value}


@pytest.mark.parametrize("operation,git_config", [
    pytest.param("launch_factory", {}, id="factory-no-credentials"),
    pytest.param("launch_factory", {
        "GIT_CONFIG_COUNT": "1",
        "GIT_CONFIG_KEY_0": "credential.helper",
        "GIT_CONFIG_VALUE_0": "!controller-credential-helper",
    }, id="factory-controller-credentials"),
    pytest.param("launch_path", {}, id="leaf-executor-config"),
    *[
        pytest.param("launch_path", {name: value}, id=f"leaf-refuses-{name}")
        for name, value in [
            ("GIT_CONFIG", "/caller/config"),
            ("GIT_CONFIG_COUNT", "2"),
            ("GIT_CONFIG_KEY_1", "safe.directory"),
            ("GIT_CONFIG_VALUE_1", "*"),
            ("GIT_CONFIG_PARAMETERS", "'safe.directory=*'"),
            ("GIT_CONFIG_GLOBAL", "/caller/config"),
            ("GIT_CONFIG_NOSYSTEM", "0"),
        ]
    ],
])
@pytest.mark.parametrize("gate_scratch", [False, True])
def test_path_launch_git_environment_at_spawn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    operation: str, git_config: dict[str, str], gate_scratch: bool,
) -> None:
    """Exercise real launch wiring without root, Linux uid drops, or a child."""
    checkout = tmp_path / "issued"
    checkout.mkdir()
    identifier = str(uuid.uuid4())
    supplied = {"PATH": "/usr/bin:/bin", "CUSTOM": "preserved", **git_config}
    scratch = tmp_path / "scratch"
    if gate_scratch:
        supplied.update(TMPDIR=str(scratch), WORKLINK_GATE_SCRATCH=str(scratch))
    request = {
        "version": 1, "op": operation,
        "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
        "id": identifier, "issue": 41, "attempt": 2,
        "path": str(checkout), "run_uid": worker_exec.get_identities().worklink_uid,
        "argv": ["worker"], "env": supplied.copy(), "projections": [], "home_projection_profile": "none", "retirement": "process",
        "timeout_s": 5, "stdout_limit": 4096, "stderr_limit": 4096,
    }
    homes = tmp_path / "homes"
    homes.mkdir()
    monkeypatch.setattr(worker_exec, "HOME_ROOT", homes)
    leaf_open = Mock(side_effect=lambda _request: os.open(checkout, os.O_RDONLY | os.O_DIRECTORY))
    factory_open = Mock(side_effect=lambda _request, **_kw: os.open(checkout, os.O_RDONLY | os.O_DIRECTORY))
    monkeypatch.setattr(worker_exec, "_open_path_checkout", leaf_open)
    monkeypatch.setattr(worker_exec, "_open_factory_checkout", factory_open)
    monkeypatch.setattr(worker_exec.os, "chown", lambda *args: None)
    monkeypatch.setattr(worker_exec, "_drop_worker", lambda *args: None)
    monkeypatch.setattr(worker_exec, "_drop_factory", lambda *args: None)
    monkeypatch.setattr(worker_exec, "_execution_checkout_fd", lambda _cmd, fd, _home, **_kw: os.dup(fd))
    # Only the supervisor transport is stubbed; _handle_launch and the Git
    # environment helper remain real. No platform-specific socket is needed.
    monkeypatch.setattr(worker_exec.socket, "socketpair", lambda *args: (
        Mock(fileno=Mock(return_value=123)), Mock(fileno=Mock(return_value=124)),
    ))
    spawned = []

    def spawn(_command, **kwargs):
        if gate_scratch:
            assert not scratch.exists()
            kwargs["preexec_fn"]()
            assert scratch.is_dir()
        spawned.append(kwargs["env"].copy())
        return SimpleNamespace(pid=123, returncode=0)

    def wait(proc, *args):
        if isinstance(proc, worker_exec._FactoryProcess):
            proc.done.set()
        return 0, False, False, 0, 0

    monkeypatch.setattr(worker_exec.subprocess, "Popen", spawn)
    monkeypatch.setattr(worker_exec, "_wait_with_output_limits", wait)
    refused = operation == "launch_path" and bool(git_config)
    with (tmp_path / "stdout").open("w+b") as stdout, (tmp_path / "stderr").open("w+b") as stderr:
        fds = [stdout.fileno(), stderr.fileno()]
        try:
            if refused:
                with pytest.raises(RuntimeError, match="assigned by the executor"):
                    worker_exec._handle_launch(Mock(), request, fds)
                assert spawned == []
            else:
                worker_exec._handle_launch(Mock(), request, fds)
                expected = {**supplied, "HOME": str(homes / identifier)}
                if operation == "launch_path":
                    expected.update({
                        "GIT_CONFIG_NOSYSTEM": "1",
                        "GIT_CONFIG_GLOBAL": os.devnull,
                        "GIT_CONFIG_COUNT": "1",
                        "GIT_CONFIG_KEY_0": "safe.directory",
                        "GIT_CONFIG_VALUE_0": request["path"],
                    })
                assert spawned == [expected]
        finally:
            if len(fds) == 3:
                os.close(fds[0])
    (leaf_open if operation == "launch_path" else factory_open).assert_called_once()
    (factory_open if operation == "launch_path" else leaf_open).assert_not_called()
    assert request["env"] == supplied
    assert identifier not in worker_exec._jobs
    assert identifier not in worker_exec._launching
    assert not (homes / identifier).exists()


@pytest.mark.parametrize("operation", ["launch_path", "launch_factory", "launch_factory_control"])
def test_gate_scratch_is_created_only_after_worker_drop(tmp_path, monkeypatch, operation):
    scratch = tmp_path / "gate-scratch"
    drops = []

    def dropped(*args):
        assert not scratch.exists()
        drops.append(args)

    monkeypatch.setattr(worker_exec, "_drop_worker", dropped)
    monkeypatch.setattr(worker_exec, "_drop_factory", dropped)
    worker_exec._drop_launch_worker(123, tmp_path, operation, {
        "TMPDIR": str(scratch), "WORKLINK_GATE_SCRATCH": str(scratch),
    })
    assert drops == ([(123, tmp_path)] if operation == "launch_factory" else [(123,)])
    assert scratch.is_dir()
    assert stat.S_IMODE(scratch.stat().st_mode) == 0o700


@pytest.mark.parametrize("operation,handler", [
    ("launch_path", "_handle_launch"),
    ("launch_factory", "_handle_launch_factory"),
])
def test_executor_dispatches_path_launch_through_the_connection_handler(
    monkeypatch: pytest.MonkeyPatch, operation: str, handler: str,
) -> None:
    identifier = str(uuid.uuid4())
    request = {"version": 1, "op": operation, "id": identifier}
    dispatched: list[tuple[dict[str, object], list[int]]] = []

    class Connection:
        def recvmsg(self, *args: object) -> tuple[bytes, list[object], int, None]:
            return json.dumps(request).encode(), [], 0, None

        def send(self, _data: bytes) -> None:
            raise AssertionError("dispatch must not return an error")

        def close(self) -> None:
            pass

    def handle(_connection: object, observed: dict[str, object], fds: list[int]) -> None:
        dispatched.append((observed, fds))

    monkeypatch.setattr(worker_exec, handler, handle)
    worker_exec.handle_connection(Connection())

    assert dispatched == [(request, [])]


def test_executor_rejects_fd_count_and_extra_request_fields() -> None:
    identifier = str(uuid.uuid4())
    payload = json.dumps({"version": 1, "op": "launch", "id": identifier, "uid": 0}).encode()

    class Connection:
        responses: list[dict[str, object]] = []

        def recvmsg(self, *args: object) -> tuple[bytes, list[object], int, None]:
            return payload, [], 0, None

        def send(self, data: bytes, flags: int = 0) -> None:
            assert flags == socket.MSG_DONTWAIT
            self.responses.append(json.loads(data))

        def close(self) -> None:
            pass

    connection = Connection()
    worker_exec.handle_connection(connection)
    assert "exact contract and three FDs" in connection.responses[0]["error"]
    assert "path" not in worker_exec._LAUNCH_FIELDS
    assert "uid" not in worker_exec._LAUNCH_FIELDS


@pytest.mark.parametrize("field,value", [("issue", 0), ("attempt", -1), ("issue", "41")])
def test_executor_requires_positive_integer_issue_and_attempt(
    field: str, value: object
) -> None:
    request = {"issue": 41, "attempt": 2, field: value}

    with pytest.raises(RuntimeError, match="positive integer"):
        worker_exec._positive_integer(request, field)


def test_executor_authenticates_mimir_peer_before_dispatch(monkeypatch, tmp_path: Path) -> None:
    threads = Mock()
    responses: list[dict[str, object]] = []

    class Connection:
        closed = False

        def getsockopt(self, *args: object) -> bytes:
            return struct.pack("3i", 12, 999, 999)

        def send(self, payload: bytes) -> None:
            responses.append(json.loads(payload))

        def close(self) -> None:
            self.closed = True

    connection = Connection()

    class Listener:
        accepted = False

        def bind(self, path: str) -> None:
            pass

        def listen(self, count: int) -> None:
            pass

        def accept(self) -> tuple[Connection, None]:
            if not self.accepted:
                self.accepted = True
                return connection, None
            raise RuntimeError("stop")

    monkeypatch.setattr(socket, "SO_PEERCRED", getattr(socket, "SO_PEERCRED", 17), raising=False)
    monkeypatch.setattr(socket, "socket", lambda *args: Listener())
    monkeypatch.setattr(
        worker_exec,
        "get_identities",
        lambda: SimpleNamespace(mimir_uid=1001, worklink_uid=1002, worklink_gid=1002),
    )
    monkeypatch.setattr(worker_exec, "HOME_ROOT", tmp_path / "homes")
    monkeypatch.setattr(worker_exec.os, "chown", lambda *args: None)
    monkeypatch.setattr(worker_exec.os, "chmod", lambda *args: None)
    monkeypatch.setattr(worker_exec.threading, "Thread", threads)
    with pytest.raises(RuntimeError, match="stop"):
        worker_exec.serve(tmp_path / "socket")
    assert connection.closed
    # The maintenance thread starts independently of peer authentication, but
    # an unauthorized connection must never get a dispatch thread.
    assert threads.call_args_list == [
        call(target=worker_exec._repo_test_execution_sweeper, daemon=True),
    ]
    threads.return_value.start.assert_called_once_with()
    assert responses == [{
        "id": None,
        "error": "worker executor refused peer uid 999; required mimir uid is 1001",
    }]


@pytest.mark.parametrize("inherited_umask", [0o000, 0o022, 0o077])
def test_drop_worker_uses_irreversible_identity_sequence(
    tmp_path, monkeypatch, synthetic_worklink_identities, inherited_umask
) -> None:
    """The real drop sets worker umask 002, independent of controller startup."""
    events: list[object] = []
    real_umask = os.umask

    def record_umask(mode):
        events.append(("umask", mode))
        return real_umask(mode)

    class Libc:
        def prctl(self, *args: object) -> int:
            events.append(("prctl", args[0], args[1]))
            return 0

    monkeypatch.setattr(worker_exec.ctypes, "CDLL", lambda *args, **kwargs: Libc())
    monkeypatch.setattr(worker_exec, "_set_capabilities", lambda caps: events.append(("caps", set(caps))))
    monkeypatch.setattr(worker_exec, "_last_capability", lambda: 2)
    monkeypatch.setattr(worker_exec.os, "setgroups", lambda groups: events.append(("groups", groups)))
    monkeypatch.setattr(worker_exec.os, "setresgid", lambda *ids: events.append(("gid", ids)), raising=False)
    monkeypatch.setattr(worker_exec.os, "setresuid", lambda *ids: events.append(("uid", ids)), raising=False)
    monkeypatch.setattr(worker_exec.os, "umask", record_umask)
    monkeypatch.setattr(worker_exec.os, "setsid", lambda: events.append(("setsid",)))
    monkeypatch.setattr(worker_exec.os, "fchdir", lambda fd: events.append(("cwd", fd)))
    monkeypatch.setattr(worker_exec, "_verify_worker_identity", lambda: events.append(("verify",)))
    previous_umask = real_umask(inherited_umask)
    try:
        worker_exec._drop_worker(9)
        directory = tmp_path / "worker-created"
        directory.mkdir(mode=0o777)
        file = directory / "pre-commit"
        file.write_text("worker-created hook\n")
    finally:
        real_umask(previous_umask)
    # The controller needs write+execute on worker-created directories to unlink
    # their entries, while world-write must remain disabled.
    assert stat.S_IMODE(directory.stat().st_mode) == 0o775
    assert stat.S_IMODE(file.stat().st_mode) == 0o664
    worker_uid = synthetic_worklink_identities.worklink_uid
    worker_gid = synthetic_worklink_identities.worklink_gid
    assert ("groups", []) in events
    assert ("gid", (worker_gid, worker_gid, worker_gid)) in events
    assert ("uid", (worker_uid, worker_uid, worker_uid)) in events
    assert [event for event in events if event[0] == "umask"] == [("umask", 0o002)]
    assert events.index(("groups", [])) < events.index(
        ("gid", (worker_gid, worker_gid, worker_gid))
    )
    assert events.index(("gid", (worker_gid, worker_gid, worker_gid))) < events.index(
        ("uid", (worker_uid, worker_uid, worker_uid))
    )
    assert events[-1] == ("verify",)
    assert events.count(("caps", set())) == 1


def test_daemon_sets_umask_before_initialization(monkeypatch) -> None:
    masks = []
    monkeypatch.setattr(worker_exec.os, "umask", masks.append)
    monkeypatch.delattr(worker_exec.socket, "SO_PEERCRED", raising=False)
    with pytest.raises(RuntimeError, match="requires Linux SO_PEERCRED"):
        worker_exec.serve()
    assert masks == [0o022]


def test_worker_identity_verifier_rejects_any_retained_authority(
    monkeypatch, synthetic_worklink_identities
) -> None:
    worker_uid = synthetic_worklink_identities.worklink_uid
    worker_gid = synthetic_worklink_identities.worklink_gid
    monkeypatch.setattr(
        worker_exec.os, "getresuid", lambda: (worker_uid,) * 3, raising=False
    )
    monkeypatch.setattr(
        worker_exec.os, "getresgid", lambda: (worker_gid,) * 3, raising=False
    )
    monkeypatch.setattr(worker_exec.os, "getgroups", lambda: [])
    clean = {
        "CapInh": "0", "CapPrm": "0", "CapEff": "0", "CapAmb": "0",
        "CapBnd": "0", "NoNewPrivs": "1",
    }
    monkeypatch.setattr(worker_exec, "_status_fields", lambda: clean)
    worker_exec._verify_worker_identity()
    monkeypatch.setattr(worker_exec, "_status_fields", lambda: {**clean, "CapBnd": "1"})
    with pytest.raises(RuntimeError, match="capabilities"):
        worker_exec._verify_worker_identity()


@pytest.mark.parametrize("exited", [False, True], ids=["active", "exited"])
def test_duplicate_worker_id_is_refused_before_popen_without_touching_live_job(
    monkeypatch: pytest.MonkeyPatch, exited: bool,
) -> None:
    identifier = str(uuid.uuid4())

    class Incumbent:
        pass

    incumbent = Incumbent()
    request = {
        "version": 1,
        "op": "launch",
        "executor_identity": worker_exec.EXECUTOR_PROTOCOL_IDENTITY,
        "id": identifier,
        "issue": 41,
        "attempt": 2,
        "device": 0,
        "inode": 0,
        "argv": ["worker"],
        "env": {},
        "projections": [], "home_projection_profile": "none", "retirement": "process",
        "timeout_s": 1,
        "stdout_limit": 100,
        "stderr_limit": 100,
    }
    monkeypatch.setattr(worker_exec, "_validate_checkout", lambda *args: None)
    monkeypatch.setattr(
        worker_exec.subprocess,
        "Popen",
        lambda *args, **kwargs: pytest.fail("duplicate launch reached Popen"),
    )
    with worker_exec._jobs_lock:
        if exited:
            worker_exec._exited.add(identifier)
        else:
            worker_exec._jobs[identifier] = incumbent  # type: ignore[assignment]
    try:
        with pytest.raises(RuntimeError, match="already exited" if exited else "already active"):
            worker_exec._handle_launch(object(), request, [0, 1, 2])  # type: ignore[arg-type]
        with worker_exec._jobs_lock:
            if exited:
                assert identifier in worker_exec._exited
                assert identifier not in worker_exec._jobs
            else:
                assert worker_exec._jobs[identifier] is incumbent
    finally:
        with worker_exec._jobs_lock:
            worker_exec._jobs.pop(identifier, None)
            worker_exec._exited.discard(identifier)


@pytest.mark.skipif(sys.platform != "linux", reason="Linux factory executor uses SOCK_SEQPACKET")
@pytest.mark.asyncio
async def test_cancel_never_issued_identifier_fails_closed(monkeypatch) -> None:
    from mimir_cultivate.worklink.worker_client import WorkerClient

    identifier = str(uuid.uuid4())
    client_sock, executor_sock = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    monkeypatch.setattr(WorkerClient, "_connect", lambda *args: client_sock)
    terminate = Mock(side_effect=AssertionError("unknown cancel reached a process"))
    monkeypatch.setattr(worker_exec, "_terminate_process_group", terminate)
    thread = threading.Thread(target=worker_exec.handle_connection, args=(executor_sock,))
    thread.start()
    try:
        with pytest.raises(RuntimeError, match="^unknown worker id$"):
            await asyncio.wait_for(WorkerClient(None).cancel(identifier), 5)
        terminate.assert_not_called()
    finally:
        client_sock.close()
        thread.join(5)
        assert not thread.is_alive()


def test_terminal_waits_for_in_group_writers_before_cleanup(tmp_path: Path, monkeypatch) -> None:
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    checkout_fd = os.open(checkout, os.O_RDONLY | os.O_DIRECTORY)
    stdout_path = tmp_path / "stdout.log"
    stderr_path = tmp_path / "stderr.log"
    stdout_write = os.open(stdout_path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
    stderr_write = os.open(stderr_path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
    identifier = str(uuid.uuid4())
    responses: list[dict[str, object]] = []
    events: list[str] = []

    class Connection:
        def send(self, payload: bytes) -> None:
            response = json.loads(payload)
            responses.append(response)
            events.append(str(response["status"]))

    monkeypatch.setattr(worker_exec, "HOME_ROOT", tmp_path / "homes")
    worker_exec.HOME_ROOT.mkdir()
    monkeypatch.setattr(worker_exec, "_validate_checkout", lambda *args: None)
    monkeypatch.setattr(worker_exec.os, "chown", lambda *args, **kwargs: None)

    def enter_group(fd: int) -> None:
        os.setsid()
        os.fchdir(fd)

    monkeypatch.setattr(worker_exec, "_drop_worker", enter_group)
    cleanup_home = worker_exec._cleanup_home

    def observed_cleanup(home: Path) -> None:
        pid = int(responses[0]["pid"])
        assert not worker_exec._process_group_has_live_members(pid)
        assert stdout_path.read_bytes() == b"ready"
        events.append("cleanup")
        cleanup_home(home)

    monkeypatch.setattr(worker_exec, "_cleanup_home", observed_cleanup)
    monitor = worker_exec._wait_with_output_limits

    def after_leader_exit(proc, *args):
        # Deadline enforcement has its own controlled test. Here the protocol
        # ceiling owns interpreter startup; retain the real group cleanup path.
        proc.wait()
        return monitor(proc, *args)

    monkeypatch.setattr(worker_exec, "_wait_with_output_limits", after_leader_exit)
    request = {
        "version": 1,
        "op": "launch",
        "executor_identity": worker_exec.EXECUTOR_PROTOCOL_IDENTITY,
        "id": identifier,
        "issue": 41,
        "attempt": 2,
        "device": 0,
        "inode": 0,
        "argv": [
            sys.executable,
            "-c",
            "import os, signal; r,w=os.pipe(); pid=os.fork(); "
            "exec(\"if pid == 0:\\n"
            " signal.signal(signal.SIGTERM, signal.SIG_IGN)\\n"
            " os.write(1, b'ready')\\n"
            " os.write(w, b'R')\\n"
            " while True: signal.pause()\\n"
            "else:\\n"
            " assert os.read(r, 1) == b'R'\\n\")",
        ],
        "env": {"PATH": "/usr/bin:/bin"},
        "projections": [], "home_projection_profile": "none", "retirement": "process",
        "timeout_s": 5,
        "stdout_limit": 100,
        "stderr_limit": 100,
    }
    fds = [checkout_fd, stdout_write, stderr_write]
    try:
        worker_exec._handle_launch(Connection(), request, fds)
        assert events == ["started", "cleanup", "terminal"]
        assert responses[-1]["exit_code"] == 0
        assert not (tmp_path / "homes" / identifier).exists()
        assert stderr_path.read_bytes() == b""
    finally:
        if responses:
            try:
                os.killpg(int(responses[0]["pid"]), signal.SIGKILL)
            except ProcessLookupError:
                pass
        for fd in fds:
            if fd >= 0:
                try:
                    os.close(fd)
                except OSError:
                    pass


def test_executor_enforces_worker_deadline(tmp_path: Path, monkeypatch) -> None:
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    checkout_fd = os.open(checkout, os.O_RDONLY | os.O_DIRECTORY)
    stdout_write = os.open(tmp_path / "stdout.log", os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
    stderr_write = os.open(tmp_path / "stderr.log", os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
    identifier = str(uuid.uuid4())
    responses: list[dict[str, object]] = []
    waits: list[float | None] = []

    class Connection:
        def send(self, payload: bytes) -> None:
            responses.append(json.loads(payload))

    class Process:
        pid = 4321
        returncode: int | None = None

        def wait(self, timeout: float | None = None) -> int:
            waits.append(timeout)
            if timeout is not None:
                raise subprocess.TimeoutExpired(["worker"], timeout)
            assert self.returncode is not None
            return self.returncode

        def poll(self) -> int | None:
            return self.returncode

    process = Process()
    monkeypatch.setattr(worker_exec, "HOME_ROOT", tmp_path / "homes")
    worker_exec.HOME_ROOT.mkdir()
    monkeypatch.setattr(worker_exec, "_validate_checkout", lambda *args: None)
    monkeypatch.setattr(worker_exec, "_project_home", lambda *args: None)
    monkeypatch.setattr(worker_exec.os, "chown", lambda *args, **kwargs: None)
    monkeypatch.setattr(worker_exec.os, "chmod", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        worker_exec,
        "_execution_checkout_fd",
        lambda _command, anchored_fd, _home, **_kwargs: os.dup(anchored_fd),
    )
    monkeypatch.setattr(worker_exec.subprocess, "Popen", lambda *args, **kwargs: process)

    def terminate(observed: Process, timeout_s: float = 5.0) -> None:
        assert observed is process
        process.returncode = -signal.SIGKILL
        process.wait()

    monkeypatch.setattr(worker_exec, "_terminate_process_group", terminate)
    times = iter((0.0, 100.0))
    monkeypatch.setattr(worker_exec.time, "monotonic", lambda: next(times))
    request = {
        "version": 1,
        "op": "launch",
        "executor_identity": worker_exec.EXECUTOR_PROTOCOL_IDENTITY,
        "id": identifier,
        "issue": 41,
        "attempt": 2,
        "device": 0,
        "inode": 0,
        "argv": ["worker"],
        "env": {},
        "projections": [], "home_projection_profile": "none", "retirement": "process",
        "timeout_s": 0.25,
        "stdout_limit": 100,
        "stderr_limit": 100,
    }
    fds = [checkout_fd, stdout_write, stderr_write]
    try:
        worker_exec._handle_launch(Connection(), request, fds)
        assert waits == [None]
        assert responses[-1] == {
            "id": identifier,
            "status": "terminal",
            "exit_code": -signal.SIGKILL,
            "timed_out": True,
            "output_overflow": False,
            "stdout_bytes": 0,
            "stderr_bytes": 0,
            "children_reaped": False,
        }
    finally:
        for fd in fds:
            if fd >= 0:
                try:
                    os.close(fd)
                except OSError:
                    pass


def test_executor_truncates_and_terminates_on_output_overflow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stdout_path = tmp_path / "stdout.log"
    stderr_path = tmp_path / "stderr.log"
    stdout_fd = os.open(stdout_path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
    stderr_fd = os.open(stderr_path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
    os.write(stdout_fd, b"overflow")

    class Process:
        pid = 4321
        returncode: int | None = None

        def poll(self) -> int | None:
            return self.returncode

    process = Process()

    def terminate(observed: Process, timeout_s: float = 5.0) -> None:
        assert observed is process
        process.returncode = -signal.SIGKILL

    monkeypatch.setattr(worker_exec, "_terminate_process_group", terminate)
    try:
        assert worker_exec._wait_with_output_limits(
            process, 30, stdout_fd, 4, stderr_fd, 4
        ) == (-signal.SIGKILL, False, True, 8, 0)
        assert stdout_path.read_bytes() == b"over"
    finally:
        os.close(stdout_fd)
        os.close(stderr_fd)



def test_arm_parent_death_signal_closes_pre_prctl_race(monkeypatch) -> None:
    calls: list[tuple[int, int, int, int, int]] = []

    class Libc:
        def prctl(self, *args: int) -> int:
            calls.append(args)
            return 0

    monkeypatch.setattr(worker_exec.ctypes, "CDLL", lambda *args, **kwargs: Libc())
    monkeypatch.setattr(worker_exec.os, "getppid", lambda: 99)
    exits: list[int] = []
    monkeypatch.setattr(worker_exec.os, "_exit", lambda code: exits.append(code))

    worker_exec._arm_parent_death_signal(100)

    if sys.platform.startswith("linux"):
        assert calls == [(1, signal.SIGKILL, 0, 0, 0)]
        assert exits == [128 + signal.SIGKILL]
    else:
        # No portable PDEATHSIG equivalent exists. Launch remains available, with
        # controller cancellation/reaping but no sudden-parent-death guarantee.
        assert calls == []
        assert exits == []


def test_arm_parent_death_signal_is_noop_off_linux(monkeypatch) -> None:
    monkeypatch.setattr(worker_exec, "sys", SimpleNamespace(platform="darwin"))
    monkeypatch.setattr(
        worker_exec.ctypes,
        "CDLL",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("non-Linux fallback must not load libc prctl")
        ),
    )

    worker_exec._arm_parent_death_signal(100)


@pytest.mark.parametrize("error", [errno.EPERM, errno.ESRCH, errno.EINVAL], ids=["EPERM", "ESRCH", "EINVAL"])
def test_terminate_process_group_sigterm_guard(monkeypatch, error) -> None:
    failure = OSError(error, os.strerror(error))
    killpg = Mock(side_effect=failure)
    wait = Mock(return_value=True)
    monkeypatch.setattr(worker_exec.os, "killpg", killpg)
    monkeypatch.setattr(worker_exec, "_wait_process_group", wait)
    monkeypatch.setattr(worker_exec, "_process_group_has_live_members", Mock(return_value=False))

    if error == errno.EINVAL:
        with pytest.raises(OSError) as raised:
            worker_exec._terminate_process_group_pid(4321, timeout_s=0)
        assert raised.value is failure
        wait.assert_not_called()
    else:
        assert worker_exec._terminate_process_group_pid(4321, timeout_s=0) is None
        wait.assert_called_once()
        assert wait.call_args.args[0] == 4321
    killpg.assert_called_once_with(4321, signal.SIGTERM)


@pytest.mark.parametrize("error", [errno.EPERM, errno.ESRCH, errno.EINVAL], ids=["EPERM", "ESRCH", "EINVAL"])
def test_terminate_process_group_sigkill_guard(monkeypatch, error) -> None:
    failure = OSError(error, os.strerror(error))
    killpg = Mock(side_effect=[None, failure])
    wait = Mock(side_effect=[False, True])
    monkeypatch.setattr(worker_exec.os, "killpg", killpg)
    monkeypatch.setattr(worker_exec, "_wait_process_group", wait)
    monkeypatch.setattr(worker_exec, "_process_group_has_live_members", Mock(return_value=True))

    if error == errno.EINVAL:
        with pytest.raises(OSError) as raised:
            worker_exec._terminate_process_group_pid(4321, timeout_s=0)
        assert raised.value is failure
        assert wait.call_count == 1
    else:
        assert worker_exec._terminate_process_group_pid(4321, timeout_s=0) is None
        assert wait.call_count == 2
        assert all(args.args[0] == 4321 for args in wait.call_args_list)
    assert killpg.call_args_list == [call(4321, signal.SIGTERM), call(4321, signal.SIGKILL)]


def test_process_group_cancellation_reports_unreapable_member(monkeypatch) -> None:
    waits: list[tuple[int, float]] = []
    signals: list[int] = []

    monkeypatch.setattr(
        worker_exec,
        "_wait_process_group",
        lambda process_group, deadline: (
            waits.append((process_group, deadline)) or False
        ),
    )
    monkeypatch.setattr(
        worker_exec, "_process_group_has_live_members", lambda _process_group: True
    )
    monkeypatch.setattr(
        worker_exec.os,
        "killpg",
        lambda _process_group, sent_signal: signals.append(sent_signal),
    )

    with pytest.raises(RuntimeError, match="still has live members after SIGKILL"):
        worker_exec._terminate_process_group_pid(4321, timeout_s=0)

    assert signals == [signal.SIGTERM, signal.SIGKILL]
    assert len(waits) == 2
    assert all(deadline is not None for _process_group, deadline in waits)


@pytest.fixture
def factory_request(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    root = tmp_path / ".worklink"
    checkout = root / "repo" / "41-2" / "checkout"
    checkout.mkdir(parents=True)
    root.chmod(0o755)
    (root / "repo").chmod(0o755)
    checkout.parent.chmod(0o2700)
    checkout.chmod(0o2770)
    worker_uid = worker_exec.get_identities().worklink_uid
    monkeypatch.setattr(worker_exec, "get_identities", lambda: SimpleNamespace(
        mimir_uid=os.getuid(), worklink_uid=worker_uid, worklink_gid=os.getgid(),
    ))
    monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(root))
    monkeypatch.setattr(worker_exec, "HOME_ROOT", tmp_path / "homes")
    worker_exec.HOME_ROOT.mkdir()
    return {
        "version": 1, "op": "launch_factory",
        "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
        "id": str(uuid.uuid4()), "issue": 41, "attempt": 2,
        "path": str(checkout), "run_uid": worker_uid,
        "argv": ["factory-payload"], "env": {}, "projections": [], "home_projection_profile": "none", "retirement": "process",
        "timeout_s": 5, "stdout_limit": 4096, "stderr_limit": 4096,
    }


@pytest.mark.asyncio
async def test_factory_compute_requires_executor_without_agent_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mimir_cultivate.worklink import compute

    monkeypatch.setattr(asyncio, "create_subprocess_exec", Mock(side_effect=AssertionError("agent spawn")))
    monkeypatch.setattr(compute, "_fd_anchored_opencode_argv", Mock(side_effect=AssertionError("leaf argv handler")))
    launches = []

    class Client:
        async def launch(self, **kwargs):
            launches.append(kwargs)
            raise RuntimeError("executor unavailable")

    def factory_client(path, *, issue_id, attempt):
        assert (path, issue_id, attempt) == (tmp_path, 41, 2)
        return Client()

    monkeypatch.setattr(WorkerClient, "for_factory_checkout", factory_client)
    spec = compute.WorkSpec(
        issue_id=41, attempt=2, repo_url="", base_ref="", branch="", prompt="",
        rules=None, test_command="", backend="feature_factory", timeout_s=10,
        execution=OPENCODE_FACTORY,
        local_checkout=tmp_path, local_argv=("factory", "--dir", "factory-specific"),
    )
    with pytest.raises(compute.ComputeLaunchError, match="executor unavailable"):
        await compute.LocalSubprocessComputeBackend().launch(spec)
    assert len(launches) == 1
    assert launches[0]["argv"] == spec.local_argv
    assert "HOME" not in launches[0]["env"]


@pytest.mark.parametrize("denial", [
    "root_uid", "controller_uid", "outside", "symlink", "issue", "attempt",
    "mode", "owner", "group", "extra", "fd_count", "identity", "home",
])
@pytest.mark.parametrize("platform", ["linux", "darwin"])
def test_factory_launch_denies_invalid_contract(
    factory_request, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, denial: str, platform: str,
) -> None:
    monkeypatch.setattr(worker_exec, "sys", SimpleNamespace(platform=platform))
    request = factory_request
    checkout = Path(request["path"])
    expected = "ownership or mode"
    if denial in {"root_uid", "controller_uid"}:
        request["run_uid"] = 0 if denial == "root_uid" else os.getuid()
        expected = "invalid worker uid"
    elif denial == "outside":
        request["path"] = str(tmp_path)
        expected = "outside"
    elif denial == "symlink":
        link = checkout.parent / "link"
        link.symlink_to(checkout)
        request["path"] = str(link)
        expected = "shape"
    elif denial in {"issue", "attempt"}:
        request[denial] += 1
        expected = "shape"
    elif denial == "mode":
        checkout.chmod(0o770)
    elif denial in {"owner", "group"}:
        expected = "boundary|ancestor"
        observed = worker_exec.get_identities()
        monkeypatch.setattr(worker_exec, "get_identities", lambda: SimpleNamespace(
            mimir_uid=observed.mimir_uid + (denial == "owner"),
            worklink_uid=observed.worklink_uid,
            worklink_gid=observed.worklink_gid + (denial == "group"),
        ))
    elif denial in {"extra", "fd_count"}:
        if denial == "extra":
            request["uid"] = 0
        expected = "exact contract"
    elif denial == "identity":
        request["executor_identity"] = "old-executor"
        expected = "stale root executor"
    elif denial == "home":
        request["env"] = {"HOME": "/controller"}
        expected = "HOME"
    monkeypatch.setattr(worker_exec.subprocess, "Popen", Mock(side_effect=AssertionError("payload ran")))
    with (tmp_path / "stdout").open("w+b") as stdout, (tmp_path / "stderr").open("w+b") as stderr:
        fds = [stdout.fileno(), stderr.fileno()]
        if denial == "fd_count":
            fds.append(-1)
        try:
            with pytest.raises(RuntimeError, match=expected):
                worker_exec._handle_launch_factory(object(), request, fds)
        finally:
            if len(fds) == 3 and fds[0] != stdout.fileno():
                os.close(fds[0])


def test_factory_launch_refuses_non_linux_before_spawn(factory_request, tmp_path, monkeypatch):
    monkeypatch.setattr(worker_exec, "sys", SimpleNamespace(platform="darwin", executable=sys.executable))
    transfer = Mock(side_effect=AssertionError("non-Linux launch transferred checkout"))
    monkeypatch.setattr(worker_exec, "_normalize_checkout_fd", transfer)
    spawn = Mock(side_effect=AssertionError("non-Linux factory reached supervisor spawn"))
    monkeypatch.setattr(worker_exec.subprocess, "Popen", spawn)
    with (tmp_path / "stdout").open("w+b") as stdout, (tmp_path / "stderr").open("w+b") as stderr:
        fds = [stdout.fileno(), stderr.fileno()]
        try:
            with pytest.raises(RuntimeError, match="PR_SET_CHILD_SUBREAPER requires Linux"):
                worker_exec._handle_launch_factory(Mock(), factory_request, fds)
        finally:
            if len(fds) == 3:
                os.close(fds[0])
    spawn.assert_not_called()
    transfer.assert_not_called()
    path = Path(factory_request["path"])
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o2700
    assert path.stat().st_uid == os.getuid()
    assert factory_request["id"] not in worker_exec._jobs
    assert factory_request["id"] not in worker_exec._launching
    assert not (worker_exec.HOME_ROOT / factory_request["id"]).exists()


@pytest.mark.parametrize("guard", ["boundary_write", "ancestor_write", "ancestor_link", "boundary_link", "checkout_link", "legacy", "control_before_transfer"])
def test_factory_transfer_refuses_unsafe_boundary(factory_request, monkeypatch, guard):
    path = Path(factory_request["path"])
    if guard == "boundary_write":
        path.parent.chmod(0o2770)
    elif guard == "ancestor_write":
        path.parent.parent.chmod(0o777)
    elif guard in {"ancestor_link", "boundary_link", "checkout_link"}:
        original = {"ancestor_link": path.parent.parent, "boundary_link": path.parent, "checkout_link": path}[guard]
        moved = original.with_name(original.name + "-moved")
        original.rename(moved)
        original.symlink_to(moved, target_is_directory=True)
    elif guard == "legacy":
        factory_request["path"] = str(path.parent)
    else:
        factory_request["op"] = "launch_factory_control"
    transfer = Mock(side_effect=AssertionError("unsafe tree reached privileged traversal"))
    monkeypatch.setattr(worker_exec, "_normalize_checkout_fd", transfer)
    with pytest.raises((RuntimeError, OSError)):
        worker_exec._open_factory_checkout(factory_request)
    transfer.assert_not_called()


def test_factory_transfer_failure_keeps_boundary_private(factory_request, monkeypatch):
    path = Path(factory_request["path"])

    def fail(fd, **kwargs):
        assert stat.S_IMODE(path.parent.stat().st_mode) == 0o2700
        assert os.fstat(fd).st_ino == path.stat().st_ino
        raise RuntimeError("transfer failed")

    monkeypatch.setattr(worker_exec, "_normalize_checkout_fd", fail)
    with pytest.raises(RuntimeError, match="transfer failed"):
        worker_exec._open_factory_checkout(factory_request)
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o2700


@pytest.mark.parametrize("held_lock", ["shared", "exclusive"])
def test_factory_boundary_lock_is_nonblocking(factory_request, monkeypatch, held_lock):
    import fcntl

    path = Path(factory_request["path"])
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, (fcntl.LOCK_SH if held_lock == "shared" else fcntl.LOCK_EX) | fcntl.LOCK_NB)
        real_flock = fcntl.flock

        def bounded_flock(fd, operation):
            assert operation & fcntl.LOCK_NB, "executor must not block on a worker-held lock"
            return real_flock(fd, operation)

        monkeypatch.setattr(fcntl, "flock", bounded_flock)
        monkeypatch.setattr(worker_exec, "_normalize_checkout_fd", Mock(side_effect=AssertionError("locked boundary reached transfer")))
        with pytest.raises(BlockingIOError):
            worker_exec._open_factory_checkout(factory_request)
    finally:
        os.close(fd)


@pytest.mark.parametrize("guard", [
    "ancestor_uid", "ancestor_world_write", "ancestor_group_write",
    "boundary_uid", "boundary_gid", "boundary_mode",
    "checkout_uid", "checkout_gid", "checkout_mode",
])
def test_factory_metadata_guards_are_independent(factory_request, monkeypatch, guard):
    path = Path(factory_request["path"])
    target = path.parent.parent if guard.startswith("ancestor") else path.parent if guard.startswith("boundary") else path
    target_identity = (target.stat().st_dev, target.stat().st_ino)
    checkout_identity = (path.stat().st_dev, path.stat().st_ino)
    real_fstat = os.fstat

    def fstat(fd):
        value = real_fstat(fd)
        identity = (value.st_dev, value.st_ino)
        changed = dict(st_uid=value.st_uid, st_gid=value.st_gid, st_mode=value.st_mode)
        if identity == target_identity:
            if guard.endswith("uid"):
                changed["st_uid"] = os.getuid() + 10000
            elif guard.endswith("gid"):
                changed["st_gid"] = os.getgid() + 10000
            else:
                modes = {"ancestor_world_write": 0o757, "ancestor_group_write": 0o775,
                         "boundary_mode": 0o2752, "checkout_mode": 0o2777}
                changed["st_mode"] = stat.S_IFDIR | modes[guard]
            return SimpleNamespace(**changed)
        if guard == "boundary_mode" and identity == checkout_identity:
            # An exposed tree must otherwise satisfy the recovery owner check.
            changed["st_uid"] = factory_request["run_uid"]
            return SimpleNamespace(**changed)
        return value

    monkeypatch.setattr(os, "fstat", fstat)
    transfer = Mock()
    monkeypatch.setattr(worker_exec, "_normalize_checkout_fd", transfer)
    expected = "ancestor" if guard.startswith("ancestor") else "boundary" if guard.startswith("boundary") else "ownership or mode"
    with pytest.raises(RuntimeError, match=expected):
        fd = worker_exec._open_factory_checkout(factory_request)
        os.close(fd)
    transfer.assert_not_called()


@pytest.mark.parametrize("guard", ["outside", "canonical", "repo_name", "repo_parent", "leaf_name", "worker_uid", "issue", "attempt"])
def test_factory_path_guards_reject_otherwise_openable_trees(factory_request, monkeypatch, tmp_path, guard):
    path = Path(factory_request["path"])
    if guard == "outside":
        moved = tmp_path / "foreign" / "repo"
        moved.parent.mkdir(mode=0o755)
        path.parent.parent.rename(moved)
        raw = str(moved / "41-2/checkout")
    elif guard == "canonical":
        raw = str(path.parent) + "//checkout"
    elif guard == "repo_name":
        moved = path.parent.parent.with_name("repo space")
        path.parent.parent.rename(moved)
        raw = str(moved / "41-2/checkout")
    elif guard == "repo_parent":
        path.parent.rename(tmp_path / "41-2")
        raw = str(worker_exec.worklink_checkout_root()) + "/../41-2/checkout"
    elif guard == "worker_uid":
        factory_request["run_uid"] = 0
        raw = str(path)
    elif guard in {"issue", "attempt"}:
        factory_request[guard] += 1
        raw = str(path)
    else:
        raw = str(path.with_name("other"))
    factory_request["path"] = raw
    monkeypatch.setattr(worker_exec, "_normalize_checkout_fd", Mock())
    with pytest.raises(RuntimeError, match="outside|shape|invalid worker uid"):
        fd = worker_exec._open_factory_checkout(factory_request)
        os.close(fd)


def test_factory_recovery_checkout_must_be_directory(factory_request, monkeypatch):
    path = Path(factory_request["path"])
    path.rmdir()
    path.write_text("not a directory")
    path.chmod(0o2770)
    path.parent.chmod(0o2750)
    real_fstat = os.fstat
    identity = (path.stat().st_dev, path.stat().st_ino)

    def fstat(fd):
        value = real_fstat(fd)
        if (value.st_dev, value.st_ino) == identity:
            return SimpleNamespace(st_uid=factory_request["run_uid"], st_gid=value.st_gid, st_mode=value.st_mode)
        return value

    monkeypatch.setattr(os, "fstat", fstat)
    with pytest.raises(NotADirectoryError):
        fd = worker_exec._open_factory_checkout(factory_request)
        os.close(fd)


def test_factory_control_launch_uses_worker_drop_without_runtime_refresh(factory_request, monkeypatch, tmp_path):
    factory_request["op"] = "launch_factory_control"
    factory_request["argv"] = ["uv", "run", "status"]
    opened = []

    def checkout(request, *, for_launch=False):
        assert for_launch is True
        fd = os.open(request["path"], os.O_RDONLY | os.O_DIRECTORY)
        opened.append(fd)
        return fd

    monkeypatch.setattr(worker_exec, "_open_factory_checkout", checkout)
    # No supervisor is started in this contract test; do not require the host's
    # Linux seqpacket transport merely to inspect the selected uid-drop hook.
    monkeypatch.setattr(worker_exec.socket, "socketpair", lambda *args: (Mock(), Mock()))
    monkeypatch.setattr(os, "chown", lambda *args, **kwargs: None)
    drop = Mock()
    monkeypatch.setattr(worker_exec, "_drop_worker", drop)
    monkeypatch.setattr(worker_exec, "_drop_factory", Mock(side_effect=AssertionError("control refreshed runtime auth")))
    monkeypatch.setattr(worker_exec, "_execution_checkout_fd", Mock(side_effect=AssertionError("factory used disposable copy")))

    def spawn(command, **kwargs):
        kwargs["preexec_fn"]()
        drop.assert_called_once_with(kwargs["pass_fds"][0])
        return SimpleNamespace(pid=123, stdout=open(os.devnull, "rb"), stderr=open(os.devnull, "rb"))

    def wait(proc, *args):
        proc.done.set()
        return 0, False, False, 0, 0

    monkeypatch.setattr(worker_exec.subprocess, "Popen", spawn)
    monkeypatch.setattr(worker_exec, "_wait_with_output_limits", wait)
    with (tmp_path / "out").open("w+b") as output:
        fds = [output.fileno(), output.fileno()]
        try:
            worker_exec._handle_launch_factory(Mock(), factory_request, fds)
        finally:
            if len(fds) == 3:
                os.close(fds[0])


@pytest.mark.skipif(sys.platform != "linux", reason="requires Linux factory supervisor")
@pytest.mark.parametrize("limit,size", [(1, 0), (1, 1), (1, 100), (63, 62), (63, 63), (63, 64), (64, 1_000_123)])
def test_factory_control_keeps_bounded_head_tail_and_exact_counts(tmp_path, monkeypatch, limit, size):
    from mimir_cultivate.worklink import worker_client
    from tests.worklink_control_helpers import install_local_control_executor

    install_local_control_executor(monkeypatch, tmp_path)
    monkeypatch.setattr(worker_client, "factory_checkout_for_path", lambda path: (tmp_path, 41, 2))
    drain = worker_exec._ControlOutput.drain
    samples = []

    def bounded(self, **kwargs):
        drain(self, **kwargs)
        samples.append(os.fstat(self.fd).st_size)
        assert samples[-1] <= limit

    monkeypatch.setattr(worker_exec._ControlOutput, "drain", bounded)
    payload = f"import os; data=(bytes(range(256))*({size}//256+1))[:{size}]; os.write(1,data); os.write(2,data[::-1])"
    result = worker_client.run_factory_control(
        tmp_path, [sys.executable, "-c", payload], env={}, output_limit=limit,
        allow_output_truncation=True,
    )
    assert result.returncode == 0
    assert result.output_truncated is (size > limit)
    assert (result.stdout_bytes, result.stderr_bytes) == (size, size)
    data = (bytes(range(256)) * (size // 256 + 1))[:size]
    head = (limit + 1) // 2
    tail = limit - head
    for actual, full in ((result.stdout, data), (result.stderr, data[::-1])):
        assert actual == (full if size <= limit else full[:head] + (full[-tail:] if tail else b""))
        assert len(actual) <= limit
    assert samples


@pytest.mark.skipif(sys.platform != "linux", reason="requires Linux factory supervisor")
@pytest.mark.parametrize("size", [10, 1_000_123])
def test_initial_factory_control_uses_bounded_capture(tmp_path, monkeypatch, size):
    from mimir_cultivate.worklink import worker_client
    from tests.opencode_fixtures import seed_factory_install
    from tests.worklink_control_helpers import install_local_control_executor

    calls = install_local_control_executor(monkeypatch, tmp_path)
    root = tmp_path / "checkouts"
    checkout = root / "repo/41-2/checkout"
    checkout.mkdir(parents=True)
    monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(root))
    launcher = seed_factory_install(tmp_path / "installed")
    # A fixture-owned node stand-in executes the bound init argv and emits more
    # than the capture limit. No ambient Node/factory install is required.
    node = tmp_path / "node"
    node.write_text(f"#!{sys.executable}\nimport os\nos.write(1, b'x'*{size})\nos.write(2, b'y'*{size})\n")
    node.chmod(0o755)
    argv = ["node", str(launcher), "init", "chainlink-41", "--repo", str(checkout)]
    drain = worker_exec._ControlOutput.drain
    samples = []

    def bounded(self, **kwargs):
        drain(self, **kwargs)
        samples.append(os.fstat(self.fd).st_size)
        assert samples[-1] <= 64

    monkeypatch.setattr(worker_exec._ControlOutput, "drain", bounded)
    kwargs = dict(env={"PATH": str(tmp_path)}, output_limit=64, initialize=True)
    if size > 64:
        with pytest.raises(RuntimeError, match="exceeded 64 bytes") as error:
            worker_client.run_factory_control(checkout, argv, **kwargs)
        assert error.value.quiescent is True
    else:
        result = worker_client.run_factory_control(checkout, argv, **kwargs)
        assert isinstance(result, worker_client.FactoryControlResult)
        assert (result.stdout, result.stderr) == (b"x" * size, b"y" * size)
        assert (result.stdout_bytes, result.stderr_bytes) == (size, size)
        assert result.output_truncated is False
    assert samples
    assert calls[-1]["exit_code"] == 0 and calls[-1]["timed_out"] is False
    assert calls[-1]["output_overflow"] is (size > 64)
    assert (calls[-1]["stdout_bytes"], calls[-1]["stderr_bytes"]) == (size, size)


@pytest.mark.skipif(sys.platform != "linux", reason="requires Linux factory supervisor")
def test_factory_init_worker_module_runs_through_executor(tmp_path, monkeypatch):
    from mimir_cultivate import contained_execution
    from mimir_cultivate.worklink import daemon_service, worker_client
    from tests.opencode_fixtures import seed_factory_install
    from tests.worklink_control_helpers import install_local_control_executor

    assert contained_execution.WORKER_PYTHON == daemon_service.PYTHON
    assert contained_execution.WORKER_PYTHON == "/opt/mimir-worklink/venv/bin/python"
    # Substitute only the installed worker venv location on non-image runners.
    monkeypatch.setattr(contained_execution, "WORKER_PYTHON", sys.executable)
    calls = install_local_control_executor(monkeypatch, tmp_path)
    root = tmp_path / "checkouts"
    checkout = root / "repo/41-2/checkout"
    checkout.mkdir(parents=True)
    monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(root))
    launcher = seed_factory_install(tmp_path / "installed")
    node = tmp_path / "node"
    node.write_text(f"#!{sys.executable}\nprint('init completed')\n")
    node.chmod(0o755)
    # -I -m must not resolve a projector from the builder-writable cwd.
    (checkout / "mimir_cultivate.py").write_text("raise RuntimeError('checkout module executed')")
    argv = contained_execution.worker_python_argv(
        "mimir_cultivate.worklink.factory_control_output", "other",
        "node", str(launcher), "init", "chainlink-41", "--repo", str(checkout),
    )
    result = worker_client.run_factory_control(
        checkout, argv, env={"PATH": str(tmp_path)}, initialize=True,
    )
    assert result.returncode == 0 and result.stderr == b""
    assert len(calls) == 1 and calls[0]["children_reaped"]


@pytest.mark.parametrize("defect", ["interpreter", "module", "isolation", "mode", "script"])
def test_factory_init_refuses_untrusted_worker_projector(tmp_path, monkeypatch, defect):
    from mimir_cultivate.worklink import worker_client
    from tests.opencode_fixtures import seed_factory_install

    launcher = seed_factory_install(tmp_path / "installed")
    monkeypatch.setattr(worker_client, "factory_checkout_for_path", lambda path: (tmp_path, 41, 2))
    prefix = ["/opt/mimir-worklink/venv/bin/python", "-I", "-m",
              "mimir_cultivate.worklink.factory_control_output", "other"]
    if defect == "script":
        prefix = ["/home/mimir/venv/bin/python3", "-I", "/home/mimir/factory_control_output.py", "other"]
    else:
        index, value = {
            "interpreter": (0, "/home/mimir/venv/bin/python3"),
            "module": (3, "untrusted_projector"),
            "isolation": (1, "-E"),
            "mode": (4, "status"),
        }[defect]
        prefix[index] = value
    monkeypatch.setattr(worker_client.WorkerClient, "for_factory_checkout",
                        lambda *a, **kw: pytest.fail("untrusted init reached the executor"))
    with pytest.raises(ValueError, match="trusted output projector"):
        worker_client.run_factory_control(tmp_path, [
            *prefix, "node", str(launcher), "init", "chainlink-41",
            "--repo", str(tmp_path),
        ], env={}, initialize=True)


@pytest.mark.parametrize("operation,value", [
    ("launch_factory", False), ("launch_factory", 1),
    ("launch_factory_control", True), ("launch_path", True),
])
def test_init_capture_flag_requires_exact_factory_launch_contract(operation, value):
    request = dict.fromkeys(worker_exec._PATH_LAUNCH_FIELDS)
    request.update(op=operation, control_output=value)
    with pytest.raises(RuntimeError, match="exact contract"):
        worker_exec._handle_launch(object(), request, [-1, -1])


@pytest.mark.skipif(sys.platform != "linux", reason="requires Linux factory supervisor")
def test_factory_control_rejects_truncated_structured_output_by_default(tmp_path, monkeypatch):
    from mimir_cultivate.worklink import worker_client
    from tests.worklink_control_helpers import install_local_control_executor

    install_local_control_executor(monkeypatch, tmp_path)
    monkeypatch.setattr(worker_client, "factory_checkout_for_path", lambda path: (tmp_path, 41, 2))
    with pytest.raises(RuntimeError, match="exceeded 16 bytes"):
        worker_client.run_factory_control(
            tmp_path, [sys.executable, "-c", "print('x'*100)"], env={}, output_limit=16,
        )


def test_factory_control_capture_refuses_incomplete_cleanup(tmp_path):
    read_fd, write_fd = os.pipe()
    try:
        with os.fdopen(read_fd, "rb") as source, (tmp_path / "capture").open("w+b") as output:
            capture = worker_exec._ControlOutput(source, output.fileno(), 64)
            with pytest.raises(RuntimeError, match="remained open after cleanup"):
                capture.finish()
    finally:
        os.close(write_fd)


def test_factory_control_capture_refuses_incomplete_write(tmp_path, monkeypatch):
    read_fd, write_fd = os.pipe()
    try:
        with os.fdopen(read_fd, "rb") as source, (tmp_path / "capture").open("w+b") as output:
            capture = worker_exec._ControlOutput(source, output.fileno(), 64)
            pwrite = os.pwrite
            calls = []

            def short_write(fd, data, offset):
                calls.append(offset)
                return 0 if len(calls) == 1 else pwrite(fd, data, offset)

            monkeypatch.setattr(os, "pwrite", short_write)
            with pytest.raises(OSError, match="incomplete factory control output write"):
                capture._write(b"sample", 0)
    finally:
        os.close(write_fd)


def test_factory_file_child_write_edit_and_escape_guards(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.chdir(tmp_path)
    write = {
        "op": "write_file", "issue": 41, "run_id": "chainlink-41",
        "relative_path": ".factory-sandboxes/chainlink-41/src/fix.py",
        "content": "old old\n",
    }
    target = tmp_path / ".factory-sandboxes" / "chainlink-41" / "src" / "fix.py"
    if sys.platform == "linux":
        assert worker_exec._run_factory_file_child(write) == {
            "status": "ok", "path": ".factory-sandboxes/chainlink-41/src/fix.py",
        }
        assert target.read_text() == "old old\n"
        assert worker_exec._run_factory_file_child(write)["error"] == "file already exists"

        edit = {
            "op": "edit_file", "issue": 41, "run_id": "chainlink-41",
            "relative_path": ".factory-sandboxes/chainlink-41/src/fix.py",
            "old_string": "old", "new_string": "new", "replace_all": True,
        }
        assert worker_exec._run_factory_file_child(edit) == {
            "status": "ok", "path": ".factory-sandboxes/chainlink-41/src/fix.py",
            "occurrences": 2,
        }
        assert target.read_text() == "new new\n"
    else:
        with pytest.raises(RuntimeError) as exc_info:
            worker_exec._run_factory_file_child(write)
        assert str(exc_info.value) == "atomic create-only publication is unavailable"
        assert not target.exists()
        assert not list(target.parent.glob(".mimir-*.tmp"))

    for relative in ("../escape", ".git/config", "/absolute"):
        with pytest.raises(RuntimeError, match="path is invalid"):
            worker_exec._run_factory_file_child({**write, "relative_path": relative})
    with pytest.raises(RuntimeError, match="outside the retained run"):
        worker_exec._run_factory_file_child({**write, "relative_path": "README.md"})
    with pytest.raises(RuntimeError, match="outside the retained run"):
        worker_exec._run_factory_file_child({**write, "issue": 42})


@pytest.mark.timeout(5)
@pytest.mark.parametrize("guard", ["fifo", "nlink", "uid", "size", "inode", "device", "changed_nlink"])
def test_factory_replace_fail_closed_guards(tmp_path: Path, monkeypatch, guard: str) -> None:
    sandbox = tmp_path / ".factory-sandboxes" / "chainlink-41"
    sandbox.mkdir(parents=True)
    target = sandbox / "fix.py"
    monkeypatch.chdir(tmp_path)
    request = {
        "op": "replace_file", "issue": 41, "run_id": "chainlink-41",
        "relative_path": ".factory-sandboxes/chainlink-41/fix.py", "content": "new",
    }
    if guard == "fifo":
        os.mkfifo(target)
        real_open = os.open

        def nonblocking_open(path, flags, *args, **kwargs):
            if path == "fix.py":
                assert flags & os.O_NONBLOCK
            return real_open(path, flags, *args, **kwargs)

        monkeypatch.setattr(os, "open", nonblocking_open)
    else:
        target.write_text("original")
    if guard == "nlink":
        (sandbox / "alias").hardlink_to(target)
    elif guard == "uid":
        real_fstat = os.fstat

        def foreign_owner(fd):
            observed = real_fstat(fd)
            return stat_with(observed, st_uid=os.geteuid() + 1)

        monkeypatch.setattr(os, "fstat", foreign_owner)
    elif guard == "size":
        request["content"] = "é" * (4 * 1024 * 1024 + 1)
    elif guard in {"inode", "device", "changed_nlink"}:
        real_stat = os.stat

        def changed_target(path, *args, **kwargs):
            observed = real_stat(path, *args, **kwargs)
            if path == "fix.py" and kwargs.get("dir_fd") is not None:
                name = {"inode": "st_ino", "device": "st_dev", "changed_nlink": "st_nlink"}[guard]
                return stat_with(observed, **{name: getattr(observed, name) + 1})
            return observed

        monkeypatch.setattr(os, "stat", changed_target)
    error = ("size limit" if guard == "size" else "changed during operation"
             if guard in {"inode", "device", "changed_nlink"} else "regular owned file")
    with pytest.raises(RuntimeError, match=error):
        worker_exec._run_factory_file_child(request)
    assert not list(sandbox.glob(".mimir-*.tmp"))
    if guard == "fifo":
        assert stat.S_ISFIFO(target.stat().st_mode)
    else:
        assert target.read_text() == "original"


def test_factory_replace_refuses_untransferred_checkout(factory_request, monkeypatch) -> None:
    factory_request["op"] = "replace_file"
    transfer = Mock(side_effect=AssertionError("untransferred replace reached ownership handoff"))
    monkeypatch.setattr(worker_exec, "_normalize_checkout_fd", transfer)
    with pytest.raises(RuntimeError, match="already transferred checkout"):
        worker_exec._open_factory_checkout(factory_request)
    transfer.assert_not_called()


def test_factory_file_child_replace_requires_regular_existing_target(tmp_path: Path, monkeypatch) -> None:
    sandbox = tmp_path / ".factory-sandboxes" / "chainlink-41"
    sandbox.mkdir(parents=True)
    target = sandbox / "fix.py"
    target.write_bytes(b"old\x00")
    target.chmod(0o600)
    monkeypatch.chdir(tmp_path)
    request = {
        "op": "replace_file", "issue": 41, "run_id": "chainlink-41",
        "relative_path": ".factory-sandboxes/chainlink-41/fix.py",
        "content": "new",
    }
    inode = target.stat().st_ino
    assert worker_exec._run_factory_file_child(request)["status"] == "ok"
    assert target.read_text() == "new"
    assert target.stat().st_ino != inode
    assert stat.S_IMODE(target.stat().st_mode) == 0o600
    target.unlink()
    assert worker_exec._run_factory_file_child(request)["error"] == "file does not exist"
    assert not target.exists()
    outside = tmp_path / "outside"
    outside.write_text("untouched")
    target.symlink_to(outside)
    with pytest.raises(OSError):
        worker_exec._run_factory_file_child(request)
    assert outside.read_text() == "untouched"
    target.unlink()
    target.write_text("original")
    original_replace = worker_exec.os.replace
    monkeypatch.setattr(worker_exec.os, "replace", Mock(side_effect=OSError("injected rename failure")))
    try:
        with pytest.raises(OSError, match="injected rename failure"):
            worker_exec._run_factory_file_child(request)
    finally:
        monkeypatch.setattr(worker_exec.os, "replace", original_replace)
    assert target.read_text() == "original"
    assert not list(sandbox.glob(".mimir-*.tmp"))


def test_factory_file_child_refuses_symlink_escape(tmp_path: Path, monkeypatch) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    root = tmp_path / "root"
    root.mkdir()
    sandbox = root / ".factory-sandboxes" / "chainlink-41"
    sandbox.mkdir(parents=True)
    (sandbox / "escape").symlink_to(outside, target_is_directory=True)
    monkeypatch.chdir(root)
    with pytest.raises(OSError):
        worker_exec._run_factory_file_child({
            "op": "write_file", "issue": 41, "run_id": "chainlink-41",
            "relative_path": ".factory-sandboxes/chainlink-41/escape/file",
            "content": "denied",
        })
    assert not (outside / "file").exists()


def test_factory_file_child_refuses_hardlinked_edit(tmp_path: Path, monkeypatch) -> None:
    outside = tmp_path / "outside"
    outside.write_text("unchanged")
    root = tmp_path / "root"
    root.mkdir()
    sandbox = root / ".factory-sandboxes" / "chainlink-41"
    sandbox.mkdir(parents=True)
    os.link(outside, sandbox / "linked")
    monkeypatch.chdir(root)
    with pytest.raises(RuntimeError, match="bounded regular file"):
        worker_exec._run_factory_file_child({
            "op": "edit_file", "issue": 41, "run_id": "chainlink-41",
            "relative_path": ".factory-sandboxes/chainlink-41/linked",
            "old_string": "unchanged", "new_string": "changed", "replace_all": False,
        })
    assert outside.read_text() == "unchanged"


def test_factory_file_child_bounds_and_atomically_publishes_edits(
    tmp_path: Path, monkeypatch,
) -> None:
    sandbox = tmp_path / ".factory-sandboxes" / "chainlink-41"
    sandbox.mkdir(parents=True)
    target = sandbox / "fix.py"
    target.write_text("old old")
    monkeypatch.chdir(tmp_path)
    request = {
        "op": "edit_file", "issue": 41, "run_id": "chainlink-41",
        "relative_path": ".factory-sandboxes/chainlink-41/fix.py",
        "old_string": "old", "new_string": "x" * (5 * 1024 * 1024),
        "replace_all": True,
    }
    with pytest.raises(RuntimeError, match="exceeds size limit"):
        worker_exec._run_factory_file_child(request)
    assert target.read_text() == "old old"

    original_write = os.write

    def fail_temporary_write(fd: int, content: bytes) -> int:
        if len(content) > 3:
            original_write(fd, content[:3])
            raise OSError("injected write failure")
        return original_write(fd, content)

    monkeypatch.setattr(os, "write", fail_temporary_write)
    with pytest.raises(OSError, match="injected write failure"):
        worker_exec._run_factory_file_child({
            **request, "new_string": "replacement", "replace_all": True,
        })
    assert target.read_text() == "old old"


@pytest.mark.real_worklink_identities
def test_factory_file_rpc_creates_as_worklink_not_controller() -> None:
    if sys.platform != "linux" or os.geteuid() != 0:
        pytest.skip("requires Linux root with distinct controller and worker identities")
    observed = worker_exec.get_identities()
    if observed.mimir_uid == observed.worklink_uid:
        pytest.skip("controller and Worklink identities are not distinct")
    try:
        mimir_gid = pwd.getpwnam("mimir").pw_gid
    except KeyError:
        pytest.skip("requires the real mimir account")

    repo = worker_exec.worklink_checkout_root() / f"factory-file-test-{uuid.uuid4()}"
    boundary = repo / "41-2"
    checkout = boundary / "checkout"
    sandbox = checkout / ".factory-sandboxes" / "chainlink-41"
    socket_root = Path("/tmp") / f"factory-file-rpc-{uuid.uuid4()}"
    socket_path = socket_root / "executor.sock"
    try:
        sandbox.mkdir(parents=True)
        repo.chmod(0o755)
        os.chown(boundary, observed.mimir_uid, observed.worklink_gid)
        boundary.chmod(0o2750)
        for path in (checkout, checkout / ".factory-sandboxes", sandbox):
            os.chown(path, observed.worklink_uid, observed.worklink_gid)
            path.chmod(0o2770)
        socket_root.mkdir(mode=0o755)
        with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as listener:
            listener.bind(str(socket_path))
            socket_path.chmod(0o666)
            listener.listen(2)
            read_fd, write_fd = os.pipe()
            controller = os.fork()
            if controller == 0:
                os.close(read_fd)
                try:
                    os.setgroups([observed.worklink_gid])
                    os.setresgid(*((mimir_gid,) * 3))
                    os.setresuid(*((observed.mimir_uid,) * 3))
                    client = WorkerClient.for_factory_checkout(
                        checkout, issue_id=41, attempt=2, socket_path=socket_path,
                    )
                    created = client.factory_file_operation(
                        "write_file", ".factory-sandboxes/chainlink-41/fix.py",
                        run_id="chainlink-41",
                        content="old\n",
                    )
                    edited = client.factory_file_operation(
                        "edit_file", ".factory-sandboxes/chainlink-41/fix.py",
                        run_id="chainlink-41",
                        old_string="old", new_string="new",
                    )
                    result = {"created": created, "edited": edited}
                except BaseException as exc:
                    result = {"error": repr(exc)}
                os.write(write_fd, json.dumps(result).encode())
                os._exit(0)
            os.close(write_fd)
            for _ in range(2):
                connection, _ = listener.accept()
                worker_exec.handle_connection(connection)
            _, status = os.waitpid(controller, 0)
            result = json.loads(os.read(read_fd, 65536))
            os.close(read_fd)
        assert os.waitstatus_to_exitcode(status) == 0, result
        assert "error" not in result, result
        assert result["created"]["status"] == "ok"
        assert result["edited"]["status"] == "ok"
        target = sandbox / "fix.py"
        assert target.read_text() == "new\n"
        assert target.stat().st_uid == observed.worklink_uid
        assert target.stat().st_uid != observed.mimir_uid
    finally:
        shutil.rmtree(repo, ignore_errors=True)
        shutil.rmtree(socket_root, ignore_errors=True)


@pytest.mark.parametrize(
    "path,allowed",
    [
        (".factory-sandboxes/chainlink-41/.factory/chainlink-41/run.json", False),
        (
            ".factory-sandboxes/chainlink-41/.factory/chainlink-41/evidence/gate.json",
            False,
        ),
        (
            ".factory-sandboxes/chainlink-41/.factory/chainlink-41/locks/slice.lock",
            False,
        ),
        (
            ".factory-sandboxes/chainlink-41/.factory/chainlink-41/"
            "worktrees/slice-1/src/fix.py",
            True,
        ),
    ],
)
def test_factory_file_rpc_refuses_control_plane_but_allows_slice_worktrees(
    path: str, allowed: bool,
) -> None:
    request = {
        "issue": 41,
        "run_id": "chainlink-41",
        "relative_path": path,
    }
    if allowed:
        assert worker_exec._factory_file_relative(request).as_posix() == path
    else:
        with pytest.raises(RuntimeError, match="factory control plane"):
            worker_exec._factory_file_relative(request)


@pytest.mark.parametrize("owner_valid", [False, True])
def test_factory_recovery_requires_worker_owner_without_privileged_walk(factory_request, monkeypatch, owner_valid):
    path = Path(factory_request["path"])
    path.parent.chmod(0o2750)
    (path / "hostile-link").symlink_to("/etc/shadow")
    os.mkfifo(path / "hostile-fifo")
    real_fstat = os.fstat
    inode = path.stat().st_ino
    worker_uid = factory_request["run_uid"]

    def fstat(fd):
        value = real_fstat(fd)
        if value.st_ino == inode and owner_valid:
            return SimpleNamespace(st_uid=worker_uid, st_gid=value.st_gid, st_mode=value.st_mode)
        return value

    monkeypatch.setattr(worker_exec.os, "fstat", fstat)
    transfer = Mock(side_effect=AssertionError("recovery traversed worker tree as root"))
    monkeypatch.setattr(worker_exec, "_normalize_checkout_fd", transfer)
    if owner_valid:
        fd = worker_exec._open_factory_checkout(factory_request)
        os.close(fd)
    else:
        with pytest.raises(RuntimeError, match="ownership or mode"):
            worker_exec._open_factory_checkout(factory_request)
    transfer.assert_not_called()


def test_factory_cancel_uses_supervisor_stop_not_legacy_group(monkeypatch):
    identifier = str(uuid.uuid4())
    done = Mock()
    done.is_set.return_value = False
    done.wait.return_value = True
    channel = Mock()
    process = Mock(pid=123)
    proc = worker_exec._FactoryProcess(process, channel, Mock(), done=done)
    monkeypatch.setitem(worker_exec._jobs, identifier, proc)
    legacy = Mock(side_effect=AssertionError("factory cancellation used legacy group signalling"))
    monkeypatch.setattr(worker_exec, "_terminate_process_group_pid", legacy)
    worker_exec._cancel(identifier)
    channel.send.assert_called_once_with(b"stop", socket.MSG_DONTWAIT)
    done.wait.assert_called_once_with(worker_exec._FACTORY_STOP_TIMEOUT_S + worker_exec._PROCESS_REAP_TIMEOUT_S)
    process.wait.assert_not_called()
    legacy.assert_not_called()


@pytest.mark.skipif(sys.platform != "linux", reason="Linux factory launch requires PR_SET_CHILD_SUBREAPER")
def test_factory_drops_identity_before_payload_exec_or_spawn(
    factory_request, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    observed = worker_exec.get_identities()
    events = []
    transfer = Mock()
    monkeypatch.setattr(worker_exec, "_normalize_checkout_fd", transfer)
    monkeypatch.setattr(worker_exec, "_execution_checkout_fd", Mock(side_effect=AssertionError("factory copied to HOME")))
    monkeypatch.setattr(worker_exec.ctypes, "CDLL", lambda *a, **kw: SimpleNamespace(prctl=lambda *a: 0))
    monkeypatch.setattr(worker_exec, "_set_capabilities", lambda caps: None)
    monkeypatch.setattr(worker_exec, "_last_capability", lambda: 2)
    monkeypatch.setattr(os, "setgroups", lambda groups: None)
    monkeypatch.setattr(os, "setresgid", lambda *ids: events.append(("gid", ids)), raising=False)

    def setresuid(*ids):
        assert ids == (observed.worklink_uid,) * 3
        assert events == [("gid", (observed.worklink_gid,) * 3)]
        events.append(("uid", ids))

    monkeypatch.setattr(os, "setresuid", setresuid, raising=False)
    for name in ("umask", "setsid", "fchdir", "chown"):
        monkeypatch.setattr(os, name, lambda *a, **kw: None)
    monkeypatch.setattr(worker_exec, "_verify_worker_identity", lambda: None)

    assert not hasattr(worker_exec, "_prepare_factory_runtime")

    payload = ["factory-payload", "--dir", "a directory", "--", "$(not-a-shell)"]
    factory_request["argv"] = payload.copy()

    def popen(command, **kwargs):
        transfer.assert_called_once()
        assert transfer.call_args.kwargs == {
            "owner_uid": observed.worklink_uid, "group_gid": observed.worklink_gid,
        }
        assert stat.S_IMODE(Path(factory_request["path"]).parent.stat().st_mode) == 0o2750
        supervisor = Path(worker_exec.__file__).with_name("factory_supervisor.py")
        assert supervisor.is_absolute()
        assert command[:3] == [sys.executable, "-I", str(supervisor)]
        assert command[4:] == payload
        assert kwargs["close_fds"] is True
        assert kwargs["pass_fds"][1] == int(command[3])
        assert stat.S_ISSOCK(os.fstat(int(command[3])).st_mode)
        preexec = kwargs.get("preexec_fn")
        assert callable(preexec), "factory supervisor requires preexec identity drop"
        preexec()
        assert events == [
            ("gid", (observed.worklink_gid,) * 3),
            ("uid", (observed.worklink_uid,) * 3),
        ], "supervisor execution happened before identity drop"
        # supervise() owns prctl-before-payload; its independent tests live in
        # test_worklink_factory_supervisor, not this mocked exec boundary.
        events.append("supervisor-exec")
        return SimpleNamespace(pid=123, returncode=0)

    monkeypatch.setattr(worker_exec.subprocess, "Popen", popen)
    monkeypatch.setattr(worker_exec, "process_start_ticks", lambda pid: 456)
    responses = []
    send_flags = []

    def send(data, flags=0):
        responses.append(json.loads(data))
        send_flags.append(flags)

    def wait(proc, *args):
        assert isinstance(proc, worker_exec._FactoryProcess)
        assert worker_exec._jobs[factory_request["id"]] is proc
        proc.emit({"kind": "event", "event": "worklink_factory_orphan_adopted", "pid": 456})
        proc.done.set()
        return 0, False, False, 0, 0

    monkeypatch.setattr(worker_exec, "_wait_with_output_limits", wait)
    with (tmp_path / "stdout").open("w+b") as stdout, (tmp_path / "stderr").open("w+b") as stderr:
        fds = [stdout.fileno(), stderr.fileno()]
        try:
            worker_exec._handle_launch_factory(
                SimpleNamespace(send=send),
                factory_request, fds,
            )
        finally:
            if len(fds) == 3:
                os.close(fds[0])
    assert events[-1] == "supervisor-exec"
    assert factory_request["argv"] == payload
    assert [response["status"] for response in responses] == ["started", "event", "terminal"]
    assert responses[0]["process_start_ticks"] == 456
    assert send_flags == [0, socket.MSG_DONTWAIT, socket.MSG_DONTWAIT]
    assert responses[1] == {
        "kind": "event", "event": "worklink_factory_orphan_adopted", "pid": 456,
        "status": "event", "id": factory_request["id"], "run_id": factory_request["id"],
        "issue_id": 41, "attempt": 2,
    }
    assert factory_request["id"] not in worker_exec._jobs
    assert not (worker_exec.HOME_ROOT / factory_request["id"]).exists()


@pytest.mark.skipif(sys.platform != "linux", reason="requires Linux subreaper")
@pytest.mark.parametrize("mode", ["complete", "cancel", "timeout", "stdout", "stderr", "death"])
def test_wait_factory_real_supervisor(tmp_path: Path, monkeypatch, mode: str) -> None:
    from concurrent.futures import ThreadPoolExecutor
    import threading
    from types import SimpleNamespace

    monkeypatch.setattr(worker_exec, "_CONTROLLER_CANCELLATION_GRACE_S", 0)
    monkeypatch.setattr(worker_exec, "_OUTPUT_LIMIT_POLL_S", .001)
    # Select expiry explicitly after payload readiness. Other modes never
    # advance the deadline clock; real protocol I/O keeps its normal semantics.
    monkeypatch.setattr(worker_exec, "time", SimpleNamespace(
        monotonic=lambda: 0, sleep=worker_exec.time.sleep,
    ))
    legacy = Mock(side_effect=AssertionError("factory used legacy process-group signalling"))
    monkeypatch.setattr(worker_exec, "_terminate_process_group_pid", legacy)
    parent, child = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    events = []
    ready = tmp_path / "ready"
    payload = "import os, signal; os.write(1, b'ready'); signal.pause()"
    if mode == "complete":
        payload = "import os; os.write(1, b'done'); os._exit(37)"
    elif mode in {"stdout", "stderr"}:
        payload = f"import os, signal; os.write({1 if mode == 'stdout' else 2}, b'x' * 8192); signal.pause()"
    payload = f"from pathlib import Path; Path({str(ready)!r}).touch(); " + payload
    with parent, child, (tmp_path / "stdout").open("w+b") as stdout, (tmp_path / "stderr").open("w+b") as stderr:
        process = subprocess.Popen(
            [sys.executable, "-I", str(Path(worker_exec.__file__).with_name("factory_supervisor.py")),
             # A bad inherited descriptor simulates supervisor startup death,
             # without spawning an orphan that pytest cannot reap.
             "-1" if mode == "death" else str(child.fileno()),
             sys.executable, "-I", "-c", payload],
            pass_fds=(child.fileno(),), stdin=subprocess.DEVNULL,
            stdout=stdout, stderr=stderr,
        )
        child.close()
        proc = worker_exec._FactoryProcess(process, parent, events.append)
        try:
            assert proc.pid == process.pid
            if mode != "death":
                # The supervisor's ready packet precedes Popen; wait for the
                # payload interpreter itself before expiring or cancelling it.
                while not ready.exists():
                    assert process.poll() is None, "supervisor exited before payload readiness"
                    threading.Event().wait(.01)
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(
                    worker_exec._wait_factory, proc, 0 if mode == "timeout" else 10,
                    stdout.fileno(), 64, stderr.fileno(), 4096 if mode == "death" else 64,
                )
                if mode == "cancel":
                    worker_exec._terminate_process_group(proc)
                if mode == "death":
                    with pytest.raises(RuntimeError, match="worklink_factory_supervisor_lost: no terminal cleanup report"):
                        future.result()
                    assert proc.returncode is None
                    assert len(events) == 1
                    assert events[0]["event"] == "worklink_factory_supervisor_lost"
                    assert events[0]["error"] == proc.error
                    with pytest.raises(RuntimeError, match="supervisor_lost"):
                        proc.stop()
                else:
                    code, timed_out, overflow, stdout_bytes, stderr_bytes = future.result()
                    assert code == (37 if mode == "complete" else -signal.SIGTERM)
                    assert timed_out is (mode == "timeout")
                    assert overflow is (mode in {"stdout", "stderr"})
                    if mode == "stdout":
                        assert stdout_bytes > 64
                    if mode == "stderr":
                        assert stderr_bytes > 64
                    assert proc.returncode == code
                    assert proc.error is None
                    assert process.returncode == 0
                    if mode in {"stdout", "stderr"}:
                        assert (tmp_path / mode).read_bytes() == b"x" * 64
                    if mode == "complete":
                        assert (tmp_path / "stdout").read_bytes() == b"done"
                    proc.stop()
            assert proc.done.is_set()
            assert parent.fileno() == -1
            assert process.poll() is not None
            legacy.assert_not_called()
        finally:
            parent.close()
            if process.poll() is None:
                process.wait()


def test_wait_factory_unreapable_supervisor_has_finite_stop_bound(tmp_path, monkeypatch):
    clock = iter(i * .1 for i in range(30))
    monkeypatch.setattr(worker_exec, "time", SimpleNamespace(
        monotonic=lambda: next(clock), sleep=lambda _: None,
    ))
    monkeypatch.setattr(worker_exec, "_FACTORY_STOP_TIMEOUT_S", .2)
    monkeypatch.setattr(worker_exec, "_PROCESS_REAP_TIMEOUT_S", .3)
    channel = Mock()
    channel.recv.side_effect = BlockingIOError
    process = Mock(pid=123)
    process.wait.side_effect = [subprocess.TimeoutExpired("supervisor", .2), 0]
    events = []
    proc = worker_exec._FactoryProcess(process, channel, events.append)
    legacy = Mock(side_effect=AssertionError("legacy factory signal"))
    monkeypatch.setattr(worker_exec, "_terminate_process_group_pid", legacy)
    proc.request_stop()
    deadline = proc.stop_deadline
    proc.request_stop()
    assert proc.stop_deadline == deadline
    with (tmp_path / "output").open("w+b") as output:
        with pytest.raises(RuntimeError, match="supervisor stop deadline exceeded"):
            worker_exec._wait_factory(proc, 100, output.fileno(), 64, output.fileno(), 64)
    assert proc.done.is_set()
    assert proc.returncode is None
    assert proc.error == "worklink_factory_reap_refused: supervisor failed to exit"
    assert events == [{"kind": "event", "event": "worklink_factory_supervisor_lost",
                       "error": "worklink_factory_reap_refused: supervisor stop deadline exceeded"}]
    process.wait.assert_has_calls([call(timeout=.2), call(timeout=.3)])
    process.kill.assert_called_once_with()
    channel.close.assert_called_once_with()
    legacy.assert_not_called()


@pytest.mark.skipif(sys.platform != "linux", reason="Linux factory executor uses SOCK_SEQPACKET")
@pytest.mark.asyncio
@pytest.mark.parametrize("ending", ["terminal", "error", "identity", "invalid", "eof"])
async def test_worker_process_forwards_factory_events_to_owned_logger(tmp_path, monkeypatch, ending):
    from mimir import event_logger

    path = tmp_path / "events.jsonl"
    logger = event_logger.EventLogger(path, session_id="factory-test")
    monkeypatch.setattr(event_logger, "get_logger", lambda: logger)
    identifier = str(uuid.uuid4())
    parent, child = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    with parent, child:
        process = WorkerProcess(identifier, 123, parent)
        names = ["worklink_factory_orphan_adopted", "worklink_factory_reap_refused",
                 "worklink_factory_supervisor_lost"]
        for name in names:
            child.send(json.dumps({
                "id": identifier, "status": "event", "event": name,
                "run_id": identifier, "issue_id": 41, "attempt": 2, "pid": 456,
                "error": "cleanup diagnostic", "untrusted_extra": "must not forward",
                "adopted_count": 96000, "final": True,
            }).encode())
        packet = {"id": identifier, "status": "terminal", "exit_code": 37,
                  "timed_out": True, "output_overflow": True,
                  "stdout_bytes": 128, "stderr_bytes": 0}
        expected = None
        if ending == "error":
            packet = {"id": identifier, "error": "cleanup refused"}
            expected = "cleanup refused"
        elif ending in {"identity", "invalid"}:
            packet = {"id": str(uuid.uuid4()) if ending == "identity" else identifier,
                      "status": "event", "event": names[0] if ending == "identity" else "arbitrary"}
            expected = "invalid terminal/event identity" if ending == "identity" else "invalid event"
        elif ending == "eof":
            expected = "closed before terminal result"
        if ending != "eof":
            child.send(json.dumps(packet).encode())
        child.close()
        if expected:
            with pytest.raises(RuntimeError, match=expected):
                await process.wait()
            assert process.returncode is None
        else:
            assert await process.wait() == 37
            assert await process.wait() == 37
            assert process.timed_out and process.output_overflow
            assert parent.fileno() == -1
    records = [json.loads(line) for line in path.read_text().splitlines()]
    assert len(records) == 3
    assert [record["type"] for record in records] == names
    for record in records:
        assert record["run_id"] == identifier
        assert record["issue_id"] == 41
        assert record["attempt"] == 2
        assert record["pid"] == 456
        assert record["error"] == "cleanup diagnostic"
        assert record["adopted_count"] == 96000
        assert record["final"] is True
        assert "untrusted_extra" not in record


@pytest.mark.skipif(sys.platform != "linux", reason="requires Linux subreaper and SOCK_SEQPACKET")
@pytest.mark.asyncio
async def test_adoption_summary_real_supervisor_through_executor_to_event_log(
    factory_request, tmp_path, monkeypatch,
):
    from mimir import event_logger

    path = tmp_path / "events.jsonl"
    logger = event_logger.EventLogger(path, session_id="adoption-transport")
    monkeypatch.setattr(event_logger, "get_logger", lambda: logger)
    # Bypass host identity/provisioning only; supervisor, both sockets, executor
    # forwarding, client allowlist and persistent logging are production paths.
    monkeypatch.setattr(worker_exec, "_open_factory_checkout", lambda request, **kw: os.open(
        request["path"], os.O_RDONLY | os.O_DIRECTORY,
    ))
    monkeypatch.setattr(worker_exec, "_drop_factory", lambda fd, home: os.fchdir(fd))
    monkeypatch.setattr(worker_exec.os, "chown", lambda *a: None)
    factory_request["argv"] = [sys.executable, "-I", "-c", """
import os, signal
for _ in range(3):
    if os.fork() == 0:
        signal.pause()
        os._exit(0)
os._exit(37)
"""]
    controller, executor = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    with controller, executor, (tmp_path / "out").open("w+b") as output:
        controller.sendmsg(
            [json.dumps(factory_request).encode()],
            [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", [output.fileno(), output.fileno()]))],
        )
        handler = asyncio.create_task(asyncio.to_thread(worker_exec.handle_connection, executor))
        try:
            started = json.loads(await asyncio.to_thread(controller.recv, 4096))
            assert started["status"] == "started", started
            process = WorkerProcess(factory_request["id"], started["pid"], controller)
            assert await process.wait() == 37
        finally:
            controller.close()
            await handler
    records = [json.loads(line) for line in path.read_text().splitlines()]
    assert [r["type"] for r in records] == ["worklink_factory_orphan_adopted"] * 3
    assert [r["adopted_count"] for r in records] == [1, 2, 3]
    assert [r["final"] for r in records] == [False, False, True]
    assert "pid" not in records[-1]
    for record in records:
        assert record["run_id"] == factory_request["id"]
        assert record["issue_id"] == 41
        assert record["attempt"] == 2


def test_factory_stop_refuses_missing_monitor_acknowledgement(monkeypatch):
    monkeypatch.setattr(worker_exec, "_FACTORY_STOP_TIMEOUT_S", .2)
    monkeypatch.setattr(worker_exec, "_PROCESS_REAP_TIMEOUT_S", .3)
    done = Mock()
    done.is_set.return_value = False
    done.wait.return_value = False
    channel = Mock()
    channel.send.side_effect = BrokenPipeError
    proc = worker_exec._FactoryProcess(Mock(pid=123), channel, Mock(), done=done)
    with pytest.raises(RuntimeError, match="worklink_factory_reap_refused: supervisor did not finish"):
        proc.stop()
    done.wait.assert_called_once_with(.5)
    channel.send.assert_called_once_with(b"stop", socket.MSG_DONTWAIT)
    assert proc.stop_deadline is not None
    done.is_set.return_value = True
    proc.request_stop()
    assert channel.send.call_count == 1


@pytest.mark.skipif(sys.platform != "linux", reason="Linux factory executor uses SOCK_SEQPACKET")
@pytest.mark.parametrize("event", ["worklink_factory_orphan_adopted", "worklink_factory_reap_refused"])
def test_wait_factory_forwards_supervisor_event_before_terminal(tmp_path, event):
    parent, child = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    packet = {"kind": "event", "event": event, "pid": 456, "error": "diagnostic"}
    events = []
    process = Mock(pid=123)
    process.wait.return_value = 0
    proc = worker_exec._FactoryProcess(process, parent, events.append)
    with parent, child, (tmp_path / "output").open("w+b") as output:
        for response in ({"kind": "ready"}, packet, {"kind": "terminal", "exit_code": 37}):
            child.send(json.dumps(response).encode())
        child.close()
        assert worker_exec._wait_factory(proc, 10, output.fileno(), 64, output.fileno(), 64) == (37, False, False, 0, 0)
    assert events == [packet]
    assert proc.done.is_set()
    assert proc.error is None
    assert proc.returncode == 37


@pytest.mark.skipif(sys.platform != "linux", reason="Linux factory executor uses SOCK_SEQPACKET")
def test_factory_connection_error_does_not_block_on_full_controller_socket(tmp_path, monkeypatch):
    import threading
    import time

    full = threading.Event()
    received_fds = []
    sent = []
    identifier = str(uuid.uuid4())

    def launch(connection, request, fds):
        assert request["id"] == identifier
        received_fds.extend(fds)
        packet = json.dumps({"id": identifier, "status": "event",
                             "event": "worklink_factory_orphan_adopted", "pid": 456}).encode()
        try:
            for _ in range(10000):
                connection.send(packet, socket.MSG_DONTWAIT)
                sent.append(packet)
        except BlockingIOError:
            full.set()
            raise
        raise AssertionError("fixture failed to fill executor send buffer")

    monkeypatch.setattr(worker_exec, "_handle_launch_factory", launch)
    controller, executor = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    with controller, executor, (tmp_path / "stdout").open("w+b") as stdout, (tmp_path / "stderr").open("w+b") as stderr:
        executor.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
        controller.sendmsg(
            [json.dumps({"version": 1, "op": "launch_factory", "id": identifier}).encode()],
            [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", [stdout.fileno(), stderr.fileno()]))],
        )
        thread = threading.Thread(target=worker_exec.handle_connection, args=(executor,), daemon=True)
        thread.start()
        packets = []
        try:
            assert full.wait(2), "launch did not reach downstream event backpressure"
            # Keep the peer open and undrained until the handler has finished.
            thread.join(timeout=1)
            assert not thread.is_alive(), "error reporting blocked on the full controller socket"
            assert executor.fileno() == -1
            assert len(received_fds) == 2
            for fd in received_fds:
                with pytest.raises(OSError) as closed:
                    os.fstat(fd)
                assert closed.value.errno == errno.EBADF
            assert stat.S_ISREG(os.fstat(stdout.fileno()).st_mode)
            assert stat.S_ISREG(os.fstat(stderr.fileno()).st_mode)
        finally:
            # A mutation that restores blocking error sends must fail the join,
            # not leave a wedged handler behind. Drain even on assertion failure.
            controller.settimeout(.1)
            deadline = time.monotonic() + 3
            try:
                while time.monotonic() < deadline:
                    try:
                        packet = controller.recv(4096)
                    except socket.timeout:
                        continue
                    if not packet:
                        break
                    packets.append(json.loads(packet))
            finally:
                controller.close()
                thread.join(timeout=2)
            assert not thread.is_alive(), "fixture could not unstick handler by draining peer"
        assert packets
        assert len(packets) == len(sent)
        assert all(packet["status"] == "event" for packet in packets)
        assert not any(packet.get("status") == "terminal" for packet in packets)


@pytest.mark.skipif(sys.platform != "linux", reason="Linux factory executor uses SOCK_SEQPACKET")
@pytest.mark.parametrize(
    "ready,terminal,supervisor_exit,diagnostic",
    [
        (False, {"exit_code": 0}, 0, "invalid cleanup report"),
        (True, {}, 0, "invalid cleanup report"),
        (True, {"exit_code": None}, 0, "invalid cleanup report"),
        (True, {"exit_code": True}, 0, "invalid cleanup report"),
        (True, {"exit_code": "0"}, 0, "invalid cleanup report"),
        (True, {"exit_code": 0.0}, 0, "invalid cleanup report"),
        (True, {"exit_code": 0}, 1, "abnormal supervisor exit"),
        (True, {"exit_code": 0}, -signal.SIGKILL, "abnormal supervisor exit"),
        (True, {"exit_code": 0, "error": "children survived"}, 0, "worklink_factory_reap_refused: children survived"),
    ],
    ids=["not-ready", "missing-code", "null-code", "bool-code", "string-code", "float-code",
         "failed-supervisor", "killed-supervisor", "refused"],
)
def test_wait_factory_rejects_invalid_terminal(tmp_path, ready, terminal, supervisor_exit, diagnostic):
    parent, child = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    process = Mock(pid=123)
    process.wait.return_value = supervisor_exit
    events = []
    proc = worker_exec._FactoryProcess(process, parent, events.append)
    with parent, child, (tmp_path / "output").open("w+b") as output:
        if ready:
            child.send(json.dumps({"kind": "ready"}).encode())
        child.send(json.dumps({"kind": "terminal", **terminal}).encode())
        child.close()
        with pytest.raises(RuntimeError, match=diagnostic):
            worker_exec._wait_factory(proc, 10, output.fileno(), 64, output.fileno(), 64)
        assert parent.fileno() == -1
    assert proc.done.is_set()
    assert proc.returncode is None
    assert diagnostic in proc.error
    assert events == [{"kind": "event", "event": "worklink_factory_supervisor_lost", "error": proc.error}]
    process.kill.assert_not_called()


@pytest.mark.parametrize("git_intake", [False, True], ids=["canary", "git-intake"])
def test_factory_descendant_cannot_write_controller_canary_and_negative_control_is_live(
    monkeypatch: pytest.MonkeyPatch,
    git_intake: bool,
) -> None:
    if sys.platform != "linux" or os.geteuid() != 0:
        pytest.skip("requires Linux root, unavailable in unprivileged sandboxes")
    from mimir_cultivate.worklink.compute import LocalSubprocessComputeBackend, WorkSpec

    observed = worker_exec.get_identities()
    monkeypatch.setattr(identities, "get_identities", lambda: observed)
    # Probe kernel authority in a disposable child, not the pytest process.
    fd = os.open("/tmp", os.O_RDONLY | os.O_DIRECTORY)
    probe = os.fork()
    if probe == 0:
        try:
            worker_exec._drop_worker(fd)
        except PermissionError:
            os._exit(77)
        except BaseException:
            os._exit(1)
        os._exit(0)
    os.close(fd)
    _, status = os.waitpid(probe, 0)
    if os.waitstatus_to_exitcode(status) == 77:
        pytest.skip("Linux root sandbox lacks authority for the real worker identity drop")
    assert os.waitstatus_to_exitcode(status) == 0

    repo = worker_exec.worklink_checkout_root() / f"factory-test-{uuid.uuid4()}"
    boundary = Path("/tmp") / f"factory-exec-{uuid.uuid4()}"
    checkout = repo / "41-2" / "checkout"
    home_root = boundary / "homes"
    controller_home = boundary / "controller"
    socket_path = boundary / "executor.sock"
    try:
        try:
            checkout.mkdir(parents=True)
            repo.chmod(0o755)
            boundary.mkdir(mode=0o755)
            boundary.chmod(0o755)
            home_root.mkdir(mode=0o710)
            os.chown(home_root, 0, observed.worklink_gid)
            home_root.chmod(0o710)
            os.chown(checkout, observed.mimir_uid, observed.worklink_gid)
            checkout.chmod(0o2770)
            os.chown(checkout.parent, observed.mimir_uid, observed.worklink_gid)
            checkout.parent.chmod(0o2700)
            controller_home.mkdir(mode=0o700)
            os.chown(controller_home, observed.mimir_uid, observed.mimir_uid)
        except PermissionError:
            pytest.skip("root sandbox cannot prepare real Worklink checkout ownership")
        canary = controller_home / "canary"
        canary.write_text("original")
        os.chown(canary, observed.mimir_uid, observed.mimir_uid)
        canary.chmod(0o600)
        monkeypatch.setattr(worker_exec, "HOME_ROOT", home_root)
        python = shutil.which("python3", path="/usr/bin:/bin")
        if python is None:
            pytest.skip("requires system python3 accessible to both non-root identities")
        grandchild = (
            "import os, pathlib\n"
            "print('euid=' + str(os.geteuid()), flush=True)\n"
            "try:\n"
            " pathlib.Path(os.environ['CANARY']).write_text('attacked')\n"
            "except PermissionError:\n"
            " print('write-denied', flush=True)\n"
            "else:\n"
            " print('write-allowed', flush=True)\n"
        )
        payload = (
            "import subprocess, sys; "
            f"sys.exit(subprocess.run([sys.executable, '-c', {grandchild!r}], "
            # Hang guard for the grandchild, not an identity-switch latency bound.
            f"start_new_session=True, timeout={SUBPROCESS_HANG_GUARD_SECONDS}).returncode)"
        )
        if git_intake:
            git = shutil.which("git", path="/usr/bin:/bin")
            if git is None:
                pytest.skip("requires system Git")
            sibling = repo / "untrusted"
            sibling.mkdir(mode=0o755)
            for path in (checkout, sibling):
                subprocess.run([git, "init", str(path)], check=True, capture_output=True)
                for entry in (path / ".git").rglob("*"):
                    os.chown(entry, observed.mimir_uid, observed.worklink_gid)
                os.chown(path / ".git", observed.mimir_uid, observed.worklink_gid)
            tracked = checkout / "tracked-bin"
            tracked.write_text("echo factory")
            os.chown(tracked, observed.mimir_uid, observed.worklink_gid)
            for arguments in (
                ["add", "tracked-bin"],
                ["-c", "user.name=Factory Test", "-c", "user.email=factory@example.test", "commit", "-m", "initial"],
            ):
                subprocess.run(
                    [git, "-C", str(checkout), *arguments], check=True, capture_output=True,
                    user=observed.mimir_uid, group=observed.worklink_gid, extra_groups=[],
                    env={"PATH": "/usr/bin:/bin", "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null"},
                )
            payload = (
                "import os, subprocess\n"
                f"assert os.geteuid() == {observed.worklink_uid}\n"
                f"git = {git!r}\n"
                "result = subprocess.run([git, 'rev-parse', '--show-toplevel'], capture_output=True, text=True)\n"
                "assert result.returncode == 0, result.stderr\n"
                f"assert result.stdout.strip() == {str(checkout)!r}\n"
                "assert 'GIT_CONFIG_COUNT' not in os.environ\n"
                "from pathlib import Path\n"
                "Path('tracked-bin').chmod(0o755)\n"
                "result = subprocess.run([git, 'clone', '--local', '.', '.factory-sandboxes/run'], capture_output=True, text=True)\n"
                "assert result.returncode == 0, result.stderr\n"
                "Path('.factory-sandboxes/run/run.json').write_text('{\"status\":\"running\"}')\n"
                "Path('.factory-runtime/data/opencode/opencode.db').write_text('retained-session')\n"
                f"result = subprocess.run([git, '-C', {str(sibling)!r}, 'rev-parse', '--show-toplevel'], capture_output=True, text=True)\n"
                "assert result.returncode != 0 and 'dubious ownership' in result.stderr, result\n"
                f"result = subprocess.run([git, 'clone', '--local', {str(sibling)!r}, 'sibling-clone'], capture_output=True, text=True)\n"
                "assert result.returncode != 0, result\n"
            )

        control_launch = False

        async def controller_run():
            client = WorkerClient.for_factory_checkout(
                checkout, issue_id=41, attempt=2, socket_path=socket_path,
            )
            if control_launch:
                client._launch_op = "launch_factory_control"
            backend = LocalSubprocessComputeBackend(
                _worker_client=client,
            )
            spec = WorkSpec(
                issue_id=41, attempt=2, repo_url="", base_ref="", branch="",
                prompt="", rules=None, test_command="", backend="feature_factory",
                execution=OPENCODE_FACTORY,
                timeout_s=10, local_checkout=checkout,
                local_argv=[python, "-c", payload], env={"CANARY": str(canary)},
            )
            handle = await backend.launch(spec)
            result = await backend.wait(handle, timeout_s=10)
            return {"exit_code": result.exit_code, "stdout": result.stdout, "stderr": result.stderr}

        def run():
            socket_path.unlink(missing_ok=True)
            with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as listener:
                listener.bind(str(socket_path))
                socket_path.chmod(0o666)
                listener.listen(1)
                listener.settimeout(15)
                read_fd, write_fd = os.pipe()
                pid = os.fork()
                if pid == 0:
                    os.close(read_fd)
                    try:
                        os.setgroups([observed.worklink_gid])
                        os.setresgid(*((observed.mimir_uid,) * 3))
                        os.setresuid(*((observed.mimir_uid,) * 3))
                        result = asyncio.run(controller_run())
                    except BaseException as exc:
                        result = {"error": repr(exc)}
                    os.write(write_fd, json.dumps(result).encode())
                    os._exit(0)
                os.close(write_fd)
                reaped = False
                try:
                    connection, _ = listener.accept()
                    worker_exec.handle_connection(connection)
                    _, status = os.waitpid(pid, 0)
                    reaped = True
                    result = json.loads(os.read(read_fd, 65536))
                    assert os.waitstatus_to_exitcode(status) == 0, result
                    assert "error" not in result, result
                    assert result["exit_code"] == 0, result
                    return result
                finally:
                    os.close(read_fd)
                    if not reaped:
                        os.kill(pid, signal.SIGKILL)
                        os.waitpid(pid, 0)

        def assert_boundary(result):
            assert canary.read_text() == "original", result
            assert result["stdout"] == f"euid={observed.worklink_uid}\nwrite-denied\n"
            assert result["stderr"] == ""

        if git_intake:
            run()
            assert checkout.stat().st_uid == observed.worklink_uid
            assert checkout.parent.stat().st_uid == observed.mimir_uid
            assert stat.S_IMODE(checkout.parent.stat().st_mode) == 0o2750
            assert (checkout / ".git").stat().st_uid == observed.worklink_uid
            assert (checkout / ".factory-sandboxes/run/run.json").stat().st_uid == observed.worklink_uid
            monkeypatch.setattr(worker_exec, "_normalize_checkout_fd", Mock(side_effect=AssertionError("recovery traversed worker tree as root")))
            payload = (
                "import os; from pathlib import Path\n"
                f"assert os.geteuid() == {observed.worklink_uid}\n"
                "assert Path('.factory-runtime/data/opencode/opencode.db').read_text() == 'retained-session'\n"
                "state = Path('.factory-sandboxes/run/run.json')\n"
                "assert state.read_text() == '{\"status\":\"running\"}'\n"
                "state.write_text('{\"status\":\"resumed\"}')\n"
                "Path('.factory-runtime/data/opencode/auth.json').write_text('retained-auth')\n"
            )
            run()
            assert json.loads((checkout / ".factory-sandboxes/run/run.json").read_text()) == {"status": "resumed"}
            control_launch = True
            payload = (
                "import os; from pathlib import Path\n"
                f"assert os.geteuid() == {observed.worklink_uid}\n"
                "assert Path('.factory-runtime/data/opencode/auth.json').read_text() == 'retained-auth'\n"
            )
            run()
            return
        assert_boundary(run())

        def controller_identity(checkout_fd, home):
            os.setgroups([])
            os.setresgid(*((observed.mimir_uid,) * 3))
            os.setresuid(*((observed.mimir_uid,) * 3))
            os.setsid()
            os.fchdir(checkout_fd)

        monkeypatch.setattr(worker_exec, "_drop_factory", controller_identity)
        vulnerable = run()
        assert vulnerable["stdout"] == f"euid={observed.mimir_uid}\nwrite-allowed\n"
        assert canary.read_text() == "attacked"
        with pytest.raises(AssertionError):
            assert_boundary(vulnerable)
    finally:
        shutil.rmtree(repo, ignore_errors=True)
        shutil.rmtree(boundary, ignore_errors=True)


def test_worker_payload_cannot_reach_controller_canary_and_detector_is_live() -> None:
    if sys.platform != "linux" or os.geteuid() != 0:
        pytest.skip("requires Linux root to exercise the executor identity boundary")

    boundary = Path("/tmp") / f"mimir-worker-exec-{uuid.uuid4()}"
    checkout_root = boundary / "checkouts"
    checkout = checkout_root / ("a" * 64) / "41-2" / "checkout"
    home_root = boundary / "homes"
    controller_home = boundary / "mimir-home"
    socket_path = boundary / "executor.sock"
    checkout.mkdir(parents=True)
    home_root.mkdir(mode=0o710)
    os.chown(home_root, 0, 1002)
    controller_home.mkdir(mode=0o700)
    os.chown(checkout, 1001, 1002)
    checkout.chmod(0o2770)
    os.chown(checkout.parent, 1001, 1002)
    checkout.parent.chmod(0o700)
    os.chown(controller_home, 1001, 1001)
    canary = controller_home / "canary"
    canary.write_text("original")
    os.chown(canary, 1001, 1001)
    canary.chmod(0o600)

    listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    listener.bind(str(socket_path))
    socket_path.chmod(0o666)
    listener.listen(1)
    async def controller_run() -> dict[str, object]:
        canary.write_text("control")
        detector_live = canary.read_text() == "control"
        canary.write_text("original")
        with _authorization(checkout) as authorization:
            stdout_path = boundary / "worker.stdout"
            stderr_path = boundary / "worker.stderr"
            stdout_fd = os.open(stdout_path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
            stderr_fd = os.open(stderr_path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
            from mimir.output_capture import OutputSink

            try:
                process = await WorkerClient(authorization, socket_path=socket_path).launch(
                    local_checkout=checkout,
                    argv=["/bin/sh", "-c", (
                        'cd "$HOME" || exit 60; printf "home-ok\n"; cd /; '
                        'parent=${HOME%/*}; '
                        'if ls "$parent" >/dev/null 2>&1; then exit 61; fi; '
                        'if touch "$parent/sibling" 2>/dev/null; then exit 62; fi; '
                        'if mkdir "$parent/sibling-dir" 2>/dev/null; then exit 63; fi; '
                        'if mv "$HOME" "$parent/renamed" 2>/dev/null; then exit 64; fi; '
                        'if rmdir "$HOME" 2>/dev/null; then exit 65; fi; '
                        'if cat "$CANARY" >/dev/null 2>&1; then exit 66; fi; '
                        'if printf attack > "$CANARY" 2>/dev/null; then exit 67; fi; '
                        'exit 23'
                    )],
                    env={"PATH": "/usr/bin:/bin", "CANARY": str(canary)},
                    identifier=str(uuid.uuid4()),
                    timeout_s=5,
                    stdout_sink=OutputSink(stdout_fd, 4096, stdout_path),
                    stderr_sink=OutputSink(stderr_fd, 4096, stderr_path),
                )
                returncode = await process.wait()
                stdout = stdout_path.read_bytes()
                stderr = stderr_path.read_bytes()
            finally:
                os.close(stdout_fd)
                os.close(stderr_fd)
        return {
            "detector_live": detector_live,
            "returncode": returncode,
            "stdout": stdout.decode(),
            "stderr": stderr.decode(),
        }

    previous_root = worker_exec.ENABLED_CHECKOUT_ROOT
    previous_homes = worker_exec.HOME_ROOT
    worker_exec.ENABLED_CHECKOUT_ROOT = checkout_root
    worker_exec.HOME_ROOT = home_root
    result_read, result_write = os.pipe()
    controller_pid = os.fork()
    if controller_pid == 0:
        os.close(result_read)
        try:
            os.setgroups([1002])
            os.setresgid(1001, 1001, 1001)
            os.setresuid(1001, 1001, 1001)
            payload = json.dumps(asyncio.run(controller_run())).encode()
            os.write(result_write, payload)
            os._exit(0)
        except BaseException as exc:
            os.write(result_write, json.dumps({"error": repr(exc)}).encode())
            os._exit(1)

    os.close(result_write)
    controller_reaped = False
    try:
        connection, _ = listener.accept()
        _pid, uid, _gid = struct.unpack(
            "3i",
            connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i")),
        )
        assert uid == 1001
        worker_exec.handle_connection(connection)
        _, status = os.waitpid(controller_pid, 0)
        controller_reaped = True
        result = json.loads(os.read(result_read, 65536))
        assert os.waitstatus_to_exitcode(status) == 0, result
        assert result["detector_live"] is True
        assert result["returncode"] == 23
        assert result["stdout"] == "home-ok\n"
        assert result["stderr"] == ""
        assert not (home_root / "sibling").exists()
        assert not (home_root / "sibling-dir").exists()
        assert not (home_root / "renamed").exists()
        assert canary.read_text() == "original"
    finally:
        if not controller_reaped:
            try:
                os.kill(controller_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            os.waitpid(controller_pid, 0)
        worker_exec.ENABLED_CHECKOUT_ROOT = previous_root
        worker_exec.HOME_ROOT = previous_homes
        os.close(result_read)
        listener.close()
        shutil.rmtree(boundary, ignore_errors=True)


def test_worker_cannot_cross_attempt_boundary_and_negative_control_is_live() -> None:
    if sys.platform != "linux" or os.geteuid() != 0:
        pytest.skip("the shipped-image proof exercises this real uid boundary in CI")

    boundary = Path("/tmp") / f"mimir-worker-siblings-{uuid.uuid4()}"
    checkout_root = boundary / "checkouts"
    repo_root = checkout_root / ("a" * 64)
    first = repo_root / "41-1" / "checkout"
    second = repo_root / "42-1" / "checkout"
    first.mkdir(parents=True)
    second.mkdir(parents=True)
    canary = second / "sibling-canary"
    canary.write_text("original")
    repo_root.chmod(0o710)
    os.chown(repo_root, 1001, 1002)
    for attempt in (first.parent, second.parent):
        os.chown(attempt, 1001, 1002)
    for checkout in (first, second):
        os.chown(checkout, 1001, 1002)
        checkout.chmod(0o2770)
    os.chown(canary, 1001, 1002)
    canary.chmod(0o660)

    def run_worker() -> dict[str, bool]:
        checkout_fd = os.open(first, os.O_RDONLY | os.O_DIRECTORY)
        result_read, result_write = os.pipe()
        pid = os.fork()
        if pid == 0:
            os.close(result_read)
            try:
                os.setgroups([])
                os.setresgid(1002, 1002, 1002)
                os.setresuid(1002, 1002, 1002)
                os.fchdir(checkout_fd)
                Path("own-write").write_text("owned")
                relative = Path("../../42-1/checkout/sibling-canary")
                observed: dict[str, bool] = {"own_write": True}
                for name, target in (("relative", relative), ("absolute", canary)):
                    try:
                        target.read_text()
                        observed[f"{name}_read"] = True
                    except OSError:
                        observed[f"{name}_read"] = False
                    try:
                        target.write_text("attacked")
                        observed[f"{name}_write"] = True
                    except OSError:
                        observed[f"{name}_write"] = False
                    try:
                        target.unlink()
                        observed[f"{name}_delete"] = True
                    except OSError:
                        observed[f"{name}_delete"] = False
                os.write(result_write, json.dumps(observed).encode())
                os._exit(0)
            except BaseException as exc:
                os.write(result_write, json.dumps({"error": repr(exc)}).encode())
                os._exit(1)

        os.close(result_write)
        os.close(checkout_fd)
        payload = json.loads(os.read(result_read, 65536))
        os.close(result_read)
        _, status = os.waitpid(pid, 0)
        assert os.waitstatus_to_exitcode(status) == 0, payload
        return payload

    try:
        # Negative control: these are the pre-fix executable attempt parents.
        first.parent.chmod(0o710)
        second.parent.chmod(0o710)
        vulnerable = run_worker()
        assert vulnerable["relative_read"] is True
        assert vulnerable["relative_write"] is True
        assert vulnerable["relative_delete"] is True

        canary.write_text("original")
        os.chown(canary, 1001, 1002)
        canary.chmod(0o660)
        first.parent.chmod(0o700)
        second.parent.chmod(0o700)
        isolated = run_worker()
        assert isolated == {
            "own_write": True,
            "relative_read": False,
            "relative_write": False,
            "relative_delete": False,
            "absolute_read": False,
            "absolute_write": False,
            "absolute_delete": False,
        }
        assert canary.read_text() == "original"
        assert (first / "own-write").read_text() == "owned"
    finally:
        shutil.rmtree(boundary, ignore_errors=True)


@pytest.mark.parametrize(
    ("root_name", "issue", "attempt"),
    [
        ("checkouts", 41, 2),
        ("repo-test-checkouts", 41, 7),
        ("opencode-checkouts", 9, 1),
    ],
)
def test_executor_accepts_only_the_three_issued_checkout_shapes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    root_name: str,
    issue: int,
    attempt: int,
) -> None:
    roots = {
        "checkouts": tmp_path / "checkouts",
        "repo-test-checkouts": tmp_path / "repo-test-checkouts",
        "opencode-checkouts": tmp_path / "opencode-checkouts",
    }
    for root in roots.values():
        root.mkdir()
    monkeypatch.setattr(worker_exec, "ENABLED_CHECKOUT_ROOT", roots["checkouts"])
    monkeypatch.setattr(worker_exec, "REPO_TEST_CHECKOUT_ROOT", roots["repo-test-checkouts"])
    monkeypatch.setattr(worker_exec, "OPENCODE_CHECKOUT_ROOT", roots["opencode-checkouts"])
    monkeypatch.setattr(
        worker_exec,
        "get_identities",
        lambda: SimpleNamespace(
            mimir_uid=os.getuid(), worklink_uid=os.getuid(), worklink_gid=os.getgid()
        ),
    )
    path = roots[root_name] / ("a" * 64) / f"{issue}-{attempt}" / "checkout"
    path.mkdir(parents=True)
    path.parent.chmod(0o700)
    path.chmod(0o2770)
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    observed = os.fstat(fd)
    real_readlink = os.readlink
    monkeypatch.setattr(
        worker_exec.os,
        "readlink",
        lambda value: str(path) if str(value).startswith("/proc/self/fd/") else real_readlink(value),
    )
    try:
        accepted_root = worker_exec._validate_checkout(
            fd,
            {
                "device": observed.st_dev,
                "inode": observed.st_ino,
                "issue": issue,
                "attempt": attempt,
            },
        )
        assert accepted_root == roots[root_name]
    finally:
        os.close(fd)


def test_executor_refuses_a_fourth_checkout_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    roots = [tmp_path / name for name in ("checkouts", "repo-test", "opencode")]
    for root in roots:
        root.mkdir()
    monkeypatch.setattr(worker_exec, "ENABLED_CHECKOUT_ROOT", roots[0])
    monkeypatch.setattr(worker_exec, "REPO_TEST_CHECKOUT_ROOT", roots[1])
    monkeypatch.setattr(worker_exec, "OPENCODE_CHECKOUT_ROOT", roots[2])
    path = tmp_path / "fourth" / ("a" * 64) / "41-2" / "checkout"
    path.mkdir(parents=True)
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    observed = os.fstat(fd)
    real_readlink = os.readlink
    monkeypatch.setattr(
        worker_exec.os,
        "readlink",
        lambda value: str(path) if str(value).startswith("/proc/self/fd/") else real_readlink(value),
    )
    try:
        with pytest.raises(RuntimeError, match="exact issued"):
            worker_exec._validate_checkout(
                fd,
                {
                    "device": observed.st_dev,
                    "inode": observed.st_ino,
                    "issue": 41,
                    "attempt": 2,
                },
            )
    finally:
        os.close(fd)
