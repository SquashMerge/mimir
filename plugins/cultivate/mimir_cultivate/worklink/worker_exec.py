from __future__ import annotations

import array
from contextlib import contextmanager
import ctypes
import errno
import fcntl
import hashlib
from dataclasses import dataclass, field
import json
import os
from pathlib import Path, PurePosixPath
import math
import re
import shutil
import signal
import socket
import stat
import struct
import subprocess
import sys
import threading
import time
import uuid
from typing import Any, Callable

from mimir._rmtree import rmtree_missing_ok
from mimir_cultivate import install_identity
from .checkout import _normalize_checkout_fd
from .identities import get_identities
from .rust_environment import disable_rustup_auto_install
from .worker_client import (
    DEFAULT_EXECUTOR_SOCKET,
    ENABLED_CHECKOUT_ROOT,
    MAX_PROJECTION_BYTES,
    MAX_REQUEST_BYTES,
    SESSION_BASE_SYNC_TIMEOUT_S,
    _validate_identifier,
    worklink_checkout_root,
)
from .run_state import process_start_ticks, valid_process_epoch

HOME_ROOT = Path("/var/lib/mimir-worklink/homes")
REPO_TEST_CHECKOUT_ROOT = Path("/var/lib/mimir-worklink/repo-test-checkouts")
OPENCODE_CHECKOUT_ROOT = Path("/var/lib/mimir-worklink/opencode-checkouts")
REPO_TEST_UV_CACHE = Path("/opt/mimir-worklink/uv-cache")
MAX_FDS = 3
# Deliberately not imported from worker_client: this value must describe the
# immutable executor installed in the root-owned image, not mutable controller code.
EXECUTOR_PROTOCOL_IDENTITY = "worklink-executor-v36-pr-checkout-prune"
# A launch records this nonce durably in the controller's leaf run state. It is
# deliberately independent of image/protocol identity, which survives redeploys.
EXECUTOR_INSTANCE_ID = str(uuid.uuid4())
EXECUTOR_SOURCE_COMMIT_PATH = Path("/opt/mimir-worklink/executor-source-commit")
_STALE_EXECUTOR_DIAGNOSTIC = (
    "stale root executor image: controller and mimir_cultivate.worklink.worker_exec protocol "
    "or install identities do not match; rebuild the image and restart the container"
)
_CONTROLLER_CANCELLATION_GRACE_S = 10.0
_PROCESS_GROUP_KILL_TIMEOUT_S = 5.0
_PROCESS_REAP_TIMEOUT_S = 5.0
_PR_SET_NO_NEW_PRIVS = 38
_PR_CAPBSET_DROP = 24
_PR_CAP_AMBIENT = 47
_PR_CAP_AMBIENT_CLEAR_ALL = 4
_CAP_SETGID = 6
_CAP_SETUID = 7
_CAP_SETPCAP = 8
_LINUX_CAPABILITY_VERSION_3 = 0x20080522
_LINUX_CAPABILITY_U32S_3 = 2
_LAUNCH_FIELDS = frozenset({
    "version", "op", "id", "issue", "attempt", "device", "inode",
    "argv", "env", "projections", "timeout_s", "stdout_limit", "stderr_limit",
    "executor_identity", "home_projection_profile", "retirement",
})
_PATH_LAUNCH_FIELDS = frozenset({
    "version", "op", "id", "issue", "attempt", "path", "run_uid",
    "argv", "env", "projections", "timeout_s", "stdout_limit", "stderr_limit",
    "executor_identity", "home_projection_profile", "retirement",
})
_CANCEL_FIELDS = frozenset({"version", "op", "id", "executor_identity"})
_LEAF_RETIREMENT_FIELDS = _CANCEL_FIELDS | {
    "executor_instance_id", "executor_process_epoch", "shim_pid", "process_start_ticks",
}
_FACTORY_CANCEL_FIELDS = frozenset({"version", "op", "executor_identity", "handle"})
_FACTORY_HANDLE_FIELDS = frozenset({"substrate", "identifier", "process_start_ticks", "shim_pid"})
_IDENTITY_FIELDS = frozenset({"version", "op", "executor_identity"})
_ATTEMPT_DELETE_FIELDS = _IDENTITY_FIELDS | {"path", "issue", "attempt"}
_FACTORY_WRITE_FIELDS = frozenset({
    "version", "op", "executor_identity", "path", "issue", "attempt", "run_uid",
    "run_id", "relative_path", "content",
})
_FACTORY_EDIT_FIELDS = frozenset({
    "version", "op", "executor_identity", "path", "issue", "attempt", "run_uid",
    "run_id", "relative_path", "old_string", "new_string", "replace_all",
})
_jobs: dict[str, subprocess.Popen[bytes] | _FactoryProcess] = {}
_launching: set[str] = set()
# Retain only identities, for this executor's lifetime. Evicting them would make
# an already-reaped worker indistinguishable from a never-issued identifier.
# Exit status still travels over the original launch connection.
_exited: set[str] = set()
_jobs_lock = threading.Lock()
_repo_test_trees_lock = threading.Lock()
_OUTPUT_LIMIT_POLL_S = 0.01
_FACTORY_STOP_TIMEOUT_S = 5.0


@dataclass
class _FactoryProcess:
    process: subprocess.Popen[bytes]
    channel: socket.socket
    emit: Callable[[dict[str, Any]], None]
    done: threading.Event = field(default_factory=threading.Event)
    error: str | None = None
    returncode: int | None = None
    stop_deadline: float | None = None
    control_output: tuple[_ControlOutput, ...] = ()
    admission_pending: bool = False
    stop_lock: threading.Lock = field(default_factory=threading.Lock)

    @property
    def pid(self) -> int:
        return self.process.pid

    def request_stop(self) -> None:
        with self.stop_lock:
            if self.done.is_set() or self.stop_deadline is not None:
                return
            # Controller and collector deadlines can request the same retirement.
            # A second unread packet would reset the supervisor's terminal socket.
            self.stop_deadline = time.monotonic() + _FACTORY_STOP_TIMEOUT_S
            try:
                self.channel.send(b"stop", socket.MSG_DONTWAIT)
            except OSError:
                # A full queue already carries a stop; EOF means the monitor will
                # detect the lost supervisor rather than acknowledging cleanup.
                pass

    def stop(self) -> None:
        self.request_stop()
        if not self.done.wait(_FACTORY_STOP_TIMEOUT_S + _PROCESS_REAP_TIMEOUT_S):
            raise RuntimeError("worklink_factory_reap_refused: supervisor did not finish")
        if self.error is not None:
            raise RuntimeError(self.error)


class _CapHeader(ctypes.Structure):
    _fields_ = [("version", ctypes.c_uint32), ("pid", ctypes.c_int)]


class _CapData(ctypes.Structure):
    _fields_ = [
        ("effective", ctypes.c_uint32),
        ("permitted", ctypes.c_uint32),
        ("inheritable", ctypes.c_uint32),
    ]


def _libc_call(name: str, *args: object) -> None:
    function = getattr(ctypes.CDLL(None, use_errno=True), name)
    if function(*args) != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))


def _set_capabilities(capabilities: set[int]) -> None:
    header = _CapHeader(_LINUX_CAPABILITY_VERSION_3, 0)
    data = (_CapData * _LINUX_CAPABILITY_U32S_3)()
    for capability in capabilities:
        index, offset = divmod(capability, 32)
        bit = 1 << offset
        data[index].effective |= bit
        data[index].permitted |= bit
    _libc_call("capset", ctypes.byref(header), ctypes.byref(data))


def _last_capability() -> int:
    try:
        return int(Path("/proc/sys/kernel/cap_last_cap").read_text().strip())
    except (OSError, ValueError):
        return 63


def _arm_parent_death_signal(expected_parent_pid: int) -> None:
    """Arm Linux's parent-death signal, with a documented portable fallback.

    Non-Linux kernels do not provide ``prctl(PR_SET_PDEATHSIG)``. On those
    platforms normal controller cancellation and reaping still apply, but a
    sudden controller death may orphan the worker.
    """
    if not sys.platform.startswith("linux"):
        return
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(1, signal.SIGKILL, 0, 0, 0) != 0:  # PR_SET_PDEATHSIG
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))
    # The parent can die before prctl runs; close that race explicitly.
    if os.getppid() != expected_parent_pid:
        os._exit(128 + signal.SIGKILL)


def _drop_worker_privileges() -> None:
    """Irreversibly remove authority before any worker or daemon exec."""
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(_PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))
    if libc.prctl(_PR_CAP_AMBIENT, _PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0) != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))
    retained = {_CAP_SETPCAP, _CAP_SETUID, _CAP_SETGID}
    _set_capabilities(retained)
    for capability in range(_last_capability() + 1):
        if libc.prctl(_PR_CAPBSET_DROP, capability, 0, 0, 0) != 0:
            error = ctypes.get_errno()
            raise OSError(error, os.strerror(error))
    _set_capabilities({_CAP_SETUID, _CAP_SETGID})
    os.setgroups([])
    os.setresgid(get_identities().worklink_gid, get_identities().worklink_gid, get_identities().worklink_gid)
    os.setresuid(get_identities().worklink_uid, get_identities().worklink_uid, get_identities().worklink_uid)
    _set_capabilities(set())
    # Issued checkouts are shared with the controller through group worklink.
    # Keep worker-created directories group-writable for controller cleanup;
    # the executor/controller itself uses 022, and neither grants other-write.
    os.umask(0o002)
    _verify_worker_identity()


def _drop_worker(checkout_fd: int) -> None:
    _drop_worker_privileges()
    os.setsid()
    os.fchdir(checkout_fd)
    _verify_worker_identity()


#: OpenCode's data directory for a factory run, relative to the checkout the
#: worker chdir'd into. This MUST stay in step with the ``XDG_DATA_HOME`` that
#: ``compute.py`` exports for the same run: the executor writes auth here and
#: OpenCode reads it from there, so a divergence silently produces
#: ``AI_LoadAPIKeyError: OpenAI API key is missing`` seconds into the run with no
#: other symptom. It sits BESIDE the checkout rather than inside it, because a
#: data dir within the snapshotted tree makes every ``git add --all`` index the
#: previous snapshot's objects (chainlink #1610 attempt 6, #1933).


def _drop_factory(checkout_fd: int, home: Path) -> None:
    _drop_worker(checkout_fd)


def _drop_launch_worker(checkout_fd: int, home: Path, operation: str, environment: dict[str, str]) -> None:
    if operation == "launch_factory":
        _drop_factory(checkout_fd, home)
    else:
        _drop_worker(checkout_fd)
    if operation == "launch_format":
        from .format_worker import restrict_formatter

        restrict_formatter(checkout_fd, home, environment)
    if operation in {"launch_repo_exec", "launch_review_exec", "launch_scratch"}:
        from .format_worker import restrict_pr_execution

        restrict_pr_execution(checkout_fd, home, environment)
    # Never write inside a worker-owned scratch parent while privileged. This
    # marker is supplied only for gates with explicitly configured scratch.
    scratch = environment.get("WORKLINK_GATE_SCRATCH")
    if scratch is not None:
        Path(scratch).mkdir(mode=0o700, exist_ok=True)


def _status_fields() -> dict[str, str]:
    result: dict[str, str] = {}
    for line in Path("/proc/self/status").read_text().splitlines():
        if ":" in line:
            key, value = line.split(":", 1)
            result[key] = value.strip()
    return result


def _verify_worker_identity() -> None:
    if os.getresuid() != (get_identities().worklink_uid,) * 3 or os.getresgid() != (get_identities().worklink_gid,) * 3:
        raise RuntimeError("worker identity drop failed")
    if os.getgroups():
        raise RuntimeError("worker supplementary groups were not cleared")
    status = _status_fields()
    for field in ("CapInh", "CapPrm", "CapEff", "CapAmb", "CapBnd"):
        if int(status.get(field, "1"), 16) != 0:
            raise RuntimeError("worker capabilities were not cleared")
    if status.get("NoNewPrivs") != "1":
        raise RuntimeError("worker no-new-privileges was not set")


def _received_fds(ancillary: list[tuple[int, int, bytes]]) -> list[int]:
    result: list[int] = []
    for level, kind, data in ancillary:
        if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
            values = array.array("i")
            values.frombytes(data[: len(data) - len(data) % values.itemsize])
            result.extend(values)
    return result


def _positive_integer(request: dict[str, Any], field: str) -> int:
    value = request.get(field)
    if type(value) is not int or value < 1:
        raise RuntimeError(f"worker {field} must be a positive integer")
    return value


def _identity_integer(request: dict[str, Any], field: str) -> int:
    value = request.get(field)
    if type(value) is not int or value < 0:
        raise RuntimeError(f"worker {field} identity is invalid")
    return value


def _issued_checkout_relative(resolved: Path) -> tuple[Path, Path]:
    matches: list[tuple[Path, Path]] = []
    for root in (ENABLED_CHECKOUT_ROOT, REPO_TEST_CHECKOUT_ROOT, OPENCODE_CHECKOUT_ROOT):
        try:
            canonical = root.resolve(strict=True)
            matches.append((root, resolved.relative_to(canonical)))
        except (OSError, ValueError):
            continue
    if len(matches) != 1:
        raise RuntimeError("received checkout FD is not the exact issued checkout")
    return matches[0]


def _validate_checkout(fd: int, request: dict[str, Any]) -> Path:
    issue = _positive_integer(request, "issue")
    attempt = _positive_integer(request, "attempt")
    device = _identity_integer(request, "device")
    inode = _identity_integer(request, "inode")
    observed = os.fstat(fd)
    if not stat.S_ISDIR(observed.st_mode):
        raise RuntimeError("received checkout FD is not a directory")
    if (observed.st_dev, observed.st_ino) != (device, inode):
        raise RuntimeError("received checkout FD identity does not match request")
    resolved = Path(os.readlink(f"/proc/self/fd/{fd}"))
    root, relative = _issued_checkout_relative(resolved)
    if (
        len(relative.parts) != 3
        or re.fullmatch(r"[0-9a-f]{64}", relative.parts[0]) is None
        or relative.parts[1] != f"{issue}-{attempt}"
        or relative.parts[2] != "checkout"
        or (root == OPENCODE_CHECKOUT_ROOT and attempt != 1)
    ):
        raise RuntimeError("received checkout FD is not the exact issued checkout")
    boundary = resolved.parent.stat(follow_symlinks=False)
    if (
        not stat.S_ISDIR(boundary.st_mode)
        or boundary.st_uid != get_identities().mimir_uid
        or boundary.st_gid != get_identities().worklink_gid
        or stat.S_IMODE(boundary.st_mode) not in {0o700, 0o710}
    ):
        raise RuntimeError("issued checkout isolation boundary is invalid")
    owner_uid = (
        get_identities().worklink_uid
        if stat.S_IMODE(boundary.st_mode) == 0o710
        else get_identities().mimir_uid
    )
    if observed.st_uid != owner_uid or observed.st_gid != get_identities().worklink_gid:
        raise RuntimeError("issued checkout ownership is invalid")
    if stat.S_IMODE(observed.st_mode) != 0o2770:
        raise RuntimeError("issued checkout mode is invalid")
    return root


def _open_path_checkout(request: dict[str, Any]) -> int:
    issue = _positive_integer(request, "issue")
    attempt = _positive_integer(request, "attempt")
    path_value = request.get("path")
    if not isinstance(path_value, str) or not path_value.startswith("/") or "\x00" in path_value:
        raise RuntimeError("path-addressed checkout path is invalid")
    if request.get("run_uid") != get_identities().worklink_uid:
        raise RuntimeError("path-addressed checkout requested an invalid worker uid")
    try:
        root = worklink_checkout_root().resolve(strict=True)
        requested = Path(path_value)
        resolved = requested.resolve(strict=True)
        relative = resolved.relative_to(root)
    except (OSError, ValueError):
        raise RuntimeError("path-addressed checkout is outside the Worklink root") from None
    if (
        requested != resolved
        or len(relative.parts) != 2
        or re.fullmatch(r"[A-Za-z0-9._-]+", relative.parts[0]) is None
        or relative.parts[1] != f"{issue}-{attempt}"
    ):
        raise RuntimeError("path-addressed checkout shape is invalid")
    observed = resolved.stat(follow_symlinks=False)
    if (
        not stat.S_ISDIR(observed.st_mode)
        or observed.st_uid != get_identities().mimir_uid
        or observed.st_gid != get_identities().worklink_gid
        or stat.S_IMODE(observed.st_mode) != 0o2770
    ):
        raise RuntimeError("path-addressed checkout ownership or mode is invalid")
    return os.open(
        resolved,
        os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0),
    )


def _open_factory_checkout(
    request: dict[str, Any], *, for_launch: bool = False, hold_boundary: bool = False,
    restore_retained: bool = False,
) -> int | tuple[int, int]:
    """Validate, then transfer/reopen; launch platform checks precede mutation."""
    issue = _positive_integer(request, "issue")
    attempt = _positive_integer(request, "attempt")
    identities = get_identities()
    raw = request.get("path")
    if not isinstance(raw, str) or "\x00" in raw or request.get("run_uid") != identities.worklink_uid:
        raise RuntimeError("factory checkout path or invalid worker uid")
    path = Path(raw)
    try:
        relative = path.relative_to(worklink_checkout_root())
    except ValueError:
        raise RuntimeError("factory checkout is outside the Worklink root") from None
    if (
        not path.is_absolute() or str(path) != raw
        or len(relative.parts) != 3
        or re.fullmatch(r"[A-Za-z0-9._-]+", relative.parts[0]) is None
        or relative.parts[0] in {".", ".."}
        or relative.parts[1:] != (f"{issue}-{attempt}", "checkout")
    ):
        raise RuntimeError("factory checkout shape is invalid")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW
    boundary_fd = os.open("/", flags)
    checkout_fd = -1
    try:
        # Anchor every component. A worker-writable ancestor could otherwise
        # replace the boundary while root walks or chowns the checkout.
        for component in path.parent.parts[1:]:
            parent = os.fstat(boundary_fd)
            if restore_retained and not parent.st_mode & (
                    0o010 if parent.st_gid == identities.worklink_gid else 0o001):
                # Repair is confined to the attempt, never private ancestors.
                raise RuntimeError("retained_checkout_access_invalid: ancestor")
            if parent.st_uid not in {0, identities.mimir_uid} or (
                (parent.st_mode & 0o002 or (
                    parent.st_gid == identities.worklink_gid and parent.st_mode & 0o020
                )) and not parent.st_mode & stat.S_ISVTX
            ):
                raise RuntimeError("factory checkout ancestor is worker-writable")
            child_fd = os.open(component, flags, dir_fd=boundary_fd)
            os.close(boundary_fd)
            boundary_fd = child_fd
        fcntl.flock(boundary_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        boundary = os.fstat(boundary_fd)
        mode = stat.S_IMODE(boundary.st_mode)
        if restore_retained and boundary.st_gid != identities.worklink_gid:
            from .checkout import _preflight_controller_tree

            # Init's recursive chown, not failure retention, can reclaim every
            # inode while leaving the 2750 barrier intact. Never re-walk a tree
            # accessible to the worker: validate the private barrier first.
            if boundary.st_uid != identities.mimir_uid or mode != 0o2750:
                raise RuntimeError("retained_checkout_access_invalid: boundary")
            checkout_fd = os.open("checkout", flags, dir_fd=boundary_fd)
            info = os.fstat(checkout_fd)
            if (info.st_dev, info.st_ino) != (request["device"], request["inode"]):
                raise RuntimeError("retained_checkout_access_invalid: checkout_identity")
            _preflight_controller_tree(checkout_fd, identities.mimir_uid, identities.worklink_gid)
            # The admission mapping stays controller-owned and non-writable by
            # the worker. Only its read group is restored, outside the walk.
            mapping_fd = -1
            runtime_fd = -1
            try:
                try:
                    runtime_fd = os.open(".factory-runtime", flags, dir_fd=boundary_fd)
                except FileNotFoundError:
                    pass
                if runtime_fd >= 0:
                    _preflight_controller_tree(runtime_fd, identities.mimir_uid, identities.worklink_gid)
                try:
                    mapping_fd = os.open("factory-source.json", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                                         dir_fd=boundary_fd)
                except FileNotFoundError:
                    pass  # Canonical runs have no source mapping.
                if mapping_fd >= 0:
                    mapping = os.fstat(mapping_fd)
                    if (not stat.S_ISREG(mapping.st_mode) or mapping.st_uid != identities.mimir_uid
                            or mapping.st_nlink != 1 or stat.S_IMODE(mapping.st_mode) != 0o640):
                        raise RuntimeError("retained_checkout_access_invalid: source_mapping")
                _normalize_checkout_fd(checkout_fd, owner_uid=identities.worklink_uid,
                                       group_gid=identities.worklink_gid)
                if runtime_fd >= 0:
                    _normalize_checkout_fd(runtime_fd, owner_uid=identities.worklink_uid,
                                           group_gid=identities.worklink_gid)
                if mapping_fd >= 0:
                    os.fchown(mapping_fd, -1, identities.worklink_gid)
                # Last change exposes the now-normalized tree, never its parent
                # or the session controller record/lock in daemon state.
                os.fchown(boundary_fd, -1, identities.worklink_gid)
                os.fchmod(boundary_fd, 0o2750)
            finally:
                if mapping_fd >= 0:
                    os.close(mapping_fd)
                if runtime_fd >= 0:
                    os.close(runtime_fd)
            os.close(checkout_fd)
            checkout_fd = -1
            boundary = os.fstat(boundary_fd)
        if (
            boundary.st_uid != identities.mimir_uid
            or boundary.st_gid != identities.worklink_gid
            or mode not in {0o2700, 0o2750}
        ):
            raise RuntimeError("factory checkout isolation boundary is invalid")
        checkout_fd = os.open("checkout", flags, dir_fd=boundary_fd)
        checkout = os.fstat(checkout_fd)
        expected_owner = identities.mimir_uid if mode == 0o2700 else identities.worklink_uid
        if (
            checkout.st_uid != expected_owner
            or checkout.st_gid != identities.worklink_gid
            or stat.S_IMODE(checkout.st_mode) != 0o2770
        ):
            raise RuntimeError("factory checkout ownership or mode is invalid")
        if mode == 0o2700 and request.get("op") in {
            "launch_factory_control", "write_file", "edit_file", "replace_file", "factory_sandbox_ownership",
        }:
            raise RuntimeError("factory control requires an already transferred checkout")
        # Keep contract guards platform-independent, but refuse unsupported
        # launches while the validated tree is still private and unmodified.
        if for_launch and sys.platform != "linux":
            raise RuntimeError("worklink_factory_reap_refused: PR_SET_CHILD_SUBREAPER requires Linux")
        if mode == 0o2700:
            # No worker can reach this new tree until the last chmod. Recovery
            # never repeats this full ownership transfer on an exposed checkout.
            _normalize_checkout_fd(
                checkout_fd, owner_uid=identities.worklink_uid, group_gid=identities.worklink_gid,
            )
            os.fchmod(boundary_fd, 0o2750)
        result: int | tuple[int, int] = (
            (checkout_fd, boundary_fd) if hold_boundary else checkout_fd
        )
        checkout_fd = -1
        if hold_boundary:
            boundary_fd = -1
        return result
    finally:
        if checkout_fd >= 0:
            os.close(checkout_fd)
        if boundary_fd >= 0:
            os.close(boundary_fd)


def _factory_file_relative(request: dict[str, Any]) -> PurePosixPath:
    from .factory_intake import admitted_source_run
    raw = request.get("relative_path")
    if not isinstance(raw, str) or not raw or "\x00" in raw:
        raise RuntimeError("factory file path is invalid")
    relative = PurePosixPath(raw)
    if (
        relative.is_absolute()
        or not relative.parts
        or any(part in {"", ".", ".."} for part in relative.parts)
        or any(part.lower() == ".git" for part in relative.parts)
    ):
        raise RuntimeError("factory file path is invalid")
    run_id = request.get("run_id")
    issue = request.get("issue")
    if (
        not isinstance(run_id, str)
        or not run_id
        or not isinstance(issue, int)
        or isinstance(issue, bool)
        or (run_id not in {str(issue), f"chainlink-{issue}"}
            and not admitted_source_run(Path(request.get("path", "")), issue,
                                        request.get("attempt"), run_id))
        or len(relative.parts) < 3
        or relative.parts[:2] != (".factory-sandboxes", run_id)
    ):
        raise RuntimeError("factory file path is outside the retained run")
    sandbox_relative = relative.parts[2:]
    lowered = tuple(part.lower() for part in sandbox_relative)
    if ".factory" in lowered:
        factory_index = lowered.index(".factory")
        suffix = sandbox_relative[factory_index + 1:]
        if not (
            len(suffix) >= 4
            and suffix[0] == run_id
            and suffix[1].lower() == "worktrees"
            and bool(suffix[2])
        ):
            raise RuntimeError("factory file path targets the factory control plane")
    return relative


def _factory_file_parent(relative: PurePosixPath, *, create: bool) -> tuple[list[int], str]:
    opened = [os.open(".", os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)]
    try:
        for component in relative.parts[:-1]:
            if create:
                try:
                    os.mkdir(component, 0o775, dir_fd=opened[-1])
                except FileExistsError:
                    pass
            opened.append(os.open(
                component,
                os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                dir_fd=opened[-1],
            ))
        return opened, relative.parts[-1]
    except Exception:
        for fd in reversed(opened):
            os.close(fd)
        raise


def _write_all(fd: int, content: bytes) -> None:
    view = memoryview(content)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise RuntimeError("incomplete factory file write")
        view = view[written:]


def _rename_noreplace(directory_fd: int, source: str, destination: str) -> None:
    if sys.platform != "linux":
        raise RuntimeError("atomic create-only publication is unavailable")
    renameat2 = getattr(ctypes.CDLL(None, use_errno=True), "renameat2", None)
    if renameat2 is None:
        raise RuntimeError("atomic create-only publication is unavailable")
    renameat2.argtypes = [
        ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint,
    ]
    renameat2.restype = ctypes.c_int
    if renameat2(
        directory_fd, os.fsencode(source), directory_fd, os.fsencode(destination), 1,
    ) == 0:
        return
    error = ctypes.get_errno()
    if error == errno.EEXIST:
        raise FileExistsError(error, os.strerror(error), destination)
    raise OSError(error, os.strerror(error), destination)


def _run_factory_file_child(request: dict[str, Any]) -> dict[str, object]:
    relative = _factory_file_relative(request)
    operation = request["op"]
    opened, name = _factory_file_parent(relative, create=operation == "write_file")
    fd = -1
    temporary = f".mimir-{os.getpid()}-{os.urandom(8).hex()}.tmp"
    try:
        if operation == "write_file":
            content = request.get("content")
            if not isinstance(content, str):
                raise RuntimeError("factory write content is invalid")
            fd = os.open(
                temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                0o644, dir_fd=opened[-1],
            )
            encoded = content.encode("utf-8")
            _write_all(fd, encoded)
            os.close(fd)
            fd = -1
            try:
                _rename_noreplace(opened[-1], temporary, name)
            except FileExistsError:
                return {"status": "error", "error": "file already exists"}
            return {"status": "ok", "path": relative.as_posix()}
        if operation == "replace_file":
            content = request.get("content")
            if not isinstance(content, str):
                raise RuntimeError("factory replace content is invalid")
            try:
                fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                             dir_fd=opened[-1])
            except FileNotFoundError:
                return {"status": "error", "error": "file does not exist"}
            metadata = os.fstat(fd)
            if not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink != 1 or metadata.st_uid != os.geteuid():
                raise RuntimeError("factory replace target is not a regular owned file")
            encoded = content.encode("utf-8")
            if len(encoded) > 8 * 1024 * 1024:
                raise RuntimeError("factory replace result exceeds size limit")
            os.close(fd)
            fd = -1
            replacement_fd = os.open(
                temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                stat.S_IMODE(metadata.st_mode), dir_fd=opened[-1],
            )
            try:
                os.fchmod(replacement_fd, stat.S_IMODE(metadata.st_mode))
                _write_all(replacement_fd, encoded)
                os.fsync(replacement_fd)
            finally:
                os.close(replacement_fd)
            current = os.stat(name, dir_fd=opened[-1], follow_symlinks=False)
            if (not stat.S_ISREG(current.st_mode) or current.st_dev != metadata.st_dev
                    or current.st_ino != metadata.st_ino or current.st_nlink != 1):
                raise RuntimeError("factory replace target changed during operation")
            os.replace(temporary, name, src_dir_fd=opened[-1], dst_dir_fd=opened[-1])
            return {"status": "ok", "path": relative.as_posix()}
        old = request.get("old_string")
        new = request.get("new_string")
        replace_all = request.get("replace_all")
        if (
            not isinstance(old, str) or not old
            or not isinstance(new, str)
            or not isinstance(replace_all, bool)
        ):
            raise RuntimeError("factory edit arguments are invalid")
        fd = os.open(name, os.O_RDWR | os.O_NOFOLLOW, dir_fd=opened[-1])
        metadata = os.fstat(fd)
        if (
            not stat.S_ISREG(metadata.st_mode)
            or metadata.st_nlink != 1
            or metadata.st_uid != os.geteuid()
            or metadata.st_size > 8 * 1024 * 1024
        ):
            raise RuntimeError("factory edit target is not a bounded regular file")
        raw = b""
        while len(raw) <= metadata.st_size:
            chunk = os.read(fd, min(65536, metadata.st_size + 1 - len(raw)))
            if not chunk:
                break
            raw += chunk
        text = raw.decode("utf-8", "strict")
        occurrences = text.count(old)
        if occurrences == 0:
            return {"status": "error", "error": "old_string not found"}
        if occurrences > 1 and not replace_all:
            return {"status": "error", "error": "old_string is not unique"}
        replacements = occurrences if replace_all else 1
        output_size = len(raw) + replacements * (
            len(new.encode("utf-8")) - len(old.encode("utf-8"))
        )
        if output_size > 8 * 1024 * 1024:
            raise RuntimeError("factory edit result exceeds size limit")
        updated = text.replace(old, new, -1 if replace_all else 1).encode("utf-8")
        replacement_fd = os.open(
            temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            stat.S_IMODE(metadata.st_mode), dir_fd=opened[-1],
        )
        try:
            _write_all(replacement_fd, updated)
        finally:
            os.close(replacement_fd)
        current = os.stat(name, dir_fd=opened[-1], follow_symlinks=False)
        if (
            current.st_dev != metadata.st_dev
            or current.st_ino != metadata.st_ino
            or current.st_nlink != 1
        ):
            raise RuntimeError("factory edit target changed during operation")
        os.rename(temporary, name, src_dir_fd=opened[-1], dst_dir_fd=opened[-1])
        return {"status": "ok", "path": relative.as_posix(), "occurrences": occurrences}
    finally:
        if fd >= 0:
            os.close(fd)
        try:
            os.unlink(temporary, dir_fd=opened[-1])
        except FileNotFoundError:
            pass
        for descriptor in reversed(opened):
            os.close(descriptor)


def _handle_factory_file(
    connection: socket.socket, request: dict[str, Any], fds: list[int],
) -> None:
    expected = _FACTORY_WRITE_FIELDS if request.get("op") in {"write_file", "replace_file"} else _FACTORY_EDIT_FIELDS
    if fds or set(request) != expected:
        raise RuntimeError("factory file request must carry the exact contract and no FDs")
    _validate_executor_identity(request)
    _factory_file_relative(request)
    opened = _open_factory_checkout(request, hold_boundary=True)
    assert isinstance(opened, tuple)
    checkout_fd, boundary_fd = opened
    try:
        payload = json.dumps(request, separators=(",", ":")).encode()
        proc = subprocess.Popen(
            [sys.executable, "-I", "-m", "mimir_cultivate.worklink.worker_exec", "--factory-file-child"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            env={},
            preexec_fn=lambda: _drop_worker(checkout_fd),
            close_fds=True,
            pass_fds=(checkout_fd,),
        )
        try:
            stdout, _ = proc.communicate(payload, timeout=30)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=_PROCESS_REAP_TIMEOUT_S)
            raise RuntimeError("factory file worker timed out") from None
        if proc.returncode != 0 or len(stdout) > MAX_REQUEST_BYTES:
            raise RuntimeError("factory file worker failed")
        response = json.loads(stdout)
        if not isinstance(response, dict) or response.get("status") not in {"ok", "error"}:
            raise RuntimeError("factory file worker returned an invalid result")
        _send(connection, response)
    finally:
        os.close(checkout_fd)
        os.close(boundary_fd)


def _validate_command(request: dict[str, Any]) -> list[str]:
    argv = request.get("argv")
    if (
        not isinstance(argv, list)
        or not argv
        or not argv[0]
        or any(not isinstance(value, str) or "\x00" in value for value in argv)
    ):
        raise RuntimeError("invalid worker command")
    return argv


def _execution_checkout_fd(
    command: list[str], checkout_fd: int, home: Path, *, checkout_root: Path | None = None
) -> int:
    if checkout_root != REPO_TEST_CHECKOUT_ROOT and Path(command[0]).name != "uv":
        return os.dup(checkout_fd)
    if checkout_root == REPO_TEST_CHECKOUT_ROOT:
        with _repo_test_trees_lock:
            source = Path(os.readlink(f"/proc/self/fd/{checkout_fd}"))
            if (source.parent / ".execution-closed").exists() or os.fstat(checkout_fd).st_nlink == 0:
                raise RuntimeError("repo test checkout is closed")
            boundary = _repo_test_execution_boundary(checkout_fd)
            project = boundary / "project"
            if boundary.exists():
                return os.open(project, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            boundary.mkdir(mode=0o710)
            try:
                os.chown(boundary, os.geteuid(), get_identities().worklink_gid)
                observed = os.fstat(checkout_fd)
                # Write recovery information before copying, including partial copies.
                (boundary / "source.json").write_text(json.dumps({
                    "path": str(source), "device": observed.st_dev, "inode": observed.st_ino,
                }))
                return _copy_execution_checkout(checkout_fd, project)
            except BaseException:
                rmtree_missing_ok(boundary)
                raise
    return _copy_execution_checkout(checkout_fd, home / "project")


def _repo_test_execution_boundary(checkout_fd: int) -> Path:
    observed = os.fstat(checkout_fd)
    source = os.readlink(f"/proc/self/fd/{checkout_fd}")
    key = hashlib.sha256(f"{source}:{observed.st_dev}:{observed.st_ino}".encode()).hexdigest()
    return HOME_ROOT / f"repo-test-{key}"


def _copy_execution_checkout(checkout_fd: int, project: Path) -> int:
    shutil.copytree(f"/proc/self/fd/{checkout_fd}", project, symlinks=True)
    project_fd = os.open(
        project,
        os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0),
    )
    try:
        # The execution copy is owned by the RUNNER, not the controller.
        #
        # ``chmod`` is owner-only: the shared ``worklink`` group carries write access
        # but never the right to set a mode. A controller-owned tree therefore fails
        # any provisioning step that chmods a file it did not create, however the
        # group bits are set. npm does exactly that for a workspace package declaring
        # a ``bin``: ``node_modules/<pkg>`` symlinks back into tracked source and npm
        # sets the executable bit on it, so ``npm ci`` dies with EPERM. A ``chmod +x``
        # of a tracked file in a Makefile or setup script fails identically.
        #
        # Nothing reads this tree back as source. Repo tests retain it across legs,
        # outside per-leg HOME, until their issued checkout closes. Other uv
        # launches keep their existing per-HOME copy and cleanup.
        # Runner ownership adds no reach: the runner could already write every path
        # here through the group bits.
        _normalize_checkout_fd(
            project_fd,
            owner_uid=get_identities().worklink_uid,
            group_gid=get_identities().worklink_gid,
        )
    except Exception:
        os.close(project_fd)
        raise
    return project_fd


def _handle_close_repo_test(
    connection: socket.socket, request: dict[str, Any], fds: list[int],
) -> None:
    expected = _IDENTITY_FIELDS | {"issue", "attempt", "device", "inode"}
    if set(request) != expected or len(fds) != 1:
        raise RuntimeError("repo test close requires the exact contract and one FD")
    _validate_executor_identity(request)
    if _validate_checkout(fds[0], request) != REPO_TEST_CHECKOUT_ROOT:
        raise RuntimeError("repo test close requires a disposable repository snapshot")
    # Independent open description: never unlock the controller's received FD.
    lease = os.open(".", os.O_RDONLY | os.O_DIRECTORY, dir_fd=fds[0])
    try:
        with _repo_test_trees_lock:
            # Fail closed if a launch still holds its lease. The periodic sweep
            # retries after it retires; never delete underneath a running leg.
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            source = Path(os.readlink(f"/proc/self/fd/{lease}"))
            (source.parent / ".execution-closed").touch(mode=0o600)
            rmtree_missing_ok(_repo_test_execution_boundary(lease))
    finally:
        os.close(lease)
    _send(connection, {"status": "closed"})


def _sweep_repo_test_execution_trees() -> None:
    """Reclaim copies whose controller and all launches have lost their leases."""
    with _repo_test_trees_lock:
        for boundary in HOME_ROOT.glob("repo-test-*"):
            # Only executor-created metadata, never worker-owned project content.
            if re.fullmatch(r"repo-test-[0-9a-f]{64}", boundary.name) is None:
                continue
            lease = -1
            activity = -1
            try:
                metadata = boundary.stat(follow_symlinks=False)
                if not stat.S_ISDIR(metadata.st_mode) or metadata.st_uid != os.geteuid():
                    continue
                activity = os.open(boundary, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                fcntl.flock(activity, fcntl.LOCK_EX | fcntl.LOCK_NB)
                try:
                    record = json.loads((boundary / "source.json").read_text())
                except (FileNotFoundError, json.JSONDecodeError):
                    # Executor died before publishing recovery metadata. No
                    # worker can have launched from this incomplete copy.
                    rmtree_missing_ok(boundary)
                    continue
                source = Path(record["path"])
                root, relative = _issued_checkout_relative(source)
                if (root != REPO_TEST_CHECKOUT_ROOT or len(relative.parts) != 3
                        or re.fullmatch(r"[0-9a-f]{64}", relative.parts[0]) is None
                        or re.fullmatch(r"[1-9][0-9]*-[1-9][0-9]*", relative.parts[1]) is None
                        or relative.parts[2] != "checkout"):
                    continue
                try:
                    lease = os.open(source, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                except FileNotFoundError:
                    pass
                else:
                    observed = os.fstat(lease)
                    if (observed.st_dev, observed.st_ino) == (record["device"], record["inode"]):
                        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                rmtree_missing_ok(boundary)
            except (OSError, RuntimeError, ValueError, KeyError, TypeError):
                # A live controller/launch (EWOULDBLOCK), or unavailable recovery
                # evidence, is not permission to delete. Retry on the next sweep.
                continue
            finally:
                if lease >= 0:
                    os.close(lease)
                if activity >= 0:
                    os.close(activity)


def _repo_test_execution_sweeper() -> None:
    while True:
        _sweep_repo_test_execution_trees()
        time.sleep(30)


def _validate_environment(value: object) -> dict[str, str]:
    from mimir.otel_credentials import filter_otlp_env

    if not isinstance(value, dict):
        raise RuntimeError("worker environment must be string pairs")
    if "HOME" in value:
        raise RuntimeError("worker HOME is assigned by the executor")
    if "CLAUDE_CONFIG_DIR" in value:
        raise RuntimeError("worker Claude config is assigned by the executor")
    if any(
        not isinstance(key, str)
        or not isinstance(item, str)
        or not key
        or "\x00" in key + item
        for key, item in value.items()
    ):
        raise RuntimeError("worker environment must be string pairs")
    environment = filter_otlp_env(value)
    disable_rustup_auto_install(environment)
    return environment


def _leaf_git_environment(environment: dict[str, str], checkout: Path) -> None:
    """Trust only the executor-validated leaf checkout for this process's Git."""
    if any(name == "GIT_CONFIG" or name.startswith("GIT_CONFIG_") for name in environment):
        raise RuntimeError("leaf worker Git configuration must be assigned by the executor")
    environment.update({
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_COUNT": "1",
        "GIT_CONFIG_KEY_0": "safe.directory",
        "GIT_CONFIG_VALUE_0": str(checkout),
    })


def _project_home(home: Path, projections: object, profile: str = "none") -> None:
    profiles = {
        "none": {},
        "claude_leaf": {".claude/.claude.json": {"hasCompletedOnboarding": True},
                        ".claude/settings.json": {"disableAllHooks": True}},
        "claude_factory": {".claude/.claude.json": {"hasCompletedOnboarding": True}},
    }
    if not isinstance(profile, str) or profile not in profiles:
        raise RuntimeError("unknown worker projection profile")
    if not isinstance(projections, list) or len(projections) > 2:
        raise RuntimeError("at most two worker projections are allowed")
    expected = profiles[profile]
    seen: set[str] = set()
    for projection in projections:
        if not isinstance(projection, dict) or set(projection) != {"path", "document"}:
            raise RuntimeError("invalid projection document")
        path, document = projection["path"], projection["document"]
        if not isinstance(path, str) or path not in expected or path in seen:
            raise RuntimeError("invalid projection destination for selected profile")
        seen.add(path)
        if not isinstance(document, str) or len(document.encode()) > MAX_PROJECTION_BYTES:
            raise RuntimeError("invalid projection document size")
        try:
            parsed = json.loads(document)
        except ValueError as exc:
            raise RuntimeError("invalid projection JSON") from exc
        if not isinstance(parsed, dict) or parsed != expected[path] or any(type(v) is not bool for v in parsed.values()):
            raise RuntimeError("worker projection must use generated configuration")
    if seen != set(expected):
        raise RuntimeError("worker projections do not match selected profile")
    if projections:
        directory = home / ".claude"
        directory.mkdir(mode=0o700)
        for projection in projections:
            fd = os.open(home / projection["path"], os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, "w") as stream:
                stream.write(projection["document"])
    for root, directories, files in os.walk(home):
        for name in directories:
            os.chown(Path(root) / name, get_identities().worklink_uid, get_identities().worklink_gid, follow_symlinks=False)
            os.chmod(Path(root) / name, 0o700, follow_symlinks=False)
        for name in files:
            os.chown(Path(root) / name, get_identities().worklink_uid, get_identities().worklink_gid, follow_symlinks=False)
            os.chmod(Path(root) / name, 0o600, follow_symlinks=False)


def _seed_repo_test_uv_cache(home: Path) -> Path:
    """Copy the immutable deployment cache into one execution's writable HOME."""
    destination = home / ".cache" / "uv"
    try:
        source = REPO_TEST_UV_CACHE.resolve(strict=True)
    except OSError:
        return destination
    metadata = source.stat()
    if (
        not source.is_dir()
        or metadata.st_uid == get_identities().worklink_uid
        or metadata.st_mode & (stat.S_IWGRP | stat.S_IWOTH)
    ):
        raise RuntimeError("repo test uv cache source is not immutable")
    for root, directories, files in os.walk(source):
        for name in (*directories, *files):
            entry = Path(root) / name
            entry_metadata = entry.stat(follow_symlinks=False)
            if stat.S_ISLNK(entry_metadata.st_mode):
                try:
                    resolved_entry = entry.resolve(strict=True)
                    resolved_entry.relative_to(source)
                except (OSError, ValueError):
                    raise RuntimeError(
                        "repo test uv cache source is not immutable"
                    ) from None
                continue
            if (
                entry_metadata.st_uid == get_identities().worklink_uid
                or entry_metadata.st_mode & (stat.S_IWGRP | stat.S_IWOTH)
            ):
                raise RuntimeError("repo test uv cache source is not immutable")
    shutil.copytree(source, destination)
    return destination


def _cleanup_home(home: Path) -> None:
    if not home.exists():
        return
    rmtree_missing_ok(home)


def _process_group_has_live_members(process_group: int) -> bool:
    proc_root = Path("/proc")
    if proc_root.is_dir():
        for entry in proc_root.iterdir():
            if not entry.name.isdigit():
                continue
            try:
                fields = (entry / "stat").read_text().rsplit(")", 1)[1].split()
                if int(fields[2]) == process_group and fields[0] not in {"Z", "X"}:
                    return True
            except (OSError, IndexError, ValueError):
                continue
        return False
    observed = subprocess.run(
        ["ps", "-axo", "pgid=,state="],
        check=False,
        capture_output=True,
        text=True,
    )
    if observed.returncode == 0:
        for line in observed.stdout.splitlines():
            fields = line.split()
            if (
                len(fields) >= 2
                and fields[0] == str(process_group)
                and not fields[1].startswith("Z")
            ):
                return True
        return False
    # Best-effort fallback after process enumeration fails, not proof of exit.
    try:
        os.killpg(process_group, 0)
    except (ProcessLookupError, PermissionError):
        return False
    return True


def _wait_process_group(process_group: int, deadline: float) -> bool:
    while _process_group_has_live_members(process_group):
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.01)
    return True


def _terminate_process_group_pid(process_group: int, timeout_s: float = 5.0) -> None:
    try:
        os.killpg(process_group, signal.SIGTERM)
    except (ProcessLookupError, PermissionError):
        pass
    _wait_process_group(process_group, time.monotonic() + timeout_s)
    if _process_group_has_live_members(process_group):
        try:
            os.killpg(process_group, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
        if not _wait_process_group(
            process_group, time.monotonic() + _PROCESS_GROUP_KILL_TIMEOUT_S
        ):
            raise RuntimeError(
                f"process group {process_group} still has live members after SIGKILL"
            )


def _terminate_process_group(proc: subprocess.Popen[bytes], timeout_s: float = 5.0) -> None:
    if isinstance(proc, _FactoryProcess):
        proc.stop()
        return
    _terminate_process_group_pid(proc.pid, timeout_s)
    try:
        proc.wait(timeout=_PROCESS_REAP_TIMEOUT_S)
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(
            f"process group {proc.pid} leader was not reaped after SIGKILL"
        ) from exc


def _cancel(identifier: str) -> None:
    with _jobs_lock:
        proc = _jobs.get(identifier)
        if proc is None:
            if identifier in _exited:
                return
            raise RuntimeError("unknown worker id")
    _terminate_process_group(proc)


def _send(
    connection: socket.socket, response: dict[str, object], *, nonblocking: bool = False,
) -> None:
    payload = json.dumps(response, separators=(",", ":")).encode()
    if nonblocking:
        connection.send(payload, socket.MSG_DONTWAIT)
    else:
        connection.send(payload)


def _validate_executor_identity(request: dict[str, Any]) -> None:
    if request.get("executor_identity") != EXECUTOR_PROTOCOL_IDENTITY:
        raise RuntimeError(_STALE_EXECUTOR_DIAGNOSTIC)


def _executor_source_commit() -> str:
    try:
        commit = EXECUTOR_SOURCE_COMMIT_PATH.read_text(encoding="ascii").strip()
    except OSError as exc:
        raise RuntimeError("root executor image has no recorded source commit") from exc
    if re.fullmatch(r"[0-9a-f]{40}", commit) is None:
        raise RuntimeError("root executor image has an invalid recorded source commit")
    return commit


def _handle_identity(connection: socket.socket, request: dict[str, Any], fds: list[int]) -> None:
    if fds or set(request) != _IDENTITY_FIELDS:
        raise RuntimeError("invalid executor identity request")
    _validate_executor_identity(request)
    identity = (
        {"mode": "pypi", "distributions": install_identity.executor_identity()["distributions"]}
        if install_identity.EXECUTOR_MARKER.exists() else
        {"mode": "source", "source_commit": _executor_source_commit()}
    )
    _send(connection, {
        "status": "identity",
        "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
        "checkout_root": str(worklink_checkout_root()),
        **identity,
    })


def _handle_delete_attempt(
    connection: socket.socket, request: dict[str, Any], fds: list[int],
) -> None:
    """Remove one leaf checkout as the privileged executor, never the controller.

    The repository parent is controller-only. Anchor every ancestor without
    following links, then let rmtree's fd-based walker unlink worker content.
    No ownership transfer or privileged chmod/walk of worker paths is needed.
    """
    operation = request.get("op")
    prune = operation == "prune_pr_checkout"
    exact_pr = prune or operation == "retire_pr_checkout"
    fields = _ATTEMPT_DELETE_FIELDS | ({"cutoff"} if prune else set())
    if len(fds) != (2 if exact_pr else 0) or set(request) != fields:
        raise RuntimeError("attempt deletion requires the exact contract")
    _validate_executor_identity(request)
    issue = _positive_integer(request, "issue")
    attempt = _positive_integer(request, "attempt")
    raw = request.get("path")
    if not isinstance(raw, str) or "\x00" in raw:
        raise RuntimeError("attempt deletion path is invalid")
    path = Path(raw)
    try:
        relative = path.relative_to(worklink_checkout_root())
    except ValueError:
        raise RuntimeError("attempt deletion is outside the Worklink root") from None
    if (
        str(path) != raw
        or len(relative.parts) != 2
        or re.fullmatch(r"[A-Za-z0-9._-]+", relative.parts[0]) is None
        or relative.parts[0] in {".", ".."}
        or relative.parts[1] != f"{issue}-{attempt}"
    ):
        raise RuntimeError("attempt deletion shape is invalid")
    if exact_pr:
        if re.fullmatch(r"pr-remediation-[0-9a-f]{64}", relative.parts[0]) is None:
            raise RuntimeError("exact PR retirement requires a remediation allocation")
        response = {"status": "deleted", "path": raw}
        if prune:
            cutoff = request["cutoff"]
            if type(cutoff) is not float or not math.isfinite(cutoff):
                raise RuntimeError("invalid PR checkout pruning cutoff")
            with _hold_pr_checkout_without_session(path, issue, attempt):
                response["freed_bytes"] = _retire_exact_pr_checkout(path, *fds, cutoff=cutoff)
        else:
            _retire_exact_pr_checkout(path, *fds)
        _send(connection, response)
        return
    if not shutil.rmtree.avoids_symlink_attacks:
        raise RuntimeError("symlink-safe attempt deletion is unavailable")
    identities = get_identities()
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW
    parent_fd = os.open("/", flags)
    try:
        # Include the final repository parent in the trust check. Unlike the
        # attempt itself, it must not permit a worker to swap a sibling/name.
        for component in (*path.parent.parts[1:], None):
            parent = os.fstat(parent_fd)
            if parent.st_uid not in {0, identities.mimir_uid} or (
                (parent.st_mode & 0o002 or (
                    parent.st_gid == identities.worklink_gid and parent.st_mode & 0o020
                )) and not parent.st_mode & stat.S_ISVTX
            ):
                raise RuntimeError("attempt deletion ancestor is worker-writable")
            if component is not None:
                child_fd = os.open(component, flags, dir_fd=parent_fd)
                os.close(parent_fd)
                parent_fd = child_fd
        try:
            checkout = os.stat(path.name, dir_fd=parent_fd, follow_symlinks=False)
        except FileNotFoundError:
            pass  # Retrying a completed deletion is harmless.
        else:
            if (
                not stat.S_ISDIR(checkout.st_mode)
                or checkout.st_uid != identities.mimir_uid
                or checkout.st_gid != identities.worklink_gid
                or stat.S_IMODE(checkout.st_mode) != 0o2770
            ):
                raise RuntimeError("attempt deletion ownership or mode is invalid")
            rmtree_missing_ok(path.name, dir_fd=parent_fd)
    finally:
        os.close(parent_fd)
    _send(connection, {"status": "deleted", "path": raw})


@contextmanager
def _hold_pr_checkout_without_session(path: Path, issue: int, attempt: int):
    """Exclude admission, and refuse while a session of the current daemon is recorded.

    A session can't continue after the daemon that ran it, but on a persistent
    volume its record stays. A restart interrupts a repair without a release, so
    only the daemon generation tells such a record from a live one. The session's
    job service can outlive the daemon until the session deadline. A record or
    generation that can't be read keeps the checkout.
    """
    from .checkout import checkout_session_key
    from .daemon_service import RuntimePaths, directory_fd, read_json

    identities = get_identities()
    key = checkout_session_key(path, issue, attempt)
    daemon = RuntimePaths().daemon
    with directory_fd(daemon / "sessions") as directory:
        info = os.fstat(directory)
        if info.st_uid != identities.worklink_uid or stat.S_IMODE(info.st_mode) != 0o700:
            raise RuntimeError("invalid session controller directory")
        lock_name = f"{key}.lock"
        flags = os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
        try:
            lock = os.open(lock_name, flags | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=directory)
        except FileExistsError:
            lock = os.open(lock_name, flags, dir_fd=directory)
        else:
            try:
                os.fchown(lock, identities.worklink_uid, identities.worklink_gid)
            except OSError:
                os.close(lock)
                raise
        try:
            info = os.fstat(lock)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != identities.worklink_uid
                    or stat.S_IMODE(info.st_mode) != 0o600 or info.st_nlink != 1):
                raise RuntimeError("invalid session controller lock")
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if not os.path.samestat(info, os.stat(lock_name, dir_fd=directory, follow_symlinks=False)):
                raise RuntimeError("session controller lock changed")
            try:
                record = read_json(daemon / "sessions" / f"{key}.json", uid=identities.worklink_uid, mode=0o600)
            except FileNotFoundError:
                pass
            else:
                launch = read_json(daemon / "launch.json", uid=identities.worklink_uid, mode=0o600)
                recorded, current = record["launch_generation"], launch["launch_generation"]
                if not all(isinstance(value, str) and value for value in (recorded, current)) or recorded == current:
                    raise RuntimeError("PR checkout still has a session controller")
                deadline = record["deadline_at_ms"]
                if type(deadline) is not int or deadline > time.time() * 1000:
                    raise RuntimeError("PR checkout session may still have running jobs")
            yield
        finally:
            os.close(lock)


def _retire_exact_pr_checkout(
    path: Path, pinned_parent: int, pinned_checkout: int, *, cutoff: float | None = None,
) -> int:
    from .checkout import _open_pr_allocation, _pr_parent, _pr_rmtree, disk_usage_bytes

    # Reopen beneath the executor's configured root: neither the path nor the
    # controller's descriptors alone authorize recursive removal.
    with _pr_parent(path) as (parent, _):
        if not os.path.samestat(os.fstat(parent), os.fstat(pinned_parent)):
            raise RuntimeError("exact PR checkout parent changed during retirement")
        original = os.fstat(pinned_checkout)
        fd = _open_pr_allocation(parent, path.name, (original.st_dev, original.st_ino))
        try:
            freed_bytes = 0
            observed = original
            if cutoff is not None:
                freed_bytes = disk_usage_bytes(fd)
                observed = os.fstat(fd)
                if observed.st_mtime >= cutoff:
                    raise RuntimeError("PR checkout is no longer past the pruning cutoff")
            try:
                _pr_rmtree(parent, path.name)
            except OSError:
                if cutoff is not None:
                    # A partial rmtree can change the checkout's directory
                    # mtime. Keep it eligible for a retry on the next tick.
                    os.utime(fd, ns=(observed.st_atime_ns, observed.st_mtime_ns))
                raise
            return freed_bytes
        finally:
            os.close(fd)


def _handle_reclaim_checkout(
    connection: socket.socket, request: dict[str, Any], fds: list[int],
) -> None:
    from .publication_checkout import reclaim_directory, validate_reclaim_checkout

    if set(request) != _IDENTITY_FIELDS | {"issue", "attempt", "device", "inode"} or len(fds) != 1:
        raise RuntimeError("publication reclaim requires the exact contract and one FD")
    _validate_executor_identity(request)
    factory = validate_reclaim_checkout(fds[0], request)
    # Preservation stages via the controller's private Git directory. Grant
    # group access here without handing the resumable repository to mimir.
    failed = reclaim_directory(fds[0], factory=factory)
    # Bound both the path count and encoded bytes, including hostile filenames.
    sample = []
    budget = 60_000
    for path in failed:
        size = len(json.dumps(path).encode())
        if len(sample) >= 200 or size > budget:
            break
        sample.append(path)
        budget -= size
    if len(sample) < len(failed):
        sample.append(f"[{len(failed) - len(sample)} additional unreclaimed paths]")
    _send(connection, {"status": "reclaimed", "failed_paths": sample})


def _handle_factory_sandbox_ownership(
    connection: socket.socket, request: dict[str, Any], fds: list[int],
) -> None:
    from .factory_intake import admitted_source_run
    from .factory_ownership import FactorySandboxOwnershipError, normalize_sandbox

    if (fds or set(request) != _IDENTITY_FIELDS | {
        "path", "issue", "attempt", "run_id", "device", "inode", "repair",
    } or type(request["repair"]) is not bool):
        raise RuntimeError("invalid factory sandbox ownership contract")
    _validate_executor_identity(request)
    identities = get_identities()
    issue = _positive_integer(request, "issue")
    attempt = _positive_integer(request, "attempt")
    observed = (_identity_integer(request, "device"), _identity_integer(request, "inode"))
    run_id = request["run_id"]
    outer = Path(request["path"])
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW
    try:
        outer_fd, boundary_fd = _open_factory_checkout(
            {**request, "run_uid": identities.worklink_uid}, hold_boundary=True,
        )
        fds.extend((outer_fd, boundary_fd))
        if run_id not in (str(issue), f"chainlink-{issue}") and not admitted_source_run(
            outer, issue, attempt, run_id,
        ):
            raise FactorySandboxOwnershipError("sandbox is not the admitted run for this attempt")
        parent_fd = os.open(".factory-sandboxes", flags, dir_fd=outer_fd)
        fds.append(parent_fd)
        parent = os.fstat(parent_fd)
        if (parent.st_dev != os.fstat(outer_fd).st_dev
                or parent.st_uid not in {identities.mimir_uid, identities.worklink_uid}
                or parent.st_gid != identities.worklink_gid):
            raise FactorySandboxOwnershipError("sandbox parent has unexpected ownership or filesystem")
        sandbox_fd = os.open(run_id, flags, dir_fd=parent_fd)
        fds.append(sandbox_fd)
        sandbox = os.fstat(sandbox_fd)
        if (sandbox.st_dev, sandbox.st_ino) != observed or sandbox.st_dev != parent.st_dev:
            raise FactorySandboxOwnershipError("sandbox identity or filesystem changed")
        normalize_sandbox(sandbox_fd, identities, repair=request["repair"])
    except FactorySandboxOwnershipError as exc:
        _send(connection, {"status": exc.code, "reason": exc.reason})
        return
    except (OSError, RuntimeError) as exc:
        detail = f" ({exc.strerror})" if isinstance(exc, OSError) and exc.strerror else ""
        _send(connection, {"status": FactorySandboxOwnershipError.code,
                           "reason": "cannot open or repair the exact sandbox" + detail})
        return
    _send(connection, {"status": "factory_sandbox_owned"})


def _handle_build_outputs(
    connection: socket.socket, request: dict[str, Any], fds: list[int],
) -> None:
    from .build_outputs import operate_outputs
    from .publication_checkout import validate_reclaim_checkout

    if (set(request) != _IDENTITY_FIELDS | {
        "issue", "attempt", "device", "inode", "directories", "remove",
    } or len(fds) != 1 or type(request["remove"]) is not bool):
        raise RuntimeError("build outputs requires the exact contract and one FD")
    _validate_executor_identity(request)
    validate_reclaim_checkout(fds[0], request, build_outputs=True)
    result = operate_outputs(fds[0], request["directories"], remove=request["remove"])
    _send(connection, {"status": "build_outputs", "result": result})


def _handle_cancel(connection: socket.socket, request: dict[str, Any], fds: list[int]) -> None:
    if fds or set(request) != _CANCEL_FIELDS:
        raise RuntimeError("invalid cancel request")
    _validate_executor_identity(request)
    identifier = request.get("id")
    if not isinstance(identifier, str):
        raise RuntimeError("invalid worker id")
    _validate_identifier(identifier)
    _cancel(identifier)
    _send(connection, {"id": identifier, "status": "cancelled"})


def _executor_process_epoch() -> str | None:
    """PID-namespace init death kills every process in that namespace (Linux).

    Pair its birth marker with the kernel boot UUID to survive both container
    and host restarts. Refuse this proof if procfs isn't our own PID namespace.
    """
    try:
        if os.readlink("/proc/1/ns/pid") != os.readlink("/proc/self/ns/pid"):
            return None
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        ticks = process_start_ticks(1)
        epoch = f"{boot}:{ticks}"
        return epoch if valid_process_epoch(epoch) else None
    except OSError:
        return None


def _leaf_tree_verified_dead(
    pid: int, ticks: int, executor_process_epoch: str | None = None, *, proc_root: Path = Path("/proc"),
) -> bool:
    """Conservative restart proof, including escaped/reparented descendants.

    Workers cannot change UID after the irreversible privilege drop. Refuse if
    *any* live Worklink-UID process remains, even an unrelated job. Never mistake
    unreadable procfs for an empty tree. The caller is the privileged executor.
    """
    if sys.platform != "linux":
        return False
    try:
        try:
            fields = (proc_root / str(pid) / "stat").read_text().rsplit(")", 1)[1].split()
        except FileNotFoundError:
            pass
        else:
            if int(fields[19]) == ticks and fields[0] not in {"Z", "X"}:
                return False
        if executor_process_epoch is not None:
            current_epoch = _executor_process_epoch()
            if current_epoch is not None and current_epoch != executor_process_epoch:
                # A previous kernel/namespace cannot leave descendants in this
                # namespace. New daemon/worker processes do not invalidate it.
                return True
        for entry in proc_root.iterdir():
            if not entry.name.isdigit():
                continue
            try:
                status = (entry / "status").read_text()
                fields = (entry / "stat").read_text().rsplit(")", 1)[1].split()
            except FileNotFoundError:
                # A vanished entry may have forked a reparented child after
                # enumeration. Do not certify this unstable scan; retry later.
                return False
            uid_line = next(line for line in status.splitlines() if line.startswith("Uid:"))
            uids = [int(value) for value in uid_line.split()[1:]]
            if len(uids) != 4:
                return False
            if get_identities().worklink_uid in uids and fields[0] not in {"Z", "X"}:
                return False
        return True
    except (OSError, ValueError, IndexError, StopIteration):
        return False


def _handle_verify_leaf_retired(
    connection: socket.socket, request: dict[str, Any], fds: list[int],
) -> None:
    if fds or set(request) != _LEAF_RETIREMENT_FIELDS:
        raise RuntimeError("invalid leaf retirement request")
    _validate_executor_identity(request)
    identifier = request["id"]
    instance = request["executor_instance_id"]
    epoch = request["executor_process_epoch"]
    _validate_identifier(identifier)
    _validate_identifier(instance)
    if epoch is not None and not valid_process_epoch(epoch):
        raise RuntimeError("invalid leaf executor process epoch")
    pid = _positive_integer(request, "shim_pid")
    ticks = _identity_integer(request, "process_start_ticks")
    with _jobs_lock:
        if identifier in _jobs or _launching:
            raise RuntimeError("leaf retirement unverified: executor jobs are active")
        # An unknown ID in the same instance is not proof of a restart.
        if instance == EXECUTOR_INSTANCE_ID and identifier not in _exited:
            raise RuntimeError("leaf retirement unverified: executor has not restarted")
        if not _leaf_tree_verified_dead(pid, ticks, epoch):
            raise RuntimeError("leaf retirement unverified: live or unreadable worker tree")
    _send(connection, {"id": identifier, "status": "retired"})


def _handle_cancel_factory_handle(
    connection: socket.socket, request: dict[str, Any], fds: list[int],
) -> None:
    if fds or set(request) != _FACTORY_CANCEL_FIELDS:
        raise RuntimeError("factory cancel request must carry the exact contract and no FDs")
    _validate_executor_identity(request)
    handle = request["handle"]
    if not isinstance(handle, dict) or not (
        _FACTORY_HANDLE_FIELDS <= set(handle) <= _FACTORY_HANDLE_FIELDS | {"opencode_session_id", "launch_generation"}
    ) or handle.get("opencode_session_id") is not None or handle.get("launch_generation") is not None:
        raise RuntimeError("invalid factory handle")
    identifier = handle["identifier"]
    if not isinstance(identifier, str):
        raise RuntimeError("invalid factory handle")
    _validate_identifier(identifier)
    pid = handle["shim_pid"]
    ticks = handle["process_start_ticks"]
    if (
        handle["substrate"] != "local_subprocess"
        or type(pid) is not int or pid <= 0
        or type(ticks) is not int or ticks < 0
    ):
        raise RuntimeError("invalid factory handle")
    with _jobs_lock:
        proc = _jobs.get(identifier)
    if not isinstance(proc, _FactoryProcess) or proc.pid != pid:
        raise RuntimeError("factory handle does not match an active executor job")
    if process_start_ticks(pid) != ticks:
        raise RuntimeError("refusing to cancel: recorded process identity no longer matches")
    if request["op"] == "admit_factory_handle":
        with _jobs_lock:
            if not proc.admission_pending or proc.done.is_set() or proc.stop_deadline is not None:
                raise RuntimeError("factory admission is no longer pending")
            proc.channel.send(b"admit", socket.MSG_DONTWAIT)
            proc.admission_pending = False
        _send(connection, {"id": identifier, "status": "admitted"})
        return
    proc.stop()
    if not proc.done.is_set() or proc.error is not None:
        raise RuntimeError("factory exit could not be verified")
    _send(connection, {"id": identifier, "status": "exited"})


class _ControlOutput:
    """Drain a pipe into a fixed-size head and circular tail, owned by execd.

    Neither a noisy child nor controller loss can grow the retained file. Only
    one read chunk is held in memory, except for the bounded tail normalization.
    """

    def __init__(self, source: Any, fd: int, limit: int) -> None:
        self.source = source
        self.fd = fd
        self.limit = limit
        self.head = (limit + 1) // 2
        self.tail = limit - self.head
        self.total = 0
        os.set_blocking(source.fileno(), False)

    def _write(self, data: bytes, offset: int) -> None:
        while data:
            written = os.pwrite(self.fd, data, offset)
            if written <= 0:
                raise OSError("incomplete factory control output write")
            offset += written
            data = data[written:]

    def drain(self, *, final: bool = False) -> None:
        # Bound each poll's work so continuous output cannot starve timeout or
        # supervisor packets. After verified cleanup, the pipes have finite data.
        chunks = 0
        while final or chunks < 16:
            try:
                data = os.read(self.source.fileno(), 64 * 1024)
            except BlockingIOError:
                if final:
                    raise RuntimeError("factory control output remained open after cleanup")
                return
            if not data:
                return
            chunks += 1
            start = min(len(data), max(0, self.head - self.total))
            self._write(data[:start], self.total)
            offset = self.total + start
            self.total += len(data)
            data = data[start:]
            if self.tail and data:
                # At most the last tail-sized portion can survive this chunk.
                if len(data) > self.tail:
                    offset += len(data) - self.tail
                    data = data[-self.tail:]
                position = (offset - self.head) % self.tail
                split = min(len(data), self.tail - position)
                self._write(data[:split], self.head + position)
                self._write(data[split:], self.head)

    def finish(self) -> None:
        self.drain(final=True)
        if self.total > self.limit and self.tail:
            position = (self.total - self.head) % self.tail
            tail = os.pread(self.fd, self.tail - position, self.head + position)
            tail += os.pread(self.fd, position, self.head)
            self._write(tail, self.head)
        os.ftruncate(self.fd, min(self.total, self.limit))


def _wait_with_output_limits(
    proc: subprocess.Popen[bytes],
    timeout_s: float,
    stdout_fd: int,
    stdout_limit: int,
    stderr_fd: int,
    stderr_limit: int,
) -> tuple[int, bool, bool, int, int]:
    """Reap *proc* while enforcing output caps inside the durable executor.

    This monitor is deliberately executor-owned: controller loss must not turn
    direct-to-file capture into an unbounded root-mediated write.  Truncation
    happens before process-group termination so the durable files never retain
    more than the configured cap.
    """
    if isinstance(proc, _FactoryProcess):
        return _wait_factory(proc, timeout_s, stdout_fd, stdout_limit, stderr_fd, stderr_limit)
    deadline = time.monotonic() + timeout_s + _CONTROLLER_CANCELLATION_GRACE_S
    observed = [0, 0]
    while True:
        for index, (fd, limit) in enumerate(((stdout_fd, stdout_limit), (stderr_fd, stderr_limit))):
            size = os.fstat(fd).st_size
            observed[index] = max(observed[index], size)
            if size > limit:
                os.ftruncate(fd, limit)
                _terminate_process_group(proc)
                return proc.returncode if proc.returncode is not None else -signal.SIGKILL, False, True, *observed
        exit_code = proc.poll()
        if exit_code is not None:
            _terminate_process_group(proc, 0)
            return exit_code, False, False, *observed
        if time.monotonic() >= deadline:
            _terminate_process_group(proc)
            return proc.returncode if proc.returncode is not None else -signal.SIGKILL, True, False, *observed
        time.sleep(_OUTPUT_LIMIT_POLL_S)


def _wait_factory(
    proc: _FactoryProcess, timeout_s: float,
    stdout_fd: int, stdout_limit: int, stderr_fd: int, stderr_limit: int,
) -> tuple[int, bool, bool, int, int]:
    deadline = time.monotonic() + timeout_s + _CONTROLLER_CANCELLATION_GRACE_S
    ready = False
    timed_out = overflow = False
    observed = [0, 0]
    proc.channel.setblocking(False)
    try:
        while True:
            for capture in proc.control_output:
                capture.drain()
            for index, (fd, limit) in enumerate(((stdout_fd, stdout_limit), (stderr_fd, stderr_limit))):
                size = os.fstat(fd).st_size
                observed[index] = max(observed[index], size)
                if size > limit:
                    os.ftruncate(fd, limit)
                    overflow = True
            timed_out = timed_out or time.monotonic() >= deadline
            if (overflow or timed_out) and proc.stop_deadline is None:
                proc.request_stop()
            try:
                raw = proc.channel.recv(4096)
            except BlockingIOError:
                raw = None
            if raw == b"":
                raise RuntimeError("worklink_factory_supervisor_lost: no terminal cleanup report")
            if raw:
                packet = json.loads(raw)
                kind = packet.get("kind")
                if kind == "ready" and not ready:
                    ready = True
                elif kind == "event" and packet.get("event") in {
                    "worklink_factory_orphan_adopted", "worklink_factory_reap_refused",
                }:
                    proc.emit(packet)
                elif kind == "terminal":
                    if "error" in packet:
                        raise RuntimeError(f"worklink_factory_reap_refused: {packet['error']}")
                    if not ready or type(packet.get("exit_code")) is not int:
                        raise RuntimeError("worklink_factory_supervisor_lost: invalid cleanup report")
                    if proc.process.wait(timeout=_PROCESS_REAP_TIMEOUT_S) != 0:
                        raise RuntimeError("worklink_factory_supervisor_lost: abnormal supervisor exit")
                    proc.returncode = packet["exit_code"]
                    if proc.control_output:
                        for capture in proc.control_output:
                            capture.finish()
                        observed = [capture.total for capture in proc.control_output]
                        overflow = any(capture.total > capture.limit for capture in proc.control_output)
                    return proc.returncode, timed_out, overflow, *observed
                else:
                    raise RuntimeError("worklink_factory_supervisor_lost: invalid supervisor packet")
            if proc.stop_deadline is not None and time.monotonic() >= proc.stop_deadline:
                raise RuntimeError("worklink_factory_reap_refused: supervisor stop deadline exceeded")
            time.sleep(_OUTPUT_LIMIT_POLL_S)
    except Exception as exc:
        proc.error = str(exc)
        try:
            proc.emit({"kind": "event", "event": "worklink_factory_supervisor_lost", "error": proc.error})
        except OSError:
            pass
        raise
    finally:
        # Closing the exclusive control channel requests cleanup even if the
        # controller disconnected. Never kill the supervisor's group: it must
        # remain alive to collect orphans. Only a bounded failed supervisor is
        # killed, and that loss is explicitly reported above.
        proc.channel.close()
        try:
            proc.process.wait(timeout=_FACTORY_STOP_TIMEOUT_S)
        except subprocess.TimeoutExpired:
            proc.error = "worklink_factory_reap_refused: supervisor failed to exit"
            proc.process.kill()
            proc.process.wait(timeout=_PROCESS_REAP_TIMEOUT_S)
        finally:
            proc.done.set()


def _handle_launch(connection: socket.socket, request: dict[str, Any], fds: list[int]) -> None:
    scratch = request.get("op") == "launch_scratch"
    path_addressed = request.get("op") in {"launch_path", "launch_factory", "launch_factory_control", "launch_scratch"}
    expected_fields = _PATH_LAUNCH_FIELDS if path_addressed else _LAUNCH_FIELDS
    # Init retains launch_factory's private ownership transfer, but captures its
    # structured response with the same bounds as retained-tree control calls.
    initializing_control = request.get("op") == "launch_factory" and request.get("control_output") is True
    if initializing_control:
        expected_fields = expected_fields | {"control_output"}
    expected_fds = 2 if path_addressed else MAX_FDS
    if set(request) != expected_fields or len(fds) != expected_fds:
        raise RuntimeError(
            "launch request must carry the exact contract and "
            f"{'two' if path_addressed else 'three'} FDs"
        )
    _validate_executor_identity(request)
    identifier = request.get("id")
    if not isinstance(identifier, str):
        raise RuntimeError("invalid worker id")
    _validate_identifier(identifier)
    factory = request.get("op") in {"launch_factory", "launch_factory_control"}
    retirement = request["retirement"]
    if not isinstance(retirement, str) or retirement not in {"process", "contained_process_tree"}:
        raise RuntimeError("unknown worker retirement policy")
    review_exec = request.get("op") == "launch_review_exec"
    formatting = request.get("op") in {"launch_format", "launch_repo_exec", "launch_review_exec"}
    if (formatting or scratch) and (request["home_projection_profile"] != "none" or request["projections"]
                       or retirement != "contained_process_tree"):
        raise RuntimeError("formatter requires credential-free process-tree containment")
    supervised = factory or request["home_projection_profile"] != "none" or retirement == "contained_process_tree"
    held = request.get("op") == "launch_factory" and request["home_projection_profile"] == "claude_factory"
    if formatting:
        from .format_worker import validate_format_checkout

        for field in ("issue", "attempt"):
            _positive_integer(request, field)
        for field in ("device", "inode"):
            _identity_integer(request, field)
        format_mode = os.fstat(fds[0]).st_mode
        if review_exec:
            checkout_root = _validate_checkout(fds[0], request)
            if checkout_root != REPO_TEST_CHECKOUT_ROOT:
                raise RuntimeError("review execution requires a disposable repository snapshot")
        else:
            checkout_root = validate_format_checkout(fds[0], request)
    else:
        checkout_root = None if path_addressed else _validate_checkout(fds[0], request)
    for fd in fds[0 if path_addressed else 1:]:
        metadata = os.fstat(fd)
        if not stat.S_ISREG(metadata.st_mode):
            raise RuntimeError("worker output FD must be a regular file")
    command = _validate_command(request)
    environment = _validate_environment(request["env"])
    if request.get("op") in {"launch_repo_exec", "launch_review_exec", "launch_scratch"} and {
        "GH_TOKEN", "GITHUB_TOKEN", "MIMIR_HOME", "OPENCODE_CONFIG", "CLAUDE_CONFIG_DIR",
        "WORKLINK_JOB_AUTH", "WORKLINK_JOB_SOCKET", "WORKLINK_LEASE_AUTH", "WORKLINK_LEASE_SOCKET",
    }.intersection(environment):
        raise RuntimeError("repo_exec refuses controller credentials")
    if request["home_projection_profile"] == "claude_leaf" and {
        "GH_TOKEN", "GITHUB_TOKEN", "FACTORY_PUBLISHING_IDENTITY",
    }.intersection(environment):
        raise RuntimeError("Claude leaf refuses epic credentials")
    timeout_s = request["timeout_s"]
    if (
        isinstance(timeout_s, bool)
        or not isinstance(timeout_s, (int, float))
        or not math.isfinite(timeout_s)
        or timeout_s <= 0
    ):
        raise RuntimeError("worker timeout must be a positive finite number")
    if scratch and timeout_s > 300:
        raise RuntimeError("scratch timeout exceeds 300 seconds")
    stdout_limit = _positive_integer(request, "stdout_limit")
    stderr_limit = _positive_integer(request, "stderr_limit")
    with _jobs_lock:
        if identifier in _jobs or identifier in _launching:
            raise RuntimeError("worker id is already active")
        if identifier in _exited:
            raise RuntimeError("worker id has already exited")
        _launching.add(identifier)
    home = Path()
    proc: subprocess.Popen[bytes] | _FactoryProcess | None = None
    supervisor_parent = supervisor_child = None
    control_pipes = []
    reclaim_pending = formatting and not review_exec
    repo_test_lease = -1
    repo_test_activity = -1
    try:
        if review_exec:
            from .format_worker import prepare_review_exec_checkout

            # Set before transfer so even a partial preparation is reclaimed.
            reclaim_pending = True
            prepare_review_exec_checkout(fds[0])
        if path_addressed:
            if scratch:
                from .scratch_worker import open_scratch

                if (request["issue"] != 1 or request["attempt"] != 1
                        or request["run_uid"] != get_identities().worklink_uid):
                    raise RuntimeError("invalid scratch launch identity")
                fds.insert(0, open_scratch(Path(request["path"])))
            else:
                fds.insert(0, _open_factory_checkout(request, for_launch=True) if factory else _open_path_checkout(request))
            if not factory and not scratch:
                # _open_path_checkout checked the canonical path, shape and owner.
                # The worker request must not supply or widen protected Git config.
                _leaf_git_environment(environment, Path(request["path"]))
        anchored_fd = os.open(
            ".",
            os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0),
            dir_fd=fds[0],
        )
        if checkout_root == REPO_TEST_CHECKOUT_ROOT and not formatting:
            # This independent description survives until worker retirement, but
            # does not keep the controller's lifetime lock alive on disconnect.
            # Acquire before closing the received description: controller death
            # during this handoff must not expose an unleased execution tree.
            fcntl.flock(anchored_fd, fcntl.LOCK_SH)
            repo_test_lease = os.dup(anchored_fd)
        os.close(fds[0])
        fds[0] = anchored_fd
        candidate_home = HOME_ROOT / identifier
        candidate_home.mkdir(mode=0o700)
        home = candidate_home
        if checkout_root == REPO_TEST_CHECKOUT_ROOT and Path(command[0]).name == "uv":
            environment["UV_CACHE_DIR"] = str(_seed_repo_test_uv_cache(home))
        _project_home(home, request["projections"], request["home_projection_profile"])
        os.chown(home, get_identities().worklink_uid, get_identities().worklink_gid)
        os.chmod(home, 0o700)
        environment["HOME"] = str(home)
        if request["home_projection_profile"] != "none":
            environment["CLAUDE_CONFIG_DIR"] = str(home / ".claude")
        execution_fd = os.dup(anchored_fd) if factory or formatting or scratch else _execution_checkout_fd(
            command,
            anchored_fd,
            home,
            checkout_root=checkout_root,
        )
        if repo_test_lease >= 0:
            repo_test_activity = os.open("..", os.O_RDONLY | os.O_DIRECTORY, dir_fd=execution_fd)
            fcntl.flock(repo_test_activity, fcntl.LOCK_SH)
        os.close(anchored_fd)
        anchored_fd = execution_fd
        fds[0] = anchored_fd
        launch_command = command
        if supervised:
            supervisor_parent, supervisor_child = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
            # This filename and interpreter belong to the installed executor,
            # not the writable checkout. -I excludes PYTHONPATH and user sites.
            launch_command = [
                sys.executable, "-I", str(Path(__file__).with_name("factory_supervisor.py")),
                str(supervisor_child.fileno()),
                *(["--await-admission"] if held else []),
                *command,
            ]
        control = request.get("op") == "launch_factory_control" or initializing_control
        proc = subprocess.Popen(
            launch_command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE if control else fds[1],
            stderr=subprocess.PIPE if control else fds[2],
            env=environment,
            preexec_fn=lambda: _drop_launch_worker(fds[0], home, request["op"], environment),
            close_fds=True,
            pass_fds=(fds[0], supervisor_child.fileno()) if supervised else (fds[0],),
        )
        if supervised:
            supervisor_child.close()
            captures = ()
            if control:
                control_pipes = [proc.stdout, proc.stderr]
                captures = tuple(
                    _ControlOutput(source, fd, limit)
                    for source, fd, limit in zip(control_pipes, fds[1:], (stdout_limit, stderr_limit))
                )

            def emit(packet: dict[str, Any]) -> None:
                connection.send(json.dumps({
                    **packet, "status": "event", "id": identifier,
                    "run_id": identifier, "issue_id": request["issue"], "attempt": request["attempt"],
                }).encode(), socket.MSG_DONTWAIT)

            proc = _FactoryProcess(proc, supervisor_parent, emit, control_output=captures,
                admission_pending=held)
        with _jobs_lock:
            _jobs[identifier] = proc
            _launching.remove(identifier)
        # Capture birth identity while the executor still owns the unreaped PID.
        # The controller may receive this after a short-lived supervisor exits.
        _send(connection, {
            "id": identifier, "status": "started", "pid": proc.pid,
            "process_start_ticks": process_start_ticks(proc.pid),
            "executor_instance_id": EXECUTOR_INSTANCE_ID,
            "executor_process_epoch": _executor_process_epoch(),
        })
        exit_code, timed_out, output_overflow, stdout_bytes, stderr_bytes = _wait_with_output_limits(
            proc,
            timeout_s,
            fds[1],
            stdout_limit,
            fds[2],
            stderr_limit,
        )
        if formatting:
            from .format_worker import reclaim_format_checkout

            reclaim_format_checkout(fds[0], format_mode)
            reclaim_pending = False
        with _jobs_lock:
            # Publish the tombstone atomically with removal, before home cleanup
            # or terminal delivery can delay controller-side collection.
            _exited.add(identifier)
            _jobs.pop(identifier, None)
        _cleanup_home(home)
        home = Path()
        # Release before terminal delivery: the controller may close its issued
        # checkout immediately upon receiving the terminal result.
        if repo_test_activity >= 0:
            os.close(repo_test_activity)
            repo_test_activity = -1
        if repo_test_lease >= 0:
            os.close(repo_test_lease)
            repo_test_lease = -1
        _send(connection, {
            "id": identifier,
            "status": "terminal",
            "exit_code": exit_code,
            "timed_out": timed_out,
            "output_overflow": output_overflow,
            "stdout_bytes": stdout_bytes,
            "stderr_bytes": stderr_bytes,
            "children_reaped": supervised,
        }, nonblocking=supervised)
    finally:
        with _jobs_lock:
            _launching.discard(identifier)
            active = _jobs.pop(identifier, None) if _jobs.get(identifier) is proc else None
        if isinstance(active, _FactoryProcess):
            if not active.done.is_set():
                active.channel.close()
                try:
                    active.process.wait(timeout=_FACTORY_STOP_TIMEOUT_S)
                except subprocess.TimeoutExpired:
                    active.process.kill()
                    active.process.wait(timeout=_PROCESS_REAP_TIMEOUT_S)
                    raise RuntimeError("worklink_factory_reap_refused: supervisor failed during launch")
        elif active is not None and active.poll() is None:
            _terminate_process_group(active)
        for channel in (supervisor_parent, supervisor_child):
            if channel is not None:
                channel.close()
        for pipe in control_pipes:
            pipe.close()
        if reclaim_pending:
            from .format_worker import reclaim_format_checkout

            reclaim_format_checkout(fds[0], format_mode)
        if repo_test_lease >= 0:
            os.close(repo_test_lease)
        if repo_test_activity >= 0:
            os.close(repo_test_activity)
        if home != Path():
            _cleanup_home(home)


def _handle_launch_factory(connection: socket.socket, request: dict[str, Any], fds: list[int]) -> None:
    _handle_launch(connection, request, fds)


def _open_epic_session_checkout(request: dict[str, Any], *, for_launch: bool) -> int:
    """Open a run sandbox beneath the attempt's existing private boundary."""
    path = Path(request["path"])
    issue = _positive_integer(request, "issue")
    from .factory_intake import admitted_source_run
    if path.parent.name != ".factory-sandboxes" or (
        path.name not in {str(issue), f"chainlink-{issue}"}
        and not admitted_source_run(path.parent.parent, issue, request.get("attempt"), path.name)
    ):
        raise RuntimeError("epic session sandbox identity is invalid")
    outer = path.parent.parent
    outer_fd = _open_factory_checkout({**request, "path": str(outer)}, for_launch=for_launch)
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW
    try:
        parent_fd = os.open(".factory-sandboxes", flags, dir_fd=outer_fd)
        try:
            fd = os.open(path.name, flags, dir_fd=parent_fd)
        finally:
            os.close(parent_fd)
    finally:
        os.close(outer_fd)
    info = os.fstat(fd)
    if info.st_uid != get_identities().worklink_uid or not stat.S_ISDIR(info.st_mode):
        os.close(fd)
        raise RuntimeError("epic session sandbox ownership is invalid")
    return fd


def _helper_failure(stdout: bytes) -> str:
    """The helper's bounded failure label: an exception class and a code-literal reason."""
    from .factory_ownership import FactorySandboxOwnershipError

    try:
        failure = json.loads(stdout[:1024]).get("failure")
    except (ValueError, AttributeError):
        return ""
    if not isinstance(failure, dict):
        return ""
    reason = failure.get("reason")
    if (failure.get("class") == FactorySandboxOwnershipError.__name__
            and isinstance(reason, str) and re.fullmatch(r"[A-Za-z0-9_ .:-]{1,80}", reason)):
        return f" ({FactorySandboxOwnershipError(reason)})"
    label = [str(failure.get(key))[:80] for key in ("class", "reason", "status") if key in failure]
    cleaned = " ".join(part for part in label if re.fullmatch(r"[A-Za-z0-9_ .:-]{1,80}", part))
    return f" ({cleaned})" if cleaned else ""


def _handle_session(connection: socket.socket, request: dict[str, Any], fds: list[int]) -> None:
    from ..contained_execution import heavy_lock_environment
    from .daemon_config import SESSION_HELPER_TIMEOUT_S, PublishingCredentials, parse_launch_snapshot
    from .daemon_service import PYTHON, UID_HELPER, RuntimePaths, read_json
    from .network_environment import network_retry_environment

    common = {"version", "op", "executor_identity", "issue", "attempt", "device", "inode", "path", "generation"}
    create = request["op"] == "session_create"
    expected = common | ({"request", "timeout_s", "pass_env", "git_settings"} if create else {"opencode_session_id"})
    if request["op"] == "session_release" and request.get("confirm_quiescent") is True:
        expected |= {"confirm_quiescent"}
    if request["op"] == "session_rearm" and request.get("require_daemon_exit") is True:
        expected |= {"require_daemon_exit"}
    sync_base = request["op"] in {"session_resume", "session_rearm"} and request.get("sync_base") is True
    if sync_base:
        expected |= {"sync_base"}
        if request["op"] == "session_rearm":
            expected |= {"factory_run_id"}
    elif request["op"] == "session_rearm" and "reattach_timeout_s" in request:
        expected |= {"reattach_timeout_s"}
    observe = request["op"] == "session_observe"
    if observe:
        expected |= {"stdout_limit"}
    count = 2 if observe else 1
    if set(request) != expected or len(fds) not in {count, count - 1}:
        raise RuntimeError("session operation requires the exact contract and checkout FD")
    _validate_executor_identity(request)
    path_addressed = len(fds) == count - 1
    epic_create = create and request.get("request", {}).get("kind") == "epic"
    if epic_create and not path_addressed:
        # Epics use the factory ownership-transfer boundary, never a leaf/spawn
        # FD capability (which proves a different checkout layout).
        raise RuntimeError("epic creation requires a path-addressed factory checkout")
    if create and "MIMIR_WORK_ITEM_JSON" in request.get("pass_env", {}):
        from .factory_intake import factory_work_item_admitted
        item = json.loads(request["pass_env"]["MIMIR_WORK_ITEM_JSON"])
        if not factory_work_item_admitted(request, item):
            raise RuntimeError("factory work item is outside the admitted epic")
    if path_addressed:
        validated = {**request, "run_uid": get_identities().worklink_uid}
        if epic_create:
            directory_fd = _open_factory_checkout(validated, for_launch=True)
        elif Path(request["path"]).parent.name == ".factory-sandboxes":
            directory_fd = _open_epic_session_checkout(validated, for_launch=create)
        elif Path(request["path"]).name == "checkout":
            try:
                directory_fd = _open_factory_checkout(
                    validated, for_launch=create,
                    restore_retained=request["op"] == "session_resume" or sync_base)
            except (OSError, RuntimeError) as exc:
                if request["op"] != "session_resume" and not sync_base:
                    raise
                if str(exc).startswith("retained_checkout_access_invalid:"):
                    raise
                raise RuntimeError("retained_checkout_access_invalid: checkout") from None
        else:
            directory_fd = _open_path_checkout(validated)
        fds.insert(0, directory_fd)
        observed = os.fstat(fds[0])
        if (observed.st_dev, observed.st_ino) != (request["device"], request["inode"]):
            raise RuntimeError("session checkout identity mismatch")
    else:
        _validate_checkout(fds[0], request)
    checkout = Path(os.readlink(f"/proc/self/fd/{fds[0]}"))
    if str(checkout) != request["path"] or checkout.resolve() != checkout:
        raise RuntimeError("session checkout path does not match capability")
    paths = RuntimePaths()
    identities = get_identities()
    snapshot = parse_launch_snapshot(read_json(paths.snapshot, uid=identities.mimir_uid, mode=0o600))
    if create and snapshot.launch_generation != request["generation"]:
        raise RuntimeError("session launch generation is stale")
    environment = {
        "PATH": "/usr/local/bin:/usr/bin:/bin", "LANG": "C.UTF-8",
        # The helper builds shell environments from its own env, not ours.
        # Forward only validated lease settings and allowlisted retry settings,
        # never ambient credentials or MIMIR_HEAVY_LOCK_HELD (a builder must
        # acquire its own lease).
        **heavy_lock_environment(),
        **network_retry_environment(),
    }
    environment.update(PublishingCredentials(snapshot.bot_token, snapshot.publishing_identity).environment())
    if create:
        # Only the launch snapshot, never ambient aliases or caller pass_env,
        # supplies the daemon generation's publishing identity.
        if not path_addressed:
            boundary_fd = os.open("..", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fds[0])
            try:
                fcntl.flock(boundary_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                if stat.S_IMODE(os.fstat(boundary_fd).st_mode) == 0o700:
                    _normalize_checkout_fd(fds[0], owner_uid=identities.worklink_uid, group_gid=identities.worklink_gid)
                    os.fchmod(boundary_fd, 0o710)
            finally:
                os.close(boundary_fd)
    if observe:
        if not stat.S_ISREG(os.fstat(fds[1]).st_mode) or _positive_integer(request, "stdout_limit") > 64 * 1024 * 1024:
            raise RuntimeError("invalid session output capability")
        environment["WORKLINK_SESSION_OUTPUT_FD"] = str(fds[1])
    try:
        process = subprocess.run(
            [UID_HELPER, "worklink", PYTHON, "-I", "-m", "mimir_cultivate.worklink.daemon_sessions"],
            input=json.dumps(request).encode(), stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            env=environment, cwd="/",
            timeout=SESSION_BASE_SYNC_TIMEOUT_S if sync_base else SESSION_HELPER_TIMEOUT_S, check=False,
            pass_fds=(fds[1],) if observe else (),
        )
    except subprocess.TimeoutExpired:
        if not (create or observe):
            raise
        _send(connection, {"session_timeout": "helper"})
        return
    if process.returncode != 0 or len(process.stdout) > MAX_REQUEST_BYTES:
        raise RuntimeError("session operation failed" + _helper_failure(process.stdout)
                           + "; retain controller and checkout")
    response = json.loads(process.stdout)
    if not isinstance(response, dict):
        raise RuntimeError("invalid session helper response")
    _send(connection, response)


def handle_connection(connection: socket.socket) -> None:
    fds: list[int] = []
    identifier: str | None = None
    operation = None
    try:
        payload, ancillary, flags, _address = connection.recvmsg(
            MAX_REQUEST_BYTES + 1,
            socket.CMSG_SPACE(MAX_FDS * array.array("i").itemsize),
        )
        fds = _received_fds(ancillary)
        if flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC) or len(payload) > MAX_REQUEST_BYTES:
            raise RuntimeError("truncated or oversized worker request")
        request = json.loads(payload)
        if not isinstance(request, dict) or request.get("version") != 1:
            raise RuntimeError("unsupported worker request")
        raw_identifier = request.get("id")
        identifier = raw_identifier if isinstance(raw_identifier, str) else None
        operation = request.get("op")
        if request.get("op") in {"session_create", "session_observe", "session_cancel", "session_release", "session_tree_activity",
                                 "session_rearm", "session_release_quiescent", "session_resume"}:
            _handle_session(connection, request, fds)
        elif request.get("op") in {"launch", "launch_path", "launch_format", "launch_repo_exec", "launch_review_exec", "launch_scratch"}:
            _handle_launch(connection, request, fds)
        elif request.get("op") == "delete_scratch":
            from .scratch_worker import delete_scratch

            if set(request) != _IDENTITY_FIELDS | {"path"} or fds:
                raise RuntimeError("invalid scratch deletion contract")
            _validate_executor_identity(request)
            delete_scratch(Path(request["path"]))
            _send(connection, {"status": "deleted", "path": request["path"]})
        elif request.get("op") in {"launch_factory", "launch_factory_control"}:
            _handle_launch_factory(connection, request, fds)
        elif request.get("op") == "cancel":
            _handle_cancel(connection, request, fds)
        elif request.get("op") == "verify_leaf_retired":
            _handle_verify_leaf_retired(connection, request, fds)
        elif request.get("op") in {"cancel_factory_handle", "admit_factory_handle"}:
            _handle_cancel_factory_handle(connection, request, fds)
        elif request.get("op") == "identity":
            _handle_identity(connection, request, fds)
        elif request.get("op") in {"delete_attempt", "retire_pr_checkout", "prune_pr_checkout"}:
            _handle_delete_attempt(connection, request, fds)
        elif request.get("op") == "close_repo_test":
            _handle_close_repo_test(connection, request, fds)
        elif request.get("op") == "reclaim_checkout":
            _handle_reclaim_checkout(connection, request, fds)
        elif request.get("op") == "factory_sandbox_ownership":
            _handle_factory_sandbox_ownership(connection, request, fds)
        elif request.get("op") == "build_outputs":
            _handle_build_outputs(connection, request, fds)
        elif request.get("op") in {"write_file", "edit_file", "replace_file"}:
            _handle_factory_file(connection, request, fds)
        else:
            raise RuntimeError("unsupported worker operation")
    except Exception as exc:
        from .session_diagnostics import DIAGNOSTIC_OPERATIONS, SessionOperationError

        try:
            # In particular, adoption events can fill an undrained controller
            # socket. Reporting that failure must not strand an executor thread.
            if isinstance(operation, str) and operation in DIAGNOSTIC_OPERATIONS:
                failure = SessionOperationError.from_exception(operation, exc)
                _send(connection, {"session_failure": failure.evidence()}, nonblocking=True)
            else:
                _send(connection, {"id": identifier, "error": str(exc)}, nonblocking=True)
        except OSError:
            pass
    finally:
        for fd in fds:
            if fd >= 0:
                try:
                    os.close(fd)
                except OSError:
                    pass
        connection.close()


def serve(socket_path: Path = DEFAULT_EXECUTOR_SOCKET) -> None:
    os.umask(0o022)
    if not hasattr(socket, "SO_PEERCRED"):
        raise RuntimeError("worker executor requires Linux SO_PEERCRED peer authentication")
    socket_path.parent.mkdir(mode=0o710, parents=True, exist_ok=True)
    HOME_ROOT.mkdir(mode=0o710, parents=True, exist_ok=True)
    os.chown(HOME_ROOT, 0, get_identities().worklink_gid)
    os.chmod(HOME_ROOT, 0o710)
    threading.Thread(target=_repo_test_execution_sweeper, daemon=True).start()
    try:
        socket_path.unlink()
    except FileNotFoundError:
        pass
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    listener.bind(str(socket_path))
    os.chown(socket_path, 0, get_identities().mimir_uid)
    os.chmod(socket_path, 0o660)
    listener.listen(16)
    while True:
        connection, _address = listener.accept()
        _pid, uid, _gid = struct.unpack(
            "3i",
            connection.getsockopt(
                socket.SOL_SOCKET,
                socket.SO_PEERCRED,
                struct.calcsize("3i"),
            ),
        )
        if uid != get_identities().mimir_uid:
            try:
                _send(connection, {
                    "id": None,
                    "error": (
                        f"worker executor refused peer uid {uid}; "
                        f"required mimir uid is {get_identities().mimir_uid}"
                    ),
                })
            except OSError:
                pass
            connection.close()
            continue
        threading.Thread(target=handle_connection, args=(connection,), daemon=True).start()


if __name__ == "__main__":
    os.umask(0o022)
    if sys.argv[1:] == ["--factory-file-child"]:
        try:
            child_request = json.loads(sys.stdin.buffer.read(MAX_REQUEST_BYTES + 1))
            if not isinstance(child_request, dict):
                raise RuntimeError("invalid factory file child request")
            sys.stdout.write(json.dumps(_run_factory_file_child(child_request), separators=(",", ":")))
        except Exception as exc:
            sys.stdout.write(json.dumps({"status": "error", "error": str(exc)}))
    else:
        serve()
