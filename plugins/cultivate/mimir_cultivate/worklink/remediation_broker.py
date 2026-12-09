"""Private remediation job primitives. No native worker or shell fallback."""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
import ctypes
from dataclasses import dataclass, field
import errno
import hashlib
import hmac
import json
import os
from pathlib import Path
import platform
import re
import resource
import secrets
import select
import signal
import stat
import subprocess
import sys
import tempfile
from threading import Event
import time


class ContainmentUnavailable(RuntimeError):
    def __init__(self, reason: str) -> None:
        super().__init__(f"containment_unavailable: {reason}")


class JobRefused(RuntimeError):
    """The exact job binding, operation, or evidence was refused."""


_MAX_OUTPUT = 256 * 1024
_MAX_FILE = 1024 * 1024
_MAX_TREE = 32 * 1024 * 1024
_MAX_CALLS = 256
_OID = re.compile(r"(?:[a-f0-9]{40}|[a-f0-9]{64})\Z")

# Landlock ABI 6 adds the scope rules for signals and abstract Unix sockets.
# Network, IPC, device entry creation and ioctl have no allow rule.
_LANDLOCK_ABI = 6
_HANDLED_FS = (1 << 16) - 1
_READ = (1 << 2) | (1 << 3)
_EXECUTE = 1
_WRITE = sum(1 << bit for bit in (1, 4, 5, 7, 8, 13, 14))
_SAFE_SYSCALLS = (
    "access", "faccessat", "faccessat2", "arch_prctl", "brk", "chdir", "close", "close_range",
    "clock_gettime", "clock_nanosleep", "dup", "dup2", "dup3", "execve", "exit", "exit_group",
    "fadvise64", "fchdir", "fdatasync", "flock", "fstat", "fstatfs", "fsync", "ftruncate",
    "futex", "getcwd", "getdents64", "getegid", "geteuid", "getgid", "getgroups", "getpid",
    "getppid", "getrandom", "getrlimit", "getrusage", "gettid", "gettimeofday", "getuid",
    "lseek", "lstat", "madvise", "mkdir", "mkdirat", "mmap", "mprotect", "mremap", "munmap",
    "nanosleep", "newfstatat", "open", "openat", "pause", "pipe", "pipe2", "poll", "ppoll",
    "pread64", "pselect6", "pwrite64", "read", "readv", "rename", "renameat", "renameat2",
    "restart_syscall", "rmdir", "rseq", "rt_sigaction", "rt_sigprocmask", "rt_sigreturn",
    "sched_getaffinity", "sched_yield", "select", "set_robust_list", "set_tid_address",
    "sigaltstack", "stat", "statfs", "statx", "truncate", "umask", "uname", "unlink",
    "unlinkat", "wait4", "waitid", "write", "writev",
)


class _Ruleset(ctypes.Structure):
    _fields_ = [("fs", ctypes.c_uint64), ("net", ctypes.c_uint64), ("scoped", ctypes.c_uint64)]


class _PathRule(ctypes.Structure):
    _pack_ = 1
    _fields_ = [("access", ctypes.c_uint64), ("parent_fd", ctypes.c_int32)]


class _Compare(ctypes.Structure):
    _fields_ = [("arg", ctypes.c_uint), ("op", ctypes.c_uint),
                ("value", ctypes.c_uint64), ("unused", ctypes.c_uint64)]


def _checked(result: int) -> int:
    if result < 0:
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code))
    return result


class _Profile:
    def __init__(self) -> None:
        if sys.platform != "linux" or platform.machine() not in {"aarch64", "x86_64"}:
            raise ContainmentUnavailable("unsupported host architecture")
        self.libc = ctypes.CDLL(None, use_errno=True)
        self.libc.syscall.restype = ctypes.c_long
        if self.libc.syscall(444, None, 0, 1) < _LANDLOCK_ABI:
            raise ContainmentUnavailable("Landlock ABI 6 is required")
        try:
            sec = ctypes.CDLL("libseccomp.so.2", use_errno=True)
        except OSError:
            raise ContainmentUnavailable("libseccomp is unavailable") from None
        sec.seccomp_init.argtypes = [ctypes.c_uint32]
        sec.seccomp_init.restype = ctypes.c_void_p
        sec.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
        sec.seccomp_rule_add_array.argtypes = [
            ctypes.c_void_p, ctypes.c_uint32, ctypes.c_int, ctypes.c_uint, ctypes.POINTER(_Compare),
        ]
        sec.seccomp_load.argtypes = [ctypes.c_void_p]
        sec.seccomp_release.argtypes = [ctypes.c_void_p]
        self.sec = sec

    def restrict(self, rules: list[tuple[str, int]]) -> None:
        fd = _checked(self.libc.syscall(444, ctypes.byref(_Ruleset(_HANDLED_FS, 3, 3)), 24, 0))
        try:
            for path, access in rules:
                item = os.open(path, os.O_PATH | os.O_NOFOLLOW | os.O_CLOEXEC)
                try:
                    mode = os.fstat(item).st_mode
                    if stat.S_ISREG(mode):
                        access &= (1 << 2) | _EXECUTE
                    elif not stat.S_ISDIR(mode):
                        raise ContainmentUnavailable("profile paths must be regular files or directories")
                    _checked(self.libc.syscall(445, fd, 1, ctypes.byref(_PathRule(access, item)), 0))
                finally:
                    os.close(item)
            _checked(self.libc.prctl(38, 1, 0, 0, 0))  # PR_SET_NO_NEW_PRIVS
            _checked(self.libc.syscall(446, fd, 0))
        finally:
            os.close(fd)
        self._restrict_syscalls()

    def _restrict_syscalls(self) -> None:
        sec = self.sec
        ctx = sec.seccomp_init(0x00050000 | errno.EPERM)
        if not ctx:
            raise ContainmentUnavailable("cannot allocate seccomp profile")
        try:
            def allow(name: str, comparison: _Compare | None = None) -> None:
                number = sec.seccomp_syscall_resolve_name(name.encode())
                if number < 0:
                    if comparison is not None:
                        raise ContainmentUnavailable("required seccomp syscall is unavailable")
                    return  # The portable list includes legacy names absent on arm64.
                count = int(comparison is not None)
                if sec.seccomp_rule_add_array(ctx, 0x7FFF0000, number, count,
                                              ctypes.byref(comparison) if comparison is not None else None) < 0:
                    raise ContainmentUnavailable("cannot install seccomp rule")

            for name in _SAFE_SYSCALLS:
                allow(name)
            for operation in (0, 1, 2, 3, 4, 1030):  # DUPFD, GET/SETFD, GET/SETFL, DUPFD_CLOEXEC
                allow("fcntl", _Compare(1, 4, operation, 0))
            allow("prlimit64", _Compare(0, 4, 0, 0))  # self only; hard limits are set before exec
            if sec.seccomp_load(ctx) < 0:
                raise ContainmentUnavailable("cannot activate seccomp profile")
        finally:
            sec.seccomp_release(ctx)


def _require_unprivileged() -> None:
    if os.geteuid() == 0 or os.getuid() != os.geteuid() or os.getgid() != os.getegid():
        raise ContainmentUnavailable("executor is not the unprivileged worker")
    status = dict(line.split(":\t", 1) for line in Path("/proc/self/status").read_text().splitlines()
                  if ":\t" in line)
    if any(int(status[key], 16) for key in ("CapEff", "CapPrm", "CapInh", "CapAmb")):
        raise ContainmentUnavailable("executor holds process capabilities")


def _trusted_toolchain_path(path: Path) -> Path:
    if not path.is_absolute() or path.resolve(strict=True) != path:
        raise ContainmentUnavailable("toolchain path is not canonical")
    for entry in (path, *path.parents):
        observed = entry.stat()
        if observed.st_uid != 0 or observed.st_mode & 0o022:
            raise ContainmentUnavailable("toolchain path is not system-owned and immutable to the worker")
    return path


@dataclass(frozen=True)
class Toolchain:
    """Explicit, controller-selected profile; no checkout-provided search paths."""

    executables: tuple[Path, ...]
    read_only: tuple[Path, ...]
    loaders: tuple[Path, ...] = ()

    def rules(self) -> list[tuple[str, int]]:
        if not self.executables:
            raise ContainmentUnavailable("no verified toolchain")
        result = []
        for path in (*self.executables, *self.loaders):
            if not _trusted_toolchain_path(path).is_file() or not os.access(path, os.X_OK):
                raise ContainmentUnavailable("invalid toolchain executable")
            result.append((str(path), _READ | _EXECUTE))
        result.extend((str(_trusted_toolchain_path(path)), _READ) for path in self.read_only)
        return result


@dataclass(frozen=True)
class CommandResult:
    status: int
    output: bytes


def _supervise() -> int:
    """Fresh trusted single-threaded parent; only its child enters containment."""
    _require_unprivileged()
    profile = _Profile()
    request = json.loads(sys.stdin.buffer.readline(65536))
    timeout = request["timeout"]
    _checked(profile.libc.prctl(36, 1, 0, 0, 0))  # PR_SET_CHILD_SUBREAPER
    _checked(profile.libc.prctl(4, 0, 0, 0, 0))  # PR_SET_DUMPABLE
    stopped = False

    def stop(signum: int, frame: object) -> None:
        nonlocal stopped
        stopped = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    def confine() -> None:
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        resource.setrlimit(resource.RLIMIT_FSIZE, (_MAX_FILE, _MAX_FILE))
        resource.setrlimit(resource.RLIMIT_NOFILE, (64, 64))
        profile.restrict(request["rules"])

    output_path = Path(request["output"])
    with output_path.open("xb") as output:
        process = subprocess.Popen(
            request["argv"], cwd=request["cwd"], env=request["env"], start_new_session=True,
            stdin=subprocess.DEVNULL, stdout=output, stderr=output, close_fds=True, preexec_fn=confine,
        )
        deadline = time.monotonic() + timeout
        exited = False
        try:
            while not stopped and output_path.stat().st_size <= _MAX_OUTPUT:
                # Observe termination without reaping the group leader, so the
                # PID cannot be reused before cleanup.
                exited = os.waitid(os.P_PID, process.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is not None
                if exited or time.monotonic() >= deadline:
                    break
                if select.select([sys.stdin], [], [], min(0.05, max(0, deadline - time.monotonic())))[0]:
                    break  # Controller disconnected; do not orphan the job.
        finally:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait()
            while True:
                try:
                    os.waitpid(-1, 0)
                except ChildProcessError:
                    break
        if not exited or output_path.stat().st_size > _MAX_OUTPUT:
            return 124
    print(json.dumps({"status": process.returncode}))
    return 0


def run_confined(
    argv: tuple[str, ...], *, toolchain: Toolchain, cwd: Path, scratch: Path,
    read_only: tuple[Path, ...] = (), writable: tuple[Path, ...] = (),
    timeout: float = 30, git: bool = False, cancel: Event | None = None,
) -> CommandResult:
    """Run trusted argv with explicit mounts and no inherited environment or FDs."""
    _require_unprivileged()
    _Profile()
    if not argv or Path(argv[0]) not in toolchain.executables or not 0 < timeout <= 3600:
        raise ContainmentUnavailable("invalid confined command")
    rules = toolchain.rules()
    rules.extend((str(path), _READ) for path in (cwd, *read_only))
    rules.extend((str(path), _READ | _WRITE) for path in (*writable, scratch))
    if any(not Path(path).is_absolute() or Path(path).resolve(strict=True) != Path(path)
           for path, _ in rules):
        raise ContainmentUnavailable("sandbox root changed")
    with tempfile.TemporaryDirectory(prefix="supervisor-", dir=scratch.parent) as private:
        output = Path(private) / "output"
        env = {"HOME": str(scratch), "TMPDIR": str(scratch), "PATH": "/nonexistent",
               "LANG": "C", "LC_ALL": "C"}
        if git:
            env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=str(scratch / "no-config"),
                       GIT_TERMINAL_PROMPT="0",
                       GIT_AUTHOR_NAME="Worklink", GIT_AUTHOR_EMAIL="worklink@localhost",
                       GIT_COMMITTER_NAME="Worklink", GIT_COMMITTER_EMAIL="worklink@localhost")
        request = json.dumps({"argv": argv, "rules": rules, "cwd": str(cwd), "env": env,
                              "output": str(output), "timeout": timeout}).encode() + b"\n"
        if len(request) >= 65536:
            raise ContainmentUnavailable("confined command exceeds protocol bound")
        with subprocess.Popen(
            [sys.executable, "-I", str(Path(__file__).resolve()), "--supervise"],
            cwd="/", env={"PATH": "/usr/bin:/bin", "LC_ALL": "C"},
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, close_fds=True,
        ) as process:
            try:
                process.stdin.write(request)
                process.stdin.flush()
                if cancel is None:
                    status = process.wait(timeout=timeout + 10)
                else:
                    deadline = time.monotonic() + timeout + 10
                    while not cancel.is_set() and time.monotonic() < deadline:
                        try:
                            status = process.wait(timeout=0.1)
                            break
                        except subprocess.TimeoutExpired:
                            continue
                    else:
                        raise JobRefused("confined command was cancelled or timed out")
            finally:
                process.stdin.close()
                if process.poll() is None:
                    process.terminate()
                    process.wait()
            if status == 124:
                raise JobRefused("confined command exceeded its time or output bound")
            result = json.loads(process.stdout.read(256) or "{}")
            if status != 0:
                failure = result.get("failure")
                number = result.get("errno")
                detail = f" ({failure}, errno={number})" if failure else ""
                raise ContainmentUnavailable("confined launch or quiescence unverified" + detail)
            with output.open("rb") as stream:
                data = stream.read(_MAX_OUTPUT + 1)
            if len(data) > _MAX_OUTPUT:
                raise JobRefused("confined output exceeded its bound")
            return CommandResult(result["status"], data)


@dataclass(frozen=True)
class JobBinding:
    job: str
    attempt: int
    session: str
    checkout: Path
    device: int
    inode: int
    daemon_generation: str
    executor_generation: str

    def check(self, current: JobBinding | None) -> None:
        if self != current:
            raise JobRefused("remediation attempt is not current")
        info = self.checkout.lstat()
        if (not stat.S_ISDIR(info.st_mode) or self.checkout.resolve() != self.checkout
                or (info.st_dev, info.st_ino) != (self.device, self.inode)):
            raise JobRefused("remediation checkout identity changed")


@dataclass(frozen=True)
class Suite:
    argv: tuple[str, ...]
    tier: str


@dataclass(frozen=True)
class SuiteEvidence:
    binding: JobBinding
    suite: str
    argv: tuple[str, ...]
    tree: str
    status: int


def _file_parts(path: object) -> tuple[str, ...]:
    if not isinstance(path, str) or len(path.encode()) > 1024:
        raise JobRefused("invalid remediation file path")
    parts = tuple(path.split("/"))
    if any(part in {"", ".", ".."} or part.casefold() == ".git"
           or "\\" in part or any(not char.isprintable() for char in part) for part in parts):
        raise JobRefused("invalid remediation file path")
    return parts


def _open_file(root: Path, path: str, access: int) -> int:
    parts = _file_parts(path)
    fd = os.open(root, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for part in parts[:-1]:
            child = os.open(part, os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        item = os.open(parts[-1], os.O_PATH | os.O_NOFOLLOW, dir_fd=fd)
        try:
            info = os.fstat(item)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > _MAX_FILE:
                raise JobRefused("unsupported remediation file")
            return os.open(f"/proc/self/fd/{item}", access)
        finally:
            os.close(item)
    finally:
        os.close(fd)


def _read_file(root: Path, path: str) -> bytes:
    with os.fdopen(_open_file(root, path, os.O_RDONLY), "rb") as stream:
        data = stream.read(_MAX_FILE + 1)
        if len(data) > _MAX_FILE:
            raise JobRefused("remediation file exceeds its bound")
        return data


@dataclass
class RemediationJob:
    binding: JobBinding
    current: Callable[[], JobBinding | None]
    git_directory: Path
    scratch: Path
    git_binary: Path
    toolchain: Toolchain
    suites: dict[str, Suite]
    lease: Callable[[str], AbstractAsyncContextManager[None]]
    _calls: dict[str, tuple[str, dict]] = field(init=False, default_factory=dict)
    _evidence: dict[str, SuiteEvidence] = field(init=False, default_factory=dict)
    _lock: asyncio.Lock = field(init=False, default_factory=asyncio.Lock)
    _commit: str | None = field(init=False, default=None)
    _closed: bool = field(init=False, default=False)

    def _check(self) -> None:
        self.binding.check(self.current())
        if self._closed:
            raise JobRefused("remediation job is closed")

    async def _run(self, argv: tuple[str, ...], **kwargs: object) -> CommandResult:
        scratch = kwargs.pop("scratch", self.scratch)
        cancelled = Event()
        task = asyncio.create_task(asyncio.to_thread(
            run_confined, argv, toolchain=self.toolchain, scratch=scratch, cancel=cancelled, **kwargs,
        ))
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            # Cancellation never releases the lease or effect lock ahead of reaping.
            cancelled.set()
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    continue
                except (JobRefused, ContainmentUnavailable):
                    break
            if not task.cancelled():
                task.exception()
            raise

    async def _git(self, *args: str) -> bytes:
        with tempfile.TemporaryDirectory(prefix="git-", dir=self.scratch.parent) as private:
            result = await self._run((
                str(self.git_binary), "--no-pager", f"--git-dir={self.git_directory}",
                f"--work-tree={self.binding.checkout}", "-c", "core.hooksPath=/dev/null",
                "-c", "commit.gpgSign=false", "-c", "maintenance.auto=false", *args,
            ), cwd=self.binding.checkout, writable=(self.git_directory,), git=True, scratch=Path(private))
        if result.status != 0:
            if result.output == b"fatal: could not open '/dev/null' for reading and writing: Permission denied\n":
                raise ContainmentUnavailable("confined Git requires a read/write /dev/null which the device policy denies")
            raise JobRefused("confined Git operation failed")
        return result.output

    async def _tree(self) -> str:
        await self._files()
        await self._git("add", "-A", "-f", "--", ".")
        tree = (await self._git("write-tree")).decode().strip()
        if not _OID.fullmatch(tree):
            raise JobRefused("invalid candidate tree")
        return tree

    async def _files(self) -> list[str]:
        paths: list[str] = []
        entries = 0
        size = 0
        root = self.binding.checkout
        for parent, dirs, files in os.walk(root, followlinks=False):
            for name in (*dirs, *files):
                path = Path(parent) / name
                entries += 1
                relative = path.relative_to(root).as_posix()
                _file_parts(relative)
                info = path.lstat()
                if name in dirs and stat.S_ISDIR(info.st_mode):
                    continue
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > _MAX_FILE:
                    raise JobRefused("checkout contains an unsupported entry")
                paths.append(relative)
                size += info.st_size
            if entries > 4096 or size > _MAX_TREE:
                raise JobRefused("remediation candidate exceeds its bound")
        return sorted(paths)

    async def _snapshot(self, tree: str, destination: Path) -> None:
        size = 0
        entries = (await self._git("ls-tree", "-r", "-z", tree)).split(b"\0")
        for entry in filter(None, entries):
            metadata, name = entry.split(b"\t", 1)
            mode, kind, oid = metadata.split()
            if kind != b"blob" or mode not in {b"100644", b"100755"}:
                raise JobRefused("candidate contains an unsupported object")
            path = destination.joinpath(*_file_parts(name.decode()))
            blob = await self._git("cat-file", "blob", oid.decode())
            size += len(blob)
            if size > _MAX_TREE:
                raise JobRefused("test snapshot exceeds its bound")
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(blob)
            path.chmod(0o755 if mode == b"100755" else 0o644)

    async def _suite(self, suite_id: str) -> dict:
        if suite_id not in self.suites:
            raise JobRefused("suite is not declared by the order")
        suite = self.suites[suite_id]
        tree = await self._tree()
        async with self.lease(suite.tier):
            self._check()
            if tree != await self._tree():
                raise JobRefused("candidate changed while waiting for suite admission")
            with tempfile.TemporaryDirectory(prefix="snapshot-", dir=self.scratch.parent) as directory:
                snapshot = Path(directory)
                await self._snapshot(tree, snapshot)
                result = await self._run(suite.argv, cwd=snapshot)
            self._check()
            self._evidence[suite_id] = SuiteEvidence(self.binding, suite_id, suite.argv, tree, result.status)
        return {"status": result.status, "tree": tree, "output": result.output.decode("utf-8", "replace")}

    async def _execute(self, operation: str, arguments: dict) -> dict:
        match operation, arguments:
            case "list_files", {} if not arguments:
                return {"paths": await self._files()}
            case "read_file", {"path": str(path)} if len(arguments) == 1:
                return {"text": _read_file(self.binding.checkout, path).decode()}
            case "apply_patch", {"path": str(path), "before": str(before), "after": str(after)} if len(arguments) == 3:
                if not before or before == after or len(after.encode()) > _MAX_FILE:
                    raise JobRefused("invalid remediation patch")
                with os.fdopen(_open_file(self.binding.checkout, path, os.O_RDWR), "r+b") as stream:
                    content = stream.read(_MAX_FILE + 1).decode()
                    if content.count(before) != 1:
                        raise JobRefused("remediation patch must match exactly once")
                    updated = content.replace(before, after).encode()
                    if len(updated) > _MAX_FILE:
                        raise JobRefused("remediation patch exceeds its bound")
                    stream.seek(0)
                    stream.write(updated)
                    stream.truncate()
                return {"changed": True}
            case "diff", {} if not arguments:
                await self._tree()
                return {"diff": (await self._git("diff", "--cached", "--no-ext-diff", "--no-textconv")).decode()}
            case "run_suite", {"suite": str(suite)} if len(arguments) == 1:
                return await self._suite(suite)
            case "commit", {} if not arguments:
                tree = await self._tree()
                await self._git("commit", "-m", "Apply reviewed changes")
                commit = (await self._git("rev-parse", "--verify", "HEAD")).decode().strip()
                if not _OID.fullmatch(commit) or tree != (await self._git("rev-parse", "HEAD^{tree}")).decode().strip():
                    raise JobRefused("commit does not match the exact candidate")
                self._commit = commit
                return {"commit": commit}
            case "builder_complete", {} if not arguments:
                tree = await self._tree()
                if (self._commit is None or not self.suites
                        or self._commit != (await self._git("rev-parse", "--verify", "HEAD")).decode().strip()
                        or tree != (await self._git("rev-parse", "HEAD^{tree}")).decode().strip()
                        or any(self._evidence.get(key) != SuiteEvidence(self.binding, key, suite.argv, tree, 0)
                               for key, suite in self.suites.items())):
                    raise JobRefused("candidate has no matching successful suite and commit evidence")
                self._closed = True
                return {"commit": self._commit, "tree": tree}
            case _:
                raise JobRefused("unsupported remediation job operation")

    async def dispatch(self, call: str, operation: str, arguments: dict) -> dict:
        if not isinstance(call, str) or not 0 < len(call) <= 256 or not isinstance(arguments, dict):
            raise JobRefused("invalid remediation tool call")
        request = json.dumps([operation, arguments], sort_keys=True).encode()
        if len(request) > 65536:
            raise JobRefused("remediation tool call exceeds its bound")
        digest = hashlib.sha256(request).hexdigest()
        async with self._lock:
            self.binding.check(self.current())
            previous = self._calls.get(call)
            if previous is not None:
                if previous[0] != digest:
                    raise JobRefused("remediation call identity reused")
                return previous[1]
            self._check()
            if len(self._calls) >= _MAX_CALLS:
                raise JobRefused("remediation job call bound exhausted")
            # Record before the effect. A lost/failed reply never repeats it.
            self._calls[call] = (digest, {"refused": True})
            outcome = await self._execute(operation, arguments)
            self.binding.check(self.current())
            self._calls[call] = (digest, outcome)
            return outcome


class JobEndpoint:
    """Controller-private Unix protocol. Enrollment is never a model operation."""

    def __init__(self, path: Path, enrollments: Path, generation: str) -> None:
        self.path = path
        self.enrollments = enrollments
        self.generation = generation
        self._active: dict[str, tuple[str, RemediationJob]] = {}
        self._handlers: set[asyncio.Task] = set()

    async def start(self) -> None:
        if self.path.exists():
            raise ContainmentUnavailable("remediation endpoint already exists")
        self._server = await asyncio.start_unix_server(self._accept, self.path, limit=128 * 1024)
        self.path.chmod(0o600)

    async def close(self) -> None:
        self._active.clear()
        self._server.close()
        for handler in tuple(self._handlers):
            handler.cancel()
        await asyncio.gather(*self._handlers, return_exceptions=True)
        await self._server.wait_closed()
        self.path.unlink(missing_ok=True)

    def enroll(self, job: RemediationJob) -> None:
        from .daemon_service import atomic_json

        job._check()
        session = job.binding.session
        if (not re.fullmatch(r"ses_[A-Za-z0-9_-]{1,128}", session)
                or job.binding.daemon_generation != self.generation
                or (self.enrollments / f"{session}.json").exists()):
            raise JobRefused("invalid remediation enrollment")
        token = secrets.token_hex(32)
        atomic_json(self.enrollments / f"{session}.json", {
            "session": session, "generation": self.generation, "token": token,
        }, uid=os.geteuid(), gid=os.getegid(), mode=0o600)
        self._active[session] = (token, job)

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        self._handlers.add(task)
        result = {"ok": False}
        try:
            request = json.loads(await asyncio.wait_for(reader.readline(), 5))
            if (isinstance(request, dict)
                    and set(request) == {"session", "generation", "token", "call", "operation", "arguments"}
                    and all(isinstance(value, str) for value in request.values())
                    and request["generation"] == self.generation):
                enrolled = self._active.get(request["session"])
                if enrolled is not None and hmac.compare_digest(enrolled[0].encode(), request["token"].encode()):
                    arguments = json.loads(request["arguments"])
                    result = {"ok": True, "result": await enrolled[1].dispatch(
                        request["call"], request["operation"], arguments,
                    )}
        except (ValueError, OSError, JobRefused, ContainmentUnavailable):
            pass
        finally:
            try:
                writer.write(json.dumps(result).encode() + b"\n")
                await writer.drain()
            except OSError:
                pass
            finally:
                writer.close()
                self._handlers.discard(task)


if __name__ == "__main__":
    if sys.argv[1:] != ["--supervise"]:
        sys.exit(64)
    try:
        sys.exit(_supervise())
    except (OSError, ValueError, ContainmentUnavailable, subprocess.SubprocessError) as exc:
        print(json.dumps({"failure": type(exc).__name__, "errno": getattr(exc, "errno", None)}))
        sys.exit(125)
