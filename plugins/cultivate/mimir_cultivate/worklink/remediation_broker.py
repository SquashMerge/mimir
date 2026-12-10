"""Trusted Worklink-side broker for disposable remediation jobs."""

from __future__ import annotations

import array
from collections.abc import Callable, Mapping
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
import errno
import os
from pathlib import Path, PurePosixPath
import selectors
import signal
import socket
import stat
import subprocess
import threading
import time
from uuid import uuid4

from .identities import assert_worklink_identity, get_identities
from . import remediation_profile as profile
from .execution_policy import permits_remediation_command

_MAX_FILE = 1024 * 1024
_MAX_OUTPUT = 4 * 1024 * 1024
_MAX_LIST = 4096
_DIRECTORY = os.O_DIRECTORY | os.O_RDONLY
_PATH = getattr(os, "O_PATH", 0) | os.O_CLOEXEC
_PROC = _PATH | os.O_DIRECTORY | os.O_NOFOLLOW
_JOB_DIR_ENV = frozenset({
    "HOME", "TMPDIR", "XDG_CACHE_HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME",
})
_FIXTURE_ENV = ("WORKLINK_TEST_PATH_MIRROR_ROOT", "WORKLINK_TEST_MAINTENANCE_PIN_ROOT")
_FIXED_ENV = {
    "USER": "worklink", "LOGNAME": "worklink", "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8",
    "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_TERMINAL_PROMPT": "0",
    "GIT_CONFIG_COUNT": "2", "GIT_CONFIG_KEY_0": "maintenance.auto", "GIT_CONFIG_VALUE_0": "false",
    "GIT_CONFIG_KEY_1": "core.hooksPath", "GIT_CONFIG_VALUE_1": "/dev/null",
    "PYTHONNOUSERSITE": "1", "PYTHONDONTWRITEBYTECODE": "1",
}
_IDENTITY_ENV = {"GIT_AUTHOR_NAME", "GIT_AUTHOR_EMAIL", "GIT_COMMITTER_NAME", "GIT_COMMITTER_EMAIL"}
_EVIDENCE_ENV = {"PYTHONPATH", "PYTEST_ADDOPTS", "PYTEST_PLUGINS", "MIMIR_PLUGINS"}


class RemediationRefused(RuntimeError):
    """The broker could not prove an operation was authorized."""


class RetirementUnconfirmed(RemediationRefused):
    """The controller must retain the attempt fence."""


@dataclass(frozen=True)
class Permit:
    owner_epoch: str
    attempt: str
    lease_generation: str

    def __post_init__(self) -> None:
        if any(not isinstance(value, str) or not value or len(value) > 128
               for value in (self.owner_epoch, self.attempt, self.lease_generation)):
            raise ValueError("invalid remediation permit binding")


@dataclass(frozen=True)
class DeclaredCommand:
    """Provisioned by the trusted lane, never deserialized from a tool request."""

    argv: tuple[str, ...]
    executable: Path
    timeout: float = 60
    cwd: Path | None = None

    def __post_init__(self) -> None:
        if (not self.argv or not self.executable.is_absolute() or not 0 < self.timeout <= 300
                or (self.cwd is not None and not self.cwd.is_absolute())
                or any(not isinstance(arg, str) or "\0" in arg for arg in self.argv)):
            raise ValueError("invalid declared remediation command")


def _relative(value: str, *, checkout_edit: bool = True) -> str:
    path = PurePosixPath(value)
    if (path.is_absolute() or not path.parts or path.as_posix() != value
            or ".." in path.parts or "\0" in value or len(os.fsencode(value)) >= 4096):
        raise ValueError("invalid checkout-relative path")
    if checkout_edit and any(part.casefold() == ".git" for part in path.parts):
        raise ValueError("checkout operation cannot use Git metadata paths")
    return value


def _closed_environment(
    env: Mapping[str, str], scratch: Path, fixtures: tuple[Path, ...],
) -> dict[str, str]:
    accepted = _JOB_DIR_ENV | _IDENTITY_ENV | _EVIDENCE_ENV | _FIXED_ENV.keys() | {
        "PATH", *_FIXTURE_ENV,
    }
    if set(env) - accepted or any(not isinstance(val, str) or "\0" in val for val in env.values()):
        raise ValueError("unrecognized remediation environment")
    if any(key in env and env[key] != value for key, value in _FIXED_ENV.items()):
        raise ValueError("cannot override closed remediation environment")
    for key in _JOB_DIR_ENV:
        if key not in env:
            raise ValueError("missing private remediation directory")
        path = Path(env[key])
        if (path == scratch or not path.is_relative_to(scratch) or ".." in path.parts
                or path.resolve(strict=True) != path or not path.is_dir()):
            raise ValueError("remediation environment directory is outside job scratch")
    for index, key in enumerate(_FIXTURE_ENV):
        if (key in env) != (index < len(fixtures)) or (
            key in env and env[key] != str(fixtures[index])
        ):
            raise ValueError("remediation fixture environment does not match its pinned roots")
    if len(fixtures) > len(_FIXTURE_ENV):
        raise ValueError("too many remediation fixture roots")
    for key in ("PATH", "PYTHONPATH"):
        if key not in env:
            continue
        if any(not Path(entry).is_absolute() or ".." in Path(entry).parts
               for entry in env[key].split(os.pathsep)):
            raise ValueError("remediation import and tool paths must be absolute")
    if "PATH" not in env:
        raise ValueError("missing declared tool path")
    if any(key in env and env[key] != value for key, value in {
        "PYTEST_ADDOPTS": "", "PYTEST_PLUGINS": "pr_remediation_pytest_evidence",
        "MIMIR_PLUGINS": "cultivate",
    }.items()):
        raise ValueError("invalid dedicated test environment")
    return {**env, **_FIXED_ENV}


def _fd(stack: ExitStack, fd: int) -> int:
    stack.callback(os.close, fd)
    return fd


def _regular(fd: int, *, directories: bool = False) -> os.stat_result:
    value = os.fstat(fd)
    if value.st_uid != os.geteuid():
        raise PermissionError("target is not owned by the job identity")
    if stat.S_ISREG(value.st_mode) and value.st_nlink == 1:
        return value
    if directories and stat.S_ISDIR(value.st_mode):
        return value
    raise PermissionError("target is not an unaliased owned inode")


def _mode(value: int, observed: os.stat_result) -> int:
    kind, bits = stat.S_IFMT(value), stat.S_IMODE(value)
    if (value != kind | bits or kind not in (0, stat.S_IFMT(observed.st_mode))
            or bits & ~0o777):
        raise ValueError("nonordinary mode")
    return bits


def _open_owned(stack: ExitStack, root: profile.PinnedRoot, relative: str | bytes,
                *, directories: bool = False) -> tuple[int, int, os.stat_result]:
    path_fd = _fd(stack, profile.open_beneath(root.fd, relative))
    value = _regular(path_fd, directories=directories)
    # Open exactly the broker's verified inode, not the caller's pathname or FD.
    owned = _fd(stack, os.open(f"/proc/self/fd/{path_fd}", os.O_RDONLY | os.O_NONBLOCK))
    if profile._identity(owned) != profile._identity(path_fd):
        raise PermissionError("broker target identity changed")
    _regular(owned, directories=directories)
    return path_fd, owned, value


def _verify_target(root: profile.PinnedRoot, relative: str | bytes, target: int,
                   *, directories: bool = False) -> None:
    root.verify()
    fresh = profile.open_beneath(root.fd, relative)
    try:
        if profile._identity(fresh) != profile._identity(target):
            raise PermissionError("path-mode target was replaced")
        _regular(target, directories=directories)
    finally:
        os.close(fresh)


class _ModeBroker:
    def __init__(self, group: int, roots: tuple[profile.PinnedRoot, ...],
                 check_permit: Callable[[], None]) -> None:
        self.group = group
        self.roots = roots
        self.check_permit = check_permit
        self.numbers = profile._native_numbers()

    def _relative_to_root(self, path: bytes) -> tuple[profile.PinnedRoot, bytes]:
        for root in self.roots:
            prefix = os.fsencode(root.path) + b"/"
            if path.startswith(prefix):
                relative = path[len(prefix):]
                if relative and relative != b".":
                    return root, relative
        raise PermissionError("path is outside eligible job targets")

    def _cwd(self, task_fd: int) -> tuple[profile.PinnedRoot, bytes, tuple[int, int]]:
        location = os.readlink(b"cwd", dir_fd=task_fd)
        if location.endswith(b" (deleted)"):
            raise PermissionError("notifying task CWD was deleted")
        for root in self.roots:
            if location == os.fsencode(root.path):
                relative = b"."
                break
        else:
            root, relative = self._relative_to_root(location)
        root.verify()
        with ExitStack() as stack:
            proc_cwd = _fd(stack, os.open("cwd", _PATH | os.O_DIRECTORY, dir_fd=task_fd))
            physical = _fd(stack, profile.open_beneath(root.fd, relative, _DIRECTORY))
            identity = profile._identity(proc_cwd)
            if identity != profile._identity(physical):
                raise PermissionError("notifying task CWD moved")
        return root, relative, identity

    def emulate(self, listener: int, note: profile.ModeNotification, proc: int) -> None:
        self.check_permit()
        profile.validate_notification(listener, note)
        if os.getpgid(note.pid) != self.group:
            raise PermissionError("notifying task is not in the admitted job")
        pointer, raw_mode = note.path_mode(self.numbers)
        with ExitStack() as stack:
            task = _fd(stack, os.open(str(note.pid), _PROC, dir_fd=proc))
            path = profile.read_path_once(note.pid, pointer)
            if b".." in path.split(b"/"):
                raise PermissionError("parent traversal in path-mode request")
            cwd = None
            if path.startswith(b"/"):
                root, relative = self._relative_to_root(path)
            else:
                cwd = self._cwd(task)
                root, directory, _ = cwd
                relative = os.path.join(directory, path)
            if relative.rstrip(b"/").split(b"/")[-1] in (b"", b"."):
                raise PermissionError("path-mode request does not name a job child")
            target, owned, observed = _open_owned(stack, root, relative, directories=True)
            mode = _mode(raw_mode, observed)
            if cwd is not None and self._cwd(task) != cwd:
                raise PermissionError("notifying task CWD changed")
            _verify_target(root, relative, target, directories=True)
            if profile._identity(target) == profile._identity(root.fd):
                raise PermissionError("cannot change the admitted root mode")
            profile.validate_notification(listener, note)
            self.check_permit()
            os.fchmod(owned, mode)

    def answer(self, listener: int, proc: int) -> None:
        try:
            note = profile.receive_mode(listener)
        except OSError as exc:
            if exc.errno in (errno.EINTR, errno.ENOENT, errno.EAGAIN):
                return
            raise
        error = 0
        try:
            self.emulate(listener, note, proc)
        except (OSError, RemediationRefused, ValueError):
            error = errno.EPERM
        try:
            profile.reply_mode(listener, note, error)
        except OSError as exc:
            if exc.errno != errno.ENOENT:
                raise


def _receive_listener(channel: socket.socket) -> int:
    message, ancillary, flags, _ = channel.recvmsg(1, socket.CMSG_SPACE(4), socket.MSG_CMSG_CLOEXEC)
    fds = []
    for level, kind, data in ancillary:
        if (level, kind) == (socket.SOL_SOCKET, socket.SCM_RIGHTS):
            received = array.array("i")
            received.frombytes(data)
            fds.extend(received)
    if message == b"L" and not flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC) and len(fds) == 1:
        return fds[0]
    for fd in fds:
        os.close(fd)
    raise RemediationRefused("trusted launch stub did not transfer exactly one listener")


def _launch_stub(
    channel: socket.socket, jobs: tuple[profile.PinnedRoot, ...],
    fixtures: tuple[profile.PinnedRoot, ...], runtime: tuple[int, ...],
    null: int, stdout: int, stderr: int, cwd: int,
    command: DeclaredCommand, environment: dict[str, str],
) -> None:
    try:
        os.setpgid(0, 0)
        assert_worklink_identity(get_identities())
        os.umask(0o022)
        os.fchdir(cwd)
        read_null = os.open(f"/proc/self/fd/{null}", os.O_RDONLY)
        os.dup2(read_null, 0)
        os.dup2(stdout, 1)
        os.dup2(stderr, 2)
        keep = {0, 1, 2, channel.fileno(), null, *runtime,
                *(root.fd for root in (*jobs, *fixtures))}
        for name in os.listdir("/proc/self/fd"):
            if (fd := int(name)) not in keep:
                try:
                    os.close(fd)
                except OSError as exc:
                    if exc.errno != errno.EBADF:
                        raise
        profile.install_landlock(jobs, fixtures, runtime, null)
        for fd in keep - {0, 1, 2, channel.fileno()}:
            os.close(fd)
        listener = profile.install_filter()
        channel.sendmsg([b"L"], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", [listener]))])
        os.close(listener)
        channel.close()
        os.execve(command.executable, command.argv, environment)
    except BaseException as exc:
        os.write(2, f"remediation launch refused: {exc}\n".encode(errors="replace"))
        os._exit(126)


def _reap_group(pid: int) -> None:
    # Send the signal while the leader PID is still reserved. Subreaping lets
    # us observe orphaned descendants rather than equating leader exit to quiet.
    try:
        os.killpg(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    deadline = time.monotonic() + 5
    leader = False
    while time.monotonic() < deadline:
        try:
            reaped, _ = os.waitpid(-pid, os.WNOHANG | 0x40000000)
        except ChildProcessError:
            if leader:
                return
            break
        if reaped == pid:
            leader = True
        if not reaped:
            time.sleep(0.01)
    raise RetirementUnconfirmed("remediation process group did not reap")


def _drain(fd: int, buffer: bytearray) -> bool:
    try:
        data = os.read(fd, 65536)
    except BlockingIOError:
        return True
    buffer.extend(data)
    if len(buffer) > _MAX_OUTPUT:
        raise RemediationRefused("remediation command exceeded its output bound")
    return bool(data)


def _interrupt_receive(_signum: int, _frame: object) -> None:
    pass


def _supervise(
    command: DeclaredCommand, jobs: tuple[profile.PinnedRoot, ...],
    fixtures: tuple[profile.PinnedRoot, ...], runtime: tuple[int, ...], null: int,
    environment: dict[str, str], check_permit: Callable[[], None],
    mode_roots: tuple[profile.PinnedRoot, ...],
) -> subprocess.CompletedProcess[bytes]:
    if len(os.listdir("/proc/self/task")) != 1 or threading.current_thread() is not threading.main_thread():
        raise RemediationRefused("remediation requires a dedicated single-threaded supervisor")
    if signal.getitimer(signal.ITIMER_REAL) != (0, 0):
        raise RemediationRefused("remediation supervisor already owns an interval timer")
    profile._checked(profile._LIBC.prctl(36, 1, 0, 0, 0), "PR_SET_CHILD_SUBREAPER")
    with ExitStack() as stack:
        proc = _fd(stack, os.open("/proc", _PROC))
        cwd = (jobs[0].fd if command.cwd is None else
               _fd(stack, profile.PinnedRoot.open(command.cwd).fd))
        channel, launch = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        stack.enter_context(channel)
        stack.enter_context(launch)
        pipes = [os.pipe2(os.O_CLOEXEC), os.pipe2(os.O_CLOEXEC)]
        with ExitStack() as writers:
            for read, write in pipes:
                _fd(stack, read)
                _fd(writers, write)
                os.set_blocking(read, False)
            check_permit()
            pid = os.fork()
            if not pid:
                channel.close()
                _launch_stub(launch, jobs, fixtures, runtime, null, pipes[0][1], pipes[1][1], cwd,
                             command, environment)
        launch.close()
        mode = _ModeBroker(pid, mode_roots, check_permit)
        listener = None
        buffers = (bytearray(), bytearray())
        previous = signal.signal(signal.SIGALRM, _interrupt_receive)
        try:
            try:
                os.setpgid(pid, pid)
            except (PermissionError, ProcessLookupError):
                # The trusted stub establishes the group before it can exec.
                pass
            with selectors.DefaultSelector() as ready:
                ready.register(channel, selectors.EVENT_READ, "bootstrap")
                for index, (read, _) in enumerate(pipes):
                    ready.register(read, selectors.EVENT_READ, index)
                deadline = time.monotonic() + command.timeout
                while True:
                    check_permit()
                    if time.monotonic() >= deadline:
                        raise RemediationRefused("remediation command timed out")
                    status = os.waitid(os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
                    if status is not None:
                        if listener is None:
                            try:
                                listener = _receive_listener(channel)
                            except RemediationRefused as exc:
                                for (read, _), buffer in zip(pipes, buffers):
                                    _drain(read, buffer)
                                raise RemediationRefused(
                                    "remediation launch did not establish confinement: "
                                    + buffers[1].decode(errors="replace")
                                ) from exc
                        break
                    for event, _ in ready.select(timeout=0.05):
                        if event.data == "bootstrap":
                            try:
                                listener = _receive_listener(channel)
                            except RemediationRefused as exc:
                                _drain(pipes[1][0], buffers[1])
                                raise RemediationRefused(
                                    f"{exc}: {buffers[1].decode(errors='replace')}"
                                ) from exc
                            ready.unregister(channel)
                            ready.register(listener, selectors.EVENT_READ, "mode")
                            channel.close()
                        elif event.data == "mode":
                            # NOTIF_RECV can wait if a polled event is withdrawn
                            # before receive. Interrupt it even on that race.
                            signal.setitimer(signal.ITIMER_REAL, 0.05)
                            try:
                                mode.answer(listener, proc)
                            finally:
                                signal.setitimer(signal.ITIMER_REAL, 0)
                        elif not _drain(event.fd, buffers[event.data]):
                            ready.unregister(event.fd)
        finally:
            if listener is not None:
                os.close(listener)
            signal.signal(signal.SIGALRM, previous)
            _reap_group(pid)
        for (read, _), buffer in zip(pipes, buffers):
            while _drain(read, buffer):
                pass
        check_permit()
        code = status.si_status if status.si_code == os.CLD_EXITED else -status.si_status
        return subprocess.CompletedProcess(command.argv, code, bytes(buffers[0]), bytes(buffers[1]))


class RemediationBroker:
    """One enrolled permit and one serialized stream of checkout operations."""

    def __init__(
        self, *, permit: Permit, current_permit: Callable[[], Permit | None],
        checkout: Path, scratch: Path, runtime: tuple[Path, ...],
        git: Path, suites: Mapping[str, DeclaredCommand], environment: Mapping[str, str],
        shell_allowlist: tuple[str, ...],
        fixture_roots: tuple[Path, ...] = (),
    ) -> None:
        assert_worklink_identity(get_identities())
        paths = (checkout, scratch, *fixture_roots)
        if any(a.is_relative_to(b) for i, a in enumerate(paths) for j, b in enumerate(paths) if i != j):
            raise ValueError("job and fixture roots must be disjoint")
        if any(a.is_relative_to(b) or b.is_relative_to(a) for a in paths for b in runtime):
            raise ValueError("writable job and read-only runtime roots overlap")
        if not git.is_absolute() or any(not name or len(name) > 128 for name in suites):
            raise ValueError("invalid remediation command inventory")
        if any(not any(executable.is_relative_to(path) for path in runtime)
               for executable in (git, *(item.executable for item in suites.values()))):
            raise ValueError("command executable is not provisioned in the runtime")
        self._permit = permit
        self._current_permit = current_permit
        self._git = git
        self._shell_allowlist = shell_allowlist
        self._suites = {name: suite for name, suite in suites.items()
                        if permits_remediation_command(shell_allowlist, suite.argv)}
        self._environment = _closed_environment(environment, scratch, fixture_roots)
        self._lock = threading.Lock()
        self._closed = False
        self._resources = ExitStack()
        self._check()
        try:
            roots = []
            for path in paths:
                root = profile.PinnedRoot.open(path, private=True)
                _fd(self._resources, root.fd)
                roots.append(root)
            self._checkout, self._scratch, *fixtures = roots
            self._fixtures = tuple(fixtures)
            self._runtime = tuple(_fd(self._resources, profile.open_runtime(path)) for path in runtime)
            dev = _fd(self._resources, os.open("/dev", _PROC))
            self._null = _fd(self._resources, profile.open_null(dev))
        except BaseException:
            self._resources.close()
            raise

    def _check(self) -> None:
        if self._closed or self._current_permit() != self._permit:
            raise RemediationRefused("remediation attempt or live lease generation changed")

    @contextmanager
    def _operation(self):
        if not self._lock.acquire(blocking=False):
            raise RemediationRefused("remediation command is still active")
        try:
            self._check()
            self._checkout.verify()
            self._scratch.verify()
            for fixture in self._fixtures:
                fixture.verify()
            yield
            if not self._closed:
                self._check()
        except RetirementUnconfirmed:
            self._closed = True
            raise
        finally:
            self._lock.release()

    def __enter__(self) -> RemediationBroker:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def close(self) -> None:
        if not self._lock.acquire(blocking=False):
            raise RemediationRefused("retire the active command before closing its broker")
        try:
            self._closed = True
            self._resources.close()
        finally:
            self._lock.release()

    def read(self, path: str) -> bytes:
        with self._operation(), ExitStack() as stack:
            _, owned, observed = _open_owned(stack, self._checkout, _relative(path))
            if observed.st_size > _MAX_FILE:
                raise RemediationRefused("checkout file exceeds broker bound")
            with os.fdopen(os.dup(owned), "rb") as stream:
                content = stream.read(_MAX_FILE + 1)
            if len(content) != observed.st_size:
                raise RemediationRefused("checkout file changed during read")
            return content

    def list(self, path: str = ".") -> tuple[str, ...]:
        with self._operation(), ExitStack() as stack:
            relative = "." if path == "." else _relative(path)
            directory = _fd(stack, profile.open_beneath(self._checkout.fd, relative, _DIRECTORY))
            names = []
            with os.scandir(directory) as entries:
                for entry in entries:
                    if entry.name.casefold() != ".git":
                        names.append(entry.name)
                    if len(names) > _MAX_LIST:
                        raise RemediationRefused("checkout directory exceeds broker bound")
            return tuple(sorted(names))

    def patch(self, path: str, expected: bytes | None, content: bytes) -> None:
        """Replace exactly the reviewed bytes or create an absent file."""
        relative = Path(_relative(path))
        if not isinstance(content, bytes) or len(content) > _MAX_FILE or (
            expected is not None and (not isinstance(expected, bytes) or len(expected) > _MAX_FILE)
        ):
            raise ValueError("invalid bounded patch bytes")
        with self._operation(), ExitStack() as stack:
            parent = _fd(stack, profile.open_beneath(self._checkout.fd, str(relative.parent), _DIRECTORY))
            old = None
            if expected is not None:
                old, owned, observed = _open_owned(stack, self._checkout, str(relative))
                with os.fdopen(os.dup(owned), "rb") as stream:
                    if stream.read(_MAX_FILE + 1) != expected:
                        raise RemediationRefused("patch context no longer matches")
            name = f".worklink-patch-{uuid4().hex}"
            fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                         0o644 if old is None else stat.S_IMODE(observed.st_mode), dir_fd=parent)
            try:
                with os.fdopen(fd, "wb") as stream:
                    stream.write(content)
                self._check()
                if old is None:
                    os.link(name, relative.name, src_dir_fd=parent, dst_dir_fd=parent,
                            follow_symlinks=False)
                else:
                    _verify_target(self._checkout, str(relative), old)
                    os.replace(name, relative.name, src_dir_fd=parent, dst_dir_fd=parent)
            finally:
                try:
                    os.unlink(name, dir_fd=parent)
                except FileNotFoundError:
                    pass

    def set_executable(self, path: str, enabled: bool) -> None:
        if type(enabled) is not bool:
            raise ValueError("set_executable requires a boolean")
        with self._operation(), ExitStack() as stack:
            relative = _relative(path)
            if set(PurePosixPath(relative).parts) & {".venv", "node_modules"}:
                raise ValueError("executable mode changes cannot target dependencies")
            target, owned, _ = _open_owned(stack, self._checkout, relative)
            _verify_target(self._checkout, relative, target)
            self._check()
            os.fchmod(owned, 0o755 if enabled else 0o644)

    def _run(self, command: DeclaredCommand, *, suite: bool = False) -> subprocess.CompletedProcess[bytes]:
        with self._operation():
            jobs = (self._checkout, self._scratch)
            return _supervise(command, jobs, self._fixtures if suite else (), self._runtime,
                              self._null, self._environment, self._check,
                              jobs if suite else (self._checkout,))

    def run_suite(self, name: str) -> subprocess.CompletedProcess[bytes]:
        if name not in self._suites:
            raise RemediationRefused("suite is not in the admitted command inventory")
        return self._run(self._suites[name], suite=True)

    def git_status(self) -> subprocess.CompletedProcess[bytes]:
        return self._run_git("status", "--porcelain=v1", "--untracked-files=all")

    def git_diff(self) -> subprocess.CompletedProcess[bytes]:
        return self._run_git("diff", "--no-ext-diff", "--no-textconv")

    def git_stage(self, paths: tuple[str, ...]) -> subprocess.CompletedProcess[bytes]:
        if not paths or len(paths) > 256:
            raise ValueError("invalid stage path count")
        return self._run_git("add", "--", *(_relative(path) for path in paths))

    def git_commit(self, message: str) -> subprocess.CompletedProcess[bytes]:
        if not message or len(message.encode()) > 4096 or "\0" in message:
            raise ValueError("invalid commit message")
        return self._run_git("commit", "--no-gpg-sign", "-m", message)

    def _run_git(self, *args: str) -> subprocess.CompletedProcess[bytes]:
        if not permits_remediation_command(self._shell_allowlist, ("git", *args)):
            raise RemediationRefused("local Git operation is not in the builder allowlist")
        argv = ("git", "--literal-pathspecs", "-c", "core.hooksPath=/dev/null",
                "-c", "core.fsmonitor=false", *args)
        return self._run(DeclaredCommand(argv, self._git))

    def complete(self) -> Permit:
        with self._operation():
            self._closed = True
            return self._permit
