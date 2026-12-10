"""Linux confinement for the disposable Worklink remediation worker."""

from __future__ import annotations

import ctypes as C
import errno
import fcntl
import os
import platform
import socket
import stat
from dataclasses import dataclass
from pathlib import Path

_LIBC = C.CDLL(None, use_errno=True)
_LIBC.syscall.restype = C.c_long
_PATH_FD = getattr(os, "O_PATH", 0) | os.O_CLOEXEC
_DIRECTORY_FD = _PATH_FD | os.O_DIRECTORY | os.O_NOFOLLOW
_EXECUTE, _WRITE_FILE, _READ_FILE, _READ_DIR = (1 << bit for bit in range(4))
_REFER = 1 << 13
_HANDLED = (1 << 16) - 1  # Includes MAKE_{CHAR,BLOCK,SOCK} and IOCTL_DEV.
_JOB = _HANDLED & ~sum(1 << bit for bit in (6, 9, 11, 15))
_FIXTURE = _JOB & ~(_REFER | _EXECUTE)
_RUNTIME = _EXECUTE | _READ_FILE | _READ_DIR
_AT_FDCWD = -100
_RESOLVE_BENEATH = 0x08
_RESOLVE_NO_ALIASES = 0x04 | 0x02
_RESOLVE_NO_XDEV = 0x01
_NATIVE = {
    "aarch64": (0xC00000B7, 277),
    "x86_64": (0xC000003E, 317),
}


def _checked(value: int, operation: str) -> int:
    if value < 0:
        number = C.get_errno()
        raise OSError(number, f"{operation}: {os.strerror(number)}")
    return value


class _OpenHow(C.Structure):
    _fields_ = [("flags", C.c_uint64), ("mode", C.c_uint64), ("resolve", C.c_uint64)]


def open_beneath(fd: int, path: str | bytes, flags: int = _PATH_FD, mode: int = 0) -> int:
    """Walk only physical entries on this mount, never aliases or parent escape."""
    encoded = os.fsencode(path)
    if not encoded or b"\0" in encoded or encoded.startswith(b"/"):
        raise OSError(errno.EINVAL, "invalid relative path")
    how = _OpenHow(flags | os.O_CLOEXEC, mode,
                   _RESOLVE_BENEATH | _RESOLVE_NO_ALIASES | _RESOLVE_NO_XDEV)
    return _checked(_LIBC.syscall(437, fd, C.c_char_p(encoded), C.byref(how), C.sizeof(how)),
                    "openat2 job path")


def _open_physical(path: Path, flags: int) -> int:
    if not path.is_absolute() or ".." in path.parts or "\0" in str(path):
        raise ValueError("profile roots must be physical absolute paths")
    how = _OpenHow(flags, 0, _RESOLVE_NO_ALIASES)
    return _checked(_LIBC.syscall(
        437, _AT_FDCWD, C.c_char_p(os.fsencode(path)), C.byref(how), C.sizeof(how),
    ), "openat2 profile root")


def _identity(fd: int) -> tuple[int, int]:
    observed = os.fstat(fd)
    return observed.st_dev, observed.st_ino


@dataclass(frozen=True)
class PinnedRoot:
    path: Path
    fd: int

    @classmethod
    def open(cls, path: Path, *, private: bool = False) -> PinnedRoot:
        if path in {Path("/"), Path("/tmp"), Path("/var/tmp"), Path("/workspace"), Path("/home")}:
            raise ValueError("profile cannot grant a broad parent directory")
        if any(path.is_relative_to(parent) for parent in map(Path, ("/dev", "/sys", "/proc"))):
            raise ValueError("profile root cannot contain device or process state")
        fd = _open_physical(path, _DIRECTORY_FD)
        try:
            observed = os.fstat(fd)
            if private and (observed.st_uid != os.geteuid() or observed.st_mode & 0o022):
                raise PermissionError("job root is not privately controlled")
            prefix = os.fsencode(path) + b"/"
            for line in Path("/proc/self/mountinfo").read_bytes().splitlines():
                mount = line.split()[4]
                for escape, decoded in ((b"\\040", b" "), (b"\\011", b"\t"),
                                        (b"\\012", b"\n"), (b"\\134", b"\\")):
                    mount = mount.replace(escape, decoded)
                if mount.startswith(prefix):
                    raise ValueError("profile root contains a nested mount")
            return cls(path, fd)
        except BaseException:
            os.close(fd)
            raise

    def verify(self) -> None:
        fresh = _open_physical(self.path, _DIRECTORY_FD)
        try:
            if _identity(fresh) != _identity(self.fd):
                raise PermissionError("job root identity changed")
        finally:
            os.close(fresh)


def open_null(dev_fd: int) -> int:
    """Pin only literal ``null`` and never open a substituted device for I/O."""
    fd = os.open("null", _PATH_FD | os.O_NOFOLLOW, dir_fd=dev_fd)
    try:
        validate_null(fd)
    except BaseException:
        os.close(fd)
        raise
    return fd


def validate_null(fd: int) -> None:
    observed = os.fstat(fd)
    if not stat.S_ISCHR(observed.st_mode) or observed.st_rdev != os.makedev(1, 3):
        raise ValueError("profile requires /dev/null character device 1:3")


def landlock_abi() -> int:
    return _checked(_LIBC.syscall(444, 0, 0, 1), "Landlock ABI")


class _Ruleset(C.Structure):
    _fields_ = [("filesystem", C.c_uint64), ("network", C.c_uint64), ("scoped", C.c_uint64)]


class _PathRule(C.Structure):
    _pack_ = 1
    _fields_ = [("access", C.c_uint64), ("parent", C.c_int32)]


def install_landlock(
    jobs: tuple[PinnedRoot, ...], fixtures: tuple[PinnedRoot, ...],
    runtime: tuple[int, ...], null_fd: int,
) -> None:
    if landlock_abi() < 6:
        raise RuntimeError("remediation requires Landlock ABI 6")
    _checked(_LIBC.prctl(38, 1, 0, 0, 0), "PR_SET_NO_NEW_PRIVS")
    ruleset = _Ruleset(_HANDLED, 3, 3)  # No TCP grants; scoped abstract UNIX and signals.
    fd = _checked(_LIBC.syscall(444, C.byref(ruleset), C.sizeof(ruleset), 0), "Landlock ruleset")
    try:
        rules = [(root.fd, _JOB) for root in jobs]
        rules.extend((root.fd, _FIXTURE) for root in fixtures)
        for entry in runtime:
            access = _RUNTIME
            if not stat.S_ISDIR(os.fstat(entry).st_mode):
                access &= ~_READ_DIR
            rules.append((entry, access))
        rules.append((null_fd, _READ_FILE | _WRITE_FILE))
        for parent, access in rules:
            rule = _PathRule(access, parent)
            _checked(_LIBC.syscall(445, fd, 1, C.byref(rule), 0), "Landlock path rule")
        _checked(_LIBC.syscall(446, fd, 0), "Landlock enforce")
    finally:
        os.close(fd)


def open_runtime(path: Path) -> int:
    """Open a manifest entry without following links or granting device access."""
    if path.is_dir():
        return PinnedRoot.open(path).fd
    if any(path.is_relative_to(parent) for parent in map(Path, ("/dev", "/sys", "/proc"))):
        raise ValueError("invalid runtime path")
    fd = _open_physical(path, _PATH_FD)
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise ValueError("invalid runtime file")
    return fd


# Names are resolved for the native ABI, never interpreted using another ABI's
# syscall numbering. Unlisted calls, including future syscall numbers, fail.
_ALLOWED = """
    access arch_prctl brk capget chdir clock_getres clock_gettime clock_nanosleep
    close close_range dup dup2 dup3 epoll_create1 epoll_ctl epoll_pwait epoll_pwait2
    epoll_wait eventfd2 execve execveat exit exit_group faccessat faccessat2 fadvise64
    fallocate fchdir fdatasync fork fstat fstatfs fsync ftruncate futex
    futex_waitv getcpu getcwd getdents64 getegid geteuid getgid getgroups getitimer
    getpeername getpgid getpid getppid getpriority getrandom getresgid getresuid
    getrlimit getrusage getsid getsockname getsockopt gettid gettimeofday getuid
    getxattr inotify_add_watch inotify_init1 inotify_rm_watch kill lgetxattr
    link linkat listxattr llistxattr lseek lstat madvise membarrier mincore mkdir
    mkdirat mmap mprotect mremap munmap nanosleep newfstatat open openat openat2
    pause pipe pipe2 poll ppoll pread64 preadv preadv2 pselect6 pwrite64 pwritev
    pwritev2 read readahead readlink readlinkat readv recvfrom recvmmsg recvmsg
    rename renameat renameat2 restart_syscall rmdir rseq rt_sigaction
    rt_sigpending rt_sigprocmask rt_sigreturn rt_sigsuspend rt_sigtimedwait
    sched_getaffinity sched_getparam sched_getscheduler sched_yield select
    sendfile sendmmsg sendmsg sendto set_robust_list set_tid_address setitimer
    shutdown sigaltstack stat statfs statx symlink symlinkat tgkill times
    tkill truncate umask uname unlink unlinkat vfork wait4 waitid write writev
""".split()
_MODE_CALLS = ("chmod", "fchmodat", "fchmodat2")
_ALLOW, _NOTIFY, _ERRNO, _KILL = 0x7FFF0000, 0x7FC00000, 0x00050000, 0x80000000


class _Instruction(C.Structure):
    _fields_ = [("code", C.c_uint16), ("jt", C.c_uint8), ("jf", C.c_uint8), ("k", C.c_uint32)]


class _Filter(C.Structure):
    _fields_ = [("length", C.c_ushort), ("program", C.POINTER(_Instruction))]


def _native_numbers() -> dict[str, int]:
    seccomp = C.CDLL("libseccomp.so.2", use_errno=True)
    resolve = seccomp.seccomp_syscall_resolve_name
    resolve.argtypes = [C.c_char_p]
    resolve.restype = C.c_int
    names = (*_ALLOWED, *_MODE_CALLS, "clone", "clone3", "fcntl", "ioctl", "socketpair",
             "prctl", "prlimit64")
    return {name: resolve(name.encode()) for name in names}


def install_filter() -> int:
    """Install the native filter and return the private one-command listener."""
    machine = platform.machine()
    if machine not in _NATIVE:
        raise RuntimeError("unsupported native remediation architecture")
    arch, syscall = _NATIVE[machine]
    numbers = _native_numbers()
    load, equal, ge, bits, ret = 0x20, 0x15, 0x35, 0x45, 0x06
    deny = _ERRNO | errno.EPERM
    code = [(load, 0, 0, 4), (equal, 1, 0, arch), (ret, 0, 0, _KILL),
            (load, 0, 0, 0), (ge, 0, 1, 0x40000000), (ret, 0, 0, _KILL)]

    def return_for(name: str, result: int) -> None:
        if (number := numbers[name]) >= 0:
            code.extend(((equal, 0, 1, number), (ret, 0, 0, result)))

    def conditional(name: str, offset: int, body: list[tuple[int, int, int, int]]) -> None:
        number = numbers[name]
        if number < 0:
            raise RuntimeError(f"required syscall resolution unavailable: {name}")
        code.extend(((equal, 0, len(body) + 1, number), (load, 0, 0, offset), *body))

    for name in _ALLOWED:
        return_for(name, _ALLOW)
    for name in _MODE_CALLS:
        return_for(name, _NOTIFY)
    return_for("clone3", _ERRNO | errno.ENOSYS)  # libc may retry with filtered clone.
    # No namespaces, alternate parent or detached process group. The low word
    # contains all currently defined clone flags for the legacy native call.
    clone_flags = 0x00000100 | 0x00000200 | 0x00000400 | 0x00000800
    clone_flags |= 0x00004000 | 0x00010000 | 0x00040000 | 0x00080000 | 0x00100000
    clone_flags |= 0x00200000 | 0x01000000 | 0xFF
    conditional("clone", 16, [(bits, 0, 1, 0xFFFFFFFF ^ clone_flags),
                              (ret, 0, 0, deny), (ret, 0, 0, _ALLOW)])
    conditional("socketpair", 16, [(equal, 0, 1, socket.AF_UNIX),
                                   (ret, 0, 0, _ALLOW), (ret, 0, 0, deny)])
    conditional("ioctl", 24, [(equal, 1, 0, 0x5401), (equal, 0, 1, 0x5413),
                             (ret, 0, 0, _ALLOW), (ret, 0, 0, deny)])
    commands = (fcntl.F_DUPFD, fcntl.F_DUPFD_CLOEXEC, fcntl.F_GETFD, fcntl.F_SETFD,
                fcntl.F_GETFL, fcntl.F_SETFL)
    conditional("fcntl", 24, [(equal, len(commands) - index, 0, command)
                              for index, command in enumerate(commands)] +
                [(ret, 0, 0, deny), (ret, 0, 0, _ALLOW)])
    conditional("prctl", 16, [(equal, 3, 0, 15), (equal, 2, 0, 16), (equal, 1, 0, 39),
                             (equal, 0, 1, 3), (ret, 0, 0, _ALLOW), (ret, 0, 0, deny)])
    conditional("prlimit64", 16, [(equal, 0, 1, 0), (ret, 0, 0, _ALLOW), (ret, 0, 0, deny)])
    code.append((ret, 0, 0, deny))
    program = (_Instruction * len(code))(*(_Instruction(*instruction) for instruction in code))
    descriptor = _Filter(len(code), program)
    return _checked(_LIBC.syscall(syscall, 1, 8, C.byref(descriptor)), "seccomp NEW_LISTENER")


class _SeccompData(C.Structure):
    _fields_ = [("nr", C.c_int32), ("arch", C.c_uint32), ("ip", C.c_uint64),
                ("args", C.c_uint64 * 6)]


class ModeNotification(C.Structure):
    _fields_ = [("id", C.c_uint64), ("pid", C.c_uint32), ("flags", C.c_uint32),
                ("data", _SeccompData)]

    def path_mode(self, numbers: dict[str, int]) -> tuple[int, int]:
        if self.flags or self.data.arch != _NATIVE[platform.machine()][0]:
            raise ValueError("unexpected notification ABI")
        args = self.data.args
        if self.data.nr == numbers["chmod"]:
            return args[0], args[1]
        if self.data.nr not in (numbers["fchmodat"], numbers["fchmodat2"]):
            raise ValueError("unexpected mode syscall")
        if C.c_int32(args[0]).value != _AT_FDCWD:
            raise ValueError("unexpected mode dirfd")
        if self.data.nr == numbers["fchmodat2"] and args[3] != 0:
            raise ValueError("unexpected mode flags")
        return args[1], args[2]


class _Response(C.Structure):
    _fields_ = [("id", C.c_uint64), ("value", C.c_int64), ("error", C.c_int32),
                ("flags", C.c_uint32)]


def _notification_ioctl(number: int, size: int, direction: int) -> int:
    return direction << 30 | size << 16 | ord("!") << 8 | number


def receive_mode(listener: int) -> ModeNotification:
    note = ModeNotification()
    # Use the libc call directly so a signal interruption returns to the lease
    # and cancellation loop rather than Python restarting the ioctl.
    request = _notification_ioctl(0, C.sizeof(note), 3)
    _checked(_LIBC.ioctl(listener, C.c_ulong(request), C.byref(note)), "seccomp notification receive")
    return note


def validate_notification(listener: int, note: ModeNotification) -> None:
    fcntl.ioctl(listener, _notification_ioctl(2, 8, 1), C.c_uint64(note.id))


def reply_mode(listener: int, note: ModeNotification, error: int) -> None:
    response = _Response(note.id, 0, -error, 0)
    fcntl.ioctl(listener, _notification_ioctl(1, C.sizeof(response), 3), response)


class _IOVector(C.Structure):
    _fields_ = [("base", C.c_void_p), ("length", C.c_size_t)]


def read_path_once(tid: int, pointer: int) -> bytes:
    buffer = C.create_string_buffer(4096)
    local = _IOVector(C.addressof(buffer), len(buffer))
    remote = _IOVector(pointer, len(buffer))
    count = _checked(_LIBC.process_vm_readv(tid, C.byref(local), 1, C.byref(remote), 1, 0),
                     "process_vm_readv path-mode argument")
    end = buffer.raw.find(b"\0", 0, count)
    if end < 1:
        raise ValueError("empty or incomplete path-mode argument")
    return buffer.raw[:end]
