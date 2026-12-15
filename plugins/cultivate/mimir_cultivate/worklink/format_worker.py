"""Fail-closed Linux boundary for formatter execution in a controller PR lease."""

from __future__ import annotations

import ctypes
from datetime import UTC, datetime
import errno
import json
import os
from pathlib import Path
import re
import stat
from typing import Any

from .browser_environment import PLAYWRIGHT_ENV
from .checkout import _normalize_directory_fd, _preflight_directory_fd
from .identities import get_identities


# Landlock cannot grant REMOVE_DIR to future children without also allowing
# removal of .git at the lease root. Seed these build-output anchors before
# restriction instead; their contents (but not the anchors) are fully mutable.
_PROJECT_BUILD_DIRECTORIES = ("target", "node_modules")


def _live_checkout_exclusions(checkout_fd: int) -> tuple[str, ...]:
    """Keep build outputs worker-owned, but never exempt a path alias."""
    for name in _PROJECT_BUILD_DIRECTORIES:
        try:
            fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=checkout_fd)
        except FileNotFoundError:
            continue
        else:
            try:
                # Repair rc24's private anchors without reclaiming their owner
                # or touching any build contents. The descriptor pins a real
                # directory, never a repository-supplied symlink.
                observed = os.fstat(fd)
                if observed.st_gid != get_identities().worklink_gid:
                    os.fchown(fd, -1, get_identities().worklink_gid)
                _set_project_directory_mode(fd)
            finally:
                os.close(fd)
    return (".git", *_PROJECT_BUILD_DIRECTORIES)


def _set_project_directory_mode(fd: int) -> None:
    mode = stat.S_IMODE(os.fstat(fd).st_mode)
    if mode & 0o002:
        raise RuntimeError("project build directory is world-writable")
    if mode != 0o2770:
        os.fchmod(fd, 0o2770)


def _prepare_project_directories(checkout_fd: int, home: Path) -> None:
    # HOME is fresh, executor-owned and retired with the entire process tree.
    # Never follow a repository-supplied path when preparing writable anchors.
    (home / "tmp").mkdir(mode=0o700)
    for name in _PROJECT_BUILD_DIRECTORIES:
        try:
            os.mkdir(name, mode=0o2770, dir_fd=checkout_fd)
        except FileExistsError:
            pass
        fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=checkout_fd)
        try:
            # fchmod also defeats an inherited restrictive umask. The setgid
            # lease root supplies worklink's group; children inherit it here.
            _set_project_directory_mode(fd)
        finally:
            os.close(fd)


def _prepare_readonly_git(fd: int) -> None:
    """Expose controller Git objects/stages, never writable metadata or aliases."""
    for name in os.listdir(fd):
        child = os.open(name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=fd)
        try:
            observed = os.fstat(child)
            if (observed.st_uid != get_identities().mimir_uid
                    or not (stat.S_ISREG(observed.st_mode) or stat.S_ISDIR(observed.st_mode))):
                raise RuntimeError("shell Git metadata is not controller-owned and read-only")
            if stat.S_ISDIR(observed.st_mode):
                _prepare_readonly_git(child)
                os.fchmod(child, 0o755)
            elif name != "mimir-pr-checkout-lease.json":
                os.fchmod(child, (stat.S_IMODE(observed.st_mode) | 0o444) & ~0o022)
        finally:
            os.close(child)


def validate_format_checkout(fd: int, request: dict[str, Any]) -> Path:
    """Only the controller's configured PR root, never arbitrary received FDs."""
    raw_root = os.environ.get("MIMIR_PR_CHECKOUT_LEASE_ROOT", "")
    if not raw_root or not Path(raw_root).is_absolute():
        raise RuntimeError("formatter PR lease root is not configured")
    root = Path(raw_root).resolve(strict=True)
    path = Path(os.readlink(f"/proc/self/fd/{fd}"))
    observed = os.fstat(fd)
    if (
        not stat.S_ISDIR(observed.st_mode)
        or (observed.st_dev, observed.st_ino) != (request["device"], request["inode"])
        or observed.st_uid != get_identities().mimir_uid
        or path.parent != root
        or re.fullmatch(r"[0-9a-f]{16}-[0-9a-f]{32}", path.name) is None
        or request["attempt"] != 1
        or type(request["issue"]) is not int or request["issue"] < 1
    ):
        raise RuntimeError("formatter checkout is not the exact PR lease")
    git_fd = os.open(".git", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
    try:
        git_stat = os.fstat(git_fd)
        if git_stat.st_uid != get_identities().mimir_uid or git_stat.st_mode & 0o022:
            raise RuntimeError("formatter Git directory is not controller-owned")
        metadata_fd = os.open("mimir-pr-checkout-lease.json", os.O_RDONLY | os.O_NOFOLLOW, dir_fd=git_fd)
        with os.fdopen(metadata_fd, "rb") as stream:
            metadata = os.fstat(stream.fileno())
            if (not stat.S_ISREG(metadata.st_mode) or metadata.st_size > 65536
                    or metadata.st_uid != get_identities().mimir_uid or metadata.st_mode & 0o022):
                raise RuntimeError("formatter lease metadata is not controller-owned")
            record = json.load(stream)
        # The controller-owned record binds this directory by its exact path.
        # Scope/recovery IDs rotate on resume and rebind; its name stays fixed.
        if (
            record["path"] != str(path) or record["lease_root"] != str(root)
            or record["pr_number"] != request["issue"]
        ):
            raise RuntimeError("formatter lease identity is mismatched")
        expires_at = datetime.fromisoformat(record["expires_at"])
        if expires_at <= datetime.now(UTC):
            raise RuntimeError(f"formatter lease expired at {expires_at.isoformat()}")
        # Shells may inspect objects/index stages, but Git remains controller-owned
        # and non-writable. Formatters retain the stricter no-read boundary.
        if request.get("op") == "launch_repo_exec":
            _prepare_readonly_git(git_fd)
        os.fchmod(git_fd, 0o755 if request.get("op") == "launch_repo_exec" else 0o700)
    finally:
        os.close(git_fd)
    _preflight_directory_fd(fd)
    # Do not undo the previous run's worker ownership: group write permits
    # truncation, but mode-setting copies (fs::copy/shutil.copy) require ownership.
    _normalize_directory_fd(
        fd, get_identities().mimir_uid, get_identities().worklink_gid,
        excluded=_live_checkout_exclusions(fd),
    )
    os.fchown(fd, get_identities().mimir_uid, get_identities().worklink_gid)
    os.fchmod(fd, 0o2770)
    return root


def reclaim_format_checkout(fd: int, mode: int) -> None:
    """Reclaim source replacements, leaving rebuildable anchors worker-owned."""
    # Reopen the pinned directory, not its pathname: fd-addressed listings on
    # shared/FUSE filesystems can retain the pre-launch directory entry cache.
    fresh = os.open(".", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
    try:
        git_fd = os.open(".git", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fresh)
        try:
            os.fchmod(git_fd, 0o700)
        finally:
            os.close(git_fd)
        _normalize_directory_fd(
            fresh, get_identities().mimir_uid, get_identities().worklink_gid,
            excluded=_live_checkout_exclusions(fresh),
            reclaim_special=True,
        )
        os.fchown(fresh, get_identities().mimir_uid, get_identities().worklink_gid)
        os.fchmod(fresh, stat.S_IMODE(mode))
    finally:
        os.close(fresh)


def prepare_review_exec_checkout(fd: int) -> None:
    """Transfer only an executor-validated disposable snapshot, never its Git."""
    identities = get_identities()
    _preflight_directory_fd(fd)
    git_fd = os.open(".git", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
    try:
        _prepare_readonly_git(git_fd)
        os.fchmod(git_fd, 0o755)
    finally:
        os.close(git_fd)
    _normalize_directory_fd(fd, identities.worklink_uid, identities.worklink_gid, excluded=(".git",))
    os.fchown(fd, identities.worklink_uid, identities.worklink_gid)
    os.fchmod(fd, 0o2770)
    # Commands may resolve cwd absolutely (uv, Git, compilers). Permit traversal,
    # never listing or writing, through this copy's controller-owned parents.
    # Review calls use unique scope directories so another snapshot cannot reset
    # these modes while this worker is running.
    boundary = os.open("..", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
    try:
        scope = os.open("..", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=boundary)
        try:
            os.fchown(scope, identities.mimir_uid, identities.worklink_gid)
            os.fchmod(scope, 0o710)
        finally:
            os.close(scope)
        os.fchmod(boundary, 0o710)
    finally:
        os.close(boundary)


def restrict_formatter(checkout_fd: int, home: Path, environment: dict[str, str]) -> None:
    """Applied after uid drop, before any repository-controlled code executes.

    Landlock ABI 3+ confines writes to worktree entries, fresh HOME, and the
    configured shared heavy-lock directory. The checkout root cannot remove or
    rename directories, so no rule can replace the protected .git directory.
    libseccomp denies socket creation (including Unix sockets and socketpair),
    inherited across exec/fork. Missing kernel/library support refuses execution.
    """
    _restrict_live_checkout(checkout_fd, home, environment, project=False)


def restrict_pr_execution(checkout_fd: int, home: Path, environment: dict[str, str]) -> None:
    """Keep Git protection, with network, caches and declared build outputs.

    New top-level outputs are supported via the fixed anchors declared above.
    Arbitrary new root directories still cannot remove nested directories; use
    an existing directory or a declared anchor for build scratch space.
    """
    _restrict_live_checkout(checkout_fd, home, environment, project=True)


def _open_null_device() -> int:
    """Pin the exact null device; the caller owns the validated descriptor."""
    fd = os.open("/dev/null", os.O_PATH | os.O_NOFOLLOW)
    try:
        observed = os.fstat(fd)
        if (
            not stat.S_ISCHR(observed.st_mode)
            or (os.major(observed.st_rdev), os.minor(observed.st_rdev)) != (1, 3)
        ):
            raise RuntimeError("project sandbox requires /dev/null character device 1:3")
    except BaseException:
        os.close(fd)
        raise
    return fd


def _restrict_live_checkout(
    checkout_fd: int, home: Path, environment: dict[str, str], *, project: bool,
) -> None:
    libc = ctypes.CDLL(None, use_errno=True)
    abi = libc.syscall(444, 0, 0, 1)  # landlock_create_ruleset(VERSION)
    if abi < 3:
        raise RuntimeError("formatter requires Landlock ABI 3 or newer")
    handled = sum(1 << bit for bit in (1, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14))
    ruleset_attr = ctypes.c_uint64(handled)
    ruleset = libc.syscall(444, ctypes.byref(ruleset_attr), ctypes.sizeof(ruleset_attr), 0)
    if ruleset < 0:
        raise OSError(ctypes.get_errno(), "formatter Landlock ruleset unavailable")

    class PathBeneath(ctypes.Structure):
        _pack_ = 1
        _fields_ = [("allowed_access", ctypes.c_uint64), ("parent_fd", ctypes.c_int32)]

    def allow(fd: int, access: int) -> None:
        rule = PathBeneath(access, fd)
        if libc.syscall(445, ruleset, 1, ctypes.byref(rule), 0) != 0:
            raise OSError(ctypes.get_errno(), "formatter Landlock rule refused")

    def allow_path(path: Path, access: int) -> None:
        fd = os.open(path, os.O_PATH | os.O_NOFOLLOW)
        try:
            allow(fd, access)
        finally:
            os.close(fd)

    try:
        if project:
            _prepare_project_directories(checkout_fd, home)
            # Git opens /dev/null read-write; shells also truncate it during
            # redirection. Reads are unhandled (already allowed). Grant only
            # file rights on the validated inode, never rights beneath /dev.
            null_fd = _open_null_device()
            try:
                allow(null_fd, (1 << 1) | (1 << 14))  # WRITE_FILE, TRUNCATE
            finally:
                os.close(null_fd)
        # File writes/atomic replacement and creation at the checkout root.
        # REMOVE_DIR is intentionally absent; .git stays controller-owned and
        # non-writable to the worker, even when shells may read Git stages.
        allow(checkout_fd, sum(1 << bit for bit in (1, 5, 7, 8, 12, 13, 14)))
        names = os.listdir(checkout_fd)
        if project:
            # FD-addressed listings on shared/FUSE filesystems may retain the
            # pre-creation entry cache. Always grant the pinned anchors directly.
            names = sorted(set(names).union(_PROJECT_BUILD_DIRECTORIES))
        for name in names:
            if name == ".git":
                continue
            fd = os.open(name, os.O_PATH | os.O_NOFOLLOW, dir_fd=checkout_fd)
            try:
                mode = os.fstat(fd).st_mode
                if stat.S_ISDIR(mode):
                    allow(fd, handled)
                elif stat.S_ISREG(mode):
                    allow(fd, (1 << 1) | (1 << 14))  # WRITE_FILE, TRUNCATE
            finally:
                os.close(fd)
        allow_path(home, handled)
        if project:
            # Only operator-validated caches are writable. Rustup's provisioned
            # settings and toolchains need only read/execute, which this ruleset
            # does not restrict.
            from .backends.opencode import validate_test_env

            writable = {key: environment[key] for key in (
                "CARGO_HOME", "SCCACHE_DIR", "UV_PYTHON_INSTALL_DIR",
                PLAYWRIGHT_ENV,
            ) if key in environment}
            validate_test_env(writable)
            for path in writable.values():
                allow_path(Path(path), handled)
        lock = environment.get("MIMIR_HEAVY_LOCK_FILE")
        if lock:
            from ..contained_execution import heavy_lock_environment

            heavy_lock_environment(environment)
            allow_path(Path(lock).parent, handled)
        if libc.syscall(446, ruleset, 0) != 0:
            raise OSError(ctypes.get_errno(), "formatter Landlock enforcement refused")
    finally:
        os.close(ruleset)
    if project:
        return
    seccomp = ctypes.CDLL("libseccomp.so.2", use_errno=True)
    seccomp.seccomp_init.argtypes = [ctypes.c_uint32]
    seccomp.seccomp_init.restype = ctypes.c_void_p
    seccomp.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
    seccomp.seccomp_rule_add.argtypes = [ctypes.c_void_p, ctypes.c_uint32, ctypes.c_int, ctypes.c_uint]
    seccomp.seccomp_load.argtypes = [ctypes.c_void_p]
    seccomp.seccomp_release.argtypes = [ctypes.c_void_p]
    context = seccomp.seccomp_init(0x7FFF0000)  # SCMP_ACT_ALLOW
    if not context:
        raise RuntimeError("formatter network filter unavailable")
    try:
        for name in (b"socket", b"socketpair", b"io_uring_setup"):
            number = seccomp.seccomp_syscall_resolve_name(name)
            if number < 0 or seccomp.seccomp_rule_add(context, 0x00050000 | errno.EPERM, number, 0) != 0:
                raise RuntimeError("formatter network filter rule refused")
        if seccomp.seccomp_load(context) != 0:
            raise RuntimeError("formatter network filter enforcement refused")
    finally:
        seccomp.seccomp_release(context)
