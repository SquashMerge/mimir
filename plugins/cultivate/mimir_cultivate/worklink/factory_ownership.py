"""Ownership of an executor-issued factory sandbox.

Mimir creates the private outer checkout. The executor transfers that
checkout before starting the worklink-owned driver, which creates the run
sandbox. Factory control, park/snapshot, recovery and the operator session
helper use the same worker uid.

The old publication reclaim path handed sandbox contents, including .git,
back to mimir. Factory preservation now keeps the sandbox worker-owned and
grants group access for reading; controller Git writes use a separate private
Git directory. Automatic recovery repairs legacy ownership only after the
previous driver is verified retired.
"""
from __future__ import annotations

import ctypes
import os
import stat

from .identities import WorklinkIdentities

_AT_EMPTY_PATH = 0x1000
_AT_SYMLINK_NOFOLLOW = 0x100
_LIBC = ctypes.CDLL(None, use_errno=True)


class FactorySandboxOwnershipError(RuntimeError):
    code = "factory_sandbox_ownership_invalid"

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(
            f"{self.code}: {reason}; stop all writers and have an operator verify "
            "this attempt's sandbox and restore worklink:worklink ownership before retrying"
        )


def _chown_open_entry(fd: int, uid: int, gid: int) -> None:
    # AT_EMPTY_PATH changes the pinned inode (even a symlink), never its target.
    if _LIBC.fchownat(fd, b"", uid, gid, _AT_EMPTY_PATH | _AT_SYMLINK_NOFOLLOW) != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))


def require_git_owner(sandbox_fd: int, uid: int) -> None:
    """The two directory owners Git checks when opening this standalone clone."""
    try:
        git = os.stat(".git", dir_fd=sandbox_fd, follow_symlinks=False)
    except OSError:
        raise FactorySandboxOwnershipError("sandbox .git directory is unavailable") from None
    if not stat.S_ISDIR(git.st_mode):
        raise FactorySandboxOwnershipError("sandbox .git must be a real directory")
    if os.fstat(sandbox_fd).st_uid != uid or git.st_uid != uid:
        raise FactorySandboxOwnershipError("sandbox or .git belongs to a different uid")


def normalize_sandbox(sandbox_fd: int, identities: WorklinkIdentities, *, repair: bool) -> None:
    """Repair only controller-owned inodes in the pinned, quiescent sandbox."""
    root = os.fstat(sandbox_fd)
    uid, gid = identities.worklink_uid, identities.worklink_gid
    # The top-level .git is a real directory; linked worktrees below it may
    # legitimately have .git files, and source files can be symlinks.
    git = os.stat(".git", dir_fd=sandbox_fd, follow_symlinks=False)
    if not stat.S_ISDIR(git.st_mode):
        raise FactorySandboxOwnershipError("sandbox .git must be a real directory")

    def check(info: os.stat_result) -> bool:
        if info.st_dev != root.st_dev or info.st_gid != gid:
            raise FactorySandboxOwnershipError("unexpected filesystem or group in sandbox")
        if info.st_uid not in {uid, identities.mimir_uid}:
            raise FactorySandboxOwnershipError("unexpected owner in sandbox")
        if stat.S_ISDIR(info.st_mode):
            return info.st_uid != uid
        if not (stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode)):
            raise FactorySandboxOwnershipError("special entry in sandbox")
        if info.st_uid != uid and info.st_nlink != 1:
            raise FactorySandboxOwnershipError("foreign-owned hard link in sandbox")
        return info.st_uid != uid

    check(root)
    check(git)
    if not repair:
        require_git_owner(sandbox_fd, uid)
        return

    def transfer(fd: int, *, apply: bool) -> bool:
        foreign = check(os.fstat(fd))
        if foreign and apply:
            _chown_open_entry(fd, uid, gid)
        return foreign

    def walk(fd: int, *, apply: bool) -> bool:
        changed = check(os.fstat(fd))
        for name in os.listdir(fd):
            # Pin the entry without opening devices or following symlinks.
            entry = os.open(name, os.O_PATH | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=fd)
            try:
                info = os.fstat(entry)
                if stat.S_ISDIR(info.st_mode):
                    child = os.open(".", os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC, dir_fd=entry)
                    try:
                        changed = walk(child, apply=apply) or changed
                    finally:
                        os.close(child)
                else:
                    if name == ".git" and not stat.S_ISREG(info.st_mode):
                        raise FactorySandboxOwnershipError("symlink or special .git entry in sandbox")
                    changed = transfer(entry, apply=apply) or changed
            finally:
                os.close(entry)
        return transfer(fd, apply=apply) or changed

    # Preflight the whole tree before the first mutation; recheck each inode
    # on the second walk. A retry only needs to transfer the remaining entries.
    if walk(sandbox_fd, apply=False):
        walk(sandbox_fd, apply=True)
    require_git_owner(sandbox_fd, uid)
