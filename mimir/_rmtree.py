from __future__ import annotations

import os
import shutil
import stat
from typing import Callable, TypeVar


_T = TypeVar("_T")


def _raise_unless_missing(
    _function: Callable[..., object],
    _path: str,
    exc_info: tuple[type[BaseException], BaseException, object],
) -> None:
    error = exc_info[1]
    if not isinstance(error, FileNotFoundError):
        raise error


def rmtree_missing_ok(
    path: str | os.PathLike[str] | bytes | os.PathLike[bytes],
    *, dir_fd: int | None = None, make_writable: bool = False,
) -> None:
    """Remove a tree while tolerating entries removed concurrently.

    Permission repair is opt-in, restricted to owned entries beneath the given
    directory, and requires descriptor-relative, no-follow filesystem operations.
    The directory's parent is never permission-repaired.
    """
    if make_writable:
        _rmtree_writable(os.fsdecode(path), dir_fd=dir_fd)
        return
    shutil.rmtree(
        path, onerror=_raise_unless_missing,
        **({"dir_fd": dir_fd} if dir_fd is not None else {}),
    )


def _writable_mode(info: os.stat_result) -> int:
    if info.st_uid != os.geteuid():
        raise PermissionError("refusing permission repair of a foreign-owned entry")
    return stat.S_IMODE(info.st_mode) | stat.S_IWUSR | (
        stat.S_IXUSR if stat.S_ISDIR(info.st_mode) else 0
    )


def _repair_entry(parent: int, name: str, *, parent_inside: bool) -> None:
    if parent_inside:
        os.fchmod(parent, _writable_mode(os.fstat(parent)))
    info = os.stat(name, dir_fd=parent, follow_symlinks=False)
    if stat.S_ISLNK(info.st_mode):
        # Unlink needs a writable parent, never a writable symlink target.
        return
    mode = _writable_mode(info)
    try:
        os.chmod(name, mode, dir_fd=parent, follow_symlinks=False)
    except NotImplementedError:
        # No path-based chmod fallback: pin the entry without following links.
        fd = os.open(name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=parent)
        try:
            os.fchmod(fd, _writable_mode(os.fstat(fd)))
        finally:
            os.close(fd)


def _remove_owned_tree(parent: int, name: str, *, parent_inside: bool) -> None:
    def retry(operation: Callable[[], _T]) -> _T:
        try:
            return operation()
        except PermissionError:
            _repair_entry(parent, name, parent_inside=parent_inside)
            return operation()

    try:
        info = retry(lambda: os.stat(name, dir_fd=parent, follow_symlinks=False))
        if stat.S_ISDIR(info.st_mode):
            fd = retry(lambda: os.open(
                name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent,
            ))
            try:
                # A replacement directory must not inherit an earlier entry's
                # authorization, even though O_NOFOLLOW already excludes links.
                if not os.path.samestat(info, os.fstat(fd)):
                    raise OSError("directory changed during removal")
                for child in os.listdir(fd):
                    _remove_owned_tree(fd, child, parent_inside=True)
            finally:
                os.close(fd)
            retry(lambda: os.rmdir(name, dir_fd=parent))
        else:
            retry(lambda: os.unlink(name, dir_fd=parent))
    except FileNotFoundError:
        pass


def _rmtree_writable(path: str, *, dir_fd: int | None) -> None:
    # Walk every parent component without following links. Repair starts only at
    # the root entry; none of these ancestors may have their permissions changed.
    if not shutil.rmtree.avoids_symlink_attacks:
        raise NotImplementedError("permission repair requires fd-safe tree removal")
    parts = path.split(os.sep)
    name = parts.pop()
    if not name or name in {".", ".."} or ".." in parts:
        raise ValueError("permission repair requires a directory entry")
    # Ancestors need search permission, not read permission. In particular the
    # daemon's private state can sit below an execute-only service directory.
    flags = getattr(os, "O_PATH", os.O_RDONLY) | os.O_DIRECTORY | os.O_NOFOLLOW
    parent = os.open(os.sep if os.path.isabs(path) else ".", flags) if (
        dir_fd is None or os.path.isabs(path)
    ) else os.dup(dir_fd)
    try:
        for part in parts:
            if part and part != ".":
                child = os.open(part, flags, dir_fd=parent)
                os.close(parent)
                parent = child
        info = os.stat(name, dir_fd=parent, follow_symlinks=False)
        if not stat.S_ISDIR(info.st_mode):
            raise OSError("permission repair requires a real directory")
        _remove_owned_tree(parent, name, parent_inside=False)
    except FileNotFoundError:
        pass
    finally:
        os.close(parent)
