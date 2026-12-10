"""Ownership repair at the controller/executor publication boundary.

No checkout code or Git configuration is executed here. Callers must first
retire builder execution, just as they must before staging its final tree.
"""

from __future__ import annotations

import os
from pathlib import Path
import re
import stat
from typing import Any

from .checkout import _normalize_directory_fd
from .identities import get_identities
from .worker_client import worklink_checkout_root


def reclaim_directory(fd: int, *, factory: bool = False) -> list[str]:
    """Best effort across entries; never follow symlinks or mutate hardlink peers."""
    identities = get_identities()
    fresh = os.open(".", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
    failed: list[str] = []
    try:
        _normalize_directory_fd(
            fresh, identities.worklink_uid if factory else identities.mimir_uid, identities.worklink_gid,
            reclaim_special=True, failed_paths=failed,
        )
        # Keep the root's owner: factory control still authenticates that owner.
        os.fchmod(fresh, 0o2770)
    finally:
        os.close(fresh)
    return failed


def validate_reclaim_checkout(fd: int, request: dict[str, Any]) -> bool:
    """Pin the checkout below its controller boundary and report factory layout."""
    from .worker_exec import _identity_integer, _positive_integer

    issue = _positive_integer(request, "issue")
    attempt = _positive_integer(request, "attempt")
    identity = (_identity_integer(request, "device"), _identity_integer(request, "inode"))
    path = Path(os.readlink(f"/proc/self/fd/{fd}"))
    try:
        relative = path.relative_to(worklink_checkout_root())
    except ValueError:
        raise RuntimeError("publication reclaim is outside the Worklink root") from None
    parts = relative.parts
    if (
        len(parts) not in {2, 3, 5}
        or re.fullmatch(r"[A-Za-z0-9._-]+", parts[0]) is None
        or parts[0] in {".", ".."}
        or parts[1] != f"{issue}-{attempt}"
        or len(parts) >= 3 and parts[2] != "checkout"
        or len(parts) == 5 and (
            parts[3] != ".factory-sandboxes"
            or re.fullmatch(r"[A-Za-z0-9._-]+", parts[4]) is None
            or parts[4] in {".", ".."}
        )
    ):
        raise RuntimeError("publication reclaim checkout shape is invalid")
    identities = get_identities()
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW
    current = os.open("/", flags)
    try:
        boundary = worklink_checkout_root().joinpath(*parts[:2 if len(parts) >= 3 else 1])
        # Only the checkout and factory-internal descendants may be worker
        # writable. Never follow an ancestor symlink, even beneath the boundary.
        for depth, component in enumerate(path.parts[1:], start=1):
            parent = os.fstat(current)
            if depth <= len(boundary.parts):
                if parent.st_uid not in {0, identities.mimir_uid} or (
                    (parent.st_mode & 0o002 or (
                        parent.st_gid == identities.worklink_gid and parent.st_mode & 0o020
                    )) and not parent.st_mode & stat.S_ISVTX
                ):
                    raise RuntimeError("publication reclaim ancestor is worker-writable")
            child = os.open(component, flags, dir_fd=current)
            os.close(current)
            current = child
        observed = os.fstat(current)
        if (observed.st_dev, observed.st_ino) != identity:
            raise RuntimeError("publication reclaim checkout identity changed")
        received = os.fstat(fd)
        if (received.st_dev, received.st_ino) != identity:
            raise RuntimeError("publication reclaim FD identity changed")
        if observed.st_uid not in {identities.mimir_uid, identities.worklink_uid}:
            raise RuntimeError("publication reclaim checkout owner is invalid")
    finally:
        os.close(current)
    return len(parts) >= 3


def reclaim_for_publication(fd: int) -> list[str]:
    """Use the privileged boundary only for worker-issued Worklink checkouts."""
    from .worker_client import WorkerClient

    path = Path(os.readlink(f"/proc/self/fd/{fd}"))
    if not path.is_relative_to(worklink_checkout_root()):
        return []  # Non-worker local/test checkouts have no ownership boundary.
    parts = path.relative_to(worklink_checkout_root()).parts
    if len(parts) < 2 or re.fullmatch(r"[1-9][0-9]*-[1-9][0-9]*", parts[1]) is None:
        raise RuntimeError("invalid publication checkout attempt")
    issue, attempt = map(int, parts[1].split("-"))
    return WorkerClient(None).reclaim_checkout(fd, issue=issue, attempt=attempt)
