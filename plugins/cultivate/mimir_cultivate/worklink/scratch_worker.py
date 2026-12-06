"""Executor-owned scratch leaves, never reachable through the agent home."""

from __future__ import annotations

import os
from pathlib import Path
import stat
import uuid

from mimir._rmtree import rmtree_missing_ok
from .identities import get_identities

SCRATCH_ROOT = Path("/var/lib/mimir-worklink/scratch")


def scratch_path(identifier: str) -> Path:
    if not isinstance(identifier, str) or str(uuid.UUID(identifier)) != identifier:
        raise ValueError("invalid scratch identity")
    root = SCRATCH_ROOT
    homes = [Path("/home/mimir")]
    homes.extend(Path(value) for name in ("MIMIR_HOME", "HOME")
                 if (value := os.environ.get(name)))
    if (root.resolve() != root
            or any(root.is_relative_to(home.resolve()) for home in homes)):
        raise RuntimeError("scratch must be outside the agent home without aliases")
    return root / identifier


def open_scratch(path: Path) -> int:
    """Only root creates leaves; worklink cannot replace their parent entries."""
    if path != scratch_path(path.name):
        raise RuntimeError("invalid scratch path")
    SCRATCH_ROOT.mkdir(mode=0o711, exist_ok=True)
    parent = os.open(SCRATCH_ROOT, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        metadata = os.fstat(parent)
        if metadata.st_uid != 0 or stat.S_IMODE(metadata.st_mode) != 0o711:
            raise RuntimeError("scratch parent must be root-owned mode 0711")
        try:
            os.mkdir(path.name, 0o700, dir_fd=parent)
        except FileExistsError:
            pass
        else:
            os.chown(path.name, get_identities().worklink_uid,
                     get_identities().worklink_gid, dir_fd=parent, follow_symlinks=False)
        fd = os.open(path.name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
        metadata = os.fstat(fd)
        if (metadata.st_uid != get_identities().worklink_uid
                or stat.S_IMODE(metadata.st_mode) != 0o700):
            os.close(fd)
            raise RuntimeError("scratch leaf must be worklink-owned mode 0700")
        return fd
    finally:
        os.close(parent)


def delete_scratch(path: Path) -> None:
    if path != scratch_path(path.name):
        raise RuntimeError("invalid scratch path")
    # fd-based rmtree does not follow worker-created symlinks.
    rmtree_missing_ok(path)
