"""Owned read-only fixtures that remain removable even after a failed test."""
from __future__ import annotations

import errno
import os
import stat
from pathlib import Path

import pytest


@pytest.fixture
def readonly_tree(monkeypatch):
    paths: list[Path] = []

    # Root bypasses DAC on CI. Keep the removal tests discriminating there too,
    # while exercising real kernel permission failures for ordinary worker uids.
    if os.geteuid() == 0:
        for operation in ("unlink", "rmdir"):
            original = getattr(os, operation)

            def remove(path, *, dir_fd=None, _original=original):
                parent = os.path.dirname(path) or "."
                mode = os.stat(parent, dir_fd=dir_fd).st_mode
                if mode & 0o300 != 0o300:
                    raise PermissionError(errno.EACCES, "read-only parent", path)
                return _original(path, dir_fd=dir_fd)

            monkeypatch.setattr(os, operation, remove)

    def make(root):
        root.mkdir(parents=True)
        nested = root / "nested"
        nested.mkdir()
        leaf = nested / "fixture"
        leaf.write_text("read-only fixture")
        paths.extend([root, nested, leaf])
        leaf.chmod(0o444)
        nested.chmod(0o555)
        root.chmod(0o555)
        return root

    yield make

    # Restore from the outside in, without traversing any symlinks. This must
    # work independently of the production repair (including mutation failures).
    for path in paths:
        try:
            info = path.lstat()
            if not stat.S_ISLNK(info.st_mode):
                path.chmod(0o700 if stat.S_ISDIR(info.st_mode) else 0o600)
        except FileNotFoundError:
            pass
