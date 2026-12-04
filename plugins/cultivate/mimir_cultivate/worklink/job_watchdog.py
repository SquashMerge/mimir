"""Bounded edit fingerprint used only while a session's job service is down."""
from __future__ import annotations

import hashlib
import os
from pathlib import Path
import stat

IDLE_WINDOW_MS = 5 * 60 * 1000
IGNORED = {".git", ".venv", "node_modules", "__pycache__", ".pytest_cache",
           ".ruff_cache", ".mypy_cache", ".worklink"}


def edit_fingerprint(checkout: Path, excluded: set[Path]) -> str:
    digest = hashlib.sha256()
    count = 0
    try:
        if not stat.S_ISDIR(checkout.lstat().st_mode):
            return ""
        for root, directories, names in os.walk(checkout, followlinks=False):
            count += 1
            if count > 20000:
                return ""
            directories[:] = sorted(d for d in directories if d not in IGNORED
                                    and Path(root) / d not in excluded)
            for name in sorted(names):
                path = Path(root) / name
                if path in excluded:
                    continue
                count += 1
                if count > 20000:
                    return ""  # Unknown is not evidence of progress.
                info = path.lstat()
                if not stat.S_ISREG(info.st_mode):
                    continue
                digest.update(str(path.relative_to(checkout)).encode("utf-8", "surrogateescape"))
                digest.update(f":{info.st_mtime_ns}:{info.st_size}\n".encode())
    except OSError:
        return ""
    return digest.hexdigest()
