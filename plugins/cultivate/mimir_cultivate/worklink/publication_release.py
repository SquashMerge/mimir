"""Operator release records, separate from immutable publication evidence."""

from __future__ import annotations

import json
from pathlib import Path


def publication_release_path(home: Path, evidence_path: Path) -> Path:
    return home / "state" / "worklink" / "publication-releases" / evidence_path.name


def publication_is_released(home: Path, evidence_path: Path, pr_url: object) -> bool:
    """A release only covers the exact attempt file and recorded PR."""
    try:
        payload = json.loads(publication_release_path(home, evidence_path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    return isinstance(payload, dict) and payload.get("pr_url") == pr_url


def activate_publication_release(
    home: Path, evidence_path: Path, record: dict, *, checkpoint: Path | None = None,
) -> None:
    from mimir._atomic import atomic_write_json

    # This is the commitment point: both the poller and reaper honor the marker
    # even if physical removal cannot finish. The caller holds the issue lease.
    atomic_write_json(publication_release_path(home, evidence_path), record)
    if checkpoint is not None:
        try:
            checkpoint.unlink(missing_ok=True)
        except OSError:
            pass  # The next reaper tick can finish removing the retired file.
