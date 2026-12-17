"""Operator release markers, derived from the protected ledger's release records.

A release commits when ``commit_publication_release`` lands in the protected PR
control ledger. That record is the source of truth for every reader; the marker
file kept beside the evidence is a derived convenience that is neither required
nor sufficient for a release, and a retry of the same release rewrites it.
"""

from __future__ import annotations

import json
from pathlib import Path
import re


def publication_release_path(home: Path, evidence_path: Path) -> Path:
    return home / "state" / "worklink" / "publication-releases" / evidence_path.name


def publication_is_released(home: Path, evidence_path: Path, pr_url: object) -> bool:
    """Whether the ledger committed a release of exactly this attempt file's PR.

    A missing marker does not hide a committed release, and a marker alone does
    not release anything. An unreadable ledger reads as unreleased.
    """
    from .pr_ownership import PRControlError, committed_pr_ledger, publication_is_verified_released

    match = re.fullmatch(r"([1-9][0-9]*)-([1-9][0-9]*)\.json", evidence_path.name)
    if match is None or not isinstance(pr_url, str):
        return False
    try:
        ledger = committed_pr_ledger(home)
    except (OSError, PRControlError):
        return False
    return publication_is_verified_released(ledger, int(match[1]), int(match[2]), pr_url)


def activate_publication_release(
    home: Path, evidence_path: Path, record: dict, *, checkpoint: Path | None = None,
) -> None:
    from mimir._atomic import atomic_write_json

    # The ledger record, committed before this runs, is the commitment point;
    # readers honor it whether or not this derived marker is written. The
    # caller holds the issue lease.
    atomic_write_json(publication_release_path(home, evidence_path), record)
    if checkpoint is not None:
        try:
            checkpoint.unlink(missing_ok=True)
        except OSError:
            pass  # The next reaper tick can finish removing the retired file.


def derive_publication_release_marker(home: Path, evidence_path: Path, record: dict) -> str | None:
    """Write the derived marker for a committed release; return a warning instead of raising.

    Idempotent: an identical marker is left alone, so a retry of a completed
    release only writes a marker that is missing or differs.
    """
    path = publication_release_path(home, evidence_path)
    try:
        if json.loads(path.read_text(encoding="utf-8")) == record:
            return None
    except (OSError, ValueError):
        pass
    try:
        activate_publication_release(home, evidence_path, record)
    except OSError as exc:
        return (
            f"release marker {path} was not written ({exc}); the protected ledger already holds "
            "the release, which every reader honors; rerun the same command to write the marker"
        )
    return None
