"""Operator release records, separate from immutable publication evidence."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Callable, TYPE_CHECKING

if TYPE_CHECKING:
    from .claims import ClaimRecord
    from .pr_owner_store import PROwner, PROwnerStore


def publication_release_path(home: Path, evidence_path: Path) -> Path:
    return home / "state" / "worklink" / "publication-releases" / evidence_path.name


def publication_is_released(home: Path, evidence_path: Path, pr_url: object) -> bool:
    """A release only covers the exact attempt file and recorded PR."""
    try:
        payload = json.loads(publication_release_path(home, evidence_path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    if not isinstance(payload, dict) or payload.get("pr_url") != pr_url:
        return False
    if not {"owner_generation", "owner_id", "owner_ref"}.intersection(payload):
        return True

    from .ci_gate import _PR
    from .pr_owner_store import OwnershipRefused, PRKey, PROwner, PROwnerKind, PROwnerStore, PRRef

    try:
        match = _PR.fullmatch(pr_url) if isinstance(pr_url, str) else None
        issue, attempt, generation = payload["issue_id"], payload["attempt"], payload["owner_generation"]
        owner_id = payload["owner_id"]
        identity = json.loads(owner_id)
        if (match is None or any(type(value) is not int or value <= 0 for value in (issue, attempt, generation))
                or evidence_path.name != f"{issue}-{attempt}.json"
                or not isinstance(identity, list) or len(identity) != 4 or identity[:2] != [issue, attempt]):
            return False
        pr = PRKey(match[1], int(match[2]))
        owner = PROwner(PRRef(pr.repo, payload["owner_ref"]), pr, PROwnerKind.WORKLINK, owner_id, generation)
        return PROwnerStore(home).publication_release_confirmed(owner, f"publication-release:{issue}:{attempt}")
    except (KeyError, OSError, TypeError, ValueError, OwnershipRefused):
        return False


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


def activate_owned_publication_release(
    owners: PROwnerStore, owner: PROwner, claim: ClaimRecord, evidence_path: Path, record: dict,
    *, confirm_terminal: Callable[[], bool],
) -> None:
    """Audit-compatible release under the caller's existing issue lease.

    This commits the exact owner's retirement after the audited sidecar.
    Checkpoint cleanup is separate and may only follow confirmed retirement.
    """
    from mimir.github_identity import same_github_pr_url
    from .ci_recovery import verify_parked_pr_owner
    from .control import _write_durable_worklink_json
    from .pr_owner_store import OwnerRecord, OwnershipRefused, PROwnerKind
    from .pr_ownership import worklink_pr_owner_id

    if (owner.pr is None or owner.kind != PROwnerKind.WORKLINK or owner.owner_id != worklink_pr_owner_id(claim)
            or evidence_path != owners.home / "state/worklink/evidence" / f"{claim.issue_id}-{claim.attempt}.json"
            or record.get("issue_id") != claim.issue_id or record.get("attempt") != claim.attempt
            or not same_github_pr_url(
                record.get("pr_url"), f"https://github.com/{owner.pr.repo}/pull/{owner.pr.number}",
            )):
        raise OwnershipRefused("publication release does not match the exact PR claim")

    def verify(current: OwnerRecord) -> bool:
        if current.phase == "parked" and not verify_parked_pr_owner(owners.home, current):
            return False
        if confirm_terminal() is not True:
            return False
        if current.phase == "parked" and not verify_parked_pr_owner(owners.home, current):
            return False
        _write_durable_worklink_json(owners.home, publication_release_path(owners.home, evidence_path), {
            **record, "owner_generation": owner.generation,
            "owner_id": owner.owner_id, "owner_ref": owner.destination.ref,
        })
        return True

    owners.release(owner, proof=f"publication-release:{claim.issue_id}:{claim.attempt}", verify=verify)
