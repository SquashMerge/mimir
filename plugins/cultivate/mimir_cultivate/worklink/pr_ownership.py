"""Keep PR remediation out of a leaf controller's publication lifecycle."""

from __future__ import annotations

from datetime import datetime
import json
import os
from pathlib import Path
import re
from typing import TYPE_CHECKING

from mimir.github_identity import same_github_pr_url
from .pr_owner_store import OwnershipRefused, PRKey, PROwnerStore, PRRef
from .publication_release import publication_is_released
from .run_state import WorklinkRunState, runs_dir

if TYPE_CHECKING:
    from .claims import ClaimRecord


def worklink_pr_owner_id(claim: ClaimRecord) -> str:
    """Stable claim identity, excluding heartbeats and mutable attempt accounting."""
    return json.dumps(
        [claim.issue_id, claim.attempt, claim.agent_id, claim.claimed_at.isoformat()],
        separators=(",", ":"),
    )


def _review_handoff_path(home: Path, repository: str, pull_request: int) -> Path:
    return home / "state/worklink/review-handoffs" / f"{repository.lower().replace('/', '@')}@{pull_request}.json"


def record_review_handoff(home: Path, pr_url: str, head: str, finished_at: str) -> None:
    from mimir._atomic import atomic_write_json
    from .ci_gate import _PR

    match = _PR.fullmatch(pr_url)
    if match is None:
        raise ValueError("invalid CI review handoff PR")
    path = _review_handoff_path(home, match[1], int(match[2]))
    atomic_write_json(path, {"head": head, "finished_at": finished_at})


def review_handoff_at(repository: str, pull_request: int, head: str) -> datetime | None:
    """Rearm a reminder series when Worklink yields this exact PR head."""
    home = os.environ.get("MIMIR_HOME", "").strip()
    if not home:
        return None
    from .ci_gate import _PR

    if not _PR.fullmatch(f"https://github.com/{repository}/pull/{pull_request}"):
        return None
    try:
        payload = json.loads(_review_handoff_path(Path(home), repository, pull_request).read_text(encoding="utf-8"))
        if payload["head"] == head:
            finished_at = datetime.fromisoformat(payload["finished_at"])
            if finished_at.tzinfo is not None:
                return finished_at
    except (OSError, KeyError, TypeError, ValueError):
        pass
    return None


def remediation_ownership_refusal(
    repository: str, pull_request: int, *, owners: PROwnerStore | None = None, head_ref: str | None = None,
) -> str | None:
    """Read live run pointers joined to their exact attempt's publication evidence.

    Evidence alone is historical, and ``status=completed`` is written *before*
    the CI gate. Neither that status, PID liveness, nor the PR author releases
    ownership. The controller clears its run pointer and any CI checkpoint when
    it finishes; an explicit operator publication release also permits remediation.

    Do not compare the event's head to the evidence head: repair can advance it,
    and a foreign push must not cause remediation to mask the gate's detection.
    """
    if owners is not None:
        try:
            if head_ref is None:
                raise OwnershipRefused("exact full head ref is required")
            current = owners.find(PRRef(repository, head_ref), PRKey(repository, pull_request))
            if current is not None:
                return "PR or its head ref is already owned; do not start another writer."
        except (OSError, OwnershipRefused, ValueError):
            return "Worklink PR ownership could not be verified; remediation is withheld."
        return None

    home_value = os.environ.get("MIMIR_HOME", "").strip()
    if not home_value:
        return None  # No configured Worklink state in this runtime.
    home = Path(home_value)
    target = f"https://github.com/{repository}/pull/{pull_request}"
    try:
        from .ci_recovery import load_checkpoint
        for path in (home / "state" / "worklink" / "ci-starved").glob("*.json"):
            try:
                _, claim, evidence = load_checkpoint(path)
            except FileNotFoundError:
                continue  # Terminal routing retired the checkpoint during this read.
            if same_github_pr_url(evidence.pr_url, target) and not publication_is_released(
                home, home / "state" / "worklink" / "evidence" / f"{claim.issue_id}-{claim.attempt}.json",
                evidence.pr_url,
            ):
                return "Worklink owns this PR's parked CI continuation; next reaper tick rechecks live CI."
        try:
            paths = sorted(path for path in runs_dir(home).iterdir() if path.suffix == ".json")
        except FileNotFoundError:
            return None
        for path in paths:
            try:
                run = WorklinkRunState.from_json(json.loads(path.read_text(encoding="utf-8")))
            except FileNotFoundError:
                continue  # The controller released this run during the read.
            evidence_path = home / "state" / "worklink" / "evidence" / f"{run.issue_id}-{run.attempt}.json"
            try:
                evidence = json.loads(evidence_path.read_text(encoding="utf-8"))
            except FileNotFoundError:
                continue  # This attempt has not published yet.
            if not isinstance(evidence, dict):
                raise ValueError("invalid publication evidence")
            if evidence.get("pr_url") is None:
                continue
            if (evidence.get("issue") != run.issue_id or evidence.get("attempt") != run.attempt
                    or evidence.get("branch") != run.branch):
                raise ValueError("publication evidence does not match run")
            if not same_github_pr_url(evidence["pr_url"], target):
                continue
            head = evidence.get("head_sha")
            if not isinstance(head, str) or re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", head) is None:
                raise ValueError("publication head is unavailable")
            if publication_is_released(home, evidence_path, evidence["pr_url"]):
                continue
            return (
                f"Worklink owns this PR (issue {run.issue_id}, attempt {run.attempt}, "
                f"published head {head[:12]}). Remediation is dropped while the run "
                "is active, including CI and repair rounds. Base drift belongs to "
                "Worklink or CI/the merge queue; do not rebase, merge, commit or push."
            )
    except (OSError, KeyError, TypeError, ValueError):
        # Corrupt/unreadable state is not evidence that the PR has been released.
        return "Worklink PR ownership could not be verified; remediation is withheld."
    return None
