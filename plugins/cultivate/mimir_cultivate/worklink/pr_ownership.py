"""Keep PR remediation out of a leaf controller's publication lifecycle."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re

from mimir.github_identity import same_github_pr_url
from .publication_release import publication_is_released
from .run_state import WorklinkRunState, runs_dir


def remediation_ownership_refusal(repository: str, pull_request: int) -> str | None:
    """Read live run pointers joined to their exact attempt's publication evidence.

    Evidence alone is historical, and ``status=completed`` is written *before*
    the CI gate. Neither that status, PID liveness, nor the PR author releases
    ownership. The controller clears its run pointer when it finishes (including
    a block); an explicit operator publication release also permits remediation.

    Do not compare the event's head to the evidence head: repair can advance it,
    and a foreign push must not cause remediation to mask the gate's detection.
    """
    home_value = os.environ.get("MIMIR_HOME", "").strip()
    if not home_value:
        return None  # No configured Worklink state in this runtime.
    home = Path(home_value)
    target = f"https://github.com/{repository}/pull/{pull_request}"
    try:
        from .ci_recovery import load_checkpoint
        for path in (home / "state" / "worklink" / "ci-starved").glob("*.json"):
            _, claim, evidence = load_checkpoint(path)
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
