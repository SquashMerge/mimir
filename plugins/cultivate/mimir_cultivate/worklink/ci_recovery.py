"""Durable same-attempt CI holds, resumed by the scheduled Worklink reaper.

The checkpoint binds ownership and the pushed head, never a CI conclusion.
Recovery is deliberately passive until live checks are green or truly failing:
it cannot reset a spent rerun allowance.
"""

from __future__ import annotations

from dataclasses import fields, replace
import json
import os
from pathlib import Path

from mimir._atomic import atomic_write_json
from .claims import ChainlinkClaims, ClaimRecord, _claim_is_newer, claim_records_from_comments
from .evidence import CommandResult, TestCounts, TestResult, WorklinkEvidence, validate_evidence
from .run_state import WorklinkRunState
from .safe_git import ControllerGitPublication, SafeGitError


def checkpoint_path(home: Path, issue_id: int) -> Path:
    return home / "state" / "worklink" / "ci-starved" / f"{issue_id}.json"


def save_checkpoint(
    home: Path, state: WorklinkRunState, claim: ClaimRecord, evidence: WorklinkEvidence,
    *, publication: ControllerGitPublication | None = None,
) -> None:
    from .orchestrator import _evidence_json

    path = checkpoint_path(home, claim.issue_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(path, {
        "version": 1, "state": state.to_json(), "claim": claim.to_comment(),
        "evidence": _evidence_json(evidence),
        "publication": publication.recovery_state() if publication is not None else None,
    })
    if publication is not None:
        publication.preserve_metadata = True


def reattach_publication(home: Path, issue_id: int) -> ControllerGitPublication:
    """Restore only the capture bound to this validated attempt checkpoint."""
    state, _, _ = load_checkpoint(checkpoint_path(home, issue_id))
    data = json.loads(checkpoint_path(home, issue_id).read_text(encoding="utf-8"))
    capture = data.get("publication")
    if not isinstance(capture, dict):
        raise SafeGitError(
            "controller-private publication capture is missing; operator action required: "
            f"run `mimir worklink reconcile-ci-checkpoint {issue_id}` when available (#2325), "
            "or manually restore the original controller-private publication metadata and "
            "its matching CI checkpoint from a trusted backup; never recapture the shared checkout HEAD"
        )
    fd = os.open(state.checkout, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        return ControllerGitPublication.reattach(
            fd, capture, branch=state.branch,
            metadata_root=home / "state" / "worklink" / "publication",
        )
    finally:
        os.close(fd)


def _tests(data: dict | None) -> TestResult | None:
    if data is None:
        return None
    values = dict(data)
    for key in ("initial_run", "rerun", "previous_observation"):
        values[key] = _tests(values.get(key))
    if values.get("counts") is not None:
        values["counts"] = TestCounts(**values["counts"])
    return TestResult(**values)


def _evidence(data: dict) -> WorklinkEvidence:
    values = {field.name: data[field.name] for field in fields(WorklinkEvidence) if field.name in data}
    values["commands"] = [CommandResult(**row) for row in values["commands"]]
    for key in ("tests", "executor_tests"):
        values[key] = _tests(values.get(key))
    return WorklinkEvidence(**values)


def load_checkpoint(path: Path) -> tuple[WorklinkRunState, ClaimRecord, WorklinkEvidence]:
    from .ci_gate import _PR, _SHA

    data = json.loads(path.read_text(encoding="utf-8"))
    if data["version"] != 1:
        raise ValueError("unsupported CI checkpoint")
    state = WorklinkRunState.from_json(data["state"])
    claims = claim_records_from_comments([data["claim"]])
    if len(claims) != 1:
        raise ValueError("CI checkpoint claim unavailable")
    claim = claims[0]
    evidence = _evidence(data["evidence"])
    if (
        path.stem != str(claim.issue_id)
        or type(evidence.issue) is not int or type(evidence.attempt) is not int
        or state.issue_id != claim.issue_id or evidence.issue != claim.issue_id
        or state.attempt != claim.attempt or evidence.attempt != claim.attempt
        or state.checkout != evidence.checkout or state.branch != evidence.branch
        or state.backend != evidence.backend
        or type(evidence.ci_repair_rounds) is not int or evidence.ci_repair_rounds < 0
        or evidence.status not in {"ci_runner_starved", "ci_waiting"} or evidence.gate_mode != "ci"
        or not isinstance(evidence.pr_url, str) or _PR.fullmatch(evidence.pr_url) is None
        or not isinstance(evidence.head_sha, str) or _SHA.fullmatch(evidence.head_sha) is None
    ):
        raise ValueError("CI checkpoint identity mismatch")
    published = replace(evidence, status="completed", failure_reason=None, blocked_reason=None)
    if not validate_evidence(published).review_ready:
        raise ValueError("CI checkpoint lost its validated publication evidence")
    return state, claim, evidence


def adopt_legacy_starved(
    home: Path, *, repo: Path | None = None, claims: ChainlinkClaims | None = None,
) -> None:
    """Adopt deployed starvation evidence for the latest exact claim only."""
    from .autonomy import make_claims
    from .ci_gate import _PR

    repo_raw = repo or os.environ.get("WORKLINK_REPO") or os.environ.get("MIMIR_WORKLINK_REPO")
    if not repo_raw or not (home / "state" / "worklink" / "evidence").is_dir():
        return
    claims = claims or make_claims(home)
    for issue_id in claims._list_issue_ids("worklink:ci-runner-starved"):
        if checkpoint_path(home, issue_id).exists():
            continue
        claim = None
        for candidate in claim_records_from_comments(claims._issue_comments(issue_id, strict=True)):
            if candidate.issue_id == issue_id and (claim is None or _claim_is_newer(candidate, claim)):
                claim = candidate
        if claim is None:
            raise ValueError("legacy starvation claim unavailable")
        path = home / "state" / "worklink" / "evidence" / f"{issue_id}-{claim.attempt}.json"
        evidence = _evidence(json.loads(path.read_text(encoding="utf-8")))
        match = _PR.fullmatch(evidence.pr_url or "")
        if (evidence.issue != issue_id or evidence.attempt != claim.attempt
                or evidence.status != "ci_runner_starved" or evidence.gate_mode != "ci"
                or not evidence.head_sha or match is None):
            raise ValueError("legacy starvation evidence identity unavailable")
        state = WorklinkRunState(
            issue_id=issue_id, attempt=claim.attempt, backend=evidence.backend,
            compute_name="local_subprocess", handle_substrate="controller", handle_identifier="0",
            branch=evidence.branch, base_ref=evidence.base_ref, local_base=evidence.base_ref,
            repo=str(repo_raw), repo_url=f"https://github.com/{match[1]}.git",
            test_command=evidence.tests.cmd if evidence.tests else None,
            started_at=evidence.started_at, checkout=evidence.checkout, phase="ci_wait",
            test_env=evidence.test_env,
        )
        save_checkpoint(home, state, claim, evidence)
        load_checkpoint(checkpoint_path(home, issue_id))


def retained_checkouts(home: Path) -> set[Path]:
    return {
        Path(load_checkpoint(path)[0].checkout).resolve()
        for path in (home / "state" / "worklink" / "ci-starved").glob("*.json")
    }


async def resume_for_home(home: Path) -> None:
    from .orchestrator import WorklinkRunner, _log_event
    from .ci_gate import _TransientForgeReadError, _CIStateChanged

    for path in sorted((home / "state" / "worklink" / "ci-starved").glob("*.json")):
        try:
            state, claim, _ = load_checkpoint(path)
            result = await WorklinkRunner(home=home, repo=Path(state.repo), agent_id=claim.agent_id).resume_starved_ci(
                state.issue_id,
            )
            _log_event("worklink_ci_resume", issue_id=state.issue_id, attempt=claim.attempt,
                       status=result.status, reason=result.reason)
        except (_TransientForgeReadError, _CIStateChanged) as exc:
            _log_event("worklink_ci_resume_wait", checkpoint=path.name,
                       reason=f"{exc}; next reaper tick retries live CI")
        except (OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
            _log_event("worklink_ci_resume_refused", checkpoint=path.name,
                       reason=f"{exc}; operator action required: reconcile the CI checkpoint")
