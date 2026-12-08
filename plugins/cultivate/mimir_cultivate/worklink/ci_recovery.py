"""Durable same-attempt CI holds, resumed by the scheduled Worklink reaper.

The checkpoint binds ownership and the pushed head, never a CI conclusion.
Recovery is deliberately passive until live checks are green or truly failing:
it cannot reset a spent rerun allowance.
"""

from __future__ import annotations

import asyncio
from dataclasses import fields, replace
from datetime import UTC, datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import subprocess
from typing import TYPE_CHECKING, Callable

from mimir._atomic import atomic_write_json
from .claims import ChainlinkClaims, ClaimRecord, _claim_is_newer, claim_records_from_comments
from .evidence import CommandResult, TestCounts, TestResult, WorklinkEvidence, validate_evidence
from .run_state import WorklinkRunState
from .safe_git import ControllerGitPublication, SafeGitError

if TYPE_CHECKING:
    from .orchestrator import WorklinkRunResult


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
    values["acceptance_criteria"] = tuple(values.get("acceptance_criteria", ()))
    return WorklinkEvidence(**values)


def _restore_legacy_ci_hold(data: dict, evidence: WorklinkEvidence) -> WorklinkEvidence:
    # Pre-completion CI holds were written after publication validation. Only
    # these recovery paths may default a missing key, never an explicit value.
    if "builder_complete" not in data:
        return replace(evidence, builder_complete=True)
    return evidence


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
    evidence = _restore_legacy_ci_hold(data["evidence"], evidence)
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
        data = json.loads(path.read_text(encoding="utf-8"))
        evidence = _evidence(data)
        match = _PR.fullmatch(evidence.pr_url or "")
        if (evidence.issue != issue_id or evidence.attempt != claim.attempt
                or evidence.status != "ci_runner_starved" or evidence.gate_mode != "ci"
                or not evidence.head_sha or match is None):
            raise ValueError("legacy starvation evidence identity unavailable")
        evidence = _restore_legacy_ci_hold(data, evidence)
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


def _merged_head_contains_publication(
    runner: Callable[..., subprocess.CompletedProcess[str]], evidence: WorklinkEvidence,
    repo: Path, head: str,
) -> bool:
    """Fetch immutable PR-branch commits, not the squash/rebase merge commit."""
    from .ci_gate import _PR, _SHA

    if not isinstance(head, str) or _SHA.fullmatch(head) is None:
        return False
    match = _PR.fullmatch(evidence.pr_url or "")
    if match is None:
        return False
    recovery = f"mimir worklink reconcile-ci-checkpoint {evidence.issue}"
    unavailable = (
        "merged CI PR ancestry unavailable; operator action required: "
        f"restore repository access before `{recovery}`"
    )
    git = ["git", "-C", str(repo)]
    try:
        fetched = runner([
            *git, "fetch", "--no-tags", "--", f"https://github.com/{match[1]}.git",
            evidence.head_sha, head,
        ], timeout=120)
        if fetched.returncode != 0:
            raise RuntimeError(unavailable)
        ancestry = runner([
            *git, "merge-base", "--is-ancestor", evidence.head_sha, head,
        ], timeout=30)
    except (OSError, subprocess.SubprocessError) as exc:
        raise RuntimeError(unavailable) from exc
    if ancestry.returncode not in {0, 1}:
        raise RuntimeError(unavailable)
    return ancestry.returncode == 0


def merged_checkpoint_commit(
    runner: Callable[..., subprocess.CompletedProcess[str]], evidence: WorklinkEvidence,
    repo: Path,
) -> str | None:
    """Read terminal PR identity without weakening the open-PR CI guards.

    Equality is the fast path; remediation/base-merge descendants must contain
    the authorized publication in the PR branch's history, even for squash merges.
    """
    from .ci_gate import _json, _SHA

    recovery = f"mimir worklink reconcile-ci-checkpoint {evidence.issue}"
    data = _json(runner, ["gh", "pr", "view", evidence.pr_url, "--json",
                         "headRefOid,state,mergeCommit"])
    if not isinstance(data, dict) or data.get("state") not in {"OPEN", "CLOSED", "MERGED"}:
        raise RuntimeError(f"CI PR state is unavailable; operator action required: verify live PR state before `{recovery}`")
    if data["state"] == "OPEN":
        return None
    if data["state"] == "CLOSED":
        raise RuntimeError(
            f"CI PR is closed unmerged; operator action required: reopen the authorized PR, then run `{recovery}`"
        )
    if data.get("headRefOid") != evidence.head_sha and not _merged_head_contains_publication(
        runner, evidence, repo, data.get("headRefOid"),
    ):
        raise RuntimeError(
            f"merged CI PR head mismatch: authorized {evidence.head_sha}, "
            f"observed {data.get('headRefOid')}; operator action required: "
            f"restore exact publication ownership before `{recovery}`"
        )
    merge = data.get("mergeCommit")
    sha = merge.get("oid") if isinstance(merge, dict) else None
    if not isinstance(sha, str) or _SHA.fullmatch(sha) is None:
        raise RuntimeError(
            f"merged CI PR merge commit is unavailable; operator action required: verify the merge before `{recovery}`"
        )
    return sha


def _log_refusal(home: Path, path: Path, reason: str) -> None:
    """Persist suppression across reaper processes; changed evidence logs anew."""
    from .orchestrator import _log_event

    marker = home / "state/worklink/ci-resume-refusals" / path.name
    now = datetime.now(UTC)
    try:
        identity = hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        identity = "unreadable"
    try:
        previous = json.loads(marker.read_text(encoding="utf-8"))
        if (previous["checkpoint"] == identity and previous["reason"] == reason
                and now - datetime.fromisoformat(previous["logged_at"]) < timedelta(days=1)):
            return
    except (OSError, ValueError, KeyError, TypeError):
        pass
    _log_event("worklink_ci_resume_refused", checkpoint=path.name, reason=reason)
    try:
        marker.parent.mkdir(parents=True, exist_ok=True)
        atomic_write_json(marker, {"checkpoint": identity, "reason": reason, "logged_at": now.isoformat()})
    except OSError:
        pass  # Suppression is best-effort; never abort recovery of other leaves.


async def reconcile_checkpoint(home: Path, issue_id: int) -> WorklinkRunResult:
    """Shared operator/reaper entrypoint: always re-read live authority and PR."""
    from .orchestrator import WorklinkRunner, WorklinkRunResult, _log_event
    from .ci_gate import _TransientForgeReadError, _CIStateChanged

    path = checkpoint_path(home, issue_id)
    try:
        from .run_state import load_run_state, process_is_alive
        retained = load_run_state(home, issue_id)
        if (retained is not None and retained.handle_substrate == "controller"
                and retained.phase == "ci_wait" and retained.ci_deadline_at is not None):
            if process_is_alive(retained):
                return WorklinkRunResult(issue_id, retained.attempt, "ci_waiting",
                    reason="CI controller still owns the wait")
            return await WorklinkRunner(home=home, repo=Path(retained.repo)).reattach(
                issue_id, autonomous=True,
            )
        state, claim, _ = load_checkpoint(path)
        result = await WorklinkRunner(home=home, repo=Path(state.repo), agent_id=claim.agent_id).resume_starved_ci(
            state.issue_id,
        )
    except (_TransientForgeReadError, _CIStateChanged) as exc:
        reason = f"{exc}; next reaper tick retries live CI"
        _log_event("worklink_ci_resume_wait", checkpoint=path.name, reason=reason)
        return WorklinkRunResult(issue_id, None, "ci_waiting", reason=reason)
    except (OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
        result = WorklinkRunResult(issue_id, None, "refused", reason=str(exc))
    if result.status == "refused":
        if path.exists():
            _log_refusal(home, path, result.reason or "CI continuation refused")
        return result
    try:
        (home / "state/worklink/ci-resume-refusals" / path.name).unlink(missing_ok=True)
    except OSError:
        pass
    _log_event("worklink_ci_resume", issue_id=issue_id, attempt=result.attempt,
               status=result.status, reason=result.reason)
    return result


async def resume_for_home(home: Path) -> None:
    from .run_state import list_run_states

    issue_ids = set()
    for state in list_run_states(home):
        if (state.handle_substrate == "controller" and state.phase == "ci_wait"
                and state.ci_deadline_at is not None):
            issue_ids.add(state.issue_id)
    for path in sorted((home / "state" / "worklink" / "ci-starved").glob("*.json")):
        try:
            issue_id = int(path.stem)
            if issue_id < 1 or str(issue_id) != path.stem:
                raise ValueError("noncanonical issue id")
        except ValueError:
            _log_refusal(home, path, "CI checkpoint filename is not a canonical positive issue id")
            continue
        issue_ids.add(issue_id)
    # An in-flight resume can observe CI for hours. Admit every retained waiter
    # on this tick, not only the first leaf whose CI happens to finish.
    await asyncio.gather(*(reconcile_checkpoint(home, issue_id) for issue_id in sorted(issue_ids)))
