"""Durable same-attempt CI holds, resumed by the scheduled Worklink reaper.

The checkpoint binds publication and rerun accounting to the pushed head.
Live checks and reviews decide how the continuation proceeds; recovery cannot
reset a spent rerun allowance.
"""

from __future__ import annotations

import asyncio
from dataclasses import fields, replace
from datetime import UTC, datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
from typing import TYPE_CHECKING, Callable
from urllib.parse import urlsplit

from mimir._atomic import atomic_write_json
from .claims import ChainlinkClaims, ClaimRecord, _claim_is_newer, claim_records_from_comments
from .evidence import CommandResult, TestCounts, TestResult, WorklinkEvidence, validate_evidence
from .pr_owner_store import OwnerRecord, OwnerSeed, OwnershipRefused, PRKey, PROwner, PROwnerStore, PRRef
from .pr_ownership import worklink_pr_owner_id
from .run_state import WorklinkRunState, load_run_state, save_run_state
from .safe_git import ControllerGitPublication, SafeGitError

if TYPE_CHECKING:
    from .ci_gate import StarvedReruns
    from .orchestrator import WorklinkRunResult


def checkpoint_path(home: Path, issue_id: int) -> Path:
    return home / "state" / "worklink" / "ci-starved" / f"{issue_id}.json"


def latest_ci_claim(claims: ChainlinkClaims, issue_id: int) -> ClaimRecord | None:
    latest = None
    for candidate in claim_records_from_comments(claims._issue_comments(issue_id, strict=True)):
        if candidate.issue_id == issue_id and (latest is None or _claim_is_newer(candidate, latest)):
            latest = candidate
    return latest


def same_ci_claim(latest: ClaimRecord | None, claim: ClaimRecord) -> bool:
    return latest is not None and (latest.issue_id, latest.attempt, latest.agent_id, latest.claimed_at) == (
        claim.issue_id, claim.attempt, claim.agent_id, claim.claimed_at,
    )


def save_checkpoint(
    home: Path, state: WorklinkRunState, claim: ClaimRecord, evidence: WorklinkEvidence,
    *, publication: ControllerGitPublication | None = None,
    starved_reruns: StarvedReruns | None = None,
) -> None:
    from .orchestrator import _evidence_json

    path = checkpoint_path(home, claim.issue_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(path, {
        "version": 1, "state": state.to_json(), "claim": claim.to_comment(),
        "evidence": _evidence_json(evidence),
        "publication": publication.recovery_state() if publication is not None else None,
        "starved_reruns": _rerun_record(starved_reruns) if starved_reruns is not None else None,
    })
    if publication is not None:
        publication.preserve_metadata = True


def _rerun_record(reruns: StarvedReruns) -> dict:
    return {"counts": reruns.counts, "jobs": sorted(reruns.rerun_jobs)}


def load_starved_reruns(path: Path) -> StarvedReruns | None:
    from .ci_gate import StarvedReruns

    record = json.loads(path.read_text(encoding="utf-8")).get("starved_reruns")
    if record is None:
        return None  # Legacy checkpoints cannot prove an unspent allowance.
    counts, jobs = record["counts"], record["jobs"]
    if (not isinstance(counts, dict) or any(type(n) is not int or n < 0 for n in counts.values())
            or not isinstance(jobs, list) or any(type(job) is not int or job < 1 for job in jobs)):
        raise ValueError("invalid CI checkpoint rerun accounting")
    return StarvedReruns(counts=counts, rerun_jobs=set(jobs))


def save_starved_reruns(path: Path, reruns: StarvedReruns) -> None:
    """Update only accounting, under the same issue lease as CI observation."""
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload["starved_reruns"] = _rerun_record(reruns)
    atomic_write_json(path, payload)


def block_ci_redispatch(claims: ChainlinkClaims, issue_id: int) -> None:
    """Fence new dispatch before releasing a CI continuation."""
    labels = claims._issue_labels(issue_id, strict=True)
    if "worklink:blocked" not in labels:
        claims._run("issue", "label", str(issue_id), "worklink:blocked")
    active = {"worklink:ready", "worklink:in-progress", "worklink:ci-waiting", "worklink:ci-runner-starved"}
    for label in sorted(active & labels):
        claims._run("issue", "unlabel", str(issue_id), label, check=False)
    labels = claims._issue_labels(issue_id, strict=True)
    if "worklink:blocked" not in labels or labels.intersection(active):
        raise RuntimeError("CI continuation labels were not retired")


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


def load_checkpoint(path: Path, *, verify_scope: bool = False) -> tuple[WorklinkRunState, ClaimRecord, WorklinkEvidence]:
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
    if verify_scope and (capture := data.get("publication")) is not None:
        seed = _checkpoint_seed(state, claim, evidence)
        if (not isinstance(capture, dict) or _github_origin(capture.get("push_url")) != seed.destination.repo
                or str(capture.get("repo_slug")).lower() != seed.destination.repo
                or capture.get("branch_ref") != seed.destination.ref or capture.get("branch") != state.branch):
            raise OwnershipRefused("CI checkpoint publication capture conflicts with its repo or ref")
    return state, claim, evidence


def adopt_legacy_starved(
    home: Path, *, repo: Path | None = None, claims: ChainlinkClaims | None = None,
) -> None:
    """Adopt deployed starvation evidence for the latest exact claim only."""
    from .autonomy import make_claims
    from .ci_gate import _PR
    from .factory_state import factory_issue_resource_lock
    from .publication_release import publication_is_released

    repo_raw = repo or os.environ.get("WORKLINK_REPO") or os.environ.get("MIMIR_WORKLINK_REPO")
    if not repo_raw or not (home / "state" / "worklink" / "evidence").is_dir():
        return
    claims = claims or make_claims(home)
    for issue_id in claims._list_issue_ids("worklink:ci-runner-starved"):
        with factory_issue_resource_lock(home, issue_id) as acquired:
            if not acquired or checkpoint_path(home, issue_id).exists():
                continue
            if "worklink:ci-runner-starved" not in claims._issue_labels(issue_id, strict=True):
                continue  # The label list may predate a terminal transition.
            claim = latest_ci_claim(claims, issue_id)
            if claim is None:
                raise ValueError("legacy starvation claim unavailable")
            path = home / "state" / "worklink" / "evidence" / f"{issue_id}-{claim.attempt}.json"
            data = json.loads(path.read_text(encoding="utf-8"))
            evidence = _evidence(data)
            if publication_is_released(home, path, evidence.pr_url):
                continue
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


def _github_origin(url: object) -> str | None:
    if not isinstance(url, str):
        return None
    if url.startswith("git@github.com:"):
        path = url.removeprefix("git@github.com:")
    else:
        try:
            origin = urlsplit(url)
            if (origin.hostname != "github.com" or origin.scheme not in {"http", "https", "ssh"}
                    or origin.query or origin.fragment
                    or (origin.scheme == "ssh" and origin.username != "git")):
                return None
        except ValueError:
            return None
        path = origin.path.removeprefix("/")
    match = re.fullmatch(r"([a-z0-9_.-]+/[a-z0-9_.-]+)/?", path, re.IGNORECASE)
    return match[1].lower().removesuffix(".git") if match else None


def _checkpoint_seed(
    state: WorklinkRunState, claim: ClaimRecord, evidence: WorklinkEvidence,
) -> OwnerSeed:
    from .ci_gate import _PR

    match = _PR.fullmatch(evidence.pr_url or "")
    if (match is None or _github_origin(state.repo_url) != match[1].lower()
            or not state.checkout or not Path(state.checkout).is_absolute()
            or state.handle_substrate != "controller" or state.phase not in {"ci_wait", "ci_slot_wait"}):
        raise OwnershipRefused("CI checkpoint has no exact publication scope")
    pr = PRKey(match[1], int(match[2]))
    destination = PRRef(pr.repo, f"refs/heads/{state.branch}")
    owner_id = worklink_pr_owner_id(claim)
    # Rerun accounting and heartbeats can change without rebinding the checkpoint.
    identity = hashlib.sha256(json.dumps(
        [owner_id, pr.repo, pr.number, destination.ref, evidence.head_sha, state.checkout],
        separators=(",", ":"),
    ).encode()).hexdigest()
    return OwnerSeed(destination, pr, owner_id, checkpoint=identity, checkout=state.checkout)


def parked_pr_seed(home: Path, issue_id: int, *, claims: ChainlinkClaims) -> OwnerSeed:
    """Read a migration seed while the issue writers are quiesced."""
    from .control import _sync_worklink_witness
    from .publication_release import publication_is_released

    if claims.home_path is None or claims.home_path.resolve() != home.resolve():
        raise OwnershipRefused("CI checkpoint requires a claim from the same Worklink home")
    path = checkpoint_path(home, issue_id)
    state, claim, evidence = load_checkpoint(path, verify_scope=True)
    evidence_path = home / "state" / "worklink" / "evidence" / f"{issue_id}-{claim.attempt}.json"
    if not same_ci_claim(latest_ci_claim(claims, issue_id), claim):
        raise OwnershipRefused("CI checkpoint is not the latest exact claim")
    if publication_is_released(home, evidence_path, evidence.pr_url):
        raise OwnershipRefused("CI checkpoint publication was released")
    _sync_worklink_witness(home, path)
    return replace(_checkpoint_seed(state, claim, evidence), reservation=claims.shared_ci_reservation(issue_id))


def adopt_parked_pr_owner(owners: PROwnerStore, issue_id: int, *, claims: ChainlinkClaims) -> PROwner:
    """Caller holds the issue lease. Recheck checkpoint and claim under the PR fence."""
    seed = parked_pr_seed(owners.home, issue_id, claims=claims)
    owner = owners.adopt_parked(seed, verify=lambda: parked_pr_seed(owners.home, issue_id, claims=claims) == seed)
    if seed.reservation is not None:
        bind_parked_ci_reservation(owners, owner, issue_id, claims=claims, confirm_borrow=lambda observed: (
            observed == seed.reservation and parked_pr_seed(owners.home, issue_id, claims=claims) == seed
        ))
    return owner


def park_pr_owner(
    owners: PROwnerStore, owner: PROwner, claim: ClaimRecord, *,
    claims: ChainlinkClaims, quiescent: Callable[[], bool],
) -> None:
    """Bind an already saved checkpoint to the current conventional owner."""
    seed = parked_pr_seed(owners.home, claim.issue_id, claims=claims)
    if (seed.owner_id, seed.destination, seed.pr) != (
        owner.owner_id, owner.destination, owner.pr,
    ) or seed.owner_id != worklink_pr_owner_id(claim) or seed.checkpoint is None or seed.checkout is None:
        raise OwnershipRefused("CI checkpoint does not belong to the current owner")

    def verify() -> bool:
        if quiescent() is not True or parked_pr_seed(owners.home, claim.issue_id, claims=claims) != seed:
            return False
        if seed.reservation is not None:
            _mark_remote_ci_wait(owners.home, OwnerRecord(
                owner, "parked", seed.checkpoint, seed.checkout, seed.reservation,
            ), claim)
        return True

    owners.park(owner, seed.checkpoint, checkout=seed.checkout, reservation=seed.reservation, verify=verify)


def _owner_attempt(owner: PROwner) -> tuple[int, int]:
    issue, attempt, agent, claimed_at = json.loads(owner.owner_id)
    if (type(issue) is not int or issue <= 0 or type(attempt) is not int or attempt <= 0
            or not isinstance(agent, str) or not isinstance(claimed_at, str)):
        raise OwnershipRefused("Worklink owner has no exact claim identity")
    return issue, attempt


def _bound_checkpoint(home: Path, record: OwnerRecord) -> tuple[WorklinkRunState, ClaimRecord]:
    issue, _ = _owner_attempt(record.owner)
    state, claim, evidence = load_checkpoint(checkpoint_path(home, issue), verify_scope=True)
    seed = _checkpoint_seed(state, claim, evidence)
    owner = record.owner
    if (seed.owner_id, seed.destination, seed.pr, seed.checkpoint, seed.checkout) != (
        owner.owner_id, owner.destination, owner.pr, record.checkpoint, record.checkout,
    ):
        raise OwnershipRefused("CI checkpoint is not bound to the current PR owner")
    return state, claim


def verify_parked_pr_owner(home: Path, record: OwnerRecord) -> bool:
    """Compare the current checkpoint with an owner already held under its PR fence."""
    try:
        if record.phase != "parked":
            return False
        _bound_checkpoint(home, record)
    except (OSError, ValueError, KeyError, TypeError, OwnershipRefused):
        return False
    return True


def exact_shared_ci_slot(
    home: Path, record: OwnerRecord, state: WorklinkRunState | None, claim: ClaimRecord,
) -> str:
    checkpoint, saved_claim = _bound_checkpoint(home, record)
    if (state is None or state.handle_substrate != "controller" or not same_ci_claim(saved_claim, claim)
            or (state.issue_id, state.attempt, state.branch, state.checkout, state.started_at,
                _github_origin(state.repo_url), state.repo) != (
                checkpoint.issue_id, checkpoint.attempt, checkpoint.branch, checkpoint.checkout,
                checkpoint.started_at, _github_origin(checkpoint.repo_url), checkpoint.repo,
            ) or record.reservation is None):
        raise OwnershipRefused("CI run pointer does not match the exact parked claim and checkout")
    return hashlib.sha256(json.dumps([
        record.owner.generation, record.checkpoint, record.reservation,
    ]).encode()).hexdigest()


def _mark_remote_ci_wait(
    home: Path, record: OwnerRecord, claim: ClaimRecord, *, previous: OwnerRecord | None = None,
) -> None:
    state = load_run_state(home, claim.issue_id)
    if state is None or state.phase not in {"ci_wait", "ci_slot_wait"}:
        return  # No remote slot exemption until an exact run pointer exists.
    slot = exact_shared_ci_slot(home, record, state, claim)
    prior_slot = (exact_shared_ci_slot(home, previous, state, claim)
                  if previous is not None and previous.reservation is not None else None)
    if state.shared_ci_slot not in {None, slot, prior_slot}:
        raise OwnershipRefused("CI wait pointer belongs to a different owner or reservation")
    save_run_state(home, replace(state, shared_ci_slot=slot), durable=True)


def shared_ci_wait_matches(owners: PROwnerStore, state: WorklinkRunState, reservation: str) -> ClaimRecord | None:
    checkpoint, claim, evidence = load_checkpoint(checkpoint_path(owners.home, state.issue_id), verify_scope=True)
    seed = _checkpoint_seed(checkpoint, claim, evidence)
    assert seed.pr is not None
    current = owners.lookup(seed.pr)
    if (current is not None and current.phase == "parked" and current.reservation == reservation
            and state.shared_ci_slot == exact_shared_ci_slot(owners.home, current, state, claim)):
        return claim
    return None


def retained_ci_slots_without_lock(owners: PROwnerStore, physical_issues: set[int]) -> set[int]:
    """A lost tracker lock does not erase a previously reserved local CI slot."""
    retained = set()
    for record in owners.worklink_owners():
        if record.checkpoint is None or record.reservation is None:
            continue
        issue, _ = _owner_attempt(record.owner)
        if issue in physical_issues:
            continue
        state = load_run_state(owners.home, issue)
        if record.phase == "held" or state is None or state.phase not in {"ci_wait", "ci_slot_wait"}:
            retained.add(issue)
            continue
        try:
            _, claim = _bound_checkpoint(owners.home, record)
            if state.shared_ci_slot == exact_shared_ci_slot(owners.home, record, state, claim):
                continue
        except (KeyError, OSError, TypeError, ValueError, OwnershipRefused):
            pass
        retained.add(issue)
    return retained


def bind_parked_ci_reservation(
    owners: PROwnerStore, owner: PROwner, issue_id: int, *,
    claims: ChainlinkClaims, confirm_borrow: Callable[[str], bool],
) -> None:
    """Record a verified borrow under the caller's issue lease and the shared claim fence."""
    def verify(record: OwnerRecord) -> str:
        _, claim = _bound_checkpoint(owners.home, record)
        reservation = claims.shared_ci_reservation(issue_id)
        if (claim.issue_id != issue_id or reservation is None or confirm_borrow(reservation) is not True
                or not same_ci_claim(latest_ci_claim(claims, issue_id), claim)
                or claims.shared_ci_reservation(issue_id) != reservation):
            raise OwnershipRefused("parked CI borrow does not match the exact claim")
        _mark_remote_ci_wait(owners.home, replace(record, reservation=reservation), claim, previous=record)
        return reservation

    owners.bind_parked_reservation(owner, verify=verify)


def release_parked_pr_owner(
    owners: PROwnerStore, owner: PROwner, *, proof: str, confirm_terminal: Callable[[], bool],
) -> None:
    """Retire the exact generation before checkpoint removal, under the caller's issue lease.

    The callback verifies terminal publication and physical claim release; a
    missing claim or a successful command without confirmation is not proof.
    """
    def verify(record: OwnerRecord) -> bool:
        return (verify_parked_pr_owner(owners.home, record) and confirm_terminal() is True
                and verify_parked_pr_owner(owners.home, record))

    owners.release(owner, proof=proof, verify=verify)


def resume_parked_pr_owner(
    owners: PROwnerStore, owner: PROwner, claim: ClaimRecord, *, claims: ChainlinkClaims, cap: int,
) -> bool:
    """Keep issue ordering, physical slot accounting and PR ownership on resume."""
    if (owner.owner_id != worklink_pr_owner_id(claim) or claims.pr_owners is None
            or claims.pr_owners.home != owners.home):
        raise OwnershipRefused("CI resume requires the exact shared claim")
    return owners.resume_parked(owner, verify=lambda record: claims._try_acquire_shared_ci_slot_locked(
        record, claim, cap=cap,
    ))


def retained_checkouts(home: Path, *, owners: PROwnerStore | None = None) -> set[Path]:
    paths = {
        Path(load_checkpoint(path)[0].checkout).resolve()
        for path in (home / "state" / "worklink" / "ci-starved").glob("*.json")
    }
    if owners is not None:
        if home.resolve() != owners.home:
            raise OwnershipRefused("CI retention requires the same Worklink home")
        for record in owners.worklink_owners():
            if record.phase == "parked":
                try:
                    state, _ = _bound_checkpoint(home, record)
                except (KeyError, OSError, TypeError, ValueError, OwnershipRefused) as exc:
                    raise OwnershipRefused("parked PR owner has an unverifiable checkpoint") from exc
            else:
                issue, attempt = _owner_attempt(record.owner)
                state = load_run_state(home, issue)
                if (state is None or (state.issue_id, state.attempt) != (issue, attempt)
                        or record.checkout is None or state.checkout != record.checkout
                        or _github_origin(state.repo_url) != record.owner.destination.repo
                        or f"refs/heads/{state.branch}" != record.owner.destination.ref):
                    raise OwnershipRefused("current Worklink PR owner has no verified checkout pointer")
            paths.add(Path(state.checkout).resolve())
    return paths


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
