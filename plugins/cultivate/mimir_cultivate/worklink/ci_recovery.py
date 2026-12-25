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
import logging
import os
from pathlib import Path
import re
import subprocess
import time
from typing import TYPE_CHECKING, Callable

from mimir._atomic import atomic_write_json
from .claims import ChainlinkClaims, ClaimRecord, _claim_is_newer, claim_records_from_comments
from .evidence import CommandResult, TestCounts, TestResult, WorklinkEvidence, validate_evidence
from .factory_state import FactoryIssueResourceLockStatus
from .run_state import WorklinkRunState
from .safe_git import ControllerGitPublication, SafeGitError

if TYPE_CHECKING:
    from .ci_gate import StarvedReruns
    from .orchestrator import WorklinkRunResult
    from .pr_ownership import ProtectedPRFiles

_OBSERVE_RESERVATION = object()

_log = logging.getLogger(__name__)
# Do not write refusal markers through a potentially unsafe lock directory.
_unsafe_lock_notice_until: dict[tuple[Path, int], datetime] = {}


def checkpoint_path(home: Path, issue_id: int) -> Path:
    return home / "state" / "worklink" / "ci-starved" / f"{issue_id}.json"


def latest_ci_claim(claims: ChainlinkClaims, issue_id: int) -> ClaimRecord | None:
    latest = None
    for candidate in claim_records_from_comments(claims._issue_comments(issue_id, strict=True)):
        if candidate.issue_id == issue_id and (latest is None or _claim_is_newer(candidate, latest)):
            latest = candidate
    return latest


def same_ci_claim(latest: ClaimRecord | None, claim: ClaimRecord) -> bool:
    return latest is not None and (latest.attempt, latest.agent_id, latest.claimed_at) == (
        claim.attempt, claim.agent_id, claim.claimed_at,
    )


def save_checkpoint(
    home: Path, state: WorklinkRunState, claim: ClaimRecord, evidence: WorklinkEvidence,
    *, publication: ControllerGitPublication | None = None,
    starved_reruns: StarvedReruns | None = None,
    protect_bound_leaf: bool = False,
    publication_capture: dict | None = None,
    claims: ChainlinkClaims | None = None,
    expected_lock: dict | None | object = _OBSERVE_RESERVATION,
) -> None:
    path = checkpoint_path(home, claim.issue_id)
    payload = _checkpoint_record(
        state, claim, evidence,
        publication.recovery_state() if publication is not None else publication_capture,
        starved_reruns,
    )
    if protect_bound_leaf:
        from .autonomy import observe_ci_reservation
        from .pr_ownership import mark_leaf_ci
        from .run_state import load_run_state

        remote_claim = None
        if claims is not None:
            remote_claim = observe_ci_reservation(home, claims, claim)
            if (expected_lock is not _OBSERVE_RESERVATION and remote_claim is not None
                    and remote_claim["lock"] != expected_lock):
                raise ValueError("CI park observed a replaced tracker reservation")
            payload["lock_identity"] = remote_claim["lock"] if remote_claim is not None else None
            retained = load_run_state(home, claim.issue_id)
            payload["previous_run"] = retained.to_json() if retained is not None else None
        mark_leaf_ci(home, claim.issue_id, claim.attempt, evidence.pr_url, head=evidence.head_sha,
                     deadline=state.ci_deadline_at, checkpoint=_checkpoint_identity(payload), payload=payload,
                     remote_claim=remote_claim)
    if publication is not None:
        publication.preserve_metadata = True
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(path, payload)


def _checkpoint_record(
    state: WorklinkRunState, claim: ClaimRecord, evidence: WorklinkEvidence,
    capture: dict | None, reruns: StarvedReruns | None,
) -> dict:
    from .orchestrator import _evidence_json

    return {
        "version": 1, "state": state.to_json(), "claim": claim.to_comment(),
        "evidence": _evidence_json(evidence), "publication": capture,
        "starved_reruns": _rerun_record(reruns) if reruns is not None else None,
    }


def _rerun_record(reruns: StarvedReruns) -> dict:
    return {"counts": reruns.counts, "jobs": sorted(reruns.rerun_jobs)}


def _checkpoint_identity(payload: dict) -> str:
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def checkpoint_payload(path: Path, *, authority_home: Path | None) -> dict:
    if authority_home is not None:
        from .pr_ownership import leaf_ci_recoveries

        protected = leaf_ci_recoveries(authority_home).get(int(path.stem))
        if protected is not None:
            return protected
    return json.loads(path.read_text(encoding="utf-8"))


def load_starved_reruns(path: Path, *, authority_home: Path | None = None) -> StarvedReruns | None:
    from .ci_gate import StarvedReruns

    payload = checkpoint_payload(path, authority_home=authority_home)
    if authority_home is not None:
        _parse_checkpoint(path, payload, authority_home=authority_home)
    record = payload.get("starved_reruns")
    if record is None:
        return None  # Legacy checkpoints cannot prove an unspent allowance.
    counts, jobs = record["counts"], record["jobs"]
    if (not isinstance(counts, dict) or any(type(n) is not int or n < 0 for n in counts.values())
            or not isinstance(jobs, list) or any(type(job) is not int or job < 1 for job in jobs)):
        raise ValueError("invalid CI checkpoint rerun accounting")
    return StarvedReruns(counts=counts, rerun_jobs=set(jobs))


def save_starved_reruns(
    path: Path, reruns: StarvedReruns, *, authority_home: Path | None = None,
) -> None:
    """Update only accounting, under the same issue lease as CI observation."""
    payload = checkpoint_payload(path, authority_home=authority_home)
    if authority_home is not None:
        from .pr_ownership import update_leaf_ci_checkpoint

        _, claim, evidence = _parse_checkpoint(path, payload, authority_home=authority_home)
        previous = _checkpoint_identity(payload)
        payload["starved_reruns"] = _rerun_record(reruns)
        update_leaf_ci_checkpoint(authority_home, claim.issue_id, claim.attempt, evidence.pr_url,
                                  previous=previous, checkpoint=_checkpoint_identity(payload), payload=payload)
    else:
        payload["starved_reruns"] = _rerun_record(reruns)
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(path, payload)


def retired_ci_sessions(payload: dict) -> set[tuple[str, str]]:
    """Builder sessions whose quiescence this checkpoint's continuation proved.

    A malformed entry proves nothing, so its session is cancelled again.
    """
    proof = payload.get("retired_sessions")
    if not isinstance(proof, list):
        return set()
    return {
        (row[0], row[1]) for row in proof
        if isinstance(row, list) and len(row) == 2 and all(isinstance(value, str) and value for value in row)
    }


def record_retired_ci_sessions(home: Path, issue_id: int, sessions: set[tuple[str, str]]) -> None:
    """Bind verified builder-session retirement to the protected checkpoint.

    Written only after cancellation and cleanup succeeded, under the issue lease.
    The resumed wait replaces the checkpoint with a state naming no session.
    """
    from .pr_ownership import update_leaf_ci_checkpoint

    path = checkpoint_path(home, issue_id)
    payload = checkpoint_payload(path, authority_home=home)
    _, claim, evidence = _parse_checkpoint(path, payload, authority_home=home)
    previous = _checkpoint_identity(payload)
    payload["retired_sessions"] = sorted(map(list, retired_ci_sessions(payload) | sessions))
    update_leaf_ci_checkpoint(home, claim.issue_id, claim.attempt, evidence.pr_url,
                              previous=previous, checkpoint=_checkpoint_identity(payload), payload=payload)
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(path, payload)


def _probe_name(issue: int) -> str:
    return f"ci-probe-{issue}.json"


def _probe_outcome(files: ProtectedPRFiles, ledger: dict, issue: int) -> dict | None:
    probe = ledger["ci_probes"].get(str(issue))
    if probe is None or probe.get("stage") != "prepared":
        return probe
    try:
        outcome = files.read_json(_probe_name(issue))
    except FileNotFoundError:
        return probe
    if (not isinstance(outcome, dict) or outcome.get("claim") != probe["claim"]
            or (outcome.get("lock") is None and outcome != {**probe, "stage": "sent"})
            or (outcome.get("lock") is not None and outcome.keys() != {"claim", "lock"})):
        raise ValueError("CI probe journal differs from its prepared claim")
    return outcome


def ci_probe_outcome(home: Path, issue: int) -> dict | None:
    from .pr_ownership import _read_ledger, protected_pr_lock

    with protected_pr_lock(home, create=False) as files:
        return _probe_outcome(files, _read_ledger(files), issue) if files is not None else None


def reserve_checkpoint(home: Path, claims: ChainlinkClaims, record: ClaimRecord) -> bool:
    """Record the send boundary separately from the checkpoint update."""
    from .autonomy import _locked_tracker_claims
    from .pr_ownership import claim_identity, claim_lock_identity, locked_pr_ledger, protected_pr_lock

    issue = record.issue_id
    key = str(issue)
    identity = claim_identity(record)
    name = _probe_name(issue)
    with protected_pr_lock(home) as files:
        with locked_pr_ledger(files) as ledger:
            previous = _probe_outcome(files, ledger, issue)
            if previous is not None and (previous["claim"] != identity
                    or previous["lock"] is None and previous.get("stage") != "prepared"):
                raise ValueError("CI probe has an unresolved reservation request")
            files.remove_json(name)
            ledger["ci_probes"][key] = {"claim": identity, "lock": None, "stage": "prepared"}
        with _locked_tracker_claims(home), locked_pr_ledger(files) as ledger:
            if (not same_ci_claim(latest_ci_claim(claims, issue), record)
                    or issue in claims._active_worklink_lock_ids(require_identity=True)):
                return False
            files.replace_json(name, {"claim": identity, "lock": None, "stage": "sent"})
            try:
                # The ordinary tracker wrapper retries Git contention. Here
                # any unacknowledged send must be reconciled before another.
                reserved = claims.runner([claims.chainlink_bin, "locks", "claim", str(issue)])
            except FileNotFoundError:
                # The tracker executable never started.
                files.remove_json(name)
                return False
            if reserved.returncode == 0 and "already hold" in ((reserved.stdout or "") + (reserved.stderr or "")).lower():
                # Chainlink's idempotent acknowledgement did not grant a new lock.
                files.remove_json(name)
                return False
            if reserved.returncode != 0:
                return False  # Inconclusive; leave the send journal.
            lock = claim_lock_identity(claims, issue)
            if lock is None:
                raise ValueError("CI probe reservation has no exact tracker receipt")
            receipt = {"claim": identity, "lock": lock}
            try:
                files.replace_json(name, receipt)
            except OSError:
                # The response and exact reservation were observed under the
                # tracker mutex. Still attempt to commit that proof in the ledger.
                pass
            ledger["ci_probes"][key] = receipt
            ledger["remote_claims"][key] = receipt
    return True


def bind_checkpoint_reservation(home: Path, claims: ChainlinkClaims, record: ClaimRecord) -> None:
    """Replace the old lock identity when a parked probe really reserves the issue."""
    from .autonomy import _locked_tracker_claims
    from .pr_ownership import (
        _verified_leaf_binding, claim_identity, claim_lock_identity, locked_pr_ledger, protected_pr_lock,
    )

    path = checkpoint_path(home, record.issue_id)
    payload = checkpoint_payload(path, authority_home=home)
    _, claim, evidence = _parse_checkpoint(path, payload, authority_home=home)
    if not same_ci_claim(claim, record):
        raise ValueError("CI probe reservation differs from the protected claim")
    previous = _checkpoint_identity(payload)
    key = str(claim.issue_id)
    with protected_pr_lock(home) as files:
        with _locked_tracker_claims(home), locked_pr_ledger(files) as ledger:
            binding = _verified_leaf_binding(ledger, claim.issue_id, claim.attempt, evidence.pr_url, previous)
            proof = _probe_outcome(files, ledger, claim.issue_id)
            lock = claim_lock_identity(claims, claim.issue_id)
            if (binding is None or lock is None or proof != {"claim": claim_identity(record), "lock": lock}
                    or not same_ci_claim(latest_ci_claim(claims, claim.issue_id), record)):
                raise ValueError("CI probe reservation is not the exact recorded acquisition")
            payload["lock_identity"] = lock
            binding.update(checkpoint=_checkpoint_identity(payload), payload=payload)
            ledger["remote_claims"][key] = proof
            del ledger["ci_probes"][key]
        files.remove_json(_probe_name(claim.issue_id))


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


def complete_operator_release(home: Path, release: dict, claims: ChainlinkClaims | None = None) -> str | None:
    """Replay cleanup of a committed release while holding the issue resource lock.

    The ledger's release record is the commit point, so the derived release
    marker never gates the rest of the cleanup: a failed marker write comes
    back as a warning, and a later call, even on a retired release, rewrites
    the marker. Returns that warning, if any.
    """
    from .autonomy import _locked_tracker_claims
    from .pr_ownership import pr_ledger_transaction, retire_leaf_open_marker
    from .publication_release import derive_publication_release_marker
    from .run_state import load_run_state, process_is_alive, run_state_path

    issue, attempt = release["issue_id"], release["attempt"]
    evidence_path = home / "state/worklink/evidence" / f"{issue}-{attempt}.json"
    record = {key: release[key] for key in ("issue_id", "attempt", "pr_url", "reason", "released_at")}
    if release["retired"]:
        return derive_publication_release_marker(home, evidence_path, record)
    payload = release["checkpoint_payload"]
    if payload is not None:
        assert claims is not None
        path = checkpoint_path(home, issue)
        state, claim, _ = _parse_checkpoint(path, payload, authority_home=home)
        with _locked_tracker_claims(home):
            if not same_ci_claim(latest_ci_claim(claims, issue), claim) or claims._lock_still_held_by(claim):
                raise ValueError("released CI checkpoint no longer matches a quiescent claim")
            retained = load_run_state(home, issue)
            if retained is not None and retained != state:
                raise ValueError("released CI checkpoint no longer matches retained worker state")
            block_ci_redispatch(claims, issue)
            warning = derive_publication_release_marker(home, evidence_path, record)
            run_state_path(home, issue).unlink(missing_ok=True)
            try:
                path.unlink(missing_ok=True)
            except OSError:
                return warning  # The committed release remains discoverable by the next reaper tick.
    elif release["pending_open"] is not None:
        assert claims is not None
        recovery = release["pending_open"]["recovery"]
        [claim] = claim_records_from_comments([recovery["claim"]])
        expected = replace(WorklinkRunState.from_json(recovery["state"]), phase="claiming", ci_deadline_at=None)
        with _locked_tracker_claims(home):
            retained = load_run_state(home, issue)
            if (not same_ci_claim(latest_ci_claim(claims, issue), claim) or claims._lock_still_held_by(claim)
                    or (retained is not None and (retained != expected or process_is_alive(retained)))):
                raise ValueError("released leaf open is no longer quiescent")
            warning = derive_publication_release_marker(home, evidence_path, record)
            retire_leaf_open_marker(home, issue, attempt)
            run_state_path(home, issue).unlink(missing_ok=True)
    else:
        warning = derive_publication_release_marker(home, evidence_path, record)
    with pr_ledger_transaction(home) as ledger:
        current = ledger["publication_releases"][f"{issue}/{attempt}"]
        if current != release:
            raise ValueError("operator release changed during cleanup")
        current.update(retired=True, checkpoint_payload=None, pending_open=None)
    return warning


def reattach_publication(home: Path, issue_id: int) -> ControllerGitPublication:
    """Restore only the capture bound to this validated attempt checkpoint."""
    path = checkpoint_path(home, issue_id)
    data = checkpoint_payload(path, authority_home=home)
    state, _, _ = _parse_checkpoint(path, data, authority_home=home)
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


def load_checkpoint(
    path: Path, *, authority_home: Path | None = None,
) -> tuple[WorklinkRunState, ClaimRecord, WorklinkEvidence]:
    return _parse_checkpoint(path, checkpoint_payload(path, authority_home=authority_home),
                             authority_home=authority_home)


def _parse_checkpoint(
    path: Path, data: dict, *, authority_home: Path | None,
) -> tuple[WorklinkRunState, ClaimRecord, WorklinkEvidence]:
    from .ci_gate import _PR, _SHA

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
    if authority_home is not None:
        from .pr_ownership import publication_is_verified_released, read_pr_ledger, verify_leaf_ci

        ledger = read_pr_ledger(authority_home)
        release = ledger["publication_releases"].get(f"{claim.issue_id}/{claim.attempt}")
        if not (publication_is_verified_released(ledger, claim.issue_id, claim.attempt, evidence.pr_url)
                and release["checkpoint_payload"] == data):
            verify_leaf_ci(authority_home, claim.issue_id, claim.attempt, evidence.pr_url, _checkpoint_identity(data))
    return state, claim, evidence


def adopt_legacy_starved(
    home: Path, *, repo: Path | None = None, claims: ChainlinkClaims | None = None,
) -> None:
    """Adopt deployed starvation evidence for the latest exact claim only."""
    from .autonomy import make_claims
    from .ci_gate import _PR
    from .factory_state import factory_issue_resource_lock
    from .pr_ownership import publication_is_verified_released, read_pr_ledger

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
            if publication_is_verified_released(read_pr_ledger(home), issue_id, claim.attempt, evidence.pr_url):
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


def retained_checkouts(home: Path) -> set[Path]:
    from .pr_ownership import read_pr_ledger

    # Reclamation callers may hold the tracker mutex. Contention must abort
    # reclamation, never wait for admission or mean "nothing retained".
    ledger = read_pr_ledger(home, blocking=False)
    protected = {}
    open_paths = set()
    for owner, binding in ledger["leaf_bindings"].items():
        if binding.get("payload") is not None:
            protected[int(owner.split("/")[0])] = binding["payload"]
        pending = binding.get("open")
        if pending and pending.get("recovery"):
            open_paths.add(Path(pending["recovery"]["state"]["checkout"]).resolve())
    for pending in ledger["pending_leaves"].values():
        if pending.get("recovery"):
            open_paths.add(Path(pending["recovery"]["state"]["checkout"]).resolve())
    for release in ledger["publication_releases"].values():
        if release.get("checkpoint_payload") is not None:
            protected[release["issue_id"]] = release["checkpoint_payload"]

    return open_paths | {Path(data["state"]["checkout"]).resolve() for data in protected.values()} | {
        Path(load_checkpoint(path)[0].checkout).resolve()
        for path in (home / "state" / "worklink" / "ci-starved").glob("*.json")
        if not path.stem.isdecimal() or int(path.stem) not in protected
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
    from .ci_gate import _pr_json, _SHA

    recovery = f"mimir worklink reconcile-ci-checkpoint {evidence.issue}"
    data = _pr_json(runner, evidence.pr_url, "headRefOid state mergeCommit { oid }")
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


async def _report_ci_resume_lock_failure(
    home: Path, issue_id: int, lock_status: FactoryIssueResourceLockStatus, *, attempt: int | None = None,
) -> WorklinkRunResult:
    from .orchestrator import WorklinkRunResult, _log_event

    if lock_status is FactoryIssueResourceLockStatus.HELD:
        reason = "CI continuation already owned; next reaper tick retries"
        _log.info("Worklink #%d: %s", issue_id, reason)
        _log_event("worklink_ci_resume_deferred", issue_id=issue_id, reason="continuation_owned")
        return WorklinkRunResult(issue_id, attempt, "ci_waiting", reason=reason, resource_lock_status=lock_status)

    from mimir.tools.operator_alert import send_operator_notice

    reason = (
        "CI continuation resource lock unsafe; operator action required: "
        f"check ownership, type and permissions of state/worklink/factory-issue-{issue_id}.lock "
        "and verify its directory chain has no symlinks"
    )
    result = WorklinkRunResult(issue_id, attempt, "refused", reason=reason, resource_lock_status=lock_status)
    now = datetime.now(UTC)
    for key, until in tuple(_unsafe_lock_notice_until.items()):
        if until <= now:
            del _unsafe_lock_notice_until[key]
    key = (home, issue_id)
    if key in _unsafe_lock_notice_until:
        return result

    _log_event("worklink_ci_resume_refused", issue_id=issue_id,
               checkpoint=checkpoint_path(home, issue_id).name, reason=reason)
    try:
        async with asyncio.timeout(5):
            if await send_operator_notice(f"Worklink #{issue_id}: {reason}"):
                _unsafe_lock_notice_until[key] = now + timedelta(days=1)
                return result
    except Exception:
        pass  # Channel failures must not interrupt recovery of other leaves.
    # An unavailable channel must not silence the unsafe lock or suppress the next notice attempt.
    _log.warning("Worklink #%d: %s (operator notice not delivered)", issue_id, reason)
    return result


def recover_transient_block(home: Path, issue_id: int, repo: Path) -> WorklinkRunResult:
    """Restore a retired CI checkpoint blocked by the old transient-read policy."""
    from .autonomy import _locked_tracker_claims, chainlink_bin, current_agent_id
    from .ci_gate import _PR
    from .control import operator_stop_requested
    from .factory_state import factory_issue_resource_lock
    from .orchestrator import WorklinkRunResult, _log_event, _repo_slug, _runner_for_home, _write_evidence
    from .pr_ownership import _bound_leaf, locked_pr_ledger, protected_leaf_claim_refusal, protected_pr_lock
    from .run_state import run_state_path

    try:
        with factory_issue_resource_lock(home, issue_id) as acquired:
            if not acquired:
                raise ValueError("CI continuation resource lock unavailable")
            path = checkpoint_path(home, issue_id)
            if os.path.lexists(run_state_path(home, issue_id)) or os.path.lexists(path):
                raise ValueError("retained run or CI checkpoint requires ordinary reconciliation first")
            binary = chainlink_bin()
            runner = _runner_for_home(home, binary)
            claims = ChainlinkClaims(
                chainlink_bin=binary, agent_id=current_agent_id(home), runner=runner, home_path=home,
            )
            repo_slug = _repo_slug(repo, runner=runner)
            with protected_pr_lock(home) as files, _locked_tracker_claims(home):
                claim = latest_ci_claim(claims, issue_id)
                if (claim is None or issue_id in claims._active_worklink_lock_ids(require_identity=True)
                        or operator_stop_requested(home, issue_id, claim.attempt)):
                    raise ValueError("CI recovery requires the latest claim to be quiescent and not stopped")
                evidence_path = home / "state/worklink/evidence" / f"{issue_id}-{claim.attempt}.json"
                evidence = _evidence(json.loads(evidence_path.read_text(encoding="utf-8")))
                reason = evidence.blocked_reason
                prefix = f"CI was not observed for {evidence.pr_url} at head {evidence.head_sha}: "
                if (evidence.status != "blocked" or evidence.ci_outcome is not None
                        or reason != evidence.failure_reason or not isinstance(reason, str)
                        or re.fullmatch(
                            re.escape(prefix) + r"[1-9][0-9]* consecutive transient forge read failures: .*; "
                            r"(?:CI wait deadline expired; )?operator action required: restore forge access and retry CI",
                            reason, re.DOTALL,
                        ) is None):
                    raise ValueError("latest attempt was not blocked by the retired transient CI read policy")
                comments = claims._issue_comments(issue_id, strict=True)
                latest_block = next((text for text in reversed(comments) if text.startswith("WORKLINK_BLOCKED ")), None)
                if latest_block != f"WORKLINK_BLOCKED {reason}":
                    raise ValueError("tracker block differs from the recorded transient CI read failure")
                match = _PR.fullmatch(evidence.pr_url or "")
                if match is None or repo_slug is None or repo_slug.casefold() != match[1].casefold():
                    raise ValueError("operator repository differs from the blocked CI publication")

                labels = claims._issue_labels(issue_id, strict=True)
                if labels.intersection({"worklink:ready", "worklink:review", "worklink:failed",
                                        "worklink:in-progress", "worklink:ci-runner-starved"}):
                    raise ValueError("CI recovery would replace an active Worklink label")
                owner = f"{issue_id}/{claim.attempt}"
                with locked_pr_ledger(files) as ledger:
                    row = _bound_leaf(ledger, issue_id, claim.attempt, evidence.pr_url)
                    if (row is None or owner in ledger["publication_releases"]
                            or row["head_ref"] != f"refs/heads/{evidence.branch}"
                            or (row["ci"] or {}).get("head") != evidence.head_sha):
                        raise ValueError("blocked evidence differs from the protected CI publication")
                    state = WorklinkRunState(
                        issue_id=issue_id, attempt=claim.attempt, backend=evidence.backend,
                        compute_name="local_subprocess", handle_substrate="controller", handle_identifier="0",
                        branch=evidence.branch, base_ref=evidence.base_ref, local_base=evidence.base_ref,
                        repo=str(repo), repo_url=f"https://github.com/{match[1]}.git",
                        test_command=None, started_at=evidence.started_at, checkout=evidence.checkout,
                        phase="ci_wait", test_env=evidence.test_env, ci_deadline_at=row["ci"]["deadline"],
                    )
                    parked = replace(evidence, status="ci_waiting", blocked_reason=None,
                                     failure_reason="Rechecking the published head after a transient forge read block")
                    # Terminal cleanup discarded the original capture and rerun
                    # accounting. Neither can be recreated from the checkout.
                    payload = _checkpoint_record(state, claim, parked, None, None)
                    _parse_checkpoint(path, payload, authority_home=None)
                    checkpoint = _checkpoint_identity(payload)
                    binding = ledger["leaf_bindings"][owner]
                    if row["phase"] == "terminal":
                        if "worklink:blocked" not in labels or protected_leaf_claim_refusal(ledger, issue_id) is not None:
                            raise ValueError("CI recovery requires a retired, blocked attempt")
                        row["phase"] = "parked_ci"
                        binding.update(checkpoint=checkpoint, payload=payload)
                    elif (row["phase"] != "parked_ci" or binding["checkpoint"] != checkpoint
                            or binding.get("terminal") is not None):
                        raise ValueError("CI recovery cannot replace another checkpoint")

                # Commit the checkpoint before removing the block, so a failed
                # label write can be retried against the same protected record.
                if "worklink:ci-waiting" not in labels:
                    claims._run("issue", "label", str(issue_id), "worklink:ci-waiting")
                    labels = claims._issue_labels(issue_id, strict=True)
                    if "worklink:ci-waiting" not in labels:
                        raise RuntimeError("CI waiting label was not confirmed")
                if "worklink:blocked" in labels:
                    claims._run("issue", "unlabel", str(issue_id), "worklink:blocked")
                    if "worklink:blocked" in claims._issue_labels(issue_id, strict=True):
                        raise RuntimeError("retired transient CI block was not removed")
            evidence_path = _write_evidence(home, parked, review_ready=False)
            _log_event("worklink_ci_transient_block_recovered", issue_id=issue_id, attempt=claim.attempt,
                       pr_url=parked.pr_url, head_sha=parked.head_sha)
            return WorklinkRunResult(issue_id, claim.attempt, "ci_waiting", pr_url=parked.pr_url,
                                     evidence_path=evidence_path, reason="next reaper tick rechecks live CI")
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError) as exc:
        return WorklinkRunResult(issue_id, None, "refused", reason=str(exc))


async def reconcile_checkpoint(home: Path, issue_id: int) -> WorklinkRunResult:
    """Shared operator/reaper entrypoint: always re-read live authority and PR."""
    from .orchestrator import WorklinkRunner, WorklinkRunResult, _log_event
    from .ci_budget import ci_rate_limit_until
    from .ci_gate import _TransientForgeReadError, _CIStateChanged, _RateLimited
    from .claims import _LockTableUnavailable

    path = checkpoint_path(home, issue_id)
    try:
        from .run_state import load_run_state, process_is_alive
        from .pr_ownership import bound_leaf_settlements, leaf_ci_recoveries, read_leaf_ci_terminal, read_pr_ledger

        settlement = bound_leaf_settlements(home).get(issue_id)
        if settlement is not None:
            return await WorklinkRunner(home=home, repo=Path(settlement["repo"])).reattach(issue_id)
        protected = leaf_ci_recoveries(home).get(issue_id)
        if protected is not None:
            state, claim, evidence = _parse_checkpoint(path, protected, authority_home=home)
            release = read_pr_ledger(home)["publication_releases"].get(f"{issue_id}/{claim.attempt}")
            if release is not None or read_leaf_ci_terminal(home, issue_id, claim.attempt, evidence.pr_url):
                return await WorklinkRunner(home=home, repo=Path(state.repo), agent_id=claim.agent_id).resume_starved_ci(
                    issue_id,
                )
        retained = load_run_state(home, issue_id)
        retry_at = ci_rate_limit_until(home)
        if retry_at > time.time() and (protected is not None or path.is_file()):
            return WorklinkRunResult(issue_id, retained.attempt if retained else None, "ci_waiting",
                                     reason=str(_RateLimited(retry_at)))
        if (retained is not None and retained.handle_substrate == "controller"
                and retained.phase in {"ci_wait", "ci_slot_wait"} and retained.ci_deadline_at is not None):
            if process_is_alive(retained):
                return WorklinkRunResult(issue_id, retained.attempt, "ci_waiting",
                    reason="CI controller still owns the wait")
            if protected is None:
                result = await WorklinkRunner(home=home, repo=Path(retained.repo)).reattach(
                    issue_id, autonomous=True,
                )
                if result.resource_lock_status is not None:
                    return await _report_ci_resume_lock_failure(
                        home, issue_id, result.resource_lock_status, attempt=retained.attempt,
                    )
                _unsafe_lock_notice_until.pop((home, issue_id), None)
                return result
        state, claim, _ = load_checkpoint(path, authority_home=home)
        result = await WorklinkRunner(home=home, repo=Path(state.repo), agent_id=claim.agent_id).resume_starved_ci(
            state.issue_id,
        )
    except (_TransientForgeReadError, _CIStateChanged, _LockTableUnavailable) as exc:
        reason = f"{exc}; next reaper tick retries live CI"
        if isinstance(exc, _RateLimited):
            _log_event("worklink_ci_rate_limited", issue_id=issue_id, reset_at=exc.reset_at, retry_at=exc.retry_time)
        _log_event("worklink_ci_resume_wait", checkpoint=path.name, reason=reason)
        return WorklinkRunResult(issue_id, None, "ci_waiting", reason=reason)
    except (OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
        result = WorklinkRunResult(issue_id, None, "refused", reason=str(exc))
    if result.resource_lock_status is not None:
        return result  # The resource-lock failure was already reported.
    _unsafe_lock_notice_until.pop((home, issue_id), None)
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
    from .pr_ownership import bound_leaf_settlements, leaf_ci_recoveries
    from .run_state import list_run_states

    issue_ids = set(leaf_ci_recoveries(home)) | set(bound_leaf_settlements(home))
    for state in list_run_states(home):
        if (state.handle_substrate == "controller" and state.phase in {"ci_wait", "ci_slot_wait"}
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
