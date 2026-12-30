"""Slice-3 autonomy helpers for Worklink (chainlink #444).

The deterministic executor (``orchestrator.py``) and claim protocol
(``claims.py``) stay backend-shaped and operator-invokable. This module adds
the thin *autonomous-dispatch* layer they don't need on their own:

* the local-phase reservation cap (excluding hosted CI waits, vs
  ``defaults.max_concurrent``), enforced by both the in-turn ``worklink_run``
  tool and the ready-queue poller before they start new work;
* the TTL-reaper entry point the scheduler callable runs to recover claims
  whose worker died (delegates to the already-tested
  :meth:`ChainlinkClaims.reap_home`);
* small config reads (cap, reaper TTL) from ``<home>/worklink.yaml``.

Arbiter gating (``HomeostaticArbiter.should_fire``) lives at the call sites
that can reach an arbiter — the ``worklink_run`` and ``worklink_resume`` tools,
the scheduler's poller-fire path, and the check of parked PR repairs before
they are offered again — not here, so this module stays import-light and
trivially testable with a fake chainlink runner. The operator CLI deliberately
uses neither the cap nor the arbiter: ``mimir worklink run`` always proceeds.
"""

from __future__ import annotations

import asyncio
import dataclasses
from contextlib import ExitStack, contextmanager
from copy import copy
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import re
import shlex
import stat
import subprocess
import time
from typing import Callable, Iterator, Literal, Sequence

from mimir._atomic import atomic_write_json
from mimir.event_logger import log_event_sync
from .backends.registry import WorklinkConfig, WorklinkDefaults, WorklinkDefaultsValidationError
from .claims import (
    CLAIM_PREFIX,
    ChainlinkClaims,
    ClaimRecord,
    ClaimResult,
    ShutdownAbortRecord,
    ReapResult,
    ShutdownClaimFailure,
    WORKLINK_CLAIM_OWNER_ENV,
    WORKLINK_EPIC_LABEL,
    _CLAIM_CRITICAL_SECTION,
    _ChainlinkContentionExhausted,
    _LockTableUnavailable,
    _is_git_contention,
    admission_timeout_credited,
    worklink_lock_claimant,
)
from .pr_ownership import (
    PRControlError, ProtectedPRFiles, arm_issue, cancel_issue_waiter, charged_pr_slots, claim_identity, claim_lock_identity,
    local_issue_claim_ids, locked_pr_ledger, next_ready_owner, pr_ledger_transaction, protected_leaf_claim_refusal,
    protected_pr_lock,
)
from .checkout import (
    pr_remediation_namespace, prune_attempt_checkouts, prune_pr_remediation_checkouts, report_foreign_owned_git_objects,
)
from .control import _claim_mutex
from .dispatch_failures import _find_latest_evidence_file_for_issue
from .factory_state import (
    LIVE_CONTROLLER_PHASES,
    RETAINED_CONTROLLER_PHASES,
    FACTORY_STOP_GRACE_S,
    FactoryRunRecord,
    factory_checkout_interlock,
    factory_process_is_verified_dead,
    factory_run_still_going,
    factory_run_stopped_since,
    list_factory_records,
    retained_factory_record_for_attempt,
)
from .run_state import (
    LEAF_ADMISSION_TIMEOUT,
    OrphanBlockRecord,
    WorklinkRunState,
    clear_orphan_block_record,
    list_run_states,
    load_orphan_block_record,
    load_run_state,
    list_orphan_block_records,
    save_run_state,
    run_state_path,
)

# Fallback for claim comments from standalone callers without an identity.
DEFAULT_CLAIM_OWNER = "mimir-worklink"
FACTORY_MAX_CONCURRENT_DEFAULT = 1

log = logging.getLogger(__name__)

# Process-local edge-triggered telemetry; refusal decisions are always rechecked.
# Ready paths are removed; paths deleted externally can remain until process exit.
_factory_runtime_prune_refusals: dict[Path, str] = {}
# A reclaimed attempt is held until operator repair, even if records/reasons
# change between sweeps. Unlike ordinary refusal edges this lasts until exit.
_reclaimed_attempt_reports: set[Path] = set()
# Retention decisions are rechecked, but the diagnostic is once per attempt for
# this process, even if its incident, phase, or retained record changes.
_factory_attempt_prune_holds: set[Path] = set()


def chainlink_bin() -> str:
    """Resolve the chainlink binary (env override, else ``chainlink`` on PATH)."""
    return os.environ.get("CHAINLINK_BIN") or "chainlink"


def _home_runner(home: Path):
    """A chainlink runner pinned to the home dir (the Chainlink repo cwd)."""

    def run(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            args, cwd=str(home), capture_output=True, text=True, check=False,
        )

    return run


def worklink_defaults(home: Path) -> WorklinkDefaults:
    """Load ``<home>/worklink.yaml`` defaults (or the dataclass defaults)."""
    return WorklinkConfig.load(home / "worklink.yaml").defaults


async def report_workspace_disk_pressure(home: Path) -> None:
    """Report low space on the checkout volume through the operator channel."""
    from mimir.tools.operator_alert import send_operator_notice
    from .build_outputs import _open_path
    from .checkout import _attempt_roots
    from .worker_client import worklink_checkout_root

    repo = os.environ.get("WORKLINK_REPO") or os.environ.get("MIMIR_WORKLINK_REPO")
    if not repo:
        return

    def check() -> tuple[int, int] | None:
        floor_gib = worklink_defaults(home).workspace_min_free_gib
        if not floor_gib:
            return None
        workspace = worklink_checkout_root()
        roots = {workspace, *(root for root, _ in _attempt_roots(Path(repo), ".worklink"))}
        free_bytes = []
        for root in roots:
            try:
                fd = _open_path(root)
            except (FileNotFoundError, NotADirectoryError):
                continue
            try:
                space = os.fstatvfs(fd)
                free_bytes.append(space.f_bavail * space.f_frsize)
            finally:
                os.close(fd)
        if not free_bytes:
            return None  # No configured checkout volume exists yet.
        return min(free_bytes), floor_gib

    try:
        usage = await asyncio.to_thread(check)
    except Exception as exc:  # The disk probe must not prevent cleanup.
        log.warning("Worklink workspace disk-space check failed: %s", exc)
        return
    if usage is None:
        return
    free_bytes, floor_gib = usage
    free_gib = free_bytes / (1024 ** 3)
    if free_gib >= floor_gib:
        return
    message = f"Worklink workspace disk space is low: {free_gib:.1f} GiB free, floor {floor_gib} GiB."
    _log_best_effort("worklink_workspace_disk_pressure", free_bytes=free_bytes, floor_gib=floor_gib)
    try:
        async with asyncio.timeout(5):
            if await send_operator_notice(message):
                return
    except Exception:  # The notification must never prevent the reaper from running.
        log.warning("Worklink workspace disk-space notice delivery could not be confirmed")
    log.warning("%s", message)


def factory_max_concurrent() -> int:
    """Resolve the factory concurrency cap, saying so when a set value is unusable.

    Same contract as ``_factory_max_retries``: absent is ordinary and silent, but a
    value the operator set and this cannot use is announced rather than degrading
    quietly into the default.
    """
    raw = os.environ.get("MIMIR_FACTORY_MAX_CONCURRENT")
    if raw is None:
        return FACTORY_MAX_CONCURRENT_DEFAULT

    def _unusable(reason: str) -> int:
        log.warning(
            "MIMIR_FACTORY_MAX_CONCURRENT=%r is %s; using the default cap %d.",
            raw,
            reason,
            FACTORY_MAX_CONCURRENT_DEFAULT,
        )
        return FACTORY_MAX_CONCURRENT_DEFAULT

    try:
        parsed = int(raw)
    except ValueError:
        return _unusable("not an integer")
    return parsed if parsed > 0 else _unusable("not a positive integer")


def worklink_repo() -> str:
    """Resolve the git repo the backend works in, consistently with the
    ready-queue poller / opt-in skill, which expose ``WORKLINK_REPO``.

    ``MIMIR_WORKLINK_REPO`` is accepted as a back-compat alias. Autonomous
    dispatch must be explicit: falling back to the server process cwd can run
    Worklink against an unintended checkout. The operator CLI has its own
    ``--repo`` defaulting behavior and does not use this helper.
    """
    repo = os.environ.get("WORKLINK_REPO") or os.environ.get("MIMIR_WORKLINK_REPO")
    if not repo:
        raise RuntimeError("WORKLINK_REPO is required for autonomous Worklink dispatch")
    return repo


def current_agent_id(home: Path) -> str:
    claimant = worklink_lock_claimant(home)
    return os.environ.get(WORKLINK_CLAIM_OWNER_ENV) or claimant or DEFAULT_CLAIM_OWNER


def make_claims(home: Path, *, agent_id: str | None = None) -> ChainlinkClaims:
    defaults = worklink_defaults(home)
    return ChainlinkClaims(
        chainlink_bin=chainlink_bin(),
        agent_id=agent_id or current_agent_id(home),
        runner=_home_runner(home),
        home_path=home,
        event_logger=log_event_sync,
        max_attempts=defaults.max_claim_attempts,
    )


def release_claims_for_graceful_shutdown(
    home: Path,
    *,
    agent_id: str,
    timeout_s: float,
) -> tuple[list[ClaimRecord], list[ShutdownClaimFailure]]:
    """Release only ``agent_id`` claims within one wall-clock deadline."""
    if timeout_s <= 0:
        return [], []
    deadline = time.monotonic() + timeout_s

    def bounded_runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise subprocess.TimeoutExpired(args, timeout_s)
        if len(args) >= 4 and str(args[3]).isdigit() and tuple(args[1:3]) in {
            ("locks", "release"), ("issue", "comment"), ("issue", "label"), ("issue", "unlabel"),
        } and _admission_retained(home, int(args[3])):
            return subprocess.CompletedProcess(args, 1, "", "protected admission requires recovery")
        return subprocess.run(
            args,
            cwd=str(home),
            capture_output=True,
            text=True,
            check=False,
            timeout=remaining,
        )

    claims = ChainlinkClaims(
        chainlink_bin=chainlink_bin(),
        agent_id=agent_id,
        runner=bounded_runner,
        home_path=home,
        event_logger=log_event_sync,
        max_attempts=worklink_defaults(home).max_claim_attempts,
    )
    return claims.release_owned_claims_for_shutdown()


@dataclass(frozen=True)
class ConcurrencyCheck:
    allowed: bool
    active: int
    cap: int

    @property
    def reason(self) -> str:
        if self.allowed:
            return f"{self.active}/{self.cap} active claims"
        return f"concurrency cap reached ({self.active}/{self.cap} active claims)"


def check_concurrency(
    home: Path,
    *,
    agent_id: str | None = None,
    claims: ChainlinkClaims | None = None,
) -> ConcurrencyCheck:
    """Whether autonomous dispatch may start one more leaf right now.

    Count protected PR slots and non-epic local-phase reservations (hosted CI
    waiters are free). The final issue claim takes the same admission lock.
    """
    cap = worklink_defaults(home).max_concurrent
    cl = claims or make_claims(home, agent_id=agent_id)
    with pr_ledger_transaction(home) as state:
        active = len(local_issue_claim_ids(state, cl)) + charged_pr_slots(state)
    return ConcurrencyCheck(allowed=active < cap, active=active, cap=cap)


class ClaimAdmissionUncommitted(PRControlError):
    """A real reservation may remain; do not clear its recovery pointer."""


def admission_recovery_command(issue_id: int) -> str:
    """The documented operator command that re-observes an unresolved claim send."""
    return f"mimir worklink reconcile-admission {issue_id}"


class ClaimSendUnresolved(ClaimAdmissionUncommitted):
    """A sent tracker claim has no verified outcome; only re-observation settles it."""

    def __init__(self, issue_id: int, detail: str) -> None:
        self.recovery = admission_recovery_command(issue_id)
        super().__init__(f"{detail}; to re-observe the tracker, run `{self.recovery}`")


def admission_recovery_hint(exc: BaseException | None) -> str | None:
    """The operator command for a refusal caused by an unresolved claim send."""
    pending, seen = [exc], set()
    while pending:
        current = pending.pop()
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        if isinstance(current, ClaimSendUnresolved):
            return current.recovery
        pending += [current.__cause__, current.__context__]
    return None


# Journal value for a pre-send lock table that could not be read. Such a send
# can still be proven to have had no effect, but never attributed a reservation.
_UNOBSERVED_LOCK = "unobserved"


def _issue_lock_entry(claims: ChainlinkClaims, issue_id: int) -> dict | None:
    """The lock-table entry for ``issue_id``; raises when the table is unreadable."""
    return claims._reconciliation_locks().get(issue_id)


def _observe_claim_send(
    claims: ChainlinkClaims, issue_id: int, journal: dict,
) -> tuple[Literal["absent", "present", "unresolved"], dict | None, str]:
    """Re-observe the tracker after a ``locks claim`` reply that proved nothing.

    The caller holds the claim mutex. While the journal is retained, no other
    same-home admission or reaper steal touches this issue, and the claim
    comment is only ever posted after an acquired reservation. So the send's
    only possible footprint is a reservation that did not exist before it:

    * absent: no reservation held by our claimant, and the claim history is
      exactly what admission prepared. The send had no effect.
    * present: our claimant holds a reservation with an identity, none existed
      before the send, and the claim history is unchanged. The send reserved it.
    * unresolved: anything else. An unreadable table or history; a claim comment
      that appeared since preparation (with or without a reservation); our
      reservation existing before the send, or before-send state unobserved; a
      reservation whose holder or ``claimed_at`` is missing. Never guessed.
    """
    from .ci_recovery import latest_ci_claim

    try:
        claimant = worklink_lock_claimant(claims.home_path)
        lock = _issue_lock_entry(claims, issue_id)
        latest = latest_ci_claim(claims, issue_id)
    except (OSError, RuntimeError, ValueError, TypeError) as exc:
        return "unresolved", None, f"tracker is unreadable ({type(exc).__name__}: {exc})"
    if (claim_identity(latest) if latest is not None else None) != journal.get("prior_claim"):
        return "unresolved", None, "claim comments changed after the admission was prepared"
    if lock is None:
        return "absent", None, "no reservation for the issue"
    holder = lock.get("agent_id")
    if claimant is None or not isinstance(holder, str) or not holder:
        return "unresolved", None, "the reservation holder cannot be identified"
    if holder != claimant:
        return "absent", None, "another claimant holds the reservation"
    stamp = lock.get("claimed_at")
    if journal.get("prior_lock", _UNOBSERVED_LOCK) is not None or not isinstance(stamp, str) or not stamp:
        return "unresolved", None, "our reservation cannot be attributed to this send"
    return "present", {"agent_id": holder, "claimed_at": stamp}, "this send created our reservation"


class _OrdinaryCapacityDeferred(Exception):
    pass


@contextmanager
def _locked_tracker_claims(home: Path):
    with _claim_mutex(home):
        token = _CLAIM_CRITICAL_SECTION.set(True)
        try:
            yield
        finally:
            _CLAIM_CRITICAL_SECTION.reset(token)


def _admission_receipt(issue_id: int) -> str:
    return f"claim-admission-{issue_id}.json"


def _admission_intent(issue_id: int) -> str:
    return f"claim-intent-{issue_id}.json"


def _admission_retained(home: Path, issue_id: int) -> bool:
    # These callers can already hold the tracker mutex.
    try:
        with protected_pr_lock(home, create=False, blocking=False) as files:
            if files is not None:
                for name in (_admission_receipt(issue_id), _admission_intent(issue_id)):
                    try:
                        files.read_json(name)
                    except FileNotFoundError:
                        continue
                    return True
    except (OSError, PRControlError):
        return True
    state = load_run_state(home, issue_id)
    return state is not None and state.phase == LEAF_ADMISSION_TIMEOUT


def _retire_admission_journal(files: ProtectedPRFiles, issue_id: int) -> None:
    # A failed acquisition-receipt write can leave a stale "sent" intent.
    # Delete it before the only exact receipt, not the other way around.
    files.remove_json(_admission_intent(issue_id))
    files.remove_json(_admission_receipt(issue_id))


def _admission_pointer(home: Path, issue_id: int) -> dict | None:
    path = run_state_path(home, issue_id)
    state = load_run_state(home, issue_id)
    if path.is_symlink() or (state is None and path.exists()):
        raise ClaimAdmissionUncommitted("admission run pointer is unreadable")
    return state.to_json() if state is not None else None


def _require_active_admission(claims: ChainlinkClaims, record: ClaimRecord, receipt: dict) -> None:
    from .ci_recovery import latest_ci_claim, same_ci_claim

    if (receipt["claim"] != record.to_comment() or receipt["lock"] is None
            or claim_lock_identity(claims, record.issue_id) != receipt["lock"]
            or not same_ci_claim(latest_ci_claim(claims, record.issue_id), record)):
        raise ClaimAdmissionUncommitted("worker handoff lost its exact active admission")


def mark_ordinary_launch(
    home: Path, claims: ChainlinkClaims, record: ClaimRecord, *, checkout: Path, branch: str,
) -> None:
    """Fence before invoking compute."""
    issue_id = record.issue_id
    name = _admission_receipt(issue_id)
    with protected_pr_lock(home) as files, _locked_tracker_claims(home):
        receipt = files.read_json(name)
        _require_active_admission(claims, record, receipt)
        retained = _admission_pointer(home, issue_id)
        if receipt["stage"] != "reserved" or retained != receipt["run"]:
            raise ClaimAdmissionUncommitted("worker launch does not match the protected claiming pointer")
        claiming = replace(WorklinkRunState.from_json(retained), attempt=record.attempt, checkout=str(checkout), branch=branch)
        # Both pointer shapes are still unlaunched until the send boundary.
        receipt["launch_run"] = claiming.to_json()
        files.replace_json(name, receipt)
        _save_admission_pointer(home, claiming)
        files.replace_json(name, {**receipt, "stage": "launching"})


def record_ordinary_launch_quiescence(
    home: Path, claims: ChainlinkClaims, record: ClaimRecord, *, worker: WorklinkRunState | None = None,
) -> None:
    """Record live no-launch proof or verified retirement of the exact worker."""
    issue_id = record.issue_id
    name = _admission_receipt(issue_id)
    with protected_pr_lock(home) as files, _locked_tracker_claims(home):
        receipt = files.read_json(name)
        _require_active_admission(claims, record, receipt)
        retained = _admission_pointer(home, issue_id)
        stage = receipt["stage"]
        launch_run = receipt.get("launch_run")
        if stage == "reserved" and worker is None:
            expected = (receipt["run"], launch_run)
        elif stage == "launching":
            expected = (launch_run,)
        elif stage == "worker" and worker is not None and worker.to_json() == receipt["worker"]:
            expected = (launch_run, receipt["worker"])
        else:
            raise ClaimAdmissionUncommitted("quiescence does not match the protected launch")
        if retained is None or retained not in expected:
            raise ClaimAdmissionUncommitted("quiescence would overwrite a different run")
        receipt.pop("launch_run", None)
        receipt.pop("worker", None)
        files.replace_json(name, {**receipt, "stage": "reserved", "run": retained})


def _sync_admission_directory(directory: Path, *, missing_ok: bool = False) -> None:
    try:
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except FileNotFoundError:
        if not missing_ok:
            raise
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _save_admission_pointer(home: Path, state: WorklinkRunState) -> None:
    path = run_state_path(home, state.issue_id)
    atomic_write_json(path, state.to_json())
    # The atomic writer's directory sync is best-effort. This handoff isn't.
    _sync_admission_directory(path.parent)
    _sync_admission_directory(path.parent.parent)
    clear_orphan_block_record(home, state.issue_id)


def _clear_admission_pointer(path: Path) -> None:
    path.unlink(missing_ok=True)
    _sync_admission_directory(path.parent, missing_ok=True)


def _publish_worker_handoff(home: Path, files: ProtectedPRFiles, issue_id: int, receipt: dict) -> None:
    worker = WorklinkRunState.from_json(receipt["worker"])
    if worker.issue_id != issue_id or _admission_pointer(home, issue_id) not in (
        None, receipt["launch_run"], worker.to_json(),
    ):
        raise ClaimAdmissionUncommitted("worker handoff would overwrite a different run")
    _save_admission_pointer(home, worker)
    _retire_admission_journal(files, issue_id)


def commit_ordinary_worker(
    home: Path, claims: ChainlinkClaims, record: ClaimRecord, worker: WorklinkRunState,
) -> None:
    """Protect the acknowledged handle before replacing the provisional run pointer."""
    issue_id = record.issue_id
    name = _admission_receipt(issue_id)
    with protected_pr_lock(home) as files, _locked_tracker_claims(home):
        receipt = files.read_json(name)
        _require_active_admission(claims, record, receipt)
        if (receipt["stage"] != "launching" or _admission_pointer(home, issue_id) != receipt["launch_run"]
                or (worker.issue_id, worker.attempt) != (issue_id, record.attempt)
                or worker.phase not in {"spawned", "admission_uncertain", LEAF_ADMISSION_TIMEOUT}
                or (worker.phase == LEAF_ADMISSION_TIMEOUT and worker.admission_timeout_lock != receipt["lock"])):
            raise ClaimAdmissionUncommitted("worker state does not match the protected launch")
        receipt = {**receipt, "stage": "worker", "worker": WorklinkRunState.from_json(worker.to_json()).to_json()}
        files.replace_json(name, receipt)
        try:
            _publish_worker_handoff(home, files, issue_id, receipt)
        except OSError:
            # An unlink can succeed before its directory sync fails. Keep the
            # exact receipt available to the caller retiring the acknowledged worker.
            try:
                files.read_json(name)
            except FileNotFoundError:
                files.replace_json(name, receipt)
            raise


def _retire_claiming_pointer(home: Path, claims: ChainlinkClaims, issue_id: int, receipt: dict) -> None:
    if issue_id in claims._active_worklink_lock_ids(require_identity=True):
        if claim_lock_identity(claims, issue_id) != receipt["lock"] or not claims.release_issue(issue_id):
            raise ClaimAdmissionUncommitted("tracker did not release the exact admission reservation")
    if issue_id in claims._active_worklink_lock_ids(require_identity=True):
        raise ClaimAdmissionUncommitted("admission reservation is still present")
    _clear_admission_pointer(run_state_path(home, issue_id))


def retire_ordinary_admission(home: Path, claims: ChainlinkClaims, record: ClaimRecord) -> bool:
    """Retire an observed terminal result without changing its accounting."""
    issue_id = record.issue_id
    name = _admission_receipt(issue_id)
    with protected_pr_lock(home) as files, _locked_tracker_claims(home):
        receipt = files.read_json(name)
        _require_active_admission(claims, record, receipt)
        if receipt["stage"] != "reserved" or _admission_pointer(home, issue_id) != receipt["run"]:
            raise ClaimAdmissionUncommitted("terminal admission has no proof of quiescence")
        files.replace_json(name, {**receipt, "stage": "retiring"})
        _retire_claiming_pointer(home, claims, issue_id, receipt)
        _retire_admission_journal(files, issue_id)
    return True


def reconcile_ordinary_admission(
    home: Path, claims: ChainlinkClaims, issue_id: int, *, reobserve: bool = False,
) -> Literal["settled", "worker"] | None:
    """Replay admission under the issue resource lock, never inferring launch liveness.

    A journal left at ``sent`` has no verified tracker outcome. Automatic replay
    keeps refusing it; ``reobserve`` (the operator's ``reconcile-admission``)
    re-reads the tracker and settles an absent claim, or rolls back a present one.
    """
    from .ci_recovery import latest_ci_claim, same_ci_claim
    from .claims import AttemptBudget, claim_records_from_comments

    key = str(issue_id)
    name = _admission_receipt(issue_id)
    intent_name = _admission_intent(issue_id)
    with protected_pr_lock(home, create=False) as files:
        if files is None:
            return None
        source = name
        try:
            receipt = files.read_json(name)
        except FileNotFoundError:
            source = intent_name
            try:
                receipt = files.read_json(intent_name)
            except FileNotFoundError:
                return None
        stage = receipt.get("stage", "reserved")
        if stage == "sent":
            if not reobserve:
                raise ClaimSendUnresolved(issue_id, "aborted admission has no verified tracker outcome")
            with _locked_tracker_claims(home):
                outcome, lock, detail = _observe_claim_send(claims, issue_id, receipt)
            _log_best_effort("worklink_claim_send_reobserved", issue_id=issue_id, outcome=outcome,
                             detail=detail, recovery=True)
            if outcome == "unresolved":
                raise ClaimSendUnresolved(issue_id, f"aborted admission has no verified tracker outcome: {detail}")
            # Record the observed outcome, then replay it as an ordinary aborted
            # admission: absent settles like "prepared"; present rolls back.
            receipt = ({**receipt, "stage": "prepared"} if outcome == "absent"
                       else {**receipt, "stage": "reserved", "lock": lock})
            files.replace_json(source, receipt)
            stage = receipt["stage"]
        record = None
        if receipt["claim"] is not None:
            [record] = claim_records_from_comments([receipt["claim"]])
        if record is not None and record.issue_id != issue_id:
            raise ClaimAdmissionUncommitted("admission receipt has a different issue")
        if stage == "worker":
            with _locked_tracker_claims(home):
                if record is None or receipt["worker"]["attempt"] != record.attempt:
                    raise ClaimAdmissionUncommitted("worker handoff does not match the admitted attempt")
                _require_active_admission(claims, record, receipt)
                _publish_worker_handoff(home, files, issue_id, receipt)
            return "worker"
        if stage == "launching":
            raise ClaimAdmissionUncommitted("worker launch could not be verified")
        pointer = run_state_path(home, issue_id)
        retained_json = _admission_pointer(home, issue_id)
        untouched_pointer = stage == "prepared" and retained_json == receipt.get("previous_run")
        if retained_json not in (None, receipt["run"], receipt.get("launch_run")) and not untouched_pointer:
            raise ClaimAdmissionUncommitted("aborted admission run pointer has changed")
        if stage == "prepared":
            if not untouched_pointer:
                _clear_admission_pointer(pointer)
            files.remove_json(intent_name)
            return "settled"
        if stage not in {"reserved", "retiring"} or receipt["lock"] is None:
            raise ClaimAdmissionUncommitted("aborted admission has no verified tracker outcome")
        with _locked_tracker_claims(home):
            latest = latest_ci_claim(claims, issue_id)
            published = record is not None and same_ci_claim(latest, record)
            if stage == "retiring":
                if not published:
                    raise ClaimAdmissionUncommitted("terminal admission claim has changed")
                _retire_claiming_pointer(home, claims, issue_id, receipt)
                _retire_admission_journal(files, issue_id)
                return "settled"
            if not published and (claim_identity(latest) if latest is not None else None) != receipt.get("prior_claim"):
                raise ClaimAdmissionUncommitted("aborted admission claim has changed")
            labels = set(receipt["labels"])
            budget = AttemptBudget(**receipt["budget"])
            held = issue_id in claims._active_worklink_lock_ids(require_identity=True)
            observed = claims._issue_labels(issue_id, strict=True)
            history = claims._issue_comments(issue_id, strict=True)
            lifecycle = {"worklink:ready", "worklink:in-progress"}
            if ((held and claim_lock_identity(claims, issue_id) != receipt["lock"])
                    or observed - lifecycle != labels - lifecycle):
                raise ClaimAdmissionUncommitted("aborted admission reservation or lifecycle has changed")
            if claims.attempt_budget(history) != budget:
                if not published:
                    raise ClaimAdmissionUncommitted("attempt accounting changed independently of this admission")
                marker = ShutdownAbortRecord(
                    issue_id, record.attempt, record.agent_id, record.claimed_at, datetime.now(timezone.utc),
                ).to_comment()
                if claims.attempt_budget([*history, marker]) != budget:
                    raise ClaimAdmissionUncommitted("aborted admission cannot restore its attempt budget")
                claims._run("issue", "comment", key, marker)
            for label in sorted(labels - observed):
                claims._run("issue", "label", key, label)
            for label in sorted(observed - labels):
                claims._run("issue", "unlabel", key, label)
            if (claims._issue_labels(issue_id, strict=True) != labels
                    or claims.attempt_budget(claims._issue_comments(issue_id, strict=True)) != budget):
                raise ClaimAdmissionUncommitted("tracker did not confirm the restored lifecycle and attempt budget")
            _retire_claiming_pointer(home, claims, issue_id, receipt)
        if (waiter := receipt.get("waiter")) is not None:
            with locked_pr_ledger(files) as ledger:
                current = ledger["issues"].get(key)
                if current is None or current["sequence"] >= waiter["sequence"]:
                    ledger["issues"][key] = {**waiter, "expires": max(
                        int(time.time()) + 300, waiter["expires"], current["expires"] if current else 0,
                    )}
        _retire_admission_journal(files, issue_id)
    return "settled"


def claim_ordinary_issue(
    home: Path, claims: ChainlinkClaims, issue_id: int, comments: Sequence[str], *,
    labels: Sequence[str], issue_title: str, cap: int | None, before_claim: Callable[[], WorklinkRunState | None],
) -> ClaimResult:
    """Arbitrate before the real claim; a successful issue is only counted there."""
    from .ci_recovery import latest_ci_claim

    result = None
    intent = None
    key = str(issue_id)
    name = _admission_receipt(issue_id)
    intent_name = _admission_intent(issue_id)
    managed_launch = False

    try:
        with protected_pr_lock(home) as files, locked_pr_ledger(files) as state:
            refusal = protected_leaf_claim_refusal(state, issue_id)
            if refusal is not None:
                state["issues"].pop(key, None)
                return ClaimResult(False, reason=refusal)
            limit = None
            if cap is not None:
                arm_issue(state, issue_id, expires=int(time.time()) + 300)
                if next_ready_owner(state) != ("issue", key):
                    return ClaimResult(False, reason="worklink_admission_wait")
                limit = cap - charged_pr_slots(state)
                if limit <= 0:
                    return ClaimResult(False, reason="worklink_admission_wait")

            def authorize_claim() -> None:
                nonlocal intent, managed_launch
                # claim_issue invokes this with its tracker mutex held.
                token = _CLAIM_CRITICAL_SECTION.set(True)
                try:
                    if limit is not None and len(local_issue_claim_ids(state, claims) - {issue_id}) >= limit:
                        raise _OrdinaryCapacityDeferred
                    prior = latest_ci_claim(claims, issue_id)
                    snapshot = {
                        "claim": None, "lock": None, "stage": "prepared",
                        "prior_claim": claim_identity(prior) if prior is not None else None,
                        "labels": sorted(claims._issue_labels(issue_id, strict=True)),
                        "budget": dataclasses.asdict(claims.attempt_budget(claims._issue_comments(issue_id, strict=True))),
                    }
                finally:
                    _CLAIM_CRITICAL_SECTION.reset(token)
                for artifact in (intent_name, name):
                    try:
                        files.read_json(artifact)
                    except FileNotFoundError:
                        continue
                    raise ClaimAdmissionUncommitted("another unlaunched admission is retained")
                claiming = before_claim()
                managed_launch = claiming is not None
                retained = load_run_state(home, issue_id)
                snapshot["previous_run"] = retained.to_json() if retained is not None else None
                snapshot["run"] = claiming.to_json() if claiming is not None else snapshot["previous_run"]
                snapshot["waiter"] = state["issues"].get(key) if cap is not None else None
                intent = snapshot
                files.replace_json(intent_name, snapshot)
                if claiming is not None:
                    _save_admission_pointer(home, claiming)

            def reserve(lock: dict | None) -> None:
                # Callers hold the claim critical section.
                nonlocal intent
                if lock is None:
                    raise ClaimAdmissionUncommitted("tracker did not expose the acquired reservation identity")
                acquired = {**intent, "stage": "reserved", "lock": lock}
                try:
                    files.replace_json(intent_name, acquired)
                except OSError:
                    # Preserve the exact acknowledgement for rollback even
                    # when the first receipt write failed.
                    try:
                        files.replace_json(name, acquired)
                    except OSError:
                        if claim_lock_identity(claims, issue_id) != lock or not claims.release_issue(issue_id):
                            raise ClaimAdmissionUncommitted("unrecorded reservation could not be released")
                        intent = {**intent, "stage": "prepared"}
                        files.replace_json(intent_name, intent)
                    raise
                intent = acquired

            def tracker(args):
                nonlocal intent
                operation = tuple(args[1:4])
                effect = operation in {("locks", "claim", key), ("locks", "steal", key)}
                claim_send = operation == ("locks", "claim", key)
                if effect:
                    if intent is None or intent["stage"] != "prepared":
                        raise ClaimAdmissionUncommitted("tracker reservation has no prepared admission")
                    sent = {**intent, "stage": "sent"}
                    if claim_send:
                        # The reservation this send may create must be
                        # distinguishable from one that already existed.
                        token = _CLAIM_CRITICAL_SECTION.set(True)
                        try:
                            sent["prior_lock"] = _issue_lock_entry(claims, issue_id)
                        except (OSError, RuntimeError, ValueError, TypeError):
                            sent["prior_lock"] = _UNOBSERVED_LOCK
                        finally:
                            _CLAIM_CRITICAL_SECTION.reset(token)
                    files.replace_json(intent_name, sent)
                    intent = sent
                lifecycle_write = (len(operation) == 3 and operation[0] == "issue" and operation[2] == key
                                   and operation[1] in {"unlabel", "label", "comment"})
                if intent is not None and intent["stage"] == "sent" and (
                    lifecycle_write or operation == ("locks", "release", key)
                ):
                    raise ClaimAdmissionUncommitted("tracker lifecycle has no exact acquired reservation")
                if (operation == ("locks", "release", key) and intent is not None
                        and (intent["lock"] is None or claim_lock_identity(claims, issue_id) != intent["lock"])):
                    raise ClaimAdmissionUncommitted("tracker release does not match the acquired reservation")
                if (intent is not None and operation == ("issue", "comment", key)
                        and args[-1].startswith(CLAIM_PREFIX)):
                    # Persist the exact prospective comment before sending it.
                    intent = {**intent, "claim": args[-1]}
                    files.replace_json(intent_name, intent)
                try:
                    response = claims.runner(args)
                except FileNotFoundError:
                    if effect:
                        intent = {**intent, "stage": "prepared"}
                        files.replace_json(intent_name, intent)
                    raise
                if effect and _is_git_contention(response):
                    # Git contention in Chainlink's lock store is a refusal
                    # with no effect (#313): re-prepare so the bounded
                    # contention retry, or a clean deferral, can follow.
                    intent = {**intent, "stage": "prepared"}
                    files.replace_json(intent_name, intent)
                    return response
                if claim_send and response.returncode != 0:
                    # Any other refusal proves nothing about the reservation:
                    # re-observe the tracker rather than assume (D2).
                    token = _CLAIM_CRITICAL_SECTION.set(True)
                    try:
                        outcome, lock, detail = _observe_claim_send(claims, issue_id, intent)
                        _log_best_effort("worklink_claim_send_reobserved", issue_id=issue_id, outcome=outcome,
                                         detail=detail, returncode=response.returncode)
                        if outcome == "present":
                            reserve(lock)
                    finally:
                        _CLAIM_CRITICAL_SECTION.reset(token)
                    if outcome == "absent":
                        intent = {**intent, "stage": "prepared"}
                        files.replace_json(intent_name, intent)
                    if outcome != "present":
                        # Unresolved keeps "sent" for operator re-observation.
                        return response
                    # A confirmed reservation proceeds exactly as an acquired one.
                    return subprocess.CompletedProcess(list(args), 0, "", "")
                if not effect or response.returncode != 0:
                    return response
                if "already hold" in ((response.stdout or "") + (response.stderr or "")).lower():
                    intent = {**intent, "stage": "prepared"}
                    files.replace_json(intent_name, intent)
                    return response
                token = _CLAIM_CRITICAL_SECTION.set(True)
                try:
                    reserve(claim_lock_identity(claims, issue_id))
                finally:
                    _CLAIM_CRITICAL_SECTION.reset(token)
                return response

            # Shared arbitration replaces both the old cap and its issue-ID
            # ordering, but still uses actual Chainlink reservation and labels.
            producer = copy(claims)
            producer.runner = tracker
            try:
                result = producer.claim_issue(issue_id, comments, labels=labels, issue_title=issue_title,
                                              before_claim=authorize_claim)
            except _OrdinaryCapacityDeferred:
                return ClaimResult(False, reason="worklink_admission_wait")
            if result.claimed:
                if intent is None or intent["stage"] != "reserved" or intent["claim"] != result.record.to_comment():
                    raise ClaimAdmissionUncommitted("tracker admission has no exact protected receipt")
                files.replace_json(name, intent)
                state["remote_claims"].pop(key, None)
                state["last_admitted_class"] = "issue"
                state["issues"].pop(key, None)
            elif intent is None and result.reason != "claim_contention_deferred":
                state["issues"].pop(key, None)
        if result.claimed:
            if not managed_launch:
                with protected_pr_lock(home) as files:
                    _retire_admission_journal(files, issue_id)
        elif intent is not None:
            if result.attempts_exhausted:
                with protected_pr_lock(home) as files:
                    if intent["run"] != intent["previous_run"]:
                        _clear_admission_pointer(run_state_path(home, issue_id))
                    files.remove_json(intent_name)  # Normal budget exhaustion already retired the claim.
            elif reconcile_ordinary_admission(home, claims, issue_id) != "settled":
                raise ClaimAdmissionUncommitted("tracker admission has no exact recovery proof")
        return result
    except Exception as exc:
        # claim_issue defers clean pre-reservation contention itself; any
        # contention exhaustion that escapes came after a tracker effect and is
        # no clean deferral (#313). Unless an exact rollback settles it, the
        # original failure escalates as an operator incident, and any journal
        # stays for recovery. (No journal means no claiming pointer was written.)
        escalate = isinstance(exc, _ChainlinkContentionExhausted)
        if intent is not None:
            try:
                settled = (reconcile_ordinary_admission(home, claims, issue_id) == "settled"
                           or intent["stage"] == "prepared")
            except (OSError, RuntimeError, ValueError, KeyError, TypeError) as recovery_exc:
                if not escalate:
                    raise ClaimAdmissionUncommitted("claim retained after protected admission failure") from exc
                _log_best_effort("worklink_admission_recovery_wait", issue_id=issue_id, reason=str(recovery_exc))
                settled = False
            if settled:
                return ClaimResult(False, reason="protected_admission_deferred")
            if not escalate:
                raise ClaimAdmissionUncommitted("claim retained without a durable admission receipt") from exc
        raise


def observe_ci_reservation(home: Path, claims: ChainlinkClaims, record: ClaimRecord) -> dict | None:
    """Pair a hosted-CI checkpoint with the exact live tracker reservation."""
    from .ci_recovery import latest_ci_claim, same_ci_claim

    try:
        with _locked_tracker_claims(home):
            lock = claim_lock_identity(claims, record.issue_id)
            if lock is not None and same_ci_claim(latest_ci_claim(claims, record.issue_id), record):
                return {"claim": claim_identity(record), "lock": lock}
    except (OSError, ValueError, RuntimeError):
        pass  # A valid hosted checkpoint need not prove that its reservation is free.
    return None


def acquire_ordinary_ci_slot(home: Path, claims: ChainlinkClaims, record: ClaimRecord, *, cap: int) -> bool:
    """Apply the shared arbiter only when hosted CI requests local repair."""
    from .ci_recovery import latest_ci_claim, same_ci_claim

    issue_id = record.issue_id
    key = str(issue_id)
    try:
        with pr_ledger_transaction(home) as state, _locked_tracker_claims(home):
            run = load_run_state(home, issue_id)
            remote = state["remote_claims"].get(key)
            if (run is None or run.issue_id != issue_id or run.attempt != record.attempt
                    or run.handle_substrate != "controller" or run.phase not in {"ci_wait", "ci_slot_wait"}):
                raise PRControlError("CI repair admission lost its exact claim or wait state")
            arm_issue(state, issue_id, expires=int(time.time()) + 300)
            try:
                if (not claims._lock_still_held_by(record)
                        or not same_ci_claim(latest_ci_claim(claims, issue_id), record)
                        or (remote is not None and (
                            claim_identity(record) != remote["claim"]
                            or claim_lock_identity(claims, issue_id) != remote["lock"]
                        ))):
                    raise PRControlError("CI repair admission lost its exact claim or wait state")
                if (next_ready_owner(state) != ("issue", key)
                        or len(local_issue_claim_ids(state, claims, require_lock_table=True) - {issue_id})
                        + charged_pr_slots(state) >= cap):
                    return False
                repair = dataclasses.replace(run, phase="ci_repair")
                binding = state["leaf_bindings"].get(f"{issue_id}/{record.attempt}")
                if binding is not None:
                    lock = claim_lock_identity(claims, issue_id)
                    if lock is None or binding.get("payload", {}).get("lock_identity") != lock:
                        raise PRControlError("CI repair charge lost the protected checkpoint reservation")
                    binding["charged_before_launch"] = {
                        "wait": run.to_json(), "repair": repair.to_json(),
                        "claim": claim_identity(record), "lock": lock, "started": False,
                    }
            except _LockTableUnavailable:
                return claims._defer_ci_slot_for_lock_table(home, run)
            # Keep the remote reservation and queue position until every
            # admission read, including the protected charge check, succeeds.
            state["remote_claims"].pop(key, None)
            state["last_admitted_class"] = "issue"
            state["issues"].pop(key, None)
        # The exact reservation is already charged. A failed write cannot
        # authorize local work or make the reservation invisible to admission.
        save_run_state(home, repair)
        return True
    except BaseException:
        cancel_issue_waiter(home, issue_id)
        raise


def start_ordinary_ci_repair(home: Path, record: ClaimRecord) -> None:
    """After this write, a missing worker receipt does not prove no launch."""
    with pr_ledger_transaction(home) as ledger:
        binding = ledger["leaf_bindings"].get(f"{record.issue_id}/{record.attempt}")
        if binding is None:
            return
        charge = binding.get("charged_before_launch")
        run = load_run_state(home, record.issue_id)
        if (charge is None or charge["started"] or charge["claim"] != claim_identity(record)
                or run is None or run.to_json() != charge["repair"]):
            raise PRControlError("CI repair launch has no exact unstarted charge")
        charge["started"] = True


def _attempt_is_active(
    child: Path, records: Sequence[object] = (), *, now: datetime | None = None,
) -> bool:
    resolved = child.resolve()
    now = now or datetime.now(timezone.utc)
    for candidate in records:
        matches_attempt = (
            f"{getattr(candidate, 'issue_id', None)}-"
            f"{getattr(candidate, 'attempt', None)}" == child.name
        )
        sandbox = getattr(candidate, "sandbox", None)
        if not isinstance(sandbox, str):
            continue
        resolved_sandbox = Path(sandbox).resolve()
        if resolved_sandbox != resolved and resolved not in resolved_sandbox.parents:
            continue
        phase = getattr(candidate, "controller_phase", None)
        if phase == "published-with-controller-error" and (
            getattr(getattr(candidate, "status", None), "pr_url", None) is not None
        ):
            return True  # Operator evidence is never TTL-prunable.
        if phase in LIVE_CONTROLLER_PHASES and not factory_process_is_verified_dead(candidate):
            return True
        if phase not in LIVE_CONTROLLER_PHASES | RETAINED_CONTROLLER_PHASES:
            return True
        status = getattr(candidate, "status", None)
        if factory_run_still_going(candidate, status, now=now):
            return True
        stopped = factory_run_stopped_since(candidate, status)
        if (
            matches_attempt and stopped is not None
            and now < stopped + timedelta(seconds=FACTORY_STOP_GRACE_S)
        ):
            return True
        if status is not None and status.is_parked:
            return True
        if status is not None and status.is_terminal:
            continue
        if not factory_process_is_verified_dead(candidate):
            return True
    return False


def _attempt_held_by_factory_observation(
    child: Path,
    records: Sequence[object],
    *,
    now: datetime,
    retention_s: int,
) -> bool:
    """Give a verified-dead, non-parked factory its recovery window after its last write."""
    resolved = child.resolve()
    held: tuple[object, datetime] | None = None
    for record in records:
        if f"{getattr(record, 'issue_id', None)}-{getattr(record, 'attempt', None)}" != child.name:
            continue
        sandbox = getattr(record, "sandbox", None)
        if not isinstance(sandbox, str):
            continue
        resolved_sandbox = Path(sandbox).resolve()
        if resolved_sandbox != resolved and resolved not in resolved_sandbox.parents:
            continue
        phase = getattr(record, "controller_phase", None)
        status = getattr(record, "status", None)
        if (
            phase not in LIVE_CONTROLLER_PHASES | RETAINED_CONTROLLER_PHASES
            or status is None
            or status.status is None
            or status.is_terminal
            or status.is_parked
            or not factory_process_is_verified_dead(record)
        ):
            continue
        observed_at = getattr(record, "observed_at", None)
        try:
            observed = datetime.fromisoformat(observed_at) if observed_at else None
            if observed is None or observed.tzinfo is None or observed.utcoffset() is None:
                raise ValueError("missing or unparseable observation time")
        except (TypeError, ValueError):
            # The checkout-age gate has already passed; legacy records retain
            # the original mtime-only policy rather than inventing a new clock.
            try:
                log_event_sync(
                    "worklink_attempt_retention_clock_fallback",
                    issue_id=record.issue_id,
                    run_id=record.run_id,
                )
            except RuntimeError:
                pass
            continue
        prunable_after = observed + timedelta(seconds=retention_s)
        if now < prunable_after and (held is None or prunable_after > held[1]):
            held = (record, prunable_after)
    if held is None:
        return False
    record, prunable_after = held
    try:
        log_event_sync(
            "worklink_attempt_checkout_retained",
            issue_id=record.issue_id,
            run_id=record.run_id,
            attempt=record.attempt,
            phase=record.controller_phase,
            status=record.status.status,
            prunable_after=prunable_after.isoformat(),
        )
    except RuntimeError:
        pass
    return True


def prune_stale_attempt_checkouts_for_home(
    home: Path,
    *,
    repo: Path | str | None = None,
    runner: Callable[[Sequence[str]], subprocess.CompletedProcess[str]] | None = None,
) -> list[Path]:
    """Prune retained Worklink attempt checkouts past the reaper TTL (#613).

    The claim reaper recovers Chainlink labels/locks, but failed or blocked
    local attempts intentionally leave their checkout on disk for autopsy.  Run
    the filesystem prune on the same TTL. Non-archived factory control planes
    are held until explicit operator archival, regardless of age or incidents.
    If no Worklink repo is configured, return silently; homes can opt into claim
    reaping before they opt into autonomous dispatch.

    Factory controllers exclude reclamation through a cross-process interlock;
    abandoned records are evaluated only after acquiring it and rereading state.
    """
    defaults = worklink_defaults(home)
    repo_raw = repo or os.environ.get("WORKLINK_REPO") or os.environ.get("MIMIR_WORKLINK_REPO")
    if not repo_raw:
        return []
    run = runner or _home_runner(home)
    # Reclaim outputs independently of checkout TTL and preservation holds.
    from .build_outputs import retained_build_outputs

    try:
        retained_build_outputs(home, Path(repo_raw), remove=True, runner=runner)
    except Exception as exc:  # Build-output cleanup is independent of checkout TTL.
        _log_best_effort("worklink_build_outputs_cleanup_failed", reason=str(exc))
    with factory_checkout_interlock(home, pruning=True) as acquired, _claim_mutex(home):
        if not acquired:
            return []
        try:
            listing = list_factory_records(home)
            archived_listing = list_factory_records(home, archived=True)
        except Exception:
            return []
        if listing.failures:
            return []
        # Legacy archives may be unreadable without invalidating other attempts.
        # Use only the filename for containment, never unvalidated record bytes.
        unreadable_archive_attempts: set[str] = set()
        unidentified_archive_failure = False
        for failure in archived_listing.failures:
            match = re.fullmatch(
                r"(?:chainlink-)?([0-9]+)-attempt-([0-9]+)(?:-[0-9]+)?\.json",
                failure.path.name,
            )
            if match is None:
                unidentified_archive_failure = True
            else:
                unreadable_archive_attempts.add(f"{int(match[1])}-{int(match[2])}")
        factory_records = listing.records
        retained_run_paths = {
            Path(state.checkout).resolve() for state in list_run_states(home) if state.checkout
        }
        from .ci_recovery import retained_checkouts
        try:
            retained_run_paths.update(retained_checkouts(home))
        except (OSError, ValueError, KeyError, TypeError):
            return []  # Unreadable ownership cannot authorize pruning.
        records = {Path(record.checkout).resolve(): record for record in list_orphan_block_records(home)}
        now = datetime.now(timezone.utc)
        pruned = prune_attempt_checkouts(
            Path(repo_raw),
            older_than=timedelta(seconds=defaults.reaper_ttl_s),
            now=now,
            is_active=lambda child: (
                _report_reclaimed_attempt(child)
                or _hold_retained_factory_attempt(child, factory_records)
                or child.resolve() in retained_run_paths
                or _attempt_is_active(child, factory_records, now=now)
                or _attempt_held_by_factory_observation(
                    child,
                    factory_records,
                    now=now,
                    retention_s=defaults.factory_resumable_retention_s,
                )
            ),
            can_prune=lambda child: (
                (record := records.get(child.resolve())) is None
                or record.publication_outcome != "determined-unpublished"
            ),
            prepare_prune=lambda child: (
                _preserve_before_prune(home, Path(repo_raw), child, factory_records,
                                       run=run, defaults=defaults)
                or _prepare_factory_runtime_prune(
                    child, factory_records,
                    archived_factory_records=archived_listing.records,
                    archived_record_unreadable=child.name in unreadable_archive_attempts,
                    unidentified_archive_failure=unidentified_archive_failure,
                )
            ),
        )
        for child in pruned:
            record = records.get(child.resolve())
            if record is not None and record.publication_outcome == "undetermined":
                _clear_pruned_orphan_block(home, record, run=run)
        _prune_preserved_for_closed_issues(home, Path(repo_raw), run=run)
        return pruned


def prune_stale_pr_remediation_checkouts_for_home(home: Path) -> tuple[int, int]:
    """Sweep repair namespaces using durable ownership, even after a restart."""
    from .pr_ownership import _read_ledger
    from .pr_publish import owner_lock

    @contextmanager
    def unowned(path: Path, number: int) -> Iterator[bool]:
        # A new owner cannot be admitted between this check and deletion.
        # Never wait on an owner lock while holding the ledger lock: live
        # publishers take those locks in the reverse order.
        with protected_pr_lock(home, create=False, blocking=False) as files:
            # A repair could only have been admitted after a ledger write.
            # Missing durable state is not proof that its checkout is unowned.
            ledger = _read_ledger(files, require_existing=True)
            keys = set()
            for key, row in ledger["prs"].items():
                repo, _, pr = key.partition("#")
                if pr != str(number) or row["owner_kind"] != "pr":
                    continue
                if path.parent.name in (
                    pr_remediation_namespace(repo, row["owner_id"]),
                    pr_remediation_namespace(repo, None),  # older, repository-scoped allocations
                ):
                    if row["phase"] != "terminal":
                        yield False  # Includes parked CI and unverified builder cleanup.
                        return
                    keys.add(key)
            for delivery, source in ledger["deliveries"].items():
                key = source["key"]
                repo, _, pr = key.partition("#")
                if pr == str(number) and path.parent.name == pr_remediation_namespace(repo, delivery):
                    keys.add(key)
            with ExitStack() as locks:
                yield all(locks.enter_context(owner_lock(home, key)) for key in sorted(keys))

    try:
        cutoff = time.time() - worklink_defaults(home).reaper_ttl_s
        return prune_pr_remediation_checkouts(cutoff=cutoff, unowned=unowned)
    except (OSError, RuntimeError, ValueError):
        return 0, 0


def _hold_retained_factory_attempt(child: Path, records: Sequence[FactoryRunRecord]) -> bool:
    record = retained_factory_record_for_attempt(child, records)
    if record is None:
        return False
    attempt_path = child.absolute()
    if attempt_path not in _factory_attempt_prune_holds:
        _factory_attempt_prune_holds.add(attempt_path)
        attempt = child.name.rsplit("-", 1)[-1]
        _log_best_effort(
            "worklink_factory_attempt_prune_held",
            attempt_path=str(attempt_path),
            issue_id=record.issue_id,
            run_id=record.run_id,
            attempt=int(attempt) if attempt.isdecimal() else record.attempt,
            reason="factory record is not archived; archive-factory-run is required",
        )
    return True


def _log_best_effort(event: str, **fields: Any) -> None:
    try:
        log_event_sync(event, **fields)
    except Exception:  # noqa: BLE001 - telemetry must not change the prune outcome
        pass


def _comment_best_effort(run: Callable[[Sequence[str]], Any], issue_id: int, text: str) -> None:
    try:
        run([chainlink_bin(), "issue", "comment", str(issue_id), text])
    except Exception:  # noqa: BLE001 - reporting must not change the prune outcome
        pass


def _preserve_before_prune(
    home: Path, repo: Path, child: Path, factory_records: Sequence[object], *,
    run: Callable[[Sequence[str]], Any], defaults: Any,
) -> bool:
    """Backstop for attempts whose run never reached its own preservation (#2114).

    Runs only once an attempt is about to be pruned. Always returns False so the
    prune decision stays with the existing hooks; preservation never blocks it.
    """
    from .preserved import (
        attempt_numbers, preserve_retained_attempt, preserved_line, prune_preserved,
    )

    numbers = attempt_numbers(child.name)
    if numbers is None:
        return False
    issue_id, attempt = numbers
    try:
        preserved = preserve_retained_attempt(
            home=home, trusted_repo=repo, attempt_dir=child, factory_records=factory_records,
            default_base=defaults.base_branch, runner=lambda args: run(list(args)),
            reason_if_unknown="retained attempt reached the prune TTL without a recorded outcome",
        )
        if preserved is None:
            return False
        _log_best_effort("worklink_attempt_preserved", issue_id=issue_id, attempt=attempt,
                         ref=preserved.ref, error=preserved.error, status=preserved.status,
                         failures=preserved.failures, omitted_paths=preserved.omitted_paths,
                         omitted_count=preserved.omitted_count, trigger="prune")
        _comment_best_effort(run, issue_id, preserved_line(preserved))
        pruned = prune_preserved(home, repo, issue_id, keep=defaults.preserved_attempts_keep,
                                 runner=lambda args: run(list(args)))
        if pruned:
            _log_best_effort("worklink_preserved_pruned", issue_id=issue_id, attempts=pruned)
    except Exception as exc:  # noqa: BLE001 - never blocks pruning
        _log_best_effort("worklink_preservation_failed", issue_id=issue_id,
                         attempt=attempt, error=str(exc), trigger="prune")
    return False


def _prune_preserved_for_closed_issues(
    home: Path, repo: Path, *, run: Callable[[Sequence[str]], Any],
) -> None:
    """A closed issue keeps no preserved attempts (#2114)."""
    from .preserved import prune_preserved

    root = home / "state" / "worklink" / "preserved"
    try:
        issues = sorted(int(path.name) for path in root.iterdir()
                        if path.is_dir() and path.name.isdigit())
    except OSError:
        return
    for issue_id in issues:
        try:
            shown = run([chainlink_bin(), "issue", "show", str(issue_id), "--json"])
            if getattr(shown, "returncode", 1) != 0:
                continue
            payload = json.loads(shown.stdout or "{}")
            if not isinstance(payload, dict) or payload.get("status") != "closed":
                continue
            pruned = prune_preserved(home, repo, issue_id, keep=0,
                                     runner=lambda args: run(list(args)))
            if pruned:
                _log_best_effort("worklink_preserved_pruned", issue_id=issue_id,
                               attempts=pruned, reason="issue_closed")
                _comment_best_effort(
                    run, issue_id,
                    f"WORKLINK_PRESERVED_PRUNED issue={issue_id} attempts={json.dumps(pruned)} "
                    "reason=issue_closed",
                )
        except Exception:  # noqa: BLE001 - retention is best effort per issue
            continue


def _prepare_factory_runtime_prune(
    child: Path, factory_records: Sequence[FactoryRunRecord], *,
    archived_factory_records: Sequence[FactoryRunRecord] = (),
    archived_record_unreadable: bool = False, unidentified_archive_failure: bool = False,
) -> bool:
    """Hold active records; only archived evidence can authorize runtime cleanup."""
    if _report_reclaimed_attempt(child):
        return False
    if _hold_retained_factory_attempt(child, factory_records):
        return False
    runtime = child / ".factory-runtime"
    attempt_path = child.resolve()
    # The same interlock protects the record read and this operation. An unknown
    # or unverified process is not authority to clear another run's store.
    matching = [
        record for record in (*factory_records, *archived_factory_records)
        if Path(record.sandbox).parent.parent.parent.resolve() == child.resolve()
    ]
    def refuse(reason: str) -> bool:
        if _factory_runtime_prune_refusals.get(attempt_path) != reason:
            _factory_runtime_prune_refusals[attempt_path] = reason
            _log_best_effort(
                "worklink_factory_runtime_prune_refused",
                attempt_path=str(child), reason=reason,
            )
        return False

    def ready() -> bool:
        if _factory_runtime_prune_refusals.pop(attempt_path, None) is not None:
            _log_best_effort("worklink_factory_runtime_prune_ready", attempt_path=str(child))
        return True

    if any(not factory_process_is_verified_dead(record) for record in matching):
        return refuse("driver death is not verified")
    # No worker store means there is no descendant-owned runtime to clear.
    # Preserve the pre-existing verified-dead checkout TTL policy, including
    # legacy records whose children_reaped field defaults to False.
    if not runtime.exists() and not runtime.is_symlink():
        return ready()
    if archived_record_unreadable or (unidentified_archive_failure and not matching):
        return refuse("archived factory record unreadable")
    if not matching:
        return refuse("runtime has no authoritative factory record")
    if any(not getattr(record, "children_reaped", False) for record in matching):
        return refuse("specialist reaping is not verified; operator quiescence recovery required")
    try:
        from .factory_store import clear_prunable_runtime

        clear_prunable_runtime(child)
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        return refuse(f"runtime cleanup failed: {type(exc).__name__}: {exc}")
    return ready()


# Operator-only invocation of the unchanged resume validator, not a new root
# walk or a TTL-driven transfer. It pins checkout identity and retains all of
# #2275's private-boundary, owner, no-follow and preflight checks.
_RECLAIMED_ATTEMPT_RESTORE_SCRIPT = (
    "import os, sys; from pathlib import Path; "
    "from mimir_cultivate.worklink.identities import get_identities; "
    "from mimir_cultivate.worklink.worker_exec import _open_factory_checkout; "
    "p = Path(sys.argv[1]); issue, attempt = map(int, p.name.split('-')); "
    "c = p / 'checkout'; s = c.lstat(); "
    "fd = _open_factory_checkout(dict(path=str(c), issue=issue, attempt=attempt, "
    "run_uid=get_identities().worklink_uid, device=s.st_dev, inode=s.st_ino), "
    "restore_retained=True); os.close(fd)"
)


def _report_reclaimed_attempt(child: Path) -> bool:
    """Hold and diagnose init-reclaimed barriers, never authorize a root repair.

    Only inspect the boundary itself, not private descendants. This is a
    conservative diagnostic: mixed or otherwise unsafe trees must still pass
    the existing resume validator before an operator can restore them.
    """
    from .identities import get_identities

    try:
        boundary = child.lstat()
        identities = get_identities()
    except (OSError, RuntimeError):
        return False
    if not (
        stat.S_ISDIR(boundary.st_mode)
        and boundary.st_uid == identities.mimir_uid
        and boundary.st_gid != identities.worklink_gid
        and stat.S_IMODE(boundary.st_mode) == 0o2750
    ):
        return False
    attempt_path = child.absolute()
    if attempt_path not in _reclaimed_attempt_reports:
        _reclaimed_attempt_reports.add(attempt_path)
        command = shlex.join([
            "docker", "compose", "--env-file", "compose.env", "run", "--rm",
            "--no-deps", "--user", "root", "--entrypoint", "python", "agent",
            "-I", "-B", "-c", _RECLAIMED_ATTEMPT_RESTORE_SCRIPT, str(attempt_path),
        ])
        _log_best_effort(
            "reclaimed_attempt_needs_operator", attempt_path=str(attempt_path),
            remediation=(
                "Stop the agent/daemon and all workers; back up this attempt. "
                "From the deployment directory, restore using the validated private-tree "
                f"repair:\n{command}\nRestart the agent only after successful repair. "
                "If validation refuses, keep the backup and investigate; do not chown -R. "
                "Retained sessions can instead use resume-session with --attempt and "
                "--confirm-quiescent, which performs the same validated restore."
            ),
        )
    return True


def recover_factory_runtime(
    home: Path, attempt: Path, *, operator_confirmed_quiescent: bool = False,
) -> None:
    """Operator-only store cleanup, never an automatic TTL override.

    Confirmation means all driver/specialist and external store users have been
    stopped. It is not inferred from age, PID death, or a WAL checkpoint. Do not
    persist a synthetic children_reaped acknowledgement on the retained record.
    """
    if operator_confirmed_quiescent is not True:
        raise RuntimeError("explicit operator quiescence confirmation is required")
    with factory_checkout_interlock(home, pruning=True) as acquired, _claim_mutex(home):
        if not acquired:
            raise RuntimeError("factory checkout maintenance is busy")
        listing = list_factory_records(home)
        if listing.failures:
            raise RuntimeError("factory records could not be verified")
        matching = [record for record in listing.records
                    if Path(record.sandbox).parent.parent.parent.resolve() == attempt.resolve()]
        if not matching or any(not factory_process_is_verified_dead(record) for record in matching):
            raise RuntimeError("factory runtime recovery requires matching records and verified driver death")
        from .factory_store import clear_prunable_runtime

        clear_prunable_runtime(attempt)
        (attempt / ".factory-runtime").rmdir()
        log_event_sync("worklink_factory_runtime_operator_cleared", attempt_path=str(attempt))


def _clear_pruned_orphan_block(
    home: Path,
    record: OrphanBlockRecord,
    *,
    run: Callable[[Sequence[str]], subprocess.CompletedProcess[str]],
) -> bool:
    """Clear only the block whose latest block comment belongs to this attempt."""
    current = load_orphan_block_record(home, record.issue_id)
    if current != record:
        return False
    shown = run([chainlink_bin(), "issue", "show", str(record.issue_id), "--json"])
    if shown.returncode != 0:
        return False
    try:
        payload = json.loads(shown.stdout or "{}")
    except json.JSONDecodeError:
        return False
    labels = {
        str(label.get("name")) if isinstance(label, dict) else str(label)
        for label in payload.get("labels") or ()
    }
    comments: list[str] = []
    for item in payload.get("comments") or ():
        if isinstance(item, str):
            comments.append(item)
        elif isinstance(item, dict):
            text = item.get("content") or item.get("text") or item.get("body")
            if text:
                comments.append(str(text))
    latest_block = next(
        (comment for comment in reversed(comments) if comment.startswith("WORKLINK_BLOCKED")),
        None,
    )
    if "worklink:blocked" not in labels:
        clear_orphan_block_record(home, record.issue_id)
        return True
    if latest_block != record.comment:
        return False
    unlabel = run(
        [chainlink_bin(), "issue", "unlabel", str(record.issue_id), "worklink:blocked"]
    )
    if unlabel.returncode != 0:
        return False
    ready = run([chainlink_bin(), "issue", "label", str(record.issue_id), "worklink:ready"])
    if ready.returncode != 0:
        run([chainlink_bin(), "issue", "label", str(record.issue_id), "worklink:blocked"])
        return False
    clear_orphan_block_record(home, record.issue_id)
    try:
        log_event_sync(
            "worklink_orphan_block_cleared",
            issue_id=record.issue_id,
            attempt=record.attempt,
            checkout=record.checkout,
            reason="undetermined checkout pruned",
            resulting_label="worklink:ready",
        )
    except RuntimeError:
        # Direct maintenance invocations can run before the process event logger.
        pass
    return True


def report_foreign_owned_git_objects_for_home(
    home: Path,
    *,
    expected_uid: int,
    repo: Path | str | None = None,
) -> list[Path]:
    """Run the base-repository ownership check from periodic maintenance."""
    del home
    repo_raw = repo or os.environ.get("WORKLINK_REPO") or os.environ.get("MIMIR_WORKLINK_REPO")
    if not repo_raw:
        return []
    return report_foreign_owned_git_objects(
        Path(repo_raw),
        expected_uid=expected_uid,
        event_logger=log_event_sync,
    )


def reap_stale_claims_for_home(
    home: Path,
    *,
    agent_id: str | None = None,
    claims: ChainlinkClaims | None = None,
) -> ReapResult:
    """TTL-reaper entry point: recover claims whose worker died.

    Reads ``reaper_ttl_s`` from worklink.yaml and delegates discovery +
    staleness to :meth:`ChainlinkClaims.reap_home`. If a live config edit puts
    the TTL below its safe floor, emit an operator-visible event and use the
    floor for this pass; startup config loading rejects the same violation.
    """
    try:
        ttl_s = worklink_defaults(home).reaper_ttl_s
    except WorklinkDefaultsValidationError as exc:
        if exc.field != "reaper_ttl_s":
            raise
        try:
            log_event_sync(
                "worklink_reaper_misconfigured",
                configured_reaper_ttl_s=exc.configured_value,
                required_reaper_ttl_s=exc.required_value,
                action="using_required_ttl",
            )
        except Exception as log_exc:  # noqa: BLE001
            log.warning("could not emit worklink reaper config event: %s", log_exc)
        ttl_s = exc.required_value
    ttl = timedelta(seconds=ttl_s)
    cl = claims or make_claims(home, agent_id=agent_id)

    def record_reaped_incident(record: ClaimRecord, transition: str) -> None:
        from .dispatch_failures import dispatch_failure_state_dir, record_failure

        if _admission_retained(home, record.issue_id):
            raise ClaimAdmissionUncommitted("protected admission requires recovery")
        # The timeout reconciler can release the lock and remove its pointer
        # after the TTL reaper reads in-progress. Its credit outlives that race.
        if admission_timeout_credited(home, record.issue_id, record.attempt, record.agent_id, record.claimed_at):
            raise ClaimAdmissionUncommitted("session admission timeout owns this claim's recovery")
        state = load_run_state(home, record.issue_id)
        heartbeat = record.heartbeat_at or record.claimed_at
        record_failure(
            dispatch_failure_state_dir(home),
            issue_id=record.issue_id,
            attempt=record.attempt,
            exit_status=None,
            error=(
                "stale autonomous claim reaped after heartbeat expiry; "
                f"target worklink:{transition}"
            ),
            log_path=os.environ.get("WORKLINK_RUN_LOG"),
            work_path=state.checkout if state is not None else None,
            preserved_ref=state.branch if state is not None else None,
            now=heartbeat.astimezone(timezone.utc),
        )

    if not isinstance(cl, ChainlinkClaims):
        return cl.reap_home(ttl=ttl)

    def guarded_runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        # The release-only reaper path does not call before_rearm.
        if tuple(args[1:3]) == ("locks", "steal") and _admission_retained(home, int(args[3])):
            return subprocess.CompletedProcess(args, 1, "", "protected admission requires recovery")
        return cl.runner(args)

    reaper = copy(cl)
    reaper.runner = guarded_runner
    return reaper.reap_home(ttl=ttl, before_rearm=record_reaped_incident)


@dataclasses.dataclass(frozen=True)
class PrMergeState:
    """Result of checking a PR's merge state."""

    pr_url: str
    state: str
    merged: bool
    merged_at: str | None = None
    merge_commit_sha: str | None = None


def _normalize_pr_url(value: str | None) -> str | None:
    """Normalize a PR URL to a canonical form."""
    if not value:
        return None
    match = re.match(
        r"https?://github\.com/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)/pull/(\d+)",
        value.strip(),
        flags=re.IGNORECASE,
    )
    if match is None:
        return None
    owner, repo, number = match.groups()
    return f"https://github.com/{owner.lower()}/{repo.lower()}/pull/{number}"


def _check_pr_merged_via_gh(pr_url: str, gh_bin: str = "gh") -> PrMergeState | None:
    """Check if a PR is merged using the gh CLI.

    Returns None on any error (fail-safe: never close on uncertainty).
    """
    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        return subprocess.run(args, capture_output=True, text=True, check=False)

    return _check_pr_merged_via_gh_runner(pr_url, runner=runner)


def _check_pr_merged_via_gh_runner(
    pr_url: str,
    runner: Callable[[Sequence[str]], subprocess.CompletedProcess[str]],
) -> PrMergeState | None:
    """Check if a PR is merged using the gh CLI (with injectable runner)."""
    normalized = _normalize_pr_url(pr_url)
    if not normalized:
        return None

    match = re.match(
        r"https://github\.com/([^/]+/[^/]+)/pull/(\d+)", normalized
    )
    if not match:
        return None

    repo, pr_number = match.groups()

    result = runner(["gh", "pr", "view", pr_number, "--repo", repo, "--json", "state,mergedAt,mergeCommit"])
    if result.returncode != 0:
        return None

    try:
        data = json.loads(result.stdout)
    except (json.JSONDecodeError, TypeError):
        return None

    state = str(data.get("state", "OPEN")).upper()
    merged = state == "MERGED"

    merged_at = data.get("mergedAt")
    if merged_at and merged_at != "null":
        merged_at = merged_at
    else:
        merged_at = None

    merge_commit = data.get("mergeCommit")
    merge_commit_sha = None
    if merge_commit and isinstance(merge_commit, dict):
        merge_commit_sha = merge_commit.get("oid")

    return PrMergeState(
        pr_url=normalized,
        state=state,
        merged=merged,
        merged_at=merged_at,
        merge_commit_sha=merge_commit_sha,
    )


def _find_latest_evidence_for_issue(home: Path, issue_id: int) -> dict | None:
    """Return the latest active evidence payload for an issue."""
    found = _find_latest_evidence_file_for_issue(home, issue_id)
    return found[1] if found is not None else None


def _find_pr_url_from_comments(comments: list[str]) -> str | None:
    """Find PR URL from issue comments.

    Looks for WORKLINK_EVIDENCE comments which contain the pr_url field.
    Feature-factory epics historically mirrored their PR as
    ``draft PR opened: <url>`` instead of a WORKLINK_EVIDENCE record, so accept
    that shape too to reconcile already-stranded epic issues.
    """
    for comment in reversed(comments):
        match = re.search(r"pr_url=([^\s]+)", comment)
        if match:
            url = match.group(1)
            if url and url != "None":
                normalized = _normalize_pr_url(url)
                if normalized:
                    return normalized
        match = re.search(r"draft PR opened:\s*(https?://github\.com/[^\s]+)", comment)
        if match:
            normalized = _normalize_pr_url(match.group(1))
            if normalized:
                return normalized
    return None


def _find_latest_attempt_from_comments(comments: list[str]) -> int | None:
    """Find the latest attempt number from issue comments."""
    max_attempt = 0
    for comment in comments:
        match = re.search(r"WORKLINK_EVIDENCE.*attempt=(\d+)", comment)
        if match:
            attempt = int(match.group(1))
            if attempt > max_attempt:
                max_attempt = attempt
    return max_attempt if max_attempt > 0 else None


def get_pr_url_for_review_issue(
    home: Path,
    issue_id: int,
    chainlink_runner: Callable[[Sequence[str]], subprocess.CompletedProcess[str]] | None = None,
) -> str | None:
    """Get the PR URL for a worklink:review issue.

    First tries the evidence file, then falls back to issue comments.
    Returns None if no PR URL is found (fail-safe: leave issue untouched).
    """
    evidence = _find_latest_evidence_for_issue(home, issue_id)
    if evidence:
        pr_url = evidence.get("pr_url")
        if pr_url:
            normalized = _normalize_pr_url(pr_url)
            if normalized:
                return normalized

    if chainlink_runner:
        result = chainlink_runner([chainlink_bin(), "issue", "show", str(issue_id), "--json"])
        if result.returncode == 0:
            try:
                data = json.loads(result.stdout)
                comments = data.get("comments") or []
                comment_texts = [
                    c.get("content") or c.get("text") or c.get("body") or ""
                    if isinstance(c, dict) else str(c)
                    for c in comments
                    if isinstance(c, (dict, str))
                ]
                return _find_pr_url_from_comments(comment_texts)
            except (json.JSONDecodeError, TypeError):
                pass

    return None


@dataclasses.dataclass(frozen=True)
class MergedChainlinkResult:
    """Result of closing a merged chainlink."""

    issue_id: int
    pr_url: str
    merged_at: str | None
    merge_commit_sha: str | None


def close_merged_chainlinks_for_home(
    home: Path,
    *,
    gh_bin: str = "gh",
    dry_run: bool = False,
    gh_runner: Callable[[Sequence[str]], subprocess.CompletedProcess[str]] | None = None,
) -> list[MergedChainlinkResult]:
    """Reconcile explicitly completing merged leaf PRs through the safe closer."""
    from .merge_closure import reconcile_merged_leaves

    def default_runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        return subprocess.run(args, capture_output=True, text=True, check=False)

    claims = make_claims(home)
    outcomes = reconcile_merged_leaves(
        home,
        gh_bin=gh_bin,
        dry_run=dry_run,
        chainlink_runner=claims.runner,
        gh_runner=gh_runner or default_runner,
        git_runner=default_runner,
    )
    return [
        MergedChainlinkResult(
            issue_id=outcome.issue_id,
            pr_url=outcome.pr_url,
            merged_at=outcome.merged_at,
            merge_commit_sha=outcome.merge_commit_sha,
        )
        for outcome in outcomes
    ]
