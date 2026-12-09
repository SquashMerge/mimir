"""Chainlink-backed claim protocol for Worklink.

This module deliberately uses Chainlink as the coordination surface instead of
introducing a second claim database. Attempt state is recorded as structured
issue comments and locks are delegated to ``chainlink locks`` (slice-0 verified
as atomic during chainlink #438).
"""

from __future__ import annotations

import contextvars
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
import fcntl
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import stat
import subprocess
import time
import uuid
from typing import Any, Callable, Iterable, Sequence

from .checkout import _default_runner
from .control import _claim_mutex, operator_stop_requested
from .dispatch_failures import _find_latest_evidence_file_for_issue, record_leaf_transition_best_effort
from .factory_state import (
    FactoryRecordError, FactoryRunRecord, _require_safe_directory,
    factory_issue_resource_lock, factory_process_is_verified_dead,
    load_factory_record, load_factory_records_for_issue,
    _read_factory_record_path,
)
from .pr_owner_store import (
    OwnerRecord, OwnershipRefused, ParkedCheck, PROwner, PROwnerStore, PRRef, PRTriage, TriageEligibility,
)
from .run_state import WorklinkRunState, ci_wait_states, local_phase_lock_ids, load_run_state, run_state_path, save_run_state
from mimir._atomic import atomic_write_json

CLAIM_PREFIX = "WORKLINK_CLAIM "
WORKLINK_EPIC_LABEL = "worklink:epic"
WORKLINK_AGENT_ID_ENV = "MIMIR_WORKLINK_AGENT_ID"
WORKLINK_CLAIM_OWNER_ENV = "MIMIR_WORKLINK_CLAIM_OWNER"

# Standalone callers without a Worklink config get the same finite safety
# budget as a missing or malformed defaults.max_claim_attempts setting.
DEFAULT_MAX_CLAIM_ATTEMPTS = 3

#: Operator marker that forgives the attempts consumed before it. The attempt
#: budget is derived from claim comments, so an infrastructure fault that fails
#: every attempt — a broken base-repo fetch, a reclaimed object store — exhausts a
#: leaf that was never itself at fault, and relabelling cannot undo it because the
#: count is recomputed from history on each dispatch. That happened to #1019,
#: #1020 and #1023 on 2026-07-28: six attempts burned by dangling git alternates,
#: three leaves demoted, and re-promotion re-exhausted them within seconds.
#:
#: Add with:  chainlink issue comment <id> 'WORKLINK_CLAIM_RESET {"reason": "..."}'
CLAIM_RESET_PREFIX = "WORKLINK_CLAIM_RESET "
ATTEMPT_GRANT_PREFIX = "WORKLINK_ATTEMPT_GRANTED "

#: How many resets one issue may be granted. Unbounded forgiveness would let a
#: genuinely stuck leaf loop forever by resetting itself — the comment carries no
#: author, so intent cannot be verified — which is exactly what ``max_attempts``
#: exists to prevent. After this many, the cap re-asserts permanently and the leaf
#: needs a human decision rather than another retry.
MAX_CLAIM_RESETS = 2
SHUTDOWN_ABORT_PREFIX = "WORKLINK_SHUTDOWN_ABORT "
OPERATOR_STOP_PREFIX = "WORKLINK_STOPPED "
QUOTA_HOLD_PREFIX = "WORKLINK_QUOTA_HOLD "
CI_RUNNER_STARVED_PREFIX = "WORKLINK_CI_RUNNER_STARVED "
# Credit only the matching pre-checkout claim; ordinals still advance.
BASE_FETCH_DEFERRED_PREFIX = "WORKLINK_BASE_FETCH_DEFERRED "
LEASE_WAIT_PREFIX = "WORKLINK_LEASE_WAIT_TIMEOUT "
MAX_LEASE_WAIT_RELEASES = 2
# A planned restart must not consume the ordinary retry budget, but repeated
# restarts must not turn max_attempts into an infinite-retry loophole.
MAX_SHUTDOWN_ABORT_FORGIVENESS = 2
# Automatic infrastructure retries need their own finite, per-generation cap.
MAX_BASE_FETCH_DEFERRAL_FORGIVENESS = 2
REAPER_PREFIX = "WORKLINK_REAPER "
REAPER_SKIP_SAMPLE_LIMIT = 20
_CLEAN_PARK_MAX_BYTES = 2 * 1024 * 1024

# Retrying remains useful even with Mimir's mutex: another Chainlink caller may
# not participate in it. On mimirbot 2026-09-09, dispatch to successful claim
# took 3.469s under contention (#1607). Seven attempts (first immediate) sleep
# for 0.1 + 0.2 + 0.4 + 0.8 + 1.6 + 3.2 = 6.3s, leaving slower-machine
# headroom while keeping persistent contention bounded.
CLAIM_CONTENTION_MAX_ATTEMPTS = 7
CLAIM_CONTENTION_INITIAL_BACKOFF_S = 0.1
CLAIM_CONTENDED_RESOURCE = "chainlink_locks_worktree"
_CLAIM_CRITICAL_SECTION: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "worklink_claim_critical_section", default=False,
)

_GIT_CONTENTION_PATTERNS = (
    re.compile(
        r"unable to create .*[/\\]index\.lock.*file exists",
        re.IGNORECASE | re.DOTALL,
    ),
    re.compile(r"another git process seems to be running", re.IGNORECASE),
    re.compile(r"another process is using this repository", re.IGNORECASE),
)

Runner = Callable[[Sequence[str]], subprocess.CompletedProcess[str]]
EventLogger = Callable[..., None]

log = logging.getLogger(__name__)


def worklink_lock_claimant(home: Path | None) -> str | None:
    """Resolve the tracker identity used by Chainlink's lock commands.

    The owner in a Worklink claim comment is separate: it can identify a
    particular server generation even though Chainlink's lock owner is stable.
    None means no identity is configured: do not use a fallback to recognize
    or take over an existing lock.
    """
    configured = os.environ.get(WORKLINK_AGENT_ID_ENV)
    if configured is not None and not configured.strip():
        raise ValueError(f"{WORKLINK_AGENT_ID_ENV} must be a nonempty agent id")
    if home is None:
        return configured

    path = home / ".chainlink" / "agent.json"
    try:
        agent = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return configured
    except (OSError, ValueError) as exc:
        raise ValueError(f"cannot read Chainlink agent identity from {path}: {exc}") from exc
    # `chainlink agent init` writes agent_id, machine_id, and description;
    # `agent status` has no machine-readable output.
    agent_id = agent.get("agent_id") if isinstance(agent, dict) else None
    if not isinstance(agent_id, str) or not agent_id.strip():
        raise ValueError(f"Chainlink agent identity in {path} must have a nonempty string agent_id")
    if configured is not None and configured != agent_id:
        raise ValueError(
            f"Worklink agent identity mismatch: {WORKLINK_AGENT_ID_ENV}={configured!r} "
            f"does not match Chainlink agent id {agent_id!r} in {path}"
        )
    return agent_id


@dataclass(frozen=True)
class AttemptBudget:
    charged: int
    clean_parks: int
    generation: int


class _ChainlinkContentionExhausted(RuntimeError):
    claim_reserved = False


class _OrphanLockProtected(RuntimeError):
    """A reconciliation candidate is no longer safe to release."""


def scope_active_worklink_lock_ids(
    active_ids: Iterable[int],
    *,
    label_ids: Iterable[int] | None = None,
    exclude_ids: Iterable[int] | None = None,
) -> set[int]:
    """Apply the label scope shared by every Worklink concurrency consumer."""
    if label_ids is not None and exclude_ids is not None:
        raise ValueError("active lock scope accepts label ids or excluded ids, not both")
    scoped = set(active_ids)
    if label_ids is not None:
        return scoped & set(label_ids)
    if exclude_ids is not None:
        return scoped - set(exclude_ids)
    return scoped




def _is_git_contention(result: subprocess.CompletedProcess[str]) -> bool:
    if result.returncode == 0:
        return False
    detail = (result.stderr or "") + "\n" + (result.stdout or "")
    return any(pattern.search(detail) for pattern in _GIT_CONTENTION_PATTERNS)


@dataclass(frozen=True)
class ClaimRecord:
    issue_id: int
    attempt: int
    agent_id: str
    claimed_at: datetime
    heartbeat_at: datetime | None = None
    # Unique attempt ordinals can exceed the charged budget after a forgiven
    # shutdown. Kept on the wire so terminal transitions use the right budget.
    budget_attempt: int | None = None
    # How many honoured ``WORKLINK_CLAIM_RESET`` markers precede this record.
    # Derived from position in the comment history rather than carried on the
    # wire, so ``to_comment`` stays byte-identical. Generation still orders
    # legacy histories whose reset restarted attempt numbering.
    generation: int = 0

    def is_stale(self, now: datetime, ttl: timedelta) -> bool:
        anchor = self.heartbeat_at or self.claimed_at
        return now - anchor > ttl

    def to_comment(self) -> str:
        payload = {
            "issue_id": self.issue_id,
            "attempt": self.attempt,
            "agent_id": self.agent_id,
            "claimed_at": self.claimed_at.isoformat(),
            "heartbeat_at": self.heartbeat_at.isoformat() if self.heartbeat_at else None,
        }
        if self.budget_attempt is not None:
            payload["budget_attempt"] = self.budget_attempt
        return CLAIM_PREFIX + json.dumps(payload, sort_keys=True)

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> "ClaimRecord":
        return cls(
            issue_id=int(payload["issue_id"]),
            attempt=int(payload["attempt"]),
            agent_id=str(payload["agent_id"]),
            claimed_at=_parse_dt(str(payload["claimed_at"])),
            heartbeat_at=_parse_dt(str(payload["heartbeat_at"])) if payload.get("heartbeat_at") else None,
            budget_attempt=(
                int(payload["budget_attempt"])
                if payload.get("budget_attempt") is not None
                else None
            ),
        )


@dataclass(frozen=True)
class ShutdownAbortRecord:
    issue_id: int
    attempt: int
    agent_id: str
    claimed_at: datetime
    aborted_at: datetime
    generation: int = 0

    def to_comment(self) -> str:
        return SHUTDOWN_ABORT_PREFIX + json.dumps(
            {
                "issue_id": self.issue_id,
                "attempt": self.attempt,
                "agent_id": self.agent_id,
                "claimed_at": self.claimed_at.isoformat(),
                "aborted_at": self.aborted_at.isoformat(),
            },
            sort_keys=True,
        )

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> "ShutdownAbortRecord":
        return cls(
            issue_id=int(payload["issue_id"]),
            attempt=int(payload["attempt"]),
            agent_id=str(payload["agent_id"]),
            claimed_at=_parse_dt(str(payload["claimed_at"])),
            aborted_at=_parse_dt(str(payload["aborted_at"])),
        )


@dataclass(frozen=True)
class ClaimResult:
    claimed: bool
    record: ClaimRecord | None = None
    attempts_exhausted: bool = False
    reason: str | None = None
    lock_holder: str | None = None


@dataclass(frozen=True)
class ReapResult:
    reaped: list[ClaimRecord]
    examined: int
    skipped: dict[str, int]
    skipped_issue_ids: dict[str, list[int]]


@dataclass(frozen=True)
class ShutdownClaimFailure:
    issue_id: int | None
    reason: str


@dataclass(frozen=True)
class ReviewReadyEvidence:
    path: Path
    payload: dict[str, Any]


def _parse_dt(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _scan_claim_history(
    comments: Iterable[str],
) -> tuple[list[ClaimRecord], list[ShutdownAbortRecord], list[ShutdownAbortRecord], list[ShutdownAbortRecord], list[ShutdownAbortRecord], int]:
    """Parse every claim record with its reset generation, plus the final one.

    Scans in comment order, so a ``WORKLINK_CLAIM_RESET`` marker advances the
    generation of everything after it. Only the first ``MAX_CLAIM_RESETS``
    markers advance it, matching the reset budget: later markers are inert, and
    the records following them stay in the last honoured generation.

    Every record is returned regardless of generation. The duplicate-liveness
    guard and the stale-claim reaper both have to see a live claim even when it
    predates a reset, so a generation changes how records are ORDERED, never
    whether they exist.

    The returned generation is the final counter, which is not always the
    highest generation among the records: a reset posted after the last claim
    leaves its generation empty, which is what tells ``next_attempt`` the
    budget is fresh.
    """
    records: list[ClaimRecord] = []
    aborts: list[ShutdownAbortRecord] = []
    stops: list[ShutdownAbortRecord] = []
    deferrals: list[ShutdownAbortRecord] = []
    lease_waits: list[ShutdownAbortRecord] = []
    seen_claims: set[tuple[int, int, str, datetime]] = set()
    generation = 0
    for comment in comments:
        for line in comment.splitlines():
            if line.startswith(CLAIM_RESET_PREFIX):
                if generation < MAX_CLAIM_RESETS:
                    generation += 1
                continue
            if not line.startswith(CLAIM_PREFIX):
                prefix = next((p for p in (
                    SHUTDOWN_ABORT_PREFIX, OPERATOR_STOP_PREFIX, QUOTA_HOLD_PREFIX,
                    CI_RUNNER_STARVED_PREFIX,
                    BASE_FETCH_DEFERRED_PREFIX,
                    LEASE_WAIT_PREFIX,
                ) if line.startswith(p)), None)
                if prefix is None:
                    continue
                try:
                    abort = ShutdownAbortRecord.from_payload(
                        json.loads(line[len(prefix) :])
                    )
                except (KeyError, TypeError, ValueError, json.JSONDecodeError):
                    continue
                abort_key = (
                    abort.issue_id,
                    abort.attempt,
                    abort.agent_id,
                    abort.claimed_at,
                )
                if abort_key not in seen_claims:
                    continue
                target = (
                    aborts if prefix == SHUTDOWN_ABORT_PREFIX else
                    deferrals if prefix == BASE_FETCH_DEFERRED_PREFIX else
                    lease_waits if prefix == LEASE_WAIT_PREFIX else stops
                )
                target.append(replace(abort, generation=generation))
                continue
            try:
                record = ClaimRecord.from_payload(json.loads(line[len(CLAIM_PREFIX) :]))
            except (KeyError, TypeError, ValueError, json.JSONDecodeError):
                continue
            records.append(replace(record, generation=generation))
            seen_claims.add(
                (record.issue_id, record.attempt, record.agent_id, record.claimed_at)
            )
    return records, aborts, stops, deferrals, lease_waits, generation


def _scan_claim_comments(comments: Iterable[str]) -> tuple[list[ClaimRecord], int]:
    records, _aborts, _stops, _deferrals, _lease_waits, generation = _scan_claim_history(comments)
    return records, generation


def claim_records_from_comments(comments: Iterable[str]) -> list[ClaimRecord]:
    return _scan_claim_comments(comments)[0]


def _clean_park_path(home: Path, claim: ClaimRecord) -> Path:
    return home / "state" / "worklink" / "clean-parks" / f"{claim.issue_id}-{claim.attempt}.json"


def _archived_park(record: FactoryRunRecord) -> bool:
    """Validate archived facts without consulting mutable checkout state."""
    status = record.status
    sandbox = Path(record.sandbox)
    if (
        record.controller_phase != "parked"
        or status is None or not status.valid or not status.is_parked
        or status.park_snapshot is None
        or sandbox.parent.name != ".factory-sandboxes"
    ):
        return False
    snapshot = sandbox.parent.parent / ".factory" / ".parked" / record.run_id
    return Path(status.park_snapshot) == snapshot


def _published_park(record: FactoryRunRecord) -> bool:
    """Check live snapshot safety once, before archiving the credit."""
    if not _archived_park(record):
        return False
    snapshot = Path(record.status.park_snapshot)
    try:
        return snapshot.is_dir() and not snapshot.is_symlink()
    except OSError:
        return False


def _observed_during_claim(record: FactoryRunRecord, claim: ClaimRecord) -> bool:
    """A previous park of this same run cannot excuse a later crashed claim."""
    if record.observed_at is None:
        return False
    try:
        return _parse_dt(record.observed_at) >= claim.claimed_at
    except ValueError:
        return False


def record_clean_park(home: Path, claim: ClaimRecord, record: FactoryRunRecord) -> bool:
    """Archive the observed parked record before resume replaces its status.

    The claim comment alone cannot certify a park. Missing or unsafe evidence is
    a charged attempt; never publish evidence for a running or failed record.
    """
    if (
        record.issue_id != claim.issue_id
        or record.attempt > claim.attempt
        or not _observed_during_claim(record, claim)
        or not _published_park(record)
    ):
        return False
    retained = load_factory_record(home, record.run_id)
    if retained != record:
        return False
    path = _clean_park_path(home, claim)
    _require_safe_directory(path.parent, create=True)
    if path.exists() or path.is_symlink():
        return _read_clean_park(home, claim)
    payload = {"claim": json.loads(claim.to_comment()[len(CLAIM_PREFIX):]), "record": record.to_json()}
    if len(json.dumps(payload).encode("utf-8")) > _CLEAN_PARK_MAX_BYTES:
        return False
    atomic_write_json(path, payload, mode=0o600)
    return _read_clean_park(home, claim)


def _read_clean_park(home: Path, claim: ClaimRecord) -> bool:
    path = _clean_park_path(home, claim)
    try:
        if not _require_safe_directory(path.parent, create=False):
            return False
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
        try:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                    or info.st_nlink != 1 or info.st_size > _CLEAN_PARK_MAX_BYTES):
                return False
            raw = os.read(fd, _CLEAN_PARK_MAX_BYTES + 1)
        finally:
            os.close(fd)
        if len(raw) > _CLEAN_PARK_MAX_BYTES:
            return False
        payload = json.loads(raw)
        if not isinstance(payload, dict) or set(payload) != {"claim", "record"}:
            return False
        marker = ClaimRecord.from_payload(payload["claim"])
        record = FactoryRunRecord.from_json(payload["record"])
        return (
            (marker.issue_id, marker.attempt, marker.agent_id, marker.claimed_at)
            == (claim.issue_id, claim.attempt, claim.agent_id, claim.claimed_at)
            and record.issue_id == claim.issue_id
            and record.attempt <= claim.attempt
            and _observed_during_claim(record, claim)
            and _archived_park(record)
        )
    except (OSError, FactoryRecordError, ValueError, KeyError, TypeError, AttributeError):
        return False


def _claim_is_newer(candidate: ClaimRecord, current: ClaimRecord) -> bool:
    """True when ``candidate`` supersedes ``current`` for the same issue.

    Generation is compared first for persisted histories from before attempt
    ordinals became monotonic across resets. Comparing attempt first made every
    post-reset build in those histories lose to the stale pre-reset record with
    the higher attempt number, and the reaper then judged staleness from that
    dead record's anchor and released a claim that was still heartbeating.
    Within one generation: a higher attempt, then a later claim/heartbeat
    anchor (the record the reaper should judge for staleness).
    """
    if candidate.generation != current.generation:
        return candidate.generation > current.generation
    if candidate.attempt != current.attempt:
        return candidate.attempt > current.attempt
    cand_anchor = candidate.heartbeat_at or candidate.claimed_at
    cur_anchor = current.heartbeat_at or current.claimed_at
    return cand_anchor > cur_anchor


def _lock_table_entries(data: Any) -> Iterable[tuple[str | None, Any]]:
    """Accept shared lock table shapes; only mapping keys can identify issues."""
    locks = data.get("locks") if isinstance(data, dict) else data
    if isinstance(locks, dict):
        return locks.items()
    if isinstance(locks, list):
        return ((None, value) for value in locks)
    raise ValueError("invalid lock table shape")


def _lock_issue_id(lock: dict[str, Any]) -> int | None:
    for key in ("issue_id", "id", "issue"):
        raw = lock.get(key)
        if raw is None:
            continue
        try:
            return int(raw)
        except (TypeError, ValueError):
            continue
    return None


def _require_factory_quiescent(
    home: Path, issue_id: int, *, allow_missing_start_ticks: bool,
) -> None:
    for record in load_factory_records_for_issue(home, issue_id):
        if not factory_process_is_verified_dead(record, allow_missing_start_ticks=allow_missing_start_ticks):
            raise ValueError("issue has an active factory run (or run liveness is unknown)")


class ChainlinkClaims:
    """Small wrapper around the Chainlink CLI claim/label/comment protocol."""

    def __init__(
        self,
        *,
        chainlink_bin: str = "chainlink",
        agent_id: str,
        runner: Runner = _default_runner,
        clock: Callable[[], datetime] | None = None,
        max_attempts: int = DEFAULT_MAX_CLAIM_ATTEMPTS,
        duplicate_freshness_s: float = 600.0,
        home_path: str | Path | None = None,
        event_logger: EventLogger | None = None,
        contention_max_attempts: int = CLAIM_CONTENTION_MAX_ATTEMPTS,
        contention_initial_backoff_s: float = CLAIM_CONTENTION_INITIAL_BACKOFF_S,
        sleeper: Callable[[float], None] = time.sleep,
        pr_owners: PROwnerStore | None = None,
        triage_eligibility: TriageEligibility | None = None,
    ) -> None:
        self.chainlink_bin = chainlink_bin
        self.agent_id = agent_id
        self.runner = runner
        self.clock = clock or (lambda: datetime.now(UTC))
        self.max_attempts = max_attempts
        self.home_path = Path(home_path) if home_path is not None else None
        if pr_owners is not None and (self.home_path is None or self.home_path.resolve() != pr_owners.home):
            raise ValueError("shared PR slots require the same Worklink home")
        self.pr_owners = pr_owners
        self.triage_eligibility = triage_eligibility or (lambda _event, _ref: None)
        self.event_logger = event_logger
        self.contention_max_attempts = max(1, contention_max_attempts)
        self.contention_initial_backoff_s = max(0.0, contention_initial_backoff_s)
        self.sleeper = sleeper
        # chainlink #822: a claim-comment heartbeat younger than this means the
        # owning process is alive (2x the max epic heartbeat interval of 300s).
        self.duplicate_freshness_s = duplicate_freshness_s

    def claim_issue(
        self,
        issue_id: int,
        comments: Iterable[str] = (),
        *,
        labels: Iterable[str] | None = None,
        home_path: str | Path | None = None,
        max_active_locks: int | None = None,
        active_label: str | None = None,
        exclude_active_label: str | None = None,
        before_claim: Callable[[], None] | None = None,
        issue_title: str = "",
    ) -> ClaimResult:
        """Defer only contention before a successful lock reservation."""
        try:
            return self._claim_issue(
                issue_id, comments, labels=labels, home_path=home_path,
                max_active_locks=max_active_locks, active_label=active_label,
                exclude_active_label=exclude_active_label, before_claim=before_claim,
                issue_title=issue_title,
            )
        except _ChainlinkContentionExhausted as exc:
            if exc.claim_reserved:
                raise
            return ClaimResult(
                False, reason="claim_contention_deferred",
                lock_holder=self._contention_lock_holder(
                    Path(home_path) if home_path is not None else self.home_path,
                ),
            )

    @staticmethod
    def _contention_lock_holder(home: Path | None) -> str | None:
        """Best-effort Linux flock owner; never steal or alter the stuck lock."""
        if home is None:
            return None
        try:
            info = (home / "state" / "worklink" / "chainlink-claim.lock").stat()
            for line in Path("/proc/locks").read_text().splitlines():
                fields = line.split()
                if len(fields) < 6 or fields[1] != "FLOCK":
                    continue
                major, minor, inode = fields[5].split(":")
                if (int(major, 16), int(minor, 16), int(inode)) == (
                    os.major(info.st_dev), os.minor(info.st_dev), info.st_ino,
                ):
                    return f"chainlink-claim.lock held by PID {fields[4]}"
        except (OSError, ValueError):
            pass
        return None

    def _claim_issue(
        self,
        issue_id: int,
        comments: Iterable[str] = (),
        *,
        labels: Iterable[str] | None = None,
        home_path: str | Path | None = None,
        max_active_locks: int | None = None,
        active_label: str | None = None,
        exclude_active_label: str | None = None,
        before_claim: Callable[[], None] | None = None,
        issue_title: str = "",
    ) -> ClaimResult:
        """Claim ``issue_id`` if its lifecycle, evidence, attempts, and cap allow it.

        ``max_active_locks`` is the autonomous-dispatch hard bound. The issue
        lock is acquired first, then the active lock count is checked while this
        claim is already reserved; if admitting this reservation would exceed
        the cap, the lock is released before any label/comment mutation or
        backend compute launch.

        Admission resolves current labels itself when a caller does not supply
        them and refuses ``worklink:review`` before claiming. It also reads the
        latest persisted evidence under the configured home (or the per-call
        override) and refuses completed evidence with an associated PR, even if
        labels have drifted. ``worklink:in-progress`` remains admissible for
        legitimate reattach scenarios.
        """
        claim_home = Path(home_path) if home_path is not None else self.home_path
        shared = self.pr_owners if max_active_locks is not None and active_label != WORKLINK_EPIC_LABEL else None
        if shared is not None and (claim_home is None or claim_home.resolve() != shared.home):
            raise OwnershipRefused("shared PR slots require the same claim mutex")
        # Chainlink writes the lock using its own tracker identity.
        worklink_lock_claimant(claim_home)
        comments = list(comments)
        label_set = self._issue_labels(issue_id)
        if labels is not None:
            label_set.update(labels)
        if "worklink:review" in label_set:
            return ClaimResult(False, reason="lifecycle_state_incompatible")

        if issue_id in ci_wait_states(claim_home, {issue_id}):
            # Heartbeat expiry is not permission to overwrite a published
            # waiter's recovery pointer. Reattach/reaping owns its retirement.
            return ClaimResult(False, reason="ci_wait_recovery_required")
        if claim_home is not None:
            intent_path = claim_home / "state" / "worklink" / "publications" / f"{issue_id}.json"
            # Presence, not parseability, is the publication fence. Do not park
            # labels or charge an attempt: operator clearing must allow retry.
            if intent_path.exists() or intent_path.is_symlink():
                log.info(
                    "Worklink claim refused: issue_id=%s reason=publication_intent_exists "
                    "intent_path=%s",
                    issue_id,
                    intent_path,
                )
                return ClaimResult(False, reason="publication_intent_exists")

        review_ready = self.review_ready_evidence(issue_id, home_path=home_path)
        if review_ready is not None:
            # Completed PR evidence is the publication authority. Repair labels
            # before refusing a duplicate run so ready and undispatchable cannot
            # persist together after transient post-publication bookkeeping fails.
            try:
                self.transition_issue(
                    issue_id,
                    status="completed",
                    review_ready=True,
                )
            except _ChainlinkContentionExhausted as exc:
                # Retained publication evidence and partial label repair are
                # not a clean, stateless claim deferral.
                exc.claim_reserved = True
                raise
            log.info(
                "Worklink claim refused: issue_id=%s reason=review_ready_evidence_exists "
                "evidence_path=%s pr_url=%s",
                issue_id,
                review_ready.path,
                review_ready.payload.get("pr_url"),
            )
            return ClaimResult(False, reason="review_ready_evidence_exists")

        def finish_claim(lock: subprocess.CompletedProcess[str]) -> ClaimResult:
            if lock.returncode != 0:
                return ClaimResult(
                    False, reason=(lock.stderr or lock.stdout).strip() or "claim_failed"
                )
            if "already hold" in ((lock.stdout or "") + (lock.stderr or "")).lower():
                # The CLI treats a same-agent re-claim as idempotent success.
                # Keep this liveness guard and its authoritative comment read
                # inside the same mutex as acquisition and publication.
                latest: ClaimRecord | None = None
                # Never trust the caller's earlier comment snapshot here.
                guard_outcome = "claim_record_missing"
                try:
                    guard_comments = self._issue_comments(issue_id, strict=True)
                except Exception as exc:
                    guard_outcome = "degraded"
                    if self.event_logger is not None:
                        self.event_logger(
                            "worklink_claim_guard_degraded",
                            issue_id=issue_id,
                            error=f"{type(exc).__name__}: {exc}"[:500],
                        )
                    return ClaimResult(False, reason=f"claim_guard_{guard_outcome}")
                for existing in claim_records_from_comments(guard_comments):
                    if existing.issue_id != issue_id:
                        continue
                    if latest is None or _claim_is_newer(existing, latest):
                        latest = existing
                if latest is not None:
                    anchor = latest.heartbeat_at or latest.claimed_at
                    age_s = (self.clock() - anchor).total_seconds()
                    if age_s < self.duplicate_freshness_s:
                        return ClaimResult(False, reason="duplicate_run_live")
                    guard_outcome = "stale_heartbeat"
                steal = self._run("locks", "steal", str(issue_id), check=False)
                self._emit_claim_stolen(
                    issue_id=issue_id,
                    prior=latest,
                    now=self.clock(),
                    guard_outcome=guard_outcome,
                    result=steal,
                )

            # Judge exhaustion only after duplicate liveness, so a live final
            # attempt is refused as a duplicate instead of being blocked.
            attempt = self.next_attempt(comments)
            budget = self.attempt_budget(comments, home_path=claim_home)
            attempts_used = budget.charged
            try:
                grants = self._attempt_grants(claim_home, issue_id, budget.generation)
                if grants:
                    # A stale caller snapshot must not spend a granted ordinal
                    # twice after the first worker releases its claim.
                    current_comments = self._issue_comments(issue_id, strict=True)
                    attempt = self.next_attempt(current_comments)
                    budget = self.attempt_budget(current_comments, home_path=claim_home)
                    attempts_used = budget.charged
                    grants = self._attempt_grants(claim_home, issue_id, budget.generation)
            except Exception:
                self.release_issue(issue_id)
                raise
            if attempts_used >= self.max_attempts and attempt not in grants:
                generation = budget.generation
                self.release_issue(issue_id)
                self._attempts_exhausted(
                    issue_id, attempts_used, issue_title=issue_title, home=claim_home,
                    generation=generation,
                    clean_parks=budget.clean_parks,
                )
                return ClaimResult(False, attempts_exhausted=True, reason="attempts_exhausted")

            if max_active_locks is not None:
                try:
                    active_ids = self._active_worklink_lock_ids_for_scope(
                        label=active_label,
                        exclude_label=exclude_active_label,
                    )
                    # A retained CI marker must never exempt a *new* reservation.
                    active_ids.add(issue_id)
                    active = len(active_ids) + (shared.remediation_slots() if shared is not None else 0)
                except Exception:
                    self.release_issue(issue_id)
                    raise
                if active > max_active_locks:
                    self.release_issue(issue_id)
                    consuming_ids = sorted(
                        lock_id
                        for lock_id in active_ids
                        if lock_id > 0 and lock_id != issue_id
                    )
                    ids_suffix = f"; active issue ids: {consuming_ids}" if consuming_ids else ""
                    return ClaimResult(
                        False,
                        reason=(
                            f"concurrency cap reached ({active - 1}/{max_active_locks} active "
                            f"claims before this reservation{ids_suffix})"
                        ),
                    )
                try:
                    earlier_waiter = active_label != WORKLINK_EPIC_LABEL and self._earlier_ci_slot_waiter(issue_id)
                except Exception:
                    self.release_issue(issue_id)
                    raise
                if earlier_waiter:
                    self.release_issue(issue_id)
                    return ClaimResult(False, reason="earlier CI repair waiting for concurrency slot")
                if shared is not None:
                    try:
                        leaf_turn = shared.leaf_turn(self.triage_eligibility)
                    except Exception:
                        self.release_issue(issue_id)
                        raise
                    if not leaf_turn:
                        self.release_issue(issue_id)
                        return ClaimResult(False, reason="waiting for remediation fresh-grant turn")

            record = ClaimRecord(
                issue_id=issue_id,
                attempt=attempt,
                agent_id=self.agent_id,
                claimed_at=self.clock(),
                budget_attempt=attempts_used + 1,
            )
            try:
                comment = record.to_comment()
                journaled = shared is not None and shared.begin_leaf_grant(comment)
                self._run("issue", "unlabel", str(issue_id), "worklink:ready", check=False)
                self._run("issue", "label", str(issue_id), "worklink:in-progress")
                self._run("issue", "comment", str(issue_id), comment)
                if journaled:
                    shared.confirm_leaf_grant(comment)
            except Exception:
                self.release_issue(issue_id)
                raise
            return ClaimResult(True, record=record)

        return self._claim_lock_with_retry(
            issue_id,
            home_path=claim_home,
            before_claim=before_claim,
            after_claim=finish_claim,
        )

    def _claim_lock_with_retry(
        self,
        issue_id: int,
        *,
        home_path: Path | None,
        before_claim: Callable[[], None] | None = None,
        after_claim: Callable[[subprocess.CompletedProcess[str]], ClaimResult] | None = None,
    ) -> subprocess.CompletedProcess[str] | ClaimResult:
        def finalize(result: subprocess.CompletedProcess[str]) -> ClaimResult:
            assert after_claim is not None
            try:
                return after_claim(result)
            except _ChainlinkContentionExhausted as exc:
                # Once reserved, even an uncharged attempt may have partial
                # labels/comments or an unreleased lock. It is not a clean defer.
                exc.claim_reserved = result.returncode == 0
                raise

        return self._run_with_retry(
            "locks", "claim", str(issue_id), home_path=home_path,
            before_claim=before_claim, after_claim=finalize if after_claim is not None else None,
        )

    def _run_with_retry(
        self,
        *args: str,
        home_path: Path | None,
        before_claim: Callable[[], None] | None = None,
        after_claim: Callable[[subprocess.CompletedProcess[str]], ClaimResult] | None = None,
        before_attempt: Callable[[], None] | None = None,
    ) -> subprocess.CompletedProcess[str] | ClaimResult:
        """Run with bounded contention; claim finalization may stay under the mutex.

        Local mutex waits and external Git contention share one bounded budget.
        Claim callbacks run once; before_attempt revalidates reconciliation on
        every retry, including after releasing the mutex during backoff.
        """
        issue_id = int(args[2]) if len(args) > 2 and args[2].isdigit() else None
        if _CLAIM_CRITICAL_SECTION.get():
            result: subprocess.CompletedProcess[str] | None = None
            for attempt in range(1, self.contention_max_attempts + 1):
                if before_attempt is not None:
                    before_attempt()
                result = self.runner([self.chainlink_bin, *args])
                if not _is_git_contention(result):
                    if attempt > 1 and result.returncode == 0:
                        self._emit_claim_contention(issue_id, attempt, "succeeded")
                    return after_claim(result) if after_claim is not None else result
                if attempt < self.contention_max_attempts:
                    self._emit_claim_contention(issue_id, attempt, "retrying")
                    self.sleeper(self.contention_initial_backoff_s * (2 ** (attempt - 1)))
            self._emit_claim_contention(issue_id, self.contention_max_attempts, "exhausted")
            raise _ChainlinkContentionExhausted(
                "chainlink contention exhausted (chainlink_locks_worktree)"
            )
        lock_path: Path | None = None
        if home_path is None:
            log.warning(
                "Worklink claim serialization unavailable: issue_id=%s reason=home_path_missing",
                issue_id,
            )
            if self.event_logger is not None:
                self.event_logger(
                    "worklink_claim_serialization_unavailable",
                    issue_id=issue_id,
                    resource=CLAIM_CONTENDED_RESOURCE,
                    reason="home_path_missing",
                )
        else:
            lock_dir = home_path / "state" / "worklink"
            lock_dir.mkdir(parents=True, exist_ok=True)
            lock_path = lock_dir / "chainlink-claim.lock"

        result: subprocess.CompletedProcess[str] | None = None
        prepared = False
        for attempt in range(1, self.contention_max_attempts + 1):
            if lock_path is None:
                if not prepared and before_claim is not None:
                    before_claim()
                prepared = True
                if before_attempt is not None:
                    before_attempt()
                result = self.runner([self.chainlink_bin, *args])
                if not _is_git_contention(result):
                    if attempt > 1 and result.returncode == 0:
                        self._emit_claim_contention(issue_id, attempt, "succeeded")
                    return after_claim(result) if after_claim is not None else result
            else:
                with lock_path.open("a", encoding="utf-8") as handle:
                    try:
                        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        result = None
                    else:
                        try:
                            if not prepared and before_claim is not None:
                                before_claim()
                            prepared = True
                            if before_attempt is not None:
                                before_attempt()
                            result = self.runner([self.chainlink_bin, *args])
                            if not _is_git_contention(result):
                                if attempt > 1 and result.returncode == 0:
                                    self._emit_claim_contention(issue_id, attempt, "succeeded")
                                if after_claim is None:
                                    return result
                                token = _CLAIM_CRITICAL_SECTION.set(True)
                                try:
                                    return after_claim(result)
                                finally:
                                    _CLAIM_CRITICAL_SECTION.reset(token)
                        finally:
                            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

            if result is not None and not _is_git_contention(result):
                if attempt > 1 and result.returncode == 0:
                    self._emit_claim_contention(issue_id, attempt, "succeeded")
                return result

            if attempt < self.contention_max_attempts:
                self._emit_claim_contention(issue_id, attempt, "retrying")
                self.sleeper(self.contention_initial_backoff_s * (2 ** (attempt - 1)))

        self._emit_claim_contention(issue_id, self.contention_max_attempts, "exhausted")
        raise _ChainlinkContentionExhausted(
            "chainlink contention exhausted (chainlink_locks_worktree)"
        )

    def _emit_claim_contention(self, issue_id: int | None, attempt: int, outcome: str) -> None:
        if self.event_logger is None:
            return
        self.event_logger(
            "worklink_claim_contention",
            issue_id=issue_id,
            resource=CLAIM_CONTENDED_RESOURCE,
            retry_attempt=attempt,
            max_attempts=self.contention_max_attempts,
            outcome=outcome,
        )

    def _emit_claim_stolen(
        self,
        *,
        issue_id: int,
        prior: ClaimRecord | None,
        now: datetime,
        guard_outcome: str,
        result: subprocess.CompletedProcess[str],
    ) -> None:
        if self.event_logger is None:
            return
        anchor = (prior.heartbeat_at or prior.claimed_at) if prior is not None else None
        self.event_logger(
            "worklink_claim_stolen",
            issue_id=issue_id,
            prior_agent_id=prior.agent_id if prior is not None else None,
            heartbeat_age_s=(now - anchor).total_seconds() if anchor is not None else None,
            guard_outcome=guard_outcome,
            steal_succeeded=result.returncode == 0,
            error=(
                None
                if result.returncode == 0
                else ((result.stderr or result.stdout).strip() or "lock_steal_failed")[:500]
            ),
        )

    def review_ready_evidence(
        self,
        issue_id: int,
        *,
        home_path: str | Path | None = None,
    ) -> ReviewReadyEvidence | None:
        """Return the latest active completed evidence associated with a PR.

        Archived ``.json.closed-unmerged`` evidence is intentionally excluded by
        the shared finder, so operator-approved re-attempts remain admissible.
        Explicit publication releases likewise retire only the exact attempt/PR
        association, without editing or archiving its evidence.
        """
        effective_home = Path(home_path) if home_path is not None else self.home_path
        if effective_home is None:
            return None

        found = _find_latest_evidence_file_for_issue(effective_home, issue_id)
        if found is None:
            return None
        path, payload = found
        if payload.get("status") != "completed" or not payload.get("pr_url"):
            return None
        from .publication_release import publication_is_released

        if publication_is_released(effective_home, path, payload["pr_url"]):
            return None
        return ReviewReadyEvidence(path=path, payload=payload)

    def release_issue(self, issue_id: int) -> bool:
        """Release with the shared bounded contention backoff, never force/steal.

        A non-contention refusal is left for a later orphan-lock reconciliation.
        Do not stack another retry budget around ``_run`` here.
        """
        result = self._run("locks", "release", str(issue_id), check=False)
        return result.returncode == 0

    def claim_for_session_release(self, issue_id: int, attempt: int) -> ClaimRecord | None:
        """Validate a retained claim under the issue lease AND claim mutex.

        The caller must first exclude a live controller with the same kernel
        lease used by orphan-lock reconciliation. A stopped heartbeat alone is
        never proof of a dead owner. Do not steal locks or re-arm labels here.
        """
        locks = self._reconciliation_locks(self._run("locks", "list", "--json"))
        lock = locks.get(issue_id)
        if lock is None:
            return None
        claimant = worklink_lock_claimant(self.home_path)
        if claimant is None or lock.get("agent_id") != claimant:
            raise ValueError("retained claim has another or unknown claimant")
        latest = None
        for candidate in claim_records_from_comments(self._issue_comments(issue_id, strict=True)):
            if candidate.issue_id == issue_id and (latest is None or _claim_is_newer(candidate, latest)):
                latest = candidate
        if latest is None or latest.attempt != attempt:
            raise ValueError("retained claim attempt mismatch or missing")
        if not latest.is_stale(self.clock(), timedelta(seconds=self.duplicate_freshness_s)):
            raise ValueError("retained claim heartbeat is fresh")
        return latest

    def release_epic_claim_for_recovery(
        self, issue_id: int, attempt: int, *, previous_lock: dict[str, Any],
    ) -> None:
        """Return an operator-confirmed dead epic's reservation to dispatch.

        The caller holds the issue lease AND claim mutex, has checked every
        factory record's death and bound the retained attempt/session. Re-read
        ownership on every release retry; never force-release a changed claim.
        No new attempt comment is posted for this retained session.
        """
        claimant = worklink_lock_claimant(self.home_path)

        def verify() -> None:
            current = self._reconciliation_locks(self.runner([
                self.chainlink_bin, "locks", "list", "--json",
            ])).get(issue_id, {})
            if claimant is None or current.get("agent_id") != claimant or current != previous_lock:
                raise ValueError("issue has an active claim")

        result = self._run_with_retry(
            "locks", "release", str(issue_id), home_path=self.home_path, before_attempt=verify,
        )
        if result.returncode != 0:
            raise RuntimeError("session recovered but claim release failed; retry session recovery")
        if self.event_logger is not None:
            self.event_logger(
                "worklink_epic_lock_reclaimed", issue_id=issue_id, attempt=attempt,
                claimant=claimant, previous_claimed_at=previous_lock.get("claimed_at"),
            )

    def _earlier_ci_slot_waiter(self, issue_id: int | None) -> bool:
        """Use the ready poller's ascending issue-id order for pending repairs."""
        if self.home_path is None:
            return False
        waiters = (
            ci_wait_states(self.home_path, self._active_worklink_lock_ids(require_identity=True))
            if self.pr_owners is None else self._shared_ci_wait_states(self._shared_lock_table())
        )
        return any(
            (issue_id is None or key < issue_id) and state.phase == "ci_slot_wait"
            for key, state in waiters.items()
        )

    def try_claim_remediation(
        self, sequence: int, event: PRTriage, destination: PRRef, *, owner_id: str, cap: int,
        leaf_eligible: Callable[[], bool], revalidate: Callable[[], bool | None],
        check_parked: ParkedCheck | None = None,
    ) -> PROwner | None:
        """Reserve a queued job under the same hard cap as autonomous leaves.

        The caller supplies the current armed-leaf eligibility check (without
        claiming or reordering leaves) and authoritative PR revalidation.
        Both run under the claim mutex; neither may acquire another claim.
        triage_eligibility assesses other queued contenders on both admission
        paths: True eligible, False revoked, None not currently verifiable.
        """
        if self.pr_owners is None:
            raise OwnershipRefused("shared PR slot accounting is not configured")

        def capacity() -> tuple[int, bool, bool]:
            active = self._active_worklink_lock_ids_for_scope(exclude_label=WORKLINK_EPIC_LABEL)
            eligible = leaf_eligible()
            if type(eligible) is not bool:
                raise OwnershipRefused("armed leaf eligibility is unavailable")
            return len(active), self._earlier_ci_slot_waiter(None), eligible

        return self.pr_owners.reserve_remediation(
            sequence, event, destination, owner_id=owner_id, cap=cap, capacity=capacity,
            revalidate=revalidate, assess=self.triage_eligibility, check_parked=check_parked,
        )

    def try_acquire_ci_slot(self, record: ClaimRecord, *, cap: int) -> bool:
        """Atomically turn a remote reservation into a local one, without re-claiming.

        Admission shares the claim mutex with fresh dispatch. A crash before the
        durable phase change remains remote; a crash after it conservatively
        retains a local slot. No builder or gate may run until this returns True.
        """
        if self.home_path is None:
            raise RuntimeError("CI slot admission requires durable run state")
        if self.pr_owners is not None:
            raise OwnershipRefused("shared CI admission requires the exact parked PR owner")
        with _claim_mutex(self.home_path):
            token = _CLAIM_CRITICAL_SECTION.set(True)
            try:
                return self._try_acquire_ci_slot_locked(record, cap=cap)
            finally:
                _CLAIM_CRITICAL_SECTION.reset(token)

    def _try_acquire_ci_slot_locked(self, record: ClaimRecord, *, cap: int) -> bool:
        state = load_run_state(self.home_path, record.issue_id)
        if (state is None or state.issue_id != record.issue_id
                or state.attempt != record.attempt
                or state.handle_substrate != "controller"
                or state.phase not in {"ci_wait", "ci_slot_wait"}):
            raise RuntimeError("CI slot admission lost its attempt state")
        if not self._lock_still_held_by(record):
            raise RuntimeError("CI slot admission lost its issue lock")
        latest = None
        for candidate in claim_records_from_comments(self._issue_comments(record.issue_id, strict=True)):
            if candidate.issue_id == record.issue_id and (latest is None or _claim_is_newer(candidate, latest)):
                latest = candidate
        if (latest is None or latest.attempt != record.attempt
                or latest.agent_id != record.agent_id or latest.claimed_at != record.claimed_at):
            raise RuntimeError("CI slot admission lost its claim ownership")
        if state.phase != "ci_slot_wait":
            state = replace(state, phase="ci_slot_wait")
            save_run_state(self.home_path, state)
        active = self._active_worklink_lock_ids_for_scope(exclude_label=WORKLINK_EPIC_LABEL)
        if len(active) >= cap or self._earlier_ci_slot_waiter(record.issue_id):
            return False
        save_run_state(self.home_path, replace(state, phase="ci_repair"))
        return True

    def _shared_lock_table(self) -> dict[int, dict[str, Any]]:
        return self._reconciliation_locks(self._run("locks", "list", "--json", check=False))

    @staticmethod
    def _physical_reservation(lock: dict[str, Any], claimant: str | None) -> str | None:
        stamp = lock.get("claimed_at")
        if claimant is None or lock.get("agent_id") != claimant or not isinstance(stamp, str):
            return None
        try:
            claimed_at = datetime.fromisoformat(stamp)
        except ValueError:
            return None
        if claimed_at.tzinfo is None:
            return None
        identity = json.dumps([claimant, claimed_at.astimezone(UTC).isoformat()])
        return hashlib.sha256(identity.encode()).hexdigest()

    def shared_ci_reservation(self, issue_id: int) -> str | None:
        """Read the stable physical borrow; an unrecognized holder never matches."""
        lock = self._shared_lock_table().get(issue_id)
        if lock is None:
            return None
        return self._physical_reservation(lock, worklink_lock_claimant(self.home_path))

    def _shared_ci_wait_states(self, locks: dict[int, dict[str, Any]]) -> dict[int, WorklinkRunState]:
        from .ci_recovery import latest_ci_claim, same_ci_claim, shared_ci_wait_matches

        assert self.home_path is not None and self.pr_owners is not None
        claimant = worklink_lock_claimant(self.home_path)
        waiting = {}
        for issue, state in ci_wait_states(self.home_path, set(locks)).items():
            reservation = self._physical_reservation(locks[issue], claimant)
            if reservation is None or state.shared_ci_slot is None:
                continue
            try:
                claim = shared_ci_wait_matches(self.pr_owners, state, reservation)
                if claim is not None and same_ci_claim(latest_ci_claim(self, issue), claim):
                    waiting[issue] = state
            except (KeyError, OSError, RuntimeError, TypeError, ValueError):
                continue  # Unverifiable remote state consumes capacity.
        return waiting

    def _try_acquire_shared_ci_slot_locked(self, current: OwnerRecord, claim: ClaimRecord, *, cap: int) -> bool:
        from .ci_recovery import exact_shared_ci_slot, latest_ci_claim, same_ci_claim
        from .control import _sync_worklink_witness

        assert self.home_path is not None and self.pr_owners is not None
        def verify_reservation() -> None:
            reservation = self.shared_ci_reservation(claim.issue_id)
            if reservation is None or reservation != current.reservation:
                raise OwnershipRefused("CI slot admission lost its exact physical tracker reservation")
            if not same_ci_claim(latest_ci_claim(self, claim.issue_id), claim):
                raise OwnershipRefused("CI slot admission lost its exact claim ownership")

        verify_reservation()
        state = load_run_state(self.home_path, claim.issue_id)
        if state is None:
            raise OwnershipRefused("CI slot admission lost its exact run pointer")
        binding = exact_shared_ci_slot(self.home_path, current, state, claim)
        if state.phase == "ci_repair":
            if state.shared_ci_slot != binding:
                raise OwnershipRefused("CI repair slot does not match the current owner generation")
            # The earlier writer may have failed during its directory sync.
            _sync_worklink_witness(self.home_path, run_state_path(self.home_path, claim.issue_id))
            verify_reservation()
            return True
        if current.phase != "parked" or state.phase not in {"ci_wait", "ci_slot_wait"} or (
            state.shared_ci_slot is not None and state.shared_ci_slot != binding
        ):
            raise OwnershipRefused("CI slot admission lost its exact parked phase")
        waiting = replace(state, phase="ci_slot_wait", shared_ci_slot=binding)
        save_run_state(self.home_path, waiting, durable=True)
        active = self._active_worklink_lock_ids_for_scope(exclude_label=WORKLINK_EPIC_LABEL)
        if len(active) + self.pr_owners.remediation_slots() >= cap or self._earlier_ci_slot_waiter(claim.issue_id):
            return False
        save_run_state(self.home_path, replace(waiting, phase="ci_repair"), durable=True)
        verify_reservation()
        return True

    def _reconciliation_locks(self, result: subprocess.CompletedProcess[str]) -> dict[int, dict[str, Any]]:
        if result.returncode != 0:
            raise RuntimeError("reconciliation lock table unavailable")
        data = json.loads(result.stdout)
        try:
            entries = _lock_table_entries(data)
        except ValueError as exc:
            raise ValueError("reconciliation lock table has an invalid shape") from exc
        records: dict[int, dict[str, Any]] = {}
        for key, value in entries:
            if not isinstance(value, dict):
                raise ValueError("reconciliation lock omitted claimant")
            issue_id = _lock_issue_id(value)
            if issue_id is None and key is not None:
                issue_id = int(key)
            if issue_id is None or issue_id < 1 or issue_id in records:
                raise ValueError("reconciliation lock has an invalid issue identity")
            records[issue_id] = value
        return records

    def reconcile_orphan_locks(self, *, should_stop: Callable[[], bool] = lambda: False) -> list[int]:
        """Release only our locks with no retained state or live controller.

        Hold the same per-issue lease as controllers through revalidation and
        release, then re-read ownership under the claim mutex. Presence of even
        malformed run state is a fence. Factory records are checked for leaves
        too, so label drift cannot authorize release of an unfinished epic.
        No TTL, label mutation or forceful lock stealing is involved.
        """
        if self.home_path is None:
            return []
        home = self.home_path
        claimant = worklink_lock_claimant(home)
        if claimant is None:
            return []
        released: list[int] = []
        try:
            candidates = self._reconciliation_locks(self._run("locks", "list", "--json"))
        except (OSError, RuntimeError, ValueError):
            return released
        for issue_id, lock in candidates.items():
            if should_stop():
                break
            if lock.get("agent_id") != claimant:
                continue
            try:
                with factory_issue_resource_lock(home, issue_id) as acquired:
                    if not acquired:
                        continue

                    def verify() -> None:
                        # Revalidate under the mutex before EVERY release attempt.
                        current = self._reconciliation_locks(self.runner([
                            self.chainlink_bin, "locks", "list", "--json",
                        ])).get(issue_id, {})
                        if current.get("agent_id") != claimant:
                            raise _OrphanLockProtected("claimant_changed")
                        _require_safe_directory(run_state_path(home, issue_id).parent, create=False)
                        try:
                            run_state_path(home, issue_id).lstat()
                        except FileNotFoundError:
                            pass
                        else:
                            raise _OrphanLockProtected("run_state_retained")
                        records = load_factory_records_for_issue(home, issue_id)
                        if any(r.status is None or not r.status.valid or not r.status.is_terminal for r in records):
                            raise _OrphanLockProtected("factory_not_terminal")

                    result = self._run_with_retry(
                        "locks", "release", str(issue_id), home_path=home, before_attempt=verify,
                    )
                    if result.returncode != 0:
                        continue
                    released.append(issue_id)
                    reason = "no_run_state_or_live_controller_factory_absent_or_terminal"
                    log.info("Worklink orphan lock released: issue_id=%s claimant=%s reason=%s",
                             issue_id, claimant, reason)
                    if self.event_logger is not None:
                        self.event_logger("worklink_lock_reconciled", issue_id=issue_id,
                                          claimant=claimant, reason=reason)
            except (OSError, RuntimeError, ValueError) as exc:
                log.debug("Worklink orphan lock reconciliation skipped: issue_id=%s reason=%s", issue_id, exc)
        return released

    def release_owned_claims_for_shutdown(
        self,
    ) -> tuple[list[ClaimRecord], list[ShutdownClaimFailure]]:
        """Return this process's in-flight claims to ready, best-effort.

        Ownership is taken only from the latest structured claim comment. A
        different process/host therefore cannot be released even when both use
        the same underlying Chainlink tracker identity.
        """
        released: list[ClaimRecord] = []
        failed: list[ShutdownClaimFailure] = []
        try:
            issue_ids = self._list_issue_ids("worklink:in-progress")
        except Exception as exc:  # noqa: BLE001 - shutdown must continue
            log.warning("Worklink shutdown claim discovery failed: %s", exc)
            failed.append(ShutdownClaimFailure(issue_id=None, reason=f"discovery_failed: {exc}"))
            self._emit_shutdown_release_failures(released, failed)
            return released, failed

        for index, issue_id in enumerate(issue_ids):
            try:
                latest: ClaimRecord | None = None
                for record in claim_records_from_comments(self._issue_comments(issue_id)):
                    if record.issue_id != issue_id:
                        continue
                    if latest is None or _claim_is_newer(record, latest):
                        latest = record
                if latest is None or latest.agent_id != self.agent_id:
                    continue

                if operator_stop_requested(self.home_path, issue_id, latest.attempt):
                    # The run owns the terminal evidence and stop comment. This
                    # release must not forgive via a shutdown abort or re-arm it.
                    lock = self._run("locks", "release", str(issue_id), check=False)
                    if lock.returncode != 0:
                        raise RuntimeError((lock.stderr or lock.stdout).strip() or "chainlink lock release failed")
                    self._run("issue", "unlabel", str(issue_id), "worklink:ready")
                    self._run("issue", "unlabel", str(issue_id), "worklink:in-progress")
                    released.append(latest)
                    continue

                abort = ShutdownAbortRecord(
                    issue_id=issue_id,
                    attempt=latest.attempt,
                    agent_id=latest.agent_id,
                    claimed_at=latest.claimed_at,
                    aborted_at=self.clock(),
                )
                # Keep the issue dispatchable throughout partial failure: first
                # record forgiveness, then add ready, release the lock, and only
                # then remove in-progress. No forceful lock steal is used here.
                self._run("issue", "comment", str(issue_id), abort.to_comment())
                self._run("issue", "label", str(issue_id), "worklink:ready")
                lock = self._run("locks", "release", str(issue_id), check=False)
                if lock.returncode != 0:
                    raise RuntimeError(
                        (lock.stderr or lock.stdout).strip() or "chainlink lock release failed"
                    )
                self._run("issue", "unlabel", str(issue_id), "worklink:in-progress")
                released.append(latest)
            except Exception as exc:  # noqa: BLE001 - one claim cannot hang shutdown
                log.warning(
                    "Worklink shutdown claim release failed: issue_id=%s error=%s",
                    issue_id,
                    exc,
                )
                failed.append(
                    ShutdownClaimFailure(
                        issue_id=issue_id,
                        reason=f"{type(exc).__name__}: {exc}"[:500],
                    )
                )
                if isinstance(exc, subprocess.TimeoutExpired):
                    failed.extend(
                        ShutdownClaimFailure(
                            issue_id=remaining_issue_id,
                            reason="abandoned_after_timeout",
                        )
                        for remaining_issue_id in issue_ids[index + 1 :]
                    )
                    break
        self._emit_shutdown_release_failures(released, failed)
        return released, failed

    def _emit_shutdown_release_failures(
        self,
        released: list[ClaimRecord],
        failed: list[ShutdownClaimFailure],
    ) -> None:
        if self.event_logger is None or not failed:
            return
        try:
            self.event_logger(
                "worklink_shutdown_claim_release_failed",
                released_issue_ids=[record.issue_id for record in released],
                failed=[
                    {"issue_id": failure.issue_id, "reason": failure.reason}
                    for failure in failed
                ],
            )
        except Exception:  # noqa: BLE001 - telemetry cannot block shutdown
            pass

    def heartbeat_issue(self, record: ClaimRecord) -> ClaimRecord:
        """Append a refreshed claim record so the TTL reaper sees liveness."""
        updated = ClaimRecord(
            issue_id=record.issue_id,
            attempt=record.attempt,
            agent_id=record.agent_id,
            claimed_at=record.claimed_at,
            heartbeat_at=self.clock(),
            budget_attempt=record.budget_attempt,
        )
        self._run("issue", "comment", str(record.issue_id), updated.to_comment(), check=False)
        return updated

    def transition_issue(
        self,
        issue_id: int,
        *,
        status: str,
        review_ready: bool,
        attempt: int | None = None,
        reason: str | None = None,
    ) -> None:
        """Move Worklink labels after evidence validation."""
        stopped = status in {"failed", "stopped"} and operator_stop_requested(self.home_path, issue_id, attempt)
        self._run("issue", "unlabel", str(issue_id), "worklink:in-progress", check=False)
        self._run("issue", "unlabel", str(issue_id), "worklink:ready", check=False)
        self._run("issue", "unlabel", str(issue_id), "worklink:review", check=False)
        self._run("issue", "unlabel", str(issue_id), "worklink:blocked", check=False)
        self._run("issue", "unlabel", str(issue_id), "worklink:failed", check=False)
        self._run("issue", "unlabel", str(issue_id), "worklink:ci-runner-starved", check=False)
        self._run("issue", "unlabel", str(issue_id), "worklink:ci-waiting", check=False)
        if stopped:
            return
        if status in {"ci_runner_starved", "ci_waiting"}:
            # Resume the same attempt from the reaper, never dispatch a builder.
            label = "worklink:ci-runner-starved" if status == "ci_runner_starved" else "worklink:ci-waiting"
            self._run("issue", "label", str(issue_id), label)
            if reason:
                self._run("issue", "comment", str(issue_id), f"CI waiting: {reason}; scheduled reaper rechecks live CI")
            return
        if review_ready:
            self._run("issue", "label", str(issue_id), "worklink:review")
            return
        if status == "blocked" or (attempt is not None and attempt >= self.max_attempts):
            self._run("issue", "label", str(issue_id), "worklink:blocked")
        else:
            self._run("issue", "label", str(issue_id), "worklink:ready")
        if reason:
            prefix = "WORKLINK_BLOCKED" if status == "blocked" else "WORKLINK_FAILED"
            self._run("issue", "comment", str(issue_id), f"{prefix} {reason}")

    def next_attempt(self, comments: Iterable[str]) -> int:
        """The globally monotonic attempt number a fresh claim would take.

        Only the attempt BUDGET is reset. ``claim_records_from_comments`` still
        reports every claim, because the duplicate-liveness guard and the stale
        claim reaper judge live runs from those records — forgetting them here
        would let a second run claim an issue a live run already holds. Admission
        checks liveness before exhaustion, so a reset cannot smuggle a concurrent
        build past that guard.

        Reset markers forgive the attempt budget, not attempt ordinals. Keeping
        ordinals monotonic prevents collisions with retained checkout directories,
        branches, and evidence files from earlier reset generations.
        """
        records, _generation = _scan_claim_comments(comments)
        attempts = [record.attempt for record in records]
        if not attempts:
            return 1
        return max(attempts) + 1

    def attempt_budget(
        self, comments: Iterable[str], *, home_path: Path | None = None,
        projected_clean_park: ClaimRecord | None = None,
    ) -> AttemptBudget:
        """Compute one accounting view, optionally projecting a verified future park.

        Projection is for pre-stop planning only; it never publishes credit.
        All real admission and diagnostic counts use durable evidence.

        Charged attempts in the active reset generation.

        The first bounded set of valid shutdown markers across the leaf's
        history forgive their matching claims. Attempt ordinals still advance,
        preventing checkout/branch/evidence collisions.
        """
        records, aborts, stops, deferrals, lease_waits, generation = _scan_claim_history(comments)
        claim_keys = {
            (record.issue_id, record.attempt, record.agent_id, record.claimed_at)
            for record in records
        }
        forgiven: set[tuple[int, int, str, datetime]] = set()
        for abort in aborts:
            key = (abort.issue_id, abort.attempt, abort.agent_id, abort.claimed_at)
            if key not in claim_keys or key in forgiven:
                continue
            if len(forgiven) >= MAX_SHUTDOWN_ABORT_FORGIVENESS:
                break
            forgiven.add(key)
        forgiven.update(
            key for stop in stops
            if (key := (stop.issue_id, stop.attempt, stop.agent_id, stop.claimed_at)) in claim_keys
        )
        active_claims = {
            (record.issue_id, record.attempt, record.agent_id, record.claimed_at)
            for record in records
            if record.generation == generation
        }
        deferred_keys: set[tuple[int, int, str, datetime]] = set()
        for deferred in deferrals:
            key = (deferred.issue_id, deferred.attempt, deferred.agent_id, deferred.claimed_at)
            if deferred.generation != generation or key not in active_claims or key in deferred_keys:
                continue
            if len(deferred_keys) >= MAX_BASE_FETCH_DEFERRAL_FORGIVENESS:
                break
            deferred_keys.add(key)
        forgiven.update(deferred_keys)
        lease_keys: set[tuple[int, int, str, datetime]] = set()
        for hold in lease_waits:
            key = (hold.issue_id, hold.attempt, hold.agent_id, hold.claimed_at)
            if hold.generation != generation or key not in active_claims or key in lease_keys:
                continue
            if len(lease_keys) >= MAX_LEASE_WAIT_RELEASES:
                break
            lease_keys.add(key)
        forgiven.update(lease_keys)
        home = home_path if home_path is not None else self.home_path
        clean_parks = {
            key for record in records
            if record.generation == generation
            and home is not None
            and (key := (record.issue_id, record.attempt, record.agent_id, record.claimed_at)) not in forgiven
            and _read_clean_park(home, record)
        }
        if projected_clean_park is not None:
            key = (projected_clean_park.issue_id, projected_clean_park.attempt,
                   projected_clean_park.agent_id, projected_clean_park.claimed_at)
            if key in active_claims and key not in forgiven:
                clean_parks.add(key)
        budget = AttemptBudget(len(active_claims - forgiven - clean_parks), len(clean_parks), generation)
        log.debug(
            "Worklink attempt budget: issue_id=%s generation=%s charged=%s clean_parks=%s shutdown_or_other_forgiven=%s",
            ",".join(str(value) for value in sorted({r.issue_id for r in records})), generation,
            budget.charged, budget.clean_parks, len(active_claims & forgiven),
        )
        return budget

    def _attempt_grants(self, home: Path | None, issue_id: int, generation: int) -> tuple[int, ...]:
        # Reuse the bounded, no-symlink, same-owner JSON reader. Comments alone
        # are not authority for unlimited operator grants (unlike bounded resets).
        if home is None:
            return ()
        loaded = _read_factory_record_path(
            home / "state/worklink/attempt-grants" / f"{issue_id}.json",
        )
        if loaded is None:
            return ()
        payload, _raw = loaded
        if (type(payload.get("issue_id")) is not int or payload["issue_id"] != issue_id
                or type(payload.get("generation")) is not int or payload["generation"] < 0
                or not isinstance(payload.get("attempts"), list)
                or any(type(attempt) is not int or attempt < 1 for attempt in payload["attempts"])):
            raise ValueError("invalid per-leaf attempt grant record")
        return tuple(payload["attempts"]) if payload["generation"] == generation else ()

    def grant_attempt(self, issue_id: int, *, reason: str) -> int:
        """Grant one credit under the operator CLI's issue lease and claim mutex.

        The CLI checks leaf process state and requires the claim lock to be absent.
        Activation is last: neither an unaudited grant nor a bare Chainlink
        comment changes admission. Audit failures leave the budget unchanged.
        """
        if self.home_path is None or self.event_logger is None:
            raise ValueError("attempt grants require an operator home and durable event logger")
        if issue_id <= 0 or not reason.strip():
            raise ValueError("a positive issue id and non-empty reason are required")
        comments = self._issue_comments(issue_id, strict=True)
        labels = self._issue_labels(issue_id, strict=True)
        if "worklink:in-progress" in labels:
            raise ValueError("grant-attempt requires a non-running leaf")
        # Epic recovery requires the standard proof, without the legacy cleanup exception.
        _require_factory_quiescent(
            self.home_path, issue_id, allow_missing_start_ticks=WORKLINK_EPIC_LABEL not in labels,
        )
        budget = self.attempt_budget(comments)
        attempt = self.next_attempt(comments)
        grants = self._attempt_grants(self.home_path, issue_id, budget.generation)
        if budget.charged < self.max_attempts or attempt in grants:
            raise ValueError("leaf still has claim attempts left")
        # Bind the credit to one monotonic ordinal, rather than raising a limit.
        # This also works when historical usage already exceeds today's limit.
        granted_attempts = [*grants, attempt]
        payload = {
            "issue_id": issue_id, "generation": budget.generation, "attempts": granted_attempts,
            "attempt": attempt,
            "grant_id": str(uuid.uuid4()), "reason": reason.strip(),
            "granted_at": self.clock().isoformat(),
        }
        path = self.home_path / "state/worklink/attempt-grants" / f"{issue_id}.json"
        _require_safe_directory(path.parent, create=True)
        self._run("issue", "comment", str(issue_id), ATTEMPT_GRANT_PREFIX + json.dumps(payload, sort_keys=True))
        self.event_logger("worklink_attempt_granted", **payload)
        atomic_write_json(path, payload, mode=0o600)
        return len(granted_attempts)

    def attempts_used(self, comments: Iterable[str], *, home_path: Path | None = None) -> int:
        return self.attempt_budget(comments, home_path=home_path).charged

    def reap_stale_claims(
        self,
        records: Iterable[ClaimRecord],
        *,
        ttl: timedelta,
        release_only_issue_ids: Iterable[int] = (),
        before_rearm: Callable[[ClaimRecord, str], None] | None = None,
    ) -> ReapResult:
        """Release stale claims and move the issue back to ready or blocked.

        ``chainlink locks steal`` is forceful in the verified Chainlink version,
        so staleness is decided here from claim/heartbeat timestamps before the
        steal is attempted.
        """
        now = self.clock()
        release_only_ids = set(release_only_issue_ids)
        reaped: list[ClaimRecord] = []
        examined = 0
        skipped: dict[str, int] = {}
        skipped_issue_ids: dict[str, list[int]] = {}

        def record_skip(reason: str, issue_id: int) -> None:
            skipped[reason] = skipped.get(reason, 0) + 1
            sample = skipped_issue_ids.setdefault(reason, [])
            if len(sample) < REAPER_SKIP_SAMPLE_LIMIT:
                sample.append(issue_id)

        for record in records:
            if not record.is_stale(now, ttl):
                continue
            examined += 1
            waiting = ci_wait_states(self.home_path, {record.issue_id}).get(record.issue_id)
            if waiting is not None and waiting.phase == "ci_wait":
                # CI recovery verifies publication/ownership and retains the
                # original attempt even after an outage longer than the TTL.
                record_skip("ci_wait_recovery_required", record.issue_id)
                continue
            try:
                lock_held = self._lock_still_held_by(record)
            except RuntimeError:
                record_skip("lock_query_failed", record.issue_id)
                continue
            if not lock_held:
                record_skip("lock_not_held", record.issue_id)
                continue
            current = record
            for candidate in claim_records_from_comments(self._issue_comments(record.issue_id)):
                if candidate.issue_id == record.issue_id and _claim_is_newer(candidate, current):
                    current = candidate
            if current != record:
                record_skip("claim_changed", record.issue_id)
                continue
            try:
                labels = self._issue_labels(record.issue_id, strict=True)
            except (RuntimeError, OSError):
                record_skip("epic_label_unavailable", record.issue_id)
                continue
            is_epic = WORKLINK_EPIC_LABEL in labels
            review_only = "worklink:review" in labels and "worklink:in-progress" not in labels
            if (is_epic or record.issue_id in release_only_ids) and not review_only:
                record_skip("epic_not_review_only", record.issue_id)
                continue
            release_only = is_epic or record.issue_id in release_only_ids
            review_evidence = (
                None
                if release_only
                else self.review_ready_evidence(record.issue_id)
            )
            in_progress = self._issue_has_label(record.issue_id, "worklink:in-progress")
            if not release_only and review_evidence is None and in_progress:
                transition = (
                    "blocked"
                    if (record.budget_attempt or record.attempt) >= self.max_attempts
                    else "ready"
                )
                if before_rearm is not None:
                    try:
                        before_rearm(record, transition)
                    except Exception as exc:
                        record_skip("incident_record_failed", record.issue_id)
                        if self.event_logger is not None:
                            self.event_logger(
                                "worklink_claim_reap_incident_failed",
                                issue_id=record.issue_id,
                                attempt=record.attempt,
                                error=str(exc),
                            )
                        continue
            steal = self._run("locks", "steal", str(record.issue_id), check=False)
            self._emit_claim_stolen(
                issue_id=record.issue_id,
                prior=record,
                now=now,
                guard_outcome="stale_lock_confirmed",
                result=steal,
            )
            if steal.returncode != 0:
                record_skip("lock_steal_failed", record.issue_id)
                continue
            # A leaf may have published before terminal label routing failed,
            # including after in-progress was removed. Repair from publication
            # evidence before releasing its last discoverable recovery handle.
            if review_evidence is not None:
                self.transition_issue(record.issue_id, status="completed", review_ready=True)
                self._run("locks", "release", str(record.issue_id))
                reaped.append(record)
                continue
            if release_only or not in_progress:
                self._run("locks", "release", str(record.issue_id), check=False)
                record_skip("in_progress_label_missing", record.issue_id)
                continue
            self._run("locks", "release", str(record.issue_id), check=False)
            self._run("issue", "unlabel", str(record.issue_id), "worklink:in-progress", check=False)
            self._run("issue", "label", str(record.issue_id), f"worklink:{transition}")
            payload = {
                "issue_id": record.issue_id,
                "stale_agent_id": record.agent_id,
                "attempt": record.attempt,
                "transition": transition,
                "last_heartbeat": (
                    record.heartbeat_at.isoformat() if record.heartbeat_at else None
                ),
                "resulting_label": f"worklink:{transition}",
                "reaped_at": now.isoformat(),
            }
            self._run(
                "issue",
                "comment",
                str(record.issue_id),
                REAPER_PREFIX + json.dumps(payload, sort_keys=True),
            )
            self._record_leaf_ending(
                "leaf_claim_reaped", record.issue_id, record.attempt,
                reason=(f"stale claim: agent={record.agent_id}; last heartbeat="
                        f"{payload['last_heartbeat'] or record.claimed_at.isoformat()}; "
                        f"reaped at={payload['reaped_at']}; resulting label={payload['resulting_label']}"),
            )
            if self.event_logger is not None:
                self.event_logger(
                    "worklink_claim_reaped",
                    issue_id=record.issue_id,
                    agent_id=record.agent_id,
                    last_heartbeat=payload["last_heartbeat"],
                    resulting_label=payload["resulting_label"],
                )
            reaped.append(record)
        if self.event_logger is not None and skipped:
            self.event_logger(
                "worklink_claim_reap_skipped",
                examined=examined,
                skipped=skipped,
                skipped_issue_ids=skipped_issue_ids,
                sample_limit=REAPER_SKIP_SAMPLE_LIMIT,
            )
        return ReapResult(
            reaped=reaped,
            examined=examined,
            skipped=skipped,
            skipped_issue_ids=skipped_issue_ids,
        )

    def _issue_labels(self, issue_id: int, *, strict: bool = False) -> set[str]:
        """Return current labels when Chainlink exposes them, otherwise empty."""
        result = self._run("issue", "show", str(issue_id), "--json", check=False)
        if result.returncode != 0:
            if strict:
                raise RuntimeError("issue labels unavailable")
            return set()
        try:
            data = json.loads(result.stdout or "{}")
        except json.JSONDecodeError:
            if strict:
                raise RuntimeError("issue labels unavailable")
            return set()
        if strict and (
            not isinstance(data, dict) or not isinstance(data.get("labels"), (list, dict))
        ):
            raise RuntimeError("issue labels unavailable")
        raw_labels = data.get("labels")
        labels: set[str] = set()
        if isinstance(raw_labels, list):
            for item in raw_labels:
                if isinstance(item, str):
                    labels.add(item)
                elif isinstance(item, dict):
                    name = item.get("name") or item.get("label")
                    if name:
                        labels.add(str(name))
                    elif strict:
                        raise RuntimeError("issue labels unavailable")
                elif strict:
                    raise RuntimeError("issue labels unavailable")
        elif isinstance(raw_labels, dict):
            labels.update(str(name) for name in raw_labels)
        return labels

    def _issue_has_label(
        self,
        issue_id: int,
        label: str,
        *,
        default_on_unavailable: bool | None = True,
    ) -> bool | None:
        """Best-effort current-label check for reaper race avoidance.

        Reaper discovery is necessarily two-step (list in-progress, then inspect
        comments). A worker can transition the issue to review/blocked between
        discovery and ``locks steal``. When ``issue show --json`` exposes labels,
        refuse to relabel anything no longer in-progress. If the label shape is
        unavailable, callers choose the safe result for their operation. The
        in-progress race guards preserve prior behavior with the default ``True``;
        the epic exclusion passes ``None`` so it can fail closed *and* record that
        the label read was unavailable instead of silently treating every issue
        as an epic.
        """
        result = self._run("issue", "show", str(issue_id), "--json", check=False)
        if result.returncode != 0:
            return default_on_unavailable
        try:
            data = json.loads(result.stdout or "{}")
        except json.JSONDecodeError:
            return default_on_unavailable
        raw_labels = data.get("labels")
        if raw_labels is None:
            return default_on_unavailable
        labels: set[str] = set()
        if isinstance(raw_labels, list):
            for item in raw_labels:
                if isinstance(item, str):
                    labels.add(item)
                elif isinstance(item, dict):
                    name = item.get("name") or item.get("label")
                    if name:
                        labels.add(str(name))
        elif isinstance(raw_labels, dict):
            labels.update(str(name) for name in raw_labels)
        return label in labels

    def _lock_still_held_by(self, record: ClaimRecord) -> bool:
        """Return whether the issue still owns a Chainlink exclusivity lock.

        If the original worker already released the lock during its normal
        transition, do not steal/relabel the issue back to ready. The lock's
        ``agent_id`` is the Chainlink tracker identity, while ``record.agent_id``
        is the Worklink process identity; comparing them made every normally
        shaped live lock invisible to the reaper. Claim ownership and freshness
        therefore come from the latest structured claim comment, while this
        guard checks only that the issue lock still exists.
        """
        result = self._run("locks", "list", "--json", check=False)
        if result.returncode != 0:
            raise RuntimeError(
                (result.stderr or result.stdout).strip()
                or f"chainlink locks list failed (rc={result.returncode})"
            )
        try:
            data = json.loads(result.stdout or "{}")
        except json.JSONDecodeError as exc:
            raise RuntimeError("chainlink locks list returned invalid JSON") from exc
        locks = data.get("locks", data if isinstance(data, list) else {})
        lock: Any | None = None
        if isinstance(locks, dict):
            lock = locks.get(str(record.issue_id))
            if lock is None:
                for value in locks.values():
                    if isinstance(value, dict) and _lock_issue_id(value) == record.issue_id:
                        lock = value
                        break
        elif isinstance(locks, list):
            for value in locks:
                if isinstance(value, dict) and _lock_issue_id(value) == record.issue_id:
                    lock = value
                    break
        if lock is None:
            return False
        return True

    # ---- Discovery / concurrency (slice-3 autonomy) ------------------

    def _list_issue_ids(self, label: str | None, *, status: str = "open") -> list[int]:
        """Query issue ids, optionally carrying ``label``; raise on failure.

        The strict path behind the safety cap: it must distinguish "no active
        claims" from "couldn't read active claims" so the cap can fail closed.
        """
        args = ["issue", "list"]
        if label is not None:
            args.extend(["--label", label])
        args.extend(["--status", status, "--json"])
        result = self._run(*args, check=False)
        if result.returncode != 0:
            raise RuntimeError(
                (result.stderr or result.stdout).strip()
                or f"chainlink issue list failed (rc={result.returncode})"
            )
        try:
            data = json.loads(result.stdout or "[]")
        except json.JSONDecodeError as exc:
            raise RuntimeError(
                "chainlink issue list returned invalid JSON"
            ) from exc
        issues = data if isinstance(data, list) else data.get("issues", [])
        ids: list[int] = []
        for item in issues:
            if not isinstance(item, dict):
                continue
            raw = item.get("id")
            if raw is None:
                raw = item.get("number")
            try:
                ids.append(int(raw))
            except (TypeError, ValueError):
                continue
        return ids

    def issue_ids_with_label(self, label: str, *, status: str = "open") -> list[int]:
        """Best-effort id list for ``label`` ([] on any query failure).

        Use for *discovery* (ready-queue scan, reaper sweep) where a missing
        list just means "do less this cycle". The concurrency CAP must NOT use
        this — see :meth:`active_worklink_lock_count`, which fails closed instead.
        """
        try:
            return self._list_issue_ids(label, status=status)
        except RuntimeError:
            return []

    def issue_ids(self, *, status: str = "open") -> list[int]:
        """Best-effort issue id list without a label filter."""
        try:
            return self._list_issue_ids(None, status=status)
        except RuntimeError:
            return []

    def active_claim_count(self) -> int:
        """Number of ``worklink:in-progress`` issues.

        Kept for discovery/telemetry compatibility. The autonomous concurrency
        cap uses :meth:`active_worklink_lock_count` instead: labels are applied
        after process start, while locks are the atomic reservation surface.
        """
        return len(self._list_issue_ids("worklink:in-progress"))

    def active_worklink_lock_count(
        self,
        *,
        label: str | None = None,
        exclude_label: str | None = None,
    ) -> int:
        """Number of local-phase reservations (all locks for an epic scope).

        RAISES if the lock table can't be read or parsed, so the cap fails
        closed. Chainlink locks are the atomic reservation mechanism; counting
        them avoids the label-based check-then-act window where a worker has
        been admitted but has not yet applied ``worklink:in-progress``.
        """
        count = len(
            self._active_worklink_lock_ids_for_scope(
                label=label,
                exclude_label=exclude_label,
            )
        )
        if self.pr_owners is not None and label != WORKLINK_EPIC_LABEL:
            count += self.pr_owners.remediation_slots()
        return count

    def _active_worklink_lock_ids_for_scope(
        self,
        *,
        label: str | None = None,
        exclude_label: str | None = None,
    ) -> set[int]:
        if label is not None and exclude_label is not None:
            raise ValueError("active lock scope accepts label or exclude_label, not both")
        if self.pr_owners is not None and label != WORKLINK_EPIC_LABEL:
            from .ci_recovery import retained_ci_slots_without_lock

            locks = self._shared_lock_table()
            active = set(locks) - self._shared_ci_wait_states(locks).keys()
            active.update(retained_ci_slots_without_lock(self.pr_owners, set(locks)))
            return scope_active_worklink_lock_ids(
                active,
                label_ids=self._list_issue_ids(label) if label is not None else None,
                exclude_ids=self._list_issue_ids(exclude_label) if exclude_label is not None else None,
            )
        active_ids = self._active_worklink_lock_ids(
            require_identity=label is not None or exclude_label is not None
        )
        label_ids = self._list_issue_ids(label) if label is not None else None
        exclude_ids = self._list_issue_ids(exclude_label) if exclude_label is not None else None
        scoped = scope_active_worklink_lock_ids(
            active_ids,
            label_ids=label_ids,
            exclude_ids=exclude_ids,
        )
        # Factory/epic accounting intentionally keeps its historical lock count.
        if label != WORKLINK_EPIC_LABEL:
            return local_phase_lock_ids(self.home_path, scoped)
        return scoped

    def _active_worklink_lock_ids(self, *, require_identity: bool) -> set[int]:
        result = self._run("locks", "list", "--json", check=False)
        if result.returncode != 0:
            raise RuntimeError(
                (result.stderr or result.stdout).strip()
                or f"chainlink locks list --json failed (rc={result.returncode})"
            )
        try:
            data = json.loads(result.stdout or "{}")
        except json.JSONDecodeError as exc:
            raise RuntimeError("chainlink locks list --json returned invalid JSON") from exc
        try:
            entries = _lock_table_entries(data)
        except ValueError as exc:
            raise RuntimeError("chainlink locks list --json returned unexpected shape") from exc
        ids: set[int] = set()
        anonymous = 0
        for key, value in entries:
            raw = _lock_issue_id(value) if isinstance(value, dict) else None
            if raw is None:
                try:
                    raw = int(key)
                except (TypeError, ValueError):
                    if require_identity:
                        raise RuntimeError("chainlink locks list --json omitted issue identity")
                    anonymous += 1
                    continue
            ids.add(raw)
        # Allocate only after reading every identity, below all parsed IDs (even
        # negative ones), so anonymous reservations never disappear in the set.
        floor = min(0, min(ids, default=0))
        ids.update(range(floor - anonymous, floor))
        return ids

    def _issue_comments(self, issue_id: int, *, strict: bool = False) -> list[str]:
        result = self._run("issue", "show", str(issue_id), "--json", check=False)
        if result.returncode != 0:
            if strict:
                raise RuntimeError("chainlink issue show failed while reading comments")
            return []
        try:
            payload = json.loads(result.stdout if strict else result.stdout or "{}")
        except json.JSONDecodeError:
            if strict:
                raise
            return []
        if strict and (
            not isinstance(payload, dict)
            or not isinstance(payload.get("comments"), list)
            or any(not isinstance(item, (str, dict)) for item in payload["comments"])
        ):
            raise RuntimeError("chainlink issue show returned unexpected comments shape")
        out: list[str] = []
        for item in payload.get("comments") or ():
            if isinstance(item, str):
                out.append(item)
            elif isinstance(item, dict):
                text = item.get("content") or item.get("text") or item.get("body") or ""
                if text:
                    out.append(str(text))
        return out

    def reap_home(
        self,
        *,
        ttl: timedelta,
        before_rearm: Callable[[ClaimRecord, str], None] | None = None,
    ) -> ReapResult:
        """Discover ``worklink:in-progress`` issues, gather the latest claim
        record per issue from their comments, and reap any stale ones.

        This is the entry point the scheduler's TTL-reaper callable uses:
        it owns the discovery so :meth:`reap_stale_claims` stays a pure,
        records-in transform that's trivial to unit-test.
        """
        latest: dict[int, ClaimRecord] = {}
        release_only_ids: set[int] = set()
        discovery_skipped: dict[str, int] = {}
        try:
            issue_ids = set(self._list_issue_ids("worklink:in-progress"))
        except RuntimeError as exc:
            log.warning("Worklink reaper issue discovery failed: %s", exc)
            issue_ids = set()
            discovery_skipped["issue_discovery_failed"] = 1
        try:
            # Locks are the authoritative reservation surface. Including them
            # recovers terminal-phase leaks after transition removed in-progress;
            # freshness and holder checks below still prevent stealing live runs.
            issue_ids.update(self._active_worklink_lock_ids(require_identity=True))
        except RuntimeError as exc:
            log.warning("Worklink reaper lock discovery failed: %s", exc)
            discovery_skipped["lock_discovery_failed"] = 1
        for issue_id in sorted(issue_ids):
            # Factory claims have a longer runtime than leaves. If labels cannot
            # be read, fail closed and skip the issue rather than applying the
            # leaf TTL to a factory lock whose epic marker could not be observed.
            try:
                labels = self._issue_labels(issue_id, strict=True)
            except (RuntimeError, OSError):
                discovery_skipped["epic_label_unavailable"] = (
                    discovery_skipped.get("epic_label_unavailable", 0) + 1
                )
                continue
            if WORKLINK_EPIC_LABEL in labels:
                if "worklink:review" not in labels or "worklink:in-progress" in labels:
                    continue
                # Pin cleanup to release-only even if labels change after stealing.
                release_only_ids.add(issue_id)
            for record in claim_records_from_comments(self._issue_comments(issue_id)):
                current = latest.get(record.issue_id)
                if current is None or _claim_is_newer(record, current):
                    latest[record.issue_id] = record
        result = self.reap_stale_claims(
            latest.values(),
            ttl=ttl,
            release_only_issue_ids=release_only_ids,
            before_rearm=before_rearm,
        )
        if not discovery_skipped:
            return result
        return ReapResult(
            reaped=result.reaped,
            examined=result.examined,
            skipped={**discovery_skipped, **result.skipped},
            skipped_issue_ids=result.skipped_issue_ids,
        )

    def _attempts_exhausted(
        self, issue_id: int, attempts: int, *, issue_title: str = "", home: Path | None = None,
        generation: int = 0, clean_parks: int = 0,
    ) -> None:
        self._run("issue", "unlabel", str(issue_id), "worklink:ready", check=False)
        self._run("issue", "unlabel", str(issue_id), "worklink:in-progress", check=False)
        self._run("issue", "label", str(issue_id), "worklink:blocked")
        self._run(
            "issue",
            "comment",
            str(issue_id),
            REAPER_PREFIX
            + json.dumps(
                {
                    "issue_id": issue_id,
                    "attempts": attempts,
                    "transition": "blocked",
                    "reason": "attempts_exhausted",
                    "generation": generation,
                    "clean_parks": clean_parks,
                },
                sort_keys=True,
            ),
        )
        self._record_leaf_ending(
            "leaf_attempts_exhausted", issue_id, attempts,
            reason=(f"issue {issue_id}: attempts exhausted: "
                    f"{attempts} of {self.max_attempts} allowed attempts used; "
                    f"clean_parks={clean_parks} credited"),
            issue_title=issue_title, home=home,
            occurrence_id=f"claim-reset-generation:{generation}",
        )

    def _record_leaf_ending(
        self, kind: str, issue_id: int, attempt: int, *, reason: str,
        issue_title: str = "", home: Path | None = None, occurrence_id: str = "",
    ) -> None:
        home = home or self.home_path
        if home is None:
            return
        # Fetch only optional descriptive fields after all authoritative mutations.
        evidence_path = None
        evidence: dict[str, Any] = {}
        try:
            if not issue_title:
                shown = self._run("issue", "show", str(issue_id), "--json", check=False)
                if shown.returncode == 0:
                    title = json.loads(shown.stdout or "{}").get("title", "")
                    issue_title = title if isinstance(title, str) else ""
        except Exception:
            pass
        try:
            found = _find_latest_evidence_file_for_issue(home, issue_id)
            evidence_path, evidence = found if found else (None, {})
            if found and kind == "leaf_claim_reaped" and evidence.get("attempt") != attempt:
                evidence_path, evidence = None, {}
        except Exception:
            pass
        record_leaf_transition_best_effort(
            home, kind=kind, issue_id=issue_id, issue_title=issue_title,
            attempt=attempt, reason=reason, occurrence_id=occurrence_id,
            evidence_path=str(evidence_path) if evidence_path else None,
            transcript_path=evidence.get("transcript"),
            checkout=evidence.get("checkout"), branch=evidence.get("branch"),
        )

    def _run(self, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
        result = self._run_with_retry(*args, home_path=self.home_path)
        if check and result.returncode != 0:
            raise RuntimeError((result.stderr or result.stdout).strip() or f"chainlink {' '.join(args)} failed")
        return result
