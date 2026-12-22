"""Operator status, stop, and startup reconciliation for Worklink runs."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
import fcntl
import json
import os
from pathlib import Path
import shlex
import subprocess
from typing import Any, Callable, Iterator, Sequence

from .compute import LaunchHandle, LocalSubprocessComputeBackend
from .factory_state import (
    FactoryRecordListing,
    FactoryRecordLoadFailure,
    FactoryRunRecord,
    LIVE_CONTROLLER_PHASES,
    RETAINED_CONTROLLER_PHASES,
    archive_factory_record_for_issue,
    factory_checkout_interlock,
    factory_issue_resource_lock,
    factory_record_run_ids,
    factory_process_is_alive,
    factory_process_is_verified_dead,
    load_factory_records_for_issue,
    list_factory_records,
    save_factory_record,
)
from .run_state import (
    OrphanBlockRecord,
    WorklinkRunState,
    clear_orphan_block_record,
    clear_run_state,
    elapsed_seconds,
    list_run_states,
    load_run_state,
    process_identity_verified,
    process_is_alive,
    runs_dir,
    save_orphan_block_record,
    save_run_state,
)
from .session_diagnostics import SessionOperationError
from mimir._atomic import atomic_write_json

Runner = Callable[[Sequence[str]], subprocess.CompletedProcess[str]]
EventLogger = Callable[..., None]

_CHAINLINK_COMMAND_TIMEOUT_SECONDS = 10

# Status consumers must allow only known quiescent classifications; everything
# else (including future classifications) requires operator reconciliation.
CLEAN_CLASSIFICATION = "clean"
CLOSED_RETAINED_CLASSIFICATION = "closed-retained"
PARKED_CLASSIFICATION = "parked"
RETAINED_CLASSIFICATIONS = RETAINED_CONTROLLER_PHASES | frozenset({
    CLOSED_RETAINED_CLASSIFICATION, PARKED_CLASSIFICATION,
})
NON_BLOCKING_CLASSIFICATIONS = RETAINED_CLASSIFICATIONS | frozenset({CLEAN_CLASSIFICATION})


def _operator_stop_path(home: Path, issue_id: int) -> Path:
    return runs_dir(home).parent / "operator-stops" / f"{issue_id}.json"


def operator_stop_requested(home: Path | None, issue_id: int, attempt: int | None, *,
                            opencode_session_id: str | None = None,
                            lock_session: str | None = None) -> bool:
    """Only the stopped issue's exact claim attempt may use this marker."""
    if home is None or attempt is None:
        return False
    try:
        data = json.loads(_operator_stop_path(home, issue_id).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    identity = lock_session or opencode_session_id
    return bool(isinstance(data, dict) and data.get("issue_id") == issue_id and data.get("attempt") == attempt
                and (identity is None or data.get("lock_session", data.get("opencode_session_id")) == identity))


def _mark_operator_stop(home: Path, issue_id: int, attempt: int, *, opencode_session_id: str | None = None,
                        lock_session: str | None = None) -> None:
    path = _operator_stop_path(home, issue_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(path, {"issue_id": issue_id, "attempt": attempt,
                            **({"opencode_session_id": opencode_session_id} if opencode_session_id is not None else {}),
                            **({"lock_session": lock_session} if lock_session is not None else {})})


def clear_legacy_factory_stop(home: Path, issue_id: int, attempt: int) -> None:
    """After old-host quiescence, do not carry an unscoped legacy stop into a new host."""
    with _claim_mutex(home):
        path = _operator_stop_path(home, issue_id)
        try:
            data = json.loads(path.read_text())
        except (OSError, ValueError):
            return
        if (isinstance(data, dict) and data.get("issue_id") == issue_id and data.get("attempt") == attempt
                and "opencode_session_id" not in data and "lock_session" not in data):
            path.unlink(missing_ok=True)


@dataclass(frozen=True)
class WorklinkStatus:
    issue_id: int | None
    classification: str
    label_in_progress: bool | None
    state: WorklinkRunState | None
    elapsed_s: float | None
    disagreement: str | None = None
    factory_record: FactoryRunRecord | None = None
    factory_run_id: str | None = None


@dataclass(frozen=True)
class WorklinkStopResult:
    issue_id: int
    stopped: bool
    state_cleared: bool = False
    claim_released: bool = False
    label_cleared: bool = False
    reason: str | None = None


def _runner(home: Path, chainlink_bin: str = "chainlink") -> Runner:
    def run(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        try:
            return subprocess.run(
                list(args),
                cwd=home,
                capture_output=True,
                text=True,
                check=False,
                timeout=_CHAINLINK_COMMAND_TIMEOUT_SECONDS,
            )
        except subprocess.TimeoutExpired as exc:
            stdout = (
                exc.stdout.decode("utf-8", "replace")
                if isinstance(exc.stdout, bytes)
                else (exc.stdout or "")
            )
            stderr = (
                exc.stderr.decode("utf-8", "replace")
                if isinstance(exc.stderr, bytes)
                else (exc.stderr or "")
            )
            timeout_message = (
                f"chainlink timed out after {_CHAINLINK_COMMAND_TIMEOUT_SECONDS}s"
            )
            stderr = f"{stderr.rstrip()}\n{timeout_message}" if stderr else timeout_message
            return subprocess.CompletedProcess(args, 124, stdout=stdout, stderr=stderr)

    return run


def _open_issue_ids(run: Runner, chainlink_bin: str) -> tuple[set[int], str | None]:
    result = run([chainlink_bin, "issue", "list", "--status", "open", "--json"])
    if result.returncode != 0:
        return set(), (
            (result.stderr or result.stdout).strip() or "chainlink issue list failed"
        )
    try:
        payload = json.loads(result.stdout or "[]")
    except json.JSONDecodeError:
        return set(), "chainlink issue list returned invalid JSON"
    if isinstance(payload, list):
        items = payload
    elif isinstance(payload, dict):
        items = payload.get("issues", [])
    else:
        return set(), "chainlink issue list returned invalid JSON payload"
    if not isinstance(items, list):
        return set(), "chainlink issue list returned invalid issues"
    issue_ids: set[int] = set()
    for item in items:
        if not isinstance(item, dict):
            continue
        try:
            issue_ids.add(int(item.get("id", item.get("number"))))
        except (TypeError, ValueError):
            continue
    return issue_ids, None


def _worklink_issue_labels(
    run: Runner, chainlink_bin: str, issue_ids: set[int],
    *, details: dict[int, dict[str, Any]] | None = None,
) -> tuple[dict[int, set[str]], dict[int, str]]:
    labels_by_issue: dict[int, set[str]] = {}
    errors: dict[int, str] = {}
    # `issue list --json` omits labels and blocked_by. Only `issue show` is a
    # valid source for reconciliation data.
    for issue_id in sorted(issue_ids):
        result = run([chainlink_bin, "issue", "show", str(issue_id), "--json"])
        if result.returncode != 0:
            errors[issue_id] = (
                (result.stderr or result.stdout).strip()
                or f"chainlink issue show {issue_id} failed"
            )
            continue
        try:
            payload = json.loads(result.stdout or "{}")
        except json.JSONDecodeError:
            errors[issue_id] = f"chainlink issue show {issue_id} returned invalid JSON"
            continue
        if details is not None and isinstance(payload, dict):
            details[issue_id] = payload
        if not isinstance(payload, dict) or "labels" not in payload:
            errors[issue_id] = f"chainlink issue show {issue_id} omitted labels"
            continue
        raw_labels = payload["labels"]
        if not isinstance(raw_labels, (list, dict)):
            errors[issue_id] = f"chainlink issue show {issue_id} returned invalid labels"
            continue
        labels: set[str] = set()
        malformed = False
        for label in raw_labels:
            if isinstance(label, str):
                labels.add(label)
            elif isinstance(label, dict) and label.get("name") is not None:
                labels.add(str(label["name"]))
            else:
                malformed = True
                break
        if malformed:
            errors[issue_id] = f"chainlink issue show {issue_id} returned invalid labels"
            continue
        labels_by_issue[issue_id] = labels
    return labels_by_issue, errors


def _open_idle_leaf_labels(run: Runner, binary: str, issue_id: int) -> set[str] | None:
    details: dict[int, dict[str, Any]] = {}
    labels, errors = _worklink_issue_labels(run, binary, {issue_id}, details=details)
    if errors:
        raise RuntimeError(errors[issue_id])
    current = labels[issue_id]
    if details[issue_id].get("status") != "open" or current & {
        "worklink:epic", "worklink:in-progress", "worklink:review",
        "worklink:ci-waiting", "worklink:ci-runner-starved",
    }:
        return None
    return current


def _set_incident_label(run: Runner, binary: str, issue_id: int, labels: set[str], *, fenced: bool) -> None:
    wanted, other = ("worklink:blocked", "worklink:ready") if fenced else ("worklink:ready", "worklink:blocked")
    for command, label in (("label", wanted), ("unlabel", other)):
        if (label in labels) == (command == "label"):
            continue
        result = run([binary, "issue", command, str(issue_id), label])
        if result.returncode != 0:
            raise RuntimeError(f"could not {command} issue {issue_id} {label}: {result.stderr.strip()}")


def restore_cleared_leaf_label(run: Runner, binary: str, issue_id: int, entry: dict[str, Any]) -> None:
    """Restore eligibility for a quiescent leaf while its incident is still fenced."""
    if entry.get("run_id"):
        return
    labels = _open_idle_leaf_labels(run, binary, issue_id)
    if labels is not None:
        _set_incident_label(run, binary, issue_id, labels, fenced=False)


def reconcile_leaf_incident_labels(
    home: Path, run: Runner, binary: str, *, should_stop: Callable[[], bool],
    event_logger: EventLogger,
) -> set[int]:
    """Repair legacy/interrupted label changes and rearm elapsed incident backoffs."""
    from .dispatch_failures import (
        _incident_blocks_dispatch, dispatch_failure_state_dir, failure_state_transaction, load_failure_state,
    )

    directory = dispatch_failure_state_dir(home)
    reminder_ids = set()
    for key, record in load_failure_state(directory)["issues"].items():
        if should_stop():
            break
        if (not isinstance(record, dict) or record.get("active") is not True
                or record.get("run_id") or type(record.get("issue_id")) is not int
                or record["issue_id"] < 1 or str(record["issue_id"]) != key):
            continue
        issue_id = record["issue_id"]
        try:
            with factory_issue_resource_lock(home, issue_id) as acquired:
                if not acquired:
                    continue
                with _claim_mutex(home), failure_state_transaction(directory) as state:
                    entry = state["issues"].get(key)
                    if entry != record:
                        continue
                    blocked = _incident_blocks_dispatch(entry, datetime.now(UTC))
                    if not blocked and entry.get("label_fenced") is not True:
                        continue
                    if operator_stop_requested(home, issue_id, entry.get("attempt")):
                        continue
                    labels = _open_idle_leaf_labels(run, binary, issue_id)
                    if labels is None:
                        continue
                    if blocked:
                        reminder_ids.add(issue_id)
                    if entry.get("label_fenced") is True or blocked and (
                        "worklink:ready" in labels or "worklink:blocked" not in labels
                    ):
                        _set_incident_label(run, binary, issue_id, labels, fenced=blocked)
                        entry["label_fenced"] = blocked
        except (OSError, RuntimeError) as exc:
            event_logger("worklink_incident_label_reconciliation_failed", issue_id=issue_id, error=str(exc))
    return reminder_ids


def _factory_elapsed(record: FactoryRunRecord, detail: dict[str, Any], *,
                     now: datetime | None) -> float | None:
    from .claims import claim_records_from_comments

    comments = detail.get("comments")
    texts = []
    for item in comments if isinstance(comments, list) else ():
        if isinstance(item, str):
            texts.append(item)
        elif isinstance(item, dict):
            texts.append(str(item.get("content") or item.get("text") or item.get("body") or ""))
    claims = [
        claim for claim in claim_records_from_comments(texts)
        if claim.issue_id == record.issue_id and claim.attempt == record.attempt
    ]
    if not claims:
        return None
    started = claims[-1].claimed_at
    return max(0.0, ((now or datetime.now(UTC)) - started).total_seconds())


def _pending_leaf_opens(home: Path) -> tuple[dict[int, dict[str, Any]], str | None]:
    """Protected pending leaf PR requests by issue, read without waiting for the ledger lock."""
    from .pr_ownership import read_pr_ledger

    try:
        pending = read_pr_ledger(home, blocking=False)["pending_leaves"].values()
    except (OSError, RuntimeError) as exc:
        return {}, f"{type(exc).__name__}: {exc}"
    return {row["issue"]: row for row in pending}, None


def _publication_fence_remedy(
    issue_id: int, intent: Path | None, pending: dict[str, Any] | None, ledger_error: str | None,
) -> str:
    """Name the operator remedy that actually releases this issue's publication fence."""
    parts = [f"retained publication intent: {intent}"] if intent is not None else []
    if pending is not None:
        command = f"mimir worklink release-publication {issue_id} --attempt {pending['attempt']}"
        parts.append(
            f"protected PR request pending for attempt {pending['attempt']} on {pending['head_ref']}; "
            "removing the publication marker does not release it. Verify no publisher is running, "
            "then list GitHub PRs in every state for that branch: an open or merged PR is the leaf's "
            f"publication; a closed, unmerged PR is released with `{command} --reason <why>`; "
            f"if GitHub lists no PR at all, release command: {command} --no-pr --reason <why>"
        )
        return "; ".join(parts)
    if ledger_error is not None:
        parts.append(
            f"protected PR control ledger unreadable ({ledger_error}); if it records a pending PR "
            "request for this issue, removing the marker does not release it: use "
            f"`mimir worklink release-publication {issue_id} --attempt <attempt> --no-pr` instead"
        )
    if intent is not None:
        parts.append(
            "verify no publisher is running and reconcile the remote PR/evidence "
            "before clearing; clear command: "
            f"rm -- {shlex.quote(str(intent.absolute()))}"
        )
    return "; ".join(parts)


def worklink_status(
    home: Path,
    *,
    issue_ids: Sequence[int] = (),
    runner: Runner | None = None,
    chainlink_bin: str = "chainlink",
    now: datetime | None = None,
) -> list[WorklinkStatus]:
    """Read leaf and factory state alongside current Chainlink labels, never waiting for a lock."""
    from .ci_budget import ci_rate_limit_until
    from .dispatch_failures import _incident_blocks_dispatch, dispatch_failure_state_dir, load_failure_state

    now = now or datetime.now(UTC)
    failures = load_failure_state(dispatch_failure_state_dir(home))["issues"]
    ci_rate_limited = ci_rate_limit_until(home) > now.timestamp()
    states = {state.issue_id: state for state in list_run_states(home)}
    try:
        listing = list_factory_records(home)
    except (OSError, RuntimeError) as exc:
        listing = FactoryRecordListing((), (FactoryRecordLoadFailure(
            home / "state" / "worklink" / "factory-runs",
            f"{type(exc).__name__}: {exc}",
        ),))
    factories: dict[int, FactoryRunRecord] = {}
    for record in sorted(
        listing.records,
        key=lambda record: (record.attempt, record.run_id == f"chainlink-{record.issue_id}"),
        reverse=True,
    ):
        factories.setdefault(record.issue_id, record)
    factory_errors: dict[int, list[FactoryRecordLoadFailure]] = {}
    for failure in listing.failures:
        if failure.issue_id is not None:
            factory_errors.setdefault(failure.issue_id, []).append(failure)
    intents = {
        int(path.stem): path
        for path in (home / "state" / "worklink" / "publications").glob("*.json")
        if path.stem.isascii() and path.stem.isdecimal()
        and path.stem == str(int(path.stem))
    }
    pending_opens, ledger_error = _pending_leaf_opens(home)
    publication_fences = set(intents) | set(pending_opens)
    run = runner or _runner(home, chainlink_bin)
    explicit = set(issue_ids)
    if explicit:
        candidates = explicit
    else:
        open_issue_ids, discovery_error = _open_issue_ids(run, chainlink_bin)
        if discovery_error is not None:
            raise RuntimeError(discovery_error)
        candidates = set(states) | set(factories) | set(factory_errors) | publication_fences | open_issue_ids
    details: dict[int, dict[str, Any]] = {}
    labels_by_issue, label_errors = _worklink_issue_labels(
        run, chainlink_bin, candidates, details=details,
    )
    selected = (
        explicit
        if explicit
        else (
            set(states)
            | set(factories)
            | set(factory_errors)
            | publication_fences
            | set(label_errors)
            | {
                issue_id
                for issue_id, labels in labels_by_issue.items()
                if any(label.startswith("worklink:") for label in labels)
            }
        )
    )
    rows: list[WorklinkStatus] = []
    for issue_id in sorted(selected):
        state = states.get(issue_id)
        factory = factories.get(issue_id) if state is None else None
        issue_status = details.get(issue_id, {}).get("status")
        factory_issue_status = issue_status.casefold() if isinstance(issue_status, str) else None
        labels = labels_by_issue.get(issue_id)
        in_progress = None if labels is None else "worklink:in-progress" in labels
        disagreement = None
        if state is not None:
            classification = "running" if process_is_alive(state) else "orphaned"
            if classification == "running" and state.phase in {"ci_wait", "ci_slot_wait"}:
                classification = "ci-waiting" if state.phase == "ci_wait" else "slot-waiting"
            if in_progress is None:
                disagreement = f"labels unavailable: {label_errors[issue_id]}"
            elif not in_progress:
                disagreement = "run state present but worklink:in-progress label absent"
            elapsed = elapsed_seconds(state, now=now)
        elif issue_id in factory_errors:
            classification = "unknown"
            disagreement = "; ".join(
                f"factory record {failure.path}: {failure.reason}"
                for failure in factory_errors[issue_id]
            )
            elapsed = None
        elif factory is not None and factory_issue_status != "open":
            elapsed = None
            if factory_issue_status == "closed":
                classification = CLOSED_RETAINED_CLASSIFICATION
                disagreement = (
                    "retained factory record for a closed issue; archive with "
                    f"mimir worklink archive-factory-run {issue_id}"
                )
            else:
                classification = "unknown"
                disagreement = "issue open/closed state unavailable"
                if issue_id in label_errors:
                    disagreement += f"; labels unavailable: {label_errors[issue_id]}"
        elif factory is not None:
            phase = factory.controller_phase
            parked = phase in {"parked", "needs-human"} or (
                factory.status is not None and factory.status.is_parked
            )
            active = phase in LIVE_CONTROLLER_PHASES and not parked
            if parked:
                classification = PARKED_CLASSIFICATION
            elif active:
                classification = "running" if factory_process_is_alive(factory) else "orphaned"
            elif phase in RETAINED_CONTROLLER_PHASES:
                classification = phase
            else:
                classification = "unknown"
                disagreement = f"unknown factory controller phase: {phase}"
            if in_progress is None:
                detail = f"labels unavailable: {label_errors[issue_id]}"
            elif active and not in_progress:
                detail = "factory record active but worklink:in-progress label absent"
            elif in_progress and not active:
                detail = "worklink:in-progress label present but no active factory record"
            else:
                detail = None
            if detail:
                disagreement = f"{disagreement}; {detail}" if disagreement else detail
            elapsed = _factory_elapsed(factory, details.get(issue_id, {}), now=now)
        elif in_progress:
            classification = "unrecorded"
            disagreement = "worklink:in-progress label present but run state absent"
            elapsed = None
        elif in_progress is None:
            classification = "unknown"
            disagreement = f"labels unavailable: {label_errors[issue_id]}"
            elapsed = None
        else:
            classification = CLEAN_CLASSIFICATION
            elapsed = None
        if ci_rate_limited and (
            (state is not None and state.phase in {"ci_wait", "ci_slot_wait"})
            or (state is None and factory is None
                and bool((labels or set()) & {"worklink:ci-waiting", "worklink:ci-runner-starved"}))
        ):
            classification = "ci-rate-limited"
        if issue_id in publication_fences:
            if state is None and (factory is None or factory_issue_status == "open"):
                classification = "publication-pending"
            detail = _publication_fence_remedy(
                issue_id, intents.get(issue_id), pending_opens.get(issue_id), ledger_error,
            )
            disagreement = f"{disagreement}; {detail}" if disagreement else detail
        incident = failures.get(str(issue_id))
        if (factory is None and issue_id not in factory_errors and "worklink:epic" not in (labels or ())
                and isinstance(incident, dict) and incident.get("active") is True
                and not incident.get("run_id") and _incident_blocks_dispatch(incident, now)):
            classification = "incident"
        rows.append(
            WorklinkStatus(
                issue_id=issue_id,
                classification=classification,
                label_in_progress=in_progress,
                state=state,
                elapsed_s=elapsed,
                disagreement=disagreement,
                factory_record=factory,
                factory_run_id=factory.run_id if factory is not None else (
                    factory_errors[issue_id][0].path.stem
                    if state is None and issue_id in factory_errors else None
                ),
            )
        )
    # A corrupt source-named file cannot safely be assigned to its numeric key.
    # Keep the diagnostic visible, even when there are no discoverable issues.
    for failure in listing.failures:
        if failure.issue_id is None:
            rows.append(WorklinkStatus(
                issue_id=None, classification="unknown", label_in_progress=None,
                state=None, elapsed_s=None,
                disagreement=f"factory record {failure.path}: {failure.reason}",
                factory_run_id=failure.path.stem,
            ))
    return rows


@contextmanager
def _claim_mutex(home: Path) -> Iterator[None]:
    path = home / "state" / "worklink" / "chainlink-claim.lock"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def archive_worklink_factory_records(
    home: Path,
    issue_id: int,
    *,
    event_logger: EventLogger | None = None,
) -> list[Path]:
    """Archive records under checkout, issue, then claim locks."""
    with factory_checkout_interlock(home) as checkout_acquired:
        if not checkout_acquired:
            raise RuntimeError("factory checkout interlock unavailable")
        with factory_issue_resource_lock(home, issue_id) as resource_acquired:
            if not resource_acquired:
                raise RuntimeError("factory issue resource lock unavailable")
            archived = _archive_worklink_factory_records_locked(
                home, issue_id, event_logger=event_logger,
            )
    if archived and (repo := os.environ.get("WORKLINK_REPO") or os.environ.get("MIMIR_WORKLINK_REPO")):
        from .build_outputs import reclaim_issue_build_outputs

        reclaim_issue_build_outputs(home, Path(repo), issue_id)
    return archived


def _archive_worklink_factory_records_locked(
    home: Path,
    issue_id: int,
    *,
    event_logger: EventLogger | None = None,
) -> list[Path]:
    archived: list[Path] = []
    with _claim_mutex(home):
        from .factory_state import list_factory_records, _read_factory_record_path, _read_factory_record

        keys = set(factory_record_run_ids(issue_id))
        listing = list_factory_records(home)
        keys.update(record.run_id for record in listing.records if record.issue_id == issue_id)
        for failure in listing.failures:
            loaded = _read_factory_record_path(failure.path)
            if loaded is not None and loaded[0].get("issue_id") == issue_id:
                keys.add(failure.path.stem)
        for run_id in sorted(keys):
            loaded = _read_factory_record(home, run_id)
            if loaded is not None and loaded[0].get("issue_id") != issue_id:
                continue
            destination = archive_factory_record_for_issue(
                home,
                run_id,
                issue_id,
                event_logger=event_logger,
                source_kind="operator_command",
                reason="operator requested archival",
            )
            if destination is not None:
                archived.append(destination)
    return archived


def _retire_leaf(home: Path, state: WorklinkRunState) -> WorklinkRunState:
    """Persist the executor's proof before any fallible claim/label cleanup."""
    if state.children_reaped:
        return state
    from .worker_client import WorkerClient

    client = WorkerClient(None)
    try:
        asyncio.run(client.cancel(state.handle_identifier))
    except (RuntimeError, OSError, ValueError):
        _verify_leaf_dead(state)
    retired = replace(state, children_reaped=True)
    save_run_state(home, retired)
    return retired


def _verify_leaf_dead(state: WorklinkRunState) -> None:
    from .worker_client import WorkerClient

    if state.executor_instance_id is None or state.shim_pid is None or state.process_start_ticks is None:
        raise RuntimeError("leaf has no executor restart identity; retirement unverified")
    asyncio.run(WorkerClient(None).verify_leaf_retired(
        state.handle_identifier, state.executor_instance_id, state.shim_pid, state.process_start_ticks,
        state.executor_process_epoch))


def clear_worklink_leaf_state(
    home: Path, issue_id: int, *, worker_id: str, event_logger: EventLogger,
) -> None:
    """Clear only an exact, verified-dead local leaf; do not change remote labels."""
    with _claim_mutex(home):
        state = load_run_state(home, issue_id)
        if (state is None or state.backend == "feature_factory"
                or state.compute_name != "local_subprocess"
                or state.handle_substrate != "local_subprocess"
                or state.shim_pid is None or state.opencode_session_id is not None):
            raise RuntimeError("no supported local leaf worker state")
        if worker_id != state.handle_identifier:
            raise RuntimeError("worker identifier does not match retained leaf")
        # The privileged read-only RPC checks both the recorded PID and escaped
        # descendants. This command never cancels a worker to make clearing safe.
        _verify_leaf_dead(state)
        event_logger("worklink_leaf_state_cleared", issue_id=issue_id,
                     attempt=state.attempt, worker_id=worker_id,
                     executor_instance_id=state.executor_instance_id)
        from .run_state import run_state_path

        run_state_path(home, issue_id).unlink()


def _session_event(home: Path, event: str, *, issue_id: int, attempt: int, **payload: Any) -> None:
    from mimir.event_logger import EventLogger

    EventLogger(home / "logs/events.jsonl", session_id=f"worklink-session-{issue_id}").log_durable_sync(
        event, issue_id=issue_id, attempt=attempt, **payload,
    )


def report_session_refusal(
    home: Path, issue_id: int, attempt: int, *, command: str, operation: str, exc: Exception,
) -> str:
    cause = exc.__cause__
    diagnostic = SessionOperationError.from_exception(
        operation, cause if isinstance(cause, SessionOperationError) else exc,
    )
    try:
        _session_event(home, "worklink_session_release_failed", issue_id=issue_id, attempt=attempt,
                       command=command, **diagnostic.evidence())
    except (OSError, RuntimeError, ValueError) as audit_error:
        return f"{diagnostic}; {SessionOperationError.from_exception('write_session_event', audit_error)}"
    return str(diagnostic)


def release_worklink_leaf_session(
    home: Path, issue_id: int, attempt: int, *, confirm_quiescent: bool, runner: Runner, chainlink_bin: str,
) -> bool | None:
    """Return whether a released leaf used attestation, or None for the epic path.

    Runs and reattachments hold the per-issue kernel lease for their entire
    lifetime, including before claim publication. Acquiring it proves no owning
    controller remains and fences a replacement until session AND claim cleanup
    finish. This is also the liveness fence used by orphan-claim reconciliation.
    Unknown/unsafe lease state fails closed; heartbeat expiry is an extra guard,
    not a substitute for this process-lifetime proof.
    """
    from .claims import ChainlinkClaims, _CLAIM_CRITICAL_SECTION
    from .run_state import run_state_path
    from .worker_client import WorkerClient
    from .identities import get_identities

    with factory_issue_resource_lock(home, issue_id) as acquired:
        if not acquired:
            raise ValueError("issue has a live run (or owner liveness is unknown)")
        with _claim_mutex(home):
            path = run_state_path(home, issue_id)
            try:
                payload = path.read_text(encoding="utf-8")
            except FileNotFoundError:
                return None
            state = WorklinkRunState.from_json(json.loads(payload))
            if (state.issue_id != issue_id or state.attempt != attempt
                    or state.backend == "feature_factory" or state.compute_name != "opencode_daemon"
                    or state.handle_substrate != "opencode_daemon"
                    or not state.checkout or load_factory_records_for_issue(home, issue_id)):
                raise ValueError("retained leaf attempt or session binding invalid")
            claims = ChainlinkClaims(
                agent_id="operator", chainlink_bin=chainlink_bin, runner=runner, home_path=home,
            )
            token = _CLAIM_CRITICAL_SECTION.set(True)
            try:
                claim = claims.claim_for_session_release(issue_id, attempt)
                client = WorkerClient.for_path_checkout(
                    Path(state.checkout), issue_id=issue_id, attempt=attempt,
                    run_uid=get_identities().worklink_uid,
                )
                handle = LaunchHandle(
                    "opencode_daemon", state.opencode_session_id,
                    opencode_session_id=state.opencode_session_id,
                    launch_generation=state.launch_generation,
                )
                attestation = asyncio.run(client.session_release(handle, confirm_quiescent=confirm_quiescent))
                if attestation is not None:
                    _session_event(home, "worklink_session_released", issue_id=issue_id, attempt=attempt,
                                   opencode_session_id=state.opencode_session_id,
                                   release_method="operator_attestation", daemon_error=attestation)
                if claim is not None and not claims.release_issue(issue_id):
                    raise RuntimeError("session released but claim release failed; retry release-session")
                path.unlink()
            finally:
                _CLAIM_CRITICAL_SECTION.reset(token)
    # Keep the checkout, preserved refs, evidence and operator incident untouched.
    return attestation is not None


def stop_worklink(
    home: Path,
    issue_id: int,
    *,
    runner: Runner | None = None,
    chainlink_bin: str = "chainlink",
) -> WorklinkStopResult:
    """Safely cancel one verified live run and clear its operator state."""
    run = runner or _runner(home, chainlink_bin)
    with _claim_mutex(home):
        state = load_run_state(home, issue_id)
        state_cleared = False
        if state is not None and not process_is_alive(state):
            if state.opencode_session_id is not None:
                _mark_operator_stop(home, issue_id, state.attempt)
                return WorklinkStopResult(issue_id, True,
                    reason="recorded gate or CI waiter has exited; session terminal recovery via reattach is required")
            if state.compute_name == "local_subprocess" and state.shim_pid is not None:
                try:
                    _retire_leaf(home, state)
                except (RuntimeError, OSError, ValueError):
                    return WorklinkStopResult(issue_id, False,
                        reason="contained worker retirement is unverified; recovery state and claim retained")
                clear_run_state(home, issue_id)
                release = run([chainlink_bin, "locks", "release", str(issue_id)])
                unlabel = run([chainlink_bin, "issue", "unlabel", str(issue_id), "worklink:in-progress"])
                run([chainlink_bin, "issue", "unlabel", str(issue_id), "worklink:ready"])
                return WorklinkStopResult(issue_id, True,
                    state_cleared=load_run_state(home, issue_id) is None,
                    claim_released=release.returncode == 0,
                    label_cleared=unlabel.returncode == 0)
            clear_run_state(home, issue_id)
            state_cleared = load_run_state(home, issue_id) is None
            # Epic dispatch uses factory records, not leaf run state. A stale
            # leaf record must not hide a verified live factory handle.
            state = None
        if state is None:
            factories = load_factory_records_for_issue(home, issue_id)
            if not factories:
                from .dispatch_failures import _incident_blocks_dispatch, current_failure_record, dispatch_failure_state_dir

                try:
                    incident = current_failure_record(dispatch_failure_state_dir(home), issue_id)
                    if (incident and type(incident.get("attempt")) is int and not incident.get("run_id")
                            and _incident_blocks_dispatch(incident, datetime.now(UTC))):
                        labels = _open_idle_leaf_labels(run, chainlink_bin, issue_id)
                        if labels is not None:
                            _set_incident_label(run, chainlink_bin, issue_id, labels, fenced=True)
                            _mark_operator_stop(home, issue_id, incident["attempt"])
                            return WorklinkStopResult(issue_id, True, reason="incident stopped")
                except (OSError, ValueError, RuntimeError) as exc:
                    return WorklinkStopResult(issue_id, False, state_cleared=state_cleared, reason=str(exc))
                return WorklinkStopResult(
                    issue_id, False, state_cleared=state_cleared, reason="no live run"
                )
            problems = []
            uncertain = False
            for factory in factories:
                problem = None
                if factory.handle is not None and factory.handle.substrate == "opencode_daemon":
                    from .compute import OpenCodeDaemonComputeBackend
                    from .worker_client import WorkerClient
                    from .identities import get_identities
                    from .orchestrator import _require_factory_status, _write_factory_host_evidence
                    from .backends.feature_factory import FeatureFactoryBackend
                    from .factory_state import load_factory_record

                    client = WorkerClient.for_path_checkout(Path(factory.session_checkout or factory.sandbox), issue_id=issue_id,
                        attempt=factory.attempt, run_uid=get_identities().worklink_uid)
                    backend = FeatureFactoryBackend(entrypoint=factory.launcher, host=factory.host)
                    try:
                        actual = factory.handle.opencode_session_id
                        before = backend.status(factory.run_id, sandbox=Path(factory.sandbox), launcher=factory.launcher)
                        _require_factory_status(before, factory)
                        if factory.opencode_session_id != actual or factory.session != actual or before.lock_session not in {None, actual}:
                            raise RuntimeError("factory host ownership changed")
                        _mark_operator_stop(home, issue_id, factory.attempt, opencode_session_id=actual)
                        asyncio.run(OpenCodeDaemonComputeBackend(client=client).cancel(factory.handle))
                        after = backend.status(factory.run_id, sandbox=Path(factory.sandbox), launcher=factory.launcher)
                        _require_factory_status(after, factory)
                        latest = load_factory_record(home, factory.run_id)
                        if after.lock_session not in {None, actual} or latest is None or latest.handle != factory.handle:
                            raise RuntimeError("factory host ownership changed during stop")
                    except (RuntimeError, OSError, ValueError) as exc:
                        from .orchestrator import _factory_controller_error

                        failure = report_session_refusal(home, issue_id, factory.attempt, command="stop",
                                                         operation="session_cancel", exc=exc)
                        detail = _factory_controller_error(f"session cancellation or ownership unverified: {failure}")
                        factory = replace(factory, children_reaped=False, controller_error=detail)
                        save_factory_record(home, factory)
                        _write_factory_host_evidence(home, factory, "failed", detail)
                        uncertain = True
                        problems.append(f"factory {factory.run_id}: {detail}; state and claim retained")
                        continue
                    stopped = replace(latest.observed(after, datetime.now(UTC).isoformat()),
                        controller_phase="terminal" if after.is_terminal else "parked" if after.is_parked else "stopped",
                        controller_error="operator requested stop",
                        children_reaped=True)
                    save_factory_record(home, stopped)
                    _write_factory_host_evidence(home, stopped,
                        "interrupted", "operator requested stop; factory status: " + str(after.status))
                    continue
                if factory.host == "claude_code" and factory.handle is not None:
                    from .worker_client import WorkerClient
                    from .backends.feature_factory import FeatureFactoryBackend
                    from .factory_state import load_factory_record
                    from .orchestrator import (
                        _factory_controller_error, _require_factory_status,
                        _write_factory_host_evidence,
                    )

                    backend = FeatureFactoryBackend(entrypoint=factory.launcher, host=factory.host)
                    try:
                        before = backend.status(factory.run_id, sandbox=Path(factory.sandbox), launcher=factory.launcher)
                        _require_factory_status(before, factory)
                        if factory.lock_session is None or before.lock_session not in {None, factory.lock_session}:
                            raise RuntimeError("factory host ownership changed")
                        _mark_operator_stop(home, issue_id, factory.attempt,
                                            lock_session=factory.lock_session)
                        # A durable executor retirement proof survives loss of
                        # the executor's in-memory worker tombstone. Without
                        # that proof, unknown worker IDs must still fail closed.
                        if not factory.children_reaped:
                            asyncio.run(WorkerClient(None).cancel(factory.handle.identifier))
                        after = backend.status(factory.run_id, sandbox=Path(factory.sandbox), launcher=factory.launcher)
                        _require_factory_status(after, factory)
                        latest = load_factory_record(home, factory.run_id)
                        if (after.lock_session not in {None, factory.lock_session}
                                or latest is None
                                or any(getattr(latest, name) != getattr(factory, name) for name in (
                                    "handle", "host", "lock_session", "launch_generation",
                                    "attempt", "sandbox", "session", "launcher",
                                ))):
                            raise RuntimeError("factory host ownership changed during stop")
                    except (RuntimeError, OSError, ValueError) as exc:
                        detail = _factory_controller_error(f"contained retirement or ownership unverified: {exc}")
                        # Never overwrite a concurrent record (or its durable
                        # children_reaped proof) with the pre-cancellation copy.
                        _write_factory_host_evidence(home, factory, "failed", detail)
                        uncertain = True
                        problems.append(f"factory {factory.run_id}: {detail}; state and claim retained")
                        continue
                    stopped = replace(latest.observed(after, datetime.now(UTC).isoformat()),
                        controller_phase="terminal" if latest.controller_phase == "terminal" or after.is_terminal
                            else "parked" if after.is_parked else "stopped",
                        children_reaped=True, controller_error="operator requested stop")
                    save_factory_record(home, stopped)
                    _write_factory_host_evidence(home, stopped, "interrupted",
                        "operator requested stop; factory status: " + str(after.status))
                    continue
                if factory_process_is_alive(factory) and factory.handle is not None:
                    try:
                        handle = factory.handle
                        if handle.shim_pid is not None:
                            from .worker_client import WorkerClient

                            asyncio.run(WorkerClient(None).cancel_factory_handle(handle))
                            factory = replace(factory, children_reaped=True)
                        else:
                            asyncio.run(LocalSubprocessComputeBackend().cancel(handle))
                    except (KeyError, RuntimeError, OSError, ValueError) as exc:
                        problem = f"factory {factory.run_id}: cancellation failed: {exc}"
                else:
                    problem = (
                        f"factory {factory.run_id} handle={factory.handle}: "
                        "live process identity could not be verified; refusing to signal it"
                    )
                if problem is not None:
                    dead = factory_process_is_verified_dead(
                        factory, allow_missing_start_ticks=True,
                    )
                    uncertain |= not dead
                    problems.append(problem + (
                        "; recorded process has exited; cleaning stale state"
                        if dead else "; exit unverified; state and claim retained"
                    ))
                    if not dead:
                        continue
                save_factory_record(
                    home,
                    replace(factory, controller_phase="stopped", controller_error=problem),
                )
            if uncertain:
                return WorklinkStopResult(
                    issue_id, False, state_cleared=state_cleared,
                    reason="; ".join(problems),
                )
            release = run([chainlink_bin, "locks", "release", str(issue_id)])
            unlabel = run(
                [chainlink_bin, "issue", "unlabel", str(issue_id), "worklink:in-progress"]
            )
            return WorklinkStopResult(
                issue_id,
                not problems,
                state_cleared=state_cleared,
                claim_released=release.returncode == 0,
                label_cleared=unlabel.returncode == 0,
                reason="; ".join(problems) or None,
            )
        if state.phase in {"ci_wait", "ci_slot_wait", "ci_repair"}:
            if not process_identity_verified(state):
                return WorklinkStopResult(issue_id, False, reason="CI waiter identity could not be verified")
            _mark_operator_stop(home, issue_id, state.attempt)
            # The live controller will record stopped, release its claim and
            # leave the published draft intact. Never signal the controller.
            return WorklinkStopResult(issue_id, True)
        if state.phase != "spawned":
            return WorklinkStopResult(issue_id, False, reason="no live run")
        if state.handle_substrate == "opencode_daemon":
            from .compute import OpenCodeDaemonComputeBackend
            from .worker_client import WorkerClient
            from .identities import get_identities

            handle = LaunchHandle(state.handle_substrate, state.handle_identifier,
                                  opencode_session_id=state.opencode_session_id,
                                  launch_generation=state.launch_generation)
            try:
                client = WorkerClient.for_path_checkout(Path(state.checkout), issue_id=state.issue_id,
                    attempt=state.attempt, run_uid=get_identities().worklink_uid)
                _mark_operator_stop(home, issue_id, state.attempt)
                asyncio.run(OpenCodeDaemonComputeBackend(client=client).cancel(handle))
            except (RuntimeError, OSError, ValueError) as exc:
                detail = report_session_refusal(home, issue_id, state.attempt, command="stop",
                                                operation="session_cancel", exc=exc)
                return WorklinkStopResult(issue_id, False,
                                          reason=f"session cancellation unverified; {detail}; recovery state retained")
            # The waiter still needs its correlation record to observe the stop.
            # Finalization (or explicit reattach) releases it and routes the claim.
            return WorklinkStopResult(issue_id, True,
                reason="session cancelled; controller finalization or reattach is required")
        if state.children_reaped and state.shim_pid is not None:
            return WorklinkStopResult(issue_id, False,
                reason="durable retirement proof conflicts with a live PID; state and claim retained")
        if not process_identity_verified(state):
            return WorklinkStopResult(
                issue_id, False, reason="live PID could not be verified; refusing to signal it"
            )

        handle = LaunchHandle(
            substrate=state.handle_substrate,
            identifier=state.handle_identifier,
            process_start_ticks=state.process_start_ticks,
            shim_pid=state.shim_pid,
        )
        try:
            _mark_operator_stop(home, issue_id, state.attempt)
            asyncio.run(LocalSubprocessComputeBackend().cancel(handle))
        except (KeyError, RuntimeError, OSError) as exc:
            _operator_stop_path(home, issue_id).unlink(missing_ok=True)
            return WorklinkStopResult(issue_id, False, reason=str(exc))

        if state.opencode_session_id is not None:
            # A local gate has its own process handle, but its build-session
            # correlation must survive until the waiter or reattach writes the
            # terminal evidence and routes the claim.
            return WorklinkStopResult(issue_id, True,
                reason="gate cancelled; controller finalization or reattach is required")

        clear_run_state(home, issue_id)
        state_cleared = load_run_state(home, issue_id) is None
        release = run([chainlink_bin, "locks", "release", str(issue_id)])
        unlabel = run(
            [chainlink_bin, "issue", "unlabel", str(issue_id), "worklink:in-progress"]
        )
        run([chainlink_bin, "issue", "unlabel", str(issue_id), "worklink:ready"])
        return WorklinkStopResult(
            issue_id,
            True,
            state_cleared=state_cleared,
            claim_released=release.returncode == 0,
            label_cleared=unlabel.returncode == 0,
        )


def reconcile_run_states(
    home: Path,
    *,
    event_logger: EventLogger | None = None,
    runner: Runner | None = None,
    git_runner: Runner | None = None,
    chainlink_bin: str = "chainlink",
    now: datetime | None = None,
) -> list[WorklinkRunState]:
    """Reconcile dead local runs without discarding their only recovery pointer.

    A dead run with no unpublished commits is returned to ``worklink:ready``.
    A checkout with commits absent from its remote branch is instead parked at
    ``worklink:blocked`` so autonomous dispatch cannot redo or overwrite finished
    work and is excluded from TTL pruning. An existing checkout whose publication
    status cannot be determined is blocked only until that checkout is pruned; a
    missing checkout returns directly to ready because no recovery pointer remains.
    The Chainlink lock is released before labels or local state are changed; if
    release fails, the state remains as an actionable pointer and a failure event
    records the partial recovery.
    """
    alive: list[WorklinkRunState] = []
    run = runner or _runner(home, chainlink_bin)
    run_git = git_runner or _git_runner(home)
    known_paths = {str(state.issue_id): state for state in list_run_states(home)}
    directory = runs_dir(home)
    if directory.exists():
        for path in sorted(directory.glob("*.json")):
            if path.stem not in known_paths:
                _emit_reconcile_event(
                    event_logger,
                    "worklink_run_state_reconcile_failed",
                    path=str(path),
                    reason="unparseable run state",
                )
    settled_leaves = (
        _protected_leaf_settlement_ids(home, event_logger)
        if any(state.handle_substrate == "controller" for state in known_paths.values())
        else set()
    )
    for state in known_paths.values():
        if (state.opencode_session_id is not None or state.compute_name != "local_subprocess" or process_is_alive(state)
                or state.handle_substrate == "controller" and state.phase in {"ci_wait", "ci_slot_wait"}
                or state.handle_substrate == "controller"
                and (settled_leaves is None or state.issue_id in settled_leaves)):
            # Correlated gates and CI waiters need session-aware terminal
            # evidence/routing, not the historical process-only orphan reaper.
            # So does a published leaf whose protected terminal settlement is
            # still pending: CI recovery replays it from the ledger and retires
            # this pointer. Releasing and relabelling it here would demote the PR.
            alive.append(state)
            continue
        with _claim_mutex(home):
            # Do not retire a stale snapshot over a newly claimed worker.
            current = load_run_state(home, state.issue_id)
            if current != state:
                if current is not None:
                    alive.append(current)
                continue
            if state.shim_pid is not None:
                try:
                    state = _retire_leaf(home, state)
                except (RuntimeError, OSError, ValueError) as exc:
                    alive.append(state)
                    _emit_reconcile_event(
                        event_logger,
                        "worklink_run_state_reconcile_failed",
                        issue_id=state.issue_id,
                        reason=f"contained worker retirement is unverified: {exc}",
                    )
                    continue
            publication_outcome, publication_reason = _checkout_has_unpublished_commits(
                state, run_git
            )
            checkout_exists = bool(state.checkout and Path(state.checkout).is_dir())
            would_rearm = publication_outcome != "determined-unpublished" and not (
                publication_outcome == "undetermined" and checkout_exists
            )
            labels_unknown = False
            is_epic = False
            if would_rearm:
                labels_by_issue, label_errors = _worklink_issue_labels(
                    run, chainlink_bin, {state.issue_id}
                )
                labels_unknown = state.issue_id in label_errors
                is_epic = "worklink:epic" in labels_by_issue.get(state.issue_id, set())
            target = (
                "worklink:blocked"
                if is_epic
                or labels_unknown
                or publication_outcome == "determined-unpublished"
                or (publication_outcome == "undetermined" and checkout_exists)
                else "worklink:ready"
            )
            try:
                from .dispatch_failures import dispatch_failure_state_dir, record_failure

                record_failure(
                    dispatch_failure_state_dir(home),
                    issue_id=state.issue_id,
                    attempt=state.attempt,
                    exit_status=None,
                    error=(
                        "dead local Worklink controller requires recovery; "
                        f"publication={publication_outcome}; target={target}"
                    ),
                    log_path=None,
                    preserved_ref=state.branch or None,
                    work_path=state.checkout or None,
                )
            except OSError as exc:
                _emit_reconcile_event(
                    event_logger,
                    "worklink_run_orphan_incident_failed",
                    issue_id=state.issue_id,
                    attempt=state.attempt,
                    checkout=state.checkout,
                    error=str(exc),
                    state_retained=True,
                )
                continue
            release = run([chainlink_bin, "locks", "release", str(state.issue_id)])
            if release.returncode != 0:
                _emit_orphan_reconcile_failed(
                    event_logger, state, "lock_release_failed", release
                )
                continue
            comment_text = _orphan_reconcile_comment(
                state,
                publication_outcome=publication_outcome,
                publication_reason=publication_reason,
                target=target,
                is_epic=is_epic,
                labels_unknown=labels_unknown,
            )
            comment = run(
                [chainlink_bin, "issue", "comment", str(state.issue_id), comment_text]
            )
            if comment.returncode != 0:
                _emit_orphan_reconcile_failed(
                    event_logger, state, "orphan_comment_failed", comment
                )
                continue
            if target == "worklink:blocked":
                save_orphan_block_record(
                    home,
                    OrphanBlockRecord(
                        issue_id=state.issue_id,
                        attempt=state.attempt,
                        checkout=state.checkout,
                        publication_outcome=publication_outcome,
                        comment=comment_text,
                    ),
                )
            label = run(
                [chainlink_bin, "issue", "label", str(state.issue_id), target]
            )
            if label.returncode != 0:
                clear_orphan_block_record(home, state.issue_id)
                _emit_orphan_reconcile_failed(
                    event_logger, state, f"{target}_label_failed", label
                )
                continue
            unlabel = run(
                [
                    chainlink_bin,
                    "issue",
                    "unlabel",
                    str(state.issue_id),
                    "worklink:in-progress",
                ]
            )
            if unlabel.returncode != 0:
                _emit_orphan_reconcile_failed(
                    event_logger, state, "in_progress_unlabel_failed", unlabel
                )
                continue

            clear_run_state(home, state.issue_id)
            _emit_reconcile_event(
                event_logger,
                "worklink_run_orphaned",
                issue_id=state.issue_id,
                attempt=state.attempt,
                branch=state.branch,
                checkout=state.checkout,
                elapsed_s=round(elapsed_seconds(state, now=now), 3),
                publication_outcome=publication_outcome,
                unpublished_commits=(
                    publication_outcome == "determined-unpublished"
                    if publication_outcome != "undetermined"
                    else None
                ),
                publication_reason=publication_reason,
                resulting_label=target,
                lock_released=True,
                reaped=load_run_state(home, state.issue_id) is None,
            )
    return alive


def _git_runner(home: Path) -> Runner:
    def run(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        try:
            return subprocess.run(
                list(args),
                cwd=home,
                capture_output=True,
                text=True,
                check=False,
                timeout=_CHAINLINK_COMMAND_TIMEOUT_SECONDS,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            return subprocess.CompletedProcess(args, 124, stdout="", stderr=str(exc))

    return run


def _checkout_has_unpublished_commits(
    state: WorklinkRunState, run: Runner
) -> tuple[str, str]:
    """Determine whether commits are absent from this attempt's remote branch."""
    checkout = Path(state.checkout)
    if not state.checkout or not checkout.is_dir():
        return "undetermined", "checkout unavailable"
    head = run(["git", "-C", str(checkout), "rev-parse", "HEAD"])
    if head.returncode != 0 or not head.stdout.strip():
        return "undetermined", "checkout HEAD unavailable"
    head_sha = head.stdout.strip().lower()
    ahead = run(
        ["git", "-C", str(checkout), "rev-list", "--count", f"{state.local_base}..HEAD"]
    )
    if ahead.returncode != 0:
        return "undetermined", "checkout base comparison failed"
    try:
        ahead_count = int(ahead.stdout.strip())
    except ValueError:
        return "undetermined", "checkout base comparison invalid"
    if ahead_count == 0:
        return "determined-clean", "checkout has no commits beyond its base"
    remote = run(
        [
            "git",
            "-C",
            str(checkout),
            "ls-remote",
            "--heads",
            "origin",
            f"refs/heads/{state.branch}",
        ]
    )
    if remote.returncode != 0:
        return "undetermined", "remote branch lookup failed"
    remote_sha = (remote.stdout.strip().split() or [""])[0].lower()
    if remote_sha == head_sha:
        return "determined-clean", "checkout HEAD is published on its remote branch"
    return "determined-unpublished", "checkout HEAD is absent from its remote branch"


def _orphan_reconcile_comment(
    state: WorklinkRunState,
    *,
    publication_outcome: str,
    publication_reason: str,
    target: str,
    is_epic: bool = False,
    labels_unknown: bool = False,
) -> str:
    identity = f"issue={state.issue_id} attempt={state.attempt} checkout={state.checkout}"
    if is_epic:
        return (
            f"WORKLINK_BLOCKED orphaned epic run {identity}: {publication_reason}. "
            "worklink:epic issues are armed by an operator only, so orphan "
            "reconciliation did not apply worklink:ready."
        )
    if labels_unknown:
        return (
            f"WORKLINK_BLOCKED orphaned run {identity}: issue labels could not be "
            "verified, so reconciliation failed closed and did not apply "
            "worklink:ready."
        )
    if publication_outcome == "determined-unpublished":
        return (
            f"WORKLINK_BLOCKED orphaned run {identity}: unpublished commits were verified "
            f"({publication_reason}). This checkout is excluded from automatic pruning; "
            "recover and publish its work before manually re-queuing the issue."
        )
    if target == "worklink:blocked":
        return (
            f"WORKLINK_BLOCKED orphaned run {identity}: publication status is undetermined "
            f"({publication_reason}). Dispatch remains blocked until the attempt-checkout "
            "pruner removes this checkout, then it restores worklink:ready."
        )
    if publication_outcome == "determined-clean":
        return (
            f"WORKLINK_ORPHAN_RECOVERED orphaned run {identity}: the checkout was "
            f"verified clean ({publication_reason}); the issue was returned to "
            "worklink:ready."
        )
    return (
        f"WORKLINK_ORPHAN_RECOVERED orphaned run {identity}: publication status is "
        f"undetermined ({publication_reason}), but no checkout remains to preserve; "
        "the issue was returned to worklink:ready."
    )


def _emit_orphan_reconcile_failed(
    event_logger: EventLogger | None,
    state: WorklinkRunState,
    reason: str,
    result: subprocess.CompletedProcess[str],
) -> None:
    _emit_reconcile_event(
        event_logger,
        "worklink_run_orphan_reconcile_failed",
        issue_id=state.issue_id,
        attempt=state.attempt,
        branch=state.branch,
        checkout=state.checkout,
        reason=reason,
        error=(result.stderr or result.stdout).strip()[:500],
        state_retained=True,
    )


def _protected_leaf_settlement_ids(
    home: Path, event_logger: EventLogger | None,
) -> set[int] | None:
    """Issues whose published leaf CI recovery owns, or ``None`` if unknown.

    An unreadable protected ledger cannot prove that a controller publication
    pointer is unowned, so the caller must keep such pointers.
    """
    from .pr_ownership import bound_leaf_settlements

    try:
        return set(bound_leaf_settlements(home))
    except (OSError, RuntimeError, ValueError, KeyError, TypeError) as exc:
        _emit_reconcile_event(
            event_logger,
            "worklink_run_state_reconcile_failed",
            reason=f"protected leaf settlements unavailable: {exc}",
        )
        return None


def _emit_reconcile_event(
    event_logger: EventLogger | None, event: str, **payload: Any
) -> None:
    if event_logger is None:
        return
    try:
        event_logger(event, **payload)
    except Exception:
        # Reconciliation is diagnostic recovery and must never fail startup.
        return
