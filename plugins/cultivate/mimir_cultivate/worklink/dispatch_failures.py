"""Durable accounting for detached Worklink dispatch failures."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import uuid
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Collection, Literal, Mapping

from mimir._atomic import atomic_write_json
from mimir.redaction import redact_text

STATE_FILE = "dispatch_failures.json"
POLLER_NAME = "worklink-ready-queue"
INITIAL_BACKOFF_MINUTES = 15
INFRASTRUCTURE_DEFERRAL_BACKOFF_MINUTES = 5
MAX_BACKOFF_MINUTES = 240
MAX_NOTIFIED_SIGNATURES = 32
INCIDENT_REMINDER_INTERVAL = timedelta(hours=4)
MERGE_RETRY_PASSES = 3
# A fresh attempt can repair a failing gate; spec and operational incidents
# require changed external state and therefore remain operator-gated.
INFRASTRUCTURE_DEFERRAL_KINDS = frozenset({"base_fetch_transient", "session_not_admitted"})
AUTO_RESUMABLE_FAILURE_KINDS = INFRASTRUCTURE_DEFERRAL_KINDS | {"tests_failed", "quota_exhausted", "lease_wait_timeout"}
MAX_CONSECUTIVE_QUOTA_HOLDS = 4
CLAIM_CONTENTION_WARNING_AFTER = 3
MAX_CONSECUTIVE_CLAIM_DEFERRALS = 6
CLAIM_CONTENTION_BACKOFF_SECONDS = 5
_DELIVERY_RECEIPTS_DIR = ".delivery-receipts"
FACTORY_STOP_KINDS = frozenset({"factory_needs_human", "factory_blocked", "factory_partial"})
#: The epic PR exists but the controller could not bring it under the publication contract.
FACTORY_PUBLICATION_DEGRADED = "factory_publication_degraded"
FACTORY_TRANSITION_KINDS = FACTORY_STOP_KINDS | {
    "factory_start", "factory_success", FACTORY_PUBLICATION_DEGRADED,
}
LEAF_TRANSITION_KINDS = frozenset({
    "leaf_blocked", "leaf_attempts_exhausted", "leaf_template_invalid", "leaf_claim_reaped",
})
_TRANSIENT_CONTENTION_MARKERS = (
    ("unable to create", "index.lock"),
    ("cannot lock ref",),
    ("could not write new index file",),
)


def dispatch_failure_state_dir(home: Path) -> Path:
    """Return the durable failure ledger owned by a Worklink home."""
    return home / "state" / "pollers" / POLLER_NAME


def _find_latest_evidence_file_for_issue(home: Path, issue_id: int) -> tuple[Path, dict] | None:
    """Find the highest-numbered readable evidence file for an issue."""
    evidence_dir = home / "state" / "worklink" / "evidence"
    if not evidence_dir.exists():
        return None

    prefix = f"{issue_id}-"
    latest_evidence: tuple[Path, dict] | None = None
    latest_attempt = -1
    for file in evidence_dir.iterdir():
        if not file.name.startswith(prefix) or not file.name.endswith(".json"):
            continue
        try:
            attempt = int(file.name[len(prefix):-5])
        except ValueError:
            continue
        if attempt > latest_attempt:
            try:
                latest_evidence = (file, json.loads(file.read_text(encoding="utf-8")))
                latest_attempt = attempt
            except (json.JSONDecodeError, OSError):
                continue
    return latest_evidence


def terminal_error(value: BaseException | str) -> str:
    """Return one bounded, scrubbed terminal line suitable for durable output."""
    if isinstance(value, TimeoutError) and not str(value).strip():
        text = "TimeoutError: Worklink operation exceeded its deadline"
    elif isinstance(value, BaseException):
        text = f"{type(value).__name__}: {value}"
    else:
        text = value
    lines = [line.strip() for line in str(text).splitlines() if line.strip()]
    return redact_text(lines[-1] if lines else "Worklink run failed")[:1000]


def error_signature(error: str) -> str:
    return hashlib.sha256(error.encode("utf-8")).hexdigest()[:16]


def load_failure_state(state_dir: Path) -> dict[str, Any]:
    try:
        payload = json.loads((state_dir / STATE_FILE).read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return {"version": 1, "issues": {}}
    if not isinstance(payload, dict) or not isinstance(payload.get("issues"), dict):
        return {"version": 1, "issues": {}}
    return payload


def _read_failure_state_strict(state_dir: Path) -> dict[str, Any] | None:
    path = state_dir / STATE_FILE
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"dispatch failure state unavailable: {exc}") from exc
    if not isinstance(payload, dict) or not isinstance(payload.get("issues"), dict):
        raise ValueError("dispatch failure state unavailable: invalid ledger shape")
    return payload


def _incident_blocks_dispatch(entry: Mapping[str, Any], now: datetime) -> bool:
    """Keep active incidents fenced unless a classified backoff has elapsed."""
    if entry.get("failure_kind") not in AUTO_RESUMABLE_FAILURE_KINDS:
        return True
    retry_after = entry.get("retry_after")
    if not isinstance(retry_after, str):
        return True
    try:
        return datetime.fromisoformat(retry_after) > now
    except (TypeError, ValueError):
        return True


def autonomous_dispatch_block_reason(
    state_dir: Path,
    issue_id: int,
    *,
    now: datetime | None = None,
) -> str | None:
    """Fail closed when autonomous fresh work may supersede an incident."""
    now = now or datetime.now(UTC)
    try:
        state = _read_failure_state_strict(state_dir)
    except ValueError as exc:
        return str(exc)
    if state is None:
        return None
    claim_holds = state.get("claim_contention_backoffs", {})
    if str(issue_id) in claim_holds and _claim_contention_blocks_dispatch(claim_holds[str(issue_id)], now):
        return "claim contention backoff blocks fresh autonomous dispatch"
    hold = state.get("lease_wait_backoffs", {}).get(str(issue_id))
    if hold is not None and _incident_blocks_dispatch(hold, now):
        return "heavy lease queue backoff blocks fresh autonomous dispatch"
    entry = state["issues"].get(str(issue_id))
    if entry is None:
        return None
    if not isinstance(entry, dict) or not isinstance(entry.get("active"), bool):
        return "dispatch failure state unavailable: invalid issue record"
    if entry.get("failure_kind") in INFRASTRUCTURE_DEFERRAL_KINDS and _incident_blocks_dispatch(entry, now):
        resource = "transient base fetch" if entry["failure_kind"] == "base_fetch_transient" else "session admission"
        return f"{resource} backoff blocks fresh autonomous dispatch"
    if entry["active"] and _incident_blocks_dispatch(entry, now):
        return "an unresolved Worklink incident blocks fresh autonomous dispatch"
    return None


def _claim_contention_blocks_dispatch(hold: Any, now: datetime) -> bool:
    """Malformed scheduling state is not permission for fresh dispatch."""
    if not isinstance(hold, dict) or not isinstance(hold.get("retry_after"), str):
        return True
    try:
        return datetime.fromisoformat(hold["retry_after"]) > now
    except (ValueError, TypeError):
        return True


def record_claim_contention_deferral(
    state_dir: Path, issue_id: int, *, lock_holder: str | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Track clean claim deferrals separately, never replacing a real incident."""
    now = now or datetime.now(UTC)
    with failure_state_transaction(state_dir) as state:
        holds = state.setdefault("claim_contention_backoffs", {})
        prior = holds.get(str(issue_id), {})
        consecutive = int(prior.get("consecutive", 0)) + 1
        hold = {
            "issue_id": issue_id, "consecutive": consecutive,
            "failure_kind": "claim_contention_deferred", "attempt_consumed": False,
            "first_deferred_at": prior.get("first_deferred_at", now.isoformat()),
            "retry_after": (now + timedelta(seconds=min(
                CLAIM_CONTENTION_BACKOFF_SECONDS * 2 ** min(consecutive - 1, 4), 60,
            ))).isoformat(),
            "lock_holder": lock_holder,
        }
        holds[str(issue_id)] = hold
    return hold


def clear_claim_contention_deferrals(state_dir: Path, issue_id: int) -> None:
    if not (state_dir / STATE_FILE).exists():
        return
    with failure_state_transaction(state_dir) as state:
        state.get("claim_contention_backoffs", {}).pop(str(issue_id), None)


def record_lease_wait_backoff(
    state_dir: Path, issue_id: int, attempt: int, *,
    error: str | None = None, signature: str | None = None, preserved_ref: str | None = None,
) -> None:
    """Scheduled release, not an active incident or an intervention notice."""
    with failure_state_transaction(state_dir) as state:
        # Separate from incidents: a resumed test failure may still be active
        # and must not be erased just because its next builder had to queue.
        state.setdefault("lease_wait_backoffs", {})[str(issue_id)] = {
            "issue_id": issue_id, "attempt": attempt, "active": False,
            "failure_kind": "lease_wait_timeout", "attempt_consumed": False,
            "retry_after": (datetime.now(UTC) + timedelta(minutes=INITIAL_BACKOFF_MINUTES)).isoformat(),
            "terminal_error": error, "signature": signature, "preserved_ref": preserved_ref,
        }


def prior_builder_lease_hold(state_dir: Path, issue_id: int, attempt: int) -> dict[str, Any]:
    """The immediate auto-resume predecessor, if this attempt followed a builder hold."""
    state = _read_failure_state_strict(state_dir) or {}
    hold = state.get("lease_wait_backoffs", {}).get(str(issue_id), {})
    if hold.get("signature") and hold.get("attempt") == attempt - 1:
        return hold
    return {}


def current_failure_identity(state_dir: Path, issue_id: int) -> tuple[str, str] | None:
    """Return the active incident identity without forgiving corrupt state."""
    state = _read_failure_state_strict(state_dir)
    if state is None:
        return None
    entry = state["issues"].get(str(issue_id))
    if entry is None:
        return None
    if not isinstance(entry, dict) or not isinstance(entry.get("active"), bool):
        raise ValueError("dispatch failure state unavailable: invalid issue record")
    if not entry["active"]:
        return None
    signature = entry.get("signature")
    occurrence = entry.get("occurrence_id")
    if not isinstance(signature, str) or not signature or not isinstance(occurrence, str) or not occurrence:
        raise ValueError("dispatch failure state unavailable: invalid incident identity")
    return signature, occurrence


def current_failure_record(state_dir: Path, issue_id: int) -> dict[str, Any] | None:
    """Return a copy of one active incident without forgiving corrupt state."""
    state = _read_failure_state_strict(state_dir)
    if state is None:
        return None
    entry = state["issues"].get(str(issue_id))
    if entry is None:
        return None
    if isinstance(entry, dict) and entry.get("active") is False:
        return None
    if (
        not isinstance(entry, dict)
        or entry.get("active") is not True
        or entry.get("issue_id") != issue_id
        or not isinstance(entry.get("signature"), str)
        or not entry["signature"]
        or not isinstance(entry.get("occurrence_id"), str)
        or not entry["occurrence_id"]
    ):
        raise ValueError("dispatch failure state unavailable: invalid issue record")
    return dict(entry)


def active_failure_identities(
    state_dir: Path,
    *,
    limit: int,
    exclude_issue_ids: set[int] | None = None,
) -> list[tuple[int, str, str]]:
    """Return a bounded snapshot of active incidents for lifecycle reconciliation."""
    if limit < 1:
        return []
    state = _read_failure_state_strict(state_dir)
    if state is None:
        return []
    excluded = exclude_issue_ids or set()
    identities: list[tuple[int, str, str]] = []
    for raw_issue_id, entry in state["issues"].items():
        if not isinstance(entry, dict) or not isinstance(entry.get("active"), bool):
            raise ValueError("dispatch failure state unavailable: invalid issue record")
        if not entry["active"]:
            continue
        try:
            issue_id = int(raw_issue_id)
        except (TypeError, ValueError) as exc:
            raise ValueError("dispatch failure state unavailable: invalid issue identity") from exc
        if str(issue_id) != raw_issue_id or issue_id < 1:
            raise ValueError("dispatch failure state unavailable: invalid issue identity")
        if issue_id in excluded:
            continue
        signature = entry.get("signature")
        occurrence = entry.get("occurrence_id")
        if (
            not isinstance(signature, str)
            or not signature
            or not isinstance(occurrence, str)
            or not occurrence
        ):
            raise ValueError("dispatch failure state unavailable: invalid incident identity")
        identities.append((issue_id, signature, occurrence))
        if len(identities) == limit:
            break
    return identities


def is_dispatch_failure_intervention(event: Any) -> bool:
    """Recognize a framework-authored Worklink incident delivery by structure."""
    if getattr(event, "trigger", None) != "poller":
        return False
    extra = getattr(event, "extra", None)
    if not isinstance(extra, Mapping) or extra.get("poller_name") != POLLER_NAME:
        return False
    items = extra.get("items")
    if not isinstance(items, list) or len(items) != 1 or not isinstance(items[0], Mapping):
        return False
    item = items[0]
    issue_id = item.get("issue_id")
    signature = item.get("error_signature")
    occurrence = item.get("failure_occurrence_id")
    if (
        not isinstance(issue_id, int)
        or isinstance(issue_id, bool)
        or not isinstance(signature, str)
        or not signature
        or not isinstance(occurrence, str)
        or not occurrence
    ):
        return False
    interval = item.get("reminder_interval")
    if interval is not None and (type(interval) is not int or interval < 1):
        return False
    return item.get("delivery_key") == failure_alert_key(issue_id, signature, occurrence, interval)


def failure_alert_key(issue_id: int, signature: str, occurrence: str, interval: int | None = None) -> str:
    key = f"worklink-run-failure:{issue_id}:{signature}:{occurrence}"
    return key if interval is None else f"{key}:reminder:{interval}"


def save_failure_state(state_dir: Path, state: dict[str, Any]) -> None:
    atomic_write_json(state_dir / STATE_FILE, state)


def delivery_receipt_exists(state_dir: Path, delivery_key: str) -> bool:
    """Return whether the framework durably accepted a poller record."""
    digest = hashlib.sha256(delivery_key.encode()).hexdigest()
    return (state_dir / _DELIVERY_RECEIPTS_DIR / digest).is_file()


@contextmanager
def failure_state_transaction(state_dir: Path):
    """Serialize read-modify-write updates from concurrent detached runs."""
    state_dir.mkdir(parents=True, exist_ok=True)
    with (state_dir / f"{STATE_FILE}.lock").open("a", encoding="utf-8") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        try:
            state = _read_failure_state_strict(state_dir)
        except ValueError as exc:
            raise OSError(str(exc)) from exc
        if state is None:
            state = {"version": 1, "issues": {}}
        try:
            yield state
        except Exception:
            raise
        else:
            save_failure_state(state_dir, state)
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)


def _validate_merge_reconciliations(value: Any) -> dict[str, dict[str, Any]]:
    if value is None:
        return {"intents": {}, "notices": {}}
    if not isinstance(value, dict) or set(value) != {"intents", "notices"}:
        raise OSError("merge reconciliation state unavailable: invalid namespace")
    intents = value["intents"]
    notices = value["notices"]
    if not isinstance(intents, dict) or not isinstance(notices, dict):
        raise OSError("merge reconciliation state unavailable: invalid namespace mappings")
    unresolved_issue_ids: set[int] = set()
    unresolved_pull_requests: set[tuple[str, int]] = set()
    repository_pattern = re.compile(r"[a-z0-9_.-]+/[a-z0-9_.-]+")
    sha_pattern = re.compile(r"[0-9a-f]{7,64}")

    def aware_time(raw: object) -> bool:
        if not isinstance(raw, str) or not raw:
            return False
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            return False
        return parsed.tzinfo is not None

    for key, entry in intents.items():
        expected_key = None
        if isinstance(entry, dict):
            identity = json.dumps(
                [1, entry.get("issue_id"), entry.get("repository"), entry.get("pr_number")],
                separators=(",", ":"),
            )
            expected_key = hashlib.sha256(identity.encode()).hexdigest()
        source_digests = entry.get("source_digests") if isinstance(entry, dict) else None
        issue_id = entry.get("issue_id") if isinstance(entry, dict) else None
        repository = entry.get("repository") if isinstance(entry, dict) else None
        pr_number = entry.get("pr_number") if isinstance(entry, dict) else None
        pr_url = entry.get("pr_url") if isinstance(entry, dict) else None
        base_ref = entry.get("base_ref") if isinstance(entry, dict) else None
        merge_sha = entry.get("merge_commit_sha") if isinstance(entry, dict) else None
        merged_at = entry.get("merged_at") if isinstance(entry, dict) else None
        expected_url = (
            f"https://github.com/{repository}/pull/{pr_number}"
            if isinstance(repository, str) and type(pr_number) is int else None
        )
        expected_audit = (
            f"WORKLINK_CLOSED v1 {key}\n"
            f"Chainlink #{issue_id} complete via PR {pr_url}.\n"
            f"Merged at {merged_at}; merge commit {merge_sha}; completion base {base_ref}."
        )
        stage = entry.get("stage") if isinstance(entry, dict) else None
        finalized = entry.get("result_finalized") if isinstance(entry, dict) else None
        uncertainty = entry.get("uncertainty") if isinstance(entry, dict) else None
        if (
            not isinstance(key, str)
            or len(key) != 64
            or any(character not in "0123456789abcdef" for character in key)
            or not isinstance(entry, dict)
            or entry.get("intent_key") != key
            or type(issue_id) is not int
            or issue_id < 1
            or not isinstance(repository, str)
            or repository_pattern.fullmatch(repository) is None
            or type(pr_number) is not int
            or pr_number < 1
            or pr_url != expected_url
            or not isinstance(base_ref, str)
            or not base_ref.strip()
            or any(character.isspace() for character in base_ref)
            or not isinstance(merge_sha, str)
            or sha_pattern.fullmatch(merge_sha) is None
            or not aware_time(merged_at)
            or entry.get("audit_text") != expected_audit
            or not isinstance(source_digests, list)
            or not all(
                isinstance(digest, str)
                and len(digest) == 64
                and all(character in "0123456789abcdef" for character in digest)
                for digest in source_digests
            )
            or len(source_digests) != len(set(source_digests))
            or stage not in {
                "discovered", "audit_started", "audit_confirmed", "close_started",
                "closed_verified", "cleanup_pending", "uncertain", "finalized",
            }
            or type(finalized) is not bool
            or key != expected_key
            or (stage == "uncertain" and uncertainty not in {
                "audit_outcome_uncertain", "close_outcome_uncertain"
            })
            or (stage != "uncertain" and uncertainty is not None)
            or (finalized != (stage == "finalized"))
        ):
            raise OSError("merge reconciliation state unavailable: invalid intent")
        if not finalized:
            if issue_id in unresolved_issue_ids:
                raise OSError(
                    "merge reconciliation state unavailable: ambiguous unresolved issue intent"
                )
            pull_identity = (repository, pr_number)
            if pull_identity in unresolved_pull_requests:
                raise OSError(
                    "merge reconciliation state unavailable: ambiguous unresolved PR intent"
                )
            unresolved_issue_ids.add(issue_id)
            unresolved_pull_requests.add(pull_identity)
    for key, entry in notices.items():
        expected_notice_key = None
        if isinstance(entry, dict):
            canonical = json.dumps(
                [
                    1, entry.get("issue_id"), entry.get("repository"),
                    entry.get("pr_url"), entry.get("reason"),
                ],
                separators=(",", ":"),
            )
            expected_notice_key = (
                "worklink-merge-reconciliation:"
                + hashlib.sha256(canonical.encode()).hexdigest()
            )
        notice_repository = entry.get("repository") if isinstance(entry, dict) else None
        notice_url = entry.get("pr_url") if isinstance(entry, dict) else None
        facts = entry.get("facts") if isinstance(entry, dict) else None
        if (
            not isinstance(key, str)
            or not key.startswith("worklink-merge-reconciliation:")
            or len(key) != len("worklink-merge-reconciliation:") + 64
            or not isinstance(entry, dict)
            or entry.get("delivery_key") != key
            or not isinstance(entry.get("reason"), str)
            or not entry["reason"]
            or not isinstance(entry.get("detail"), str)
            or not aware_time(entry.get("created_at"))
            or type(entry.get("notified")) is not bool
            or type(entry.get("resolved")) is not bool
            or (facts is not None and (
                not isinstance(facts, dict)
                or set(facts) != {"pr_url", "pr_state", "pr_draft", "pr_head_sha",
                                  "pr_base_ref", "pr_merge_commit_sha", "pr_merged_at",
                                  "issue_lifecycle_labels"}
                or any(value is not None and not isinstance(value, str)
                       for name, value in facts.items()
                       if name not in {"pr_draft", "issue_lifecycle_labels"})
                or facts["pr_draft"] is not None and type(facts["pr_draft"]) is not bool
                or facts["issue_lifecycle_labels"] is not None and (
                    not isinstance(facts["issue_lifecycle_labels"], list)
                    or not all(isinstance(label, str) for label in facts["issue_lifecycle_labels"])
                )
            ))
            or ("retriable" in entry and type(entry["retriable"]) is not bool)
            or ("observations" in entry and (
                type(entry["observations"]) is not int or entry["observations"] < 1
            ))
            or not (
                entry.get("issue_id") is None
                or (type(entry["issue_id"]) is int and entry["issue_id"] > 0)
            )
            or not (
                notice_repository is None
                or (
                    isinstance(notice_repository, str)
                    and repository_pattern.fullmatch(notice_repository) is not None
                )
            )
            or not (
                notice_url is None
                or (
                    isinstance(notice_url, str)
                    and re.fullmatch(
                        r"https://github\.com/[a-z0-9_.-]+/[a-z0-9_.-]+/pull/[1-9][0-9]*",
                        notice_url,
                    ) is not None
                )
            )
            or key != expected_notice_key
        ):
            raise OSError("merge reconciliation state unavailable: invalid notice")
    return value


def _fsync_failure_state(state_dir: Path) -> None:
    path = state_dir / STATE_FILE
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    directory_fd = os.open(state_dir, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)


@contextmanager
def merge_reconciliation_transaction(state_dir: Path):
    """Mutate the merge namespace and require a durable commit before return."""
    with failure_state_transaction(state_dir) as state:
        if state.get("version") != 1:
            raise OSError("merge reconciliation state unavailable: unsupported ledger version")
        reconciliations = _validate_merge_reconciliations(
            state.get("merge_reconciliations")
        )
        state["merge_reconciliations"] = reconciliations
        yield reconciliations
        _validate_merge_reconciliations(reconciliations)
    _fsync_failure_state(state_dir)


def _merge_notice_key(
    issue_id: int | None,
    repository: str | None,
    pr_url: str | None,
    reason: str,
) -> str:
    canonical = json.dumps(
        [1, issue_id, repository, pr_url, reason], separators=(",", ":")
    )
    return "worklink-merge-reconciliation:" + hashlib.sha256(canonical.encode()).hexdigest()


def record_merge_reconciliation_notice(
    state_dir: Path,
    *,
    issue_id: int | None,
    repository: str | None,
    pr_url: str | None,
    reason: str,
    detail: str,
    facts: dict[str, Any] | None = None,
    retriable: bool = False,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Persist one immutable, permanently deduplicated reconciliation refusal."""
    key = _merge_notice_key(issue_id, repository, pr_url, reason)
    created_at = (now or datetime.now(UTC)).isoformat()
    with merge_reconciliation_transaction(state_dir) as reconciliations:
        for notice_key, notice in reconciliations["notices"].items():
            same_subject = notice.get("issue_id") == issue_id
            if same_subject and notice_key != key:
                notice["resolved"] = True
        entry = reconciliations["notices"].get(key)
        if entry is None:
            entry = {
                "delivery_key": key,
                "issue_id": issue_id,
                "repository": repository,
                "pr_url": pr_url,
                "reason": reason,
                "detail": redact_text(detail)[:1000],
                "facts": {name: redact_text(value) if isinstance(value, str) else (
                    [redact_text(label) for label in value] if isinstance(value, list) else value
                ) for name, value in facts.items()} if facts is not None else None,
                "retriable": retriable,
                "observations": 1,
                "created_at": created_at,
                "notified": False,
                "resolved": False,
            }
            reconciliations["notices"][key] = entry
        else:
            if not entry["notified"]:
                if retriable:
                    entry["observations"] = (
                        entry.get("observations", 0) + 1
                        if entry.get("retriable") and not entry["resolved"] else 1
                    )
                if retriable or entry.get("retriable") != retriable:
                    entry["facts"] = {name: redact_text(value) if isinstance(value, str) else (
                        [redact_text(label) for label in value] if isinstance(value, list) else value
                    ) for name, value in facts.items()} if facts is not None else None
                entry["retriable"] = retriable
            entry["resolved"] = False
        return dict(entry)


def pending_merge_reconciliation_notices(state_dir: Path) -> list[dict[str, Any]]:
    """Return undelivered refusals and resolved notices with receipts to acknowledge."""
    with merge_reconciliation_transaction(state_dir) as reconciliations:
        return [
            dict(entry)
            for _, entry in sorted(reconciliations["notices"].items())
            if not entry["notified"] and (
                delivery_receipt_exists(state_dir, entry["delivery_key"]) or (
                    not entry["resolved"] and (
                        not entry.get("retriable") or
                        entry.get("observations", 0) >= MERGE_RETRY_PASSES
                    )
                )
            )
        ]


def mark_merge_reconciliation_notified(state_dir: Path, delivery_key: str) -> bool:
    with merge_reconciliation_transaction(state_dir) as reconciliations:
        entry = reconciliations["notices"].get(delivery_key)
        if not isinstance(entry, dict) or entry["notified"]:
            return False
        entry["notified"] = True
        return True


def resolve_merge_reconciliation_notices(
    state_dir: Path,
    *,
    issue_id: int | None,
    pr_url: str | None,
) -> int:
    del pr_url
    resolved = 0
    with merge_reconciliation_transaction(state_dir) as reconciliations:
        for entry in reconciliations["notices"].values():
            if (
                not entry["resolved"]
                and entry.get("issue_id") == issue_id
            ):
                entry["resolved"] = True
                resolved += 1
    return resolved


def is_transient_contention(error: str) -> bool:
    """Return whether a pre-claim failure is short-lived Git lock contention."""
    normalized = error.casefold()
    return any(
        all(marker in normalized for marker in markers)
        for markers in _TRANSIENT_CONTENTION_MARKERS
    )


def record_factory_transition(
    state_dir: Path,
    *,
    kind: Literal[
        "factory_start", "factory_success", "factory_needs_human", "factory_blocked",
        "factory_partial", "factory_publication_degraded",
    ],
    issue_id: int,
    run_id: str,
    issue_title: str = "",
    attempt: int,
    pr_url: str | None = None,
    status: str | None = None,
    reason: str | None = None,
    terminal_result: dict[str, Any] | None = None,
    record_path: str | None = None,
    park_snapshot: str | None = None,
    sandbox: str | None = None,
) -> dict[str, Any]:
    """Record an immutable factory milestone, independently of incidents."""
    if kind not in FACTORY_TRANSITION_KINDS:
        raise ValueError(f"invalid factory transition kind: {kind}")
    delivery_key = f"worklink-{kind}:{issue_id}:{run_id}:{attempt}"
    if kind in FACTORY_STOP_KINDS:
        canonical = json.dumps(terminal_result, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        delivery_key += ":" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    with failure_state_transaction(state_dir) as state:
        payload = {
            "kind": kind,
            "issue_id": issue_id,
            "issue_title": issue_title,
            "run_id": run_id,
            "attempt": attempt,
            "pr_url": pr_url,
            "delivery_key": delivery_key,
            "notified": False,
        }
        if kind in FACTORY_STOP_KINDS:
            payload.update(status=status, reason=reason, record_path=record_path,
                           park_snapshot=park_snapshot, sandbox=sandbox)
        elif kind == FACTORY_PUBLICATION_DEGRADED:
            payload["reason"] = (reason or "publication contract not applied")[:2000]
        entry = state.setdefault("factory_transitions", {}).setdefault(delivery_key, payload)
    return entry


def record_leaf_transition(
    state_dir: Path,
    *,
    kind: str,
    issue_id: int,
    attempt: int,
    reason: str,
    issue_title: str = "",
    evidence_path: str | None = None,
    transcript_path: str | None = None,
    checkout: str | None = None,
    branch: str | None = None,
    occurrence_id: str = "",
) -> dict[str, Any]:
    """Record an ending; producers supply durable identity for repeatable endings."""
    if kind not in LEAF_TRANSITION_KINDS:
        raise ValueError(f"invalid leaf transition kind: {kind}")
    # Keep legacy identities for kinds whose attempt/reason already identify
    # an occurrence. Reset generations and template demotions need an anchor
    # independent of their (potentially identical) reason and attempt count.
    identity = json.dumps([occurrence_id, reason], ensure_ascii=False) if occurrence_id else reason
    digest = hashlib.sha256(identity.encode("utf-8")).hexdigest()
    delivery_key = f"worklink-{kind}:{issue_id}:{attempt}:{digest}"
    payload = {
        "kind": kind, "issue_id": issue_id, "issue_title": issue_title,
        "run_id": str(issue_id), "attempt": attempt, "pr_url": None,
        "occurrence_id": occurrence_id,
        "reason": reason[:2000] + (" [reason truncated; inspect issue/evidence]" if len(reason) > 2000 else ""),
        "evidence_path": evidence_path or "", "transcript_path": transcript_path or "",
        "checkout": checkout or "", "branch": branch or "",
        "delivery_key": delivery_key, "notified": False,
    }
    with failure_state_transaction(state_dir) as state:
        return state.setdefault("factory_transitions", {}).setdefault(delivery_key, payload)


def record_leaf_transition_best_effort(home: Path | None, **fields: Any) -> None:
    """Milestone IO must never alter a claim, label transition or result."""
    if home is None:
        return
    try:
        record_leaf_transition(dispatch_failure_state_dir(home), **fields)
    except Exception:
        # The ledger and the log may share a failed filesystem.
        pass


def record_failure(
    state_dir: Path,
    *,
    issue_id: int,
    attempt: int | None,
    exit_status: int | None,
    error: BaseException | str,
    log_path: str | None,
    preserved_ref: str | None = None,
    preservation_error: str | None = None,
    run_id: str | None = None,
    work_path: str | None = None,
    transcript_path: str | None = None,
    work_started: bool | None = None,
    failure_kind: str = "operator_required",
    quota_reset_at: datetime | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Record a dispatch failure.

    ``work_started=False`` is reserved for preconditions decided before this
    dispatch creates or adopts a checkout/sandbox or invokes a backend. Such a
    refusal is retained for diagnosis, but is inactive and does not consume an
    attempt. Infrastructure deferrals carry a dispatch backoff without an
    active incident or intervention prompt. The default preserves the historical
    attempt-based classification for callers that do not own that lifecycle boundary.
    """
    now = now or datetime.now(UTC)
    full_error = redact_text(str(error))[:4000]
    safe_error = terminal_error(error)
    signature = error_signature(safe_error)
    if attempt is None and is_transient_contention(full_error):
        return {
            "active": False,
            "issue_id": issue_id,
            "attempt": None,
            "attempt_consumed": False,
            "exit_status": exit_status,
            "terminal_error": safe_error,
            "failure_kind": failure_kind,
            "signature": signature,
            "transient_contention": True,
            "failed_at": now.isoformat(),
            "retry_after": None,
            "log_path": redact_text(log_path or ""),
            "preserved_ref": redact_text(preserved_ref or "")[:1000] or None,
            "preservation_error": redact_text(preservation_error or "")[:1000] or None,
            "notified_signatures": [],
        }
    with failure_state_transaction(state_dir) as state:
        key = str(issue_id)
        prior = state["issues"].get(key)
        prior = prior if isinstance(prior, dict) else {}
        quota_holds = (
            int(prior.get("quota_holds", 0))
            if failure_kind == "quota_exhausted" and prior.get("active") is True
            and prior.get("failure_kind") == "quota_exhausted" else 0
        )
        if failure_kind == "quota_exhausted":
            quota_holds += 1
            if quota_holds > MAX_CONSECUTIVE_QUOTA_HOLDS:
                failure_kind = "operator_required"
        prework_refusal = work_started is False
        infrastructure_deferral = failure_kind in INFRASTRUCTURE_DEFERRAL_KINDS
        same_occurrence = (
            not prework_refusal
            and prior.get("active") is True
            and prior.get("signature") == signature
            and prior.get("failure_kind") == failure_kind
        )
        consecutive = (
            int(prior.get("consecutive", 0)) + 1
            if same_occurrence
            else 1
        )
        delay = min(
            INITIAL_BACKOFF_MINUTES * (2 ** min(consecutive - 1, 8)),
            MAX_BACKOFF_MINUTES,
        )
        entry = {
            "active": not prework_refusal and not infrastructure_deferral,
            "issue_id": issue_id,
            "attempt": attempt,
            "attempt_consumed": (attempt is not None and not prework_refusal
                                 and not infrastructure_deferral and failure_kind != "quota_exhausted"),
            "exit_status": exit_status,
            "terminal_error": safe_error,
            "failure_kind": failure_kind,
            "quota_holds": quota_holds if failure_kind in {"quota_exhausted", "operator_required"} and quota_holds else 0,
            "signature": signature,
            "occurrence_id": (
                str(prior.get("occurrence_id") or uuid.uuid4().hex)
                if same_occurrence else uuid.uuid4().hex
            ),
            "consecutive": consecutive,
            "failed_at": (
                str(prior.get("failed_at") or now.isoformat())
                if same_occurrence else now.isoformat()
            ),
            "retry_after": (
                None
                if prework_refusal and not infrastructure_deferral
                else (now + timedelta(minutes=INFRASTRUCTURE_DEFERRAL_BACKOFF_MINUTES)
                      if infrastructure_deferral
                      else quota_reset_at if failure_kind == "quota_exhausted" and quota_reset_at is not None
                      else now + timedelta(minutes=delay)).isoformat()
            ),
            "log_path": redact_text(
                log_path if log_path is not None else str(prior.get("log_path") or "")
            )[:1000],
            "preserved_ref": redact_text(
                preserved_ref if preserved_ref is not None else str(prior.get("preserved_ref") or "")
            )[:1000] or None,
            "preservation_error": redact_text(
                preservation_error
                if preservation_error is not None
                else str(prior.get("preservation_error") or "")
            )[:1000] or None,
            "run_id": redact_text(
                run_id if run_id is not None else str(prior.get("run_id") or "")
            )[:200] or None,
            "work_path": redact_text(
                work_path if work_path is not None else str(prior.get("work_path") or "")
            )[:1000] or None,
            "transcript_path": redact_text(
                transcript_path
                if transcript_path is not None
                else str(prior.get("transcript_path") or "")
            )[:1000] or None,
            "notified_signatures": list(prior.get("notified_signatures") or [])[
                -MAX_NOTIFIED_SIGNATURES:
            ] if same_occurrence else [],
            **({name: prior[name] for name in ("pending_reminder", "notified_interval", "last_notified_at", "label_fenced")
                if name in prior} if same_occurrence else {}),
        }
        state["issues"][key] = entry
    return entry


def pending_failure_alerts(
    state_dir: Path, *, now: datetime | None = None, reminder_issue_ids: Collection[int] = (),
) -> tuple[set[int], list[dict[str, object]]]:
    """Return active issue exclusions and undelivered intervention prompts."""
    now = now or datetime.now(UTC)
    from .control import operator_stop_requested

    home = state_dir.parent.parent.parent
    backed_off: set[int] = set()
    alerts: list[dict[str, object]] = []
    with failure_state_transaction(state_dir) as state:
        for issue_id, hold in state.get("claim_contention_backoffs", {}).items():
            if _claim_contention_blocks_dispatch(hold, now):
                backed_off.add(int(issue_id))
        for issue_id, hold in state.get("lease_wait_backoffs", {}).items():
            if _incident_blocks_dispatch(hold, now):
                backed_off.add(int(issue_id))
        for entry in state["issues"].values():
            if not isinstance(entry, dict) or (
                entry.get("active") is not True and entry.get("failure_kind") not in INFRASTRUCTURE_DEFERRAL_KINDS
            ):
                continue
            try:
                issue_id = int(entry["issue_id"])
            except (KeyError, TypeError, ValueError):
                continue
            fenced = _incident_blocks_dispatch(entry, now)
            if fenced:
                backed_off.add(issue_id)
            if entry.get("failure_kind") == "quota_exhausted" or entry.get("failure_kind") in INFRASTRUCTURE_DEFERRAL_KINDS:
                continue  # A scheduled hold is not an operator incident.
            signature = str(entry.get("signature") or "")
            notified = entry.get("notified_signatures")
            notified = list(notified) if isinstance(notified, list) else []
            occurrence_id = str(entry.get("occurrence_id") or uuid.uuid4().hex)
            if not entry.get("occurrence_id"):
                entry["occurrence_id"] = occurrence_id
            if (signature and signature in notified and fenced and issue_id in reminder_issue_ids
                    and not operator_stop_requested(home, issue_id, entry.get("attempt"))):
                last_notified = parse_time(entry.get("last_notified_at")) or parse_time(entry.get("failed_at"))
                interval = entry.get("pending_reminder")
                if interval is None and last_notified is not None and now - last_notified >= INCIDENT_REMINDER_INTERVAL:
                    interval = entry.get("notified_interval", 0) + 1
                    # Keep a single pending key until receipt acknowledgement,
                    # including a retry across interval boundaries.
                    entry["pending_reminder"] = interval
                if type(interval) is int and interval >= 1:
                    delivery_key = failure_alert_key(issue_id, signature, occurrence_id, interval)
                    alerts.append({
                        "prompt": (
                            f"Worklink incident reminder: issue {issue_id} is still fenced. "
                            "Call operator_alert with the issue, current blocker and preserved-work pointers. "
                            "This is a reminder only; do not start or repeat recovery.\n"
                            f"Reason: {entry.get('terminal_error')}\n"
                            f"Log: {entry.get('log_path') or '(none)'}\n"
                            f"Work: {entry.get('work_path') or entry.get('preserved_ref') or '(none)'}"
                        ),
                        "source_id": delivery_key, "delivery_key": delivery_key,
                        "issue_id": issue_id, "error_signature": signature,
                        "failure_occurrence_id": occurrence_id, "reminder_interval": interval,
                    })
            if signature and signature not in notified:
                delivery_key = failure_alert_key(issue_id, signature, occurrence_id)
                leaf_record = home / "state" / "worklink" / "runs" / f"{issue_id}.json"
                factory_record = (
                    home / "state" / "worklink" / "factory-runs"
                    / f"{entry.get('run_id') or f'chainlink-{issue_id}'}.json"
                )
                attempt = entry.get("attempt")
                attempted_evidence = (
                    home / "state" / "worklink" / "evidence" / f"{issue_id}-{attempt}.json"
                    if type(attempt) is int and attempt > 0 else None
                )
                evidence = attempted_evidence if attempted_evidence is not None and attempted_evidence.is_file() else None
                if evidence is None:
                    latest = _find_latest_evidence_file_for_issue(home, issue_id)
                    evidence = latest[0] if latest is not None else None
                alerts.append({
                    "prompt": (
                        f"Worklink incident for issue {issue_id}. Captured output can be stale or "
                        "misleading. Check it against current state in the dispatch-failure ledger "
                        "and retained leaf or factory records before acting; if this occurrence is "
                        "resolved or superseded, "
                        "take no recovery action. Preserve the original attempt, checkout, branch, "
                        "ref, sandbox, run and handle. Use only existing authorized controls; never "
                        "start fresh work, steal a live claim, or repeat a failed recovery. If state "
                        "is uncertain or recovery is unavailable, unauthorized, unsafe, impossible, "
                        "or has already failed, call operator_alert with the identifier, reason, log "
                        "and preserved-work pointers, and the precise blocker. Do not claim recovery "
                        "without current evidence. Read the evidence file first: it holds the gate's "
                        "counts, failing and flaky test ids, and redacted output summary.\n\n"
                        f"Reason: {entry.get('terminal_error')}\n"
                        f"Ledger: {state_dir / STATE_FILE}\n"
                        f"Evidence: {evidence or '(none)'}\n"
                        f"Retained leaf record: {leaf_record}{'' if leaf_record.is_file() else ' (absent)'}\n"
                        f"Retained factory record: {factory_record}{'' if factory_record.is_file() else ' (absent)'}\n"
                        f"Log: {entry.get('log_path') or '(none)'}\n"
                        f"Transcript: {entry.get('transcript_path') or '(none)'}\n"
                        f"Work: {entry.get('work_path') or entry.get('preserved_ref') or '(none)'}"
                    ),
                    "source_id": delivery_key,
                    "issue_id": issue_id,
                    "attempt": entry.get("attempt"),
                    "evidence": str(evidence) if evidence is not None else None,
                    "attempt_consumed": entry.get("attempt_consumed"),
                    "exit_status": entry.get("exit_status"),
                    "terminal_error": entry.get("terminal_error"),
                    "failure_kind": entry.get("failure_kind"),
                    "error_signature": signature,
                    "failure_occurrence_id": entry.get("occurrence_id"),
                    "log": entry.get("log_path"),
                    "preserved_ref": entry.get("preserved_ref"),
                    "preservation_error": entry.get("preservation_error"),
                    "run_id": entry.get("run_id"),
                    "work_path": entry.get("work_path"),
                    "transcript": entry.get("transcript_path"),
                    "retry_after": entry.get("retry_after"),
                    "delivery_key": delivery_key,
                })
    return backed_off, alerts


def mark_failure_notified(
    state_dir: Path,
    issue_id: int,
    signature: str,
    occurrence_id: str | None,
    *,
    reminder_interval: int | None = None,
    now: datetime | None = None,
) -> None:
    """Record delivery only if the emitted failure occurrence remains current."""
    with failure_state_transaction(state_dir) as state:
        entry = state["issues"].get(str(issue_id))
        if (
            not isinstance(entry, dict)
            or entry.get("active") is not True
            or entry.get("signature") != signature
            or entry.get("occurrence_id") != occurrence_id
        ):
            return
        if reminder_interval is not None:
            if entry.get("pending_reminder") != reminder_interval:
                return
            entry.pop("pending_reminder")
            entry["notified_interval"] = reminder_interval
        notified = entry.get("notified_signatures")
        notified = list(notified) if isinstance(notified, list) else []
        if reminder_interval is None and signature in notified:
            return
        if signature not in notified:
            notified.append(signature)
        entry["last_notified_at"] = (now or datetime.now(UTC)).isoformat()
        entry["notified_signatures"] = notified[-MAX_NOTIFIED_SIGNATURES:]


def record_success(state_dir: Path, issue_id: int) -> None:
    with failure_state_transaction(state_dir) as state:
        entry = state["issues"].get(str(issue_id))
        if not isinstance(entry, dict) or entry.get("active") is not True:
            return
        entry["active"] = False
        entry["consecutive"] = 0
        entry["notified_signatures"] = []


def clear_operator_incident(
    state_dir: Path,
    issue_id: int,
    *,
    reason: str,
    signature: str | None = None,
    occurrence_id: str | None = None,
    restore_label: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Clear the current incident under one lock, optionally pinning its identity.

    The caller must exclude active runs/claims. Raise on every refusal so the
    transaction does not rewrite even an unchanged ledger.
    """
    if not reason.strip():
        raise ValueError("--reason must not be empty")
    safe_reason = redact_text(reason.strip())[:1000]
    with failure_state_transaction(state_dir) as state:
        entry = state["issues"].get(str(issue_id))
        if entry is None:
            raise ValueError(f"no incident entry for issue {issue_id}")
        if isinstance(entry, dict) and entry.get("active") is False:
            raise ValueError(f"incident for issue {issue_id} is already inactive")
        if (
            not isinstance(entry, dict)
            or entry.get("active") is not True
            or entry.get("issue_id") != issue_id
            or not isinstance(entry.get("signature"), str)
            or not entry["signature"]
            or not isinstance(entry.get("occurrence_id"), str)
            or not entry["occurrence_id"]
        ):
            raise ValueError("dispatch failure state unavailable: invalid issue record")
        # Both identity components are read and matched inside this transaction;
        # a writer cannot replace the occurrence between this check and commit.
        if signature is not None and entry["signature"] != signature:
            raise ValueError("incident signature mismatch; inspect worklink status again")
        if occurrence_id is not None and entry["occurrence_id"] != occurrence_id:
            raise ValueError("incident occurrence mismatch; inspect worklink status again")
        if restore_label is not None:
            restore_label(entry)
        entry.update(
            active=False,
            cleared_at=datetime.now(UTC).isoformat(),
            cleared_reason=safe_reason,
            cleared_by="operator",
        )
        cleared = dict(entry)
    return cleared


def resolve_failure_if_current(
    state_dir: Path,
    issue_id: int,
    signature: str,
    occurrence_id: str,
) -> bool:
    """Resolve only the exact incident observed by a successful recovery."""
    resolved = False
    with failure_state_transaction(state_dir) as state:
        entry = state["issues"].get(str(issue_id))
        if (
            isinstance(entry, dict)
            and entry.get("active") is True
            and entry.get("signature") == signature
            and entry.get("occurrence_id") == occurrence_id
        ):
            entry["active"] = False
            entry["consecutive"] = 0
            entry["notified_signatures"] = []
            resolved = True
    return resolved


def parse_time(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)
