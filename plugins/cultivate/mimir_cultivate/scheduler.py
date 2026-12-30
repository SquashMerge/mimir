"""Cultivate-owned maintenance jobs for Worklink and PR checkout leases."""

from __future__ import annotations

import asyncio
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
from typing import Any

from mimir._context import active_turn_auth_contexts
from mimir.background_io import run_in_pool
from mimir.event_logger import log_event
from mimir.poller_hooks import PollerHooks

_REAP_POOL = ThreadPoolExecutor(max_workers=1, thread_name_prefix="worklink-reap")


def add_codex_reconcile_job(scheduler: Any, cron_expr: str = "*/15 * * * *") -> bool:
    from .opencode import CODEX_ACCOUNT_MISMATCH, CodexAccountMismatch, CodexReconcileError, reconcile_codex_auth

    mismatch_notified = False

    async def fire() -> None:
        nonlocal mismatch_notified
        # Agent login maintenance is independent of daemon activation/readiness.
        # Reconciliation itself records every result and skips unavailable APIs.
        try:
            outcome = await asyncio.to_thread(reconcile_codex_auth, dict(os.environ))
        except CodexAccountMismatch as exc:
            from mimir.tools.operator_alert import send_operator_notice

            await log_event("worklink_codex_reconcile_failed", reason=CODEX_ACCOUNT_MISMATCH)
            if not mismatch_notified:
                try:
                    mismatch_notified = await send_operator_notice(str(exc))
                except Exception:
                    await log_event("codex_auth_operator_alert_unavailable")
        except CodexReconcileError as exc:
            if hasattr(exc, "error_code"):
                from mimir.codex_auth_alerts import notify_codex_auth_failure

                try:
                    await notify_codex_auth_failure(exc.error_code, permanent=exc.permanent)
                except Exception:
                    await log_event("codex_auth_operator_alert_unavailable")
            await log_event("worklink_codex_reconcile_failed", reason="agent_codex_login_unavailable")
        else:
            if outcome != "skipped_daemon_unavailable":
                mismatch_notified = False

    return scheduler.register_callable(
        name="worklink-codex-reconcile", fn=fire, default_cron=cron_expr,
        job_id="worklink-codex-reconcile", max_instances=1, coalesce=True,
    )


def active_pr_checkout_lease_paths() -> set[Path]:
    """Protect leases held by live turns, including discovered PR scopes."""
    paths: set[Path] = set()
    for auth in active_turn_auth_contexts():
        states: list[Any] = []
        registry = getattr(auth, "repo_pr_scope_registry", None)
        states.extend(getattr(registry, "review_states", ()))
        state = getattr(auth, "repo_review_state", None)
        if state is not None:
            states.append(state)
        cache = getattr(auth, "server_discovered_pr_states", None)
        lock = getattr(cache, "_lock", None)
        cached_states = getattr(cache, "_states", None)
        if lock is not None and isinstance(cached_states, dict):
            with lock:
                states.extend(cached_states.values())
        for review_state in states:
            lease = getattr(review_state, "checkout_lease", None)
            path = getattr(lease, "path", None)
            if path is not None:
                paths.add(Path(path))
    return paths


def worklink_poller_hooks() -> PollerHooks:
    """Resolve the ready queue's recovery and durable receipt hooks."""
    from .worklink.poller_hooks import recovery_relevance_check, report_live_delivery_receipts

    def recovery(poller: Any) -> Any:
        return recovery_relevance_check(poller.resolved_persist_dir())

    return PollerHooks(
        recovery_relevance=recovery,
        receipt_liveness=report_live_delivery_receipts,
    )


def add_factory_park_alert_job(scheduler: Any, home: Path, channel: str | None, channels: Any) -> bool:
    from .worklink.park_alerts import alert_parked_factory_runs

    async def fire() -> None:
        await alert_parked_factory_runs(home, channel, channels)

    return scheduler.register_callable(
        name="worklink-factory-park-alert", fn=fire,
        default_cron="*/5 * * * *", job_id="worklink-factory-park-alert",
        max_instances=1, coalesce=True,
    )


def add_builder_report_alert_job(scheduler: Any, home: Path) -> bool:
    from .worklink.builder_reports import forward_builder_reports

    async def fire() -> None:
        await forward_builder_reports(home)

    return scheduler.register_callable(
        name="worklink-builder-report-alert", fn=fire,
        default_cron="* * * * *", job_id="worklink-builder-report-alert",
        max_instances=1, coalesce=True,
    )


def add_reaper_job(
    scheduler: Any, home: Path, cron_expr: str = "", *, job_id: str = "worklink-reaper",
) -> bool:
    from .worklink.autonomy import (
        close_merged_chainlinks_for_home,
        prune_stale_attempt_checkouts_for_home,
        prune_stale_pr_remediation_checkouts_for_home,
        reap_stale_claims_for_home,
        report_foreign_owned_git_objects_for_home,
        report_workspace_disk_pressure,
    )
    from .worklink.identities import get_identities

    async def fire() -> None:
        await report_workspace_disk_pressure(home)

        def reap() -> tuple[Any, list[Path], list[Path], list[Any]]:
            from .worklink.ci_recovery import adopt_legacy_starved
            # Adopt before pruning: deployed starved leaves predate checkpoints.
            try:
                adopt_legacy_starved(home)
            except (OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
                from mimir.event_logger import log_event_sync
                log_event_sync("worklink_ci_checkpoint_refused",
                    reason=f"{exc}; operator action required: restore legacy CI publication evidence")
                # Preserve unknown legacy checkouts without preventing known
                # checkpoints from making progress below.
                return reap_stale_claims_for_home(home), [], [], []
            return (
                reap_stale_claims_for_home(home),
                report_foreign_owned_git_objects_for_home(
                    home, expected_uid=get_identities().mimir_uid,
                ) if os.environ.get("WORKLINK_REPO") or os.environ.get("MIMIR_WORKLINK_REPO") else [],
                prune_stale_attempt_checkouts_for_home(home),
                close_merged_chainlinks_for_home(home),
            )

        result, _, pruned_paths, closed_chainlinks = await run_in_pool(_REAP_POOL, reap)
        await log_event(
            "worklink_claims_reaped", count=len(result.reaped),
            issue_ids=[record.issue_id for record in result.reaped],
            examined=result.examined, skipped=result.skipped,
            skipped_issue_ids=result.skipped_issue_ids,
        )
        if pruned_paths:
            await log_event(
                "worklink_attempt_checkouts_pruned", count=len(pruned_paths),
                paths=[str(path) for path in pruned_paths],
            )
        if closed_chainlinks:
            await log_event(
                "worklink_merged_chainlinks_closed", count=len(closed_chainlinks),
                issue_ids=[record.issue_id for record in closed_chainlinks],
            )

        def prune_pr_storage() -> tuple[tuple[int, int], tuple[int, int]]:
            repairs = prune_stale_pr_remediation_checkouts_for_home(home)
            root = os.environ.get("MIMIR_PR_CHECKOUT_LEASE_ROOT", "").strip()
            bundles = _prune_pr_checkout_recovery(Path(root)) if root else (0, 0)
            return bundles, repairs

        bundles, repairs = await run_in_pool(_REAP_POOL, prune_pr_storage)
        await _report_pr_storage_pruned(bundles, repairs)

        from .worklink.ci_recovery import resume_for_home
        await resume_for_home(home)

    return scheduler.register_callable(
        name=job_id, fn=fire, default_cron=cron_expr, job_id=job_id,
        misfire_grace_time=3600, max_instances=1, coalesce=True,
    )


def _prune_pr_checkout_recovery(lease_root: Path) -> tuple[int, int]:
    from .repository import prune_pr_checkout_recovery

    if not lease_root.is_absolute():
        return 0, 0
    try:
        retention = timedelta(days=int(os.environ.get("MIMIR_PR_CHECKOUT_RECOVERY_RETENTION_DAYS", "").strip() or "14"))
    except (ValueError, OverflowError):
        return 0, 0
    if retention <= timedelta(0):
        return 0, 0
    return prune_pr_checkout_recovery(lease_root, older_than=retention)


async def _report_pr_storage_pruned(bundles: tuple[int, int], repairs: tuple[int, int]) -> None:
    bundle_count, bundle_bytes = bundles
    repair_count, repair_bytes = repairs
    if bundle_count or repair_count or bundle_bytes or repair_bytes:
        await log_event(
            "worklink_pr_storage_pruned",
            recovery_bundles=bundle_count, repair_checkouts=repair_count,
            freed_bytes=bundle_bytes + repair_bytes,
        )


def add_pr_checkout_lease_reaper_job(
    scheduler: Any, lease_root: Path, cron_expr: str = "*/15 * * * *",
    *, job_id: str = "pr-checkout-lease-reaper",
) -> bool:
    from .repository import reclaim_expired_pr_checkout_leases

    async def fire() -> None:
        await asyncio.to_thread(
            reclaim_expired_pr_checkout_leases, lease_root,
            active_paths=active_pr_checkout_lease_paths,
        )
        # Lease-only installations have no Worklink sweep. Keep the same
        # retention policy on their existing lease timer.
        if scheduler._scheduler.get_job("worklink-reaper") is None:
            bundles = await asyncio.to_thread(_prune_pr_checkout_recovery, lease_root)
            await _report_pr_storage_pruned(bundles, (0, 0))
        await _wake_reclaimed_pr_checkouts(scheduler, lease_root)

    return scheduler.register_callable(
        name=job_id, fn=fire, default_cron=cron_expr, job_id=job_id,
        misfire_grace_time=900, max_instances=1, coalesce=True,
    )


async def _wake_reclaimed_pr_checkouts(scheduler: Any, lease_root: Path) -> None:
    """Deliver reclaim and operator-restore wakes using fresh forge authority."""
    from .pr_write_retirement import write_retirement_active

    if write_retirement_active():
        return  # Retired: migration preserved the outbox; legacy wakes are not sent.
    from mimir.access_control import (
        builtin_trigger_service_principal, create_server_discovered_heartbeat_scope,
        is_configured_github_repo,
    )
    from mimir.models import AgentEvent, NormalizedPullRequestSnapshot
    from mimir.plugins.core import policy_scope
    from .forge import _client_for_repository
    from .repository import (
        acknowledge_pr_checkout_lease_wake, pending_pr_checkout_lease_wakes,
    )

    pending = await asyncio.to_thread(pending_pr_checkout_lease_wakes, lease_root)
    for bundle, record in pending:
        repo = record["lease"].get("canonical_repo")
        number = record["lease"].get("pr_number")
        try:
            # The manifest supplies a target hint only. Never replay its scope,
            # producing-turn grants, local HEAD or content as trusted input.
            if not is_configured_github_repo(repo) or type(number) is not int or number <= 0:
                continue
            with policy_scope(scheduler._policy):
                snapshot = await asyncio.to_thread(
                    _client_for_repository(repo).get_pull_request_snapshot, repo, number,
                )
                if (not isinstance(snapshot, NormalizedPullRequestSnapshot)
                        or snapshot.repo.casefold() != repo.casefold()
                        or snapshot.number != number
                        or not os.environ.get("MIMIR_GITHUB_SELF_LOGIN", "").strip()
                        or snapshot.author != os.environ["MIMIR_GITHUB_SELF_LOGIN"].strip()):
                    continue
                scope = await asyncio.to_thread(
                    create_server_discovered_heartbeat_scope, repo, snapshot,
                    event_type="heartbeat_pr_maintenance",
                )
                if scope is None:
                    continue
                authority = builtin_trigger_service_principal(
                    "heartbeat", scheduler._home, policy=scheduler._policy,
                )
            if (record["consumed"]
                    and Path(record["restored_into"]) in active_pr_checkout_lease_paths()):
                # The operator CLI runs outside the server. Leave the wake
                # pending if the server still has this checkout in use.
                continue
            disposition = "restored into a checkout lease" if record["consumed"] else "preserved in recovery"
            event = AgentEvent(
                trigger="scheduled_tick", channel_id=f"scheduler:pr-lease-{repo}#{number}",
                service_principal=authority.canonical, service_authority=authority,
                repo_pr_action_scope=scope,
                content=(
                    f"Retained checkout work for {repo}#{number} was {disposition}. "
                    "Resume maintenance of this PR with repo_checkout; inspect preserved_prior_work. "
                    "Do not adopt unverified recovery history."
                ),
                extra={"schedule_name": "pr-checkout-lease-recovery"},
            )
            if await scheduler._enqueue(event):
                await asyncio.to_thread(acknowledge_pr_checkout_lease_wake, bundle, lease_root)
                await log_event("pr_checkout_lease_recovery_wake", repository=repo, pull_request=number)
        except Exception as exc:
            # Retain the pending bit on lookup/dispatch/persistence failure.
            await log_event("pr_checkout_lease_recovery_wake_deferred",
                            repository=repo, pull_request=number, error=type(exc).__name__)
