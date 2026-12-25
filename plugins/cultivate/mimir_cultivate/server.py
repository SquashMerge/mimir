"""Cultivate's server lifecycle contributions."""

from __future__ import annotations

import asyncio
import logging
import os
import re
import shlex
import subprocess
import sys
from pathlib import Path
from typing import Any

from mimir.event_logger import log_event_sync
from . import install_identity

log = logging.getLogger(__name__)


def controller_identity_now() -> dict[str, Any] | None:
    """The controller identity the server records, derived the same way in a child.

    The ready-queue poller's detached ``worklink pr-drain`` cannot read the
    server's ``app`` mapping, so it derives the identical value directly.
    """
    marker = Path(sys.prefix) / "controller-source-commit"
    if (Path(sys.prefix) / install_identity.CONTROLLER_MARKER).exists():
        try:
            return install_identity.controller_identity()
        except install_identity.InstallIdentityError:
            return None
    if os.environ.get("MIMIR_INSTALL_MODE") == "pypi":
        return None
    if marker.exists():
        try:
            commit = marker.read_text(encoding="ascii").strip()
        except (OSError, UnicodeError):
            return None
        return {"mode": "source", "source_commit": commit} if re.fullmatch(r"[0-9a-f]{40}", commit) else None
    # Legacy source/workspace deployments predate the venv marker.
    # Never use this fallback when the image declares wheel-pair mode.
    repo = os.environ.get("WORKLINK_REPO", "").strip()
    if not repo:
        return None
    try:
        result = subprocess.run(["git", "-C", repo, "rev-parse", "HEAD"],
                                capture_output=True, text=True, check=True, timeout=5)
    except (OSError, subprocess.SubprocessError):
        return None
    commit = result.stdout.strip()
    return {"mode": "source", "source_commit": commit} if re.fullmatch(r"[0-9a-f]{40}", commit) else None


async def capture_controller_source_commit(app: Any) -> None:
    if "worklink_controller_identity" in app:
        return
    identity = None
    if app.get("check_worker_executor_health"):
        identity = await asyncio.to_thread(controller_identity_now)
    app["worklink_controller_identity"] = identity
    app["worklink_controller_source_commit"] = identity.get("source_commit") if identity else None


async def executor_health(app: Any) -> dict[str, object]:
    from .worklink.worker_client import (
        DEFAULT_EXECUTOR_SOCKET, STALE_EXECUTOR_DIAGNOSTIC,
        StaleWorkerExecutorError, verify_executor_identity,
    )

    if not app.get("check_worker_executor_health"):
        return {}
    executor_identity = None
    result: dict[str, object] = {}
    if DEFAULT_EXECUTOR_SOCKET.exists():
        try:
            executor_identity = await verify_executor_identity()
        except StaleWorkerExecutorError:
            result.update(ok=False, error=STALE_EXECUTOR_DIAGNOSTIC)
        except (OSError, RuntimeError, ValueError):
            result.update(ok=False, error="Worklink executor identity unavailable")
    controller_identity = app.get("worklink_controller_identity")
    if isinstance(controller_identity, dict) and controller_identity.get("mode") == "pypi":
        try:
            if await asyncio.to_thread(install_identity.controller_identity) != controller_identity:
                raise install_identity.InstallIdentityError("controller install identity changed since boot")
        except install_identity.InstallIdentityError:
            result.update(ok=False, error="Worklink controller install identity changed since boot")
    if not isinstance(controller_identity, dict) or not isinstance(executor_identity, dict):
        result.update(ok=False, error=result.get("error", "Worklink install identity unavailable"))
    elif controller_identity != executor_identity:
        result.update(ok=False, error="Worklink controller and executor install identities differ")
    mode = controller_identity.get("mode") if isinstance(controller_identity, dict) else None
    source_status = "not_applicable" if mode == "pypi" else "unknown"
    if mode == "source" and isinstance(executor_identity, dict) and executor_identity.get("mode") == "source":
        source_status = "matched" if executor_identity == controller_identity else "mismatched"
    if source_status == "mismatched":
        log.warning(
            "Worklink executor source drift: executor=%s controller=%s; rebuild the root executor image",
            executor_identity, controller_identity,
        )
    result.update(
        worklink_executor_source_commit=executor_identity.get("source_commit") if isinstance(executor_identity, dict) else None,
        worklink_controller_source_commit=controller_identity.get("source_commit") if isinstance(controller_identity, dict) else None,
        worklink_executor_source_status=source_status,
        worklink_install_mode=mode,
        worklink_controller_distributions=controller_identity.get("distributions") if mode == "pypi" else None,
        worklink_executor_distributions=executor_identity.get("distributions") if isinstance(executor_identity, dict) and executor_identity.get("mode") == "pypi" else None,
        worklink_install_status="matched" if result.get("ok", True) else "mismatched",
    )
    from .worklink.daemon_health import daemon_health

    health = await asyncio.to_thread(daemon_health, dict(os.environ))
    # Daemon readiness gates workloads and setup, not agent liveness. Retain
    # its diagnostics without overriding the controller/executor identity gate.
    health.pop("ok", None)
    result.update(health)
    return result


def process_identity(process_session_id: str, home: Path) -> str:
    from .worklink.autonomy import DEFAULT_CLAIM_OWNER
    from .worklink.claims import WORKLINK_AGENT_ID_ENV, WORKLINK_CLAIM_OWNER_ENV, worklink_lock_claimant

    claimant = worklink_lock_claimant(home)
    if claimant is None and (home / "worklink.yaml").is_file():
        log.warning(
            "Worklink lock claimant is not configured: set %s or initialize %s; "
            "orphan lock reconciliation is skipped and retained locks cannot be recovered",
            WORKLINK_AGENT_ID_ENV, home / ".chainlink" / "agent.json",
        )
    agent_id = f"{claimant or DEFAULT_CLAIM_OWNER}:{process_session_id}"
    os.environ[WORKLINK_CLAIM_OWNER_ENV] = agent_id
    return agent_id


async def repository_binding_alerts(log_event: Any) -> None:
    from mimir.access_control import repo_binding_startup_alerts

    for alert in await asyncio.to_thread(repo_binding_startup_alerts):
        await log_event("github_repo_binding_attention_required", **alert)


def channel_drained(channel_id: str, scheduler: Any) -> None:
    if channel_id == "poller:github-activity":
        scheduler.trigger_poller("github-activity", reason="remediation_queue_drained")


async def configure_worklink(scheduler: Any, home: Path, alert_channel: str | None, channels: Any, log_event: Any) -> None:
    from . import scheduler as jobs

    for job, install in (
        ("worklink-codex-reconcile", lambda: jobs.add_codex_reconcile_job(
            scheduler, cron_expr=os.environ.get("MIMIR_WORKLINK_CODEX_RECONCILE_CRON", "*/15 * * * *"))),
        ("worklink-reaper", lambda: jobs.add_reaper_job(
            scheduler, home, cron_expr=os.environ.get("MIMIR_WORKLINK_REAPER_CRON", "*/30 * * * *"))),
        ("worklink-factory-park-alert", lambda: jobs.add_factory_park_alert_job(
            scheduler, home, alert_channel, channels)),
        ("worklink-builder-report-alert", lambda: jobs.add_builder_report_alert_job(scheduler, home)),
    ):
        if job == "worklink-reaper" and not (home / "worklink.yaml").is_file():
            continue
        try:
            install()
        except ValueError as exc:
            await log_event("scheduler_invalid_cron", error=str(exc), job=job)
    lease_root = os.environ.get("MIMIR_PR_CHECKOUT_LEASE_ROOT", "").strip()
    if lease_root:
        try:
            from .repository import configured_pr_checkout_lease_root

            jobs.add_pr_checkout_lease_reaper_job(
                scheduler,
                lease_root=configured_pr_checkout_lease_root(),
                cron_expr=os.environ.get("MIMIR_PR_CHECKOUT_LEASE_REAPER_CRON", "*/15 * * * *"),
            )
        except (OSError, RuntimeError, ValueError) as exc:
            await log_event("scheduler_invalid_pr_checkout_lease_reaper", error=str(exc), job="pr-checkout-lease-reaper")


async def validate_worklink(home: Path, log_event: Any) -> None:
    config_path = home / "worklink.yaml"
    if not config_path.exists():
        return
    try:
        from .worklink.backends.registry import BackendRegistry, WorklinkConfig

        config = WorklinkConfig.load(config_path)
        if config.sets_retired_priority:
            log.warning(
                "Worklink config %s: defaults.priority is ignored; set priority on the "
                "triggering poller (pollers.json or pollers-overrides.yaml) or tick (scheduler.yaml).",
                config_path,
            )
        BackendRegistry(config)
    except Exception as exc:  # noqa: BLE001 - invalid operator config must not abort boot
        log.warning("Worklink disabled by invalid config %s: %s", config_path, exc)
        await log_event(
            "worklink_config_invalid", path=str(config_path), error=str(exc)[:500],
            fix=f"correct {config_path} before Worklink dispatch can resume",
        )


def reattach_inflight_worklink_runs(
    home: Path, *, popen: Any = None, event_logger: Any = None,
) -> list[int]:
    """Reconcile dead workers and dispatch retained runs after a restart."""
    from .worklink.control import reconcile_run_states
    from .worklink.factory_state import (
        factory_process_is_verified_dead, list_factory_records, report_retained_factory_records,
    )
    from .worklink.run_state import LEAF_ADMISSION_TIMEOUT, process_is_alive, reattach_dispatch_argv
    from .worklink.dispatch_failures import dispatch_failure_state_dir, record_failure
    from .worklink.detached_dispatch import launch_detached_worklink

    spawn = popen or subprocess.Popen
    emit_event = event_logger or log_event_sync
    failures: list[dict[str, Any]] = []

    def emit(event: str, **payload: Any) -> None:
        try:
            emit_event(event, **payload)
        except Exception:  # noqa: BLE001 - telemetry cannot block startup recovery
            pass

    states = reconcile_run_states(home, event_logger=emit)
    try:
        listing = list_factory_records(home)
        report_retained_factory_records(home, event_logger=emit, records=listing.records)
        for load_failure in listing.failures:
            failure = {
                "issue_id": None, "reason": "factory_record_load_failed",
                "path": str(load_failure.path), "error": load_failure.reason[:500],
            }
            failures.append(failure)
            emit("worklink_reattach_dispatch_failed", **failure)
        factory_records = [
            record for record in listing.records
            if (factory_process_is_verified_dead(record) or (
                record.handle is not None and record.handle.substrate == "opencode_daemon"
                and record.opencode_session_id == record.handle.opencode_session_id
                and record.opencode_session_id is not None))
            and record.controller_phase not in {"failed", "parked", "terminal", "stopped"}
            and (record.status is None or not record.status.is_terminal)
        ]
    except Exception as exc:
        factory_records = []
        failure = {"issue_id": None, "reason": "factory_record_enumeration_failed", "error": str(exc)[:500]}
        failures.append(failure)
        emit("worklink_reattach_dispatch_failed", **failure)
    repo = os.environ.get("WORKLINK_REPO")
    if not repo or (not states and not factory_records):
        emit("worklink_reattach_attempted", examined=0, dispatched_issue_ids=[], failures=failures)
        return []
    run_bin = shlex.split(os.environ.get("WORKLINK_RUN_BIN") or "mimir")
    state_dir = home / "state" / "worklink" / "runs"
    dispatched: list[int] = []
    from .worklink.backends.registry import BackendRegistry
    from .worklink.execution_policy import execution_for_backend
    registry = BackendRegistry()
    for state in states:
        if state.phase == LEAF_ADMISSION_TIMEOUT:
            continue  # The ready poller retries these without creating a boot-time incident.
        ci_waiter = state.handle_substrate == "controller" and state.phase in {"ci_wait", "ci_slot_wait"}
        if ci_waiter and state.ci_deadline_at is not None and process_is_alive(state):
            continue  # A server restart need not have killed detached waiters.
        try:
            policy = execution_for_backend(registry.get(state.backend))
        except KeyError:
            # Preserve extension-owned recovery. Its reattach handler still has
            # to prove liveness and resumability before admitting any work.
            policy = None
        if policy is not None and not ci_waiter:
            if policy.retained_state == "none":
                continue
            if (policy.retained_state == "opencode_session" and state.opencode_session_id is None
                    and state.launch_generation is None):
                continue
        argv = reattach_dispatch_argv(run_bin, home, repo, state.issue_id)
        log_path = state_dir / f"reattach-{state.issue_id}.log"
        try:
            launch_detached_worklink(
                command="run", issue_id=state.issue_id, home=home, repo=repo,
                state_dir=state_dir, run_bin=run_bin, popen=spawn, argv=argv,
                log_name=f"reattach-{state.issue_id}.log",
            )
        except (OSError, subprocess.SubprocessError) as exc:
            record_failure(
                dispatch_failure_state_dir(home), issue_id=state.issue_id,
                attempt=state.attempt, exit_status=1,
                error=f"retained Worklink reattach spawn failed: {exc}",
                log_path=str(log_path), preserved_ref=state.branch or None,
                work_path=state.checkout or None,
            )
            failure = {"issue_id": state.issue_id, "reason": "reattach_spawn_failed", "error": str(exc)[:500]}
            failures.append(failure)
            emit("worklink_reattach_dispatch_failed", **failure)
            continue
        dispatched.append(state.issue_id)
    for record in factory_records:
        argv = [*run_bin, "worklink", "run-epic", str(record.issue_id), "--autonomous",
                "--home", str(home), "--repo", repo]
        log_path = state_dir / f"factory-recover-{record.issue_id}.log"
        try:
            launch_detached_worklink(
                command="run-epic", issue_id=record.issue_id, home=home, repo=repo,
                state_dir=state_dir, run_bin=run_bin, popen=spawn, argv=argv,
                log_name=f"factory-recover-{record.issue_id}.log",
            )
        except (OSError, subprocess.SubprocessError) as exc:
            record_failure(
                dispatch_failure_state_dir(home), issue_id=record.issue_id,
                attempt=record.attempt, exit_status=1,
                error=f"retained factory recovery spawn failed: {exc}; transcript={record.transcript or '(none)'}",
                log_path=str(log_path), preserved_ref=record.branch,
                run_id=record.run_id, work_path=record.sandbox,
                transcript_path=record.transcript,
            )
            failure = {"issue_id": record.issue_id, "reason": "factory_recovery_spawn_failed", "error": str(exc)[:500]}
            failures.append(failure)
            emit("worklink_reattach_dispatch_failed", **failure)
            continue
        dispatched.append(record.issue_id)
    emit("worklink_reattach_attempted", examined=len(states) + len(factory_records),
         dispatched_issue_ids=dispatched, failures=failures)
    return dispatched


async def reconcile_startup(home: Path, log_event: Any) -> None:
    from .worklink.daemon_gate import wait_for_daemon

    try:
        health = await asyncio.to_thread(wait_for_daemon, dict(os.environ))
        if health.get("codex_error"):
            await log_event("worklink_codex_reconcile_failed",
                            reason=health.get("codex_reason", "agent_codex_login_unavailable"))
    except (OSError, ValueError, RuntimeError):
        await log_event("worklink_codex_reconcile_failed", reason="daemon_unavailable")
    try:
        # Reconciliation performs blocking filesystem/CLI work and may run the
        # executor's async cancellation through asyncio.run. Keep that entire
        # synchronous recovery path outside the server's running event loop.
        resumed = await asyncio.to_thread(reattach_inflight_worklink_runs, home)
        await log_event("worklink_reattach_dispatched", issues=resumed)
    except Exception as exc:  # noqa: BLE001 - restart reconciliation must not abort boot
        await log_event("worklink_reattach_dispatch_failed", error=str(exc))


def release_claims(home: Path, drain_timeout_seconds: float, agent_id: str | None) -> tuple[list[Any], list[Any]]:
    from .worklink.autonomy import release_claims_for_graceful_shutdown

    timeout = min(5.0, float(drain_timeout_seconds)) if drain_timeout_seconds > 0 else 5.0
    if not agent_id:
        raise ValueError("Worklink server generation identity is unavailable")
    return release_claims_for_graceful_shutdown(home, agent_id=agent_id, timeout_s=timeout)
