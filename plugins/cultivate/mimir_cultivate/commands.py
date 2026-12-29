"""Cultivate's Worklink and OpenCode CLI commands."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path
from subprocess import SubprocessError
import sys
from typing import Callable

from mimir.event_logger import log_durable_event_sync
from .worklink.control import (
    Runner,
    archive_worklink_factory_records,
    clear_worklink_leaf_state,
    stop_worklink,
    worklink_status,
)
from .worklink.orchestrator import (
    LeafValidationError,
    WorklinkError,
    read_work_item,
    run_worklink,
    run_worklink_epic,
    run_worklink_reattach,
)
from .worklink.detached_dispatch import FactoryRecoveryIdentity


def add_argparse(
    sub: argparse._SubParsersAction[argparse.ArgumentParser],
) -> argparse.ArgumentParser:
    worklink_p = sub.add_parser("worklink", help="Run Worklink executor jobs.")
    worklink_sub = worklink_p.add_subparsers(dest="worklink_action")

    run_p = worklink_sub.add_parser("run", help="Run one ready Chainlink leaf issue.")
    run_p.add_argument("issue_id", type=int, help="Chainlink issue id to execute.")
    run_p.add_argument(
        "--backend", default=None, help="Backend name (default: route from worklink.yaml)."
    )

    status_p = worklink_sub.add_parser("status", help="List and classify leaf Worklink runs.")
    status_p.add_argument("issue_ids", type=int, nargs="*", help="Optional issue ids to inspect.")
    status_p.add_argument("--home", type=Path, default=None, help="Agent home.")
    status_p.add_argument("--json", action="store_true", dest="status_json",
                          help="Emit a JSON list of issue_id/classification objects, without annotations.")

    codex_p = worklink_sub.add_parser(
        "codex-reconcile", help="Adopt the agent's Codex login for the OpenCode daemon.",
        allow_abbrev=False,
    )
    codex_p.add_argument(
        "--adopt-agent-account", action="store_true", required=True,
        help="Confirm replacement of a different active OpenAI account; run as the mimir controller.",
    )

    describe_p = worklink_sub.add_parser("config-describe", help="Show overrides and retained attempt disk usage.")
    describe_p.add_argument("--home", type=Path, default=None, help="Agent home.")
    describe_p.add_argument(
        "--deployment", type=Path, default=None,
        help="Absolute trusted deployment directory; compare recorded project tools with GitHub.",
    )
    describe_p.add_argument(
        "--github-token-file", type=Path, default=None,
        help="Operator-owned nonsymlink 0600 GitHub token file (requires --deployment).",
    )

    grant_p = worklink_sub.add_parser(
        "grant-attempt", help="Grant one extra claim attempt to an exhausted, inactive leaf or epic."
    )
    grant_p.add_argument("issue_id", type=int)
    grant_p.add_argument("--reason", required=True, help="Why the operator is granting another attempt.")
    grant_p.add_argument("--home", type=Path, default=None, help="Agent home.")

    stop_p = worklink_sub.add_parser("stop", help="Safely stop one live leaf Worklink run.")
    stop_p.add_argument("issue_id", type=int, help="Chainlink issue id to stop.")
    stop_p.add_argument("--home", type=Path, default=None, help="Agent home.")

    release_p = worklink_sub.add_parser(
        "release-publication",
        help="Release an attempt's closed, unmerged PR, parked CI publication, or PR request that opened no PR.",
    )
    release_p.add_argument("issue_id", type=int)
    release_p.add_argument("--attempt", type=int, required=True)
    release_p.add_argument("--reason", required=True, help="Why this publication is being released.")
    release_mode = release_p.add_mutually_exclusive_group()
    release_mode.add_argument("--from-ci-wait", action="store_true", help="Retire a parked CI continuation.")
    release_mode.add_argument(
        "--no-pr", action="store_true",
        help="Release a PR request with an unknown outcome once GitHub lists no PR in any state for its branch.",
    )
    release_p.add_argument("--home", type=Path, default=None, help="Agent home.")

    reconcile_p = worklink_sub.add_parser(
        "reconcile-ci-checkpoint", help="Recheck live CI publication and reconcile a parked attempt."
    )
    reconcile_p.add_argument("issue_id", type=int)
    reconcile_p.add_argument("--home", type=Path, default=None, help="Agent home.")
    reconcile_p.add_argument(
        "--recover-transient-block", type=Path, metavar="REPO",
        help="Restore a retired CI wait blocked by the old transient-read policy, using this Worklink base repo.",
    )

    admission_p = worklink_sub.add_parser(
        "reconcile-admission",
        help="Re-observe the tracker and settle a leaf admission whose claim outcome is unresolved.",
    )
    admission_p.add_argument("issue_id", type=int)
    admission_p.add_argument("--home", type=Path, default=None, help="Agent home.")

    leaf_p = worklink_sub.add_parser(
        "clear-leaf-state", help="Clear retained leaf state only after verified worker retirement."
    )
    leaf_p.add_argument("issue_id", type=int)
    leaf_p.add_argument("--worker-id", required=True, help="Exact recorded worker UUID.")
    leaf_p.add_argument("--home", type=Path, default=None, help="Agent home.")

    archive_p = worklink_sub.add_parser(
        "archive-factory-run", help="Archive retained factory state for one epic."
    )
    archive_p.add_argument("issue_id", type=int, help="Chainlink epic issue id to clear.")
    archive_p.add_argument("--home", type=Path, default=None, help="Agent home.")

    clear_p = worklink_sub.add_parser(
        "clear-incident", help="Release a dispatch-failure hold without running work."
    )
    clear_p.add_argument("issue_id", type=int, help="Chainlink issue id to clear.")
    clear_p.add_argument("--reason", required=True, help="Why the operator is releasing this hold.")
    clear_p.add_argument("--signature", help="Require this exact incident signature.")
    clear_p.add_argument("--occurrence", help="Require this exact incident occurrence id.")
    clear_p.add_argument("--home", type=Path, default=None, help="Agent home.")

    for action in ("release-session", "resume-session", "rearm-session"):
        recovery_p = worklink_sub.add_parser(
            action, help=("Release a quiescent retained leaf or epic session." if action == "release-session"
                          else "Recover a quiescent retained epic driver."),
        )
        recovery_p.add_argument("issue_id", type=int)
        recovery_p.add_argument("--attempt", type=int, required=True)
        recovery_p.add_argument("--confirm-quiescent", action="store_true", required=True)
        recovery_p.add_argument("--home", type=Path, default=None)
        if action in {"resume-session", "rearm-session"}:
            recovery_p.add_argument(
                "--daemon-restarted", action="store_true",
                help="Attest a restart for a legacy record without a daemon generation; "
                     "the current daemon must confirm the old session is absent.",
            )
            recovery_p.add_argument(
                "--sync-base", action="store_true",
                help=("Perform a contained base sync before enabling a fresh driver on the same run "
                      "and attempt (retired sessions only)." if action == "rearm-session" else
                      "Perform a contained operator base sync before resuming the retained run."),
            )

    recover_runtime_p = worklink_sub.add_parser(
        "clear-factory-runtime", help="Operator-confirmed cleanup of a quiescent legacy factory store."
    )
    recover_runtime_p.add_argument("attempt", type=Path, help="Exact retained attempt directory.")
    recover_runtime_p.add_argument("--home", type=Path, default=None, help="Agent home.")
    recover_runtime_p.add_argument(
        "--confirm-quiescent", action="store_true", required=True,
        help="Confirm all driver, specialist and external store users are stopped. Destructive."
    )

    emit_p = worklink_sub.add_parser(
        "emit-work-item",
        help="Emit one Chainlink issue as deterministic factory JSON.",
    )
    emit_p.add_argument("issue_id", type=int, help="Chainlink issue id to emit.")
    run_p.add_argument(
        "--dry-run",
        action="store_true",
        help="Render the WorkOrder and stop before claiming/spawning.",
    )
    run_p.add_argument(
        "--home",
        type=Path,
        default=None,
        help="Agent home (overrides MIMIR_HOME; default: cwd).",
    )
    run_p.add_argument(
        "--repo",
        type=Path,
        default=None,
        help="Dedicated Worklink base repository (default: WORKLINK_REPO).",
    )
    run_p.add_argument(
        "--test-command", default=None, help="Override the configured evidence test command."
    )
    run_p.add_argument(
        "--base",
        default=None,
        help=(
            "Base branch to cut the worktree from and target the PR at "
            "(overrides worklink.yaml defaults.base_branch; default: main)."
        ),
    )
    run_p.add_argument(
        "--reattach",
        action="store_true",
        help=(
            "Resume an in-flight run after a controller restart (#561): wait on "
            "the persisted worker handle, harvest evidence, and open the PR "
            "instead of re-claiming and re-running from scratch. Used by the "
            "startup reconcile; no-op (exit 1) if no run state exists for the issue."
        ),
    )
    run_p.add_argument(
        "--reconcile-admission-timeout", action="store_true", help=argparse.SUPPRESS,
    )
    run_p.add_argument(
        "--autonomous",
        action="store_true",
        help=(
            "Mark this an autonomous dispatch (set by the ready-queue poller). "
            "Enforces the compute-backend autonomy policy: refuses the "
            "unsandboxed local_subprocess substrate unless "
            "defaults.allow_autonomous_local_subprocess is set. Omit for "
            "operator-invoked runs — they always proceed (accept-the-risk; the "
            "local_subprocess backend runs with full container filesystem access)."
        ),
    )

    run_epic_p = worklink_sub.add_parser("run-epic", help="Run a worklink:epic issue via feature-factory.")
    run_epic_p.add_argument("issue_id", type=int, help="Chainlink epic issue id to execute.")
    run_epic_p.add_argument(
        "--home",
        type=Path,
        default=None,
        help="Agent home (overrides MIMIR_HOME; default: cwd).",
    )
    run_epic_p.add_argument("--expected-signature")
    run_epic_p.add_argument("--expected-occurrence")
    run_epic_p.add_argument("--expected-run-id")
    run_epic_p.add_argument("--expected-attempt", type=int)
    run_epic_p.add_argument("--expected-session")
    run_epic_p.add_argument(
        "--repo",
        type=Path,
        default=None,
        help="Dedicated Worklink base repository (default: WORKLINK_REPO).",
    )
    run_epic_p.add_argument(
        "--autonomous",
        action="store_true",
        help=(
            "Mark this an autonomous dispatch (set by the ready-queue poller). "
            "Enforces the compute-backend autonomy policy."
        ),
    )

    pr_drain_p = worklink_sub.add_parser(
        "pr-drain", help="Drain one admitted PR remediation owner (kicked by the ready-queue poller).",
    )
    pr_drain_p.add_argument("--home", type=Path, default=None, help="Agent home (overrides MIMIR_HOME).")
    pr_drain_p.add_argument("--repo", type=Path, default=None,
                            help="Dedicated Worklink base repository (default: WORKLINK_REPO).")

    return worklink_p


def _pr_drain(args: argparse.Namespace) -> int:
    import asyncio

    from mimir.event_logger import init_logger
    from .worklink.pr_publish import production_runtime, run_drain

    home = (args.home or Path(os.environ.get("MIMIR_HOME") or Path.cwd())).resolve()
    repo = args.repo or Path(os.environ.get("WORKLINK_REPO", ""))
    try:
        runtime, claims, cap, identity = production_runtime(home, Path(repo))
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"worklink pr-drain: {exc}", file=sys.stderr)
        return 1
    try:
        init_logger(home / "logs" / "events.jsonl", session_id="worklink-pr-drain")
    except Exception:
        pass  # A logging outage must not interrupt publication.
    outcome = asyncio.run(run_drain(runtime, claims=claims, cap=cap, controller_identity=identity))
    print(json.dumps({"outcome": outcome}))
    return 0


def _codex_reconcile() -> int:
    from .opencode import CodexReconcileError, reconcile_codex_auth

    def report(credentials: list[tuple[bool, str | None]]) -> None:
        if not credentials:
            print("No OpenAI credentials in the daemon.")
        for active, fingerprint in credentials:
            status = "active" if active else "inactive"
            print(f"OpenAI credential ({status}): account fingerprint {fingerprint or 'unavailable'}")

    try:
        outcome = reconcile_codex_auth(adoption_report=report)
    except CodexReconcileError as exc:
        print(f"worklink codex-reconcile: {exc}", file=sys.stderr)
        return 1
    except (OSError, ValueError, RuntimeError):
        print("worklink codex-reconcile: OpenCode Codex reconciliation unavailable", file=sys.stderr)
        return 1
    if outcome == "equal":
        print("The active daemon credential already matches the agent's Codex account; no changes made.")
    elif outcome == "adopted":
        print("Replaced the active daemon credential with the agent's Codex login.")
    else:
        print("Seeded the daemon credential from the agent's Codex login.")
    return 0


def dispatch(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    if args.worklink_action is None:
        parser.print_help()
        return 1

    if args.worklink_action == "pr-drain":
        return _pr_drain(args)
    if args.worklink_action == "run-epic":
        return _run_epic(args, parser)

    if args.worklink_action == "status":
        return _status(args)

    if args.worklink_action == "codex-reconcile":
        return _codex_reconcile()

    if args.worklink_action == "config-describe":
        return _config_describe(args)

    if args.worklink_action == "grant-attempt":
        return _grant_attempt(args)

    if args.worklink_action == "stop":
        return _stop(args)

    if args.worklink_action == "release-publication":
        return _release_publication(args)

    if args.worklink_action == "reconcile-ci-checkpoint":
        from mimir.event_logger import init_logger
        from .worklink.ci_recovery import reconcile_checkpoint, recover_transient_block

        home = (args.home or Path(os.environ.get("MIMIR_HOME") or Path.cwd())).resolve()
        if args.issue_id < 1:
            print("reconcile-ci-checkpoint refused: positive issue id required", file=sys.stderr)
            return 1
        init_logger(home / "logs/events.jsonl", session_id=f"worklink-ci-reconcile-{args.issue_id}")
        if args.recover_transient_block is not None:
            result = recover_transient_block(home, args.issue_id, args.recover_transient_block.resolve())
        else:
            result = asyncio.run(reconcile_checkpoint(home, args.issue_id))
        print(f"worklink #{args.issue_id}: {result.status}" + (f": {result.reason}" if result.reason else ""))
        return 1 if result.status in {"refused", "failed", "blocked"} else 0

    if args.worklink_action == "reconcile-admission":
        return _reconcile_admission(args)

    if args.worklink_action == "clear-leaf-state":
        return _clear_leaf_state(args)

    if args.worklink_action == "archive-factory-run":
        return _archive_factory_run(args)

    if args.worklink_action == "clear-incident":
        return _clear_incident(args)

    if args.worklink_action in {"release-session", "resume-session", "rearm-session"}:
        return _recover_session(args)

    if args.worklink_action == "clear-factory-runtime":
        from .worklink.autonomy import recover_factory_runtime
        from mimir.event_logger import init_logger

        home = (args.home or Path(os.environ.get("MIMIR_HOME") or Path.cwd())).resolve()
        init_logger(home / "logs" / "events.jsonl", session_id="worklink-runtime-recovery")
        try:
            recover_factory_runtime(
                home, args.attempt, operator_confirmed_quiescent=args.confirm_quiescent,
            )
        except (OSError, RuntimeError, ValueError) as exc:
            print(f"factory runtime recovery refused: {exc}", file=sys.stderr)
            return 1
        print(f"factory runtime cleared: {args.attempt}")
        return 0

    if args.worklink_action == "emit-work-item":
        return _emit_work_item(args)

    if args.worklink_action != "run":
        parser.print_help()
        return 1

    home = (args.home or Path(os.environ.get("MIMIR_HOME") or Path.cwd())).resolve()
    try:
        repo = _resolve_worklink_repo(args.repo)
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    os.environ["MIMIR_HOME"] = str(home)
    try:
        from mimir.event_logger import init_logger

        init_logger(
            home / "logs" / "events.jsonl",
            session_id=f"worklink-{args.issue_id}",
        )
    except Exception:
        # Worklink events are algedonic telemetry, not a reason to skip the
        # deterministic Chainlink/git state transition.
        pass
    try:
        if args.reattach or args.reconcile_admission_timeout:
            result = run_worklink_reattach(
                home=home,
                repo=repo,
                issue_id=args.issue_id,
                autonomous=args.autonomous,
                admission_timeout_only=args.reconcile_admission_timeout,
            )
        else:
            result = run_worklink(
                home=home,
                repo=repo,
                issue_id=args.issue_id,
                backend=args.backend,
                dry_run=args.dry_run,
                test_command=args.test_command,
                base_branch=args.base,
                autonomous=args.autonomous,
            )
    except LeafValidationError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except WorklinkError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:  # The run boundary already emitted scrubbed failure telemetry.
        from mimir.redaction import redact_text

        print(f"error: {redact_text(f'{type(exc).__name__}: {exc}')}", file=sys.stderr)
        return 1
    except BaseException as exc:
        from .worklink.orchestrator import (
            _exception_incident_handled,
            _record_run_failure,
        )
        from .worklink.run_state import load_run_state

        try:
            state = load_run_state(home, args.issue_id)
            if not _exception_incident_handled(exc):
                _record_run_failure(
                    home=home,
                    issue_id=args.issue_id,
                    attempt=state.attempt if state is not None else None,
                    error=exc,
                    exit_status=130 if isinstance(exc, (KeyboardInterrupt, asyncio.CancelledError)) else 1,
                    autonomous=args.autonomous,
                    preserved_ref=state.branch if state is not None else None,
                    work_path=state.checkout if state is not None else None,
                )
        finally:
            # Failure telemetry must never turn interruption into a normal exit.
            raise exc

    if result.dry_run:
        return 0
    if result.status == "refused":
        # Autonomy policy declined this run (e.g. unsandboxed compute without
        # opt-in). Not a failure of the work — surface the reason and exit 1 so
        # an autonomous caller treats it as "did not run".
        print(f"worklink #{result.issue_id}: refused — {result.reason}"
              + (f"; next: {result.next}" if result.next else ""), file=sys.stderr)
        return 1
    print(
        f"worklink #{result.issue_id} attempt {result.attempt}: {result.status}"
        + (" review-ready" if result.review_ready else "")
        + (f" PR {result.pr_url}" if result.pr_url else "")
        + (f" — {result.reason}" if result.reason else "")
    )
    if result.evidence_path:
        print(f"evidence: {result.evidence_path}")
    return 0 if result.status in {
        "completed", "blocked", "ci_runner_starved", "ci_waiting",
        "review_changes_requested", "ci_starved_exhausted",
    } else 1


def _config_describe(args: argparse.Namespace) -> int:
    from .worklink.backends.registry import WorklinkConfig

    deployment = getattr(args, "deployment", None)
    token_file = getattr(args, "github_token_file", None)
    if token_file is not None and deployment is None:
        print("error: --github-token-file requires --deployment.", file=sys.stderr)
        return 1
    home = (args.home or Path(os.environ.get("MIMIR_HOME") or Path.cwd())).resolve()
    try:
        config = WorklinkConfig.load(home / "worklink.yaml")
    except (OSError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    if not config.operator_overrides:
        print("No worklink.local.yaml overrides.")
    for key, value in sorted(config.operator_overrides.items()):
        print(f"{key} = {json.dumps(value)} (from worklink.local.yaml)")
    from .repository import RepositoryInventory
    from .worklink.build_outputs import retained_build_outputs

    try:
        inventory = RepositoryInventory.load(home / "repositories.yaml")
        repos = {item.worklink_base or item.root for item in inventory.repositories}
        repo_raw = os.environ.get("WORKLINK_REPO") or os.environ.get("MIMIR_WORKLINK_REPO")
        if repo_raw:
            repos.add(Path(repo_raw))
        for repo in sorted(repos):
            usage = retained_build_outputs(home, repo, remove=False)
            print(f"Retained attempts ({repo.name}): {usage['retained_bytes']} bytes; "
                  f"build output: {usage['build_output_bytes']} bytes; "
                  f"unavailable: {usage['unavailable']}")
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"Retained attempt disk usage unavailable: {exc}")
    if deployment is not None:
        from .project_tools import (
            ProjectToolsError, describe_project_tools_drift, read_project_tools_token,
        )

        try:
            token = read_project_tools_token(token_file)
        except ProjectToolsError as exc:
            print(f"project tools: unavailable — {exc}", file=sys.stderr)
            return 1
        drift = describe_project_tools_drift(deployment, token=token, request=_project_tools_request)
        print(f"Project tools: {drift['state']}")
        print(f"  repository: {drift['repository']}")
        print(f"  branch: {drift['branch']}")
        for label, key in (("commits", "commit"), ("sha256", "sha256")):
            old, new = drift[f"old_{key}"], drift[f"new_{key}"]
            print(f"  {label}: {old if old is not None else 'absent'} -> {new if new is not None else 'absent'}")
        if drift["state"] in {"invalid-record", "unavailable"}:
            print(f"error: {drift['error']}", file=sys.stderr)
            return 1
    return 0


def _project_tools_request(url: str, token: str | None) -> tuple[int, object]:
    """Read GitHub without importing or invoking the setup/build path."""
    import urllib.error
    import urllib.request

    headers = {
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "mimir-cultivate-config-describe",
    }
    if token is not None:
        headers["Authorization"] = "Bearer " + token
    request = urllib.request.Request(url, headers=headers)

    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            # Repository identities are fixed API endpoints. Never forward a
            # credential to a redirect target, even for a repository rename.
            return None

    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
    try:
        with opener.open(request, timeout=15) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as exc:
        return exc.code, {}
    except (OSError, ValueError):
        raise ValueError("GitHub connection failed.") from None


def _grant_attempt(args: argparse.Namespace) -> int:
    from mimir.event_logger import init_logger
    from .worklink.autonomy import chainlink_bin
    from .worklink.backends.registry import WorklinkConfig
    from .worklink.claims import ChainlinkClaims, _CLAIM_CRITICAL_SECTION
    from .worklink.control import _claim_mutex, _runner
    from .worklink.factory_state import factory_issue_resource_lock

    home = (args.home or Path(os.environ.get("MIMIR_HOME") or Path.cwd())).resolve()
    run, binary = _runner(home), chainlink_bin()
    try:
        config = WorklinkConfig.load(home / "worklink.yaml")
        init_logger(home / "logs/events.jsonl", session_id=f"worklink-grant-{args.issue_id}")
        with factory_issue_resource_lock(home, args.issue_id) as acquired:
            if not acquired:
                raise ValueError("issue has a live controller")
            with _claim_mutex(home):
                _require_leaf_quiescent(home, args.issue_id)
                # Unlike session recovery, a grant requires even our own lock to be absent.
                _require_no_active_claim(args.issue_id, run, binary)
                claims = ChainlinkClaims(
                    agent_id="operator", chainlink_bin=binary, runner=run, home_path=home,
                    max_attempts=config.defaults.max_claim_attempts,
                    event_logger=log_durable_event_sync,
                )
                token = _CLAIM_CRITICAL_SECTION.set(True)
                try:
                    count = claims.grant_attempt(args.issue_id, reason=args.reason)
                finally:
                    _CLAIM_CRITICAL_SECTION.reset(token)
    except (OSError, RuntimeError, ValueError, KeyError, TypeError) as exc:
        print(f"grant-attempt refused: {exc}", file=sys.stderr)
        return 1
    print(f"worklink #{args.issue_id}: one extra attempt granted ({count} grants in this generation)")
    return 0


def _status(args: argparse.Namespace) -> int:
    from .worklink.dispatch_failures import current_failure_record, dispatch_failure_state_dir
    from .worklink.daemon_health import daemon_health

    home = (args.home or Path(os.environ.get("MIMIR_HOME") or Path.cwd())).resolve()
    health = daemon_health(dict(os.environ))
    if health.get("daemon_enabled") and not getattr(args, "status_json", False):
        count = health.get("zombie_count")
        print(f"OpenCode daemon: {health.get('daemon_state', 'unavailable')} "
              f"zombies={count if count is not None else 'unknown'}")
        for parent in health.get("zombie_parents", []):
            print(f"  {parent['binary']} parent_pid={parent['parent_pid']} zombies={parent['count']}")
    try:
        rows = worklink_status(home, issue_ids=args.issue_ids)
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    if getattr(args, "status_json", False):
        print(json.dumps([{"issue_id": row.issue_id, "classification": row.classification}
                          for row in rows]))
        return 0
    if not rows:
        print("No Worklink leaf runs or labeled issues.")
        return 0
    print("ISSUE  STATE       ATTEMPT  BACKEND           BRANCH                    CHECKOUT  ELAPSED")
    for row in rows:
        state = row.state
        factory = row.factory_record
        attempt = state.attempt if state else factory.attempt if factory else "-"
        backend = state.backend if state else "feature_factory" if factory else "-"
        branch = state.branch if state else factory.branch if factory else "-"
        checkout = state.checkout if state else (factory.session_checkout or factory.sandbox) if factory else None
        elapsed = _format_elapsed(row.elapsed_s) if row.elapsed_s is not None else "-"
        print(
            f"{row.issue_id if row.issue_id is not None else '-':<6} {row.classification:<11} "
            f"{str(attempt):<8} "
            f"{backend:<17} "
            f"{branch:<25} "
            f"{(checkout or '-'):<9} {elapsed}"
        )
        if row.factory_run_id is not None:
            print(f"  factory run: {row.factory_run_id}")
        if row.disagreement:
            print(f"  disagreement: {row.disagreement}")
        if row.issue_id is None:
            continue
        try:
            incident = current_failure_record(dispatch_failure_state_dir(home), row.issue_id)
        except (OSError, ValueError) as exc:
            print(f"  incident unavailable: {exc}", file=sys.stderr)
            return 1
        if incident is not None:
            print(
                f"  active incident: failure_kind={incident.get('failure_kind')} "
                f"signature={incident['signature']} occurrence_id={incident['occurrence_id']} "
                f"failed_at={incident.get('failed_at')}"
            )
    return 0


def _require_incident_quiescent(home: Path, issue_id: int, run: Runner, chainlink_bin: str) -> None:
    from .worklink.claims import _require_factory_quiescent

    _require_leaf_quiescent(home, issue_id)
    _require_factory_quiescent(home, issue_id, allow_missing_start_ticks=True)
    _require_no_active_claim(issue_id, run, chainlink_bin)


def _require_leaf_quiescent(home: Path, issue_id: int) -> None:
    from .worklink.run_state import WorklinkRunState, process_is_alive, run_state_path

    try:
        payload = run_state_path(home, issue_id).read_text(encoding="utf-8")
    except FileNotFoundError:
        pass
    else:
        state = WorklinkRunState.from_json(json.loads(payload))
        if state.compute_name != "local_subprocess" or process_is_alive(state):
            raise ValueError("issue has an active run (or run liveness is unknown)")


def _require_no_active_claim(
    issue_id: int, run: Runner, chainlink_bin: str, *, allowed_claimant: str | None = None,
) -> dict | None:
    result = run([chainlink_bin, "locks", "list", "--json"])
    if result.returncode != 0:
        raise ValueError("cannot verify active claims: chainlink locks list failed")
    payload = json.loads(result.stdout)
    locks = payload.get("locks") if isinstance(payload, dict) else payload
    if not isinstance(locks, (dict, list)):
        raise ValueError("cannot verify active claims: invalid lock table")
    items = locks.items() if isinstance(locks, dict) else ((None, value) for value in locks)
    retained = None
    for key, value in items:
        raw_id = (
            value.get("issue_id", value.get("id", value.get("issue", key)))
            if isinstance(value, dict) else key
        )
        if isinstance(raw_id, bool) or not str(raw_id).isascii() or not str(raw_id).isdecimal():
            raise ValueError("cannot verify active claims: invalid issue identity")
        if int(raw_id) == issue_id:
            if (allowed_claimant is None or not isinstance(value, dict)
                    or value.get("agent_id") != allowed_claimant or retained is not None):
                raise ValueError("issue has an active claim")
            retained = value
    return retained


def _recover_session(args: argparse.Namespace) -> int:
    import asyncio
    from contextlib import nullcontext
    from dataclasses import replace
    from mimir.event_logger import init_logger
    from .worklink.autonomy import chainlink_bin
    from .worklink.claims import ChainlinkClaims, _CLAIM_CRITICAL_SECTION, worklink_lock_claimant
    from .worklink.control import _claim_mutex, _runner, release_worklink_leaf_session, report_session_refusal
    from .worklink.dispatch_failures import (
        clear_operator_incident, current_failure_record, dispatch_failure_state_dir,
    )
    from .worklink.factory_state import (
        factory_issue_resource_lock, factory_process_is_verified_dead, load_factory_records_for_issue,
        save_factory_record,
    )
    from .worklink.factory_intake import admitted_source_run
    from .worklink.identities import get_identities
    from .worklink.worker_client import WorkerClient

    home = (args.home or Path(os.environ.get("MIMIR_HOME") or Path.cwd())).resolve()
    run, binary = _runner(home), chainlink_bin()
    operation_name = "session_release"
    try:
        if not args.confirm_quiescent:
            raise ValueError("operator_confirmation_required")
        claimant = worklink_lock_claimant(home)
        if args.worklink_action == "release-session":
            released = release_worklink_leaf_session(
                home, args.issue_id, args.attempt, confirm_quiescent=args.confirm_quiescent,
                runner=run, chainlink_bin=binary,
            )
            if released is not None:
                method = " on operator attestation" if released else ""
                print(f"worklink #{args.issue_id}: release-session succeeded{method}")
                return 0
            operation_name = "session_release_quiescent"
        recovering = args.worklink_action in {"resume-session", "rearm-session"}
        # Lease first, then claim mutex: fence both a surviving controller and
        # replacement dispatch through session recovery and label publication.
        lease = factory_issue_resource_lock(home, args.issue_id) if recovering else nullcontext(True)
        with lease as acquired, _claim_mutex(home):
            if not acquired:
                raise ValueError("issue has an active claim")
            retained_claim = _require_no_active_claim(
                args.issue_id, run, binary, allowed_claimant=claimant if recovering else None,
            )
            records = load_factory_records_for_issue(home, args.issue_id)
            if len(records) != 1:
                if retained_claim is not None and any(
                    not factory_process_is_verified_dead(record, allow_missing_start_ticks=True)
                    for record in records
                ):
                    raise ValueError("issue has an active claim")
                raise ValueError("retained_epic_driver_unavailable")
            record = records[0]
            if record.issue_id != args.issue_id or record.attempt != args.attempt:
                raise ValueError("retained_attempt_mismatch")
            bound_run = record.run_id == f"chainlink-{args.issue_id}" or (
                record.session_checkout is not None and record.source_reference is not None
                and not record.source_unresolved
                and admitted_source_run(Path(record.session_checkout), args.issue_id, args.attempt,
                                        record.run_id, record.source_reference))
            if (not bound_run or record.handle is None
                    or record.handle.substrate != "opencode_daemon" or record.session_checkout is None
                    or record.session != record.opencode_session_id
                    or record.opencode_session_id != record.handle.opencode_session_id):
                raise ValueError("retained_epic_driver_binding_invalid")
            client = WorkerClient.for_path_checkout(
                Path(record.session_checkout), issue_id=args.issue_id, attempt=args.attempt,
                run_uid=get_identities().worklink_uid)
            operation_name = {"resume-session": "session_resume", "rearm-session": "session_rearm",
                              "release-session": "session_release_quiescent"}[args.worklink_action]
            sync_base = getattr(args, "sync_base", False)
            restart_generation = record.reaped_by_daemon_generation
            evidence = None
            if recovering and (
                not factory_process_is_verified_dead(record) or (restart_generation is not None and sync_base)
            ):
                # A vanished session cannot take a resume prompt. Both commands
                # queue fresh-driver recovery once the executor proves its exit.
                legacy = record.handle.launch_generation is None
                if legacy and restart_generation is None and not getattr(args, "daemon_restarted", False):
                    raise ValueError("legacy daemon generation unknown; --daemon-restarted is required")
                restart_generation, evidence = asyncio.run(client.session_rearm_after_restart(
                    record.handle, sync_base_run_id=record.run_id if sync_base else None,
                ))
                if restart_generation is None:
                    if retained_claim is not None:
                        raise ValueError("issue has an active claim (daemon restart quiescence unverified)")
                    if legacy:
                        raise ValueError("legacy daemon session absence unverified")
            if restart_generation is None or not recovering:
                if sync_base:
                    evidence = asyncio.run(
                        client.session_rearm_sync_base(record.handle, run_id=record.run_id)
                        if args.worklink_action == "rearm-session"
                        else client.session_resume(record.handle, sync_base=True))
                else:
                    asyncio.run(getattr(client, operation_name)(record.handle))
            if sync_base:
                from mimir._atomic import atomic_write_json

                atomic_write_json(
                    home / "state/worklink/evidence" / f"{args.issue_id}-{args.attempt}-base-sync.json",
                    {"issue_id": args.issue_id, "attempt": args.attempt, "run_id": record.run_id,
                     **evidence},
                )
            if recovering:
                if restart_generation is not None and restart_generation != record.reaped_by_daemon_generation:
                    record = replace(record, children_reaped=True, reaped_by_daemon_generation=restart_generation)
                    save_factory_record(home, record)
                if retained_claim is not None:
                    init_logger(home / "logs/events.jsonl", session_id=f"worklink-recover-{args.issue_id}")
                    claims = ChainlinkClaims(
                        agent_id="operator", chainlink_bin=binary, runner=run, home_path=home,
                        event_logger=log_durable_event_sync,
                    )
                    token = _CLAIM_CRITICAL_SECTION.set(True)
                    try:
                        claims.release_epic_claim_for_recovery(
                            args.issue_id, args.attempt, previous_lock=retained_claim,
                        )
                    finally:
                        _CLAIM_CRITICAL_SECTION.reset(token)
                state_dir = dispatch_failure_state_dir(home)
                incident = current_failure_record(state_dir, args.issue_id)
                if incident is not None and incident.get("active") is True:
                    clear_operator_incident(state_dir, args.issue_id, reason=f"operator {args.worklink_action}",
                                            signature=incident["signature"], occurrence_id=incident["occurrence_id"])
                for label in ("worklink:blocked", "worklink:failed"):
                    if run([binary, "issue", "unlabel", str(args.issue_id), label]).returncode:
                        raise RuntimeError("session_resumed_but_rearm_failed")
                if run([binary, "issue", "label", str(args.issue_id), "worklink:ready"]).returncode:
                    raise RuntimeError("session_resumed_but_rearm_failed")
    except (OSError, RuntimeError, ValueError, KeyError, TypeError) as exc:
        detail = (report_session_refusal(home, args.issue_id, args.attempt, command=args.worklink_action,
                                         operation=operation_name, exc=exc)
                  if args.worklink_action == "release-session" else str(exc))
        print(f"{args.worklink_action} refused: {detail}", file=sys.stderr)
        return 1
    print(f"worklink #{args.issue_id}: {args.worklink_action} succeeded")
    return 0


def _clear_incident(args: argparse.Namespace) -> int:
    from .worklink.autonomy import chainlink_bin
    from .worklink.control import _claim_mutex, _runner, restore_cleared_leaf_label
    from .worklink.dispatch_failures import clear_operator_incident, dispatch_failure_state_dir
    from mimir.event_logger import init_logger

    home = (args.home or Path(os.environ.get("MIMIR_HOME") or Path.cwd())).resolve()
    run = _runner(home)
    binary = chainlink_bin()
    try:
        if not args.reason.strip():
            raise ValueError("--reason must not be empty")
        with _claim_mutex(home):
            _require_incident_quiescent(home, args.issue_id, run, binary)
            entry = clear_operator_incident(
                dispatch_failure_state_dir(home), args.issue_id, reason=args.reason,
                signature=args.signature, occurrence_id=args.occurrence,
                restore_label=lambda entry: restore_cleared_leaf_label(run, binary, args.issue_id, entry),
            )
    except (OSError, RuntimeError, ValueError, KeyError, TypeError) as exc:
        print(f"clear-incident refused: {exc}", file=sys.stderr)
        return 1

    try:
        init_logger(home / "logs" / "events.jsonl", session_id=f"worklink-clear-{args.issue_id}")
        log_durable_event_sync(
            "worklink_incident_cleared", issue_id=args.issue_id,
            signature=entry["signature"], occurrence_id=entry["occurrence_id"],
            reason=entry["cleared_reason"],
        )
        comment = run([
            binary, "issue", "comment", str(args.issue_id),
            f"Worklink incident cleared by operator at {entry['cleared_at']}: "
            f"signature={entry['signature']} occurrence_id={entry['occurrence_id']}. "
            f"Reason: {entry['cleared_reason']}",
        ])
        if comment.returncode != 0:
            raise RuntimeError("Chainlink comment failed")
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"incident cleared, but audit delivery failed: {exc}", file=sys.stderr)
        return 1
    print(f"worklink #{args.issue_id}: incident cleared")
    return 0


def _emit_work_item(args: argparse.Namespace) -> int:
    try:
        payload = read_work_item(args.issue_id)
    except WorklinkError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    sys.stdout.write(payload)
    return 0


def _release_publication(args: argparse.Namespace) -> int:
    from contextlib import ExitStack
    from dataclasses import replace
    from datetime import UTC, datetime

    from mimir.event_logger import init_logger
    from .worklink.autonomy import _locked_tracker_claims, chainlink_bin
    from .worklink.ci_recovery import (
        _parse_checkpoint, _probe_outcome, checkpoint_path, checkpoint_payload, complete_operator_release,
        latest_ci_claim, same_ci_claim,
    )
    from .worklink.claims import ChainlinkClaims, claim_records_from_comments
    from .worklink.control import _runner
    from .worklink.factory_state import factory_issue_resource_lock
    from .worklink.merge_closure import read_pr_snapshot
    from .worklink.orchestrator import _observe_leaf_open
    from .worklink.pr_ownership import (
        claim_identity, commit_publication_release, leaf_provider_open_lock, locked_pr_ledger, protected_pr_lock,
        publishing_leaf_open, read_pr_ledger,
    )
    from .worklink.run_state import WorklinkRunState, load_run_state

    home = (args.home or Path(os.environ.get("MIMIR_HOME") or Path.cwd())).resolve()
    run, binary = _runner(home), chainlink_bin()
    try:
        if args.issue_id < 1 or args.attempt < 1 or not args.reason.strip():
            raise ValueError("positive issue/attempt and a nonempty --reason are required")
        if getattr(args, "no_pr", False):  # argparse excludes --from-ci-wait
            _release_unopened_publication(home, args.issue_id, args.attempt, args.reason.strip(), run, binary)
            print(f"worklink #{args.issue_id} attempt {args.attempt}: PR request released; GitHub lists no PR")
            return 0
        with factory_issue_resource_lock(home, args.issue_id) as acquired, ExitStack() as locks:
            if not acquired:
                raise ValueError("issue resource lock unavailable")
            owner = f"{args.issue_id}/{args.attempt}"
            protected = read_pr_ledger(home)
            prior = protected["publication_releases"].get(owner)
            pending = protected["pending_leaves"].get(owner)
            bound = publishing_leaf_open(protected, args.issue_id, args.attempt)
            if bound is not None:
                pending, bound_url = bound
            else:
                bound_url = None
            evidence_path = home / "state/worklink/evidence" / f"{args.issue_id}-{args.attempt}.json"
            checkpoint = checkpoint_path(home, args.issue_id)
            payload = None
            claims = None
            if prior is not None:
                if prior["from_ci_wait"] != args.from_ci_wait or prior["reason"] != args.reason.strip():
                    raise ValueError("retry must match the committed operator release")

                def finish_prior() -> str | None:
                    claims = None
                    if prior["checkpoint_payload"] is not None:
                        _, claim, _ = _parse_checkpoint(checkpoint, prior["checkpoint_payload"], authority_home=home)
                        claims = ChainlinkClaims(chainlink_bin=binary, agent_id=claim.agent_id, runner=run, home_path=home)
                    elif prior["pending_open"] is not None:
                        locks.enter_context(leaf_provider_open_lock(home, args.issue_id))
                        [claim] = claim_records_from_comments([prior["pending_open"]["recovery"]["claim"]])
                        claims = ChainlinkClaims(chainlink_bin=binary, agent_id=claim.agent_id, runner=run, home_path=home)
                    return complete_operator_release(home, prior, claims)

                return _report_committed_release(args, finish_prior)
            if pending is not None:
                if (args.from_ci_wait or pending.get("recovery") is None or pending.get("not_started")
                        or pending.get("open_stage") in {"prepared", "not_started"}):
                    raise ValueError("pending open requires its exact publication attempt, not a CI wait")
                locks.enter_context(leaf_provider_open_lock(home, args.issue_id))
                recovery = pending["recovery"]
                state = WorklinkRunState.from_json(recovery["state"])
                [claim] = claim_records_from_comments([recovery["claim"]])
                if ((claim.issue_id, claim.attempt, state.issue_id, state.attempt)
                        != (args.issue_id, args.attempt, args.issue_id, args.attempt)):
                    raise ValueError("pending publication claim differs from requested attempt")
                claims = ChainlinkClaims(chainlink_bin=binary, agent_id=claim.agent_id, runner=run, home_path=home)
                pr_url = None
            elif args.from_ci_wait:
                payload = checkpoint_payload(checkpoint, authority_home=home)
                state, claim, evidence = _parse_checkpoint(checkpoint, payload, authority_home=home)
                if claim.attempt != args.attempt:
                    raise ValueError("CI checkpoint does not match the requested attempt")
                claims = ChainlinkClaims(chainlink_bin=binary, agent_id=claim.agent_id, runner=run, home_path=home)
                pr_url = evidence.pr_url
            else:
                if checkpoint.exists():
                    raise ValueError("parked CI publication requires --from-ci-wait")
                evidence = json.loads(evidence_path.read_text(encoding="utf-8"))
                if not isinstance(evidence, dict) or evidence.get("status") not in {
                    "completed", "failed", "blocked", "stopped",
                } or (evidence.get("issue"), evidence.get("attempt")) != (args.issue_id, args.attempt):
                    raise ValueError("terminal publication evidence is required")
                pr_url = evidence.get("pr_url")
            with protected_pr_lock(home) as files, locked_pr_ledger(files) as ledger:
                with _locked_tracker_claims(home):
                    _require_incident_quiescent(home, args.issue_id, run, binary)
                    if claims is not None:
                        if not same_ci_claim(latest_ci_claim(claims, args.issue_id), claim):
                            raise ValueError("CI checkpoint does not match the latest claim")
                        retained = load_run_state(home, args.issue_id)
                        expected = replace(state, phase="claiming", ci_deadline_at=None) if pending is not None else state
                        if retained is not None and (retained != expected or retained.opencode_session_id is not None
                                                     or retained.shim_pid is not None):
                            raise ValueError("CI checkpoint has retained worker state; reconcile it before release")
                    if pending is not None:
                        pr_url = _observe_leaf_open(
                            pending, state.base_ref, recovery["evidence"]["head_sha"],
                            runner=lambda argv, **_: run(argv), closed_unmerged=True,
                        )
                        if pr_url is None:
                            raise ValueError("pending leaf has no verified closed-unmerged PR")
                        if bound_url is not None and bound_url != pr_url:
                            raise ValueError("closed-unmerged PR differs from the protected binding")
                    else:
                        snapshot = read_pr_snapshot(pr_url, gh_bin="gh", runner=run)
                        if not args.from_ci_wait and snapshot.state != "closed":
                            raise ValueError("recorded PR is not CLOSED")
                        if snapshot.merged:
                            raise ValueError("recorded PR is merged")
                    record = {
                        "issue_id": args.issue_id, "attempt": args.attempt, "pr_url": pr_url,
                        "reason": args.reason.strip(), "released_at": datetime.now(UTC).isoformat(),
                    }
                    probe = _probe_outcome(files, ledger, args.issue_id)
                    if probe is not None and (payload is None or probe["claim"] != claim_identity(claim)):
                        raise ValueError("CI probe does not match the released checkpoint")
                    commit_publication_release(
                        ledger, {**record, "from_ci_wait": args.from_ci_wait}, checkpoint_payload=payload,
                        pending_open=pending, probe=probe,
                    )
                    init_logger(home / "logs/events.jsonl", session_id=f"worklink-release-{args.issue_id}")
                    log_durable_event_sync("worklink_publication_released", **record)
                    comment = run([
                        binary, "issue", "comment", str(args.issue_id),
                        f"WORKLINK_PUBLICATION_RELEASED {json.dumps(record, sort_keys=True)}",
                    ])
                    if comment.returncode != 0:
                        raise RuntimeError("Chainlink release comment failed")
            # The ledger commit above is the release's commit point: from here
            # the command reports success, warning about unfinished cleanup.
            committed = ledger["publication_releases"][owner]
            return _report_committed_release(args, lambda: complete_operator_release(home, committed, claims))
    except _RELEASE_REFUSALS as exc:
        print(f"release-publication refused: {exc}", file=sys.stderr)
        return 1


_RELEASE_REFUSALS = (OSError, RuntimeError, ValueError, TypeError, KeyError, SubprocessError)


def _report_committed_release(args: argparse.Namespace, finish: Callable[[], str | None]) -> int:
    """Report a release the protected ledger has committed, finishing its derived cleanup.

    Cleanup (the release marker, retired checkpoints, pointers and markers) is
    derived from the committed record, so its failure is a warning, not a
    refusal: rerunning the same command completes it idempotently.
    """
    try:
        warning = finish()
    except _RELEASE_REFUSALS as exc:
        warning = (
            f"the protected ledger holds the release, but its cleanup is incomplete ({exc}); "
            "rerun the same command to complete it"
        )
    print(f"worklink #{args.issue_id} attempt {args.attempt}: publication released")
    if warning is not None:
        print(f"release-publication warning: {warning}", file=sys.stderr)
    return 0


def _release_unopened_publication(
    home: Path, issue_id: int, attempt: int, reason: str, run: Runner, binary: str,
) -> None:
    """Release a sent leaf PR request that GitHub shows opened no PR at all.

    The protected pending open, not the ordinary marker, fences the leaf, and
    recovery cannot settle a request with no observable PR. Under the issue
    lease, the provider-open lock and the ledger lock, this requires a quiescent
    exact claim and an authenticated, complete GitHub listing with no PR in any
    state for the attempt's branch, then retires the marker and the retained
    claiming pointer, audits, and commits the discard. Every unverifiable step
    refuses before the ledger commit, which is the release's commit point.
    """
    from dataclasses import replace
    from datetime import UTC, datetime

    from mimir.event_logger import init_logger
    from .worklink.autonomy import _locked_tracker_claims
    from .worklink.ci_recovery import latest_ci_claim, same_ci_claim
    from .worklink.claims import ChainlinkClaims, claim_records_from_comments
    from .worklink.factory_state import factory_issue_resource_lock
    from .worklink.orchestrator import _verify_no_leaf_open
    from .worklink.pr_ownership import (
        discard_unopened_leaf_open, leaf_provider_open_lock, locked_pr_ledger, protected_pr_lock,
        retire_leaf_open_marker,
    )
    from .worklink.run_state import WorklinkRunState, load_run_state, run_state_path

    owner = f"{issue_id}/{attempt}"
    with factory_issue_resource_lock(home, issue_id) as acquired:
        if not acquired:
            raise ValueError("issue resource lock unavailable")
        # The provider-open lock excludes a controller, or an inherited gh
        # process, that may still be sending this request.
        with leaf_provider_open_lock(home, issue_id), protected_pr_lock(home) as files, \
                locked_pr_ledger(files) as ledger:
            pending = ledger["pending_leaves"].get(owner)
            if pending is None:
                raise ValueError("no pending leaf PR request is recorded for this attempt")
            if (pending.get("recovery") is None or pending.get("not_started")
                    or pending.get("open_stage") in {"prepared", "not_started"}):
                raise ValueError("--no-pr requires a sent PR request with its exact attempt recovery")
            recovery = pending["recovery"]
            state = WorklinkRunState.from_json(recovery["state"])
            [claim] = claim_records_from_comments([recovery["claim"]])
            if ((claim.issue_id, claim.attempt, state.issue_id, state.attempt)
                    != (issue_id, attempt, issue_id, attempt)):
                raise ValueError("pending publication claim differs from requested attempt")
            claims = ChainlinkClaims(chainlink_bin=binary, agent_id=claim.agent_id, runner=run, home_path=home)
            with _locked_tracker_claims(home):
                _require_incident_quiescent(home, issue_id, run, binary)
                if not same_ci_claim(latest_ci_claim(claims, issue_id), claim):
                    raise ValueError("pending PR request does not match the latest claim")
                retained = load_run_state(home, issue_id)
                expected = replace(state, phase="claiming", ci_deadline_at=None)
                # A claiming pointer cannot carry a shim PID; a session can.
                if retained is not None and (retained != expected or retained.opencode_session_id is not None):
                    raise ValueError("pending PR request has retained worker state; reconcile it before release")
                _verify_no_leaf_open(pending, runner=lambda argv, **_: run(argv))
                # Retire the derived state first: if anything below fails, the
                # pending open still fences, and a retry finds nothing to redo.
                retire_leaf_open_marker(home, issue_id, attempt)
                if retained is not None:
                    run_state_path(home, issue_id).unlink(missing_ok=True)
                discard_unopened_leaf_open(ledger, issue_id, attempt, pending)
                record = {
                    "issue_id": issue_id, "attempt": attempt, "pr_url": None, "no_pr": True,
                    "repository": pending["repository"], "head_repo": pending["head_repo"],
                    "head_ref": pending["head_ref"], "reason": reason,
                    "released_at": datetime.now(UTC).isoformat(),
                }
                init_logger(home / "logs/events.jsonl", session_id=f"worklink-release-{issue_id}")
                log_durable_event_sync("worklink_publication_released", **record)
                comment = run([
                    binary, "issue", "comment", str(issue_id),
                    f"WORKLINK_PUBLICATION_RELEASED {json.dumps(record, sort_keys=True)}",
                ])
                if comment.returncode != 0:
                    raise RuntimeError("Chainlink release comment failed")


def _stop(args: argparse.Namespace) -> int:
    home = (args.home or Path(os.environ.get("MIMIR_HOME") or Path.cwd())).resolve()
    result = stop_worklink(home, args.issue_id)
    if not result.stopped:
        print(f"worklink #{args.issue_id}: nothing stopped ({result.reason})")
        if result.claim_released or result.label_cleared:
            print(
                f"  stale run cleanup: state={'cleared' if result.state_cleared else 'unchanged'}, "
                f"claim={'released' if result.claim_released else 'unchanged'}, "
                f"in-progress label={'cleared' if result.label_cleared else 'unchanged'}"
            )
        return 0 if result.reason == "no live run" else 1
    print(
        f"worklink #{args.issue_id}: stopped; "
        f"state={'cleared' if result.state_cleared else 'unchanged'}, "
        f"claim={'released' if result.claim_released else 'unchanged'}, "
        f"in-progress label={'cleared' if result.label_cleared else 'unchanged'}"
    )
    return 0


def _archive_factory_run(args: argparse.Namespace) -> int:
    home = (args.home or Path(os.environ.get("MIMIR_HOME") or Path.cwd())).resolve()
    from mimir.event_logger import init_logger

    init_logger(
        home / "logs" / "events.jsonl",
        session_id=f"worklink-archive-factory-{args.issue_id}",
    )
    archived = archive_worklink_factory_records(
        home,
        args.issue_id,
        event_logger=log_durable_event_sync,
    )
    if not archived:
        print(f"worklink:epic #{args.issue_id}: no retained factory record")
        return 1
    print(f"worklink:epic #{args.issue_id}: archived {len(archived)} factory record(s)")
    return 0


def _reconcile_admission(args: argparse.Namespace) -> int:
    """Replay a retained leaf admission, re-observing a claim whose reply proved nothing."""
    from mimir.event_logger import init_logger
    from .worklink import autonomy
    from .worklink.factory_state import factory_issue_resource_lock

    home = (args.home or Path(os.environ.get("MIMIR_HOME") or Path.cwd())).resolve()
    if args.issue_id < 1:
        print("reconcile-admission refused: positive issue id required", file=sys.stderr)
        return 1
    try:
        init_logger(home / "logs/events.jsonl", session_id=f"worklink-admission-{args.issue_id}")
        with factory_issue_resource_lock(home, args.issue_id) as acquired:
            if not acquired:
                raise ValueError("issue resource lock unavailable (a controller holds this issue)")
            outcome = autonomy.reconcile_ordinary_admission(
                home, autonomy.make_claims(home), args.issue_id, reobserve=True,
            )
    except (OSError, RuntimeError, ValueError, KeyError, TypeError) as exc:
        print(f"worklink #{args.issue_id}: admission reconcile refused: {exc}", file=sys.stderr)
        return 1
    print(f"worklink #{args.issue_id}: " + {
        None: "no retained admission",
        "settled": "admission settled; the leaf can be dispatched again",
        "worker": f"worker handoff published; recover it with `mimir worklink run {args.issue_id} --reattach`",
    }[outcome])
    return 0


def _clear_leaf_state(args: argparse.Namespace) -> int:
    from mimir.event_logger import init_logger

    home = (args.home or Path(os.environ.get("MIMIR_HOME") or Path.cwd())).resolve()
    init_logger(home / "logs/events.jsonl", session_id=f"worklink-clear-leaf-{args.issue_id}")
    try:
        clear_worklink_leaf_state(home, args.issue_id, worker_id=args.worker_id,
                                 event_logger=log_durable_event_sync)
    except (RuntimeError, OSError, ValueError) as exc:
        print(f"worklink #{args.issue_id}: leaf state clear refused: {exc}", file=sys.stderr)
        return 1
    print(f"worklink #{args.issue_id}: leaf state cleared (claims and labels unchanged)")
    return 0


def _format_elapsed(seconds: float) -> str:
    total = max(0, int(seconds))
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours:d}:{minutes:02d}:{secs:02d}"


def _run_epic(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """Handle the run-epic command for worklink:epic issues via feature-factory."""
    home = (args.home or Path(os.environ.get("MIMIR_HOME") or Path.cwd())).resolve()
    try:
        repo = _resolve_worklink_repo(args.repo)
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    os.environ["MIMIR_HOME"] = str(home)
    try:
        from mimir.event_logger import init_logger

        init_logger(
            home / "logs" / "events.jsonl",
            session_id=f"worklink-epic-{args.issue_id}",
        )
    except Exception:
        pass
    expected_values = (
        args.expected_signature, args.expected_occurrence, args.expected_run_id,
        args.expected_attempt, args.expected_session,
    )
    if any(value is not None for value in expected_values) and not all(
        value is not None for value in expected_values
    ):
        parser.error("run-epic expected recovery options must be supplied together")
    expected_recovery = (
        FactoryRecoveryIdentity(
            signature=args.expected_signature,
            occurrence_id=args.expected_occurrence,
            run_id=args.expected_run_id,
            attempt=args.expected_attempt,
            session=args.expected_session,
        )
        if all(value is not None for value in expected_values)
        else None
    )
    try:
        epic_kwargs = dict(
            home=home,
            repo=repo,
            issue_id=args.issue_id,
            autonomous=args.autonomous,
        )
        if expected_recovery is not None:
            epic_kwargs["expected_recovery"] = expected_recovery
        result = run_worklink_epic(**epic_kwargs)
    except LeafValidationError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except WorklinkError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    except BaseException as exc:
        from .worklink.factory_state import load_factory_records_for_issue
        from .worklink.orchestrator import (
            _exception_incident_handled,
            _record_run_failure,
        )

        records = load_factory_records_for_issue(home, args.issue_id)
        retained = records[0] if records else None
        if not _exception_incident_handled(exc):
            try:
                _record_run_failure(
                    home=home,
                    issue_id=args.issue_id,
                    attempt=retained.attempt if retained is not None else None,
                    error=exc,
                    exit_status=130 if isinstance(exc, (KeyboardInterrupt, asyncio.CancelledError)) else 1,
                    autonomous=args.autonomous,
                    preserved_ref=retained.branch if retained is not None else None,
                    run_id=retained.run_id if retained is not None else None,
                    work_path=retained.sandbox if retained is not None else None,
                    transcript_path=retained.transcript if retained is not None else None,
                )
            except OSError:
                pass
        raise

    print(
        f"worklink:epic #{result.issue_id} attempt {result.attempt}: {result.status}"
        + (" review-ready" if result.review_ready else "")
        + (f" PR {result.pr_url}" if result.pr_url else "")
        + (f" — {result.reason}" if result.reason else "")
    )
    if result.evidence_path:
        print(f"evidence: {result.evidence_path}")
    return 0 if result.status in {"completed", "review_ready", "blocked"} else 1


def _resolve_worklink_repo(explicit: Path | None) -> Path:
    if explicit is not None:
        return explicit.resolve()
    configured = os.environ.get("WORKLINK_REPO") or os.environ.get("MIMIR_WORKLINK_REPO")
    if not configured:
        raise RuntimeError(
            "WORKLINK_REPO is required; provision a dedicated Worklink base repository or pass --repo"
        )
    return Path(configured).resolve()


def configure_opencode_bootstrap(
    sub: argparse._SubParsersAction[argparse.ArgumentParser],
) -> argparse.ArgumentParser:
    parser = sub.add_parser(
        "opencode-bootstrap",
        help="Report daemon setup instructions (compatibility command).",
    )
    parser.add_argument(
        "--home", type=Path, default=None,
        help="Legacy argument, accepted for compatibility; daemon state is service-owned.",
    )
    return parser


def dispatch_opencode_bootstrap(args: argparse.Namespace) -> int:
    print("OpenCode configuration is generated privately by the Worklink daemon service. "
          "Start your selected Cultivate container, then run docker compose exec --user mimir "
          "<service> codex login --device-auth; the controller automatically seeds and reconciles the daemon login.")
    return 0


def dispatch_worklink(args: argparse.Namespace) -> int:
    parser = argparse.ArgumentParser(prog="mimir worklink")
    raise SystemExit(dispatch(args, parser))
