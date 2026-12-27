"""Register Cultivate contributions when the provider is selected."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import shlex
import stat
import subprocess
from dataclasses import asdict
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from langchain.tools import ToolRuntime
from langchain_core.tools import ToolException, tool
from pydantic import BaseModel, ConfigDict, Field, model_validator
from mimir.models import AuthContext
from .policy import RetainedFactoryScope

log = logging.getLogger(__name__)

if TYPE_CHECKING:
    from mimir.budget import FireDecision
    from mimir.plugins.registry import PolicyRegistrar
    from mimir.pollers import GithubPRReviewBinding


class PRRemediationDecision(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    candidate_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    decision: Literal["code_change", "attach_only", "no_job"]
    requested_changes: str | None = None
    reason: Literal["no_change", "clarification", "unrelated_ci", "insufficient_evidence", "green_rerun"] | None = None

    @model_validator(mode="after")
    def _check_decision(self) -> PRRemediationDecision:
        if self.decision == "code_change":
            text = self.requested_changes
            if (not text or not text.strip() or "\x00" in text
                    or len(text.encode("utf-8")) > 8192 or self.reason is not None):
                raise ValueError("code_change requires up to 8192 bytes of requested_changes and no reason")
        elif (self.requested_changes is not None
                or (self.decision == "no_job" and self.reason is None)
                or (self.decision == "attach_only" and self.reason is not None)):
            raise ValueError("only no_job accepts a reason; neither disposition accepts requested_changes")
        return self


class _WorklinkRunArgs(BaseModel):
    model_config = ConfigDict(extra="forbid", arbitrary_types_allowed=True)

    issue_id: int | None = None
    backend: str | None = None
    pr_remediation: PRRemediationDecision | None = None
    runtime: ToolRuntime[AuthContext] = None


_NO_LIVE_PR_REMEDIATION_OWNER = (
    'no Worklink remediation job owns this PR; settle this candidate with decision "code_change" to start one'
)

# Admission can also return a prior disposition from the ledger. Attest only
# successful settlements, never arbitrary admission output or model input.
_PR_REMEDIATION_RECEIPT_OUTCOMES = frozenset({"queued", "attached", "no_job", "consumed"})

# PRRemediationDeferred and _StaleRemediationSource accept arbitrary text.
# Only these fixed diagnostics from PR evidence and admission can be attested.
_CONTENT_FREE_PR_REMEDIATION_REASONS = frozenset({
    _NO_LIVE_PR_REMEDIATION_OWNER,
    "CI could not be reverified as unrelated",
    "PR remediation requires current change feedback and verified ownership",
    "base update no longer required",
    "current CI checks, workflow runs or jobs could not be verified",
    "current PR trust could not be verified",
    "current base drift could not be verified",
    "current handoff could not be verified",
    "establish an unrelated failure with repo_diff on the reviewed head",
    "establish current CI relevance with repo_diff on the reviewed head",
    "exact PR review refused; fresh feedback or collaborator handoff required",
    "feedback author trust could not be verified",
    "incomplete PR review evidence",
    "incomplete PR review identity",
    "incomplete PR review version",
    "invalid PR review evidence",
    "mergeability changed during triage",
    "mergeability repair is no longer eligible",
    "mergeability unavailable",
    "newest blocking review has no verified commit",
    "no conclusive failing or green CI replacement on the reviewed head",
    "no current, trusted request for changes on this head",
    "no eligible base drift",
    "no verified failing job on the reviewed head",
    "no verified relevant CI failure and edit scope on the reviewed head",
    "report or ask for clarification without settling unverified CI",
    "report the evidence limitation and leave remediation pending",
    "reviewer trust unavailable",
    "the CI relevance or scope authorization changed",
    "the PR base tip kept moving during verification",
    "the PR remediation offer is no longer current",
    "the PR target changed while observing its base",
    "the PR's merge-queue state could not be verified",
    "the bound feedback version is unavailable",
    "the branch update requirement could not be verified",
    "the candidate does not bind a CI failure",
    "the current PR base could not be verified",
    "the current PR base tip could not be verified",
    "the current PR could not be verified",
    "the deferred changes-requested review is no longer current",
    "the live PR base is not a verified descendant of the offered base",
    "the live PR diff base could not be verified",
    "the live PR diff could not be verified",
    "the original feedback or its author is no longer eligible",
    "the original feedback version could not be verified",
    "the original review base could not be verified",
    "the previously failing CI generation has no verified successor",
    "the published CI diff could not be reverified",
    "the published diff changed since the newest blocking review",
    "the reviewed PR diff could not be verified",
    "the reviewed head no longer conflicts",
    "the scoped CI evidence changed during capture",
    "the scoped CI has passed",
    "the scoped failing check generation changed",
    "the scoped feedback generation changed",
})


def _pr_remediation_refusal(message: str) -> ToolException:
    """Attest an explicitly selected framework-authored refusal."""
    from mimir.access_control import publish_protected_result

    publish_protected_result((), content_free_error=message)
    return ToolException(message)


def _pr_remediation_reason_error(disposition: str, reason: str) -> ToolException:
    message = f"worklink_run {disposition}: {reason}"
    if reason in _CONTENT_FREE_PR_REMEDIATION_REASONS:
        return _pr_remediation_refusal(message)
    return ToolException(message)


def _submit_pr_remediation(
    home: Path, context: AuthContext, decision: PRRemediationDecision, *, allow_new_arm: bool,
) -> str | GithubPRReviewBinding:
    from mimir.access_control import _canonical_repo_binding_resolution, publish_protected_result

    from .forge import (
        ForgeError, PRRemediationDeferred, _StaleRemediationSource, _remediation_proof,
        prepare_pr_remediation_delivery,
    )
    from .policy import pr_remediation_dispatch_state
    from .repository import GitDiff, GitRefusal, ProjectTestRefusal, RepoGitTools, hold_pr_checkout_lease
    from .worklink.pr_ownership import PRControlError, admit_or_attach

    state = None
    try:
        state = pr_remediation_dispatch_state(context, decision.candidate_id, home)
        if state is None:
            raise _pr_remediation_refusal("worklink_run refused: no authorized current-turn PR candidate for the target")
        binding, scope = state.dispatch_binding, state.action_scope
        assert binding is not None and binding.delivery_id is not None and binding.expires_at is not None
        target = (scope.canonical_root, scope.canonical_origin)
        if _canonical_repo_binding_resolution(state.repo).binding != target:
            raise _pr_remediation_refusal("worklink_run refused: configured repository identity changed")

        def evaluate_ci(operation, evidence):
            lease = _remediation_proof(
                state.checkout_lease, "establish current CI relevance with repo_diff on the reviewed head",
            )
            try:
                with hold_pr_checkout_lease(lease):
                    return RepoGitTools(state, auth_context=context).execute(operation, remediation_ci=evidence)
            except (GitRefusal, OSError) as exc:
                raise PRRemediationDeferred("the published CI diff could not be reverified") from exc

        def revalidate_ci(limit, evidence) -> None:
            evaluate_ci(GitDiff(
                "base", limit.requested_edit_paths, limit.failing_test, limit.imported_modules, limit.inputs,
            ), evidence)
            if state.ci_remediation_limit != limit:
                raise PRRemediationDeferred("the CI relevance or scope authorization changed")

        def revalidate_unrelated_ci(evidence) -> None:
            test, modules, inputs, paths = _remediation_proof(
                state.ci_unrelated_probe, "establish an unrelated failure with repo_diff on the reviewed head",
            )
            result = evaluate_ci(GitDiff("base", paths, test, modules, inputs), evidence)
            if result.code != "ci_failure_unrelated":
                raise PRRemediationDeferred("CI could not be reverified as unrelated")

        order, base_oid, proven_receipts = prepare_pr_remediation_delivery(
            context, state, requested_changes=decision.requested_changes,
            code_change=decision.decision == "code_change", actionable=decision.decision != "no_job",
            reason=decision.reason, revalidate_ci=revalidate_ci, revalidate_unrelated_ci=revalidate_unrelated_ci,
        )
        # Preserve the middleware SPAWN veto and recheck the live turn at the
        # last effect boundary after the provider and lease reads.
        if pr_remediation_dispatch_state(context, decision.candidate_id, home) is not state:
            raise _pr_remediation_refusal("worklink_run refused: PR dispatch authority is no longer live")
        if _canonical_repo_binding_resolution(state.repo).binding != target:
            raise _pr_remediation_refusal("worklink_run refused: configured repository identity changed")
        submission = hashlib.sha256(json.dumps(
            (scope.scope_id, binding.actor, decision.decision, decision.requested_changes, decision.reason),
        ).encode()).hexdigest()
        attachment = None
        if decision.decision == "attach_only":
            attachment = dict(
                head_oid=scope.observed_head_sha, source_type=binding.event_type,
                base_ref=binding.base_ref, base_oid=base_oid, actor=binding.actor,
                provider_id=binding.feedback_id, source_version=binding.feedback_version or binding.derived_version,
                source_url=binding.feedback_url,
            )
            if binding.handoff is not None:
                attachment["handoff"] = dict(
                    kind=binding.handoff.kind, provider_id=binding.handoff.provider_event_id,
                    version=binding.handoff.version_digest,
                )
        status = admit_or_attach(
            home, state.repo, state.pr_number, head_repo=scope.head_repo, head_ref=scope.destination_ref,
            delivery_id=binding.delivery_id, expires=binding.expires_at,
            order=asdict(order) if order else {}, mode=decision.decision, submission=submission,
            attachment=attachment, reason=decision.reason, allow_new_arm=allow_new_arm,
            proven_receipts=proven_receipts,
        )
    except (ForgeError, GitRefusal, OSError, PRControlError, ProjectTestRefusal, ValueError) as exc:
        if state is not None:
            object.__setattr__(state, "ci_remediation_limit", None)
            object.__setattr__(state, "ci_unrelated_probe", None)
        if isinstance(exc, (PRRemediationDeferred, _StaleRemediationSource)):
            disposition = "deferred" if isinstance(exc, PRRemediationDeferred) else "refused"
            raise _pr_remediation_reason_error(disposition, str(exc)) from exc
        raise _pr_remediation_refusal(
            "worklink_run deferred: PR admission evidence or protected state could not be verified",
        ) from exc
    if status == "no_live_owner":
        raise _pr_remediation_reason_error("deferred", _NO_LIVE_PR_REMEDIATION_OWNER)
    if status == "deferred":
        raise _pr_remediation_refusal(
            "worklink_run deferred: no eligible owner or an existing producer is still binding this PR",
        )
    if status == "pressure_check":
        return binding
    receipt = f"worklink_run PR {scope.canonical_repo}#{scope.pr_number} at {scope.observed_head_sha}: {status}"
    if status in _PR_REMEDIATION_RECEIPT_OUTCOMES:
        publish_protected_result((), pr_remediation_receipt=receipt)
    return receipt


async def _worklink_pressure_refusal(tool_name: str) -> FireDecision | None:
    from mimir._context import get_current_turn
    from mimir.tools import registry as core_tools

    turn = get_current_turn()
    if turn is None or turn.autonomous_priority is None:
        return None
    arbiter = core_tools._STATE.get("arbiter")
    if arbiter is None:
        return None
    try:
        decision = await asyncio.to_thread(
            arbiter.should_fire, priority=turn.autonomous_priority,
            event_loop=asyncio.get_running_loop(),
        )
    except Exception as exc:
        log.warning("%s arbiter check failed: %s", tool_name, exc)
        return None
    if decision is not None and not decision.fire:
        return decision
    return None


@tool("worklink_run", args_schema=_WorklinkRunArgs)
async def worklink_run(
    issue_id: int | None = None, backend: str | None = None,
    pr_remediation: PRRemediationDecision | None = None, runtime: ToolRuntime[AuthContext] = None,
) -> str:
    """Dispatch a ready Chainlink leaf, or settle a server-bound PR triage candidate."""
    from mimir.tools import registry as core_tools
    from .worklink.autonomy import check_concurrency, worklink_repo
    from .worklink.orchestrator import run_worklink

    home_value = os.environ.get("MIMIR_HOME")
    if not home_value:
        message = "worklink_run failed: MIMIR_HOME not set"
        if pr_remediation is not None:
            raise _pr_remediation_refusal(message)
        raise ToolException(message)
    home = Path(home_value)
    if pr_remediation is not None:
        from .forge import defer_remediation_pressure
        from .worklink.pr_ownership import PRControlError

        if issue_id is not None or backend is not None:
            raise _pr_remediation_refusal("worklink_run refused: PR triage cannot select an issue or backend")
        context = getattr(runtime, "context", None)
        result = await asyncio.to_thread(
            _submit_pr_remediation, home, context, pr_remediation,
            allow_new_arm=core_tools._STATE.get("arbiter") is None,
        )
        if isinstance(result, str):
            return result
        pressure = await _worklink_pressure_refusal("worklink_run")
        if pressure is not None:
            try:
                deferred = await asyncio.to_thread(defer_remediation_pressure, result, pressure.priority)
            except (OSError, PRControlError, ValueError, TypeError, KeyError) as exc:
                raise _pr_remediation_refusal(
                    "worklink_run deferred: could not record the resource pressure deferral",
                ) from exc
            if not deferred:
                raise _pr_remediation_reason_error("refused", "the PR remediation offer is no longer current")
            raise _pr_remediation_refusal(
                f"worklink_run shed: resource pressure {pressure.severity.name} (priority={pressure.priority})",
            )
        result = await asyncio.to_thread(_submit_pr_remediation, home, context, pr_remediation, allow_new_arm=True)
        assert isinstance(result, str)
        return result
    if issue_id is None:
        raise ToolException("worklink_run requires either issue_id or pr_remediation")
    try:
        repo = Path(worklink_repo())
    except Exception as exc:
        raise ToolException(f"worklink_run failed: {exc}") from exc
    pressure = await _worklink_pressure_refusal("worklink_run")
    if pressure is not None:
        raise ToolException(
            f"worklink_run shed: resource pressure {pressure.severity.name} "
            f"(priority={pressure.priority}) — {pressure.reason}. "
            "Try again later, or ask the operator to run `mimir worklink run`."
        )
    try:
        concurrency = check_concurrency(home)
    except Exception as exc:
        raise ToolException(f"worklink_run failed: concurrency check error: {exc}") from exc
    if not concurrency.allowed:
        raise ToolException(f"worklink_run skipped: {concurrency.reason} — try again when a slot frees.")
    try:
        result = await asyncio.to_thread(
            run_worklink, home=home, repo=repo, issue_id=int(issue_id),
            backend=backend, autonomous=True,
        )
    except Exception as exc:
        raise ToolException(f"worklink_run failed: {exc}") from exc
    parts = [f"worklink_run #{result.issue_id}: {result.status}"]
    if result.attempt is not None:
        parts.append(f"attempt={result.attempt}")
    if result.review_ready:
        parts.append("review-ready")
    if result.pr_url:
        parts.append(f"PR {result.pr_url}")
    if result.evidence_path:
        parts.append(f"evidence={result.evidence_path}")
    if result.reason:
        parts.append(f"reason={result.reason}")
    content = " ".join(parts)
    if result.status in {"blocked", "failed"}:
        raise ToolException(content)
    return content


worklink_run.handle_tool_error = True
worklink_run.handle_validation_error = "worklink_run refused: invalid issue/backend or PR triage arguments"


@tool
async def worklink_resume(runtime: ToolRuntime[AuthContext] = None) -> str:
    """Resume only the server-bound retained factory incident for this turn."""
    from .worklink.autonomy import factory_max_concurrent, make_claims, worklink_repo
    from .worklink.claims import WORKLINK_EPIC_LABEL
    from .worklink.detached_dispatch import FactoryRecoveryIdentity, launch_detached_worklink
    from .worklink.dispatch_failures import current_failure_record, dispatch_failure_state_dir
    from .worklink.factory_state import (
        factory_process_is_alive, factory_process_is_verified_dead, load_factory_records_for_issue,
    )

    context = getattr(runtime, "context", None)
    scope = getattr(context, "retained_factory_scope", None)
    if not isinstance(scope, RetainedFactoryScope):
        reason = getattr(context, "retained_factory_scope_refusal", None)
        return ("worklink_resume refused: "
                f"{reason or 'this turn has no exact retained factory incident'}; "
                "leaf incidents must be diagnosed and reported to the operator")
    home_value = os.environ.get("MIMIR_HOME", "").strip()
    if not home_value:
        return "worklink_resume refused: MIMIR_HOME not set"
    home = Path(home_value)
    try:
        repo = Path(worklink_repo())
    except Exception as exc:
        return f"worklink_resume refused: {exc}"
    pressure = await _worklink_pressure_refusal("worklink_resume")
    if pressure is not None:
        return (
            f"worklink_resume shed: resource pressure {pressure.severity.name} "
            f"(priority={pressure.priority}): {pressure.reason}"
        )
    try:
        incident = current_failure_record(dispatch_failure_state_dir(home), scope.issue_id)
        records = load_factory_records_for_issue(home, scope.issue_id)
        if incident is None or (incident["signature"] != scope.signature
                                or incident["occurrence_id"] != scope.occurrence_id):
            return "worklink_resume refused: incident occurrence is not current"
        if len(records) != 1:
            return ("worklink_resume refused: retained factory record is missing" if not records
                    else "worklink_resume refused: retained factory record is ambiguous")
        record = records[0]
        if (record.run_id != scope.run_id or record.attempt != scope.attempt
                or record.session != scope.session or record.repository != scope.repository
                or record.branch != scope.branch or record.sandbox != scope.sandbox
                or incident.get("run_id") != scope.run_id
                or incident.get("attempt") != scope.attempt
                or incident.get("work_path") != scope.sandbox):
            return "worklink_resume refused: retained factory target was replaced"
        if record.status is None or record.status.status != "needs-human":
            return "worklink_resume refused: retained factory run is not needs-human"
        if factory_process_is_alive(record):
            return "worklink_resume refused: retained factory process is alive"
        if not factory_process_is_verified_dead(record):
            return "worklink_resume refused: retained factory process death cannot be verified"
        claims = make_claims(home)
        active_ids = claims._active_worklink_lock_ids_for_scope(label=WORKLINK_EPIC_LABEL)
        if scope.issue_id in active_ids:
            return "worklink_resume refused: another run for this issue is live"
        cap = factory_max_concurrent()
        if len(active_ids) >= cap:
            return f"worklink_resume refused: factory concurrency cap reached ({len(active_ids)}/{cap})"
    except Exception as exc:
        return f"worklink_resume refused: recovery preflight failed: {exc}"
    state_dir = dispatch_failure_state_dir(home)
    try:
        launched = launch_detached_worklink(
            command="run-epic", issue_id=scope.issue_id, home=home, repo=repo,
            state_dir=state_dir,
            run_bin=shlex.split(os.environ.get("WORKLINK_RUN_BIN") or "mimir"),
            recovery=FactoryRecoveryIdentity(
                signature=scope.signature, occurrence_id=scope.occurrence_id,
                run_id=scope.run_id, attempt=scope.attempt, session=scope.session,
            ),
            env_overrides={"STATE_DIR": str(state_dir)},
        )
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        return f"worklink_resume failed: detached recovery dispatch failed: {exc}"
    return (
        f"worklink_resume: recovery dispatched run_id={scope.run_id} "
        f"retained_attempt={scope.attempt} pid={launched.pid} log={launched.log_path}. "
        "The child may still refuse under the claim; only a successful child claim "
        "consumes a new Chainlink claim attempt."
    )


async def _repository_binding_alerts(log_event: object) -> None:
    from .repository import repo_binding_startup_alerts

    for alert in await asyncio.to_thread(repo_binding_startup_alerts):
        await log_event("github_repo_binding_attention_required", **alert)


def _retained_checkout_operation(
    operation: str, file_path: str, absolute: Path, scope: object, **arguments: object,
) -> dict[str, object]:
    from mimir.readonly_backend import _replace_shrink_error, _write_failure_error
    from .worklink.retained_scope import retained_factory_effect_lease
    from .worklink.worker_client import WorkerClient, factory_checkout_for_path

    home_value = os.environ.get("MIMIR_HOME", "").strip()
    binding = factory_checkout_for_path(Path(scope.sandbox))
    if not home_value or binding is None:
        return {"error": "retained factory checkout binding is unavailable"}
    checkout, issue_id, attempt = binding
    with retained_factory_effect_lease(Path(home_value), scope) as lease:
        if lease.scope is None:
            return {"error": lease.refusal_reason or "retained factory lease refused"}
        relative = absolute.relative_to(checkout).as_posix()
        if operation == "replace_file":
            allow_shrink = arguments.pop("allow_shrink", False)
            try:
                metadata = absolute.stat(follow_symlinks=False)
                if not stat.S_ISREG(metadata.st_mode):
                    return {"error": f"File '{file_path}' is not a regular file."}
                content = arguments["content"]
                if not isinstance(content, str):
                    return {"error": "factory replace content is invalid"}
                new_bytes = len(content.encode("utf-8"))
            except FileNotFoundError:
                return {"error": "file does not exist"}
            except (OSError, UnicodeEncodeError) as exc:
                return {"error": _write_failure_error(file_path, str(exc))}
            shrink_error = _replace_shrink_error(metadata.st_size, new_bytes, allow_shrink)
            if shrink_error:
                return {"error": shrink_error}
        client = WorkerClient.for_factory_checkout(
            checkout, issue_id=issue_id, attempt=attempt,
        )
        return client.factory_file_operation(
            operation, relative, run_id=scope.run_id, **arguments,
        )


class CultivateProvider:
    def startup_preflight(self, bundle: object) -> None:
        """Pre-ingress: refuse before any producer if PR write retirement is inconsistent."""
        from .pr_write_retirement import startup_check

        home = getattr(getattr(bundle, "config", None), "home", None) or os.environ.get("MIMIR_HOME", "").strip()
        if home:
            startup_check(Path(home))

    def register(self, registrar: PolicyRegistrar) -> None:
        from .policy import (
            CultivateState, register_action_protocol, register_tools, validate_scoped_pr_action,
        )
        from .forge import (
            github_identity_is_degraded, github_identity_recovery_pending,
            initialize_github_forge_identity, set_forge_client,
            set_github_identity_degraded_callback,
        )
        from .worklink.continuation import maybe_create_worklink_budget_continuation
        from .worklink.dispatch_failures import is_dispatch_failure_intervention

        registrar.register_state_slot(CultivateState)
        register_action_protocol(
            registrar, validate_scoped_pr_action, checkout_tool="repo_checkout",
        )
        register_tools(registrar)
        for trigger in ("scheduled_tick", "upgrade"):
            registrar.add_service_capability(trigger, "scratch_exec")
        from .scratch import cleanup_scratch

        registrar.register_turn_hook("turn_cleanup", cleanup_scratch)
        from .prompts import register_prompt_provider

        register_prompt_provider(registrar)
        from .worklink.retained_scope import retained_factory_effect_lease
        from .repository import retained_factory_subprocess_runner

        registrar.register_retained_effect_lease(
            retained_factory_effect_lease, retained_factory_subprocess_runner,
        )
        from .github_trust import probe_github_token

        registrar.register_credential_probe(
            "GITHUB_TOKEN", "A", ("GITHUB_TOKEN",),
            "GitHub PAT (Cultivate identity and git push)", probe_github_token,
        )
        registrar.register_retained_checkout_operation(_retained_checkout_operation)
        registrar.register_turn_hook("tool_readiness", lambda: not github_identity_is_degraded())
        from .repository import checkout_scoped_pr, cleanup_deferred_pr_checkouts

        registrar.register_turn_hook("pr_checkout", checkout_scoped_pr)
        registrar.register_turn_hook("pr_checkout_cleanup", cleanup_deferred_pr_checkouts)
        registrar.register_server_hook(
            "github_identity_callback",
            lambda callback: set_github_identity_degraded_callback(
                callback, notify_current=callback is not None,
            ),
        )
        registrar.register_server_hook("github_identity_initialize", initialize_github_forge_identity)
        registrar.register_server_hook("github_identity_recovery_pending", github_identity_recovery_pending)
        registrar.register_server_hook("forge_client_clear", lambda: set_forge_client(None))
        from .repository import recover_repo_test_job

        registrar.register_server_hook("repo_test_job_recovery", recover_repo_test_job)
        registrar.register_turn_hook("failure_intervention", is_dispatch_failure_intervention)
        registrar.register_turn_hook("budget_continuation", maybe_create_worklink_budget_continuation)
        from .feedback import feedback_extension

        registrar.register_turn_hook("feedback", feedback_extension)
        from . import server

        registrar.register_server_hook("capture_source", server.capture_controller_source_commit)
        registrar.register_server_hook("health", server.executor_health)
        registrar.register_server_hook("process_identity", server.process_identity)
        registrar.register_server_hook("repository_alerts", _repository_binding_alerts)
        registrar.register_server_hook("channel_drained", server.channel_drained)
        registrar.register_server_hook("configure_jobs", server.configure_worklink)
        registrar.register_server_hook("reconcile_startup", server.reconcile_startup)
        registrar.register_server_hook("validate_config", server.validate_worklink)
        registrar.register_server_hook("shutdown_claims", server.release_claims)
        from .scheduler import worklink_poller_hooks

        registrar.register_poller_hook("worklink", worklink_poller_hooks)
        from .tracker.attest import tracker_poller_hooks

        registrar.register_poller_hook("tracker", tracker_poller_hooks)
        from mimir.plugins.core import PollerProperties

        registrar.register_poller_properties(
            "poller:github-activity", PollerProperties(github_activity=True),
        )
        registrar.register_poller_properties(
            "poller:github-ci-watch", PollerProperties(github_ci_watch=True),
        )
        registrar.register_poller_properties(
            "poller:tracker-poller", PollerProperties(tracker_issues=True),
        )
        registrar.register_poller_properties(
            "poller:worklink-ready-queue", PollerProperties(worklink_retained_checkout=True),
        )
        from . import commands

        registrar.register_cli_command("worklink", commands.add_argparse, commands.dispatch_worklink)
        from . import setup

        registrar.register_cli_command("cultivate", setup.add_argparse, setup.dispatch, operator=True)
        registrar.register_cli_command(
            "opencode-bootstrap",
            commands.configure_opencode_bootstrap,
            commands.dispatch_opencode_bootstrap,
        )
        from .board import worklink_evidence
        from .web import register_web

        registrar.register_server_hook("chainlink_board", worklink_evidence)
        register_web(registrar)

    def host_membership_projection(self) -> dict[str, tuple[str, ...]]:
        from .policy import host_membership_projection

        return host_membership_projection()


provider = CultivateProvider()
