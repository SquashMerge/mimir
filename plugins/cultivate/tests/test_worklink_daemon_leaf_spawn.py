"""Production consumers against the synthetic pinned daemon, without provider login."""
from __future__ import annotations

import json
import asyncio
from dataclasses import replace
from types import SimpleNamespace

import pytest

from mimir_cultivate.worklink.backends.base import LaunchHandle, SessionError, SessionRequest, WorkOrder
from mimir_cultivate.worklink.backends.opencode import OpenCodeBackend
from mimir_cultivate.worklink.compute import ComputeResult, OpenCodeDaemonComputeBackend
from mimir_cultivate.worklink.daemon_client import OpenCodeDaemonClient
from mimir_cultivate.worklink.daemon_sessions import SESSION_ADMISSION_GRACE_MS, SessionController
from tests.worklink_daemon_fixtures import FakeOpenCodeDaemon, SyntheticFault, cleanup_clock, effective_permission


class SessionBoundary:
    """Replace only the native executor transport; retain controller and HTTP."""

    def __init__(self, daemon, client, checkout):
        self.daemon, self.client, self.checkout_path = daemon, client, checkout
        self.controller = None
        self.error = None
        self.text = "done"
        self.finish = True
        self.issue_id = 2125

    async def session_create(self, request, *, timeout_s, pass_env=None, git_settings=()):
        self.controller = await SessionController.create(
            self.client, self.checkout_path / "controller.json", request=request,
            issue_id=self.issue_id, attempt=1, generation="generation", checkout=self.checkout_path,
            environment={"PATH": "/usr/bin:/bin", **(pass_env or {})}, timeout_s=timeout_s)
        sid = self.controller.record.opencode_session_id
        return LaunchHandle("opencode_daemon", sid, opencode_session_id=sid, launch_generation="generation")

    async def session_observe(self, handle, *, stdout_limit=64 * 1024 * 1024):
        if self.finish:
            self.daemon.sessions[handle.identifier].messages.append({
                "id": "msg_output", "type": "assistant", "time": {"created": 2}, "agent": "build",
                "model": {"providerID": "openai", "id": "gpt-test"},
                "content": [{"type": "text", "text": self.text}]})
            self.daemon.finish(handle.identifier, outcome="failed" if self.error else "succeeded", error=self.error)
            self.finish = False
        return await self.controller.observe(stdout_limit=stdout_limit)

    async def session_cancel(self, handle):
        if not await self.controller.cancel():
            raise RuntimeError("unverified cancellation")

    async def session_release(self, handle):
        await self.controller.release()


async def leaf(tmp_path, daemon, client, *, text="done", error=None):
    order = WorkOrder(2125, tmp_path, "build", "rules first", 30,
                      {"MIMIR_MODEL_SPEC": "codex-plus:gpt-test#high"}, tmp_path / "transcripts")
    backend = OpenCodeBackend(bash_allowlist=("git *", "uv *"))
    spec = backend.work_spec(order, attempt=1, repo_url="repo", base_ref="main",
                             branch="issue/2125-a1", test_command="uv run pytest")
    boundary = SessionBoundary(daemon, client, tmp_path)
    boundary.text, boundary.error = text, error
    compute = OpenCodeDaemonComputeBackend(client=boundary)
    handle = await compute.launch(spec)
    result = await compute.wait(handle, 30)
    raw = await backend.interpret(order, result)
    await compute.cancel(handle)
    await compute.cleanup(handle)
    return spec, result, raw


async def test_leaf_production_create_prompt_model_and_permissions(tmp_path, monkeypatch):
    from mimir_cultivate.worklink import daemon_sessions

    monkeypatch.setenv("PLAYWRIGHT_BROWSERS_PATH", "/var/cache/mimir-playwright")
    monkeypatch.setattr(daemon_sessions, "time", SimpleNamespace(time=lambda: 1000))
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        spec, result, raw = await leaf(tmp_path, daemon, client)
        create = next(body for method, route, _, body in daemon.requests if method == "POST" and route == "/api/session")
        assert create == {
            "location": {"directory": str(tmp_path)},
            "model": {"providerID": "openai", "id": "gpt-test", "variant": "high"},
            "permissions": [
                {"action": "external_directory", "resource": "*", "effect": "deny"},
                {"action": "question", "resource": "*", "effect": "deny"},
                {"action": "shell", "resource": "*", "effect": "deny"},
                {"action": "shell", "resource": "git *", "effect": "allow"},
                {"action": "shell", "resource": "uv *", "effect": "allow"}],
        }
        prompt = next(body for _, route, _, body in daemon.requests if route.endswith("/prompt"))
        assert prompt == {
            "text": "Session deadline: 1970-01-01T00:17:10.000+00:00 "
                    "(30 seconds remaining at this update).\n\n" + spec.session_request.text,
            "resume": True,
        }
        assert prompt["text"].endswith("rules first\n\nbuild")
        listed_patterns = [
            line.removeprefix("- `").removesuffix("`")
            for line in prompt["text"].splitlines() if line.startswith("- `")
        ]
        assert listed_patterns == [
            rule["resource"] for rule in create["permissions"]
            if rule["action"] == "shell" and rule["effect"] == "allow"
        ]
        assert spec.local_argv is None
        assert spec.env == {"PLAYWRIGHT_BROWSERS_PATH": "/var/cache/mimir-playwright"}
        assert spec.backend_config["test_env"] == spec.env
        assert spec.backend_config["pass_env"] == ("PLAYWRIGHT_BROWSERS_PATH",)
        assert "worker_projections" not in spec.backend_config
        assert raw.backend_status == "success"
        assert raw.opencode_session_id == result.handle.identifier


async def test_oversized_tool_message_cleanup_proceeds_to_publication(tmp_path, monkeypatch):
    """Exercise the real runner's cleanup-before-publication ordering, without git/CI services."""
    from types import SimpleNamespace
    from mimir_cultivate.worklink import orchestrator as orch
    from mimir_cultivate.worklink.backends.registry import BackendRegistry, WorklinkConfig
    from mimir_cultivate.worklink.checkout import CheckoutLease
    from mimir_cultivate.worklink.evidence import EvidenceValidation, WorklinkEvidence
    from tests.test_worklink_orchestrator import TRACKER_LOCK_CLAIMANT, _orchestrator_runner

    monkeypatch.setenv("MIMIR_MODEL_SPEC", "openai:gpt-test")
    # Chainlink's lock owner, as the fake tracker reports it on held locks.
    monkeypatch.setenv("MIMIR_WORKLINK_AGENT_ID", TRACKER_LOCK_CLAIMANT)
    monkeypatch.setattr(orch, "assert_base_repo_not_worker_writable", lambda *args, **kwargs: None)
    repo, checkout = tmp_path / "repo", tmp_path / "checkout"
    checkout.mkdir(mode=0o700)
    _, runner = _orchestrator_runner(repo, checkout, track_claims=True)
    monkeypatch.setattr(orch, "_cultivate_selected", lambda: False)
    monkeypatch.setattr(orch, "_create_backend_checkout", lambda *args, **kwargs:
        CheckoutLease(441, 1, repo, checkout, "issue/441-a1", "main", isolated_checkout=True))
    monkeypatch.setattr("mimir_cultivate.worklink.daemon_health.daemon_health",
        lambda env: {"ok": True, "launch_generation": "generation"})
    monkeypatch.setattr(orch.RepositoryInventory, "load", lambda *args: SimpleNamespace(
        declared=True, repository=lambda slug: SimpleNamespace(
            worklink_gate="ci", quick_gate_command="uv run pytest", base_branch="main")))
    monkeypatch.setattr(orch, "_gate_checkout_snapshot", lambda *args, **kwargs: None)
    monkeypatch.setattr(orch, "_with_outside_checkout_detection", lambda validation, **kwargs: validation)
    for name in ("_commit_checkout_changes", "_ensure_clean_checkout", "_git_push"):
        monkeypatch.setattr(orch, name, lambda *args, **kwargs: None)
    # The fake PR lives in the repository the runner reports as origin: a leaf
    # publication binds only a PR in the repository its attempt pushed to.
    monkeypatch.setattr(orch, "_repo_slug", lambda *args, **kwargs: "jasoncarreira/mimir")
    monkeypatch.setattr(orch, "_with_head_sha", lambda validation, *args, **kwargs: validation)

    async def evidence(**kwargs):
        assert kwargs["backend_status"] == "success"
        return EvidenceValidation("completed", True, (), WorklinkEvidence(
            issue=441, attempt=1, backend="opencode", branch="issue/441-a1", checkout=str(checkout),
            started_at="2026-12-05T00:00:00+00:00", finished_at="2026-12-05T00:00:01+00:00",
            files_changed=["fixture.json"], diff_stat="changed", commands=[], tests=None,
            pr_url=None, status="completed", head_sha="a" * 40))
    monkeypatch.setattr(orch, "observe_evidence", evidence)
    async def green_ci(*args, **kwargs):
        return SimpleNamespace(outcome="green", reason="checks passed", excerpt="", checks=())
    monkeypatch.setattr(orch, "wait_for_ci", green_ci)
    monkeypatch.setattr(orch, "_update_ci_pr_body", lambda *args, **kwargs: None)
    async def ready(*args, **kwargs):
        return None
    monkeypatch.setattr(orch, "ready_pr", ready)

    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        class LargeToolBoundary(SessionBoundary):
            async def session_observe(self, handle, **kwargs):
                if self.finish:
                    daemon.sessions[handle.identifier].messages.append({
                        "id": "msg_large_tool", "type": "assistant", "time": {"created": 2},
                        "agent": "build", "model": {"providerID": "openai", "id": "gpt-test"},
                        "content": [{"type": "tool", "id": "tool_large", "name": "read",
                            "time": {"created": 2, "completed": 3},
                            "state": {"status": "completed", "input": {}, "content": [
                                {"type": "text", "text": "x" * (2 * 1024 * 1024)}]}}]})
                return await super().session_observe(handle, **kwargs)

        boundary = LargeToolBoundary(daemon, client, checkout)
        boundary.text = 'WORKLINK_COMPLETE: {"complete": true, "acceptance_criteria": ["fixture generated"], "pending_work": []}'
        boundary.issue_id = 441
        compute = OpenCodeDaemonComputeBackend(client=boundary)
        monkeypatch.setattr("mimir_cultivate.worklink.compute.OpenCodeDaemonComputeBackend",
            lambda **kwargs: OpenCodeDaemonComputeBackend(**kwargs) if "client" in kwargs else compute)
        published = []
        def publish(*args, **kwargs):
            assert boundary.controller.record.cancellation_state == "verified"
            assert boundary.controller._retired
            published.append(True)
            return "https://github.com/jasoncarreira/mimir/pull/1"
        monkeypatch.setattr(orch, "_open_pr", publish)
        registry = BackendRegistry(WorklinkConfig())
        registry.register(OpenCodeBackend(bash_allowlist=("git *", "uv *")))
        result = await orch.WorklinkRunner(home=tmp_path, repo=repo, runner=runner,
                                          registry=registry).run(441, backend_name="opencode")
        assert published == [True], result.reason
        assert result.status == "completed", result.reason
        transcripts = list((tmp_path / "state/worklink/transcripts").glob("*.json"))
        assert transcripts
        assert "msg_large_tool truncated" in transcripts[0].read_text()


async def test_fail_on_oversized_message_mutation_prevents_publication(tmp_path, monkeypatch):
    from test_worklink_daemon_client import mutant
    monkeypatch.setattr(OpenCodeDaemonClient, "messages", mutant(OpenCodeDaemonClient.messages,
        'if exc.reason != "item too large" or limit != 1:', "if True:"))
    with pytest.raises(AssertionError):
        await test_oversized_tool_message_cleanup_proceeds_to_publication(tmp_path, monkeypatch)


async def assert_leaf_permission_mutation(tmp_path, mutation):
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        await leaf(tmp_path, daemon, client)
        rules = next(body["permissions"] for method, route, _, body in daemon.requests if method == "POST" and route == "/api/session")
        agent = [{"action": "shell", "resource": "*", "effect": "allow"},
                 {"action": "external_directory", "resource": "*", "effect": "allow"}]
        assert effective_permission("shell", "git status", agent=agent, session=rules) == "allow"
        assert effective_permission("shell", "uv run pytest", agent=agent, session=rules) == "allow"
        assert effective_permission("shell", "node unknown.js", agent=agent, session=rules) == "deny"
        assert effective_permission("external_directory", "/outside", agent=agent, session=rules) == "deny"
        if mutation == "leaf_shell_deny_removed":
            changed = [rule for rule in rules if not (rule["action"] == "shell" and rule["effect"] == "deny")]
            assert effective_permission("shell", "node unknown.js", agent=agent, session=changed) != "deny"
        elif mutation == "leaf_allowlist_broadened":
            changed = [*rules, {"action": "shell", "resource": "node *", "effect": "allow"}]
            assert effective_permission("shell", "node unknown.js", agent=agent, session=changed) != "deny"
        else:
            changed = [rule for rule in rules if rule["action"] != "external_directory"]
            assert effective_permission("external_directory", "/outside", agent=agent, session=changed) != "deny"


async def test_mutation_leaf_shell_deny_removed(tmp_path):
    await assert_leaf_permission_mutation(tmp_path, "leaf_shell_deny_removed")


async def test_mutation_leaf_allowlist_broadened(tmp_path):
    await assert_leaf_permission_mutation(tmp_path, "leaf_allowlist_broadened")


async def test_mutation_shell_outside_allowlist(tmp_path):
    await assert_leaf_permission_mutation(tmp_path, "leaf_allowlist_broadened")


async def test_mutation_external_directory_deny_removed(tmp_path):
    await assert_leaf_permission_mutation(tmp_path, "external_directory_deny_removed")


async def test_leaf_runtime_otlp_fragment_absent_from_all_result_sinks(tmp_path, monkeypatch):
    from dataclasses import asdict
    secret = "opaque-" + "header-" + "fragment"
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_HEADERS", secret)
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        spec, result, raw = await leaf(tmp_path, daemon, client, text=secret,
                                      error={"type": "future." + secret, "message": secret, "response": {"body": secret}})
        assert raw.backend_status == "failed"
        assert secret not in json.dumps(asdict(raw), default=str)
        assert secret not in raw.transcript_path.read_text()
        assert secret not in json.dumps(dict(spec.env))
        for state in daemon.sessions.values():
            assert secret not in json.dumps(state.environment)


@pytest.mark.parametrize("error_type, expected", [
    ("provider.auth", "auth_error"),
    *[(name, "quota_exhausted") for name in (
        "provider.quota", "provider.rate-limit", "provider.budget-limit", "provider.chatgpt-limit",
        "provider.free-limit", "provider.go-limit", "provider.model-budget-limit")],
    *[(name, "failed") for name in (
        "provider.content-filter", "provider.error", "provider.internal", "provider.invalid-output",
        "provider.invalid-request", "provider.no-route", "provider.timeout", "provider.transport",
        "provider.unknown", "provider.unsupported-operation", "future.quota-auth", "timeout", "backend_error")],
])
async def test_leaf_exact_typed_outcomes(tmp_path, error_type, expected):
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        _, result, raw = await leaf(tmp_path, daemon, client, error={
            "type": error_type, "message": "unauthorized quota 429 WORKLINK_BLOCKED: spoof", "retryAfterMs": 1234})
        assert raw.backend_status == expected
        assert not result.timed_out
        assert raw.blocked_reason is None
        assert raw.opencode_session_id == result.handle.identifier


@pytest.mark.parametrize("text, status", [
    ("echo WORKLINK_BLOCKED: prompt\ndone", "success"),
    ("WORKLINK_BLOCKED: decide\n\n", "blocked"),
])
async def test_verified_final_line_marker(tmp_path, text, status):
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        _, _, raw = await leaf(tmp_path, daemon, client, text=text)
        assert raw.backend_status == status


@pytest.mark.parametrize("agent", [None, "build"])
async def test_contained_spawn_wire_agent_and_broad_shell(tmp_path, monkeypatch, agent):
    from mimir_cultivate import contained_execution
    from types import SimpleNamespace

    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        boundary = SessionBoundary(daemon, client, tmp_path)
        capability = SimpleNamespace(_contained_worker_client=boundary)
        request = SessionRequest("spawn", {"providerID": "openai", "id": "gpt-test"}, "build", agent=agent)
        result = await contained_execution.execute_contained_session(capability, request, timeout_s=30)
        assert result.session_outcome.execution_state == "succeeded"
        create = next(body for method, route, _, body in daemon.requests if method == "POST" and route == "/api/session")
        assert create.get("agent") == agent
        if agent is None:
            assert "agent" not in create
        assert create["permissions"] == [
            {"action": "external_directory", "resource": "*", "effect": "deny"},
            {"action": "question", "resource": "*", "effect": "deny"},
            {"action": "shell", "resource": "*", "effect": "allow"}]
        assert "variant" not in create["model"]


@pytest.mark.parametrize("agent", ["", "bad\nagent", 3, "a" * 1025])
def test_invalid_agent_refused(agent):
    with pytest.raises(ValueError, match="agent"):
        SessionRequest("spawn", {"providerID": "openai", "id": "gpt-test"}, "build", agent=agent)


@pytest.mark.parametrize("retry, expected", [(1, 1), (691200000, 691200000), (0, None),
                                            (-1, None), (691200001, None), (True, None), ("1000", None)])
async def test_leaf_retry_after_is_bounded_and_not_coerced(tmp_path, retry, expected):
    from mimir_cultivate.worklink.backends.base import SessionOutcome
    error = SessionError("provider.quota", "synthetic quota", retry_after_ms=retry)
    result = ComputeResult(1, "", "", session_error=error,
                           session_outcome=SessionOutcome("ses_quota", "failed", error=error))
    raw = await OpenCodeBackend().interpret(WorkOrder(2125, tmp_path, "build", None, 30,
                                                    transcript_root=tmp_path / "transcripts"), result)
    assert raw.backend_status == "quota_exhausted"
    assert raw.retry_after_ms == expected
    assert raw.opencode_session_id == "ses_quota"


async def test_lost_prompt_ack_recovers_same_leaf_without_replay(tmp_path):
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        daemon.faults[("POST", "/api/session/ses_000000000000000000000001/prompt")].append(
            SyntheticFault(disconnect=True, after=True))
        _, _, raw = await leaf(tmp_path, daemon, client)
        assert raw.backend_status == "success"
        assert sum(route.endswith("/prompt") for _, route, _, _ in daemon.requests) == 1


class AdmissionBoundary(SessionBoundary):
    """Lose only the local executor acknowledgement, after real HTTP admission."""

    def __init__(self, *args, lost_ack=False):
        super().__init__(*args)
        self.admitted = asyncio.Event()
        self.acknowledge = asyncio.Event()
        self.lost_ack = lost_ack
        self.recoveries = 0
        self.creates = 0
        self.pause_after = 1
        self.pause_wait = False
        self.wait_entered = asyncio.Event()
        self.wait_acknowledge = asyncio.Event()

    async def session_observe(self, handle, **kwargs):
        if self.pause_wait and self.creates == self.pause_after:
            self.wait_entered.set()
            await self.wait_acknowledge.wait()
        return await super().session_observe(handle, **kwargs)

    async def session_create(self, request, **kwargs):
        from mimir_cultivate.worklink.worker_client import WorkerClient
        return await WorkerClient.session_create(self, request, **kwargs)

    def _admission_handle(self, response, generation):
        from mimir_cultivate.worklink.worker_client import WorkerClient
        return WorkerClient._admission_handle(response, generation)

    async def _recover_session_admission(self, generation):
        from mimir_cultivate.worklink.worker_client import WorkerClient
        return await WorkerClient._recover_session_admission(self, generation)

    async def _session_rpc(self, operation, payload):
        if operation == "session_create":
            request = SessionRequest(**payload["request"])
            handle = await super().session_create(request, timeout_s=payload["timeout_s"])
            self.creates += 1
            self.finish = True
            if self.creates != self.pause_after:
                return {"opencode_session_id": handle.identifier}
            self.admitted.set()
            await self.acknowledge.wait()
            if self.lost_ack:
                raise RuntimeError("local acknowledgement lost")
            return {"opencode_session_id": handle.identifier}
        assert operation == "session_observe" and payload["opencode_session_id"] is None
        self.recoveries += 1
        return {"admission_state": "retained", "opencode_session_id": self.controller.record.opencode_session_id,
                "retained_admission_state": self.controller.record.admission_state}


@pytest.mark.parametrize("consumer", ["leaf", "repair", "spawn"])
@pytest.mark.parametrize("cancelled", [False, True])
async def test_admission_ack_window_keeps_owned_identity(tmp_path, monkeypatch, consumer, cancelled):
    monkeypatch.setenv("MIMIR_MODEL_SPEC", "openai:gpt-test")
    from types import SimpleNamespace
    from mimir_cultivate import contained_execution
    from mimir_cultivate.worklink.backends.base import SessionAdmissionCancelled

    monkeypatch.setattr("mimir_cultivate.worklink.daemon_health.daemon_health",
                        lambda env: {"ok": True, "launch_generation": "generation"})
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        boundary = AdmissionBoundary(daemon, client, tmp_path, lost_ack=True)
        compute = OpenCodeDaemonComputeBackend(client=boundary)
        order = WorkOrder(2125, tmp_path, "repair" if consumer == "repair" else "build", None, 30,
                          transcript_root=tmp_path / "transcripts")
        spec = OpenCodeBackend(bash_allowlist=("git *", "uv *")).work_spec(
            order, attempt=1, repo_url="repo", base_ref="main", branch="issue/2125-a1", test_command="uv run pytest")
        observed = []
        if consumer == "spawn":
            invocation = contained_execution.execute_contained_session(
                SimpleNamespace(_contained_worker_client=boundary),
                replace(spec.session_request, kind="spawn", shell_allowlist=()), timeout_s=30,
                on_session=observed.append)
        else:
            invocation = compute.launch(spec)
        task = asyncio.create_task(invocation)
        # Hang guard, not a latency budget.
        await asyncio.wait_for(boundary.admitted.wait(), 60)
        sid = boundary.controller.record.opencode_session_id
        if cancelled:
            task.cancel()
        boundary.acknowledge.set()
        if cancelled:
            expected = contained_execution.SessionCancelledError if consumer == "spawn" else SessionAdmissionCancelled
            with pytest.raises(expected) as caught:
                await task
            assert caught.value.handle.opencode_session_id == sid
            assert boundary.controller.record.cancellation_state == "verified"
            assert not boundary.controller.path.exists()
        else:
            result = await task
            handle = result.handle if consumer == "spawn" else result
            assert handle.opencode_session_id == sid
            if consumer != "spawn":
                await compute.cancel(handle)
                await compute.cleanup(handle)
        assert boundary.recoveries == 1
        assert sum(route.endswith("/prompt") for _, route, _, _ in daemon.requests) == 1
        assert len(daemon.sessions) == 1


async def test_controller_redacts_current_api_and_publishing_credentials(tmp_path):
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        boundary = SessionBoundary(daemon, client, tmp_path)
        request = SessionRequest("spawn", {"providerID": "openai", "id": "gpt-test"}, "build")
        handle = await boundary.session_create(request, timeout_s=30)
        api_secret = "current-" + "api-credential"
        bot_secret = "current-" + "publishing-credential"
        boundary.controller.sensitive_values = (api_secret, bot_secret)
        boundary.text = api_secret + " " + bot_secret
        boundary.error = {"type": "future." + api_secret, "message": bot_secret,
                          "response": {"body": boundary.text}}
        outcome = await boundary.session_observe(handle)
        from dataclasses import asdict
        for secret in (api_secret, bot_secret):
            assert secret not in json.dumps(asdict(outcome))
            assert secret not in boundary.controller.path.read_text()


@pytest.mark.parametrize("phase, failure", [("initial", "cancel"), ("repair", "cancel"),
                                            ("initial", "wait_cancel"), ("repair", "wait_cancel"),
                                            ("repair", "lost_ack"), ("repair", "exception"),
                                            ("repair", "stop"), ("initial", "gate_cancel"), ("repair", "gate_cancel"),
                                            ("initial", "http-503"), ("initial", "http-401")])
async def test_runner_admission_and_repair_evidence_use_current_session(tmp_path, monkeypatch, cleanup_clock, phase, failure):
    monkeypatch.setenv("MIMIR_MODEL_SPEC", "openai:gpt-test")
    from types import SimpleNamespace
    from mimir_cultivate.worklink import orchestrator as orch
    from mimir_cultivate.worklink.backends.registry import BackendRegistry, WorklinkConfig
    from mimir_cultivate.worklink.checkout import CheckoutLease
    from mimir_cultivate.worklink.ci_gate import CIResult
    from mimir_cultivate.worklink.evidence import EvidenceValidation, WorklinkEvidence
    from mimir_cultivate.worklink.run_state import load_run_state
    from tests.test_worklink_orchestrator import TRACKER_LOCK_CLAIMANT, _orchestrator_runner

    # Chainlink's lock owner, as the fake tracker reports it on held locks.
    monkeypatch.setenv("MIMIR_WORKLINK_AGENT_ID", TRACKER_LOCK_CLAIMANT)
    repo, checkout = tmp_path / "repo", tmp_path / "checkout"
    checkout.mkdir(mode=0o700)
    calls, runner = _orchestrator_runner(repo, checkout, track_claims=True)
    http_failure = failure.startswith("http-")
    stopped = False
    observations = 0
    monkeypatch.setattr(orch, "operator_stop_requested", lambda *args: stopped)
    monkeypatch.setattr(orch, "_cultivate_selected", lambda: False)
    monkeypatch.setattr(orch, "_create_backend_checkout", lambda *args, **kwargs:
                        CheckoutLease(441, 1, repo, checkout, "issue/441-a1", "main", isolated_checkout=True))
    monkeypatch.setattr(orch.WorklinkRunner, "_preserve_unpublished_attempt", lambda *args: None)
    monkeypatch.setattr("mimir_cultivate.worklink.daemon_health.daemon_health",
                        lambda env: {"ok": True, "launch_generation": "generation"})
    monkeypatch.setattr(orch.RepositoryInventory, "load", lambda *args: SimpleNamespace(
        declared=True, repository=lambda slug: SimpleNamespace(worklink_gate="ci", quick_gate_command="uv run pytest",
                                                               base_branch="main")))
    monkeypatch.setattr(orch, "_gate_checkout_snapshot", lambda *args, **kwargs: None)
    monkeypatch.setattr(orch, "_with_outside_checkout_detection", lambda validation, **kwargs: validation)
    for name in ("_commit_checkout_changes", "_ensure_clean_checkout", "_git_push"):
        monkeypatch.setattr(orch, name, lambda *args, **kwargs: None)
    # The fake PR lives in the repository the runner reports as origin: a leaf
    # publication binds only a PR in the repository its attempt pushed to.
    monkeypatch.setattr(orch, "_open_pr", lambda *args, **kwargs: "https://github.com/jasoncarreira/mimir/pull/1")
    monkeypatch.setattr(orch, "_repo_slug", lambda *args, **kwargs: "jasoncarreira/mimir")
    monkeypatch.setattr(orch, "_with_head_sha", lambda validation, *args, **kwargs: validation)

    async def observe(**kwargs):
        nonlocal observations
        observations += 1
        if failure == "gate_cancel" and (phase == "initial" or boundary.creates == 2):
            from mimir_cultivate.worklink.evidence import _run_compute_gate
            await _run_compute_gate(
                "uv run pytest", checkout=checkout, work_spec=kwargs["work_spec"],
                compute=kwargs["compute"], on_launch=kwargs["on_gate_launch"])
        succeeded = kwargs["backend_status"] == "success"
        return EvidenceValidation("completed" if succeeded else "failed", succeeded, (), WorklinkEvidence(
            issue=441, attempt=1, backend="opencode", branch="issue/441-a1", checkout=str(checkout),
            started_at="2026-11-12T00:00:00+00:00", finished_at="2026-11-12T00:00:01+00:00",
            files_changed=["changed.py"], diff_stat="changed", commands=[], tests=None,
            pr_url=None, status="completed" if succeeded else "failed", head_sha="abc123"))

    async def red_ci(*args, **kwargs):
        return CIResult(outcome="red", reason="test failed", excerpt="bounded log")

    monkeypatch.setattr(orch, "observe_evidence", observe)
    monkeypatch.setattr(orch, "wait_for_ci", red_ci)
    # #2304 re-derives live CI before starting a repair; it agrees with the wait.
    monkeypatch.setattr(
        "mimir_cultivate.worklink.ci_gate._snapshot",
        lambda *args, **kwargs: CIResult(outcome="red", reason="test failed", excerpt="bounded log"),
    )
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        boundary = AdmissionBoundary(daemon, client, checkout, lost_ack=failure == "lost_ack")
        boundary.text = 'WORKLINK_COMPLETE: {"complete": true, "acceptance_criteria": ["implementation and tests"], "pending_work": []}'
        boundary.issue_id = 441
        boundary.pause_wait = failure == "wait_cancel"
        boundary.pause_after = 1 if phase == "initial" else 2
        polled = []
        if http_failure:
            daemon.faults[("POST", "/api/session/ses_000000000000000000000001/prompt")].append(
                SyntheticFault(status=int(failure.removeprefix("http-"))))
            observe_session = boundary.session_observe

            async def poll_session(handle, **kwargs):
                outcome = await observe_session(handle, **kwargs)
                if not polled:
                    cleanup_clock.jump(SESSION_ADMISSION_GRACE_MS / 1000 - 2)
                elif len(polled) == 1:
                    cleanup_clock.jump(3)
                polled.append(outcome.execution_state)
                return outcome

            monkeypatch.setattr(boundary, "session_observe", poll_session)
        compute = OpenCodeDaemonComputeBackend(client=boundary)
        monkeypatch.setattr("mimir_cultivate.worklink.compute.OpenCodeDaemonComputeBackend",
                            lambda **kwargs: OpenCodeDaemonComputeBackend(**kwargs)
                            if "client" in kwargs else compute)
        backend = OpenCodeBackend(bash_allowlist=("git *", "uv *"))
        original_interpret = backend.interpret

        async def interpret(self, order, result):
            nonlocal stopped
            if boundary.creates == 2 and failure == "exception":
                raise RuntimeError("ordinary finalization failure")
            if boundary.creates == 2 and failure == "stop":
                stopped = True
            return await original_interpret(order, result)

        monkeypatch.setattr(OpenCodeBackend, "interpret", interpret)
        registry = BackendRegistry(WorklinkConfig())
        registry.register(backend)
        if failure == "gate_cancel":
            import uuid
            from mimir_cultivate.worklink.compute import LocalSubprocessComputeBackend

            class ProcessGate:
                async def _launch_contained(self, spec, argv):
                    return LaunchHandle("local_subprocess", str(uuid.uuid4()), process_start_ticks=1, shim_pid=12345)

                async def wait(self, handle, timeout_s):
                    raise asyncio.CancelledError("local gate interrupted")

                async def cancel(self, handle):
                    pass

                async def cleanup(self, handle):
                    pass

            monkeypatch.setattr(LocalSubprocessComputeBackend, "for_path_checkout", lambda *args: ProcessGate())
        task = asyncio.create_task(orch.WorklinkRunner(home=tmp_path, repo=repo, runner=runner,
                                                       registry=registry).run(441, backend_name="opencode"))
        admitted = asyncio.create_task(boundary.admitted.wait())
        # Hang guard, not a latency budget.
        done, _ = await asyncio.wait((task, admitted), timeout=60, return_when=asyncio.FIRST_COMPLETED)
        assert admitted in done, task.result() if task.done() else "admission did not complete"
        sid = boundary.controller.record.opencode_session_id
        assert boundary.creates == (1 if phase == "initial" else 2)
        if failure == "cancel":
            task.cancel()
        if http_failure:
            assert boundary.controller.record.admission_state == "uncertain"
            boundary.finish = False
        boundary.acknowledge.set()
        if failure == "wait_cancel":
            # Hang guard, not a latency budget.
            await asyncio.wait_for(boundary.wait_entered.wait(), 60)
            task.cancel()
        if failure in {"cancel", "wait_cancel", "gate_cancel"}:
            try:
                await task
            except asyncio.CancelledError:
                pass
            else:
                pytest.fail(f"expected interruption, got {task.result()}; cancellation={boundary.controller.record.cancellation_state}")
        else:
            result = await task
            expected_status = ("refused" if http_failure else "stopped" if failure == "stop"
                               else "blocked" if failure == "lost_ack" else "failed")
            assert result.status == expected_status, result.reason
            if failure == "lost_ack":
                assert boundary.recoveries == 1
            if failure == "stop":
                assert observations == 2, "stop must precede repair re-observation"
        evidence_files = list((tmp_path / "state/worklink/evidence").rglob("*.json"))
        assert evidence_files
        evidence = json.loads(evidence_files[-1].read_text())
        assert evidence["opencode_session_id"] == sid
        state = load_run_state(tmp_path, 441)
        if http_failure:
            from mimir_cultivate.worklink.claims import ChainlinkClaims
            from mimir_cultivate.worklink.dispatch_failures import dispatch_failure_state_dir, load_failure_state

            assert polled == ["pending", "pending", "not_admitted"]
            failure_record = load_failure_state(dispatch_failure_state_dir(tmp_path))["issues"]["441"]
            assert failure_record["failure_kind"] == "session_not_admitted"
            assert not failure_record["attempt_consumed"]
            accounting = ChainlinkClaims(agent_id=TRACKER_LOCK_CLAIMANT, runner=runner, home_path=tmp_path)
            assert accounting.attempts_used(accounting._issue_comments(441, strict=True)) == 0
            assert state is None and sid not in daemon.sessions
            assert "441" not in runner.locks.table
        if (phase, failure) == ("initial", "cancel"):
            # Reattach contract for a cancelled FIRST launch. The compute
            # backend cancelled and cleaned up the admitted session before
            # re-raising, proving it quiescent, so its handle never becomes
            # the run pointer: what remains is the reserved admission's
            # provisional claiming pointer, with the claim and lock held.
            from mimir_cultivate.worklink.autonomy import _admission_receipt
            from mimir_cultivate.worklink.claims import SHUTDOWN_ABORT_PREFIX, ChainlinkClaims
            from mimir_cultivate.worklink.pr_ownership import protected_pr_lock
            from mimir_cultivate.worklink.worker_client import WorkerClient

            assert boundary.controller.record.cancellation_state == "verified"
            assert state is not None
            assert (state.attempt, state.phase, state.compute_name, state.handle_substrate) == (
                1, "claiming", "controller", "controller")
            assert (state.opencode_session_id, state.launch_generation, state.shim_pid) == (None, None, None)
            assert (state.checkout, state.branch) == (str(checkout), "issue/441-a1")
            with protected_pr_lock(tmp_path, create=False) as files:
                receipt = files.read_json(_admission_receipt(441))
            assert receipt["stage"] == "reserved" and receipt["run"] == state.to_json()
            assert ["chainlink", "locks", "release", "441"] not in calls
            accounting = ChainlinkClaims(agent_id=TRACKER_LOCK_CLAIMANT, runner=runner, home_path=tmp_path)

            def tracker_comments():
                return [c[-1] for c in calls if isinstance(c, list) and c[:4] == ["chainlink", "issue", "comment", "441"]]

            assert accounting.attempts_used(tracker_comments()) == 1

            def no_session_to_resume(*args, **kwargs):
                raise AssertionError("a cancelled first launch has no worker session to reattach")

            monkeypatch.setattr(WorkerClient, "for_path_checkout", no_session_to_resume)
            monkeypatch.setattr(orch.ControllerGitPublication, "capture", no_session_to_resume)
            result = await orch.WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).reattach(441)
            # Reattach settles the never-launched admission: it releases the
            # exact reservation, clears the pointer and forgives the attempt.
            assert (result.status, result.attempt, result.reason) == (
                "refused", None, "protected_admission_deferred")
            assert load_run_state(tmp_path, 441) is None
            with protected_pr_lock(tmp_path, create=False) as files, pytest.raises(FileNotFoundError):
                files.read_json(_admission_receipt(441))
            assert ["chainlink", "locks", "release", "441"] in calls
            assert any(comment.startswith(SHUTDOWN_ABORT_PREFIX) for comment in tracker_comments())
            assert accounting.attempts_used(tracker_comments()) == 0
            assert json.loads(evidence_files[-1].read_text())["opencode_session_id"] == sid
        elif state is not None:
            assert state.opencode_session_id == sid
        if failure in {"cancel", "wait_cancel", "gate_cancel"} and (phase, failure) != ("initial", "cancel"):
            from mimir_cultivate.worklink.worker_client import WorkerClient
            assert state is not None
            assert state.launch_generation == "generation"
            assert ["chainlink", "locks", "release", "441"] not in calls

            class RecoveredBoundary:
                def recover(self, handle):
                    assert (handle.opencode_session_id, handle.launch_generation) == (sid, "generation")
                    return SessionController.recover_owned(client, checkout / "controller.json", session_id=sid,
                                                           generation="generation", checkout=checkout)

                async def session_cancel(self, handle):
                    assert await self.recover(handle).cancel()

                async def session_release(self, handle):
                    await self.recover(handle).release()

                async def session_observe(self, handle):
                    return await self.recover(handle).observe()

            monkeypatch.setattr(WorkerClient, "for_path_checkout", lambda *args, **kwargs: RecoveredBoundary())
            if failure != "gate_cancel":
                assert RecoveredBoundary().recover(LaunchHandle("opencode_daemon", sid, opencode_session_id=sid,
                                                                launch_generation="generation")).record.cancellation_state == "verified"
            if failure == "gate_cancel":
                assert state.handle_substrate == "local_subprocess"
                assert state.handle_identifier != sid
                assert state.shim_pid == 12345
                if phase == "repair":
                    from mimir_cultivate.worklink.compute import LocalSubprocessComputeBackend

                    async def unverified_process_cancel(self, handle):
                        assert handle.identifier == state.handle_identifier
                        assert handle.opencode_session_id is None
                        raise RuntimeError("process gate cleanup unverified")

                    monkeypatch.setattr(orch, "process_is_alive", lambda state: True)
                    monkeypatch.setattr(LocalSubprocessComputeBackend, "cancel", unverified_process_cancel)
                    result = await orch.WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).reattach(441)
                    assert result.status == "failed"
                    assert load_run_state(tmp_path, 441) == state
                    assert ["chainlink", "locks", "release", "441"] not in calls
                    assert json.loads(result.evidence_path.read_text())["opencode_session_id"] == sid
                monkeypatch.setattr(orch, "process_is_alive", lambda state: False)
            else:
                monkeypatch.setattr(orch.ChainlinkClaims, "_issue_has_label",
                                    lambda self, issue_id, label: label == "worklink:in-progress")
                reclaims = []
                monkeypatch.setattr(orch.ControllerGitPublication, "capture",
                                    lambda *args: SimpleNamespace(
                                        close=lambda: None,
                                        reclaim_checkout=lambda: reclaims.append(sid) or [],
                                    ))
            result = await orch.WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).reattach(441)
            assert result.status == "failed", result.reason
            if failure != "gate_cancel":
                assert reclaims == [sid]
            assert load_run_state(tmp_path, 441) is None, (result.reason, json.loads(evidence_files[-1].read_text())["failure_reason"])
            assert ["chainlink", "locks", "release", "441"] in calls
            assert json.loads(evidence_files[-1].read_text())["opencode_session_id"] == sid
        assert sum(route.endswith("/prompt") for _, route, _, _ in daemon.requests) == boundary.creates
