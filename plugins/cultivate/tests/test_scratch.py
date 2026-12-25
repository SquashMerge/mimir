"""Scratch lifecycle and the actual contained-execution wire/sandbox boundary."""

from __future__ import annotations

import asyncio
import ctypes
from dataclasses import replace
import hashlib
import json
import os
from pathlib import Path
import socket
import stat
import threading
import time
from types import SimpleNamespace
from uuid import uuid4

from langchain_core.messages import AIMessage
import pytest

from mimir import _context
from mimir.models import (
    AgentEvent, AuthContext, InformationFlowLabels, SourceLabel, TurnContext, TurnInteractivity,
)
from mimir.plugins.manager import load_plugins
from mimir.tools.refusals import ToolPolicyRefusal
from mimir_cultivate import scratch
from mimir_cultivate.worklink import identities, scratch_worker, worker_client, worker_exec


def auth(**overrides):
    return AuthContext(**{
        "principal": "operator", "canonical_principal": "operator", "roles": ("admin",),
        "event_ingress": "test", "trigger": "user_message", "channel_id": "test",
        "interactivity": TurnInteractivity.INTERACTIVE, "ifc_labels": InformationFlowLabels(),
        **overrides,
    })


def turn(context=None):
    return TurnContext(str(uuid4()), "test", "user_message", "test", 0,
                       auth_context=context or auth())


@pytest.fixture
def executor(tmp_path, monkeypatch):
    home = tmp_path / "controller"
    home.mkdir(mode=0o700)
    (home / "worklink.yaml").write_text("backends:\n  opencode:\n    test_env:\n      PYTEST_ADDOPTS: ''\n")
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("GH_TOKEN", "secret-forge-token")
    monkeypatch.setenv("GITHUB_TOKEN", "secret-forge-token")
    monkeypatch.setenv("WORKLINK_JOB_AUTH", "secret-relay-token")
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE", raising=False)
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_HELD", raising=False)
    root = tmp_path / "workspace" / "scratch"
    root.parent.mkdir()
    root.mkdir(mode=0o711)
    homes = tmp_path / "homes"
    homes.mkdir()
    monkeypatch.setattr(scratch_worker, "SCRATCH_ROOT", root)
    monkeypatch.setattr(worker_exec, "HOME_ROOT", homes)
    ids = SimpleNamespace(mimir_uid=os.getuid(), worklink_uid=os.getuid(), worklink_gid=os.getgid())
    for module in (identities, scratch_worker, worker_exec):
        monkeypatch.setattr(module, "get_identities", lambda: ids)
    # Exercise the production root-ownership check with a fixture-owned parent;
    # no test host accounts, sudo, Docker, or installed root executor required.
    real_fstat = os.fstat
    root_identity = (root.stat().st_dev, root.stat().st_ino)

    def fstat(fd):
        observed = real_fstat(fd)
        if (observed.st_dev, observed.st_ino) == root_identity:
            values = list(observed)
            values[4] = 0
            return os.stat_result(values)
        return observed

    monkeypatch.setattr(scratch_worker.os, "fstat", fstat)
    monkeypatch.setattr(worker_exec, "_validate_executor_identity", lambda _: None)

    def drop(fd):
        os.setsid()
        os.fchdir(fd)
        assert ctypes.CDLL(None).prctl(38, 1, 0, 0, 0) == 0

    monkeypatch.setattr(worker_exec, "_drop_worker", drop)
    threads = []

    def connect(self, timeout_s=None):
        client, server = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        thread = threading.Thread(target=worker_exec.handle_connection, args=(server,))
        threads.append(thread)
        thread.start()
        return client

    monkeypatch.setattr(worker_client.WorkerClient, "_connect", connect)
    events = []

    async def audit(name, **fields):
        events.append((name, fields))

    monkeypatch.setattr(scratch, "safe_log_event", audit)
    yield SimpleNamespace(root=root, homes=homes, home=home, events=events)
    for thread in threads:
        thread.join(timeout=10)
        assert not thread.is_alive()


async def invoke(ctx, argv=("true",), **kwargs):
    token = _context.set_current_turn(ctx)
    try:
        return await scratch.scratch_exec.coroutine(
            argv, runtime=SimpleNamespace(context=ctx.auth_context), **kwargs,
        )
    finally:
        _context.reset_current_turn(token)


@pytest.mark.asyncio
async def test_scratch_created_used_reused_and_removed(executor):
    ctx = turn()
    assert list(executor.root.iterdir()) == []
    command = ("sh", "-c", "printf data > artifact; printf '%s\\n' \"$PWD\" \"$HOME\"; env")
    result = await invoke(ctx, command)
    assert result["ok"], result
    path = executor.root / ctx._worklink_scratch.identifier
    assert not path.is_relative_to(executor.home)
    assert path.stat().st_uid == os.getuid()
    assert stat.S_IMODE(path.stat().st_mode) == 0o700
    assert str(path) in result["stdout"]
    assert "secret-" not in result["stdout"]
    assert "MIMIR_HOME=" not in result["stdout"]
    assert "HOME=" in result["stdout"] and str(executor.homes) in result["stdout"]
    assert list(executor.homes.iterdir()) == []
    assert (await invoke(ctx, ("cat", "artifact")))["stdout"] == "data"
    await scratch.cleanup_scratch(ctx)
    assert not path.exists()
    with pytest.raises(ToolPolicyRefusal):
        await invoke(ctx)
    assert list(executor.root.iterdir()) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["success", "failure", "timeout", "cancellation"])
async def test_scratch_real_turn_finally_cleans_up(executor, tmp_path, monkeypatch, outcome):
    from tests.test_agent import _FakeAgent, _build_agent
    from mimir.plugins.core import register_core_tools
    from mimir.plugins.registry import PolicyRegistry

    entered = asyncio.Event()
    captured = []

    class Model(_FakeAgent):
        async def astream(self, state, *, config, context=None, stream_mode="values"):
            ctx = _context.get_current_turn()
            # This test owns the trusted ingress carrier independently of the
            # fake model's default test identity configuration.
            ctx.auth_context = auth()
            result = await invoke(ctx, ("sh", "-c", "echo turn > artifact"))
            assert result["ok"], result
            captured.append(executor.root / ctx._worklink_scratch.identifier)
            entered.set()
            if outcome in {"timeout", "cancellation"}:
                await asyncio.Event().wait()
            if outcome == "failure":
                raise RuntimeError("scratch turn failed")
            async for chunk in super().astream(
                state, config=config, context=context, stream_mode=stream_mode,
            ):
                yield chunk

    monkeypatch.delenv("MIMIR_PLUGINS", raising=False)
    agent = _build_agent(tmp_path, fake_agent=Model([AIMessage(content="done")]))
    registry = PolicyRegistry()
    register_core_tools(registry)
    registry.registrar("cultivate").register_turn_hook("turn_cleanup", scratch.cleanup_scratch)
    registry.freeze()
    agent._config = replace(
        agent._config, plugin_manager=SimpleNamespace(policy=registry, plugins=()),
        turn_timeout_seconds=1 if outcome == "timeout" else 0,
    )
    # _build_agent sets MIMIR_HOME; use this fixture's shell configuration.
    monkeypatch.setenv("MIMIR_HOME", str(executor.home))
    task = asyncio.create_task(agent.run_turn(AgentEvent(
        trigger="user_message", channel_id="test", content="hello",
    )))
    try:
        await asyncio.wait_for(entered.wait(), 10)
        if outcome == "cancellation":
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, 10)
        else:
            record = await asyncio.wait_for(task, 10)
            if outcome == "failure":
                assert "scratch turn failed" in record.error
            elif outcome == "timeout":
                assert record.error
        assert captured and not captured[0].exists()
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
async def test_scratch_two_concurrent_turns_get_distinct_directories(executor, monkeypatch):
    entered = []
    both = asyncio.Event()
    release = asyncio.Event()
    execute = scratch.execute_contained

    async def transport(*args, **kwargs):
        result = await execute(*args, **kwargs)
        entered.append(args[1].path)
        if len(entered) == 2:
            both.set()
        await release.wait()
        return result

    monkeypatch.setattr(scratch, "execute_contained", transport)
    turns = [turn(), turn()]
    tasks = [asyncio.create_task(invoke(ctx, ("sh", "-c", "echo owned > artifact"))) for ctx in turns]
    try:
        await asyncio.wait_for(both.wait(), 10)
        assert len(set(entered)) == 2
        assert all((path / "artifact").read_text() == "owned\n" for path in entered)
        release.set()
        assert all(result["ok"] for result in await asyncio.gather(*tasks))
        await scratch.cleanup_scratch(turns[0])
        assert not (executor.root / turns[0]._worklink_scratch.identifier).exists()
        assert (executor.root / turns[1]._worklink_scratch.identifier).exists()
        await scratch.cleanup_scratch(turns[1])
        assert list(executor.root.iterdir()) == []
    finally:
        release.set()
        await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("guard", [
    "tainted", "unknown", "synthesis_trigger", "synthesis_authority", "review", "scope",
    "registry", "discovered", "retained", "missing_turn", "mismatched_carrier", "closed",
])
async def test_scratch_refuses_before_launch(executor, guard):
    context = auth()
    if guard == "tainted":
        source = SourceLabel(
            principal="outside", domain="web", resource_id="page", bridge_instance=None,
            sensitivity="public",
        )
        context.ifc_state.merge(InformationFlowLabels(sources=(source,)))
    elif guard == "unknown":
        context = replace(context, ifc_labels=None)
    elif guard == "synthesis_trigger":
        context = replace(context, trigger="saga_session_end")
    elif guard == "synthesis_authority":
        context = replace(context, service_authority=SimpleNamespace(canonical="synthesis"))
    elif guard in {"review", "scope", "retained"}:
        field = {"review": "repo_review_state", "scope": "repo_pr_action_scope",
                 "retained": "retained_factory_scope"}[guard]
        context = replace(context, **{field: object()})
    elif guard in {"registry", "discovered"}:
        field = "repo_pr_scope_registry" if guard == "registry" else "server_discovered_pr_states"
        context = replace(context, **{field: SimpleNamespace(review_states=(object(),))})
    ctx = turn(context)
    if guard == "closed":
        await scratch.cleanup_scratch(ctx)
    token = _context.set_current_turn(ctx) if guard != "missing_turn" else None
    try:
        with pytest.raises(ToolPolicyRefusal):
            await scratch.scratch_exec.coroutine(
                ("true",), runtime=SimpleNamespace(context=auth() if guard == "mismatched_carrier" else context),
            )
        assert list(executor.root.iterdir()) == []
    finally:
        if token is not None:
            _context.reset_current_turn(token)


@pytest.mark.asyncio
async def test_scratch_detached_task_resolves_exact_server_carrier(executor):
    ctx = turn()
    token = _context.set_current_turn(ctx)
    try:
        import contextvars
        task = asyncio.create_task(scratch.scratch_exec.coroutine(
            ("true",), runtime=SimpleNamespace(context=ctx.auth_context),
        ), context=contextvars.Context())
        assert (await task)["ok"]
    finally:
        _context.reset_current_turn(token)
        await scratch.cleanup_scratch(ctx)


@pytest.mark.asyncio
@pytest.mark.parametrize("heavy", [False, True])
async def test_scratch_envelope_audit_timeout_and_tiers(executor, monkeypatch, heavy):
    from contextlib import asynccontextmanager

    calls = []

    @asynccontextmanager
    async def admission(env):
        calls.append("acquired")
        env["MIMIR_HEAVY_LOCK_HELD"] = "1"
        try:
            yield
        finally:
            calls.append("released")

    monkeypatch.setattr(scratch, "repository_job_admission", admission)
    execute = scratch.execute_contained

    async def transport(argv, directory, env, projections, **kwargs):
        assert ("MIMIR_HEAVY_LOCK_HELD" in env) is heavy
        assert kwargs["timeout_s"] == 300
        assert kwargs["retirement"] == "contained_process_tree" and projections == ()
        result = await execute(argv, directory, env, projections, **kwargs)
        calls.append("retired")
        return result

    monkeypatch.setattr(scratch, "execute_contained", transport)
    ctx = turn()
    result = await invoke(ctx, ("printf", "bounded-output"), timeout_s=1000, heavy=heavy)
    assert result["ok"]
    assert calls == (["acquired", "retired", "released"] if heavy else ["retired"])
    name, fields = executor.events[-1]
    assert name == "scratch_exec"
    assert fields["stdout_sha256"] == hashlib.sha256(b"bounded-output").hexdigest()
    assert "bounded-output" not in json.dumps({key: value for key, value in fields.items() if key != "argv"})
    await scratch.cleanup_scratch(ctx)


@pytest.mark.asyncio
async def test_scratch_command_timeout_retires_and_turn_cleanup_removes(executor, monkeypatch):
    ctx = turn()
    send = worker_exec._send

    def send_after_artifact(connection, response, *, nonblocking=False):
        if response.get("status") == "started":
            # Both timeout clocks start after the launch acknowledgment. Hold
            # it until the child has written the full artifact.
            artifact = executor.root / ctx._worklink_scratch.identifier / "artifact"
            deadline = time.monotonic() + 10
            while not (artifact.exists() and artifact.read_text() == "partial\n"):
                if time.monotonic() >= deadline:
                    raise RuntimeError("scratch command did not write the partial artifact before launch acknowledgment")
                time.sleep(0.01)
        send(connection, response, nonblocking=nonblocking)

    monkeypatch.setattr(worker_exec, "_send", send_after_artifact)
    result = await invoke(ctx, ("sh", "-c", "echo partial > artifact; sleep 60"), timeout_s=0.1)
    assert result["timed_out"] and not result["ok"]
    path = executor.root / ctx._worklink_scratch.identifier
    assert (path / "artifact").read_text() == "partial\n"
    await scratch.cleanup_scratch(ctx)
    assert not path.exists() and list(executor.homes.iterdir()) == []


@pytest.mark.asyncio
async def test_scratch_landlock_allows_validated_cache_but_not_external_writes(executor):
    cache = executor.root.parent / "cache"
    cache.mkdir()
    outside = executor.root.parent / "outside"
    outside.write_text("unchanged")
    (executor.home / "worklink.yaml").write_text(
        f"backends:\n  opencode:\n    test_env:\n      SCCACHE_DIR: {cache}\n"
    )
    ctx = turn()
    code = (
        "import os; from pathlib import Path; "
        "Path('artifact').write_text('scratch'); "
        "Path(os.environ['SCCACHE_DIR'], 'object').write_text('cache'); "
        f"Path({str(outside)!r}).write_text('escaped')"
    )
    result = await invoke(ctx, ("python3", "-c", code))
    assert not result["ok"] and "PermissionError" in result["stderr"]
    assert outside.read_text() == "unchanged"
    assert (cache / "object").read_text() == "cache"
    await scratch.cleanup_scratch(ctx)


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["taint", "close", "review", "carrier"])
async def test_scratch_rechecks_after_queued_admission(executor, monkeypatch, change):
    from contextlib import asynccontextmanager
    ctx = turn()

    @asynccontextmanager
    async def admission(env):
        if change == "taint":
            ctx.auth_context.ifc_state.merge(InformationFlowLabels(sources=(SourceLabel(
                principal="outside", domain="web", resource_id="page", bridge_instance=None,
                sensitivity="public",
            ),)))
        elif change == "close":
            ctx._scratch_closed = True
        elif change == "carrier":
            ctx.auth_context = auth()
        else:
            # Same carrier's live, mutable discovered-state cache.
            discovered.review_states = (object(),)
        yield

    discovered = SimpleNamespace(review_states=())
    ctx.auth_context = replace(ctx.auth_context, server_discovered_pr_states=discovered)
    monkeypatch.setattr(scratch, "repository_job_admission", admission)
    with pytest.raises(ToolPolicyRefusal):
        await invoke(ctx, heavy=True)
    assert list(executor.root.iterdir()) == []
    await scratch.cleanup_scratch(ctx)


@pytest.mark.asyncio
@pytest.mark.parametrize("arguments", [
    {"argv": ()}, {"argv": "true"}, {"argv": ("",)}, {"argv": ("true", "\0")},
    {"argv": ("true", "x" * 32768)}, {"timeout_s": 0}, {"timeout_s": float("nan")},
    {"timeout_s": True}, {"heavy": "yes"},
    {"argv": ("echo", "secret-forge-token")},
])
async def test_scratch_invalid_input_refused(executor, arguments):
    with pytest.raises(ToolPolicyRefusal):
        await invoke(turn(), **arguments)
    assert list(executor.root.iterdir()) == []


@pytest.mark.parametrize("placement", ["agent_home", "stock_home", "alias", "wrong_leaf", "delete_outside"])
def test_scratch_placement_guard(tmp_path, monkeypatch, placement):
    home = tmp_path / "controller"
    home.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("HOME", str(home))
    root = home / "scratch" if placement == "agent_home" else tmp_path / "scratch"
    if placement == "stock_home":
        root = Path("/home/mimir/agent/scratch")
    elif placement == "alias":
        root.symlink_to(home, target_is_directory=True)
    monkeypatch.setattr(scratch_worker, "SCRATCH_ROOT", root)
    with pytest.raises((RuntimeError, ValueError)):
        if placement == "delete_outside":
            outside = tmp_path / str(uuid4())
            outside.mkdir()
            (outside / "keep").write_text("private")
            scratch_worker.delete_scratch(outside)
        elif placement == "wrong_leaf":
            scratch_worker.open_scratch(tmp_path / str(uuid4()))
        else:
            scratch_worker.scratch_path(str(uuid4()))


def test_scratch_parent_and_leaf_ownership_guards(executor, monkeypatch):
    path = scratch_worker.scratch_path(str(uuid4()))
    executor.root.chmod(0o777)
    with pytest.raises(RuntimeError, match="parent"):
        os.close(scratch_worker.open_scratch(path))
    executor.root.chmod(0o711)
    with monkeypatch.context() as patch:
        patch.setattr(scratch_worker.os, "fstat", lambda fd: SimpleNamespace(st_uid=9999, st_mode=0o40711))
        with pytest.raises(RuntimeError, match="parent"):
            os.close(scratch_worker.open_scratch(path))
    path.mkdir(mode=0o755)
    with pytest.raises(RuntimeError, match="leaf"):
        os.close(scratch_worker.open_scratch(path))
    path.chmod(0o700)
    real_fstat = scratch_worker.os.fstat
    leaf_identity = (path.stat().st_dev, path.stat().st_ino)
    with monkeypatch.context() as patch:
        def foreign_leaf(fd):
            observed = real_fstat(fd)
            if (observed.st_dev, observed.st_ino) == leaf_identity:
                return SimpleNamespace(st_uid=9999, st_mode=0o40700)
            return observed
        patch.setattr(scratch_worker.os, "fstat", foreign_leaf)
        with pytest.raises(RuntimeError, match="leaf"):
            os.close(scratch_worker.open_scratch(path))
    path.rmdir()
    path.symlink_to(executor.home, target_is_directory=True)
    with pytest.raises(OSError):
        scratch_worker.open_scratch(path)


def test_scratch_policy_and_uid_drop_order(tmp_path, monkeypatch):
    selected = load_plugins(enable="cultivate").policy
    declaration = selected.tools["scratch_exec"]
    assert declaration.tier == "code-execution"
    assert declaration.typed_action is None
    assert declaration.factory().name == "scratch_exec"
    assert ("cultivate", "turn_cleanup") in selected.turn_hooks
    assert {"research", "github", "custom", "heartbeat"} == declaration.profiles
    from mimir.access_control import service_can_invoke_operation
    for trigger in ("scheduled_tick", "upgrade"):
        assert service_can_invoke_operation(
            selected.service_principals[trigger], "scratch_exec", policy=selected,
        )
    calls = []
    monkeypatch.setattr(worker_exec, "_drop_worker", lambda fd: calls.append("drop"))
    from mimir_cultivate.worklink import format_worker
    monkeypatch.setattr(format_worker, "restrict_pr_execution", lambda *args: calls.append("restrict"))
    worker_exec._drop_launch_worker(42, tmp_path, "launch_scratch", {})
    assert calls == ["drop", "restrict"]


def test_scratch_selected_policy_passes_enforced_startup():
    from mimir import access_control
    from mimir.plugins.core import policy_scope
    from mimir.tool_descriptors import SinkCategory

    selected = load_plugins(enable="cultivate").policy
    declaration = selected.tools["scratch_exec"]
    assert declaration.flow == "both"
    assert declaration.result_domain == "shell"
    assert declaration.descriptor.sink_category is SinkCategory.SHELL_PROCESS
    assert declaration.descriptor.sink_target_extractor(
        "scratch_exec", {"cwd": "/home/mimir", "target": "/elsewhere"}, None,
    ) == ("worklink:turn-scratch",)
    with policy_scope(selected):
        access_control.assert_capability_matrix_complete()
        access_control.assert_model_tool_inventory_cataloged(model_spec="openai:test", policy=selected)


@pytest.mark.asyncio
@pytest.mark.parametrize("enforced", [False, True])
@pytest.mark.parametrize("service_turn", [False, True])
async def test_scratch_native_tool_surface_executes(executor, enforced, service_turn):
    from langchain.agents.middleware import ToolCallRequest
    from langchain_core.messages import ToolMessage
    from langgraph.runtime import Runtime
    from mimir.plugins.core import policy_scope
    from mimir.tools.budget_gate import BudgetGateMiddleware

    selected = load_plugins(enable="cultivate").policy
    context = auth(enforcement_enabled=enforced)
    if service_turn:
        service = selected.service_principals["scheduled_tick"]
        context = replace(
            context, principal=service.canonical, canonical_principal=service.canonical,
            trigger=service.trigger, service_authority=service, is_service=True,
            event_ingress=None,
        )
    ctx = turn(context)
    request = ToolCallRequest(
        tool_call={"name": "scratch_exec", "args": {"argv": ["sh", "-c", "printf native"]},
                   "id": "scratch-native", "type": "tool_call"},
        tool=scratch.scratch_exec, state=None, runtime=Runtime(context=context),
    )

    async def handler(call):
        result = await scratch.scratch_exec.coroutine(
            tuple(call.tool_call["args"]["argv"]), runtime=SimpleNamespace(context=context),
        )
        return ToolMessage(content=json.dumps(result), tool_call_id=call.tool_call["id"])

    token = _context.set_current_turn(ctx)
    try:
        with policy_scope(selected):
            result = await BudgetGateMiddleware().awrap_tool_call(request, handler)
        assert result.status != "error", result
        assert json.loads(result.content)["stdout"] == "native"
    finally:
        await scratch.cleanup_scratch(ctx)
        _context.reset_current_turn(token)
    assert list(executor.root.iterdir()) == []


@pytest.mark.parametrize("service_kind", ["scheduled_tick", "upgrade", "research", "github", "custom", "heartbeat"])
@pytest.mark.parametrize("tainted", [False, True])
def test_scratch_service_sink_authorization(service_kind, tainted):
    from mimir import access_control
    from mimir.plugins.core import policy_scope

    selected = load_plugins(enable="cultivate").policy
    if service_kind in {"scheduled_tick", "upgrade"}:
        service = selected.service_principals[service_kind]
    else:
        service = access_control.build_trigger_service_principal(
            canonical="test-scratch-job", trigger="scheduled_tick", profile=service_kind,
            tier=access_control.CapabilityTier.CODE_EXECUTION,
            capabilities=("scratch_exec",), creation_path="test", policy=selected,
        )
    context = auth(
        principal=service.canonical, canonical_principal=service.canonical,
        trigger=service.trigger, service_authority=service, is_service=True,
        event_ingress=None,
    )
    if tainted:
        context.ifc_state.merge(InformationFlowLabels(sources=(SourceLabel(
            principal="outside", domain="web", resource_id="page", bridge_instance=None,
            sensitivity="public",
        ),)))
    with policy_scope(selected):
        tier_allowed, _ = access_control.SinkGate._service_tier_allows(
            "scratch_exec", context.ifc_state.current(context.ifc_labels), context, service,
            "worklink:turn-scratch",
        )
        assert tier_allowed is not tainted
        decision = access_control.SinkGate.check_sink_flow(
            "scratch_exec", "worklink:turn-scratch", context.ifc_state.current(context.ifc_labels),
            context, enforce=True,
        )
        assert decision.allowed is not tainted, decision.reason
        # A scratch grant never doubles as a controller-host shell grant.
        denied = access_control.SinkGate.check_sink_flow(
            "scratch_exec", "/home/mimir", InformationFlowLabels(), auth(
                principal=service.canonical, canonical_principal=service.canonical,
                trigger=service.trigger, service_authority=service, is_service=True,
                event_ingress=None,
            ), enforce=True,
        )
        assert not denied.allowed


@pytest.mark.parametrize("target,destination", [
    ("worklink:turn-scratch", "worklink:turn-scratch"),
    ("/home/mimir", "worklink:turn-scratch"),
    ("worklink:turn-scratch", "/home/mimir"),
    ("/home/mimir", "/home/mimir"),
])
def test_scratch_sink_adapter_is_fixed(target, destination):
    from mimir import access_control

    assert access_control._target_matches_worklink_scratch(target, destination) is (
        target == destination == "worklink:turn-scratch"
    )


@pytest.mark.parametrize("guard", [
    "projection", "retirement", "credentials", "timeout", "identity", "path", "contract",
])
def test_scratch_executor_refuses_unsafe_launch(executor, guard):
    from unittest.mock import Mock
    from mimir.output_capture import open_output_pair
    client = worker_client.WorkerClient.for_scratch(str(uuid4()))
    request = {
        "version": 1, "op": "launch_scratch", "id": str(uuid4()),
        "executor_identity": worker_exec.EXECUTOR_PROTOCOL_IDENTITY,
        "home_projection_profile": "none", "retirement": "contained_process_tree",
        "argv": ["true"], "env": {}, "projections": [], "timeout_s": 30,
        "stdout_limit": 1024, "stderr_limit": 1024,
        "issue": 1, "attempt": 1, "run_uid": os.getuid(), "path": str(client.path_checkout),
    }
    if guard == "projection":
        request["home_projection_profile"] = "claude_leaf"
        request["projections"] = [
            {"path": ".claude/.claude.json", "document": '{"hasCompletedOnboarding":true}'},
            {"path": ".claude/settings.json", "document": '{"disableAllHooks":true}'},
        ]
    elif guard == "retirement":
        request["retirement"] = "process"
    elif guard == "credentials":
        request["env"]["GH_TOKEN"] = "unsafe"
    elif guard == "timeout":
        request["timeout_s"] = 301
    elif guard == "identity":
        request["run_uid"] = os.getuid() + 1
    elif guard == "path":
        request["path"] = str(executor.home / str(uuid4()))
    elif guard == "contract":
        request["unexpected"] = "field"
    stdout, stderr = open_output_pair(None, 1024, None, 1024)
    fds = [stdout.fd, stderr.fd]
    try:
        with pytest.raises(RuntimeError):
            worker_exec._handle_launch(Mock(), request, fds)
        assert list(executor.root.iterdir()) == []
    finally:
        if len(fds) == 3:
            os.close(fds[0])
        stdout.close()
        stderr.close()


def test_scratch_stock_volume_layout_keeps_agent_home_private():
    source = Path(scratch_worker.__file__).parent.parent
    users = (source / "docker/users.sh").read_text()
    assert "chmod 0700 /home/mimir" in users
    assert "useradd --create-home --uid 1001 --gid mimir" in users
    assert "useradd --no-create-home --uid 1002 --gid worklink" in users
    assert not scratch_worker.SCRATCH_ROOT.is_relative_to(Path("/home/mimir"))


@pytest.mark.parametrize("guard", ["unselected", "foreign_tool", "unknown_service"])
def test_scratch_service_extension_is_owner_bound(guard):
    from mimir.plugins.core import register_core_tools
    from mimir.plugins.registry import PolicyRegistrationError, PolicyRegistry
    from mimir.tool_descriptors import ResultOriginKind

    selected = load_plugins(enable="cultivate").policy
    registry = PolicyRegistry()
    registry.select_plugin_candidates(selected.selected_plugin_candidates)
    register_core_tools(registry)
    registrar = registry.registrar("example" if guard == "unselected" else "cultivate")
    # A source-only foreign tool isolates ownership from sink-binding checks.
    tool = "fetch_channel_history"
    if guard != "foreign_tool":
        registrar.register_tool(
            name="scratch_test", factory=lambda: None, flow="both", tier="code-execution",
            operation_class="resource_scoped", resource_scope="channel", result_domain=None,
            result_origin=ResultOriginKind.NONE, sink_category=None, sink_destination=None,
            sink_target_extractor=None, sink_payload_extractor=None,
            profiles=(), read_backend=False, writes_code_or_state=True,
        )
        tool = "scratch_test"
    with pytest.raises(PolicyRegistrationError):
        registrar.add_service_capability("missing" if guard == "unknown_service" else "scheduled_tick", tool)


@pytest.mark.parametrize("guard", ["name", "adapter", "category", "destination"])
def test_scratch_service_extension_rejects_other_sinks(guard):
    from mimir.plugins.core import register_core_tools
    from mimir.plugins.registry import PolicyRegistrationError, PolicyRegistry
    from mimir.tool_descriptors import SinkCategory

    selected = load_plugins(enable="cultivate").policy
    registry = PolicyRegistry()
    registry.select_plugin_candidates(selected.selected_plugin_candidates)
    register_core_tools(registry)
    declaration = selected.tools["scratch_exec"]
    if guard == "name":
        declaration = replace(declaration, name="other_shell")
    elif guard == "adapter":
        declaration = replace(declaration, service_sink_adapter="shell_profile")
    else:
        descriptor = replace(declaration.descriptor, **{
            "sink_category" if guard == "category" else "sink_destination":
                SinkCategory.FILE if guard == "category" else "filesystem",
        })
        declaration = replace(declaration, descriptor=descriptor)
    registry._tools[declaration.name] = declaration
    with pytest.raises(PolicyRegistrationError, match="cannot extend service sink"):
        registry.registrar("cultivate").add_service_capability("scheduled_tick", declaration.name)


@pytest.mark.parametrize("guard", ["name", "category", "owner"])
def test_scratch_sink_adapter_registration_is_restricted(guard):
    from mimir.plugins.registry import PolicyRegistrationError
    from mimir.tool_descriptors import SinkCategory

    selected = load_plugins(enable="cultivate").policy
    # This test owns its registry; change one declaration before revalidating.
    selected._frozen = False
    declaration = selected.tools["scratch_exec"]
    if guard == "name":
        declaration = replace(declaration, name="other_shell", profiles=frozenset())
    elif guard == "category":
        declaration = replace(declaration, descriptor=replace(
            declaration.descriptor, sink_category=SinkCategory.FILE,
            sink_destination="filesystem",
        ))
    else:
        declaration = replace(declaration, owner="example")
    selected._tools[declaration.name] = declaration
    with pytest.raises(PolicyRegistrationError, match="invalid service sink adapter"):
        selected.freeze()


def _mutate_function(monkeypatch, module, name, before, after):
    """Mutate executable code in memory; never leave a permissive source file."""
    import inspect
    import textwrap
    original = getattr(module, name)
    namespace = vars(inspect.getmodule(original))
    previous = namespace.get(name)
    source = textwrap.dedent(inspect.getsource(original))
    assert before in source, f"mutation target drifted: {name}"
    exec(compile(source.replace(before, after, 1), f"<mutant {name}>", "exec"), namespace)
    mutant = namespace[name]
    if previous is None:
        del namespace[name]
    else:
        namespace[name] = previous
    monkeypatch.setattr(module, name, mutant)


@pytest.mark.parametrize("before,after,target,destination", [
    ('target == destination == "worklink:turn-scratch"', "True", "/home/mimir", "/home/mimir"),
    ('target == destination == "worklink:turn-scratch"', 'destination == "worklink:turn-scratch"',
     "/home/mimir", "worklink:turn-scratch"),
    ('target == destination == "worklink:turn-scratch"', "target == destination",
     "/home/mimir", "/home/mimir"),
])
def test_scratch_sink_adapter_mutants_are_killed(monkeypatch, before, after, target, destination):
    from mimir import access_control

    _mutate_function(monkeypatch, access_control, "_target_matches_worklink_scratch", before, after)
    with pytest.raises(AssertionError):
        test_scratch_sink_adapter_is_fixed(target, destination)


def test_scratch_service_taint_mutant_is_killed(monkeypatch):
    from mimir import access_control

    _mutate_function(
        monkeypatch, access_control.SinkGate, "_service_tier_allows",
        "and not has_untrusted_active_ingest", "and True",
    )
    with pytest.raises(AssertionError):
        test_scratch_service_sink_authorization("research", True)


@pytest.mark.parametrize("guard,before,after", [
    ("name", 'name == "scratch_exec" and category', "True and category"),
    ("category", 'name == "scratch_exec" and category == SinkCategory.SHELL_PROCESS',
     'name == "scratch_exec"'),
    ("owner", 'name == "scratch_exec" and category == SinkCategory.SHELL_PROCESS\n'
     '                    and self._selected_first_party(tool.owner)',
     'name == "scratch_exec" and category == SinkCategory.SHELL_PROCESS'),
])
def test_scratch_sink_registration_mutants_are_killed(monkeypatch, guard, before, after):
    from mimir.plugins.registry import PolicyRegistry

    _mutate_function(monkeypatch, PolicyRegistry, "freeze", before, after)
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        test_scratch_sink_adapter_registration_is_restricted(guard)


@pytest.mark.parametrize("guard,before", [
    ("name", "registered.descriptor.sink_category is not None"),
    ("name", 'tool != "scratch_exec"'),
    ("adapter", 'registered.service_sink_adapter != "worklink_scratch"'),
    ("category", "registered.descriptor.sink_category != SinkCategory.SHELL_PROCESS"),
    ("destination", 'registered.descriptor.sink_destination != "shell_process"'),
])
def test_scratch_service_sink_extension_mutants_are_killed(monkeypatch, guard, before):
    from mimir.plugins.registry import PolicyRegistrar

    _mutate_function(monkeypatch, PolicyRegistrar, "add_service_capability", before, "False")
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        test_scratch_service_extension_rejects_other_sinks(guard)


def _mutate_tool(monkeypatch, before, after):
    import inspect
    tool = scratch.scratch_exec
    source = inspect.getsource(tool.coroutine).replace("@tool\n", "", 1)
    assert before in source
    namespace = vars(scratch)
    exec(compile(source.replace(before, after, 1), "<mutant scratch_exec>", "exec"), namespace)
    mutant = namespace["scratch_exec"]
    namespace["scratch_exec"] = tool
    monkeypatch.setattr(tool, "coroutine", mutant)


@pytest.mark.asyncio
@pytest.mark.parametrize("guard,before,after", [
    ("tainted", "state.permission_has_untrusted_active_ingest(getattr(context, \"ifc_labels\", None))", "False"),
    ("unknown", "state.permission_has_untrusted_active_ingest(getattr(context, \"ifc_labels\", None))", "False"),
    ("synthesis_trigger", 'getattr(context, "trigger", None) == "saga_session_end"', "False"),
    ("synthesis_authority", 'getattr(getattr(context, "service_authority", None), "canonical", None) == "synthesis"', "False"),
    ("review", 'getattr(context, "repo_review_state", None) is not None', "False"),
    ("scope", 'getattr(context, "repo_pr_action_scope", None) is not None', "False"),
    ("retained", 'getattr(context, "retained_factory_scope", None) is not None', "False"),
    ("registry", '"repo_pr_scope_registry", "server_discovered_pr_states"', '"server_discovered_pr_states"'),
    ("discovered", '"repo_pr_scope_registry", "server_discovered_pr_states"', '"repo_pr_scope_registry"'),
    ("closed", 'getattr(turn, "_scratch_closed", False)', "False"),
])
async def test_scratch_authority_mutants_are_killed(executor, monkeypatch, guard, before, after):
    _mutate_function(monkeypatch, scratch, "_require_turn", before, after)
    # Run the *same* regression assertion under the permissive alternative.
    # It must fail, not just take a different branch or report a refusal.
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        await test_scratch_refuses_before_launch(executor, guard)


@pytest.mark.asyncio
async def test_scratch_cleanup_mutant_is_killed(executor, tmp_path, monkeypatch):
    _mutate_function(
        monkeypatch, scratch, "cleanup_scratch",
        "await asyncio.to_thread(WorkerClient.for_scratch(scratch.identifier).delete_scratch)", "pass",
    )
    with pytest.raises(AssertionError):
        await test_scratch_real_turn_finally_cleans_up(executor, tmp_path, monkeypatch, "timeout")


@pytest.mark.parametrize("placement,function,before,after", [
    ("agent_home", "scratch_path", "any(root.is_relative_to(home.resolve()) for home in homes)", "False"),
    ("stock_home", "scratch_path", "any(root.is_relative_to(home.resolve()) for home in homes)", "False"),
    ("alias", "scratch_path", "root.resolve() != root", "False"),
    ("delete_outside", "delete_scratch", "path != scratch_path(path.name)", "False"),
])
def test_scratch_placement_mutants_are_killed(tmp_path, monkeypatch, placement, function, before, after):
    _mutate_function(monkeypatch, scratch_worker, function, before, after)
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        test_scratch_placement_guard(tmp_path, monkeypatch, placement)


def test_scratch_wrong_open_parent_refused(executor):
    with pytest.raises(RuntimeError):
        fd = scratch_worker.open_scratch(executor.root.parent / str(uuid4()))
        os.close(fd)


def test_scratch_open_placement_mutant_is_killed(executor, monkeypatch):
    _mutate_function(monkeypatch, scratch_worker, "open_scratch", "path != scratch_path(path.name)", "False")
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        test_scratch_wrong_open_parent_refused(executor)


@pytest.mark.asyncio
async def test_scratch_queued_carrier_mutant_is_killed(executor, monkeypatch):
    _mutate_function(
        monkeypatch, scratch, "_require_turn", "not is_same_turn_auth_carrier(turn, context)", "False",
    )
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        await test_scratch_rechecks_after_queued_admission(executor, monkeypatch, "carrier")


@pytest.mark.parametrize("guard,before", [
    ("unselected", "not registry._selected_first_party(self.plugin)"),
    ("foreign_tool", "registered.owner != self.plugin"),
])
def test_scratch_service_extension_mutants_are_killed(monkeypatch, guard, before):
    from mimir.plugins.registry import PolicyRegistrar
    _mutate_function(monkeypatch, PolicyRegistrar, "add_service_capability", before, "False")
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        test_scratch_service_extension_is_owner_bound(guard)


@pytest.mark.parametrize("before", [
    "metadata.st_uid != 0",
    "stat.S_IMODE(metadata.st_mode) != 0o711",
    "metadata.st_uid != get_identities().worklink_uid",
    "stat.S_IMODE(metadata.st_mode) != 0o700",
])
def test_scratch_ownership_mutants_are_killed(executor, monkeypatch, before):
    _mutate_function(monkeypatch, scratch_worker, "open_scratch", before, "False")
    with pytest.raises((pytest.fail.Exception, AssertionError)):
        test_scratch_parent_and_leaf_ownership_guards(executor, monkeypatch)


@pytest.mark.parametrize("guard,before,after", [
    ("projection", "(formatting or scratch) and", "formatting and"),
    ("retirement", "(formatting or scratch) and", "formatting and"),
    ("credentials", 'in {"launch_repo_exec", "launch_review_exec", "launch_scratch"} and',
     'in {"launch_repo_exec", "launch_review_exec"} and'),
    ("timeout", "scratch and timeout_s > 300", "False"),
    ("identity", 'request["run_uid"] != get_identities().worklink_uid', "False"),
])
def test_scratch_executor_mutants_are_killed(executor, monkeypatch, guard, before, after):
    _mutate_function(monkeypatch, worker_exec, "_handle_launch", before, after)
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        test_scratch_executor_refuses_unsafe_launch(executor, guard)


def test_scratch_restriction_mutant_is_killed(tmp_path, monkeypatch):
    _mutate_function(
        monkeypatch, worker_exec, "_drop_launch_worker",
        '{"launch_repo_exec", "launch_review_exec", "launch_scratch"}',
        '{"launch_repo_exec", "launch_review_exec"}',
    )
    with pytest.raises(AssertionError):
        test_scratch_policy_and_uid_drop_order(tmp_path, monkeypatch)


@pytest.mark.asyncio
async def test_scratch_queued_taint_recheck_mutant_is_killed(executor, monkeypatch):
    _mutate_tool(monkeypatch, "            _require_turn(context, turn)", "            pass")
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        await test_scratch_rechecks_after_queued_admission(executor, monkeypatch, "taint")


@pytest.mark.asyncio
async def test_scratch_controller_material_mutant_is_killed(executor, monkeypatch):
    _mutate_tool(
        monkeypatch, "any(scrubber.contains_sensitive(value) for value in (*argv, *environment.values()))", "False",
    )
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        await test_scratch_invalid_input_refused(executor, {"argv": ("echo", "secret-forge-token")})
