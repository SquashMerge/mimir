from __future__ import annotations

import asyncio
from dataclasses import replace
from types import SimpleNamespace
from typing import Any

import pytest
from langchain.agents import create_agent
from langchain.agents.middleware import AgentMiddleware
from langchain.agents.middleware.types import ModelRequest, ModelResponse
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, SystemMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.tools import StructuredTool
from langgraph.graph import END, START, StateGraph
from langgraph.prebuilt.tool_node import ToolCallRequest
from langgraph.runtime import Runtime
from pydantic import PrivateAttr

from mimir.access_control import (
    CapabilityTier,
    OperationCatalog,
    OperationDecision,
    ServicePrincipal,
    ToolRegistry,
    build_trigger_service_principal,
    builtin_trigger_service_principal,
)
from mimir.models import AuthContext, InformationFlowLabels, InformationFlowState, SourceLabel
from mimir.tools.budget_gate import BudgetGateMiddleware
from mimir.tools.service_tool_surface import (
    ServiceToolSurfaceMiddleware,
    ServiceToolSurfaceState,
)


def auth(service: ServicePrincipal | None = None, **changes: Any) -> AuthContext:
    values = dict(
        principal=service.canonical if service else "user:admin",
        canonical_principal=service.canonical if service else "user:admin",
        roles=("service",) if service else ("admin",), event_ingress=None,
        trigger=service.trigger if service else "user_message", channel_id="test",
        interactivity=None, is_service=service is not None,
        service_authority=service, enforcement_enabled=False,
    )
    return AuthContext(**(values | changes))


def service_context(kind: str) -> AuthContext:
    capabilities = ("read_file", "memory_store")
    if kind == "code_execution":
        capabilities += (
            "shell_exec", "bash_async", "bash_jobs_list", "bash_job_output",
            "write_file", "edit_file", "send_message", "spawn_open_code", "worklink_run",
        )
    return auth(build_trigger_service_principal(
        canonical=f"poller:{kind}", trigger="poller",
        profile="research" if kind == "research" else "custom",
        tier=CapabilityTier.SCOPED_WITH_PROVENANCE if kind == "research"
        else CapabilityTier.CODE_EXECUTION,
        capabilities=capabilities, creation_path="test",
    ))


def test_tainted_poller_surface_hides_durable_mutations_but_keeps_proposal_and_scratch():
    context = service_context("code_execution")
    labels = InformationFlowLabels(sources=(SourceLabel(
        principal="external", domain="web", resource_id="poller:item",
        bridge_instance="test", sensitivity="public",
        authorized_principals=frozenset({"external"}),
    ),))
    context = replace(context, ifc_labels=labels, ifc_state=InformationFlowState(labels=labels))
    inventory = tools("memory_store", "saga_record_skill_learning", "saga_feedback",
                      "commitment_complete", "commitment_snooze", "write_file", "edit_file")
    request = ModelRequest(model=RecordingModel(), messages=[], tools=inventory,
                           runtime=Runtime(context=context))
    filtered = ServiceToolSurfaceMiddleware()._filter_request(request)
    assert [tool.name for tool in filtered.tools] == ["write_file", "edit_file"]
    assert "Available tools: write_file, edit_file." in filtered.system_message.text
    clean = replace(context, ifc_state=InformationFlowState(labels=InformationFlowLabels()))
    clean_names = [tool.name for tool in ServiceToolSurfaceMiddleware()._filter_request(
        request.override(runtime=Runtime(context=clean)),
    ).tools]
    assert "memory_store" in clean_names
    # A service with a different trigger still receives its declared tool
    # inventory; the poller-only surface rule is not an authorization bypass.
    scheduled = build_trigger_service_principal(
        canonical="scheduled:custom", trigger="scheduled_tick", profile="custom",
        tier=CapabilityTier.SCOPED_WITH_PROVENANCE,
        capabilities=("memory_store",), creation_path="test",
    )
    other = auth(scheduled, ifc_labels=labels, ifc_state=InformationFlowState(labels=labels))
    assert "memory_store" in [tool.name for tool in ServiceToolSurfaceMiddleware()._filter_request(
        request.override(runtime=Runtime(context=other)),
    ).tools]


def tools(*names: str) -> list[StructuredTool]:
    return [StructuredTool.from_function(
        lambda: "executed", name=name, description=f"Test {name}",
    ) for name in names]


INVENTORY = (
    "web_search", "fetch_url", "memory_query", "memory_get", "write_todos",
    "read_file", "memory_store", "shell_exec", "bash_jobs_list",
    "bash_job_output", "write_file", "edit_file", "send_message", "saga_feedback",
    "saga_mark_contributions", "saga_end_session", "saga_record_skill_learning",
    "saga_forget", "rebuild_index", "spawn_open_code", "worklink_run",
    "hands_read", "hands_edit", "hands_shell", "hands_python", "novel_tool",
)
OPEN = list(INVENTORY[:5])
CODE_EXECUTION = OPEN + [
    "read_file", "memory_store", "shell_exec", "bash_jobs_list",
    "bash_job_output", "write_file", "edit_file", "send_message",
]


@pytest.mark.parametrize(("granted", "denied_mode"), [("shell_exec", "async"), ("bash_async", "sync")])
@pytest.mark.asyncio
async def test_shell_modes_keep_separate_service_grants(granted, denied_mode, maintenance_git_home):
    from mimir.tools.extra import shell_exec

    service = replace(
        builtin_trigger_service_principal("heartbeat", maintenance_git_home),
        capabilities=(granted, "bash_jobs_list", "bash_job_output"),
        filesystem_read_roots=(str(maintenance_git_home.resolve()),),
    )
    context = auth(service, enforcement_enabled=True, ifc_labels=InformationFlowLabels())
    request = ModelRequest(model=RecordingModel(), messages=[], tools=[shell_exec],
                           runtime=Runtime(context=context))
    filtered = ServiceToolSurfaceMiddleware()._filter_request(request)
    assert filtered.tools == [shell_exec]
    granted_mode = "async" if granted == "bash_async" else "sync"
    assert f"Shell modes granted to this service: {granted_mode}." in filtered.system_message.text

    async def handler(call):
        return ToolMessage(content="permitted", tool_call_id=call.tool_call["id"])

    for mode, expected in ((denied_mode, "error"), (granted_mode, "success")):
        call = ToolCallRequest(
            tool_call={"name": "shell_exec", "id": "mode-check", "args": {
                "command": "git status --short", "cwd": str(maintenance_git_home), "mode": mode,
            }},
            tool=shell_exec, state=None, runtime=Runtime(context=context),
        )
        result = await BudgetGateMiddleware().awrap_tool_call(call, handler)
        assert result.status == expected, result.content
        if expected == "error":
            assert result.name == "shell_exec"


def test_selected_cultivate_restores_only_registered_code_execution_tools():
    pytest.importorskip("mimir_cultivate")
    from mimir.plugins.core import core_policy_registry, policy_scope
    from mimir.plugins.manager import load_plugins

    assert {"spawn_open_code", "worklink_run"}.isdisjoint(core_policy_registry().tools)
    selected = load_plugins(enable="cultivate").policy
    with policy_scope(selected):
        context = service_context("code_execution")
        request = ModelRequest(
            model=RecordingModel(), messages=[], tools=tools(*INVENTORY),
            runtime=Runtime(context=context),
        )
        names = [tool.name for tool in ServiceToolSurfaceMiddleware()._filter_request(request).tools]
    assert names == CODE_EXECUTION + ["spawn_open_code", "worklink_run"]


class RecordingModel(BaseChatModel):
    """Exercise real binding and ToolNode dispatch, without a provider."""

    call_name: str = "bash_exec"
    _bound: list[str] = PrivateAttr(default_factory=list)
    _seen: list[tuple[list[str], list[Any]]] = PrivateAttr(default_factory=list)

    @property
    def _llm_type(self) -> str:
        return "service-surface-test"

    def bind_tools(self, tools: list[Any], **kwargs: Any) -> RecordingModel:
        self._bound = [tool.name for tool in tools]
        return self

    def _generate(self, messages: list[Any], **kwargs: Any) -> ChatResult:
        self._seen.append((list(self._bound), list(messages)))
        response = AIMessage(content="finished") if any(
            isinstance(message, ToolMessage) for message in messages
        ) else AIMessage(content="", tool_calls=[{
            "name": self.call_name, "args": {}, "id": "hallucinated",
            "type": "tool_call",
        }])
        return ChatResult(generations=[ChatGeneration(message=response)])

    async def _agenerate(self, messages: list[Any], **kwargs: Any) -> ChatResult:
        return self._generate(messages, **kwargs)


def test_surface_state_accepts_parallel_last_value_writes():
    builder = StateGraph(ServiceToolSurfaceState)
    builder.add_node("first", lambda _state: {"service_tool_surface_names": ["first"]})
    builder.add_node("second", lambda _state: {"service_tool_surface_names": ["second"]})
    builder.add_edge(START, "first")
    builder.add_edge(START, "second")
    builder.add_edge("first", END)
    builder.add_edge("second", END)

    result = builder.compile().invoke({"messages": []})

    assert result["service_tool_surface_names"] in (["first"], ["second"])


@pytest.mark.asyncio
async def test_parallel_service_subagents_keep_parent_surface_private():
    from deepagents import create_deep_agent
    from deepagents.backends import StateBackend

    from mimir._deepagents_patches import install_deepagents_grep_context_tool
    from mimir._deepagents_subagent_auth import install_subagent_auth_context_patch

    parent_states: list[list[str] | None] = []

    class _CaptureParentSurface(AgentMiddleware):
        def before_model(self, state, runtime):  # noqa: ARG002
            names = state.get("service_tool_surface_names")
            parent_states.append(list(names) if names is not None else None)

    class _ParallelTaskModel(BaseChatModel):
        _child_completions: list[str] = PrivateAttr(default_factory=list)
        _parent_surfaces: list[list[str]] = PrivateAttr(default_factory=list)
        _children_seen_on_resume: list[int] = PrivateAttr(default_factory=list)

        @property
        def _llm_type(self) -> str:
            return "parallel-service-subagent-test"

        def bind_tools(self, tools: list[Any], **kwargs: Any):  # noqa: ARG002
            return self

        def _response(self, messages: list[Any]) -> ChatResult:
            human_text = next(
                (message.text for message in messages if message.type == "human"), "",
            )
            if human_text in {"child one", "child two"}:
                self._child_completions.append(human_text)
                response = AIMessage(content=f"completed {human_text}")
            else:
                system = next(message.text for message in messages if message.type == "system")
                marker = "Available tools: "
                surface = system.split(marker, 1)[1].split(".", 1)[0].split(", ")
                self._parent_surfaces.append(surface)
                task_results = [
                    message for message in messages
                    if isinstance(message, ToolMessage) and message.tool_call_id.startswith("task-")
                ]
                invalid_results = [
                    message for message in messages
                    if isinstance(message, ToolMessage) and message.tool_call_id == "parent-invalid"
                ]
                if invalid_results:
                    response = AIMessage(content="parent done")
                elif task_results:
                    self._children_seen_on_resume.append(len(self._child_completions))
                    response = AIMessage(content="", tool_calls=[{
                        "name": "parent_missing", "args": {}, "id": "parent-invalid",
                        "type": "tool_call",
                    }])
                else:
                    response = AIMessage(content="", tool_calls=[
                        {
                            "name": "task",
                            "args": {"description": "child one", "subagent_type": "worker"},
                            "id": "task-one", "type": "tool_call",
                        },
                        {
                            "name": "task",
                            "args": {"description": "child two", "subagent_type": "worker"},
                            "id": "task-two", "type": "tool_call",
                        },
                    ])
            return ChatResult(generations=[ChatGeneration(message=response)])

        def _generate(self, messages: list[Any], **kwargs: Any) -> ChatResult:
            return self._response(messages)

        async def _agenerate(self, messages: list[Any], **kwargs: Any) -> ChatResult:
            await asyncio.sleep(0)
            return self._response(messages)

    model = _ParallelTaskModel()
    install_subagent_auth_context_patch()
    install_deepagents_grep_context_tool()
    agent = create_deep_agent(
        model=model,
        tools=tools("web_search"),
        backend=StateBackend(),
        middleware=[_CaptureParentSurface(), ServiceToolSurfaceMiddleware()],
        subagents=[{
            "name": "worker",
            "description": "service surface test child",
            "system_prompt": "Complete the delegated task.",
            "tools": tools("memory_query"),
            "middleware": [ServiceToolSurfaceMiddleware()],
        }],
        context_schema=AuthContext,
    )

    result = await agent.ainvoke(
        {"messages": [{"role": "user", "content": "delegate both children"}]},
        context=service_context("research"),
    )

    assert sorted(model._child_completions) == ["child one", "child two"]
    assert model._children_seen_on_resume == [2]
    assert parent_states[0] == []
    assert parent_states[1] == model._parent_surfaces[0]
    assert "web_search" in parent_states[1]
    assert "memory_query" not in parent_states[1]
    error = next(
        message for message in result["messages"]
        if isinstance(message, ToolMessage) and message.tool_call_id == "parent-invalid"
    )
    assert error.content == (
        "Error: parent_missing is not a valid tool. Available tools: "
        + ", ".join(model._parent_surfaces[0]) + "."
    )


@pytest.mark.parametrize("kind", ["research", "code_execution", "admin"])
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_real_graph_surface_and_unknown_tool_listing(kind, asynchronous):
    model = RecordingModel()
    graph = create_agent(
        model, tools=tools(*INVENTORY), system_prompt="Original instructions.",
        middleware=[ServiceToolSurfaceMiddleware()], context_schema=AuthContext,
    )
    context = auth() if kind == "admin" else service_context(kind)
    inputs = {"messages": [{"role": "user", "content": "Do the task"}]}
    result = (await graph.ainvoke(inputs, context=context) if asynchronous
              else graph.invoke(inputs, context=context))
    expected = list(INVENTORY) if kind == "admin" else OPEN + ["read_file", "memory_store"]
    if kind == "code_execution":
        expected = CODE_EXECUTION
    assert len(model._seen) == 2
    for bound, messages in model._seen:
        assert bound == expected
        prompt = messages[0].text
        assert prompt.startswith("Original instructions.")
        if kind == "admin":
            assert prompt == "Original instructions."
        else:
            assert f"Available tools: {', '.join(expected)}." in prompt
            unavailable = (
                "bash_exec, execute, replace_file." if kind == "code_execution" else
                "shell_exec, bash_exec, bash_jobs_list, bash_job_output, "
                "execute, write_file, edit_file, replace_file, send_message."
            )
            assert f"Unavailable common shell/background/file-write/reply tools: {unavailable}" in prompt
            # Providers may flatten text blocks with no inserted separator.
            flattened = "".join(block["text"] for block in messages[0].content)
            assert flattened.startswith(
                "Original instructions.\n\nService tool availability for this turn:\n"
            )
    error = next(message for message in result["messages"] if isinstance(message, ToolMessage))
    assert error.status == "error"
    assert error.tool_call_id == "hallucinated"
    if kind == "admin":
        assert "hands_shell" in error.content
    else:
        assert error.content == (
            "Error: bash_exec is not a valid tool. Available tools: "
            + ", ".join(expected) + "."
        )


@pytest.mark.usefixtures("middleware_event_logger")
@pytest.mark.parametrize("kind", ["research", "code_execution"])
@pytest.mark.parametrize("enforce", [False, True], ids=["shadow", "enforced"])
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_real_graph_surface_before_gate_preserves_invalid_name_listing(
    monkeypatch, kind, enforce, asynchronous,
):
    registry = ToolRegistry()
    monkeypatch.setattr("mimir.tools.budget_gate.get_tool_registry", lambda: registry)
    model = RecordingModel()
    graph = create_agent(
        model, tools=tools(*INVENTORY), system_prompt="Original instructions.",
        middleware=[ServiceToolSurfaceMiddleware(), BudgetGateMiddleware()],
        context_schema=AuthContext,
    )
    context = replace(service_context(kind), enforcement_enabled=enforce)
    inputs = {"messages": [{"role": "user", "content": "Do the task"}]}
    result = (await graph.ainvoke(inputs, context=context) if asynchronous
              else graph.invoke(inputs, context=context))
    expected = CODE_EXECUTION if kind == "code_execution" else OPEN + ["read_file", "memory_store"]
    assert len(model._seen) == 2
    for bound, messages in model._seen:
        assert bound == expected
        assert f"Available tools: {', '.join(bound)}." in messages[0].text
    errors = [message for message in result["messages"] if isinstance(message, ToolMessage)]
    assert len(errors) == 1
    assert errors[0].name == "bash_exec"
    assert errors[0].tool_call_id == "hallucinated"
    assert errors[0].status == "error"
    # If BudgetGate is outermost, enforcement refuses this unregistered tool
    # before the surface middleware can supply the filtered recovery list.
    assert errors[0].content == (
        "Error: bash_exec is not a valid tool. Available tools: "
        + ", ".join(expected) + "."
    )


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_per_request_filtering_preserves_requests_and_prompt_blocks(asynchronous):
    middleware = ServiceToolSurfaceMiddleware()
    system = SystemMessage(content=[{"type": "text", "text": "cached instructions"}],
                           additional_kwargs={"keep": "metadata"})
    inventory = tools(*INVENTORY)
    contexts = [service_context("research"), auth(), service_context("code_execution")]

    async def run(context):
        request = ModelRequest(model=RecordingModel(), messages=[], tools=inventory,
                               system_message=system, runtime=Runtime(context=context))
        captured = []

        def handler(filtered):
            captured.append(filtered)
            return ModelResponse(result=[AIMessage(content="ok")])

        async def ahandler(filtered):
            await asyncio.sleep(0)
            return handler(filtered)

        response = (await middleware.awrap_model_call(request, ahandler) if asynchronous
                    else middleware.wrap_model_call(request, handler))
        filtered = captured[0]
        assert request.tools is inventory and request.system_message is system
        assert len(system.content) == 1
        if not context.is_service:
            assert filtered is request
            assert isinstance(response, ModelResponse)
        else:
            assert filtered.system_message.content[0] == system.content[0]
            assert filtered.system_message.additional_kwargs == system.additional_kwargs
            assert response.command.update["service_tool_surface_names"] == [t.name for t in filtered.tools]
        return [t.name for t in filtered.tools]

    results = await asyncio.gather(*(run(context) for context in contexts))
    assert results == [OPEN + ["read_file", "memory_store"], list(INVENTORY),
                       CODE_EXECUTION]


@pytest.mark.parametrize("context", [
    auth(is_service=True),
    auth(ServicePrincipal(canonical="forged", trigger="poller"), event_ingress="http"),
    SimpleNamespace(is_service=True, roles=("admin",)),
    {"is_service": True, "roles": ["admin"]},
])
def test_untrusted_service_fails_closed(context):
    request = ModelRequest(model=RecordingModel(), messages=[], tools=tools(*INVENTORY),
                           runtime=Runtime(context=context))
    captured = []
    ServiceToolSurfaceMiddleware().wrap_model_call(
        request, lambda filtered: captured.append(filtered) or ModelResponse(result=[]),
    )
    assert captured[0].tools == []
    assert "Available tools: (none)." in captured[0].system_message.text


def test_core_synthesis_policy_excludes_task_tool_families():
    from mimir.plugins.core import core_policy_registry
    from mimir.tools.service_tool_surface import synthesis_tool_names

    names = synthesis_tool_names(core_policy_registry())
    assert names == {
        "memory_get", "get_turn", "write_file", "saga_feedback", "saga_end_session",
    }
    assert not names.intersection({
        "repo_checkout", "pr_checks", "pull_request_read", "worklink_run",
        "shell_exec", "send_message", "operator_alert", "task",
    })
    assert not any(name.startswith(("repo_", "pr_", "worklink_")) for name in names)


@pytest.mark.parametrize("enforce", [False, True])
def test_synthesis_surface_matches_session_boundary_gate(tmp_path, monkeypatch, enforce):
    service = builtin_trigger_service_principal("session-boundary", tmp_path)
    catalog = OperationCatalog()
    catalog.register_operation("explicit_open", OperationDecision.OPEN)
    monkeypatch.setattr("mimir.tools.service_tool_surface.get_operation_catalog", lambda: catalog)
    candidates = (
        "memory_query", "file_search", "read_file", "commitment_list",
        "write_todos", "memory_get", "saga_feedback", "saga_end_session",
        "write_file", "get_turn", "explicit_open",
    )
    request = ModelRequest(
        model=RecordingModel(), messages=[], tools=tools(*candidates),
        runtime=Runtime(context=auth(service, enforcement_enabled=enforce)),
    )
    filtered = ServiceToolSurfaceMiddleware()._filter_request(request)
    expected = [
        "memory_get", "saga_feedback", "saga_end_session",
        "write_file", "get_turn",
    ]
    assert [t.name for t in filtered.tools] == expected
    availability = filtered.system_message.text.split("Available tools: ", 1)[1]
    assert availability.split(".\n", 1)[0] == ", ".join(expected)

    stripped_service = replace(service, readable_domains=(), sink_destinations=())
    stripped_request = request.override(runtime=Runtime(context=auth(
        stripped_service, enforcement_enabled=enforce,
    )))
    stripped = ServiceToolSurfaceMiddleware()._filter_request(stripped_request)
    # Mutation guard: dropping the catalog/resource intersection must fail this
    # exact assertion, even though all of these tools retain profile capabilities.
    assert [t.name for t in stripped.tools] == ["memory_get"]
    assert "Available tools: memory_get." in stripped.system_message.text

    # Catalog OPEN cannot widen the fixed synthesis ceiling.
    open_granted_service = replace(
        stripped_service, capabilities=(*stripped_service.capabilities, "explicit_open"),
    )
    opened = ServiceToolSurfaceMiddleware()._filter_request(request.override(
        runtime=Runtime(context=auth(open_granted_service, enforcement_enabled=enforce)),
    ))
    assert [t.name for t in opened.tools] == ["memory_get"]

    # Argument authorization remains the gate's job; the synthesis surface is
    # narrower still and does not expose read_file or extra OPEN grants.
    for name in ("memory_query", "file_search", "commitment_list", "write_todos", "explicit_open"):
        decision = ToolRegistry().authorize_tool(
            name, auth(service, enforcement_enabled=enforce), enforce=enforce,
        )
        assert decision.allowed is False
        assert decision.reason == "session_boundary_capability_denied"


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("name", [
    "repo_checkout", "pr_checks", "pull_request_read", "operator_alert",
    "send_message", "shell_exec", "worklink_run", "task", "unknown_tool",
])
async def test_synthesis_refuses_registered_task_calls_before_execution(
    tmp_path, asynchronous, name,
):
    service = builtin_trigger_service_principal("session-boundary", tmp_path)
    request = ToolCallRequest(
        tool_call={"name": name, "args": {}, "id": "task-call", "type": "tool_call"},
        tool=tools(name)[0],
        # A stale/full observational inventory cannot authorize dispatch.
        state={"service_tool_surface_names": [name, "memory_get"]},
        runtime=Runtime(context=auth(service)),
    )
    executed = []

    def handler(actual):
        executed.append(actual)
        return ToolMessage(content="executed", tool_call_id="task-call")

    async def ahandler(actual):
        return handler(actual)

    middleware = ServiceToolSurfaceMiddleware()
    result = (await middleware.awrap_tool_call(request, ahandler) if asynchronous else
              middleware.wrap_tool_call(request, handler))
    assert executed == []
    assert result.status == "error"
    assert result.content == (
        f"Error: {name} is not a valid tool. Available tools: memory_get."
    )


def test_synthesis_trigger_ceiling_survives_broadened_service_grants(tmp_path):
    service = builtin_trigger_service_principal("session-boundary", tmp_path)
    service = replace(
        service, authority_profile="",
        capabilities=(*service.capabilities, "read_file", "send_message"),
        readable_domains=(*service.readable_domains, "filesystem"),
        sink_destinations=(*service.sink_destinations, "message"),
    )
    request = ModelRequest(
        model=RecordingModel(), messages=[],
        tools=tools("memory_get", "read_file", "send_message", "web_search"),
        runtime=Runtime(context=auth(service)),
    )
    assert [t.name for t in ServiceToolSurfaceMiddleware()._filter_request(request).tools] == [
        "memory_get",
    ]


@pytest.mark.parametrize("context", [
    auth(trigger="saga_session_end"),
    {"trigger": "saga_session_end"},
])
def test_synthesis_missing_service_carrier_does_not_expose_task_tools(context):
    request = ModelRequest(
        model=RecordingModel(), messages=[], tools=tools(*INVENTORY),
        runtime=Runtime(context=context),
    )
    assert ServiceToolSurfaceMiddleware()._filter_request(request).tools == []


@pytest.mark.usefixtures("middleware_event_logger")
@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("enforce", [False, True])
async def test_synthesis_memory_write_still_obeys_untrusted_ingest(
    tmp_path, monkeypatch, asynchronous, enforce,
):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    service = builtin_trigger_service_principal("session-boundary", tmp_path)
    labels = InformationFlowLabels(sources=(SourceLabel(
        principal="external", domain="web", resource_id="external-pr-comment",
        bridge_instance="test", sensitivity="public",
        authorized_principals=frozenset({"external"}),
        integrity="untrusted", integrity_effect="active_ingest",
    ),))
    context = auth(
        service, channel_id="poller:github-activity", enforcement_enabled=enforce,
        ifc_labels=labels, ifc_state=InformationFlowState(labels=labels),
    )
    write = tools("write_file")[0]
    surface = ServiceToolSurfaceMiddleware()
    model_request = ModelRequest(
        model=RecordingModel(), messages=[], tools=[write],
        runtime=Runtime(context=context),
    )
    assert [t.name for t in surface._filter_request(model_request).tools] == ["write_file"]
    request = ToolCallRequest(
        tool_call={"name": "write_file", "id": "capture", "type": "tool_call",
                   "args": {"file_path": "memory/channels/poller:github-activity/session.md",
                            "content": "untrusted note"}},
        tool=write, state={}, runtime=Runtime(context=context),
    )
    executed = []

    def handler(actual):
        executed.append(actual)
        return ToolMessage(content="written", tool_call_id="capture")

    async def ahandler(actual):
        return handler(actual)

    gate = BudgetGateMiddleware()

    async def agate(actual):
        return await gate.awrap_tool_call(actual, ahandler)

    result = (await surface.awrap_tool_call(request, agate) if asynchronous else
              surface.wrap_tool_call(request, lambda actual: gate.wrap_tool_call(actual, handler)))
    assert executed == []
    assert result.status == "error"
    assert "untrusted" in result.content


def test_non_synthesis_surface_keeps_open_and_resource_checks(monkeypatch):
    catalog = OperationCatalog()
    catalog.register_operation("explicit_open", OperationDecision.OPEN)
    monkeypatch.setattr("mimir.tools.service_tool_surface.get_operation_catalog", lambda: catalog)
    service = service_context("research").service_authority
    candidates = ("memory_query", "file_search", "read_file", "memory_store",
                  "send_message", "explicit_open")

    def surface(principal):
        request = ModelRequest(
            model=RecordingModel(), messages=[], tools=tools(*candidates),
            runtime=Runtime(context=auth(principal)),
        )
        return [t.name for t in ServiceToolSurfaceMiddleware()._filter_request(request).tools]

    assert surface(service) == ["memory_query", "read_file", "memory_store", "explicit_open"]
    assert surface(replace(service, readable_domains=())) == [
        "memory_query", "memory_store", "explicit_open",
    ]
    granted = replace(service, capabilities=(*service.capabilities, "send_message"),
                      sink_destinations=("message",))
    assert "send_message" in surface(granted)
    assert "send_message" not in surface(replace(granted, sink_destinations=()))


def test_dictionary_tool_schemas_and_empty_synthesis_prompt():
    inventory = [
        {"type": "function", "function": {"name": "web_search"}},
        {"name": "memory_query"}, {"type": "provider_specific"},
        {"name": "write_file"},
    ]
    request = ModelRequest(model=RecordingModel(), messages=[], tools=inventory,
                           runtime=Runtime(context=service_context("research")))
    filtered = ServiceToolSurfaceMiddleware()._filter_request(request)
    assert filtered.tools == inventory[:2]
    assert "Available tools: web_search, memory_query." in filtered.system_message.text


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_same_graph_recomputes_surface_between_invocations(asynchronous):
    model = RecordingModel()
    graph = create_agent(model, tools=tools(*INVENTORY),
                         middleware=[ServiceToolSurfaceMiddleware()])
    contexts = [auth(), service_context("research"), service_context("code_execution")]
    for context in contexts:
        inputs = {"messages": [{"role": "user", "content": "run"}]}
        if asynchronous:
            await graph.ainvoke(inputs, context=context)
        else:
            graph.invoke(inputs, context=context)
    assert [names for names, _ in model._seen[::2]] == [
        list(INVENTORY), OPEN + ["read_file", "memory_store"],
        CODE_EXECUTION,
    ]


@pytest.mark.parametrize("kind", ["research", "code_execution"])
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_real_deepagents_builtin_write_visibility(kind, asynchronous):
    from deepagents import create_deep_agent
    from deepagents.backends import StateBackend

    model = RecordingModel()
    graph = create_deep_agent(
        model=model, tools=[], backend=StateBackend(),
        middleware=[ServiceToolSurfaceMiddleware()], context_schema=AuthContext,
    )
    inputs = {"messages": [{"role": "user", "content": "Do the task"}]}
    context = service_context(kind)
    result = (await graph.ainvoke(inputs, context=context) if asynchronous
              else graph.invoke(inputs, context=context))
    assert len(model._seen) == 2
    for bound, messages in model._seen:
        assert "read_file" in bound
        assert ("write_file" in bound) == (kind == "code_execution")
        assert ("edit_file" in bound) == (kind == "code_execution")
        assert f"Available tools: {', '.join(bound)}." in messages[0].text
    error = next(message for message in result["messages"] if isinstance(message, ToolMessage))
    assert error.content == (
        "Error: bash_exec is not a valid tool. Available tools: "
        + ", ".join(model._seen[0][0]) + "."
    )


def test_current_request_inventory_is_filtered_not_widened():
    middleware = ServiceToolSurfaceMiddleware()
    context = service_context("code_execution")
    for inventory, expected in (
        (tools("web_search", "spawn_open_code"), ["web_search"]),
        (tools("memory_get"), ["memory_get"]),
        ([], []),
    ):
        request = ModelRequest(model=RecordingModel(), messages=[], tools=inventory,
                               runtime=Runtime(context=context))
        filtered = middleware._filter_request(request)
        assert [tool.name for tool in filtered.tools] == expected
        assert set(expected) <= {tool.name for tool in inventory}
        listed = ", ".join(expected) or "(none)"
        assert f"Available tools: {listed}." in filtered.system_message.text


@pytest.mark.parametrize("model,name", [
    ("claude-code:sonnet", "spawn_claude_code"),
    ("codex-plus:test", "spawn_open_code"),
])
def test_selected_spawn_binds_authorized_workspace_and_artifact_paths(monkeypatch, tmp_path, model, name):
    pytest.importorskip("mimir_cultivate")
    from mimir.plugins.core import policy_scope
    from mimir.plugins.manager import load_plugins
    from mimir.tools.budget_gate import _request_with_resolved_spawn_paths

    monkeypatch.setenv("MIMIR_MODEL_SPEC", model)
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    for entry in ("repos", "artifacts"):
        (tmp_path / entry).mkdir()
    selected = load_plugins(enable="cultivate").policy
    with policy_scope(selected):
        service = build_trigger_service_principal(
            canonical="poller:spawn-paths", trigger="poller", profile="custom",
            tier=CapabilityTier.CODE_EXECUTION, capabilities=(name,), creation_path="test",
        )
        assert service.sink_policy_for(name).adapter == "spawn_workspace"
        request = ToolCallRequest(
            tool_call={"name": name, "args": {"cwd": "repos", "artifact_root": "artifacts"},
                       "id": "paths", "type": "tool_call"},
            tool=None, state=None, runtime=Runtime(context=auth(service)),
        )
        resolved = _request_with_resolved_spawn_paths(request, name, auth(service))
    assert resolved.tool_call["args"] == {
        "cwd": str(tmp_path / "repos"), "artifact_root": str(tmp_path / "artifacts"),
    }


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_registered_hidden_tool_still_reaches_handler(asynchronous):
    middleware = ServiceToolSurfaceMiddleware()
    tool = tools("memory_store")[0]
    request = ToolCallRequest(
        tool_call={"name": tool.name, "args": {}, "id": "direct", "type": "tool_call"},
        tool=tool, state={"service_tool_surface_names": []},
        runtime=Runtime(context=service_context("research")),
    )
    called = []

    def handler(actual):
        called.append(actual)
        return ToolMessage(content="gate response", tool_call_id="direct")

    async def ahandler(actual):
        return handler(actual)

    response = (await middleware.awrap_tool_call(request, ahandler) if asynchronous
                else middleware.wrap_tool_call(request, handler))
    assert called == [request]
    assert response.content == "gate response"


@pytest.mark.asyncio
@pytest.mark.usefixtures("middleware_event_logger")
@pytest.mark.parametrize("model,name", [
    ("claude-code:sonnet", "spawn_claude_code"), ("codex-plus:test", "spawn_open_code"),
])
@pytest.mark.parametrize("field", ["cwd", "artifact_root"])
@pytest.mark.parametrize("destination,root_allowed", [
    ("home", True), ("writable", True), ("readonly", False), ("escape", False),
])
async def test_selected_spawn_root_authorization_does_not_grant_service_execution(
    tmp_path, monkeypatch, model, name, field, destination, root_allowed,
):
    pytest.importorskip("mimir_cultivate")
    from mimir.plugins.core import policy_scope
    from mimir.plugins.manager import load_plugins
    from mimir.access_control import _SERVICE_SINK_ADAPTERS, _sink_adapter_admits

    roots = {key: tmp_path / key for key in ("home", "writable", "readonly", "outside")}
    for root in roots.values():
        root.mkdir()
    roots["escape"] = roots["home"] / "escape"
    roots["escape"].symlink_to(roots["outside"], target_is_directory=True)
    monkeypatch.setenv("MIMIR_MODEL_SPEC", model)
    monkeypatch.setenv("MIMIR_HOME", str(roots["home"]))
    monkeypatch.setenv("MIMIR_FILE_TOOL_ROOTS", f"{roots['writable']}:rw,{roots['readonly']}:ro")
    selected = load_plugins(enable="cultivate").policy
    executed = []
    decisions = []
    registry = ToolRegistry()
    authorize = registry.authorize_tool

    def record_authorization(*args, **kwargs):
        decision = authorize(*args, **kwargs)
        decisions.append(decision)
        return decision

    monkeypatch.setattr(registry, "authorize_tool", record_authorization)
    monkeypatch.setattr("mimir.tools.budget_gate.get_tool_registry", lambda: registry)
    with policy_scope(selected):
        service = build_trigger_service_principal(
            canonical="poller:spawn-destinations", trigger="poller", profile="custom",
            tier=CapabilityTier.CODE_EXECUTION, capabilities=(name,), creation_path="test",
            policy=selected,
        )
        arguments = {"prompt": "implement", "cwd": str(roots["home"]),
                     "artifact_root": str(roots["home"] / "artifacts")}
        arguments[field] = str(roots[destination])
        labels = InformationFlowLabels()
        context = auth(
            service, enforcement_enabled=True, ifc_labels=labels,
            ifc_state=InformationFlowState(labels=labels),
        )
        bound = service.sink_policy_for(name)
        assert bound.adapter == "spawn_workspace"
        targets = selected.tools[name].descriptor.sink_target_extractor(name, arguments, context)
        assert len(targets) == 2
        admitted = [
            _sink_adapter_admits(
                _SERVICE_SINK_ADAPTERS[bound.adapter], target, bound.destination,
                service, auth_context=context,
            )
            for target in targets
        ]
        assert all(admitted) is root_allowed
        assert admitted[0 if field == "cwd" else 1] is root_allowed
        request = ToolCallRequest(
            tool_call={"name": name, "args": arguments, "id": "spawn-roots", "type": "tool_call"},
            tool=None, state=None,
            runtime=Runtime(context=context),
        )

        async def handler(actual):
            executed.append(actual.tool_call["args"])
            return ToolMessage(content="accepted", tool_call_id="spawn-roots", name=name)

        response = await BudgetGateMiddleware().awrap_tool_call(request, handler)
    # A writable root is not service execution authority. Preserve the strict
    # multi-target admission refusal even when both bound roots are writable.
    assert executed == []
    assert response.status == "error"
    assert decisions[-1].allowed is False
    assert decisions[-1].reason == "sink_target_required"


@pytest.mark.parametrize("model,name", [
    ("claude-code:sonnet", "spawn_claude_code"), ("codex-plus:test", "spawn_open_code"),
])
@pytest.mark.parametrize("profile,grant", [("custom", True), ("custom", False), ("github", False)])
def test_selected_spawn_service_surface_requires_explicit_nonreview_grant(
    monkeypatch, model, name, profile, grant,
):
    pytest.importorskip("mimir_cultivate")
    from mimir.plugins.core import policy_scope
    from mimir.plugins.manager import load_plugins

    monkeypatch.setenv("MIMIR_MODEL_SPEC", model)
    selected = load_plugins(enable="cultivate").policy
    with policy_scope(selected):
        service = build_trigger_service_principal(
            canonical="poller:spawn-surface", trigger="poller", profile=profile,
            tier=CapabilityTier.CODE_EXECUTION, capabilities=(name,) if grant else (),
            creation_path="test", policy=selected,
        )
        request = ModelRequest(
            model=RecordingModel(), messages=[], tools=[selected.tools[name].factory()],
            runtime=Runtime(context=auth(service)),
        )
        filtered = ServiceToolSurfaceMiddleware(policy=selected)._filter_request(request)
    assert [tool.name for tool in filtered.tools] == ([name] if grant else [])
    assert f"Available tools: {name if grant else '(none)'}." in filtered.system_message.text


@pytest.mark.asyncio
@pytest.mark.usefixtures("middleware_event_logger")
@pytest.mark.parametrize("model,name", [
    ("claude-code:sonnet", "spawn_claude_code"), ("codex-plus:test", "spawn_open_code"),
])
@pytest.mark.parametrize("role,tainted,allowed", [
    ("admin", False, True), ("user", False, False), ("admin", True, False),
])
async def test_selected_spawn_gate_enforces_admin_and_write_integrity(
    tmp_path, monkeypatch, model, name, role, tainted, allowed,
):
    pytest.importorskip("mimir_cultivate")
    from mimir.plugins.core import policy_scope
    from mimir.plugins.manager import load_plugins
    from tests.test_plugin_policy_parity import _context

    monkeypatch.setenv("MIMIR_MODEL_SPEC", model)
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    selected = load_plugins(enable="cultivate").policy
    arguments = {"prompt": "implement", "cwd": str(tmp_path)}
    context = replace(_context(role, tainted), enforcement_enabled=True)
    request = ToolCallRequest(
        tool_call={"name": name, "args": arguments, "id": "spawn-admin", "type": "tool_call"},
        tool=None, state=None, runtime=Runtime(context=context),
    )
    executed = []

    async def handler(actual):
        executed.append(actual.tool_call["args"])
        return ToolMessage(content="accepted", tool_call_id="spawn-admin", name=name)

    with policy_scope(selected):
        response = await BudgetGateMiddleware().awrap_tool_call(request, handler)
    assert bool(executed) is allowed
    if allowed:
        assert executed == [arguments]
        assert response.content == "accepted"
    else:
        assert response.status == "error"
        if tainted:
            from mimir.access_control import _tainted_write_refusal

            assert str(response.content).startswith(_tainted_write_refusal())
        else:
            assert "admin identity" in str(response.content)


@pytest.mark.usefixtures("middleware_event_logger")
@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("enforce", [False, True], ids=["shadow", "enforced"])
async def test_real_budget_gate_shadow_decision_and_enforced_hidden_tool_denial(monkeypatch, asynchronous, enforce):
    # Capture real policy decisions without replacing authorization. Visibility
    # does not alter shadow compatibility; enforcement must stop direct calls.
    registry = ToolRegistry()
    monkeypatch.setattr("mimir.tools.budget_gate.get_tool_registry", lambda: registry)
    decisions = []
    authorize_tool = registry.authorize_tool

    def capture_authorization(*args, **kwargs):
        decision = authorize_tool(*args, **kwargs)
        decisions.append(decision)
        return decision

    monkeypatch.setattr(registry, "authorize_tool", capture_authorization)
    context = auth(ServicePrincipal(canonical="poller:limited", trigger="poller"),
                   enforcement_enabled=enforce)
    tool = tools("memory_store")[0]
    surface = ServiceToolSurfaceMiddleware()
    model_request = ModelRequest(model=RecordingModel(), messages=[], tools=[tool],
                                 runtime=Runtime(context=context))
    assert surface._filter_request(model_request).tools == []
    request = ToolCallRequest(
        tool_call={"name": tool.name, "args": {}, "id": "direct", "type": "tool_call"},
        tool=tool, state={"service_tool_surface_names": []}, runtime=Runtime(context=context),
    )
    gate = BudgetGateMiddleware()
    executed = []

    def execute(actual):
        executed.append(actual)
        return ToolMessage(content="executed", tool_call_id="direct", name=tool.name)

    async def aexecute(actual):
        return execute(actual)

    async def agate(actual):
        return await gate.awrap_tool_call(actual, aexecute)

    result = (await surface.awrap_tool_call(request, agate) if asynchronous else
              surface.wrap_tool_call(request, lambda actual: gate.wrap_tool_call(actual, execute)))
    assert len(decisions) == 1
    decision = decisions[0]
    assert decision.tool_name == "memory_store"
    assert decision.decision == OperationDecision.ADMIN_REQUIRED
    assert decision.reason == "admin_required"
    assert decision.would_block is True
    assert decision.allowed is (not enforce)
    assert decision.is_shadow_decision is (not enforce)
    assert decision.enforcement_enabled is enforce
    if enforce:
        assert executed == []
        assert result.status == "error"
    else:
        assert len(executed) == 1
        assert executed[0].tool_call["name"] == "memory_store"
        assert result.status == "success"
        assert result.content == "executed"
    assert result.tool_call_id == "direct"
