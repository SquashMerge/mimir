"""Per-request service tool visibility and synthesis-only dispatch boundary.

Install after service tool providers but before BudgetGateMiddleware so unknown
names get the bound inventory, while registered calls still reach the gate.
The gate's own model-surface filter is ACP-only, not a service-turn modifier.
Synthesis additionally refuses task calls here, even in shadow mode.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Annotated, Any

from langchain.agents.middleware import AgentMiddleware, AgentState
from langchain.agents.middleware.types import (
    ExtendedModelResponse,
    ModelRequest,
    ModelResponse,
    PrivateStateAttr,
)
from langchain_core.messages import SystemMessage, ToolMessage
from langgraph.prebuilt.tool_node import ToolCallRequest
from langgraph.types import Command
from typing_extensions import NotRequired

from mimir.access_control import (
    OperationDecision,
    _live_untrusted_active_ingest,
    get_operation_catalog,
    get_trusted_service_from_auth_context,
    service_can_invoke_operation,
)
from mimir.models import AuthContext

# These operations have no scratch/proposal destination argument. Unlike file
# writes (which can target turn scratch), they cannot succeed after ingest.
_TAINTED_DURABLE_TOOLS = frozenset({
    "memory_store", "saga_feedback", "saga_mark_contributions",
    "saga_end_session", "saga_forget", "saga_record_skill_learning",
    "commitment_complete", "commitment_snooze", "commitment_dismiss",
})


def synthesis_tool_names(policy: Any = None) -> frozenset[str]:
    """One runtime-policy ceiling for synthesis binding, dispatch and prompts.

    Plugin-declared session-boundary extensions belong to this ceiling; grants
    inherited from the preceding session's task do not.
    """
    from mimir.plugins.core import selected_policy_registry

    selected = policy if policy is not None else selected_policy_registry()
    return selected.profiles["session-boundary"].capabilities


def _is_synthesis(context: Any) -> bool:
    trigger = (context.get("trigger") if isinstance(context, dict)
               else getattr(context, "trigger", None))
    return trigger == "saga_session_end"


def _latest_surface(_current: list[str], update: list[str]) -> list[str]:
    return update


class ServiceToolSurfaceState(AgentState):
    service_tool_surface_names: Annotated[
        NotRequired[list[str]], PrivateStateAttr, _latest_surface,
    ]


def _is_service(context: Any) -> bool:
    # A malformed service carrier must not take the interactive passthrough.
    return bool(
        context.get("is_service", False) if isinstance(context, dict)
        else getattr(context, "is_service", False)
    )


def _tool_name(tool: Any) -> str:
    if isinstance(tool, dict):
        return tool.get("name") or tool.get("function", {}).get("name", "")
    return getattr(tool, "name", "")


class ServiceToolSurfaceMiddleware(AgentMiddleware):
    """Hide unavailable operations and refuse synthesis task calls in both modes."""

    state_schema = ServiceToolSurfaceState

    def __init__(self, policy: Any = None) -> None:
        super().__init__()
        self._policy = policy

    def _plugin_available(self, name: str, service: Any) -> bool:
        if self._policy is None or service is None:
            return False
        declared = self._policy.tools.get(name)
        if declared is None or declared.owner == "core" or declared.factory is None:
            return False
        descriptor = declared.descriptor
        return descriptor is not None and service_can_invoke_operation(
            service, name, policy=self._policy,
        )

    def _available(self, name: str, service: Any, context: Any, catalog: Any) -> bool:
        if self._policy is not None:
            declared = self._policy.tools.get(name)
            if declared is not None and declared.owner != "core":
                return self._plugin_available(name, service)
        operations = ("shell_exec", "bash_async") if name == "shell_exec" else (name,)
        return catalog.get_decision(name, context) == OperationDecision.OPEN or any(
            service_can_invoke_operation(service, operation, policy=self._policy)
            for operation in operations
        )

    def _filter_request(self, request: ModelRequest) -> ModelRequest:
        context = getattr(request.runtime, "context", None)
        synthesis = _is_synthesis(context)
        ceiling = synthesis_tool_names(self._policy) if synthesis else frozenset()
        if not _is_service(context) and not synthesis:
            return request
        service = (
            get_trusted_service_from_auth_context(context, policy=self._policy)
            if isinstance(context, AuthContext) else None
        )
        catalog = get_operation_catalog()
        poller_tainted = (
            isinstance(context, AuthContext)
            and context.trigger == "poller"
            and _live_untrusted_active_ingest(context, context.ifc_labels) is True
        )
        tools = [
            tool for tool in request.tools
            if service is not None and _tool_name(tool)
            and (not synthesis or _tool_name(tool) in ceiling)
            and not (poller_tainted and _tool_name(tool) in _TAINTED_DURABLE_TOOLS)
            and (
                (
                    _tool_name(tool) == "read_file"
                    or (
                        service.has_capability(_tool_name(tool))
                        and self._available(_tool_name(tool), service, context, catalog)
                    )
                ) if service.authority_profile == "session-boundary" else (
                    self._available(_tool_name(tool), service, context, catalog)
                )
            )
        ]
        names = [_tool_name(tool) for tool in tools]
        common = (
            "shell_exec", "bash_exec", "bash_jobs_list",
            "bash_job_output", "execute", "write_file", "edit_file", "replace_file", "send_message",
        )
        unavailable = [name for name in common if name not in names]
        shell_note = ""
        if "shell_exec" in names:
            modes = ", ".join(
                mode for mode, operation in (("sync", "shell_exec"), ("async", "bash_async"))
                if service_can_invoke_operation(service, operation, policy=self._policy)
            )
            shell_note = f"\nShell modes granted to this service: {modes}."
        note = (
            "\n\nService tool availability for this turn:\n"
            f"Available tools: {', '.join(names) or '(none)'}.\n"
            "Unavailable common shell/background/file-write/reply tools: "
            f"{', '.join(unavailable) or '(none)'}.\n"
            "Use only available tool names; do not invent aliases or retry unavailable "
            "tools. Availability is not permission for arbitrary arguments: resource, "
            "destination, command and information-flow checks still apply."
            f"{shell_note}"
        )
        original = request.system_message
        if original is None:
            system = SystemMessage(content=note)
        else:
            content = original.content
            blocks = ([{"type": "text", "text": content}] if isinstance(content, str)
                      else list(content))
            system = original.model_copy(update={
                "content": [*blocks, {"type": "text", "text": note}],
            })
        return request.override(tools=tools, system_message=system)

    def wrap_model_call(
        self, request: ModelRequest, handler: Callable[[ModelRequest], ModelResponse],
    ) -> ModelResponse | ExtendedModelResponse:
        filtered = self._filter_request(request)
        response = handler(filtered)
        if filtered is request:
            return response
        return ExtendedModelResponse(response, Command(update={
            "service_tool_surface_names": [_tool_name(tool) for tool in filtered.tools],
        }))

    async def awrap_model_call(
        self, request: ModelRequest,
        handler: Callable[[ModelRequest], Awaitable[ModelResponse]],
    ) -> ModelResponse | ExtendedModelResponse:
        filtered = self._filter_request(request)
        response = await handler(filtered)
        if filtered is request:
            return response
        return ExtendedModelResponse(response, Command(update={
            "service_tool_surface_names": [_tool_name(tool) for tool in filtered.tools],
        }))

    def _invalid_tool(self, request: ToolCallRequest) -> ToolMessage | None:
        context = getattr(request.runtime, "context", None)
        ceiling = synthesis_tool_names(self._policy) if _is_synthesis(context) else frozenset()
        synthesis_denied = (
            _is_synthesis(context)
            and request.tool_call["name"] not in ceiling
        )
        if not synthesis_denied and (
            request.tool is not None or not _is_service(context)
        ):
            return None
        # This is an observational snapshot, never authority. No global inventory
        # or instance cache: concurrent invocations have independent graph state.
        names = (request.state or {}).get("service_tool_surface_names", [])
        if synthesis_denied:
            names = [name for name in names if name in ceiling]
        return ToolMessage(
            content=(f"Error: {request.tool_call['name']} is not a valid tool. "
                     f"Available tools: {', '.join(names) or '(none)'}."),
            name=request.tool_call["name"], tool_call_id=request.tool_call["id"],
            status="error",
        )

    def wrap_tool_call(
        self, request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], ToolMessage | Command],
    ) -> ToolMessage | Command:
        invalid = self._invalid_tool(request)
        return invalid if invalid is not None else handler(request)

    async def awrap_tool_call(
        self, request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command]],
    ) -> ToolMessage | Command:
        invalid = self._invalid_tool(request)
        return invalid if invalid is not None else await handler(request)
