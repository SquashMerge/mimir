"""Keep interactive plans while omitting planning overhead on background turns."""

from __future__ import annotations

from collections.abc import Awaitable, Callable

from langchain.agents.middleware import TodoListMiddleware
from langchain.agents.middleware.types import ModelRequest, ModelResponse
from langchain_core.messages import AIMessage, ToolMessage
from langgraph.prebuilt.tool_node import ToolCallRequest
from langgraph.types import Command

from ..models import AuthContext


class TurnTodoListMiddleware(TodoListMiddleware):
    """Apply the policy per request so a shared graph can serve both turn types."""

    def __init__(self, *, enable_background: bool = False) -> None:
        super().__init__()
        self._enable_background = enable_background

    @property
    def name(self) -> str:
        # DeepAgents merges middleware by name, including in the subagent stack.
        return TodoListMiddleware.__name__

    def _enabled(self, context: AuthContext | None) -> bool:
        if self._enable_background or context is None:
            return True
        trigger = context.origin_trigger or context.trigger
        if trigger == "poller":
            return False
        service = context.service_authority
        return not (trigger == "scheduled_tick" and (
            context.channel_id == "scheduler:heartbeat"
            or getattr(service, "channel_memory_directory", None) == "scheduler:heartbeat"
            or getattr(service, "authority_profile", None) == "heartbeat"
        ))

    def _without_todos(self, request: ModelRequest) -> ModelRequest:
        return request.override(tools=[
            tool for tool in request.tools if getattr(tool, "name", None) != "write_todos"
        ])

    def wrap_model_call(
        self, request: ModelRequest, handler: Callable[[ModelRequest], ModelResponse],
    ) -> ModelResponse | AIMessage:
        if self._enabled(request.runtime.context):
            return super().wrap_model_call(request, handler)
        return handler(self._without_todos(request))

    async def awrap_model_call(
        self, request: ModelRequest, handler: Callable[[ModelRequest], Awaitable[ModelResponse]],
    ) -> ModelResponse | AIMessage:
        if self._enabled(request.runtime.context):
            return await super().awrap_model_call(request, handler)
        return await handler(self._without_todos(request))

    def _disabled_call(self, request: ToolCallRequest) -> ToolMessage | None:
        call = request.tool_call
        if call["name"] == "write_todos" and not self._enabled(request.runtime.context):
            return ToolMessage(
                content="write_todos is disabled for this turn.",
                name=call["name"],
                tool_call_id=call["id"],
                status="error",
            )
        return None

    def wrap_tool_call(
        self, request: ToolCallRequest, handler: Callable[[ToolCallRequest], ToolMessage | Command],
    ) -> ToolMessage | Command:
        refusal = self._disabled_call(request)
        return refusal if refusal is not None else handler(request)

    async def awrap_tool_call(
        self, request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command]],
    ) -> ToolMessage | Command:
        refusal = self._disabled_call(request)
        return refusal if refusal is not None else await handler(request)
