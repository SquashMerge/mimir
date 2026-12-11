"""The plan tool and prompt follow the turn, even on a shared graph."""

from __future__ import annotations

from dataclasses import replace

import pytest
from langchain.agents import create_agent
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

from mimir.access_control import builtin_trigger_service_principal
from mimir.models import AuthContext
from mimir.subagents import build_mimir_subagents
from mimir.tools.todo_list import TurnTodoListMiddleware
from tests.auth_helpers import middleware_auth_context


@pytest.mark.parametrize("enable_background", [False, True])
@pytest.mark.asyncio
async def test_todo_flag_filters_schema_prompt_and_dispatch(enable_background, tmp_path):
    bound_names = []
    system_prompts = []
    plan = [{"content": "Finish the task", "status": "in_progress"}]
    heartbeat = builtin_trigger_service_principal("heartbeat", tmp_path)
    turns = [
        (replace(middleware_auth_context("poller:github"), trigger="poller"), enable_background),
        (middleware_auth_context("discord:test"), True),
        (replace(middleware_auth_context("scheduler:heartbeat"), trigger="scheduled_tick"),
         enable_background),
        (replace(middleware_auth_context("discord:heartbeat"), trigger="scheduled_tick",
                 service_authority=heartbeat), enable_background),
        (replace(middleware_auth_context("scheduler:other"), trigger="scheduled_tick"), True),
    ]

    class RecordingModel(GenericFakeChatModel):
        def bind_tools(self, tools, **kwargs):
            bound_names.append({tool.name for tool in tools})
            return self

        async def _agenerate(self, messages, **kwargs):
            system_prompts.append(next(msg.text for msg in messages if msg.type == "system"))
            return await super()._agenerate(messages, **kwargs)

    model = RecordingModel(messages=iter(
        response for _ in turns for response in (
            AIMessage(content="", tool_calls=[{
                "name": "write_todos", "args": {"todos": plan}, "id": "todo",
            }]),
            AIMessage(content="done"),
        )
    ))
    agent = create_agent(
        model, system_prompt="Base prompt", context_schema=AuthContext,
        middleware=[TurnTodoListMiddleware(enable_background=enable_background)],
    )
    for context, enabled in turns:
        bound_names.clear()
        system_prompts.clear()
        result = await agent.ainvoke(
            {"messages": [HumanMessage(content="Work on the task")]},
            context=context,
        )
        assert ("write_todos" in bound_names[0] if bound_names else False) is enabled
        assert ("write_todos" in system_prompts[0]) is enabled
        reply = next(msg for msg in result["messages"] if isinstance(msg, ToolMessage))
        assert (reply.status == "success") is enabled
        assert result.get("todos") == (plan if enabled else None)


@pytest.mark.parametrize("enable_background", [False, True])
def test_general_purpose_subagent_uses_same_flag(enable_background):
    general, _critic = build_mimir_subagents(background_write_todos=enable_background)
    todo = next(mw for mw in general["middleware"] if isinstance(mw, TurnTodoListMiddleware))
    assert todo._enabled(replace(middleware_auth_context(), trigger="poller")) is enable_background
