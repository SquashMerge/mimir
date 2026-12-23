"""The ``claude-code:*`` model route: the adapter it needs, and a turn on it.

Claude Code only asks the model. The adapter hands every tool call back, so the
agent graph runs the tools behind the same middleware as on every other route.
"""

from __future__ import annotations

import contextlib
import logging
import os
from collections.abc import AsyncIterator
from importlib import metadata
from typing import Any

from packaging.version import InvalidVersion, Version

from .event_logger import log_event, log_event_sync

log = logging.getLogger(__name__)

ADAPTER = "langchain-claude-code-mimir"
MIN_ADAPTER_VERSION = "0.1.7"


def require_adapter() -> None:
    """Refuse an adapter with which Claude Code would run tools itself."""
    try:
        found = metadata.version(ADAPTER)
        supported = Version(found) >= Version(MIN_ADAPTER_VERSION)
    except metadata.PackageNotFoundError:
        found, supported = "not installed", False
    except InvalidVersion:
        supported = False
    if supported:
        from langchain_claude_code import ChatClaudeCode  # type: ignore[import-untyped]

        supported = "hand_back_tools" in ChatClaudeCode.model_fields
    if not supported:
        raise ImportError(
            f"MIMIR_MODEL_SPEC=claude-code:* needs {ADAPTER} {MIN_ADAPTER_VERSION} or newer, "
            f"so that Mimir runs the tools and not Claude Code (found: {found}). "
            "Install it with `pip install 'mimir-agent[claude-code]'`."
        )


async def check_tools_at_startup(config: Any, scheduler: Any) -> None:
    """Report tools that this route cannot offer, and hold PR reviews without theirs."""
    if not os.environ.get("MIMIR_MODEL_SPEC", config.model_spec).startswith("claude-code:"):
        return
    from .access_control import _deepagents_builtin_tools
    from .tools import all_mimir_tools

    policy = config.plugin_manager.policy
    try:
        require_adapter()
        from langchain_claude_code import define_tools

        # Mimir's own tools, those of its plugins and MCP servers, and the file tools.
        missing = define_tools([*all_mimir_tools(policy=policy), *_deepagents_builtin_tools()])[1]
        scheduler.hold_pr_reviews = any(
            name in policy.tools and policy.tools[name].owner in policy.scoped_actions
            for name in missing
        )
    except ImportError as exc:
        missing, scheduler.hold_pr_reviews = {"every tool": str(exc)}, True
    for name, reason in missing.items():
        log.warning("Claude Code cannot be offered %s: %s", name, reason)
    if missing:
        await log_event(
            "claude_code_tools_not_offered", tools=missing, pr_reviews_held=scheduler.hold_pr_reviews,
        )


def hands_tools_back(model: Any) -> bool:
    return getattr(model, "hand_back_tools", False) is True


@contextlib.asynccontextmanager
async def turn_scope(model: Any, turn_id: str) -> AsyncIterator[None]:
    """Let one Claude Code process answer all steps of a turn, and stop it after."""
    if not hands_tools_back(model):
        yield
        return
    from langchain_claude_code import hand_back_scope

    async with hand_back_scope() as scope:
        try:
            yield
        finally:
            # Every process after the first reads its whole conversation anew.
            if scope.started > 1 or scope.refused:
                log_event_sync(
                    "claude_code_turn", turn_id=turn_id,
                    processes=scope.started, refused_tools=scope.refused,
                )
