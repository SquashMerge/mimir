"""Audit bridge hooks using discord.py's real client event dispatch (no login)."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

pytest.importorskip("discord")

from mimir.bridges.discord import DiscordBridge, _DiscordClient
from tests.timing import HANG_GUARD_SECONDS


@pytest.mark.asyncio
@pytest.mark.parametrize("event", ["ready", "message", "raw_reaction_add", "raw_reaction_remove"])
async def test_real_discord_dispatch_reaches_bridge_hook(event, monkeypatch):
    bridge = DiscordBridge(token="test", enqueue=AsyncMock(return_value=True))
    for name in ("_on_ready", "_on_message", "_on_reaction"):
        monkeypatch.setattr(bridge, name, AsyncMock())
    payload = SimpleNamespace(id=123)

    async with _DiscordClient(bridge) as client:
        # Observe only this client's scheduled task, not ambient loop state.
        tasks = []
        schedule_event = client._schedule_event

        def track_event(*args, **kwargs):
            task = schedule_event(*args, **kwargs)
            tasks.append(task)
            return task

        monkeypatch.setattr(client, "_schedule_event", track_event)
        client.dispatch(event, *(() if event == "ready" else (payload,)))
        assert len(tasks) == 1
        await asyncio.wait_for(tasks[0], timeout=HANG_GUARD_SECONDS)

        if event == "ready":
            bridge._on_ready.assert_awaited_once_with(client.user)
        else:
            bridge._on_ready.assert_not_awaited()
        if event == "message":
            bridge._on_message.assert_awaited_once_with(payload)
        else:
            bridge._on_message.assert_not_awaited()
        if event == "raw_reaction_add":
            bridge._on_reaction.assert_awaited_once_with(payload, action="add")
        else:
            # Removes intentionally do not produce feedback.
            bridge._on_reaction.assert_not_awaited()
