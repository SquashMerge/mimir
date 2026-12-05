"""Exercise inbound registration through real Bolt dispatch, without Slack IO."""

from __future__ import annotations

import logging
from unittest.mock import AsyncMock

import pytest

pytest.importorskip("slack_bolt")

from slack_bolt.async_app import AsyncApp
from slack_bolt.authorization import AuthorizeResult
from slack_bolt.request.async_request import AsyncBoltRequest
from slack_sdk.web.async_client import AsyncWebClient

from mimir.bridges import slack as slack_module
from mimir.bridges.channel_scope import ChannelScope
from mimir.bridges.slack import SlackBridge


@pytest.fixture
def registered_bridge(monkeypatch):
    # Supply authorization locally instead of Bolt's network auth.test call.
    async def authorize(enterprise_id, team_id, user_id):
        return AuthorizeResult(
            enterprise_id=enterprise_id, team_id=team_id, user_id=user_id,
            bot_token="xoxb-test", bot_user_id="UBOT123", bot_id="BSELF123",
        )

    monkeypatch.setattr(
        AsyncWebClient, "api_call",
        AsyncMock(side_effect=AssertionError("registration tests must not use Slack IO")),
    )
    app = AsyncApp(
        authorize=authorize,
        request_verification_enabled=False,
        # Exercise the bridge's own suppression rather than Bolt masking it.
        ignoring_self_events_enabled=False,
        process_before_response=True,
    )
    bridge = SlackBridge(
        bot_token="xoxb-test", app_token="xapp-test",
        enqueue=AsyncMock(return_value=True),
    )
    bridge._bot_user_id = "UBOT123"
    bridge._bot_id = "BSELF123"
    bridge._register_handlers(app)
    return bridge, app


async def dispatch(app, event):
    response = await app.async_dispatch(AsyncBoltRequest(
        body={
            "type": "event_callback", "team_id": "T123", "api_app_id": "A123",
            "event_id": "Ev123", "event": event,
        },
        mode="socket_mode",
    ))
    assert response.status == 200


def message(**overrides):
    return {
        "type": "message", "user": "UOWNER", "channel": "C123",
        "channel_type": "channel", "text": "hello", "ts": "1234567890.000001",
        **overrides,
    }


@pytest.mark.asyncio
async def test_real_bolt_message_dispatch_reaches_on_message(registered_bridge, monkeypatch):
    bridge, app = registered_bridge
    on_message = AsyncMock(wraps=bridge._on_message)
    monkeypatch.setattr(bridge, "_on_message", on_message)
    event = message()

    await dispatch(app, event)

    on_message.assert_awaited_once_with(event)
    bridge.enqueue.assert_awaited_once()
    incoming = bridge.enqueue.call_args.args[0]
    assert (incoming.author, incoming.channel_id, incoming.content) == (
        "slack-UOWNER", "slack-C123", "hello",
    )


@pytest.mark.asyncio
async def test_real_bolt_reaction_registration(registered_bridge, monkeypatch):
    bridge, app = registered_bridge
    on_reaction = AsyncMock()
    monkeypatch.setattr(bridge, "_on_reaction", on_reaction)
    event = {
        "type": "reaction_added", "user": "UOWNER", "reaction": "thumbsup",
        "item": {"type": "message", "channel": "C123", "ts": "123.001"},
    }

    await dispatch(app, event)

    on_reaction.assert_awaited_once_with(event)
    bridge.enqueue.assert_not_awaited()


@pytest.mark.asyncio
async def test_real_bolt_mention_only_logs(registered_bridge, caplog):
    bridge, app = registered_bridge
    with caplog.at_level(logging.DEBUG, logger="mimir.bridges.slack"):
        await dispatch(app, message(type="app_mention", text="<@UBOT123> hello"))

    assert "slack app_mention from UOWNER in C123" in caplog.text
    bridge.enqueue.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("overrides", "accepted"),
    [
        ({}, True),
        ({"subtype": "file_share"}, True),
        ({"subtype": "channel_join"}, False),
        ({"subtype": "message_changed"}, False),
        ({"subtype": "bot_message", "bot_id": "BOTHER"}, False),
        ({"subtype": "thread_broadcast"}, False),
        ({"user": "UBOT123"}, False),
        ({"user": "UOTHER", "bot_id": "BSELF123"}, False),
    ],
)
async def test_real_bolt_preserves_message_filters(registered_bridge, overrides, accepted):
    bridge, app = registered_bridge
    # Make bot admission permissive so it cannot mask self/subtype filtering.
    bridge.channel_scope = ChannelScope(allow_bots="all")

    await dispatch(app, message(**overrides))

    assert bridge.enqueue.await_count == int(accepted)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("overrides", "reason", "channel_id"),
    [
        ({"text": "<@UBOT123> hello"}, None, "slack-C123"),
        ({"channel": "COTHER", "text": "<@UBOT123> hello"},
         "channel_not_allowed", None),
        ({"text": "no mention"}, "mention_required", None),
        ({"user": "UALLOWED", "bot_id": "BALLOWED"}, None, "slack-C123"),
        ({"user": "UOUTSIDER", "bot_id": "BOUTSIDER", "text": "<@UBOT123> hello"},
         "bot_author", None),
        ({"user": "UALLOWED", "bot_id": "BALLOWED", "channel": "COTHER"},
         "channel_not_allowed", None),
        ({"channel": "D123", "channel_type": "im"}, None, "dm-slack-D123"),
    ],
)
async def test_real_bolt_preserves_channel_scope(
    registered_bridge, monkeypatch, overrides, reason, channel_id,
):
    bridge, app = registered_bridge
    bridge.channel_scope = ChannelScope(
        allowed=frozenset({"slack-C123"}), require_mention=True,
        allowed_bot_ids=frozenset({"slack-UALLOWED"}),
    )
    log_event = AsyncMock()
    monkeypatch.setattr(slack_module, "_safe_log_event", log_event)
    event = message(**overrides)

    await dispatch(app, event)

    if reason is None:
        bridge.enqueue.assert_awaited_once()
        assert bridge.enqueue.call_args.args[0].channel_id == channel_id
        log_event.assert_not_awaited()
    else:
        bridge.enqueue.assert_not_awaited()
        log_event.assert_awaited_once_with(
            "channel_scope_dropped", platform="slack",
            channel_id=f"slack-{event['channel']}", parent_channel_id=None,
            reason=reason, author_kind="bot" if event.get("bot_id") else "human",
        )


@pytest.mark.asyncio
async def test_real_bolt_preserves_socket_mode_redelivery_dedup(registered_bridge):
    bridge, app = registered_bridge
    event = message()

    await dispatch(app, event)
    await dispatch(app, event)
    bridge.enqueue.assert_awaited_once()

    await dispatch(app, message(ts="1234567890.000002"))
    assert bridge.enqueue.await_count == 2
