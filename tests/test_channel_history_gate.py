"""Channel history read-back through LangGraph's tool node and Mimir's gate."""

import asyncio
import json
from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from langchain_core.messages import AIMessage, ToolMessage
from langgraph.graph import START, MessagesState, StateGraph
from langgraph.prebuilt import ToolNode
from slack_sdk.errors import SlackApiError

from mimir import history, trust_approval
from mimir.access_control import ChannelHistoryReadback, ProtectedResultProvenance
from mimir.agent import Agent
from mimir.bridges._history import ChannelMessage
from mimir.bridges.discord import DiscordBridge
from mimir.bridges.slack import SlackBridge
from mimir.channel_registry import ChannelRegistry
from mimir.models import AuthContext, InformationFlowLabels, Integrity, SourceLabel
from mimir.tools import budget_gate, registry
from mimir.tools.memory import _MEMORY_STATE
from mimir.tools.store import memory_store

pytestmark = pytest.mark.usefixtures("middleware_event_logger")

SLACK_CHANNEL = "slack-CORIGIN"
OTHER_CHANNEL = "slack-COTHER"
SLACK_ID = "1714768920.000100"
BOT_ID = "1714768921.000200"
STORED_TS = "2024-05-03T18:02:00+00:00"


def _slack_message(msg_id=SLACK_ID, **fields):
    return {"ts": msg_id, "user": "UADMIN", "text": "Platform text", **fields}


def _auth(channel=SLACK_CHANNEL, *, roles=("admin",)):
    platform = channel.split("-", 1)[0]
    return AuthContext(
        principal="slack-UADMIN" if platform == "slack" else "discord-123",
        canonical_principal="operator",
        roles=roles,
        event_ingress=None,
        trigger="user_message",
        interactivity=None,
        channel_id=channel,
        enforcement_enabled=True,
        ifc_labels=InformationFlowLabels(),
        domain="channel",
        domain_qualifier="public",
        resource_id=channel,
        bridge_instance=f"{platform}:test",
        slack_channel_type="channel" if platform == "slack" else None,
    )


def _call(name, call_id, **args):
    return {"name": name, "id": call_id, "args": args}


@pytest.fixture
def history_gate(tmp_path, monkeypatch):
    buffer = history.MessageBuffer(tmp_path / "history.jsonl")
    monkeypatch.setattr(history, "_global_buffer", buffer)

    slack = SlackBridge("test", "test", AsyncMock(), bridge_instance="slack:test")
    client = SimpleNamespace(
        conversations_history=AsyncMock(),
        users_info=AsyncMock(return_value={"user": {"profile": {"display_name": "Platform display name"}}}),
    )
    slack._app = SimpleNamespace(client=client)
    slack_history = {"CORIGIN": [_slack_message()]}
    client.conversations_history.side_effect = (
        lambda channel, limit: {"messages": slack_history[channel][:limit]}
    )

    channels = ChannelRegistry()
    channels.register(slack)
    monkeypatch.setitem(registry._STATE, "channel_registry", channels)
    store = AsyncMock(return_value={"atom_id": "test-atom"})
    monkeypatch.setitem(_MEMORY_STATE, "client", SimpleNamespace(store=store))
    offer_trust = Mock()
    monkeypatch.setattr(budget_gate, "_offer_acp_ingest_trust", offer_trust)
    request_trust = Mock(return_value=None)
    monkeypatch.setattr(trust_approval, "register_chat_request", request_trust)
    gate = budget_gate.BudgetGateMiddleware()

    async def invoke(auth, *calls, around_result=None, current_channel=None):
        async def wrap(request, handler):
            async def execute(call):
                if around_result is not None:
                    return await around_result(call, handler)
                return await handler(call)

            return await gate.awrap_tool_call(request, execute)

        graph = (
            StateGraph(MessagesState, context_schema=AuthContext)
            .add_node("tools", ToolNode(
                [registry.fetch_channel_history, memory_store], awrap_tool_call=wrap,
            ))
            .add_edge(START, "tools")
            .compile()
        )
        token = registry.set_current_channel_id(current_channel or auth.channel_id)
        try:
            result = await graph.ainvoke(
                {"messages": [AIMessage(content="", tool_calls=list(calls))]},
                context=auth,
            )
        finally:
            registry.reset_current_channel_id(token)
        return [message for message in result["messages"] if isinstance(message, ToolMessage)]

    async def save(msg_id=SLACK_ID, **fields):
        record = buffer.make_message(**{
            "channel_id": SLACK_CHANNEL, "source": "slack", "msg_id": msg_id,
            "kind": "user_message", "content": "Stored text",
            "author": "slack-UADMIN", "author_display": "Stored display name",
            "integrity": "trusted", **fields,
        })
        await buffer.append(record)

    async def assert_write_blocked(auth):
        [result] = await invoke(auth, _call("memory_store", "write", content="A fact", stream="semantic"))
        assert result.status == "error"
        assert "This turn read untrusted outside content" in result.content
        store.assert_not_awaited()
        request_trust.assert_called_once()

    return SimpleNamespace(
        buffer=buffer, slack=slack, slack_history=slack_history, channels=channels,
        save=save, invoke=invoke, store=store, offer_trust=offer_trust, request_trust=request_trust,
        assert_write_blocked=assert_write_blocked,
    )


def _source(auth, *, integrity="untrusted", effect="active_ingest", channel=None):
    return SourceLabel(
        principal="operator", domain="channel", domain_qualifier="public",
        resource_id=channel or auth.channel_id, bridge_instance=auth.bridge_instance,
        sensitivity="private", authorized_principals=frozenset({"operator"}),
        source_kind="channel", integrity=integrity, integrity_effect=effect,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("bot_integrity", ["untrusted", None])
async def test_stored_channel_history_allows_memory_store(history_gate, bot_integrity):
    case = history_gate
    await case.save(slack_public_bridge="slack:test", ts=STORED_TS)
    await case.save(
        BOT_ID, kind="assistant_message", author=None, author_display=None,
        content="Stored bot reply", integrity=bot_integrity,
    )
    case.buffer.replay()
    case.slack_history["CORIGIN"] = [
        _slack_message(BOT_ID, user="BBOT", bot_id="BBOT", text="Platform bot reply",
                       thread_ts="Platform-only metadata"),
        _slack_message(),
    ]
    # Exercise the integrity veto independently of enforced SAGA confidentiality.
    # The veto itself is enforced even in shadow mode.
    auth = replace(_auth(), enforcement_enabled=False)
    # Exercise the omitted target and the actual injected runtime.
    [read] = await case.invoke(auth, _call("fetch_channel_history", "read"))
    assert read.status == "success"
    assert set(registry.fetch_channel_history.tool_call_schema.model_json_schema()["properties"]) == {
        "channel_id", "limit",
    }
    admin, bot = json.loads(read.content)
    platform_ts = datetime.fromtimestamp(float(SLACK_ID), tz=timezone.utc).isoformat()
    assert admin == repr(ChannelMessage(
        SLACK_ID, platform_ts, "slack-UADMIN", "Stored display name", False, "Stored text",
    ))
    assert BOT_ID in bot and "Stored bot reply" in bot and "is_bot=True" in bot
    assert "Platform" not in read.content and "BBOT" not in bot
    assert auth.ifc_state.current(auth.ifc_labels).sources == (
        _source(auth, integrity="trusted", effect="informational"),
        _source(auth, effect="informational"),
    )
    [write] = await case.invoke(auth, _call("memory_store", "write", content="A fact", stream="semantic"))
    assert write.status == "success", write.content
    assert "stored atom_id=test-atom" in write.content
    case.store.assert_awaited_once()
    case.offer_trust.assert_not_called()
    case.request_trust.assert_not_called()


@pytest.mark.asyncio
async def test_slack_redelivery_after_name_lookup_fallback_allows_memory_store(history_gate):
    case = history_gate
    auth = replace(_auth(), enforcement_enabled=False)
    inbound_labels = auth.ifc_labels.with_source(_source(auth, integrity="trusted"))
    agent = SimpleNamespace(
        _buffer=case.buffer,
        _INBOUND_SKIP_TRIGGERS=Agent._INBOUND_SKIP_TRIGGERS,
        _kind_for_trigger=Agent._kind_for_trigger,
    )

    async def enqueue(event):
        await Agent._append_inbound_to_buffer(agent, event, inbound_labels)
        return True

    case.slack._app.client.users_info.side_effect = [
        SlackApiError("missing_scope", response={"ok": False, "error": "missing_scope"}),
        {"user": {"profile": {"display_name": "Operator Name"}}},
    ]
    event = _slack_message(channel="CORIGIN", channel_type="channel", text=" Operator message ")
    case.slack_history["CORIGIN"] = [event]

    # A restart resets the bridge's delivery cache and reloads stored history.
    first_bridge = SlackBridge("test", "test", enqueue, bridge_instance="slack:test")
    first_bridge._app = case.slack._app
    await first_bridge._on_message(event)
    assert case.buffer.replay() == 1
    case.slack.enqueue = enqueue
    await case.slack._on_message(event)
    deliveries = case.buffer.recent_in_channel(SLACK_CHANNEL, 2)
    assert [msg.author_display for msg in deliveries] == ["UADMIN", "Operator Name"]

    [read] = await case.invoke(auth, _call("fetch_channel_history", "read"))
    assert read.status == "success"
    platform_ts = datetime.fromtimestamp(float(SLACK_ID), tz=timezone.utc).isoformat()
    assert json.loads(read.content) == [repr(ChannelMessage(
        SLACK_ID, platform_ts, "slack-UADMIN", "UADMIN", False, "Operator message",
    ))]
    assert auth.ifc_state.current(auth.ifc_labels).sources == (
        _source(auth, integrity="trusted", effect="informational"),
    )
    [write] = await case.invoke(auth, _call("memory_store", "write", content="A fact", stream="semantic"))
    assert write.status == "success" and "stored atom_id=test-atom" in write.content
    case.store.assert_awaited_once()
    case.request_trust.assert_not_called()


@pytest.mark.asyncio
async def test_stored_channel_history_uses_platform_bot_flag_for_external_bot(history_gate):
    case = history_gate
    await case.save(author="slack-BEXTERNAL", author_display="Stored bot name")
    case.slack_history["CORIGIN"] = [_slack_message(user="UEXTERNAL", bot_id="BEXTERNAL")]
    auth = _auth()

    [read] = await case.invoke(auth, _call("fetch_channel_history", "read"))
    [entry] = json.loads(read.content)
    assert "is_bot=True" in entry
    assert "slack-BEXTERNAL" in entry and "Stored bot name" in entry and "Stored text" in entry
    assert "UEXTERNAL" not in entry and "Platform" not in entry
    assert auth.ifc_state.current(auth.ifc_labels).sources == (
        _source(auth, integrity="trusted", effect="informational"),
    )


@pytest.mark.asyncio
async def test_known_channel_history_keeps_the_independent_memory_sink_check(history_gate):
    case = history_gate
    await case.save()
    auth = _auth()
    await case.invoke(auth, _call("fetch_channel_history", "read"))
    assert auth.ifc_state.current(auth.ifc_labels).sources == (
        _source(auth, integrity="trusted", effect="informational"),
    )
    [write] = await case.invoke(auth, _call("memory_store", "write", content="A fact", stream="semantic"))
    assert write.status == "error"
    assert "ifc_label_blocked:saga" in write.content
    case.store.assert_not_awaited()
    case.request_trust.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(("msg_id", "platform_fields", "stored_fields"), [
    pytest.param("1714768922.000300", {}, None, id="not-stored"),
    pytest.param("", {}, {}, id="missing-id"),
    pytest.param(SLACK_ID, {"edited": {}}, {}, id="edited"),
    pytest.param(
        SLACK_ID, {"subtype": "tombstone", "text": "This message was deleted."}, {}, id="tombstone",
    ),
    pytest.param(SLACK_ID, {"files": [{"name": "file with no URL"}]}, {}, id="file"),
    pytest.param(SLACK_ID, {"attachments": [{"text": "attachment"}]}, {}, id="legacy-attachment"),
    pytest.param(SLACK_ID, {}, {"channel_id": OTHER_CHANNEL}, id="id-from-other-channel"),
    pytest.param(SLACK_ID, {}, {"source": "discord"}, id="id-from-other-bridge"),
])
async def test_one_unknown_history_message_blocks_memory_store(
    history_gate, msg_id, platform_fields, stored_fields,
):
    case = history_gate
    await case.save(BOT_ID, kind="assistant_message", content="Entire multi-part reply")
    if stored_fields is not None:
        await case.save(msg_id, **stored_fields)
    case.slack_history["CORIGIN"] = [
        _slack_message(msg_id, **platform_fields),
        _slack_message(BOT_ID, text="Last chunk"),
    ]
    auth = replace(_auth(), enforcement_enabled=False)
    [read] = await case.invoke(auth, _call("fetch_channel_history", "read", channel_id=SLACK_CHANNEL))
    known, unknown = json.loads(read.content)
    assert platform_fields.get("text", "Platform text") in unknown
    assert "Stored text" not in read.content
    assert "Entire multi-part reply" in known and "Last chunk" not in known
    assert auth.ifc_state.current(auth.ifc_labels).sources == (_source(auth),)
    await case.assert_write_blocked(auth)


@pytest.mark.asyncio
async def test_earlier_part_of_bot_reply_is_unknown_in_history(history_gate):
    case = history_gate
    await case.save(BOT_ID, kind="assistant_message", content="First chunk\nLast chunk")
    case.slack_history["CORIGIN"] = [
        _slack_message(BOT_ID, user="BBOT", bot_id="BBOT", text="Last chunk"),
        _slack_message(SLACK_ID, user="BBOT", bot_id="BBOT", text="First chunk"),
    ]
    auth = _auth()
    [read] = await case.invoke(auth, _call("fetch_channel_history", "read"))
    first, last = json.loads(read.content)
    assert repr("First chunk") in first
    assert repr("First chunk\nLast chunk") in last
    assert auth.ifc_state.current(auth.ifc_labels).sources == (_source(auth),)
    await case.assert_write_blocked(auth)


@pytest.mark.asyncio
@pytest.mark.parametrize("fields", [
    pytest.param({"edited_at": datetime(2026, 12, 27, tzinfo=timezone.utc)}, id="edited"),
    pytest.param({"attachments": [SimpleNamespace(filename="Unavailable file")]}, id="attachment"),
    pytest.param({
        "attachments": [],
        "message_snapshots": [SimpleNamespace(attachments=[SimpleNamespace(filename="Forwarded file")])],
    }, id="forwarded-attachment"),
])
async def test_discord_history_reports_edits_and_attachments_to_the_gate(history_gate, fields):
    case = history_gate
    bridge = DiscordBridge("test", AsyncMock(), bridge_instance="discord:test")

    async def messages(**_kwargs):
        yield SimpleNamespace(id=123, content="Discord platform text", **fields)

    bridge._client = SimpleNamespace(
        is_closed=lambda: False, get_channel=lambda _id: SimpleNamespace(history=messages),
    )
    case.channels.register(bridge)
    await case.save("123", channel_id="discord-1", source="discord")
    auth = _auth("discord-1")
    [read] = await case.invoke(auth, _call("fetch_channel_history", "read"))
    assert "Discord platform text" in read.content and "Stored text" not in read.content
    assert auth.ifc_state.current(auth.ifc_labels).sources == (_source(auth),)
    await case.assert_write_blocked(auth)


@pytest.mark.asyncio
async def test_other_channel_history_is_untrusted_even_when_stored(history_gate):
    case = history_gate
    case.slack_history["COTHER"] = [_slack_message()]
    await case.save(channel_id=OTHER_CHANNEL)
    auth = _auth()
    call = _call("fetch_channel_history", "other-channel", channel_id=OTHER_CHANNEL)
    [read] = await case.invoke(auth, call)
    assert "Platform text" in read.content and "Stored text" not in read.content
    assert auth.ifc_state.current(auth.ifc_labels).sources == (_source(auth, channel=OTHER_CHANNEL),)
    await case.assert_write_blocked(auth)

    non_admin = _auth(roles=("user",))
    [denied] = await case.invoke(non_admin, call)
    assert denied.status == "error"
    assert "cross_channel_scope" in denied.content
    case.slack._app.client.conversations_history.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("comparison", [
    "no-buffer", "lookup-failure", "empty", "no-edit-status", "no-attachment-status", "non-bridge-entry",
])
async def test_channel_history_comparison_fails_closed(history_gate, monkeypatch, comparison):
    case = history_gate
    await case.save()
    expected = "Platform text"
    if comparison == "no-buffer":
        monkeypatch.setattr(history, "_global_buffer", None)
    elif comparison == "lookup-failure":
        def fail(*_args):
            raise RuntimeError("comparison unavailable")

        monkeypatch.setattr(case.buffer, "platform_messages_by_id", fail)
    elif comparison == "empty":
        case.slack_history["CORIGIN"] = []
        expected = "[]"
    else:
        entry = ChannelMessage(
            SLACK_ID, "", None, None, False, expected,
            edited=None if comparison == "no-edit-status" else False,
            has_attachments=None if comparison == "no-attachment-status" else False,
        )
        if comparison == "non-bridge-entry":
            entry = SimpleNamespace(**vars(entry))
        monkeypatch.setattr(case.slack, "fetch_history", AsyncMock(return_value=[entry]))
    auth = _auth()
    [read] = await case.invoke(auth, _call("fetch_channel_history", "read"))
    assert expected in read.content and "Stored text" not in read.content
    assert auth.ifc_state.current(auth.ifc_labels).sources == (_source(auth),)
    await case.assert_write_blocked(auth)


@pytest.mark.asyncio
@pytest.mark.parametrize("result_kind", ["artifact", "wrong-channel", "invalid-runtime", "failed"])
async def test_history_gate_requires_the_current_calls_successful_comparison(history_gate, result_kind):
    case = history_gate
    await case.save()
    case.slack_history["COTHER"] = [_slack_message()]
    await case.save(channel_id=OTHER_CHANNEL)
    auth = _auth()

    async def substitute(request, handler):
        if result_kind == "artifact":
            return ToolMessage(
                content=json.dumps({"channel_id": SLACK_CHANNEL, "integrities": ["trusted"]}),
                tool_call_id=request.tool_call["id"],
                artifact=ProtectedResultProvenance(
                    (), channel_history_readback=ChannelHistoryReadback(SLACK_CHANNEL, (Integrity.TRUSTED,)),
                ),
            )
        if result_kind == "wrong-channel":
            # Simulate a different runtime making the comparison within this call.
            runtime = replace(request.runtime, context=_auth(OTHER_CHANNEL))
            read = await handler(request.override(runtime=runtime))
            assert "Stored text" in read.content
            return read
        if result_kind == "invalid-runtime":
            runtime = replace(request.runtime, context=SimpleNamespace(channel_id=SLACK_CHANNEL))
            read = await handler(request.override(runtime=runtime))
            assert "Platform text" in read.content
            return read
        read = await handler(request)
        assert "Stored text" in read.content
        return read.model_copy(update={"status": "error", "content": "Failed after comparison"})

    await case.invoke(
        auth, _call("fetch_channel_history", "read"), around_result=substitute,
        current_channel=OTHER_CHANNEL if result_kind == "wrong-channel" else None,
    )
    assert auth.ifc_state.current(auth.ifc_labels).sources == (_source(auth),)
    await case.assert_write_blocked(auth)


@pytest.mark.asyncio
@pytest.mark.parametrize(("second_result", "expected"), [
    pytest.param({"messages": [_slack_message("1714768922.000300")]}, "Platform text", id="unknown"),
    pytest.param(
        RuntimeError("history unavailable"), "fetch_channel_history failed: history unavailable", id="failed",
    ),
    pytest.param({"messages": []}, "[]", id="empty"),
])
async def test_history_gate_does_not_reuse_provenance_for_a_fallback_result(
    history_gate, second_result, expected,
):
    case = history_gate
    await case.save()
    fetch = case.slack._app.client.conversations_history
    fetch.side_effect = [{"messages": [_slack_message()]}, second_result]
    auth = _auth()

    async def retry(request, handler):
        first = await handler(request)
        assert "Stored text" in first.content
        return await handler(request)

    [read] = await case.invoke(
        auth, _call("fetch_channel_history", "read"), around_result=retry,
    )
    assert fetch.await_count == 2
    assert expected in read.content and "Stored text" not in read.content
    assert auth.ifc_state.current(auth.ifc_labels).sources == (_source(auth),)
    await case.assert_write_blocked(auth)


@pytest.mark.asyncio
async def test_parallel_channel_history_comparisons_are_call_local(history_gate, monkeypatch):
    case = history_gate
    await case.save()
    case.slack_history["CORIGIN"].append(_slack_message("1714768922.000300"))
    auth = _auth()
    known_rendered = asyncio.Event()
    unknown_classified = asyncio.Event()
    by_call = {}
    merge = budget_gate._merge_result_labels_from_result

    def record(auth_context, added, result, **kwargs):
        by_call[result.tool_call_id] = added.sources
        merge(auth_context, added, result, **kwargs)
        if result.tool_call_id == "includes-unknown":
            unknown_classified.set()

    monkeypatch.setattr(budget_gate, "_merge_result_labels_from_result", record)

    async def overlap(request, handler):
        if request.tool_call["id"] == "only-known":
            rendered = await handler(request)
            known_rendered.set()
            await unknown_classified.wait()
            return rendered
        await known_rendered.wait()
        return await handler(request)

    async with asyncio.timeout(10):
        await case.invoke(
            auth, _call("fetch_channel_history", "only-known", limit=1),
            _call("fetch_channel_history", "includes-unknown", limit=2),
            around_result=overlap,
        )
    assert by_call == {
        "only-known": (_source(auth, integrity="trusted", effect="informational"),),
        "includes-unknown": (_source(auth),),
    }
    await case.assert_write_blocked(auth)
