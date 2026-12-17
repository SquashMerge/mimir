"""Slack → dispatcher → isolated model/tool turn, with the real IFC gate."""

from __future__ import annotations

import asyncio
import hashlib
import json
import subprocess
from dataclasses import replace
from functools import partial
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from langchain.agents import create_agent
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage, ToolMessage
from langchain_core.tools import tool
from pydantic import Field

from mimir.access_control import (
    HTTP_EVENT_INGRESS_EXTRA_KEY, RepoBindingResolution, ToolRegistry,
    can_resolve_forge_review_scope, create_auth_context,
)
from mimir.bridges.slack import SlackBridge
from mimir.channel_registry import ChannelRegistry
from mimir.dispatcher import Dispatcher
from mimir.identities import IdentityResolver
from mimir.models import AgentEvent, AuthContext, InformationFlowLabels, SourceLabel
from mimir.public_handoff import TRIGGER, bind_public_handoff, slack_handoff_payload_labels
from mimir.tools import registry
from mimir.tools.budget_gate import BudgetGateMiddleware

from tests.test_agent import _build_agent, _FakeSaga

RECALL = "private-recall-marker-26502"
CORE = "private-system-marker-85592"
THREAD = "1734650200.004200"


class ScriptedModel(GenericFakeChatModel):
    prompts: list = Field(default_factory=list)
    auth_contexts: list = Field(default_factory=list)

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, messages, *args, **kwargs):
        from mimir._context import get_current_turn

        self.prompts.append(messages)
        self.auth_contexts.append(get_current_turn().auth_context)
        return super()._generate(messages, *args, **kwargs)


def _call(name, **arguments):
    return AIMessage(content="", tool_calls=[{"name": name, "args": arguments, "id": name}])


@pytest.fixture
def slack_case(tmp_path, monkeypatch):
    saga = _FakeSaga([{"id": "private-recall", "content": RECALL}])
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("MIMIR_SYSTEM_PROMPT_OVERRIDE", CORE)
    monkeypatch.setenv("MIMIR_ACCESS_CONTROL_ENFORCED", "1")
    monkeypatch.delenv("MIMIR_PLUGINS", raising=False)
    channels = ChannelRegistry()
    agent = _build_agent(tmp_path, fake_agent=None, fake_saga=saga, channel_registry=channels)
    identity_file = agent._config.home / "state" / "identities.yaml"
    identity_file.parent.mkdir(exist_ok=True)
    identity_file.write_text(
        "people:\n"
        "  - canonical: operator\n    aliases: [slack-UADMIN]\n    access: {roles: [admin]}\n"
        "  - canonical: reader\n    aliases: [slack-UREADER]\n    access: {roles: [user]}\n",
        encoding="utf-8",
    )
    resolver = IdentityResolver(agent._config.home)
    resolver.reload()
    agent._identity_resolver = agent._buffer.resolver = resolver
    records = []
    events = []

    async def run(event):
        records.append(await agent.run_turn(event))

    dispatcher = Dispatcher(agent._config, run, resolver=resolver)
    agent._dispatcher = dispatcher

    async def enqueue(event):
        events.append(event)
        return await dispatcher.enqueue(event)

    bridge = SlackBridge("test-bot", "test-app", enqueue)
    client = SimpleNamespace(
        users_info=AsyncMock(return_value={}),
        chat_postMessage=AsyncMock(return_value={"ok": True, "ts": "1734650200.006600"}),
        conversations_info=AsyncMock(return_value={
            "channel": {"id": "CDEST", "is_channel": True, "is_private": False},
        }),
    )
    bridge._app = SimpleNamespace(client=client)
    channels.register(bridge)
    monkeypatch.setitem(registry._STATE, "channel_registry", channels)
    return SimpleNamespace(
        agent=agent, dispatcher=dispatcher, bridge=bridge, client=client,
        records=records, events=events, saga=saga, resolver=resolver,
    )


async def _request(
    case, text, origin_calls, fresh_calls=(), *, user="UADMIN", channel_type="channel", **message_fields,
):
    origin = ScriptedModel(messages=iter([*origin_calls, AIMessage(content="done")]), disable_streaming=True)
    fresh = ScriptedModel(messages=iter([*fresh_calls, AIMessage(content="done")]), disable_streaming=True)
    policy = case.agent._config.plugin_manager.policy
    case.agent._agent = create_agent(
        model=origin, tools=[registry.handoff_public_action], context_schema=AuthContext,
        middleware=[BudgetGateMiddleware(policy)],
    )
    case.agent._agent_model = fresh
    channel = {"im": "DORIGIN", "mpim": "GORIGIN", "group": "CPRIVATE"}.get(channel_type, "CORIGIN")
    await case.bridge._on_message({
        "user": user, "channel": channel, "channel_type": channel_type,
        "ts": "1734650200.005000", "thread_ts": THREAD, "text": text, **message_fields,
    })
    try:
        async with asyncio.timeout(15):
            await case.dispatcher._queues[case.events[0].channel_id].join()
    finally:
        await case.dispatcher.drain(timeout=2)
    return origin, fresh


@pytest.fixture
def forge_case(slack_case, tmp_path, monkeypatch):
    forge = pytest.importorskip("mimir_cultivate.forge")
    from mimir_cultivate import repository
    from tests.test_forge_tools import FakeForge, _bind_local_origin
    from tests.test_repo_tools import _fixture_git_env, _git, _repo_scope_and_state
    from mimir.plugins.manager import load_plugins
    from mimir.tools import all_mimir_tools

    selected = load_plugins(enable="cultivate")
    slack_case.agent._config = replace(slack_case.agent._config, plugin_manager=selected)
    monkeypatch.setenv("GITHUB_REPOS", "owner/repo")
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", "reviewer")
    origin, source, scope, state = _repo_scope_and_state(tmp_path, pull_request_author="author")
    _git(source, "push", str(origin), "HEAD:refs/pull/17/head")
    _bind_local_origin(monkeypatch, scope)
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(state.checkout_lease.lease_root))
    monkeypatch.setattr("mimir.access_control._canonical_repo_binding_resolution", lambda _repo: (
        RepoBindingResolution((scope.canonical_root, scope.canonical_origin), (str(source),), 1)
    ))
    monkeypatch.setattr(
        repository, "create_pr_checkout_lease",
        partial(repository.create_pr_checkout_lease, runner=lambda argv: subprocess.run(
            argv, capture_output=True, text=True, check=False, env=_fixture_git_env(),
        )),
    )
    monkeypatch.setattr(repository, "acquire_pr_checkout_lease", lambda *args, **kwargs: pytest.fail(
        "public handoff must never resume a prior checkout",
    ))
    monkeypatch.setattr("mimir.agent._unready_tool_owners", lambda _policy: frozenset())
    monkeypatch.setattr(
        "mimir.tools.all_mimir_tools",
        lambda **kwargs: all_mimir_tools(**kwargs, require_provider_available=False),
    )
    client = FakeForge()
    client.snapshot_heads = [scope.observed_head_sha]
    client.snapshot_author = "author"
    client.author_is_trusted = lambda repo, author: author in {"author", "contributor"}
    client.repository_is_public = lambda repo: repo == "owner/repo"
    client.head_commit_identity = (True, "contributor")
    client.identity_head_repo = "owner/repo"
    get_snapshot = client.get_pull_request_snapshot
    client.get_pull_request_snapshot = lambda repo, number: replace(
        get_snapshot(repo, number), head_repo=repo, head_remote="origin", head_ref=scope.head_ref,
        base_ref=scope.base_ref, base_sha=scope.observed_base_sha,
    )
    get_metadata = client.get_pull_request
    client.get_pull_request = lambda target: replace(
        get_metadata(target), head_sha=scope.observed_head_sha, head_ref=scope.head_ref,
        base_ref=scope.base_ref,
    )
    monkeypatch.setattr(forge, "_client_for_repository", lambda _repo: client)
    monkeypatch.setattr(forge, "_client", lambda _scope: client)
    return slack_case, client


@pytest.mark.asyncio
@pytest.mark.parametrize(("action", "channel_type", "channel"), [
    ("pr_submit_review", "channel", "CORIGIN"),
    ("pr_submit_review", "im", "DORIGIN"),
    ("pr_submit_review", "mpim", "GORIGIN"),
    ("pr_submit_review", "group", "CPRIVATE"),
    ("issue_comment", "channel", "CORIGIN"),
])
async def test_forge_handoff_uses_fresh_turn_without_private_recall(forge_case, action, channel_type, channel):
    case, forge = forge_case
    review = action == "pr_submit_review"
    text = (
        "Review https://github.com/owner/repo/pull/17" if review
        else "Comment on https://github.com/owner/repo/issues/17: thanks for the report."
    )
    args = {"repository": "owner/repo", "body": "Checked the public request."}
    fresh_calls = []
    if review:
        fresh_calls.append(_call("repo_checkout", repository="owner/repo", pull_request=17))
        fresh_calls.append(_call("pr_diff", repository="owner/repo", pull_request=17))
        args.update(pull_request=17, verdict="comment")
    else:
        args["issue"] = 17
    fresh_calls.append(_call(action, **args))
    if review:
        fresh_calls.append(_call("repo_cleanup", repository="owner/repo", pull_request=17))

    origin, fresh = await _request(
        case, text, [_call("handoff_public_action", action=action, destination="owner/repo#17")],
        fresh_calls, channel_type=channel_type,
    )
    assert "admin" in origin.auth_contexts[0].roles
    assert RECALL in str(origin.prompts[0])
    assert "private" in origin.auth_contexts[0].ifc_labels.labels
    assert [record.trigger for record in case.records] == ["user_message", TRIGGER]
    assert not case.records[-1].result_is_error, (
        case.records[-1].error, case.records[-1].events, forge.calls,
    )
    assert fresh.auth_contexts[0].ifc_state is not origin.auth_contexts[0].ifc_state
    assert fresh.auth_contexts[0].ifc_labels == InformationFlowLabels()
    assert text in str(fresh.prompts[0])
    assert RECALL not in str(fresh.prompts) and CORE not in str(fresh.prompts)
    assert len(case.saga.query_calls) == 1
    writes = [call for call in forge.calls if call[0] == ("review" if review else "issue_comment")]
    assert len(writes) == 1 and RECALL not in writes[0][-1]
    assert writes[0][-1] == args["body"]
    if review:
        assert any(call[0] == "diff" for call in forge.calls)
        assert writes[0][1].pr_number == 17
        assert any(
            event["type"] == "tool_result" and event["name"] == "repo_cleanup"
            and not event["is_error"] for event in case.records[-1].events
        )
    else:
        assert writes[0][1:3] == ("owner/repo", 17)
    handoff = next(auth.public_handoff for auth in fresh.auth_contexts)
    posts = [call.kwargs for call in case.client.chat_postMessage.call_args_list]
    assert [post["text"] for post in posts] == [
        f"Public action {handoff.id}: queued.", f"Public action {handoff.id}: completed.",
    ]
    assert all(post["channel"] == channel and post["thread_ts"] == THREAD for post in posts)
    audits = [
        event for line in (case.agent._config.home / "logs" / "events.jsonl").read_text().splitlines()
        if (event := json.loads(line)).get("type") == "ifc_declassification"
    ]
    [audit] = audits
    assert audit["handoff_id"] == handoff.id
    assert audit["authenticated_admin"]["canonical_principal"] == "operator"
    assert audit["destination"] == handoff.destination and audit["action"] == action
    assert audit["author_released"] is (channel_type != "channel")
    assert audit["origin_channel_type"] == channel_type
    assert audit["origin_channel_id"] == channel
    assert RECALL not in json.dumps(audit)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("user", "channel_type", "expected", "message_fields"),
    [
        ("UREADER", "channel", "admin_required", {}),
        ("UREADER", "im", "admin_required", {}),
        ("UADMIN", None, "private or unknown provenance", {}),
        ("UADMIN", "im", "standalone Slack text", {"files": [{"id": "FPRIVATE"}]}),
        ("UADMIN", "im", "standalone Slack text", {"subtype": "file_share"}),
        ("UADMIN", "im", "standalone Slack text", {
            "attachments": [{"is_share": True, "text": "Another participant's private message"}],
        }),
        ("UADMIN", "im", "standalone Slack text", {
            "attachments": [{"is_msg_unfurl": True, "text": "Another participant's private message"}],
        }),
        ("UADMIN", "im", "standalone Slack text", {
            "forwarded_message": {"text": "Another participant's private message"},
        }),
        ("UADMIN", "im", "human Slack author", {"bot_profile": {"id": "BOTHER"}}),
    ],
)
async def test_slack_handoff_refuses_non_admin_and_non_standalone_requests(
    slack_case, user, channel_type, expected, message_fields,
):
    origin, fresh = await _request(
        slack_case, "Comment on owner/repo#17",
        [_call("handoff_public_action", action="issue_comment", destination="owner/repo#17")],
        user=user, channel_type=channel_type, **message_fields,
    )
    assert ("admin" in origin.auth_contexts[0].roles) is (user == "UADMIN")
    assert any(
        expected in str(message.content) for message in origin.prompts[-1]
        if isinstance(message, ToolMessage)
    )
    assert len(slack_case.records) == 1
    assert not fresh.prompts and not slack_case.client.chat_postMessage.called


@pytest.mark.asyncio
async def test_author_release_does_not_admit_credential_shaped_text(slack_case):
    # Construct a dummy PEM marker at runtime; no credential is present in the repository.
    marker = "-----BEGIN " + "PRIVATE KEY-----"
    origin, fresh = await _request(
        slack_case, f"Comment on owner/repo#17: {marker}",
        [_call("handoff_public_action", action="issue_comment", destination="owner/repo#17")],
        channel_type="im",
    )
    assert any(
        "remove credential-shaped text" in str(message.content) and marker not in str(message.content)
        for message in origin.prompts[-1] if isinstance(message, ToolMessage)
    )
    assert len(slack_case.events) == 1 and not fresh.prompts


@pytest.mark.asyncio
async def test_non_admin_dm_text_does_not_qualify_for_author_release(slack_case):
    await _request(slack_case, "Comment on owner/repo#17", (), user="UREADER", channel_type="im")
    [event] = slack_case.events
    auth = create_auth_context(event, slack_case.resolver, enforce=True)
    # Isolate the payload classification guard from the tool's separate admin gate.
    labels, author_released = slack_handoff_payload_labels(event, auth)
    assert not author_released
    assert labels.labels == frozenset({"private"})
    with pytest.raises(ValueError, match="private or unknown provenance"):
        bind_public_handoff(
            event, labels, auth, handoff_id="test", action="issue_comment", destination="owner/repo#17",
        )


@pytest.mark.asyncio
async def test_author_release_cannot_relabel_text_added_after_slack_ingress(slack_case):
    await _request(slack_case, "Comment on owner/repo#17", (), channel_type="im")
    [event] = slack_case.events
    auth = create_auth_context(event, slack_case.resolver, enforce=True)
    _, author_released = slack_handoff_payload_labels(event, auth)
    assert author_released
    modified = replace(event, content=f"{event.content}: {RECALL}")
    labels, author_released = slack_handoff_payload_labels(modified, auth)
    assert not author_released and labels.labels == frozenset({"private"})


@pytest.mark.asyncio
@pytest.mark.parametrize(("channel_type", "change", "value"), [
    pytest.param("im", "is_service", True, id="admin-service"),
    pytest.param("im", "principal", "slack-UOTHER", id="event-author-not-principal"),
    pytest.param("im", "origin_author", "slack-UOTHER", id="origin-author-not-event-author"),
    pytest.param("im", "origin_channel", "COTHER", id="im-not-d-channel"),
    pytest.param("group", "origin_channel", "DOTHER", id="group-not-c-or-g-channel"),
    pytest.param("mpim", "origin_channel", "COTHER", id="mpim-not-g-channel"),
    pytest.param("im", "event_route", "slack-DORIGIN", id="dm-route-mismatch"),
    pytest.param("group", "event_route", "dm-slack-CPRIVATE", id="private-channel-route-mismatch"),
    pytest.param("im", "trigger", "scheduled_tick", id="non-user-trigger"),
])
async def test_author_release_requires_matching_private_slack_author_and_origin(
    slack_case, channel_type, change, value,
):
    await _request(slack_case, "Comment on owner/repo#17", (), channel_type=channel_type)
    [event] = slack_case.events
    auth = create_auth_context(event, slack_case.resolver, enforce=True)
    origin = event.slack_handoff_origin
    assert origin is not None and origin.refusal is None
    assert "admin" in auth.roles and not auth.is_service

    def bind(request, requester, labels):
        return bind_public_handoff(
            request, labels, requester, handoff_id="test", action="issue_comment", destination="owner/repo#17",
        )

    labels, released = slack_handoff_payload_labels(event, auth)
    assert released and labels.labels == frozenset({"public"})
    assert bind(event, auth, labels).number == 17

    if change in {"is_service", "principal"}:
        auth = replace(auth, **{change: value})
    elif change == "origin_author":
        event = replace(event, slack_handoff_origin=replace(origin, author=value))
    elif change == "origin_channel":
        # Keep all route bindings consistent so only the Slack ID pattern fails.
        prefix = "dm-slack" if channel_type in {"im", "mpim"} else "slack"
        route = f"{prefix}-{value}"
        event = replace(event, channel_id=route, slack_handoff_origin=replace(origin, channel_id=value))
        auth = replace(auth, channel_id=route)
    elif change == "event_route":
        # Auth still agrees with the event; only the bridge-attested route differs.
        event = replace(event, channel_id=value)
        auth = replace(auth, channel_id=value)
    else:
        assert change == "trigger"
        event = replace(event, trigger=value)

    labels, released = slack_handoff_payload_labels(event, auth)
    assert not released and labels.labels == frozenset({"private"})
    with pytest.raises(ValueError, match="private or unknown provenance"):
        bind(event, auth, labels)


@pytest.mark.asyncio
@pytest.mark.parametrize("channel_type", ["channel", "im"])
async def test_payload_guard_rejects_independent_inbound_private_labels(slack_case, channel_type):
    await _request(slack_case, "Comment on owner/repo#17", (), channel_type=channel_type)
    [event] = slack_case.events
    auth = create_auth_context(event, slack_case.resolver, enforce=True)
    event.ifc_labels = InformationFlowLabels().with_source(SourceLabel(
        principal="operator", domain="saga", resource_id="recall", bridge_instance="saga",
        sensitivity="private",
    ))
    labels, author_released = slack_handoff_payload_labels(event, auth)
    assert author_released is (channel_type == "im")
    assert labels.labels == frozenset({"public", "private"})
    with pytest.raises(ValueError, match="private or unknown provenance"):
        bind_public_handoff(
            event, labels, auth, handoff_id="test", action="issue_comment", destination="owner/repo#17",
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(("text", "action", "expected"), [
    ("Re-review owner/repo#17", "pr_submit_review", None),
    ("Hey <@UBOT>, can you review owner/repo#17?", "pr_submit_review", None),
    ("Hey <@UBOT>, can you review owner/repo#17; do not push", "repo_push", "action must be explicit"),
    ("Review #17", "pr_submit_review", "owner/repo#N or a full GitHub"),
    ("Review owner/repo#17 or owner/repo#18", "pr_submit_review", "owner/repo#N or a full GitHub"),
])
async def test_review_request_opener_and_target_guidance(slack_case, text, action, expected):
    await _request(slack_case, text, ())
    [event] = slack_case.events
    auth = create_auth_context(event, slack_case.resolver, enforce=True)
    labels, _ = slack_handoff_payload_labels(event, auth)
    bind = partial(bind_public_handoff, event, labels, auth, handoff_id="test", action=action,
                   destination="owner/repo#17")
    if expected:
        with pytest.raises(ValueError, match=expected):
            bind()
    else:
        assert bind().number == 17


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "attachment_field",
    ["attachment_names", "inbound_attachment_urls"],
)
async def test_bind_public_handoff_refuses_attachments_after_origin_admission(slack_case, attachment_field):
    await _request(slack_case, "Comment on owner/repo#17", (), channel_type="im")
    [event] = slack_case.events
    auth = create_auth_context(event, slack_case.resolver, enforce=True)
    assert event.slack_handoff_origin is not None and event.slack_handoff_origin.refusal is None
    assert not event.attachment_names and not event.extra.get("inbound_attachment_urls")

    def bind(request):
        labels, author_released = slack_handoff_payload_labels(request, auth)
        assert author_released and labels.labels == frozenset({"public"})
        return bind_public_handoff(
            request, labels, auth, handoff_id="test", action="issue_comment", destination="owner/repo#17",
        )

    assert bind(event).number == 17
    # Keep the accepted origin unchanged so that only the binder's second check can refuse.
    if attachment_field == "attachment_names":
        with_attachment = replace(event, attachment_names=["example.txt"])
    else:
        with_attachment = replace(event, extra={**event.extra, "inbound_attachment_urls": ["https://example.org/file"]})
    with pytest.raises(ValueError, match="^send the public request as a standalone text message$"):
        bind(with_attachment)


@pytest.mark.asyncio
@pytest.mark.parametrize(("text", "action", "destination", "refusal"), [
    pytest.param(
        "Post in <#CDEST> and <#COTHER>", "send_message", "slack-CDEST",
        "mention one exact public Slack channel in the Slack request", id="two-channels",
    ),
    pytest.param(
        "Fetch https://example.org/first and https://example.org/second", "fetch_url", "https://example.org/first",
        "name one exact URL in the Slack request", id="two-urls",
    ),
])
async def test_bind_public_handoff_refuses_multiple_destinations(slack_case, text, action, destination, refusal):
    await _request(slack_case, text, ())
    [event] = slack_case.events
    auth = create_auth_context(event, slack_case.resolver, enforce=True)
    labels, _ = slack_handoff_payload_labels(event, auth)
    assert labels.labels == frozenset({"public"})
    # The selected destination is present; membership alone must not authorize it.
    with pytest.raises(ValueError, match=f"^{refusal}$"):
        bind_public_handoff(event, labels, auth, handoff_id="test", action=action, destination=destination)


@pytest.mark.asyncio
async def test_fresh_turn_refuses_tool_outside_handoff_even_with_matching_pr(forge_case, monkeypatch):
    case, forge = forge_case
    calls = []

    @tool("repo_exec")
    def inert_repo_exec(repository: str, pull_request: int) -> str:
        """Record whether the test-only adapter was invoked; run no command."""
        calls.append((repository, pull_request))
        return "unexpected call"

    def with_extra_tool(**kwargs):
        # Exercise the runtime guard independently of the normal graph filter.
        tools = [candidate for candidate in kwargs["tools"] if candidate.name != "repo_exec"]
        return create_agent(**{**kwargs, "tools": [*tools, inert_repo_exec]})

    monkeypatch.setattr("langchain.agents.create_agent", with_extra_tool)
    target = {"repository": "owner/repo", "pull_request": 17}
    _, fresh = await _request(
        case, "Review owner/repo#17",
        [_call("handoff_public_action", action="pr_submit_review", destination="owner/repo#17")],
        [_call("repo_exec", **target)],
    )
    handoff = fresh.auth_contexts[0].public_handoff
    assert handoff is not None and handoff.allows("pr_diff", target)
    assert not handoff.allows("repo_exec", target)
    [result] = [message for message in fresh.prompts[-1] if isinstance(message, ToolMessage)]
    assert result.name == "repo_exec" and result.status == "error"
    assert result.content == "public_handoff_scope_denied"
    assert not calls and not forge.calls


@pytest.mark.asyncio
async def test_fresh_graph_receives_only_the_handoff_tools(slack_case, monkeypatch):
    from mimir import tools as tool_module

    case = slack_case
    assemble_tools = tool_module.all_mimir_tools
    inventories = []
    graph_tools = []

    def record_inventory(**kwargs):
        tools = assemble_tools(**kwargs)
        inventories.append({candidate.name for candidate in tools})
        return tools

    def record_graph(**kwargs):
        graph_tools.append([candidate.name for candidate in kwargs["tools"]])
        return create_agent(**kwargs)

    monkeypatch.setattr(tool_module, "all_mimir_tools", record_inventory)
    monkeypatch.setattr("langchain.agents.create_agent", record_graph)
    _, fresh = await _request(
        case, "Post to <#CDEST>",
        [_call("handoff_public_action", action="send_message", destination="slack-CDEST")],
        [_call("send_message", channel_id="slack-CDEST", text="Hello from the fresh turn.")],
    )
    handoff = fresh.auth_contexts[0].public_handoff
    assert handoff is not None and case.records[-1].error is None
    [inventory] = inventories
    assert handoff.tools < inventory
    [names] = graph_tools
    assert sorted(names) == sorted(handoff.tools)


@pytest.mark.asyncio
async def test_origin_turn_enqueues_only_one_public_handoff(slack_case, monkeypatch):
    case = slack_case
    enqueue = AsyncMock(wraps=case.dispatcher.enqueue)
    monkeypatch.setattr(case.dispatcher, "enqueue", enqueue)
    options = {"action": "send_message", "destination": "slack-CDEST"}
    second = _call("handoff_public_action", **options)
    second.tool_calls[0]["id"] = "second-handoff"
    origin, _ = await _request(
        case, "Post to <#CDEST>", [_call("handoff_public_action", **options), second],
        [_call("send_message", channel_id="slack-CDEST", text="Hello from the fresh turn.")],
    )
    first_result, second_result = [message for message in origin.prompts[-1] if isinstance(message, ToolMessage)]
    assert first_result.status == "success" and "queued" in first_result.content
    assert second_result.tool_call_id == "second-handoff" and second_result.status == "error"
    assert second_result.content == "handoff_public_action refused: this request already has a handoff"
    [delivery] = [call.args[0] for call in enqueue.await_args_list if call.args[0].trigger == TRIGGER]
    assert delivery.public_handoff is not None
    assert [record.trigger for record in case.records] == ["user_message", TRIGGER]
    assert case.records[-1].error is None


@pytest.mark.asyncio
async def test_delivery_refuses_when_queued_requester_loses_admin(slack_case, monkeypatch):
    case = slack_case
    enqueue = case.dispatcher.enqueue
    held_deliveries = []

    async def hold_delivery(event, **kwargs):
        if event.trigger == TRIGGER:
            held_deliveries.append(event)
            return True
        return await enqueue(event, **kwargs)

    monkeypatch.setattr(case.dispatcher, "enqueue", hold_delivery)
    await _request(
        case, "Post to <#CDEST>",
        [_call("handoff_public_action", action="send_message", destination="slack-CDEST")],
    )
    [delivery] = held_deliveries
    handoff = delivery.public_handoff
    assert handoff is not None and create_auth_context(delivery, case.resolver).public_handoff is handoff

    identities = case.agent._config.home / "state" / "identities.yaml"
    identities.write_text(identities.read_text(encoding="utf-8").replace("[admin]", "[user]"), encoding="utf-8")
    case.resolver.reload()
    assert case.resolver.resolve(delivery.author) == handoff.requesting_admin
    assert create_auth_context(delivery, case.resolver).public_handoff is None

    built = []

    def record_graph(**kwargs):
        built.append(kwargs)
        return create_agent(**kwargs)

    monkeypatch.setattr("langchain.agents.create_agent", record_graph)
    record = await case.agent.run_turn(delivery)
    assert record.result_is_error and record.error == "requesting admin authorization is missing or no longer valid"
    assert not built
    case.client.conversations_info.assert_not_awaited()
    queued, refused = [call.kwargs for call in case.client.chat_postMessage.await_args_list]
    assert queued["text"] == f"Public action {handoff.id}: queued."
    assert refused["text"] == f"Public action {handoff.id}: refused — {record.error}."
    assert all(post["channel"] == "CORIGIN" and post["thread_ts"] == THREAD for post in (queued, refused))


@pytest.mark.asyncio
async def test_forge_handoff_carrier_without_admin_cannot_resolve_pr_scope(slack_case):
    case = slack_case
    await _request(case, "Review owner/repo#17", ())
    [origin] = case.events
    origin_auth = create_auth_context(origin, case.resolver, enforce=True)
    labels, _ = slack_handoff_payload_labels(origin, origin_auth)
    handoff = bind_public_handoff(
        origin, labels, origin_auth, handoff_id="test", action="pr_submit_review", destination="owner/repo#17",
    )
    delivery = AgentEvent(
        TRIGGER, origin.channel_id, author=origin.author, source="slack", source_id=handoff.id,
        public_handoff=handoff,
    )
    valid = create_auth_context(delivery, case.resolver, enforce=True, ifc_labels=InformationFlowLabels())
    assert valid.public_handoff is handoff and "admin" in valid.roles
    # Delivery normally drops the handoff on role revocation. Retain the
    # carrier here to test the independent role check at forge scope discovery.
    revoked = replace(valid, roles=("user",))
    assert revoked.public_handoff is handoff
    for stage in ("fetch", "accept"):
        assert can_resolve_forge_review_scope(valid, stage=stage, pr_author="author", self_login="reviewer")
        assert not can_resolve_forge_review_scope(revoked, stage=stage, pr_author="author", self_login="reviewer")


@pytest.mark.asyncio
async def test_fresh_turn_refuses_another_issue_without_posting(forge_case):
    case, forge = forge_case
    await _request(
        case, "Comment on owner/repo#17",
        [_call("handoff_public_action", action="issue_comment", destination="owner/repo#17")],
        [_call("issue_comment", repository="owner/repo", issue=18, body="wrong issue")],
    )
    assert [call for call in forge.calls if call[0] == "issue_target"] == [("issue_target", "owner/repo", 17)]
    assert not any(call[0] == "issue_comment" for call in forge.calls)
    assert "outside the authorized scope" in case.records[-1].error
    assert "refused" in case.client.chat_postMessage.call_args.kwargs["text"]


@pytest.mark.asyncio
async def test_fresh_turn_checks_scope_before_standing_pr_discovery(forge_case):
    case, forge = forge_case
    await _request(
        case, "Review owner/repo#17",
        [_call("handoff_public_action", action="pr_submit_review", destination="owner/repo#17")],
        [_call("pr_diff", repository="owner/repo", pull_request=18)],
    )
    assert not forge.calls, "scope refusal must precede the live PR fetch"
    assert "outside the authorized scope" in case.records[-1].error


@pytest.mark.asyncio
async def test_fresh_turn_obeys_taint_from_the_public_read(forge_case, monkeypatch):
    case, forge = forge_case
    # Simulate an exposed forge result whose adapter cannot attest its bytes.
    # The real gate must label the result as active untrusted ingest and veto
    # the following mutation, even though the handoff itself started clean.
    monkeypatch.setattr("mimir_cultivate.forge._publish_trusted_pr_label", lambda *args: None)
    _, fresh = await _request(
        case, "Review owner/repo#17",
        [_call("handoff_public_action", action="pr_submit_review", destination="owner/repo#17")],
        [
            _call("repo_checkout", repository="owner/repo", pull_request=17),
            _call("pr_diff", repository="owner/repo", pull_request=17),
            _call("pr_submit_review", repository="owner/repo", pull_request=17, verdict="comment", body="Review."),
        ],
    )
    assert any(call[0] == "diff" for call in forge.calls)
    assert fresh.auth_contexts[-1].ifc_state.has_untrusted_active_ingest()
    assert not any(call[0] == "review" for call in forge.calls)
    assert case.records[-1].error == "untrusted content blocked the action"


@pytest.mark.asyncio
@pytest.mark.parametrize("private", [False, True])
async def test_public_slack_post_handoff_uses_the_exact_verified_channel(slack_case, private):
    case = slack_case
    case.client.conversations_info.return_value["channel"]["is_private"] = private
    duplicate = _call("send_message", channel_id="slack-CDEST", text="A duplicate post.")
    duplicate.tool_calls[0]["id"] = "duplicate"
    _, fresh = await _request(
        case, "Post a greeting to <#CDEST|announcements>",
        [_call("handoff_public_action", action="send_message", destination="slack-CDEST")],
        [_call("send_message", channel_id="slack-CDEST", text="Hello from the public turn."), duplicate],
    )
    case.client.conversations_info.assert_awaited_once_with(channel="CDEST")
    posts = [call.kwargs for call in case.client.chat_postMessage.call_args_list]
    if private:
        assert not fresh.prompts
        assert case.records[-1].error == "the Slack destination could not be verified as public"
        assert [post["channel"] for post in posts] == ["CORIGIN", "CORIGIN"]
        return
    assert case.records[-1].error is None
    assert [post["channel"] for post in posts] == ["CORIGIN", "CDEST", "CORIGIN"]
    assert posts[1]["text"] == "Hello from the public turn."
    assert all(RECALL not in post["text"] for post in posts)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [
    "audit_unavailable", "extra_private_parameter", "wrong_destination", "unspecified_action",
    "untrusted_request",
])
async def test_refused_handoff_never_queues(slack_case, monkeypatch, failure):
    options = {"action": "issue_comment", "destination": "owner/repo#17"}
    text = "Comment on owner/repo#17"
    if failure == "audit_unavailable":
        def fail_audit(*args, **kwargs):
            raise OSError("test audit unavailable")

        monkeypatch.setattr("mimir.event_logger.log_durable_event_sync", fail_audit)
    elif failure == "extra_private_parameter":
        options["draft"] = RECALL
    elif failure == "wrong_destination":
        options["destination"] = "owner/repo#18"
    elif failure == "unspecified_action":
        text = "Read owner/repo#17, but do not comment."
    else:
        enqueue = slack_case.bridge.enqueue

        async def untrusted_enqueue(event):
            event.ifc_labels = InformationFlowLabels().with_source(SourceLabel(
                principal="external", domain="external", resource_id="fixture", bridge_instance="test",
                sensitivity="public", integrity="untrusted", integrity_effect="active_ingest",
            ))
            return await enqueue(event)

        slack_case.bridge.enqueue = untrusted_enqueue
    origin, fresh = await _request(
        slack_case, text, [_call("handoff_public_action", **options)],
    )
    assert len(slack_case.records) == 1 and not fresh.prompts
    assert any(isinstance(message, ToolMessage) and message.status == "error" for message in origin.prompts[-1])
    assert not slack_case.client.chat_postMessage.called


def test_fresh_grant_requires_the_same_authenticated_slack_admin(slack_case, monkeypatch):
    case = slack_case
    origin = AgentEvent(
        "user_message", "slack-CORIGIN", content="Post here", source="slack", author="slack-UADMIN",
        source_id=THREAD,
    )
    labels = InformationFlowLabels().with_label("public")
    handoff = bind_public_handoff(
        origin, labels, create_auth_context(origin, case.resolver),
        handoff_id="test-handoff", action="send_message", destination=origin.channel_id,
    )
    event = AgentEvent(
        TRIGGER, origin.channel_id, author=origin.author, source="slack", source_id=handoff.id,
        public_handoff=handoff,
    )

    def auth(delivery):
        return create_auth_context(delivery, case.resolver, enforce=True, ifc_labels=InformationFlowLabels())

    valid = auth(event)
    assert valid.public_handoff is handoff and "admin" in valid.roles
    for invalid in (
        replace(event, extra={HTTP_EVENT_INGRESS_EXTRA_KEY: "http_event"}),
        replace(event, channel_id="slack-COTHER"),
        replace(event, source="web"),
        replace(event, source_id="other"),
        replace(event, public_handoff=None),
        replace(event, public_handoff=replace(handoff, requesting_admin="other")),
    ):
        assert auth(invalid).public_handoff is None and auth(invalid).roles == ()
    with monkeypatch.context() as patched:
        # Same alias and canonical name, with its admin tier revoked.
        patched.setattr(
            case.resolver, "access_metadata",
            lambda _author: SimpleNamespace(roles=("user",), is_admin=False, is_authorized=True, is_service=False),
        )
        assert auth(event).public_handoff is None

    gate = ToolRegistry()
    for args in (
        {"channel_id": "slack-COTHER", "text": "Hello"},
        {"channel_id": origin.channel_id, "text": '<actions><react emoji=":ok:" /></actions>'},
    ):
        assert gate.authorize_tool("send_message", valid, arguments=args).reason == "public_handoff_scope_denied"
    assert gate.authorize_tool("memory_query", valid, arguments={}).reason == "public_handoff_scope_denied"


@pytest.mark.asyncio
async def test_handoff_refuses_a_repository_without_public_attestation(forge_case):
    case, forge = forge_case
    forge.repository_is_public = lambda _repo: False
    _, fresh = await _request(
        case, "Comment on owner/repo#17",
        [_call("handoff_public_action", action="issue_comment", destination="owner/repo#17")],
        [_call("issue_comment", repository="owner/repo", issue=17, body="Should not arrive.")],
    )
    assert not fresh.prompts and not forge.calls
    assert case.records[-1].error == "the repository could not be verified as public"


def test_github_public_visibility_requires_the_exact_repository(monkeypatch):
    forge = pytest.importorskip("mimir_cultivate.forge")
    client = forge.GitHubForgeClient(token="")
    response = {"full_name": "owner/repo", "visibility": "public", "private": False}
    monkeypatch.setattr(client, "_request", lambda *args: response)
    assert client.repository_is_public("owner/repo")
    response["full_name"] = "owner/other"
    assert not client.repository_is_public("owner/repo")
    response.update(full_name="owner/repo", visibility="private", private=True)
    assert not client.repository_is_public("owner/repo")


@pytest.mark.asyncio
async def test_handoff_refuses_a_provider_with_out_of_graph_tools(slack_case):
    case = slack_case
    case.agent._agent_model_spec = "claude-code:test"
    _, fresh = await _request(
        case, "Post to <#CDEST|announcements>",
        [_call("handoff_public_action", action="send_message", destination="slack-CDEST")],
        [_call("send_message", channel_id="slack-CDEST", text="Should not arrive.")],
    )
    assert not fresh.prompts
    assert case.records[-1].error == "the configured model provider cannot run an isolated tool turn"


@pytest.mark.asyncio
async def test_external_fetch_is_fresh_and_bound_to_one_approved_url(slack_case, monkeypatch):
    from mimir.tools import web

    case = slack_case
    url = "https://example.org/public-request"
    other_url = "https://example.org/other"
    monkeypatch.setenv("MIMIR_EGRESS_APPROVED_URLS", json.dumps([url, other_url]))
    monkeypatch.delenv("MIMIR_FETCH_URL_DISABLED", raising=False)
    monkeypatch.setattr(web, "_home", case.agent._config.home)
    monkeypatch.setattr(web, "_validate_fetch_url", lambda _url: None)
    downloads = []

    def download(*, url, target_path, **kwargs):
        downloads.append((url, web._authorized_fetch_urls.get()))
        content = b"fresh public bytes"
        target_path.write_bytes(content)
        return {"status": 200, "content_type": "text/plain", "bytes": len(content),
                "sha256": hashlib.sha256(content).hexdigest()}

    monkeypatch.setattr(web, "_download_url_bytes", download)
    _, fresh = await _request(
        case, f"Fetch {url}", [_call("handoff_public_action", action="fetch_url", destination=url)],
        [_call("fetch_url", url=other_url), _call("fetch_url", url=url)],
    )
    assert case.records[-1].error is None, (case.records[-1].events, downloads)
    assert downloads == [(url, frozenset({url}))]
    first = [message for message in fresh.prompts[-1] if isinstance(message, ToolMessage)][0]
    assert first.status == "error" and first.content == "public_handoff_scope_denied"
