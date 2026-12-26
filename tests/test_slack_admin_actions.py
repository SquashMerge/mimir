"""Slack ingress through an ordinary turn, SAGA recall and typed tool execution."""

from __future__ import annotations

import asyncio
import json
import struct
import subprocess
from dataclasses import replace
from functools import partial
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from langchain.agents import create_agent
from langchain.tools import ToolRuntime
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage, ToolMessage
from pydantic import Field

from mimir.access_control import RepoBindingResolution
from mimir.bridges.channel_scope import ChannelScope
from mimir.bridges.slack import SlackBridge
from mimir.channel_registry import ChannelRegistry
from mimir.dispatcher import Dispatcher
from mimir.identities import IdentityResolver
from mimir.models import AuthContext, InformationFlowLabels, SourceLabel
from mimir.plugins.manager import load_plugins
from mimir.saga.client import SagaStore
from mimir.saga.store import store
from mimir.saga.triples import store_triples
from mimir.tools import registry
from mimir.tools.budget_gate import BudgetGateMiddleware
from mimir.tools.memory import _MEMORY_STATE, memory_get
from mimir.tools.store import memory_store
from tests.test_agent import _build_agent


PUBLIC = "public deployment checklist"
PUBLIC_FORGE = "public forge release notes"
OWN_DM = "admin deployment datum"
OTHER_DM = "another user's deployment datum"
UNKNOWN = "unproven deployment datum"
BAD_ORIGIN = "DM with contradictory public visibility"
UNKNOWN_CHANNEL = "Slack group with contradictory public visibility"
NO_ORIGIN = "unattested provenance domain"
MALFORMED = "malformed provenance record"
LEGACY_OWNER = "unknown legacy owner"
RESTRICTED = "note based on another principal's private data"
LEGACY_PRIVATE = "private note with no derivation attestation"
LEGACY_PUBLIC = "Slack record without a conversation attestation"
PRIVATE_C_ORIGIN = "Slack private channel with historically public visibility"
LEGACY_SUMMARY = "unattested session summary"
PRIVATE_TRIPLE = "private-triple-datum"
TARGET = {"repository": "owner/repo", "pull_request": 17}
BODY = "The deployment checklist has been verified."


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
def saga_case(tmp_path, monkeypatch):
    def embed(_):
        return struct.pack("4f", 1, 0, 0, 0), "test", "test", 4

    monkeypatch.setattr("mimir.saga.client._query_embed_sync", lambda _: [1.0, 0.0, 0.0, 0.0])
    monkeypatch.setattr("mimir.saga.client._embed_text_sync", embed)
    saga = SagaStore(db_path=tmp_path / "recall.db", embedding_dim=4)
    conn = saga.connection()

    def add(content, owner, visibility, channel, domain, provenance):
        return store(
            conn, content, embed_fn=embed, owner_principal=owner, visibility=visibility,
            origin_channel=channel, origin_domain=domain, provenance=provenance,
        ).atom_id

    public_id = add(PUBLIC, "operator", "public", "slack-CRELEASE", "slack",
                    {"created_by": "operator", "slack_channel_type": "channel"})
    forge_id = add(PUBLIC_FORGE, "service:forge", "public", "owner/repo", "repository",
                   {"created_by": "service:forge"})
    own_id = add(OWN_DM, "operator", "private", "dm-slack-DORIGIN", "slack",
                 {"created_by": "operator", "author_release_eligible": True})
    other_id = add(OTHER_DM, "reader", "private", "dm-slack-DOTHER", "slack", {"created_by": "reader"})
    add(UNKNOWN, "operator", "public", "slack-CUNKNOWN", "slack", {"created_by": "reader"})
    add(BAD_ORIGIN, "operator", "public", "dm-discord-DORIGIN", "discord", {"created_by": "operator"})
    add(UNKNOWN_CHANNEL, "operator", "public", "slack-GOLD", "slack", {"created_by": "operator"})
    add(NO_ORIGIN, "operator", "public", "slack-CNOORIGIN", None, {"created_by": "operator"})
    malformed_id = add(MALFORMED, "operator", "public", "slack-CINVALID", "slack", {})
    conn.execute("UPDATE atoms SET provenance = '{' WHERE id = ?", (malformed_id,))
    conn.commit()
    add(LEGACY_OWNER, "legacy_admin", "public", "slack-CLEGACY", "slack", {"created_by": "legacy_admin"})
    restricted_id = add(RESTRICTED, "operator", "private", "dm-slack-DORIGIN", "slack",
                        {"created_by": "operator", "recall_restricted": True})
    legacy_id = add(LEGACY_PRIVATE, "operator", "private", "dm-slack-DORIGIN", "slack", {})
    add(LEGACY_PUBLIC, "operator", "public", "slack-COLD", "slack", {"created_by": "operator"})
    add(PRIVATE_C_ORIGIN, "operator", "public", "slack-CPRIVATE", "slack",
        {"created_by": "operator", "slack_channel_type": "group"})
    add(LEGACY_SUMMARY, "operator", "public", "slack-CLEGACY", "slack",
        {"created_by": "operator", "source_session_acl": True})
    triple = {"subject": "deployment", "predicate": "has", "object": PRIVATE_TRIPLE}
    # A triple can be narrower than the atom it points at after dedup.
    store_triples(conn, [triple], source_atom_id=public_id, evidence_ids=[own_id], embed_fn=embed)
    conn.commit()
    monkeypatch.setitem(_MEMORY_STATE, "client", saga)
    yield SimpleNamespace(
        saga=saga, public_id=public_id, forge_id=forge_id, own_id=own_id, other_id=other_id,
        restricted_id=restricted_id, legacy_id=legacy_id, add=add,
    )
    conn.close()


@pytest.fixture
def slack_case(tmp_path, monkeypatch, saga_case):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("MIMIR_ACCESS_CONTROL_ENFORCED", "1")
    monkeypatch.delenv("MIMIR_PLUGINS", raising=False)
    channels = ChannelRegistry()
    agent = _build_agent(tmp_path, fake_agent=None, fake_saga=saga_case.saga, channel_registry=channels)
    identities = agent._config.home / "state" / "identities.yaml"
    identities.parent.mkdir(exist_ok=True)
    identities.write_text(
        "people:\n"
        "  - canonical: operator\n    aliases: [slack-UADMIN]\n    access: {roles: [admin]}\n"
        "  - canonical: reader\n    aliases: [slack-UREADER]\n    access: {roles: [user]}\n",
        encoding="utf-8",
    )
    resolver = IdentityResolver(agent._config.home)
    resolver.reload()
    agent._identity_resolver = agent._buffer.resolver = resolver
    records = []

    async def run(event):
        records.append(await agent.run_turn(event))

    dispatcher = Dispatcher(agent._config, run, resolver=resolver)
    agent._dispatcher = dispatcher
    bridge = SlackBridge("test-bot", "test-app", dispatcher.enqueue)
    bridge.channel_scope = ChannelScope(allowed_bot_ids=frozenset({"slack-UADMIN"}))
    client = SimpleNamespace(
        users_info=AsyncMock(return_value={}),
        chat_postMessage=AsyncMock(return_value={"ok": True, "ts": "1734650200.006600"}),
    )
    bridge._app = SimpleNamespace(client=client)
    channels.register(bridge)
    monkeypatch.setitem(registry._STATE, "channel_registry", channels)
    return SimpleNamespace(
        agent=agent, dispatcher=dispatcher, bridge=bridge, client=client, records=records,
    )


@pytest.fixture
def forge_case(slack_case, tmp_path, monkeypatch):
    forge = pytest.importorskip("mimir_cultivate.forge")
    from mimir_cultivate import repository
    from tests.test_forge_tools import FakeForge, _bind_local_origin
    from tests.test_repo_tools import _fixture_git_env, _git, _repo_scope_and_state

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
    client = FakeForge()
    client.snapshot_heads = [scope.observed_head_sha]
    client.snapshot_author = "author"
    client.author_is_trusted = lambda repo, author: author in {"author", "contributor"}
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
    slack_case.tools = [repository.repo_checkout, repository.repo_cleanup, repository.repo_push,
                        forge.pr_comment, forge.pr_submit_review, forge.pr_diff, memory_get]
    return slack_case, client


async def _request(case, calls, *, channel_type="channel", user="UADMIN", **fields):
    model = ScriptedModel(messages=iter([*calls, AIMessage(content="done")]), disable_streaming=True)
    policy = case.agent._config.plugin_manager.policy
    case.agent._agent = create_agent(
        model=model, tools=case.tools, context_schema=AuthContext,
        middleware=[BudgetGateMiddleware(policy)],
    )
    channel = {"im": "DORIGIN", "group": "CPRIVATE", "mpim": "GORIGIN"}.get(channel_type, "CORIGIN")
    await case.bridge._on_message({
        "user": user, "channel": channel, "channel_type": channel_type,
        "ts": "1734650200.005000", "text": "Could you let the folks at owner/repo#17 know?",
        **fields,
    })
    try:
        async with asyncio.timeout(15):
            await asyncio.gather(*(queue.join() for queue in case.dispatcher._queues.values()))
    finally:
        await case.dispatcher.drain(timeout=2)
    [record] = case.records
    assert record.trigger == "user_message"
    assert not record.result_is_error, (record.error, record.events)
    return model


def _audits(case):
    return [
        event for line in (case.agent._config.home / "logs" / "events.jsonl").read_text().splitlines()
        if (event := json.loads(line)).get("authorization_kind") == "slack_admin_sink"
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(("channel_type", "action", "effect", "fields"), [
    ("channel", "pr_comment", "comment", {"bot_id": "BOPERATOR"}),
    ("im", "pr_comment", "comment", {}),
    ("group", "pr_submit_review", "review", {}),
])
async def test_admin_publishes_from_the_requesting_turn(forge_case, channel_type, action, effect, fields):
    case, forge = forge_case
    arguments = {**TARGET, "body": BODY}
    if action == "pr_submit_review":
        arguments["verdict"] = "comment"
    model = await _request(case, [
        _call("repo_checkout", **TARGET), _call(action, **arguments), _call("repo_cleanup", **TARGET),
    ], channel_type=channel_type, **fields)

    first_prompt = str(model.prompts[0])
    assert PUBLIC in first_prompt
    assert (OWN_DM in first_prompt) == (channel_type == "im")
    assert (PRIVATE_TRIPLE in first_prompt) == (channel_type == "im")
    assert OTHER_DM not in first_prompt and UNKNOWN not in first_prompt
    assert RESTRICTED not in first_prompt
    tool_results = {
        message.name: message.content for message in model.prompts[-1] if isinstance(message, ToolMessage)
    }
    writes = [entry for entry in forge.calls if entry[0] == effect]
    assert len(writes) == 1, tool_results
    [write] = writes
    assert write[1].pr_number == 17 and write[-1] == BODY
    if channel_type == "channel":
        assert model.auth_contexts[0].ifc_labels.labels == frozenset({"public"})
    assert any(event["type"] == "tool_result" and event["name"] == action and not event["is_error"]
               for event in case.records[0].events)
    [audit] = _audits(case)
    assert audit["source_turn_id"] == case.records[0].turn_id
    assert audit["authenticated_admin"]["canonical_principal"] == "operator"
    assert audit["origin_channel_id"] == case.records[0].channel_id
    assert audit["origin_channel_type"] == channel_type
    assert audit["action"] == action and audit["author_released"] == (channel_type != "channel")


@pytest.mark.asyncio
@pytest.mark.parametrize(("include_names", "listing_first"), [
    pytest.param(False, False, id="default"),
    pytest.param(True, False, id="names"),
    pytest.param(False, True, id="list-before-checkout"),
])
async def test_slack_admin_review_after_channel_listing(
    forge_case, monkeypatch, include_names, listing_first,
):
    case, forge = forge_case
    resolver = case.agent._identity_resolver
    identities = case.agent._config.home / "state" / "identities.yaml"
    with identities.open("a", encoding="utf-8") as file:
        file.write("channels:\n  - canonical: slack-CORIGIN\n    display_name: Review requests\n")
    resolver.reload()
    monkeypatch.setitem(registry._STATE, "identity_resolver", resolver)
    case.tools.append(registry.list_channels)

    listing_args = {"include_names": True} if include_names else {}
    list_channels = _call("list_channels", **listing_args)
    checkout = _call("repo_checkout", **TARGET)
    model = await _request(case, [
        *([list_channels, checkout] if listing_first else [checkout, list_channels]),
        _call("pr_submit_review", **TARGET, verdict="comment", body=BODY),
        _call("repo_cleanup", **TARGET),
    ], text="Review owner/repo#17, please.")

    results = {message.name: message for message in model.prompts[-1] if isinstance(message, ToolMessage)}
    assert results["repo_checkout"].status == "success", results["repo_checkout"].content
    listing = results["list_channels"]
    assert listing.status == "success", listing.content
    assert json.loads(listing.content)["channels"][0]["channel_id"] == "slack-CORIGIN"
    review = results["pr_submit_review"]
    reviews = [entry for entry in forge.calls if entry[0] == "review"]
    if include_names:
        assert review.status == "error", review.content
        assert "channel_metadata: slack-CORIGIN" in review.content
        assert reviews == []
        audits = [
            json.loads(line)
            for line in (case.agent._config.home / "logs" / "events.jsonl").read_text().splitlines()
        ]
        assert any(
            event["type"] == "write_blocked_by_untrusted_ingest" and event["tool"] == "pr_submit_review"
            for event in audits
        )
    else:
        assert review.status == "success", review.content
        cleanup = results["repo_cleanup"]
        assert cleanup.status == "success", cleanup.content
        assert json.loads(cleanup.content)["removed"] is True
        [review_write] = reviews
        assert review_write[1].canonical_repo == TARGET["repository"]
        assert review_write[1].pr_number == TARGET["pull_request"]
        assert review_write[-1] == BODY


@pytest.mark.asyncio
async def test_default_channel_listing_stays_internal_in_public_slack(slack_case, monkeypatch):
    monkeypatch.setitem(registry._STATE, "identity_resolver", slack_case.agent._identity_resolver)
    slack_case.tools = [registry.list_channels, registry.send_message]
    model = await _request(slack_case, [
        _call("list_channels"),
        _call("send_message", channel_id="slack-CORIGIN", text="Live prefix: slack-"),
    ])

    results = {message.name: message for message in model.prompts[-1] if isinstance(message, ToolMessage)}
    assert results["list_channels"].status == "success"
    assert "slack-" in json.loads(results["list_channels"].content)["live_prefixes"]
    assert results["send_message"].status == "error"
    assert "ifc_label_blocked:same_channel" in results["send_message"].content
    assert not _audits(slack_case)


@pytest.mark.asyncio
async def test_public_turn_recall_excludes_dm_atoms_even_for_an_admin(slack_case):
    slack_case.tools = [registry.send_message]
    model = await _request(slack_case, [])
    prompt = str(model.prompts[0])
    assert PUBLIC in prompt
    assert PUBLIC_FORGE in prompt
    assert OWN_DM not in prompt
    assert OTHER_DM not in prompt
    assert PRIVATE_TRIPLE not in prompt
    excluded = (
        UNKNOWN, BAD_ORIGIN, UNKNOWN_CHANNEL, NO_ORIGIN, MALFORMED, LEGACY_OWNER, LEGACY_SUMMARY,
        LEGACY_PUBLIC, PRIVATE_C_ORIGIN,
    )
    assert [datum for datum in excluded if datum in prompt] == []


@pytest.mark.asyncio
async def test_automatic_recall_enforces_audience_in_shadow_without_changing_explicit_reads(saga_case):
    auth = AuthContext(
        principal="slack-UADMIN", canonical_principal="operator", roles=("admin",),
        event_ingress=None, trigger="user_message", channel_id="slack-CORIGIN",
        slack_channel_type="channel", interactivity=None, enforcement_enabled=False,
    )
    scoped = await saga_case.saga.query("deployment", auth_context=auth, audience_scoped=True)
    explicit = await saga_case.saga.query("deployment", auth_context=auth)
    assert {atom["id"] for atom in scoped["observations"] + scoped["raws"]} == {
        saga_case.public_id, saga_case.forge_id,
    }
    assert scoped["triples"] == []
    assert {atom["id"] for atom in explicit["observations"] + explicit["raws"]} >= {
        saga_case.public_id, saga_case.own_id, saga_case.other_id,
    }
    assert {triple["object"] for triple in explicit["triples"]} == {PRIVATE_TRIPLE}


@pytest.mark.asyncio
@pytest.mark.parametrize("channel_type", ["channel", "im"])
async def test_explicit_read_of_another_principal_still_blocks_public_sink(forge_case, saga_case, channel_type):
    case, forge = forge_case
    model = await _request(case, [
        _call("repo_checkout", **TARGET),
        _call("memory_get", atom_ids=[saga_case.other_id]),
        _call("pr_comment", **TARGET, body=BODY),
        _call("repo_cleanup", **TARGET),
    ], channel_type=channel_type)
    results = {message.name: message for message in model.prompts[-1] if isinstance(message, ToolMessage)}
    assert OTHER_DM in results["memory_get"].content
    assert results["pr_comment"].status == "error"
    assert "ifc_label_blocked:forge" in results["pr_comment"].content
    assert not any(call[0] == "comment" for call in forge.calls)
    assert not _audits(case)


@pytest.mark.asyncio
@pytest.mark.parametrize(("atom_field", "content", "released"), [
    ("restricted_id", RESTRICTED, False),
    ("legacy_id", LEGACY_PRIVATE, False),
    ("own_id", OWN_DM, True),
])
async def test_explicit_read_requires_derivation_proof_for_author_release(
    slack_case, saga_case, atom_field, content, released,
):
    slack_case.tools = [memory_get, registry.send_message]
    model = await _request(slack_case, [
        _call("memory_get", atom_ids=[getattr(saga_case, atom_field)]),
        _call("send_message", channel_id="slack-CDEST", text="Public update."),
    ], channel_type="im")
    results = {message.name: message for message in model.prompts[-1] if isinstance(message, ToolMessage)}
    assert content in results["memory_get"].content
    assert (results["send_message"].status != "error") is released
    assert any(call.kwargs["channel"] == "CDEST" for call in slack_case.client.chat_postMessage.await_args_list) is released
    assert bool(_audits(slack_case)) is released


def _written_atom(saga, content):
    (atom_id, raw_provenance), = saga.run_locked_read(lambda conn: conn.execute(
        "SELECT id, provenance FROM atoms WHERE content = ? AND tombstoned = 0", (content,),
    ).fetchall())
    return atom_id, json.loads(raw_provenance)


def _write_runtime(auth):
    return ToolRuntime(
        state={}, context=auth, config={}, stream_writer=lambda _: None, tool_call_id="write", store=None,
    )


@pytest.mark.asyncio
async def test_shared_private_input_stays_restricted_after_store_and_read(slack_case, saga_case):
    channel = "slack-CPRIVATE"
    labels = InformationFlowLabels(sources=(SourceLabel(
        principal="operator", domain="channel", resource_id=channel, bridge_instance="slack",
        sensitivity="private", authorized_principals=frozenset({"operator", "reader"}),
        integrity="trusted",
    ),))
    auth = AuthContext(
        principal="slack-UADMIN", canonical_principal="operator", roles=("admin",),
        event_ingress=None, trigger="user_message", channel_id=channel, interactivity=None,
        enforcement_enabled=True, slack_channel_type="group", ifc_labels=labels,
    )
    note = "A note about the team's private deployment"
    result = await memory_store.coroutine(note, "semantic", runtime=_write_runtime(auth))
    atom_id, provenance = _written_atom(saga_case.saga, note)
    assert result == f"memory_store: stored atom_id={atom_id}"

    slack_case.tools = [memory_get, registry.send_message]
    model = await _request(slack_case, [
        _call("memory_get", atom_ids=[atom_id]),
        _call("send_message", channel_id="slack-CDEST", text="Public update."),
    ], channel_type="im")
    results = {message.name: message for message in model.prompts[-1] if isinstance(message, ToolMessage)}
    assert note in results["memory_get"].content
    assert "ifc_label_blocked" in results["send_message"].content
    assert not any(call.kwargs["channel"] == "CDEST" for call in slack_case.client.chat_postMessage.await_args_list)
    assert not _audits(slack_case)
    assert provenance["recall_restricted"] is True
    assert "author_release_eligible" not in provenance


@pytest.mark.asyncio
@pytest.mark.parametrize(("parent_field", "parent_content", "eligible"), [
    pytest.param("restricted_id", RESTRICTED, False, id="restricted"),
    pytest.param("legacy_id", LEGACY_PRIVATE, False, id="legacy"),
    pytest.param("own_id", OWN_DM, True, id="eligible"),
])
async def test_memory_store_inherits_live_saga_release_restriction(
    slack_case, saga_case, parent_field, parent_content, eligible,
):
    parent_id = getattr(saga_case, parent_field)
    slack_case.tools = [memory_get]
    model = await _request(slack_case, [
        _call("memory_get", atom_ids=[parent_id]),
    ], channel_type="im")
    [read] = [message for message in model.prompts[-1] if isinstance(message, ToolMessage)]
    assert parent_content in read.content

    # Exercise the writer's independent attestation using the read's actual
    # live IFC state. The Slack middleware can separately refuse SAGA sinks.
    auth = model.auth_contexts[-1]
    [parent_source] = [
        source for source in auth.ifc_state.current(auth.ifc_labels).sources
        if source.resource_id == f"atom:{parent_id}" and source.source_kind == "protected_tool"
    ]
    assert parent_source.authorized_principals == frozenset({"operator"})
    assert parent_source.author_release_eligible is eligible
    note = "A new paraphrase of the explicitly read note"
    result = await memory_store.coroutine(note, "semantic", runtime=_write_runtime(auth))
    assert result.startswith("memory_store: stored atom_id="), result
    atom_id, provenance = _written_atom(saga_case.saga, note)
    assert result == f"memory_store: stored atom_id={atom_id}"
    if eligible:
        assert provenance["author_release_eligible"] is True
        assert "recall_restricted" not in provenance
    else:
        assert provenance["recall_restricted"] is True
        assert "author_release_eligible" not in provenance


@pytest.mark.asyncio
@pytest.mark.parametrize("provenance", [
    pytest.param({"created_by": "operator", "recall_restricted": True}, id="restricted"),
    pytest.param({"created_by": "reader"}, id="owner-mismatch"),
])
async def test_explicit_read_rejects_conflicting_release_attestation(slack_case, saga_case, provenance):
    note = "Private note with a contradictory release attestation"
    atom_id = saga_case.add(
        note, "operator", "private", "dm-slack-DORIGIN", "slack",
        {**provenance, "author_release_eligible": True},
    )
    slack_case.tools = [memory_get, registry.send_message]
    model = await _request(slack_case, [
        _call("memory_get", atom_ids=[atom_id]),
        _call("send_message", channel_id="slack-CDEST", text="Public update."),
    ], channel_type="im")
    results = {message.name: message for message in model.prompts[-1] if isinstance(message, ToolMessage)}
    assert note in results["memory_get"].content
    assert results["send_message"].status == "error"
    assert "ifc_label_blocked" in results["send_message"].content
    assert not _audits(slack_case)


@pytest.mark.asyncio
async def test_decoded_source_label_cannot_grant_author_release(slack_case):
    decoded = SourceLabel.from_record({
        "principal": "operator", "domain": "saga", "resource_id": "atom:archived",
        "bridge_instance": "saga", "sensitivity": "private", "authorized_principals": ["operator"],
        "source_kind": "protected_tool", "integrity": "trusted", "author_release_eligible": True,
    })
    assert decoded.is_complete
    enqueue = slack_case.bridge.enqueue

    async def with_decoded_label(event):
        event.ifc_labels = InformationFlowLabels(sources=(decoded,))
        return await enqueue(event)

    slack_case.bridge.enqueue = with_decoded_label
    slack_case.tools = [registry.send_message]
    model = await _request(slack_case, [
        _call("send_message", channel_id="slack-CDEST", text="Public update."),
    ], channel_type="im")
    [result] = [message for message in model.prompts[-1] if isinstance(message, ToolMessage)]
    assert result.status == "error" and "ifc_label_blocked" in result.content
    assert not any(call.kwargs["channel"] == "CDEST" for call in slack_case.client.chat_postMessage.await_args_list)
    assert not _audits(slack_case)


@pytest.mark.asyncio
async def test_authenticated_web_audience_recalls_only_own_private_atoms(slack_case, saga_case):
    from mimir.access_control import create_auth_context
    from mimir.agent import _auto_recall_source_labels
    from mimir.harness_egress import harness_sink_allowed
    from mimir.models import AgentEvent
    from mimir.web_channels import web_channel_for_identity

    channel = web_channel_for_identity("operator")
    event = AgentEvent(
        trigger="user_message", channel_id=channel,
        author="operator", source="web",
    )
    auth = create_auth_context(
        event, slack_case.agent._identity_resolver, enforce=True,
        audience_provider=slack_case.agent._audience_provider,
    )

    payload = await saga_case.saga.query("deployment", auth_context=auth, audience_scoped=True)
    found = {atom["id"] for atom in payload["raws"] + payload["observations"]}
    assert saga_case.own_id in found
    assert saga_case.other_id not in found
    assert harness_sink_allowed("harness_auto_deliver", channel, _auto_recall_source_labels(payload), auth)

    for unverified in (
        replace(auth, event_ingress="http_event"),
        replace(auth, channel_id=web_channel_for_identity("reader")),
    ):
        payload = await saga_case.saga.query("deployment", auth_context=unverified, audience_scoped=True)
        found = {atom["id"] for atom in payload["raws"] + payload["observations"]}
        assert saga_case.own_id not in found


@pytest.mark.asyncio
async def test_slack_admin_can_post_to_multiple_channels_with_separate_audits(slack_case):
    slack_case.tools = [registry.send_message]
    first = _call("send_message", channel_id="slack-CFIRST", text="First update.")
    second = _call("send_message", channel_id="slack-CSECOND", text="Second update.")
    second.tool_calls[0]["id"] = "second-message"
    await _request(slack_case, [first, second])

    assert [call.kwargs["channel"] for call in slack_case.client.chat_postMessage.await_args_list] == [
        "CFIRST", "CSECOND",
    ]
    assert [event["destination"] for event in _audits(slack_case)] == ["slack-CFIRST", "slack-CSECOND"]


@pytest.mark.asyncio
@pytest.mark.parametrize(("user", "channel_type", "target"), [
    ("UREADER", "channel", "slack-CDEST"),
    ("UADMIN", None, "slack-CDEST"),
    ("UADMIN", None, "slack-CORIGIN"),
])
async def test_slack_post_requires_existing_authority_and_known_origin(slack_case, user, channel_type, target):
    slack_case.tools = [registry.send_message]
    model = await _request(slack_case, [
        _call("send_message", channel_id=target, text="Public update."),
    ], user=user, channel_type=channel_type)

    [result] = [message for message in model.prompts[-1] if isinstance(message, ToolMessage)]
    assert result.status == "error"
    assert not any(call.kwargs["channel"] == target.removeprefix("slack-")
                   for call in slack_case.client.chat_postMessage.await_args_list)
    assert not _audits(slack_case)


@pytest.mark.asyncio
@pytest.mark.parametrize(("owner", "acl", "resource"), [
    pytest.param("reader", {"operator"}, "atom:other", id="foreign-owner"),
    pytest.param("operator", {"operator", "reader"}, "atom:shared", id="shared-acl"),
    pytest.param("operator", {"operator"}, None, id="missing-provenance"),
])
async def test_dm_release_requires_own_complete_exclusive_source(slack_case, owner, acl, resource):
    slack_case.tools = [registry.send_message]
    enqueue = slack_case.bridge.enqueue

    async def with_private_read(event):
        event.ifc_labels = InformationFlowLabels(sources=(SourceLabel(
            principal=owner, domain="saga", resource_id=resource, bridge_instance="saga",
            sensitivity="private", authorized_principals=frozenset(acl),
            source_kind="protected_tool", integrity="trusted",
        ),))
        return await enqueue(event)

    slack_case.bridge.enqueue = with_private_read
    model = await _request(slack_case, [
        _call("send_message", channel_id="slack-CDEST", text="Public update."),
    ], channel_type="im")
    [result] = [message for message in model.prompts[-1] if isinstance(message, ToolMessage)]
    assert result.status == "error" and "ifc_label_blocked" in result.content
    assert not any(call.kwargs["channel"] == "CDEST"
                   for call in slack_case.client.chat_postMessage.await_args_list)
    assert not _audits(slack_case)


@pytest.mark.asyncio
async def test_private_channel_history_from_another_member_blocks_public_post(slack_case):
    slack_case.tools = [registry.send_message]
    buffer = slack_case.agent._buffer
    await buffer.append(buffer.make_message(
        channel_id="slack-CPRIVATE", source="slack", kind="user_message",
        content=OTHER_DM, author="slack-UREADER", integrity="trusted",
    ))
    model = await _request(slack_case, [
        _call("send_message", channel_id="slack-CDEST", text="Public update."),
    ], channel_type="group")

    assert OTHER_DM in str(model.prompts[0])
    [result] = [message for message in model.prompts[-1] if isinstance(message, ToolMessage)]
    assert result.status == "error" and "ifc_label_blocked" in result.content
    assert not _audits(slack_case)


@pytest.mark.asyncio
async def test_public_post_is_refused_when_admin_audit_cannot_be_written(slack_case, monkeypatch):
    from mimir import event_logger

    slack_case.tools = [registry.send_message]
    durable_log = event_logger.log_durable_event_sync

    def fail_audit(*args, **kwargs):
        if kwargs.get("authorization_kind") == "slack_admin_sink":
            raise OSError("audit unavailable")
        return durable_log(*args, **kwargs)

    monkeypatch.setattr(event_logger, "log_durable_event_sync", fail_audit)
    model = await _request(slack_case, [
        _call("send_message", channel_id="slack-CDEST", text="Public update."),
    ])
    [result] = [message for message in model.prompts[-1] if isinstance(message, ToolMessage)]
    assert result.status == "error" and "audit failed" in result.content
    assert not any(call.kwargs["channel"] == "CDEST"
                   for call in slack_case.client.chat_postMessage.await_args_list)


@pytest.mark.asyncio
async def test_untrusted_forge_read_still_blocks_repo_push(forge_case, monkeypatch):
    case, forge = forge_case
    monkeypatch.setattr("mimir_cultivate.forge._publish_trusted_pr_label", lambda *args: None)
    model = await _request(case, [
        _call("repo_checkout", **TARGET),
        _call("pr_diff", **TARGET),
        _call("repo_push", **TARGET),
        _call("repo_cleanup", **TARGET),
    ])

    results = {message.name: message for message in model.prompts[-1] if isinstance(message, ToolMessage)}
    assert any(call[0] == "diff" for call in forge.calls)
    assert results["repo_push"].status == "error"
    assert "untrusted outside content" in results["repo_push"].content
    assert not _audits(case)
