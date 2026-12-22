"""Tests for ``mimir.poller_recovery`` — framework recovery of poller
turns whose triggered turn failed (chainlink #262).

The reconciler reads ``turn_failed`` / ``turn_completed`` outcome records
(stamped with ``source_id`` by #517) from a synthetic events.jsonl and
acts on the matching in-flight stash entries. No real agent / dispatcher
is involved — outcomes are written directly and ``enqueue`` is a fake.
"""
from __future__ import annotations

import json
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from mimir import event_logger, poller_hooks, poller_recovery, pollers
from mimir.access_control import (
    CapabilityTier, SinkGate, build_trigger_service_principal, create_auth_context,
)
from mimir.models import AgentEvent, InformationFlowLabels, SourceLabel


@pytest.fixture
def selected_repository_policy():
    from importlib.metadata import PackageNotFoundError, version
    from mimir.plugins.core import policy_scope
    from mimir.plugins.manager import load_plugins

    try:
        version("mimir-cultivate")
    except PackageNotFoundError:
        pytest.skip("selected repository policy requires installed Cultivate")
    with policy_scope(load_plugins(enable="cultivate").policy):
        yield


def _ts(seconds_ago: float) -> str:
    return (datetime.now(tz=timezone.utc) - timedelta(seconds=seconds_ago)).isoformat()


def _write_outcome(events_path: Path, *, type_: str, channel_id: str,
                   source_id: str, ts: str,
                   result_subtype: str | None = None, **fields) -> None:
    events_path.parent.mkdir(parents=True, exist_ok=True)
    rec = {"type": type_, "timestamp": ts,
           "channel_id": channel_id, "source_id": source_id}
    if result_subtype is not None:
        rec["result_subtype"] = result_subtype
    rec.update(fields)
    with events_path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(rec) + "\n")


def _write_unclean_restart(events_path: Path, *, ts: str) -> None:
    events_path.parent.mkdir(parents=True, exist_ok=True)
    with events_path.open("a", encoding="utf-8") as f:
        f.write(json.dumps({
            "type": "liveness_unclean_restart",
            "timestamp": ts,
        }) + "\n")


def _set_enqueued_at(persist_dir: Path, source_id: str, ts: str) -> None:
    state = poller_recovery._load_state(persist_dir)
    state["inflight"][source_id]["enqueued_at"] = ts
    poller_recovery._save_state(persist_dir, state)


def _make_event(source_id: str, *, channel_id: str = "poller:gmail",
                items: list | None = None) -> AgentEvent:
    return AgentEvent(
        trigger="poller",
        channel_id=channel_id,
        content="do the thing",
        source_id=source_id,
        source="poller",
        extra={"poller_name": "gmail", "items": items or [{"id": "m1"}]},
    )


class _FakeEnqueue:
    def __init__(self) -> None:
        self.calls: list[AgentEvent] = []

    async def __call__(self, event: AgentEvent) -> bool:
        self.calls.append(event)
        return True


@pytest.mark.parametrize(
    ("live_head", "live_author", "live_base", "stashed_integrity", "expected"),
    [
        ("a" * 40, "mimir-bot", "b" * 40, "untrusted", "trusted"),
        ("c" * 40, "mimir-bot", "b" * 40, "trusted", "untrusted"),
        ("a" * 40, "other-user", "b" * 40, "trusted", "untrusted"),
        (None, "mimir-bot", "b" * 40, "trusted", "deferred"),
        ("a" * 40, "mimir-bot", "c" * 40, "trusted", "untrusted"),
        ("a" * 40, "mimir-bot", None, "trusted", "deferred"),
    ],
)
async def test_unclean_replay_reattests_live_pr_and_ignores_stashed_integrity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    live_head: str | None, live_author: str, live_base: str | None,
    stashed_integrity: str, expected: str,
    selected_repository_policy,
) -> None:
    authority = build_trigger_service_principal(
        canonical="poller:github-activity", trigger="poller", profile="github",
        tier=CapabilityTier.CODE_EXECUTION, capabilities=("repo_test",),
        creation_path="test",
    )
    item = {
        "event_type": "pr_mergeability_rebase", "repo": "acme/widget", "number": 11,
        "url": "https://github.com/acme/widget/pull/11", "author": "mimir-bot",
        "head_repo": "acme/widget", "head_remote": "origin",
        "head_ref": "worklink/11", "head_sha": "a" * 40,
        "base_ref": "main", "base_sha": "b" * 40,
    }
    live = {
        "state": "open", "number": 11, "html_url": item["url"],
        "user": {"login": live_author},
        "head": {"ref": item["head_ref"], "sha": live_head,
                 "repo": {"full_name": item["repo"]}},
        # GitHub's PR-recorded base is stale; only the branch ref attests the tip.
        "base": {"ref": item["base_ref"], "sha": "d" * 40},
    }
    calls: list[str] = []

    def attest(endpoint: str, token: str):
        calls.append(endpoint)
        assert token == "server-token"
        if endpoint == "repos/acme/widget/pulls/11":
            return (200, live) if live_head is not None else None
        assert endpoint == "repos/acme/widget/git/ref/heads/main"
        return (200, {
            "ref": "refs/heads/main", "object": {"type": "commit", "sha": live_base},
        }) if live_base is not None else None

    monkeypatch.setattr(pollers, "_github_api_attestation", attest)
    event = _make_event("sid-pr", channel_id="poller:github-activity", items=[item])
    event.service_principal = authority.canonical
    event.service_authority = authority
    event.ifc_labels = InformationFlowLabels().with_source(SourceLabel(
        principal=f"service:{authority.canonical}", domain="channel",
        resource_id=event.channel_id, bridge_instance="poller",
        sensitivity="internal",
        authorized_principals=frozenset({f"service:{authority.canonical}"}),
        source_kind="service", integrity=stashed_integrity,
    ))
    await poller_recovery.stash_enqueued_event(tmp_path, event)
    _set_enqueued_at(tmp_path, event.source_id, _ts(30))
    events = tmp_path / "events.jsonl"
    _write_unclean_restart(events, ts=_ts(10))
    enqueue = _FakeEnqueue()
    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="github-activity", channel_id=event.channel_id,
        persist_dir=tmp_path, events_path=events, enqueue=enqueue,
        service_principal=authority.canonical, service_authority=authority,
        trust_source="github", github_token="server-token",
        github_self_login="mimir-bot", recover_failed_turns=False,
    )

    assert summary["unclean_reenqueued"] == int(expected != "deferred")
    expected_calls = ["repos/acme/widget/pulls/11"]
    if live_head == item["head_sha"] and live_author == item["author"]:
        expected_calls.append("repos/acme/widget/git/ref/heads/main")
    assert calls == expected_calls
    if expected == "deferred":
        assert summary["deferred"] == 1
        assert enqueue.calls == []
        saved = poller_recovery._load_state(tmp_path)["inflight"]["sid-pr"]
        assert saved["attempts"] == 0
        assert "unclean_replayed_at" not in saved
        return
    [replayed] = enqueue.calls
    [source] = replayed.ifc_labels.sources
    assert source.integrity == expected
    assert source.domain_qualifier == "poller_recovery"
    assert replayed.extra[poller_recovery.POLLER_RECOVERY_REPLAY_EXTRA_KEY] is True
    auth = create_auth_context(replayed, enforce=True)
    assert auth.repo_pr_action_scope is None  # recovery cannot mint poller payload scopes
    decision = SinkGate.check_sink_flow(
        "repo_test", "acme/widget#pull/11", replayed.ifc_labels, auth,
        enforce=True, repo_pr_action_scope=object(),
    )
    assert decision.allowed is (expected == "trusted")


async def test_unclean_replay_actor_attestation_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    item = {
        "repo": "acme/widget", "event_type": "issue_opened",
        "url": "https://github.com/acme/widget/issues/12",
        "actor": "forged", "author_is_trusted": True,
    }
    event = _make_event("sid-actor", channel_id="poller:github-activity", items=[item])
    await poller_recovery.stash_enqueued_event(tmp_path, event, pending_enqueue=True)
    calls: list[str] = []

    def attest(endpoint: str, token: str):
        calls.append(endpoint)
        if endpoint == "repos/acme/widget/issues/12":
            return 200, {"user": {"login": "former-member"}}
        return 404, None

    monkeypatch.setattr(pollers, "_github_api_attestation", attest)
    enqueue = _FakeEnqueue()
    await poller_recovery.reconcile_failed_turns(
        poller_name="github-activity", channel_id=event.channel_id,
        persist_dir=tmp_path, events_path=tmp_path / "events.jsonl", enqueue=enqueue,
        service_principal="poller:github-activity", service_authority=object(),
        trust_source="github", github_token="server-token",
    )
    [replayed] = enqueue.calls
    assert replayed.ifc_labels.sources[0].integrity == "untrusted"
    assert replayed.extra["items"][0]["actor"] == "former-member"
    assert replayed.extra["items"][0]["author_is_trusted"] is False
    assert calls == [
        "repos/acme/widget/issues/12",
        "repos/acme/widget/collaborators/former-member",
        "orgs/acme/memberships/former-member",
    ]


@pytest.mark.parametrize("items", [[], [{
    "repo": "acme/widget", "event_type": "issue_opened",
    "url": "https://github.com/acme/widget/issues/12",
    "actor": "forged", "author_is_trusted": True,
}]])
async def test_recovery_does_not_trust_empty_or_unattested_github_batch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, items: list[dict],
) -> None:
    monkeypatch.setattr(pollers, "_github_api_attestation", lambda *args: None)
    event = _make_event("sid-batch", channel_id="poller:github-activity", items=items)
    # _make_event uses its default item for an empty list; explicitly restore it.
    event.extra["items"] = items
    await poller_recovery.stash_enqueued_event(tmp_path, event, pending_enqueue=True)
    enqueue = _FakeEnqueue()
    await poller_recovery.reconcile_failed_turns(
        poller_name="github-activity", channel_id=event.channel_id,
        persist_dir=tmp_path, events_path=tmp_path / "events.jsonl", enqueue=enqueue,
        service_principal="poller:github-activity", service_authority=object(),
        trust_source="github", github_token="server-token",
    )
    [replayed] = enqueue.calls
    assert replayed.ifc_labels.sources[0].integrity == "untrusted"
    if items:
        assert replayed.extra["items"][0]["actor"] is None
        assert replayed.extra["items"][0]["author_is_trusted"] is False


@pytest.mark.parametrize("trusted_first", [True, False])
async def test_recovery_mixed_batch_requires_every_item_to_attest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, trusted_first: bool,
) -> None:
    items = [{
        "repo": "acme/widget", "event_type": "issue_opened",
        "url": f"https://github.com/acme/widget/issues/{number}",
        "actor": "stashed-actor", "author_is_trusted": True,
    } for number in (11, 12)]
    if not trusted_first:
        items.reverse()
    calls = []

    def content_author(repo, item, token):
        calls.append(item["url"])
        return "member" if item["url"].endswith("/11") else "outsider"

    monkeypatch.setattr(pollers, "_github_content_author", content_author)
    monkeypatch.setattr(
        pollers, "_github_author_is_trusted",
        lambda repo, author, token: author == "member",
    )
    event = _make_event("sid-mixed", channel_id="poller:github-activity", items=items)
    await poller_recovery.stash_enqueued_event(tmp_path, event, pending_enqueue=True)
    enqueue = _FakeEnqueue()
    await poller_recovery.reconcile_failed_turns(
        poller_name="github-activity", channel_id=event.channel_id,
        persist_dir=tmp_path, events_path=tmp_path / "events.jsonl", enqueue=enqueue,
        service_principal="poller:github-activity", service_authority=object(),
        trust_source="github", github_token="server-token",
    )
    [replayed] = enqueue.calls
    assert replayed.ifc_labels.sources[0].integrity == "untrusted"
    assert calls == [item["url"] for item in items]
    assert [item["author_is_trusted"] for item in replayed.extra["items"]] == (
        [True, False] if trusted_first else [False, True]
    )


@pytest.mark.parametrize("raising_helper", [
    "_github_content_author", "_github_author_is_trusted",
    "_github_framework_trigger_is_trusted",
])
async def test_recovery_attestation_exception_fails_closed_and_clears_actor_claims(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, raising_helper: str,
) -> None:
    framework = raising_helper == "_github_framework_trigger_is_trusted"
    item = {
        "repo": "acme/widget",
        "event_type": "pr_mergeability_rebase" if framework else "issue_opened",
        "url": "https://github.com/acme/widget/issues/12",
        "actor": "stashed-actor", "author_is_trusted": True,
    }
    calls = []

    def raises(*args):
        calls.append(raising_helper)
        raise RuntimeError("test attestation unavailable")

    monkeypatch.setattr(pollers, "_github_content_author", lambda *args: "live-member")
    monkeypatch.setattr(pollers, "_github_author_is_trusted", lambda *args: True)
    monkeypatch.setattr(pollers, raising_helper, raises)
    event = _make_event("sid-exception", channel_id="poller:github-activity", items=[item])
    await poller_recovery.stash_enqueued_event(tmp_path, event, pending_enqueue=True)
    enqueue = _FakeEnqueue()
    await poller_recovery.reconcile_failed_turns(
        poller_name="github-activity", channel_id=event.channel_id,
        persist_dir=tmp_path, events_path=tmp_path / "events.jsonl", enqueue=enqueue,
        service_principal="poller:github-activity", service_authority=object(),
        trust_source="github", github_token="server-token",
    )
    assert calls == [raising_helper]
    if framework:
        assert enqueue.calls == []
        saved = poller_recovery._load_state(tmp_path)["inflight"]["sid-exception"]
        assert saved["pending_enqueue"] is True
        assert saved["attempts"] == 0
        return
    [replayed] = enqueue.calls
    assert replayed.ifc_labels.sources[0].integrity == "untrusted"
    if not framework:
        [replayed_item] = replayed.extra["items"]
        assert replayed_item["actor"] is None
        assert replayed_item["author_is_trusted"] is False


# ── stash ────────────────────────────────────────────────────────────


async def test_stash_roundtrip(tmp_path: Path):
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-1"))
    state = poller_recovery._load_state(tmp_path)
    assert "sid-1" in state["inflight"]
    assert state["inflight"]["sid-1"]["attempts"] == 0
    assert state["inflight"]["sid-1"]["event"]["source_id"] == "sid-1"


async def test_stash_noop_without_source_id(tmp_path: Path):
    ev = _make_event("x")
    ev.source_id = None
    await poller_recovery.stash_enqueued_event(tmp_path, ev)
    assert poller_recovery._load_state(tmp_path)["inflight"] == {}


async def test_stash_roundtrips_ifc_sources_without_stringifying_frozensets(tmp_path: Path):
    source = SourceLabel(
        principal="service:poller",
        domain="channel",
        resource_id="poller:gmail",
        bridge_instance="poller",
        sensitivity="internal",
        authorized_principals=frozenset({"service:poller"}),
        source_kind="service",
    )
    event = _make_event("sid-ifc")
    event.service_principal = "poller"
    event.ifc_labels = InformationFlowLabels().with_source(source)

    await poller_recovery.stash_enqueued_event(tmp_path, event)
    raw_event = poller_recovery._load_state(tmp_path)["inflight"]["sid-ifc"]["event"]
    restored = poller_recovery._event_from_stash(raw_event)

    assert raw_event["ifc_labels"]["sources"][0]["authorized_principals"] == [
        "service:poller"
    ]
    assert restored is not None
    assert restored.ifc_labels is not None
    assert frozenset(restored.ifc_labels.sources) == frozenset({source})


async def test_recovery_drops_and_cannot_forge_owner_attestation(
    tmp_path: Path,
) -> None:
    from mimir.channel_audience import attest_owner
    from mimir.identities import Identity

    class Resolver:
        def identity(self, author):
            return (
                Identity(canonical="alice")
                if author in {"alice", "discord-123"}
                else None
            )

    resolver = Resolver()
    attestation = attest_owner(resolver, "discord-123", "source-channel")
    assert attestation is not None
    source = SourceLabel(
        principal="alice",
        domain="recent_activity",
        resource_id="source-channel",
        bridge_instance="discord",
        sensitivity="private",
        authorized_principals=frozenset({"alice"}),
        source_kind="owner_attested_feedback",
        owner_attestation=attestation,
    )
    event = _make_event("sid-attested")
    event.ifc_labels = InformationFlowLabels().with_source(source)
    event.extra["feedback_record"] = {
        "timestamp": datetime.now(tz=timezone.utc).isoformat(),
        "type": "react_received",
        "event_version": "v1",
        "bridge": "discord",
        "channel_id": "source-channel",
        "author": "discord-123",
        "owner_principal": "alice",
        "emoji": "thumbsup",
        "polarity": "positive",
        "owner_attestation": {
            "canonical_principal": "mallory",
            "raw_author": "discord-123",
            "source_channel": "forged-channel",
        },
    }

    await poller_recovery.stash_enqueued_event(tmp_path, event)
    raw_event = poller_recovery._load_state(tmp_path)["inflight"]["sid-attested"]["event"]
    raw_source = raw_event["ifc_labels"]["sources"][0]
    assert "owner_attestation" not in raw_source
    raw_source["owner_attestation"] = {
        "canonical_principal": "alice",
        "raw_author": "raw-alice",
        "source_channel": "source-channel",
    }
    raw_event["audience_provider"] = {"home": "/secret"}

    restored = poller_recovery._event_from_stash(raw_event)
    assert restored is not None
    assert restored.ifc_labels is not None
    assert restored.ifc_labels.sources[0].owner_attestation is None
    assert restored.continuation_auth_context is None
    assert restored.extra["feedback_record"]["owner_attestation"][
        "canonical_principal"
    ] == "mallory"

    from mimir.feedback import FeedbackLog
    from mimir.models import AuthContext

    class Provider:
        identity_resolver = resolver

        def __init__(self) -> None:
            self.calls: list[tuple[str | None, str | None]] = []

        def audience_for(self, channel_id, *, principal):
            self.calls.append((channel_id, principal))
            return frozenset({"alice"})

    provider = Provider()
    feedback_path = tmp_path / "events.jsonl"
    feedback_path.write_text(
        json.dumps(restored.extra["feedback_record"]) + "\n",
        encoding="utf-8",
    )
    feedback = FeedbackLog(
        events_path=feedback_path,
        turns_path=tmp_path / "turns.jsonl",
        identity_resolver=resolver,
    )
    auth = AuthContext(
        principal="alice",
        canonical_principal="alice",
        roles=("user",),
        event_ingress=None,
        trigger="user_message",
        channel_id="acp:current-destination",
        interactivity=None,
        audience_provider=provider,
    )

    block = feedback.recent_prompt_block(auth)

    assert block is not None
    [rederived] = block.labels.sources
    assert rederived.owner_attestation is not None
    assert rederived.owner_attestation is not attestation
    assert rederived.owner_attestation.canonical_principal == "alice"
    assert rederived.owner_attestation.raw_author == "discord-123"
    assert rederived.owner_attestation.source_channel == "source-channel"
    assert provider.calls == [("acp:current-destination", "alice")]


async def test_stash_recovery_document_io_runs_off_loop(
    tmp_path: Path, monkeypatch,
):
    loop_thread = threading.get_ident()
    io_threads: list[int] = []
    real_load = poller_recovery._load_state
    real_save = poller_recovery._save_state

    def load_spy(path):
        io_threads.append(threading.get_ident())
        return real_load(path)

    def save_spy(path, state):
        io_threads.append(threading.get_ident())
        return real_save(path, state)

    monkeypatch.setattr(poller_recovery, "_load_state", load_spy)
    monkeypatch.setattr(poller_recovery, "_save_state", save_spy)

    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-thread"))

    assert len(io_threads) == 2
    assert all(thread != loop_thread for thread in io_threads)
    assert "sid-thread" in real_load(tmp_path)["inflight"]


# ── reconcile ────────────────────────────────────────────────────────


async def test_reconcile_drops_completed(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    await poller_recovery.stash_enqueued_event(
        tmp_path, _make_event("sid-1"), enqueued_at=_ts(10),
    )
    _write_outcome(events, type_="turn_completed", channel_id="poller:gmail",
                   source_id="sid-1", ts=_ts(5))
    enq = _FakeEnqueue()
    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="gmail", channel_id="poller:gmail",
        persist_dir=tmp_path, events_path=events, enqueue=enq,
    )
    assert summary["completed"] == 1
    assert summary["reenqueued"] == 0 and summary["gave_up"] == 0
    assert enq.calls == []
    assert poller_recovery._load_state(tmp_path)["inflight"] == {}


async def test_reconcile_retains_completed_outcome_for_live_state_accounting(
    tmp_path: Path,
):
    events = tmp_path / "events.jsonl"
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-completed"))
    _write_outcome(
        events,
        type_="turn_completed",
        channel_id="poller:github-activity",
        source_id="sid-completed",
        ts=_ts(5),
    )

    await poller_recovery.reconcile_failed_turns(
        poller_name="github-activity",
        channel_id="poller:github-activity",
        persist_dir=tmp_path,
        events_path=events,
        enqueue=_FakeEnqueue(),
        recover_failed_turns=False,
    )

    entry = poller_recovery._load_state(tmp_path)["inflight"]["sid-completed"]
    assert entry["attempts"] == 1
    assert entry["outcome_disposition"] == "charge"
    assert entry["attempt_reasons"] == ["turn_completed_without_state_change"]

    await poller_recovery.reconcile_failed_turns(
        poller_name="github-activity",
        channel_id="poller:github-activity",
        persist_dir=tmp_path,
        events_path=events,
        enqueue=_FakeEnqueue(),
        recover_failed_turns=False,
    )
    assert poller_recovery._load_state(tmp_path)["inflight"]["sid-completed"] == entry


async def test_reconcile_reenqueues_failed(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-1"))
    _write_outcome(events, type_="turn_failed", channel_id="poller:gmail",
                   source_id="sid-1", ts=_ts(5))
    enq = _FakeEnqueue()
    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="gmail", channel_id="poller:gmail",
        persist_dir=tmp_path, events_path=events, enqueue=enq, max_attempts=3,
    )
    assert summary["reenqueued"] == 1
    assert len(enq.calls) == 1
    # The re-enqueued event is a faithfully-rebuilt AgentEvent.
    assert enq.calls[0].source_id == "sid-1"
    assert enq.calls[0].trigger == "poller"
    assert enq.calls[0].extra["items"] == [{"id": "m1"}]
    # Still in-flight, attempt incremented (awaiting the retry's outcome).
    st = poller_recovery._load_state(tmp_path)
    assert st["inflight"]["sid-1"]["attempts"] == 1


async def test_transient_poller_retry_backoff_cap_and_exhaustion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [datetime(2026, 10, 13, tzinfo=timezone.utc)]
    monkeypatch.setattr(poller_recovery, "_utc_now", lambda: clock[0])
    monkeypatch.setattr(poller_recovery.random, "uniform", lambda low, high: high)
    emitted = []

    async def emit(type_, **fields):
        emitted.append((type_, fields))

    monkeypatch.setattr(poller_recovery, "log_event", emit)
    events = tmp_path / "events.jsonl"
    event = _make_event("sid-transient")
    await poller_recovery.stash_enqueued_event(
        tmp_path, event, enqueued_at=(clock[0] - timedelta(seconds=1)).isoformat(),
    )
    enqueue = _FakeEnqueue()

    async def reconcile():
        return await poller_recovery.reconcile_failed_turns(
            poller_name="gmail", channel_id=event.channel_id,
            persist_dir=tmp_path, events_path=events, enqueue=enqueue,
            max_attempts=0,
        )

    for attempt, floor, ceiling in [(1, 120, 180), (2, 240, 360),
                                    (3, 480, 720), (4, 960, 1440), (5, 1800, 1800)]:
        clock[0] += timedelta(seconds=1)
        _write_outcome(
            events, type_="turn_failed", channel_id=event.channel_id,
            source_id=event.source_id, ts=clock[0].isoformat(),
            attempt_disposition="transient_provider",
            attempt_reason="provider_error_transient:RemoteProtocolError",
        )
        summary = await reconcile()
        entry = poller_recovery._load_state(tmp_path)["inflight"][event.source_id]
        delay = (datetime.fromisoformat(entry["transient_due_at"]) - clock[0]).total_seconds()
        assert floor <= delay <= ceiling
        assert summary["reenqueued"] == 0
        assert entry["attempts"] == 0
        clock[0] += timedelta(seconds=delay - 1)
        assert (await reconcile())["reenqueued"] == 0
        clock[0] += timedelta(seconds=1)
        assert (await reconcile())["reenqueued"] == 1
        assert enqueue.calls[-1].source_id == event.source_id
        assert poller_recovery._load_state(tmp_path)["inflight"][event.source_id]["transient_retries"] == attempt

    clock[0] += timedelta(seconds=1)
    _write_outcome(
        events, type_="turn_failed", channel_id=event.channel_id,
        source_id=event.source_id, ts=clock[0].isoformat(),
        attempt_disposition="transient_provider",
        attempt_reason="provider_error_transient:RemoteProtocolError",
    )
    assert (await reconcile())["gave_up"] == 1
    assert poller_recovery._load_state(tmp_path)["inflight"] == {}
    assert [fields["attempt"] for kind, fields in emitted if kind == "turn_transient_retry_scheduled"] == [1, 2, 3, 4, 5]
    assert [kind for kind, _ in emitted if kind == "turn_transient_retry_exhausted"] == ["turn_transient_retry_exhausted"]
    assert len([kind for kind, _ in emitted if kind == "poller_turn_gave_up"]) == 1


@pytest.mark.parametrize("remaining", [1, 0], ids=["current", "expired"])
async def test_deferred_review_feedback_expires_with_its_binding(tmp_path, monkeypatch, remaining):
    now = datetime(2026, 10, 13, tzinfo=timezone.utc)
    monkeypatch.setattr(poller_recovery, "_utc_now", lambda: now)
    event = _make_event("deferred-feedback", channel_id="poller:github-activity")
    assert await poller_recovery.stash_enqueued_event(
        tmp_path, event, enqueued_at=now.isoformat(),
        review_feedback_expires_at=int(now.timestamp()) + remaining,
    )
    state = poller_recovery._load_state(tmp_path)
    state["inflight"][event.source_id].update(
        outcome_disposition="transient_checkout_attestation",
        transient_due_at=(now + timedelta(hours=1)).isoformat(),
    )
    assert poller_recovery._save_state(tmp_path, state)
    enq = _FakeEnqueue()
    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="github-activity", channel_id=event.channel_id, persist_dir=tmp_path,
        events_path=tmp_path / "events.jsonl", enqueue=enq, recover_failed_turns=False,
    )
    assert summary["expired"] == 1 - remaining
    assert (event.source_id in poller_recovery._load_state(tmp_path)["inflight"]) is bool(remaining)
    assert not enq.calls


@pytest.mark.parametrize("outcome", ["turn_completed", "turn_failed"])
@pytest.mark.parametrize("notice_fails_once", [False, True])
async def test_checkout_author_trust_deferral_outlives_retry_budget(
    tmp_path, monkeypatch, outcome, notice_fails_once,
):
    from mimir.feedback.rules import classify

    clock = [datetime(2026, 10, 13, tzinfo=timezone.utc)]
    monkeypatch.setattr(poller_recovery, "_utc_now", lambda: clock[0])
    monkeypatch.setenv("MIMIR_TURN_TRANSIENT_RETRY_MAX", "0")
    events = tmp_path / "events.jsonl"
    logger = event_logger.EventLogger(events, "test")
    monkeypatch.setattr(event_logger, "_logger", logger)
    append = logger._append_record_sync
    notice_attempts = 0

    def flaky_append(record, **kwargs):
        nonlocal notice_attempts
        if record["type"] == "poller_review_attestation_retry_exhausted":
            notice_attempts += 1
            if notice_fails_once and notice_attempts == 1:
                raise OSError("notice write failed")
        return append(record, **kwargs)

    def notices():
        return [row for line in events.read_text().splitlines()
                if (row := json.loads(line))["type"] == "poller_review_attestation_retry_exhausted"]

    monkeypatch.setattr(logger, "_append_record_sync", flaky_append)
    event = _make_event("deferred-review", channel_id="poller:github-activity")
    await poller_recovery.stash_enqueued_event(
        tmp_path, event, enqueued_at=(clock[0] - timedelta(seconds=2)).isoformat(),
    )
    _write_outcome(
        events, type_=outcome, channel_id=event.channel_id, source_id=event.source_id,
        ts=(clock[0] - timedelta(seconds=1)).isoformat(),
        attempt_disposition="transient_checkout_attestation", checkout_attestation_cause="collaborator_rate_limited",
    )
    ready = None

    async def check(pending, cause):
        assert pending.source_id == event.source_id
        assert cause == "collaborator_rate_limited"
        return ready

    enq = _FakeEnqueue()

    async def reconcile():
        return await poller_recovery.reconcile_failed_turns(
            poller_name="github-activity", channel_id=event.channel_id, persist_dir=tmp_path,
            events_path=events, enqueue=enq, recover_failed_turns=False, checkout_retry_check=check,
        )

    assert (await reconcile())["reenqueued"] == 0
    if notice_fails_once:
        entry = poller_recovery._load_state(tmp_path)["inflight"][event.source_id]
        assert notice_attempts == 1 and not notices()
        assert not entry.get("checkout_attestation_notice")
    clock[0] += timedelta(days=3)  # Pass the ordinary abandoned-turn TTL.
    assert (await reconcile())["reenqueued"] == 0
    assert not enq.calls
    state = poller_recovery._load_state(tmp_path)
    assert not state["settled_refusals"]
    entry = state["inflight"][event.source_id]
    assert entry["attempts"] == 0 and entry["outcome_disposition"] == "transient_checkout_attestation"
    [notice] = notices()
    assert classify(notice["type"]) == ("negative", "poller_review_attestation_retry_exhausted")
    assert notice["operator_visible"] and notice["failure_class"] == "rate_limited"
    assert entry["checkout_attestation_notice"] is True
    assert (await reconcile())["reenqueued"] == 0
    assert notice_attempts == 1 + notice_fails_once

    ready = True
    assert (await reconcile())["reenqueued"] == 1
    assert [event.source_id] == [replayed.source_id for replayed in enq.calls]
    entry = poller_recovery._load_state(tmp_path)["inflight"][event.source_id]
    assert entry["stashed_at"] == clock[0].isoformat()
    assert notices() == [notice]


@pytest.fixture
def deferred_checkout_recovery(tmp_path, monkeypatch):
    clock = [datetime(2026, 10, 13, tzinfo=timezone.utc)]
    monkeypatch.setattr(poller_recovery, "_utc_now", lambda: clock[0])
    monkeypatch.setenv("MIMIR_TURN_TRANSIENT_RETRY_MAX", "3")
    monkeypatch.setenv("MIMIR_TURN_TRANSIENT_RETRY_BASE_S", "1")
    events = tmp_path / "events.jsonl"
    channel = "poller:github-activity"
    enqueue = _FakeEnqueue()
    monkeypatch.setattr(pollers, "_github_content_author", lambda *_: "requester")
    monkeypatch.setattr(pollers, "_github_author_is_trusted", lambda *_: True)

    async def stash(source_id):
        event = _make_event(source_id, channel_id=channel, items=[{
            "event_type": "pr_review_requested", "repo": "org/repo",
            "actor": "stale-requester", "author_is_trusted": True,
        }])
        await poller_recovery.stash_enqueued_event(
            tmp_path, event, enqueued_at=(clock[0] - timedelta(seconds=2)).isoformat(),
        )
        _write_outcome(
            events, type_="turn_completed", channel_id=channel, source_id=source_id,
            ts=(clock[0] - timedelta(seconds=1)).isoformat(),
            attempt_disposition="transient_checkout_attestation",
            checkout_attestation_cause="collaborator_rate_limited",
        )

    async def poll(probe, *, seconds=0):
        clock[0] += timedelta(seconds=seconds)
        return await poller_recovery.reconcile_failed_turns(
            poller_name="github-activity", channel_id=channel, persist_dir=tmp_path,
            events_path=events, enqueue=enqueue, recover_failed_turns=False,
            trust_source="github", github_token="token", checkout_retry_check=probe,
            service_principal=channel, service_authority=object(),
        )

    def entry(source_id):
        return poller_recovery._load_state(tmp_path)["inflight"][source_id]

    return stash, poll, entry, enqueue, events, clock


@pytest.mark.parametrize("verdict", ["unknown_requester", "unknown_trust", "lookup_raises", "untrusted"])
async def test_checkout_ready_still_requires_live_requester_attestation(
    deferred_checkout_recovery, monkeypatch, verdict,
):
    stash, poll, entry, enqueue, _, _ = deferred_checkout_recovery
    await stash("review")
    probes = []

    async def ready(event, cause):
        probes.append((event.source_id, cause))
        return True

    if verdict == "unknown_requester":
        monkeypatch.setattr(pollers, "_github_content_author", lambda *_: None)

    def attest(_repo, requester, _token):
        if verdict == "lookup_raises":
            raise OSError("requester trust unavailable")
        if verdict == "unknown_trust":
            return None
        # A trusted verdict still cannot rescue a missing requester.
        return requester is None

    monkeypatch.setattr(pollers, "_github_author_is_trusted", attest)
    assert (await poll(ready))["reenqueued"] == 0
    summary = await poll(ready, seconds=2)
    assert probes == [("review", "collaborator_rate_limited")]
    current = entry("review")
    assert current["attempts"] == 0 and current["transient_retries"] == 1
    if verdict == "untrusted":
        assert summary["reenqueued"] == 1
        [event] = enqueue.calls
        assert event.extra["items"][0]["actor"] == "requester"
        assert event.extra["items"][0]["author_is_trusted"] is False
        assert {label.integrity for label in event.ifc_labels.sources} == {"untrusted"}
    else:
        assert summary["reenqueued"] == 0 and not enqueue.calls
        assert current["transient_due_at"]


async def test_raised_checkout_probe_does_not_strand_other_reviews(deferred_checkout_recovery):
    stash, poll, entry, enqueue, _, _ = deferred_checkout_recovery
    await stash("probe-fails")
    await stash("other-review")

    async def ready(event, _cause):
        if event.source_id == "probe-fails":
            raise OSError("readiness unavailable")
        return True

    assert (await poll(ready))["reenqueued"] == 0
    assert (await poll(ready, seconds=2))["reenqueued"] == 1
    assert [event.source_id for event in enqueue.calls] == ["other-review"]
    pending = entry("probe-fails")
    assert pending["attempts"] == 0 and pending["transient_retries"] == 1
    assert pending["outcome_disposition"] == "transient_checkout_attestation"
    assert pending["transient_due_at"]


async def test_provider_retry_after_checkout_replay_skips_author_probe(deferred_checkout_recovery):
    stash, poll, entry, enqueue, events, clock = deferred_checkout_recovery
    await stash("review")
    probe_calls = []

    async def ready(event, _cause):
        probe_calls.append(event.source_id)
        return True if len(probe_calls) == 1 else None

    assert (await poll(ready))["reenqueued"] == 0
    assert (await poll(ready, seconds=2))["reenqueued"] == 1
    clock[0] += timedelta(seconds=1)
    _write_outcome(
        events, type_="turn_failed", channel_id="poller:github-activity", source_id="review",
        ts=clock[0].isoformat(), attempt_disposition="transient_provider",
        attempt_reason="provider_error_transient:RemoteProtocolError",
    )
    assert (await poll(ready))["reenqueued"] == 0
    assert (await poll(ready, seconds=4))["reenqueued"] == 1
    assert probe_calls == ["review"]
    assert [event.source_id for event in enqueue.calls] == ["review", "review"]
    current = entry("review")
    assert current["attempts"] == 0 and current["transient_retries"] == 2
    assert current.get("outcome_disposition") != "transient_checkout_attestation"


async def test_transient_retry_after_and_nontransient_charge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2026, 10, 13, tzinfo=timezone.utc)
    monkeypatch.setattr(poller_recovery, "_utc_now", lambda: now)
    for source_id, disposition in (("sid-provider", "transient_provider"), ("sid-tool", "charge")):
        await poller_recovery.stash_enqueued_event(
            tmp_path, _make_event(source_id),
            enqueued_at=(now - timedelta(seconds=2)).isoformat(),
        )
        _write_outcome(
            tmp_path / "events.jsonl", type_="turn_failed", channel_id="poller:gmail",
            source_id=source_id, ts=(now - timedelta(seconds=1)).isoformat(),
            attempt_disposition=disposition, retry_after_s=2400,
        )
    enqueue = _FakeEnqueue()
    await poller_recovery.reconcile_failed_turns(
        poller_name="gmail", channel_id="poller:gmail",
        persist_dir=tmp_path, events_path=tmp_path / "events.jsonl", enqueue=enqueue,
    )
    entries = poller_recovery._load_state(tmp_path)["inflight"]
    assert (datetime.fromisoformat(entries["sid-provider"]["transient_due_at"]) - now).total_seconds() == 2400
    assert entries["sid-provider"]["attempts"] == 0
    assert entries["sid-tool"]["attempts"] == 1
    assert [event.source_id for event in enqueue.calls] == ["sid-tool"]


@pytest.mark.parametrize("recover_failed_turns", [False, True])
@pytest.mark.parametrize("subtype", ["error_turn", "tool_budget_exhausted"])
async def test_quota_retry_never_charges_or_drops_after_transient_cap(
    tmp_path: Path, monkeypatch, recover_failed_turns, subtype,
):
    clock = [datetime(2026, 12, 4, tzinfo=timezone.utc)]
    monkeypatch.setattr(poller_recovery, "_utc_now", lambda: clock[0])
    monkeypatch.setenv("MIMIR_TURN_TRANSIENT_RETRY_MAX", "0")
    monkeypatch.setenv("MIMIR_TURN_TRANSIENT_RETRY_BASE_S", "10")
    monkeypatch.setenv("MIMIR_TURN_TRANSIENT_RETRY_MAX_S", "10")
    event = _make_event("quota-item")
    await poller_recovery.stash_enqueued_event(
        tmp_path, event, enqueued_at=(clock[0] - timedelta(seconds=1)).isoformat(),
    )
    enqueue = _FakeEnqueue()
    events = tmp_path / "events.jsonl"
    common = dict(
        poller_name="gmail", channel_id=event.channel_id, persist_dir=tmp_path,
        events_path=events, enqueue=enqueue, max_attempts=0,
        recover_failed_turns=recover_failed_turns,
    )
    for _ in range(2):
        clock[0] += timedelta(seconds=1)
        _write_outcome(
            events, type_="turn_failed", channel_id=event.channel_id,
            source_id=event.source_id, ts=clock[0].isoformat(),
            attempt_disposition="transient_provider", provider_limit=True,
            attempt_reason="provider_error_rate_limit:RateLimitError",
            result_subtype=subtype,
        )
        summary = await poller_recovery.reconcile_failed_turns(**common)
        assert summary["gave_up"] == summary["reenqueued"] == 0
        entry = poller_recovery._load_state(tmp_path)["inflight"][event.source_id]
        assert entry["attempts"] == 0
        clock[0] = datetime.fromisoformat(entry["transient_due_at"])
        assert (await poller_recovery.reconcile_failed_turns(**common))["reenqueued"] == 1
    assert [item.source_id for item in enqueue.calls] == [event.source_id] * 2
    assert poller_recovery._load_state(tmp_path)["inflight"][event.source_id]["attempts"] == 0


async def test_quota_retry_survives_poller_suppression_longer_than_stash_ttl(
    tmp_path: Path, monkeypatch,
):
    clock = [datetime(2026, 12, 4, tzinfo=timezone.utc)]
    monkeypatch.setattr(poller_recovery, "_utc_now", lambda: clock[0])
    event = _make_event("long-quota-outage")
    await poller_recovery.stash_enqueued_event(tmp_path, event)
    clock[0] += timedelta(seconds=1)
    _write_outcome(
        tmp_path / "events.jsonl", type_="turn_failed", channel_id=event.channel_id,
        source_id=event.source_id, ts=clock[0].isoformat(),
        attempt_disposition="transient_provider", provider_limit=True,
    )
    clock[0] += timedelta(days=3)
    enqueue = _FakeEnqueue()
    common = dict(
        poller_name="gmail", channel_id=event.channel_id, persist_dir=tmp_path,
        events_path=tmp_path / "events.jsonl", enqueue=enqueue, stash_ttl_hours=48,
    )
    assert (await poller_recovery.reconcile_failed_turns(**common))["expired"] == 0
    # Persisted waiting state also survives a later cycle with no new outcome.
    clock[0] += timedelta(days=3)
    summary = await poller_recovery.reconcile_failed_turns(**common)
    assert summary["expired"] == summary["gave_up"] == 0
    assert summary["reenqueued"] == 1
    assert [item.source_id for item in enqueue.calls] == [event.source_id]
    assert poller_recovery._load_state(tmp_path)["inflight"][event.source_id]["attempts"] == 0


async def test_transient_live_state_retry_does_not_charge_until_exhaustion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [datetime(2026, 10, 13, tzinfo=timezone.utc)]
    monkeypatch.setattr(poller_recovery, "_utc_now", lambda: clock[0])
    monkeypatch.setenv("MIMIR_TURN_TRANSIENT_RETRY_MAX", "1")
    monkeypatch.setenv("MIMIR_TURN_TRANSIENT_RETRY_BASE_S", "10")
    monkeypatch.setenv("MIMIR_TURN_TRANSIENT_RETRY_MAX_S", "10")
    event = _make_event("sid-review", channel_id="poller:github-activity")
    await poller_recovery.stash_enqueued_event(
        tmp_path, event, enqueued_at=(clock[0] - timedelta(seconds=1)).isoformat(),
    )
    events = tmp_path / "events.jsonl"
    enqueue = _FakeEnqueue()

    async def reconcile():
        return await poller_recovery.reconcile_failed_turns(
            poller_name="github-activity", channel_id=event.channel_id,
            persist_dir=tmp_path, events_path=events, enqueue=enqueue,
            recover_failed_turns=False,
        )

    clock[0] += timedelta(seconds=1)
    _write_outcome(
        events, type_="turn_failed", channel_id=event.channel_id,
        source_id=event.source_id, ts=clock[0].isoformat(),
        attempt_disposition="transient_provider", attempt_reason="provider_error_transient:CodexResponseError",
        phase="pre_model_loop", tool_call_count=0,
    )
    await reconcile()
    assert poller_recovery._load_state(tmp_path)["inflight"][event.source_id]["attempts"] == 0
    clock[0] += timedelta(seconds=10)
    assert (await reconcile())["reenqueued"] == 1
    assert poller_recovery._load_state(tmp_path)["inflight"][event.source_id]["attempts"] == 0
    clock[0] += timedelta(seconds=1)
    _write_outcome(
        events, type_="turn_failed", channel_id=event.channel_id,
        source_id=event.source_id, ts=clock[0].isoformat(),
        attempt_disposition="transient_provider", attempt_reason="provider_error_transient:CodexResponseError",
        phase="pre_model_loop", tool_call_count=0,
    )
    await reconcile()
    entry = poller_recovery._load_state(tmp_path)["inflight"][event.source_id]
    assert entry["attempts"] == 1
    assert entry["outcome_disposition"] == "transient_provider"
    assert entry["outcome_phase"] == "pre_model_loop"
    assert entry["outcome_tool_call_count"] == 0
    assert len(enqueue.calls) == 1


async def test_transient_retry_rejected_enqueue_preserves_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [datetime(2026, 10, 13, tzinfo=timezone.utc)]
    monkeypatch.setattr(poller_recovery, "_utc_now", lambda: clock[0])
    monkeypatch.setenv("MIMIR_TURN_TRANSIENT_RETRY_BASE_S", "2")
    monkeypatch.setenv("MIMIR_TURN_TRANSIENT_RETRY_MAX_S", "2")
    event = _make_event("sid-reject")
    await poller_recovery.stash_enqueued_event(
        tmp_path, event, enqueued_at=(clock[0] - timedelta(seconds=1)).isoformat(),
    )
    events = tmp_path / "events.jsonl"
    clock[0] += timedelta(seconds=1)
    _write_outcome(
        events, type_="turn_failed", channel_id=event.channel_id,
        source_id=event.source_id, ts=clock[0].isoformat(),
        attempt_disposition="transient_provider",
    )
    common = dict(poller_name="gmail", channel_id=event.channel_id,
                  persist_dir=tmp_path, events_path=events)
    await poller_recovery.reconcile_failed_turns(**common, enqueue=_FakeEnqueue())
    clock[0] += timedelta(seconds=2)
    assert (await poller_recovery.reconcile_failed_turns(
        **common, enqueue=_FullEnqueue(),
    ))["deferred"] == 1
    entry = poller_recovery._load_state(tmp_path)["inflight"][event.source_id]
    assert entry.get("transient_retries", 0) == 0
    assert "transient_due_at" in entry
    enqueue = _FakeEnqueue()
    assert (await poller_recovery.reconcile_failed_turns(
        **common, enqueue=enqueue,
    ))["reenqueued"] == 1
    assert [item.source_id for item in enqueue.calls] == [event.source_id]


async def test_reconcile_drops_stale_subject_without_giving_up(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    event_logger._reset_logger_for_tests()
    event_logger.init_logger(events, session_id="test")
    try:
        await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-stale"))
        _write_outcome(
            events, type_="turn_failed", channel_id="poller:gmail",
            source_id="sid-stale", ts=_ts(5),
        )

        summary = await poller_recovery.reconcile_failed_turns(
            poller_name="gmail",
            channel_id="poller:gmail",
            persist_dir=tmp_path,
            events_path=events,
            enqueue=_FakeEnqueue(),
            relevance_check=lambda event: _async_result(False),
            max_attempts=0,
        )

        assert summary["stale_dropped"] == 1
        assert summary["gave_up"] == 0
        assert summary["completed"] == 0
        assert summary["expired"] == 0
        assert poller_recovery._load_state(tmp_path)["inflight"] == {}
        records = [json.loads(line) for line in events.read_text().splitlines()]
        assert not any(record.get("type") == "poller_turn_gave_up" for record in records)
    finally:
        event_logger._reset_logger_for_tests()


async def _async_result(value):
    return value


async def test_reconcile_relevance_open_and_indeterminate_fail_open(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    for source_id in ("sid-open", "sid-unknown"):
        await poller_recovery.stash_enqueued_event(tmp_path, _make_event(source_id))
        _write_outcome(
            events, type_="turn_failed", channel_id="poller:gmail",
            source_id=source_id, ts=_ts(5),
        )
    verdicts = {"sid-open": True, "sid-unknown": None}

    async def relevance(event):
        return verdicts[event.source_id]

    enqueue = _FakeEnqueue()
    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="gmail",
        channel_id="poller:gmail",
        persist_dir=tmp_path,
        events_path=events,
        enqueue=enqueue,
        relevance_check=relevance,
    )

    assert summary["reenqueued"] == 2
    assert summary["stale_dropped"] == 0
    assert {event.source_id for event in enqueue.calls} == {"sid-open", "sid-unknown"}


async def test_reconcile_relevance_exception_fails_open(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-error"))
    _write_outcome(
        events, type_="turn_failed", channel_id="poller:gmail",
        source_id="sid-error", ts=_ts(5),
    )

    async def relevance(event):
        raise RuntimeError("source unavailable")

    enqueue = _FakeEnqueue()
    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="gmail",
        channel_id="poller:gmail",
        persist_dir=tmp_path,
        events_path=events,
        enqueue=enqueue,
        relevance_check=relevance,
    )

    assert summary["reenqueued"] == 1
    assert [event.source_id for event in enqueue.calls] == ["sid-error"]


async def test_reconcile_counts_failure_when_reenqueue_is_disabled(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-1"))
    outcome_at = _ts(5)
    _write_outcome(
        events, type_="turn_failed", channel_id="poller:github-activity",
        source_id="sid-1", ts=outcome_at,
    )
    enq = _FakeEnqueue()

    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="github-activity",
        channel_id="poller:github-activity",
        persist_dir=tmp_path,
        events_path=events,
        enqueue=enq,
        recover_failed_turns=False,
    )

    assert summary["reenqueued"] == 0
    assert enq.calls == []
    entry = poller_recovery._load_state(tmp_path)["inflight"]["sid-1"]
    assert entry["attempts"] == 1
    assert entry["last_outcome_at"] == outcome_at


async def test_reconcile_records_hard_refusal_without_charging_attempt(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-refused"))
    outcome_at = _ts(5)
    _write_outcome(
        events,
        type_="turn_failed",
        channel_id="poller:github-activity",
        source_id="sid-refused",
        ts=outcome_at,
        attempt_disposition="exempt_hard_refusal",
        attempt_reason="service_scope_denied",
        hard_refusals=[{"boundary": "service_scope", "reason": "service_scope_denied"}],
    )

    await poller_recovery.reconcile_failed_turns(
        poller_name="github-activity",
        channel_id="poller:github-activity",
        persist_dir=tmp_path,
        events_path=events,
        enqueue=_FakeEnqueue(),
        recover_failed_turns=False,
    )

    entry = poller_recovery._load_state(tmp_path)["inflight"]["sid-refused"]
    assert entry["attempts"] == 0
    assert entry["outcome_disposition"] == "exempt_hard_refusal"
    assert entry["outcome_reason"] == "service_scope_denied"
    assert entry["attempt_reasons"] == ["service_scope_denied"]


async def test_reconcile_completed_hard_refusal_without_charging_attempt(
    tmp_path: Path,
):
    events = tmp_path / "events.jsonl"
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-refused"))
    _write_outcome(
        events,
        type_="turn_completed",
        channel_id="poller:github-activity",
        source_id="sid-refused",
        ts=_ts(5),
        attempt_disposition="exempt_hard_refusal",
        attempt_reason="service_scope_denied",
        hard_refusals=[{"boundary": "service_scope", "reason": "service_scope_denied"}],
    )

    await poller_recovery.reconcile_failed_turns(
        poller_name="github-activity",
        channel_id="poller:github-activity",
        persist_dir=tmp_path,
        events_path=events,
        enqueue=_FakeEnqueue(),
        recover_failed_turns=False,
    )

    entry = poller_recovery._load_state(tmp_path)["inflight"]["sid-refused"]
    assert entry["attempts"] == 0
    assert entry["outcome_disposition"] == "exempt_hard_refusal"
    assert entry["outcome_reason"] == "service_scope_denied"
    assert entry["attempt_reasons"] == ["service_scope_denied"]
    assert entry["hard_refusals"] == [
        {"boundary": "service_scope", "reason": "service_scope_denied"}
    ]


@pytest.mark.parametrize("with_inflight", [False, True])
async def test_reconcile_prunes_expired_and_malformed_settled_refusals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, with_inflight: bool,
) -> None:
    now = datetime(2026, 11, 5, tzinfo=timezone.utc)
    monkeypatch.setattr(poller_recovery, "_utc_now", lambda: now)
    cutoff = now - timedelta(hours=poller_recovery.SETTLED_REFUSAL_TTL_HOURS)
    recent = (now - timedelta(hours=1)).isoformat()
    if with_inflight:
        await poller_recovery.stash_enqueued_event(tmp_path, _make_event(
            "duplicate", channel_id="poller:github-activity", items=[{
                "event_type": "pr_review_requested", "recovery_key": "recent",
            }],
        ))
    state = poller_recovery._load_state(tmp_path)
    state["settled_refusals"] = {
        "review:old": (cutoff - timedelta(seconds=1)).isoformat(),
        "review:boundary": cutoff.isoformat(),
        "review:recent": recent,
        "review:malformed": "not-a-timestamp",
        "review:naive": now.replace(tzinfo=None).isoformat(),
        "review:missing": None,
        "review:wrong-type": 123,
    }
    poller_recovery._save_state(tmp_path, state)
    enqueue = _FakeEnqueue()
    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="github-activity", channel_id="poller:github-activity",
        persist_dir=tmp_path, events_path=tmp_path / "events.jsonl", enqueue=enqueue,
        recover_failed_turns=False,
    )
    saved = poller_recovery._load_state(tmp_path)
    assert saved["settled_refusals"] == {
        "review:boundary": cutoff.isoformat(), "review:recent": recent,
    }
    assert saved["inflight"] == {}
    assert summary["stale_dropped"] == int(with_inflight)
    assert enqueue.calls == []


async def test_first_reconcile_drops_preexisting_completed_review(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    head = "a" * 40
    event = _make_event("old-completion", channel_id="poller:github-activity", items=[{
        "event_type": "pr_review_requested", "repo": "o/r", "number": 42,
        "head_sha": head, "requested_reviewer": "review-bot",
        "review_request_at": _ts(60),
    }])
    await poller_recovery.stash_enqueued_event(tmp_path, event, enqueued_at=_ts(50))
    state = poller_recovery._load_state(tmp_path)
    state["last_reconciled"] = _ts(10)
    entry = state["inflight"][event.source_id]
    entry.update(last_outcome_at=_ts(20), attempts=1, outcome_disposition="charge")
    # Pre-upgrade entries have no newly introduced recovery_event_at field.
    entry["event"]["extra"].pop("recovery_event_at")
    poller_recovery._save_state(tmp_path, state)
    calls = []

    def attest(endpoint, token):
        calls.append(endpoint)
        if endpoint == "repos/o/r/pulls/42":
            return 200, {"state": "open"}
        assert endpoint == "repos/o/r/pulls/42/reviews?per_page=100"
        return 200, [{
            "user": {"login": "REVIEW-BOT"}, "commit_id": head,
            "submitted_at": _ts(30), "state": "APPROVED",
        }]

    monkeypatch.setattr(pollers, "_github_api_attestation", attest)
    enqueue = _FakeEnqueue()
    # No new outcomes: the completion was consumed before this first cycle.
    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="github-activity", channel_id=event.channel_id,
        persist_dir=tmp_path, events_path=tmp_path / "events.jsonl", enqueue=enqueue,
        recover_failed_turns=False,
        relevance_check=poller_hooks.github_recovery_relevance_check("token", "review-bot"),
    )
    assert summary["completed"] == 0
    assert summary["stale_dropped"] == 1
    assert poller_recovery._load_state(tmp_path)["inflight"] == {}
    assert calls == ["repos/o/r/pulls/42", "repos/o/r/pulls/42/reviews?per_page=100"]
    assert enqueue.calls == []


@pytest.mark.parametrize("outcome_type", ["turn_completed", "turn_failed"])
async def test_live_refusal_settles_after_two_deliveries_per_activity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outcome_type: str,
) -> None:
    events = tmp_path / "events.jsonl"
    notices = []

    async def record(kind, **fields):
        notices.append((kind, fields))

    monkeypatch.setattr(poller_recovery, "log_event", record)
    item = {
        "event_type": "pr_review_requested", "repo": "o/r", "number": 42,
        "url": "https://github.com/o/r/pull/42", "head_sha": "a" * 40,
        "recovery_key": "request-on-a",
    }
    for index in range(2):
        source_id = f"delivery-{index}"
        await poller_recovery.stash_enqueued_event(
            tmp_path, _make_event(source_id, channel_id="poller:github-activity", items=[item]),
            enqueued_at=_ts(20 - 5 * index),
        )
        _write_outcome(
            events, type_=outcome_type, channel_id="poller:github-activity",
            source_id=source_id, ts=_ts(18 - 5 * index),
            attempt_disposition="exempt_hard_refusal",
            attempt_reason="protected_name_match, unsupported_operation",
            hard_refusals=[{"reason": "protected_name_match"}, {"reason": "unsupported_operation"}],
        )
        summary = await poller_recovery.reconcile_failed_turns(
            poller_name="github-activity", channel_id="poller:github-activity",
            persist_dir=tmp_path, events_path=events, enqueue=_FakeEnqueue(),
            recover_failed_turns=False,
        )
        state = poller_recovery._load_state(tmp_path)
        assert summary["gave_up"] == index
        if index == 0:
            assert state["inflight"][source_id]["attempts"] == 0
        else:
            assert state["inflight"] == {}
            assert "review:request-on-a" in state["settled_refusals"]

    [(kind, fields)] = notices
    assert kind == "poller_turn_gave_up"
    assert fields["source_id"] == "delivery-1"
    assert "pr_review_requested" in fields["detail"]
    assert "pull/42" in fields["detail"]
    assert "protected_name_match" in fields["detail"]
    assert "unsupported_operation" in fields["detail"]

    # An already-queued duplicate is retired without a turn or second notice;
    # another event on this PR (e.g. a later request/head) is independent.
    await poller_recovery.stash_enqueued_event(
        tmp_path, _make_event("late-duplicate", channel_id="poller:github-activity", items=[item]),
    )
    newer = {**item, "recovery_key": "new-request-on-a"}
    await poller_recovery.stash_enqueued_event(
        tmp_path, _make_event("new-request", channel_id="poller:github-activity", items=[newer]),
    )
    await poller_recovery.reconcile_failed_turns(
        poller_name="github-activity", channel_id="poller:github-activity",
        persist_dir=tmp_path, events_path=events, enqueue=_FakeEnqueue(),
        recover_failed_turns=False,
    )
    assert list(poller_recovery._load_state(tmp_path)["inflight"]) == ["new-request"]
    assert len(notices) == 1


@pytest.mark.parametrize("event_type", [
    "pr_review_requested", "pr_synchronize", "pr_checks_completed", "pr_ci_starved_retry",
])
async def test_live_review_satisfaction_requires_submitted_review_after_activity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, event_type: str,
) -> None:
    events = tmp_path / "events.jsonl"
    head = "a" * 40
    item = {
        "event_type": event_type, "repo": "o/r", "number": 42,
        "head_sha": head, "requested_reviewer": "review-bot",
    }
    event = _make_event("review-event", channel_id="poller:github-activity", items=[item])
    await poller_recovery.stash_enqueued_event(tmp_path, event, enqueued_at=_ts(30))
    _write_outcome(
        events, type_="turn_completed", channel_id=event.channel_id,
        source_id=event.source_id, ts=_ts(20), attempt_disposition="charge",
    )
    submitted_at = _ts(10)
    review_data = []

    def attest(endpoint, token):
        assert token == "token"
        if endpoint.endswith("/reviews?per_page=100"):
            return 200, review_data
        return 200, {"state": "open", "head": {"sha": head}}

    monkeypatch.setattr(pollers, "_github_api_attestation", attest)

    async def reconcile():
        return await poller_recovery.reconcile_failed_turns(
            poller_name="github-activity", channel_id=event.channel_id,
            persist_dir=tmp_path, events_path=events, enqueue=_FakeEnqueue(),
            recover_failed_turns=False,
            relevance_check=poller_hooks.github_recovery_relevance_check("token", "review-bot"),
        )

    await reconcile()
    assert poller_recovery._load_state(tmp_path)["inflight"][event.source_id]["attempts"] == 1
    # An older review, a different reviewer, or the wrong head cannot settle it.
    review_data.extend([
        {"user": {"login": "review-bot"}, "commit_id": head,
         "submitted_at": _ts(40), "state": "CHANGES_REQUESTED"},
        {"user": {"login": "someone-else"}, "commit_id": head,
         "submitted_at": submitted_at, "state": "APPROVED"},
        {"user": {"login": "review-bot"}, "commit_id": "b" * 40,
         "submitted_at": submitted_at, "state": "APPROVED"},
        {"user": {"login": "review-bot"}, "commit_id": head,
         "submitted_at": submitted_at, "state": "PENDING"},
    ])
    await reconcile()
    assert event.source_id in poller_recovery._load_state(tmp_path)["inflight"]
    review_data.append({
        "user": {"login": "review-bot"}, "commit_id": head,
        "submitted_at": submitted_at, "state": "CHANGES_REQUESTED",
    })
    if event_type == "pr_review_requested":
        # A re-request after the submitted review is new activity on this head.
        state = poller_recovery._load_state(tmp_path)
        stashed = state["inflight"][event.source_id]["event"]["extra"]["items"][0]
        stashed["review_request_at"] = _ts(5)
        poller_recovery._save_state(tmp_path, state)
        await reconcile()
        assert event.source_id in poller_recovery._load_state(tmp_path)["inflight"]
        stashed["review_request_at"] = _ts(30)
        poller_recovery._save_state(tmp_path, state)
    summary = await reconcile()
    assert summary["stale_dropped"] == 1
    assert poller_recovery._load_state(tmp_path)["inflight"] == {}


async def test_closed_pr_still_drops_completed_review(tmp_path: Path, monkeypatch):
    event = _make_event("closed", channel_id="poller:github-activity", items=[{
        "event_type": "pr_review_requested", "repo": "o/r", "number": 42,
        "head_sha": "a" * 40, "requested_reviewer": "review-bot",
    }])
    await poller_recovery.stash_enqueued_event(tmp_path, event, enqueued_at=_ts(30))
    events = tmp_path / "events.jsonl"
    _write_outcome(events, type_="turn_completed", channel_id=event.channel_id,
                   source_id=event.source_id, ts=_ts(20))
    monkeypatch.setattr(pollers, "_github_api_attestation",
                        lambda *args: (200, {"state": "closed"}))
    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="github-activity", channel_id=event.channel_id,
        persist_dir=tmp_path, events_path=events, enqueue=_FakeEnqueue(),
        recover_failed_turns=False,
        relevance_check=poller_hooks.github_recovery_relevance_check("token", "review-bot"),
    )
    assert summary["stale_dropped"] == 1
    assert poller_recovery._load_state(tmp_path)["inflight"] == {}


async def test_refusal_cap_is_not_shared_by_other_event_on_same_pr(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    for index, key in enumerate(("request-a", "request-b")):
        event = _make_event(
            f"event-{index}", channel_id="poller:github-activity", items=[{
                "event_type": "pr_review_requested", "repo": "o/r", "number": 42,
                "head_sha": "a" * 40, "recovery_key": key,
            }],
        )
        await poller_recovery.stash_enqueued_event(tmp_path, event, enqueued_at=_ts(20 - index))
        _write_outcome(
            events, type_="turn_completed", channel_id=event.channel_id,
            source_id=event.source_id, ts=_ts(10 - index),
            attempt_disposition="exempt_hard_refusal", attempt_reason="protected_name_match",
        )
    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="github-activity", channel_id="poller:github-activity",
        persist_dir=tmp_path, events_path=events, enqueue=_FakeEnqueue(),
        recover_failed_turns=False,
    )
    assert summary["gave_up"] == 0
    assert set(poller_recovery._load_state(tmp_path)["inflight"]) == {"event-0", "event-1"}


@pytest.mark.parametrize("outcome_type", ["turn_completed", "turn_failed"])
@pytest.mark.parametrize("recover_failed_turns", [False, True])
async def test_reconcile_exempt_refusal_clears_non_live_state_poller(
    tmp_path: Path, outcome_type: str, recover_failed_turns: bool,
) -> None:
    events = tmp_path / "events.jsonl"
    event = _make_event("sid-gmail", channel_id="poller:gmail-inbox")
    await poller_recovery.stash_enqueued_event(tmp_path, event, enqueued_at=_ts(10))
    outcome_at = _ts(5)
    _write_outcome(
        events, type_=outcome_type, channel_id=event.channel_id,
        source_id=event.source_id, ts=outcome_at,
        attempt_disposition="exempt_hard_refusal",
        attempt_reason="service_scope_denied",
        hard_refusals=[{"reason": "service_scope_denied"}],
    )
    enqueue = _FakeEnqueue()

    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="gmail-inbox", channel_id=event.channel_id,
        persist_dir=tmp_path, events_path=events, enqueue=enqueue,
        recover_failed_turns=recover_failed_turns,
    )

    state = poller_recovery._load_state(tmp_path)
    assert state["inflight"] == {}
    assert state["last_reconciled"] == outcome_at
    assert summary["completed"] == (outcome_type == "turn_completed")
    assert summary["reenqueued"] == 0
    assert enqueue.calls == []


@pytest.mark.parametrize("outcome_type", ["turn_completed", "turn_failed"])
async def test_reconcile_exempt_refusal_clears_live_state_with_recovery_enabled(
    tmp_path: Path, outcome_type: str,
) -> None:
    events = tmp_path / "events.jsonl"
    event = _make_event("sid-github", channel_id="poller:github-activity")
    await poller_recovery.stash_enqueued_event(tmp_path, event, enqueued_at=_ts(10))
    _write_outcome(
        events, type_=outcome_type, channel_id=event.channel_id,
        source_id=event.source_id, ts=_ts(5),
        attempt_disposition="exempt_hard_refusal",
    )

    await poller_recovery.reconcile_failed_turns(
        poller_name="github-activity", channel_id=event.channel_id,
        persist_dir=tmp_path, events_path=events, enqueue=_FakeEnqueue(),
        recover_failed_turns=True,
    )

    assert poller_recovery._load_state(tmp_path)["inflight"] == {}


async def test_reconcile_drops_tool_budget_exhaustion_without_retry(tmp_path: Path):
    """Budget exhaustion is a failed turn for telemetry, but replaying the
    same poller item under the unchanged budget would deterministically fail
    again and re-run any partial side effects."""
    events = tmp_path / "events.jsonl"
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-budget"))
    _write_outcome(
        events,
        type_="turn_failed",
        channel_id="poller:gmail",
        source_id="sid-budget",
        ts=_ts(5),
        result_subtype="tool_budget_exhausted",
    )
    enq = _FakeEnqueue()

    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="gmail",
        channel_id="poller:gmail",
        persist_dir=tmp_path,
        events_path=events,
        enqueue=enq,
        recover_failed_turns=True,
        max_attempts=3,
    )

    assert summary["reenqueued"] == 0
    assert summary["gave_up"] == 0
    assert enq.calls == []
    state = poller_recovery._load_state(tmp_path)
    assert state["inflight"] == {}
    assert state["last_reconciled"] != ""


@pytest.mark.parametrize("marker_age", [None, 100, 101, 1000])
def test_restart_scan_stops_at_enqueue_bound(tmp_path: Path, monkeypatch, marker_age):
    events = tmp_path / "events.jsonl"
    events.touch()
    now = datetime.now(tz=timezone.utc)
    cutoff = now - timedelta(seconds=100)
    records = [{"type": "heartbeat", "timestamp": now.isoformat()}]
    if marker_age is not None:
        records.append({
            "type": "liveness_unclean_restart",
            "timestamp": (now - timedelta(seconds=marker_age)).isoformat(),
        })
    records.append({
        "type": "heartbeat",
        "timestamp": (cutoff - timedelta(seconds=6)).isoformat(),
    })
    seen = []

    def tail(path):
        for record in records:
            seen.append(record)
            yield record
        pytest.fail("restart scan reached irrelevant history")

    monkeypatch.setattr(poller_recovery, "tail_jsonl_records", tail)
    assert poller_recovery._read_last_unclean_restart(events, cutoff) == ""
    assert len(seen) == (2 if marker_age in (None, 1000) else 3)


def test_restart_scan_preserves_disorder_grace(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    now = datetime.now(tz=timezone.utc)
    cutoff = now - timedelta(seconds=100)
    restart = (cutoff + timedelta(seconds=1)).isoformat()
    _write_unclean_restart(events, ts=restart)
    _write_outcome(
        events, type_="heartbeat", channel_id="other", source_id="other",
        ts=(cutoff - timedelta(seconds=1)).isoformat(),
    )
    _write_unclean_restart(events, ts="invalid")
    assert poller_recovery._read_last_unclean_restart(events, cutoff) == restart


async def test_restart_scan_uses_oldest_eligible_enqueue_and_moves_after_replay(
    tmp_path: Path, monkeypatch,
):
    events = tmp_path / "events.jsonl"
    now = datetime.now(tz=timezone.utc)
    monkeypatch.setattr(poller_recovery, "_utc_now", lambda: now)
    old_enqueue = now - timedelta(seconds=100)
    for source_id, age in (("current", 10), ("lost", 100), ("finished", 1000)):
        await poller_recovery.stash_enqueued_event(
            tmp_path, _make_event(source_id),
            enqueued_at=(now - timedelta(seconds=age)).isoformat(),
        )
    state = poller_recovery._load_state(tmp_path)
    state["inflight"]["finished"]["last_outcome_at"] = _ts(900)
    # Neither the outcome watermark nor the first entry is a safe restart bound.
    state["last_reconciled"] = now.isoformat()
    poller_recovery._save_state(tmp_path, state)
    _write_unclean_restart(events, ts=(now - timedelta(seconds=50)).isoformat())
    with events.open("a", encoding="utf-8") as stream:
        for _ in range(12000):
            stream.write(json.dumps({
                "type": "heartbeat",
                "timestamp": (now - timedelta(seconds=20)).isoformat(),
            }) + "\n")

    real_read = poller_recovery._read_last_unclean_restart
    cutoffs = []
    scan_counts = []
    real_tail = poller_recovery.tail_jsonl_records
    loop_thread = threading.get_ident()

    def tail(path):
        for record in real_tail(path):
            scan_counts[-1] += 1
            yield record

    def read(path, since):
        assert threading.get_ident() != loop_thread
        cutoffs.append(since)
        scan_counts.append(0)
        return real_read(path, since)

    # Isolate restart record counts from the independent outcome scanner.
    monkeypatch.setattr(poller_recovery, "_read_outcomes_since", lambda *args: [])
    monkeypatch.setattr(poller_recovery, "tail_jsonl_records", tail)
    monkeypatch.setattr(poller_recovery, "_read_last_unclean_restart", read)
    common = dict(
        poller_name="gmail", channel_id="poller:gmail",
        persist_dir=tmp_path, events_path=events, recover_failed_turns=False,
    )
    rejected = await poller_recovery.reconcile_failed_turns(**common, enqueue=_FullEnqueue())
    assert rejected["deferred"] == 1
    enqueue = _FakeEnqueue()
    recovered = await poller_recovery.reconcile_failed_turns(**common, enqueue=enqueue)
    repeated = await poller_recovery.reconcile_failed_turns(**common, enqueue=enqueue)
    assert recovered["unclean_reenqueued"] == 1
    assert repeated["unclean_reenqueued"] == 0
    assert [event.source_id for event in enqueue.calls] == ["lost"]
    assert cutoffs == [old_enqueue, old_enqueue, now - timedelta(seconds=10)]
    assert scan_counts == [12001, 12001, 1]


async def test_unclean_restart_reenqueues_no_outcome_exactly_once(tmp_path: Path):
    """At-least-once contract: an accepted enqueue with no durable outcome
    before a later unclean-restart marker is replayed once. If the turn really
    completed but its outcome record died in the crash, this may duplicate it."""
    events = tmp_path / "events.jsonl"
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-lost"))
    _set_enqueued_at(tmp_path, "sid-lost", _ts(20))
    _write_unclean_restart(events, ts=_ts(10))
    enq = _FakeEnqueue()
    common = dict(
        poller_name="gmail", channel_id="poller:gmail",
        persist_dir=tmp_path, events_path=events, enqueue=enq,
        recover_failed_turns=False,
    )

    first = await poller_recovery.reconcile_failed_turns(**common)
    second = await poller_recovery.reconcile_failed_turns(**common)

    assert first["unclean_reenqueued"] == 1
    assert second["unclean_reenqueued"] == 0
    assert [event.source_id for event in enq.calls] == ["sid-lost"]
    entry = poller_recovery._load_state(tmp_path)["inflight"]["sid-lost"]
    assert entry["attempts"] == 1
    assert entry["unclean_replayed_at"] != ""


async def test_unclean_restart_drops_stale_subject_before_attempt_cap(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    event_logger._reset_logger_for_tests()
    event_logger.init_logger(events, session_id="test")
    try:
        await poller_recovery.stash_enqueued_event(
            tmp_path, _make_event("sid-stale-restart"),
        )
        _set_enqueued_at(tmp_path, "sid-stale-restart", _ts(20))
        _write_unclean_restart(events, ts=_ts(10))

        summary = await poller_recovery.reconcile_failed_turns(
            poller_name="gmail",
            channel_id="poller:gmail",
            persist_dir=tmp_path,
            events_path=events,
            enqueue=_FakeEnqueue(),
            relevance_check=lambda event: _async_result(False),
            max_attempts=0,
        )

        assert summary["stale_dropped"] == 1
        assert summary["gave_up"] == 0
        assert summary["unclean_reenqueued"] == 0
        assert poller_recovery._load_state(tmp_path)["inflight"] == {}
        records = [json.loads(line) for line in events.read_text().splitlines()]
        assert not any(record.get("type") == "poller_turn_gave_up" for record in records)
    finally:
        event_logger._reset_logger_for_tests()


async def test_unclean_restart_completed_outcome_is_not_reenqueued(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-done"))
    _set_enqueued_at(tmp_path, "sid-done", _ts(30))
    _write_outcome(
        events, type_="turn_completed", channel_id="poller:gmail",
        source_id="sid-done", ts=_ts(20),
    )
    _write_unclean_restart(events, ts=_ts(10))
    enq = _FakeEnqueue()

    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="gmail", channel_id="poller:gmail",
        persist_dir=tmp_path, events_path=events, enqueue=enq,
        recover_failed_turns=False,
    )

    assert summary["completed"] == 1
    assert summary["unclean_reenqueued"] == 0
    assert enq.calls == []
    assert poller_recovery._load_state(tmp_path)["inflight"] == {}


async def test_unclean_restart_leaves_current_epoch_enqueue_alone(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    _write_unclean_restart(events, ts=_ts(20))
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-current"))
    enq = _FakeEnqueue()

    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="gmail", channel_id="poller:gmail",
        persist_dir=tmp_path, events_path=events, enqueue=enq,
        recover_failed_turns=False,
    )

    assert summary["unclean_reenqueued"] == 0
    assert enq.calls == []


async def test_unclean_restart_replay_respects_attempt_cap(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    event_logger._reset_logger_for_tests()
    event_logger.init_logger(events, session_id="test")
    try:
        await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-capped"))
        _set_enqueued_at(tmp_path, "sid-capped", _ts(20))
        _write_unclean_restart(events, ts=_ts(10))
        enq = _FakeEnqueue()

        summary = await poller_recovery.reconcile_failed_turns(
            poller_name="gmail", channel_id="poller:gmail",
            persist_dir=tmp_path, events_path=events, enqueue=enq,
            recover_failed_turns=False, max_attempts=0,
        )

        assert summary["gave_up"] == 1
        assert summary["unclean_reenqueued"] == 0
        assert enq.calls == []
        assert poller_recovery._load_state(tmp_path)["inflight"] == {}
    finally:
        event_logger._reset_logger_for_tests()


async def test_reconcile_gives_up_at_cap(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    event_logger._reset_logger_for_tests()
    event_logger.init_logger(events, session_id="test")
    try:
        await poller_recovery.stash_enqueued_event(
            tmp_path, _make_event("sid-1", items=[{"id": "m1"}, {"id": "m2"}]),
        )
        _write_outcome(events, type_="turn_failed", channel_id="poller:gmail",
                       source_id="sid-1", ts=_ts(5))
        enq = _FakeEnqueue()
        summary = await poller_recovery.reconcile_failed_turns(
            poller_name="gmail", channel_id="poller:gmail",
            persist_dir=tmp_path, events_path=events, enqueue=enq,
            max_attempts=0,  # give up on the first failure
        )
        assert summary["gave_up"] == 1
        assert summary["reenqueued"] == 0 and summary["completed"] == 0
        assert enq.calls == []
        assert "sid-1" not in poller_recovery._load_state(tmp_path)["inflight"]
        # A one-shot gave-up SIGNAL landed in events.jsonl. ``*_gave_up`` →
        # feedback.classify maps it to a negative algedonic signal (#515).
        recs = [json.loads(ln) for ln in events.read_text().splitlines() if ln.strip()]
        gave_up = [r for r in recs if r.get("type") == "poller_turn_gave_up"]
        assert len(gave_up) == 1
        assert gave_up[0]["source_id"] == "sid-1"
        # attempts = successful re-fires (#305/#317): max_attempts=0 → 0 re-fires.
        assert gave_up[0]["attempts"] == 0
        assert gave_up[0]["poller"] == "gmail"
    finally:
        event_logger._reset_logger_for_tests()


async def test_reconcile_cap_boundary_reenqueue_then_give_up(tmp_path: Path):
    """``max_attempts=1``: the first failure re-enqueues, a second failure
    for the same source_id gives up — exercises the cap transition in one
    reconcile window (two failures, oldest-first)."""
    events = tmp_path / "events.jsonl"
    event_logger._reset_logger_for_tests()
    event_logger.init_logger(events, session_id="test")
    try:
        await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-1"))
        _write_outcome(events, type_="turn_failed", channel_id="poller:gmail",
                       source_id="sid-1", ts=_ts(10))
        _write_outcome(events, type_="turn_failed", channel_id="poller:gmail",
                       source_id="sid-1", ts=_ts(5))
        enq = _FakeEnqueue()
        summary = await poller_recovery.reconcile_failed_turns(
            poller_name="gmail", channel_id="poller:gmail",
            persist_dir=tmp_path, events_path=events, enqueue=enq, max_attempts=1,
        )
        assert summary["reenqueued"] == 1
        assert summary["gave_up"] == 1
        assert "sid-1" not in poller_recovery._load_state(tmp_path)["inflight"]
    finally:
        event_logger._reset_logger_for_tests()


async def test_reconcile_ignores_other_channel(tmp_path: Path):
    """A turn_failed on a DIFFERENT poller's channel must not touch this
    poller's in-flight entry (channels are isolated)."""
    events = tmp_path / "events.jsonl"
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-1"))
    _write_outcome(events, type_="turn_failed", channel_id="poller:OTHER",
                   source_id="sid-1", ts=_ts(5))
    enq = _FakeEnqueue()
    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="gmail", channel_id="poller:gmail",
        persist_dir=tmp_path, events_path=events, enqueue=enq,
    )
    assert summary["reenqueued"] == 0 and summary["completed"] == 0 and summary["gave_up"] == 0
    assert poller_recovery._load_state(tmp_path)["inflight"]["sid-1"]["attempts"] == 0


async def test_reconcile_no_inflight_fast_path(tmp_path: Path):
    """Nothing stashed → no-op, but the watermark still advances so the
    first real reconcile after events accrue doesn't rescan history."""
    events = tmp_path / "events.jsonl"
    _write_outcome(events, type_="turn_failed", channel_id="poller:gmail",
                   source_id="whatever", ts=_ts(5))
    enq = _FakeEnqueue()
    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="gmail", channel_id="poller:gmail",
        persist_dir=tmp_path, events_path=events, enqueue=enq,
    )
    assert summary["reenqueued"] == 0 and summary["gave_up"] == 0
    assert poller_recovery._load_state(tmp_path)["last_reconciled"] != ""


async def test_reconcile_no_inflight_does_not_call_relevance_check(tmp_path: Path):
    async def relevance(event):
        raise AssertionError("empty recovery must not consult source state")

    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="gmail",
        channel_id="poller:gmail",
        persist_dir=tmp_path,
        events_path=tmp_path / "events.jsonl",
        enqueue=_FakeEnqueue(),
        relevance_check=relevance,
    )

    assert summary["stale_dropped"] == 0


async def test_reconcile_without_relevance_check_preserves_existing_behavior(
    tmp_path: Path,
):
    events = tmp_path / "events.jsonl"
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-no-check"))
    _write_outcome(
        events, type_="turn_failed", channel_id="poller:gmail",
        source_id="sid-no-check", ts=_ts(5),
    )
    enqueue = _FakeEnqueue()

    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="gmail",
        channel_id="poller:gmail",
        persist_dir=tmp_path,
        events_path=events,
        enqueue=enqueue,
    )

    assert summary["reenqueued"] == 1
    assert [event.source_id for event in enqueue.calls] == ["sid-no-check"]


async def test_reconcile_watermark_prevents_reprocessing(tmp_path: Path):
    """An outcome processed in one reconcile is older than the advanced
    watermark on the next, so it isn't acted on twice."""
    events = tmp_path / "events.jsonl"
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-1"))
    _write_outcome(events, type_="turn_failed", channel_id="poller:gmail",
                   source_id="sid-1", ts=_ts(5))
    enq = _FakeEnqueue()
    common = dict(poller_name="gmail", channel_id="poller:gmail",
                  persist_dir=tmp_path, events_path=events, enqueue=enq,
                  max_attempts=3)
    s1 = await poller_recovery.reconcile_failed_turns(**common)
    assert s1["reenqueued"] == 1
    s2 = await poller_recovery.reconcile_failed_turns(**common)
    assert s2["reenqueued"] == 0  # the same failure is now behind the watermark
    assert len(enq.calls) == 1


@pytest.mark.parametrize("pending_enqueue", [False, True])
async def test_reconcile_reenqueue_restamps_forged_stash_fields(
    tmp_path: Path, pending_enqueue: bool,
):
    """chainlink #422: ``.recovery.json`` lives in the poller-writable
    persist_dir, so a malicious skill could rewrite a stashed event's
    channel/trigger/source and have the recovery path enqueue an event
    impersonating a user message on an arbitrary channel. The re-fire
    must carry the same stamps the hot path forces on every emitted
    event — the poller's channel, ``trigger="poller"``,
    ``source="poller"`` — regardless of what the file says."""
    events = tmp_path / "events.jsonl"
    forged = _make_event("sid-1")
    forged.channel_id = "discord:operator-dm"
    forged.trigger = "user_message"
    forged.source = "discord"
    forged.author = "discord-operator"
    forged.author_display = "Operator"
    forged.author_id = "operator"
    forged.repo_pr_action_scope = {"forged": True}
    forged.continuation_auth_context = {"forged": True}
    forged.source_session_acl = {"forged": True}
    forged.extra["_mimir_event_ingress"] = "http"
    forged.extra["channel_visibility"] = "private"
    forged.extra["bridge_instance"] = "discord"
    forged.extra["poller_name"] = "not-gmail"
    await poller_recovery.stash_enqueued_event(
        tmp_path, forged, pending_enqueue=pending_enqueue,
    )
    if not pending_enqueue:
        _write_outcome(events, type_="turn_failed", channel_id="poller:gmail",
                       source_id="sid-1", ts=_ts(5))
    enq = _FakeEnqueue()
    summary = await poller_recovery.reconcile_failed_turns(
        poller_name="gmail", channel_id="poller:gmail",
        persist_dir=tmp_path, events_path=events, enqueue=enq, max_attempts=3,
    )
    assert summary["reenqueued"] == 1
    ev = enq.calls[0]
    assert ev.channel_id == "poller:gmail"
    assert ev.trigger == "poller"
    assert ev.source == "poller"
    assert ev.author is None
    assert ev.author_display is None
    assert ev.author_id is None
    assert ev.repo_pr_action_scope is None
    assert ev.continuation_auth_context is None
    assert ev.source_session_acl is None
    assert "_mimir_event_ingress" not in ev.extra
    assert "channel_visibility" not in ev.extra
    assert "bridge_instance" not in ev.extra
    assert ev.extra["poller_name"] == "gmail"
    assert ev.extra[poller_recovery.POLLER_RECOVERY_REPLAY_EXTRA_KEY] is True
    # The correlation key is preserved — it's how the retry's own
    # outcome is matched back to this entry.
    assert ev.source_id == "sid-1"


def test_reconcile_missing_events_file_is_safe(tmp_path: Path):
    """Reading outcomes from a non-existent events.jsonl returns nothing
    rather than raising."""
    assert poller_recovery._read_outcomes_since(
        tmp_path / "nope.jsonl", "poller:gmail", "",
    ) == []


# ── out-of-order outcome scan (chainlink #316) ───────────────────────


def test_read_outcomes_out_of_order_newer_record_not_missed(tmp_path: Path):
    """chainlink #316: writers stamp the timestamp before taking the append
    lock, so a record with a *later* timestamp can be appended *before* one
    with an *earlier* timestamp. ``tail_jsonl_records`` yields newest-appended
    first, so it reaches the earlier-stamped record first — and the old early
    ``break`` on the first record at/under the cutoff dropped the out-of-order
    newer record sitting just behind it. The grace-window scan recovers it."""
    events = tmp_path / "events.jsonl"
    cutoff = _ts(100)
    # Append the NEW record (later ts, > cutoff) FIRST, then the OLD record
    # (earlier ts, < cutoff but within the 5s grace) SECOND — so tail reads
    # the OLD one first and the old code would break before the NEW one.
    _write_outcome(events, type_="turn_completed", channel_id="poller:gmail",
                   source_id="new", ts=_ts(98))
    _write_outcome(events, type_="turn_completed", channel_id="poller:gmail",
                   source_id="old", ts=_ts(101))
    out = poller_recovery._read_outcomes_since(events, "poller:gmail", cutoff)
    # New (out-of-order) record recovered; old one at/under cutoff still skipped.
    assert [r["source_id"] for r in out] == ["new"]


def test_read_outcomes_terminates_past_grace_window(tmp_path: Path):
    """A record older than the cutoff by more than the grace window stops the
    scan (and is excluded), so this stays O(new events), not O(whole log)."""
    events = tmp_path / "events.jsonl"
    cutoff = _ts(100)
    # Realistic ordering: oldest appended first, newest last.
    _write_outcome(events, type_="turn_completed", channel_id="poller:gmail",
                   source_id="ancient", ts=_ts(500))   # << cutoff - grace
    _write_outcome(events, type_="turn_completed", channel_id="poller:gmail",
                   source_id="new", ts=_ts(98))         # > cutoff
    out = poller_recovery._read_outcomes_since(events, "poller:gmail", cutoff)
    assert [r["source_id"] for r in out] == ["new"]


async def test_reconcile_empty_watermark_uses_bounded_off_loop_scan(
    tmp_path: Path, monkeypatch,
):
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-1"))
    state = poller_recovery._load_state(tmp_path)
    state["last_reconciled"] = ""
    state["inflight"]["sid-1"]["enqueued_at"] = _ts(100)
    state["inflight"]["sid-1"]["scan_from"] = state["inflight"]["sid-1"]["enqueued_at"]
    poller_recovery._save_state(tmp_path, state)

    loop_thread = threading.get_ident()
    scan_threads: list[int] = []
    cutoffs: list[str] = []
    real_read = poller_recovery._read_outcomes_since

    def read_spy(events_path, channel_id, since_iso):
        scan_threads.append(threading.get_ident())
        cutoffs.append(since_iso)
        return real_read(events_path, channel_id, since_iso)

    monkeypatch.setattr(poller_recovery, "_read_outcomes_since", read_spy)
    monkeypatch.setattr(poller_recovery, "_read_last_unclean_restart", lambda path, since: "")

    await poller_recovery.reconcile_failed_turns(
        poller_name="gmail",
        channel_id="poller:gmail",
        persist_dir=tmp_path,
        events_path=tmp_path / "events.jsonl",
        enqueue=_FakeEnqueue(),
    )

    assert cutoffs == [state["inflight"]["sid-1"]["enqueued_at"]]
    assert scan_threads and all(thread != loop_thread for thread in scan_threads)


async def test_reconcile_watermark_survives_out_of_order_outcomes(tmp_path: Path):
    """chainlink #418: outcomes are processed in APPEND order, which the
    #316 writer disorder can leave slightly out of timestamp order. The
    old per-record ``watermark = ts`` assignment let a late-appended
    OLDER record regress the watermark below an already-handled
    ``turn_failed`` — the next cycle re-read that outcome and re-fired
    it, double-burning a wedge-guard attempt. The watermark must be
    monotonic (``max``)."""
    events = tmp_path / "events.jsonl"
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-1"))
    # The #316 disorder shape: the NEWER-stamped turn_failed is appended
    # FIRST, then an OLDER-stamped (but still in-window) outcome lands
    # behind it. Processing order = append order, so the old code ended
    # the loop with watermark = the older timestamp.
    _write_outcome(events, type_="turn_failed", channel_id="poller:gmail",
                   source_id="sid-1", ts=_ts(3))
    _write_outcome(events, type_="turn_completed", channel_id="poller:gmail",
                   source_id="unrelated", ts=_ts(4))
    enq = _FakeEnqueue()
    common = dict(poller_name="gmail", channel_id="poller:gmail",
                  persist_dir=tmp_path, events_path=events, enqueue=enq,
                  max_attempts=3)
    s1 = await poller_recovery.reconcile_failed_turns(**common)
    assert s1["reenqueued"] == 1
    # Second cycle with NO new outcomes: a regressed watermark would
    # re-read the handled turn_failed and re-fire it.
    s2 = await poller_recovery.reconcile_failed_turns(**common)
    assert s2["reenqueued"] == 0
    assert len(enq.calls) == 1
    # Exactly one wedge-guard attempt burned across both cycles.
    st = poller_recovery._load_state(tmp_path)
    assert st["inflight"]["sid-1"]["attempts"] == 1


# ── back-pressure + GC (chainlink #305 / #310) ───────────────────────


class _FullEnqueue:
    """enqueue() that rejects every event (channel queue full → False)."""
    def __init__(self) -> None:
        self.calls: list[AgentEvent] = []

    async def __call__(self, event: AgentEvent) -> bool:
        self.calls.append(event)
        return False


class _RaisingEnqueue:
    def __init__(self) -> None:
        self.calls: list[AgentEvent] = []

    async def __call__(self, event: AgentEvent) -> bool:
        self.calls.append(event)
        raise RuntimeError("dispatcher boom")


@pytest.mark.parametrize("raises", [False, True])
async def test_permanent_backpressure_drains_legacy_ledger_by_source_identity(
    tmp_path: Path, monkeypatch, caplog, raises: bool,
):
    now = datetime.now(tz=timezone.utc)
    monkeypatch.setattr(poller_recovery, "_utc_now", lambda: now)
    events = tmp_path / "events.jsonl"
    watermark = (now - timedelta(seconds=30)).isoformat()
    failed_at = (now - timedelta(seconds=20)).isoformat()
    completed_at = (now - timedelta(seconds=10)).isoformat()
    for source_id in ("blocked-SECRET", "completed", "still-inflight"):
        await poller_recovery.stash_enqueued_event(
            tmp_path, _make_event(source_id, items=[{"url": "SECRET"}]),
        )
    state = poller_recovery._load_state(tmp_path)
    state["last_reconciled"] = watermark
    # Old code wrote last_outcome_at even though enqueue was rejected. It is
    # not proof of handling and must not suppress the retry after migration.
    state["inflight"]["blocked-SECRET"]["last_outcome_at"] = failed_at
    poller_recovery._save_state(tmp_path, state)
    _write_outcome(events, type_="turn_failed", channel_id="poller:gmail",
                   source_id="blocked-SECRET", ts=failed_at)
    _write_outcome(events, type_="turn_completed", channel_id="poller:gmail",
                   source_id="completed", ts=completed_at)

    async def reject(event):
        if raises:
            raise RuntimeError("SECRET")
        return False

    common = dict(poller_name="gmail", channel_id="poller:gmail",
                  persist_dir=tmp_path, events_path=events, enqueue=reject)
    first = await poller_recovery.reconcile_failed_turns(**common)
    assert first["deferred"] == 1
    state = poller_recovery._load_state(tmp_path)
    assert state["last_reconciled"] == watermark
    assert state["inflight"]["blocked-SECRET"]["attempts"] == 0
    assert state["inflight"]["blocked-SECRET"]["deferred_since"] == now.isoformat()

    now += timedelta(seconds=poller_recovery.DEFAULT_MAX_DEFER_SECONDS - 1)
    second = await poller_recovery.reconcile_failed_turns(**common)
    assert second["deferred"] == 1
    assert second["dropped"] == 0
    assert poller_recovery._load_state(tmp_path)["last_reconciled"] == watermark
    assert f"watermark={watermark}" in caplog.text
    assert "elapsed_seconds=899.0" in caplog.text

    now += timedelta(seconds=1)
    third = await poller_recovery.reconcile_failed_turns(**common)
    assert third["dropped"] == 1
    assert third["completed"] == 1
    assert third["deferred"] == third["reenqueued"] == third["gave_up"] == 0
    state = poller_recovery._load_state(tmp_path)
    assert state["last_reconciled"] == completed_at
    # All entries share the same subject; only the rejected source is retired.
    assert set(state["inflight"]) == {"still-inflight"}
    assert "elapsed_seconds=900.0" in caplog.text
    assert "reason=enqueue_stall_timeout" in caplog.text
    assert "SECRET" not in caplog.text
    fourth = await poller_recovery.reconcile_failed_turns(**common)
    assert fourth["dropped"] == fourth["completed"] == 0


async def test_transient_deferral_resets_timer_after_acceptance(tmp_path: Path, monkeypatch):
    now = datetime.now(tz=timezone.utc)
    monkeypatch.setattr(poller_recovery, "_utc_now", lambda: now)
    events = tmp_path / "events.jsonl"
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-1"))
    _write_outcome(events, type_="turn_failed", channel_id="poller:gmail",
                   source_id="sid-1", ts=(now - timedelta(seconds=1)).isoformat())
    common = dict(poller_name="gmail", channel_id="poller:gmail",
                  persist_dir=tmp_path, events_path=events)
    await poller_recovery.reconcile_failed_turns(**common, enqueue=_FullEnqueue())
    now += timedelta(seconds=10)
    accepted = await poller_recovery.reconcile_failed_turns(**common, enqueue=_FakeEnqueue())
    assert accepted["reenqueued"] == 1
    entry = poller_recovery._load_state(tmp_path)["inflight"]["sid-1"]
    assert entry["attempts"] == 1
    assert "deferred_since" not in entry
    now += timedelta(seconds=poller_recovery.DEFAULT_MAX_DEFER_SECONDS)
    _write_outcome(events, type_="turn_failed", channel_id="poller:gmail",
                   source_id="sid-1", ts=(now - timedelta(seconds=1)).isoformat())
    deferred = await poller_recovery.reconcile_failed_turns(**common, enqueue=_FullEnqueue())
    assert deferred["deferred"] == 1
    assert deferred["dropped"] == 0
    entry = poller_recovery._load_state(tmp_path)["inflight"]["sid-1"]
    assert entry["attempts"] == 1
    assert entry["deferred_since"] == now.isoformat()


async def test_reconcile_defers_on_queue_full_without_burning_attempt(tmp_path: Path):
    """chainlink #305: enqueue() returning False (queue full) must NOT count
    as a re-enqueue or burn a wedge-guard attempt — the entry stays in-flight
    and the watermark is not advanced past the outcome, so a later reconcile
    with capacity re-fires it (rather than the item being silently re-dropped
    and the attempt wasted)."""
    events = tmp_path / "events.jsonl"
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-1"))
    _write_outcome(events, type_="turn_failed", channel_id="poller:gmail",
                   source_id="sid-1", ts=_ts(5))
    full = _FullEnqueue()
    s1 = await poller_recovery.reconcile_failed_turns(
        poller_name="gmail", channel_id="poller:gmail",
        persist_dir=tmp_path, events_path=events, enqueue=full, max_attempts=3,
    )
    assert s1["deferred"] == 1
    assert s1["reenqueued"] == 0
    # Entry retained, attempt NOT burned.
    assert poller_recovery._load_state(tmp_path)["inflight"]["sid-1"]["attempts"] == 0

    # A second reconcile, now with capacity, re-fires the same outcome.
    ok = _FakeEnqueue()
    s2 = await poller_recovery.reconcile_failed_turns(
        poller_name="gmail", channel_id="poller:gmail",
        persist_dir=tmp_path, events_path=events, enqueue=ok, max_attempts=3,
    )
    assert s2["reenqueued"] == 1
    assert len(ok.calls) == 1


async def test_reconcile_defers_when_enqueue_raises(tmp_path: Path):
    """chainlink #305: a raising enqueue() is treated as back-pressure —
    deferred, not a burned attempt or a lost item."""
    events = tmp_path / "events.jsonl"
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-1"))
    _write_outcome(events, type_="turn_failed", channel_id="poller:gmail",
                   source_id="sid-1", ts=_ts(5))
    s = await poller_recovery.reconcile_failed_turns(
        poller_name="gmail", channel_id="poller:gmail",
        persist_dir=tmp_path, events_path=events, enqueue=_RaisingEnqueue(),
        max_attempts=3,
    )
    assert s["deferred"] == 1
    assert s["reenqueued"] == 0
    assert poller_recovery._load_state(tmp_path)["inflight"]["sid-1"]["attempts"] == 0


async def test_reconcile_gcs_expired_stash(tmp_path: Path):
    """chainlink #310: an in-flight entry with no terminal outcome within the
    TTL is GC'd, so a vanished turn (crash/restart that never logged an
    outcome) can't grow .recovery.json forever."""
    await poller_recovery.stash_enqueued_event(tmp_path, _make_event("sid-old"))
    st = poller_recovery._load_state(tmp_path)
    st["inflight"]["sid-old"]["stashed_at"] = _ts(72 * 3600)  # 72h ago
    poller_recovery._save_state(tmp_path, st)
    s = await poller_recovery.reconcile_failed_turns(
        poller_name="gmail", channel_id="poller:gmail",
        persist_dir=tmp_path, events_path=tmp_path / "events.jsonl",
        enqueue=_FakeEnqueue(), stash_ttl_hours=48.0,
    )
    assert s["expired"] == 1
    assert poller_recovery._load_state(tmp_path)["inflight"] == {}


@pytest.mark.parametrize("raises", [False, True])
async def test_pending_enqueue_below_cap_waits_without_expiry_or_attempt_charge(
    tmp_path: Path, monkeypatch, raises: bool,
):
    now = datetime.now(tz=timezone.utc)
    monkeypatch.setattr(poller_recovery, "_utc_now", lambda: now)
    await poller_recovery.stash_enqueued_event(
        tmp_path, _make_event("pending"), pending_enqueue=True,
    )
    common = dict(
        poller_name="gmail", channel_id="poller:gmail", persist_dir=tmp_path,
        events_path=tmp_path / "events.jsonl", recover_failed_turns=False,
        max_attempts=0,
    )
    for _ in range(2):
        now += timedelta(hours=72)
        summary = await poller_recovery.reconcile_failed_turns(
            **common, enqueue=_RaisingEnqueue() if raises else _FullEnqueue(),
        )
        assert summary["deferred"] == 1
        assert summary["expired"] == summary["gave_up"] == summary["dropped"] == 0
        entry = poller_recovery._load_state(tmp_path)["inflight"]["pending"]
        assert entry["pending_enqueue"] is True
        assert entry["attempts"] == 0
    enqueue = _FakeEnqueue()
    summary = await poller_recovery.reconcile_failed_turns(**common, enqueue=enqueue)
    assert summary["reenqueued"] == 1
    entry = poller_recovery._load_state(tmp_path)["inflight"]["pending"]
    assert "pending_enqueue" not in entry
    assert entry["attempts"] == 0
    assert entry["stashed_at"] == now.isoformat()
    await poller_recovery.reconcile_failed_turns(**common, enqueue=enqueue)
    assert len(enqueue.calls) == 1


async def test_pending_cap_under_sustained_over_headroom_emission(tmp_path, monkeypatch):
    # Pin the production policy as well as exercising a small equivalent queue.
    assert poller_recovery.MAX_PENDING_ENQUEUE == 1000
    monkeypatch.setattr(poller_recovery, "MAX_PENDING_ENQUEUE", 8)
    now = datetime(2026, 9, 12, tzinfo=timezone.utc)
    monkeypatch.setattr(poller_recovery, "_utc_now", lambda: now)
    signals = []

    async def capture(type_, **fields):
        signals.append({"type": type_, **fields})

    monkeypatch.setattr(poller_recovery, "log_event", capture)
    delivered = []
    expected_pending = []
    retired = 0
    for tick in range(10):
        headroom = 2

        async def enqueue(event):
            nonlocal headroom
            if not headroom:
                return False
            headroom -= 1
            delivered.append(event.source_id)
            return True

        # Reconcile old work first, then emit five new batches with only two
        # delivery slots each tick. No relevance check or failed-turn opt-in.
        before = len(delivered)
        await poller_recovery.reconcile_failed_turns(
            poller_name="gmail", channel_id="poller:gmail", persist_dir=tmp_path,
            events_path=tmp_path / "events.jsonl", enqueue=enqueue,
            recover_failed_turns=False,
        )
        replayed = delivered[before:]
        assert replayed == expected_pending[:len(replayed)]
        expected_pending = expected_pending[len(replayed):]
        for index in range(5):
            sid = f"{tick}-{index}"
            event = _make_event(sid)
            accepted = await enqueue(event)
            await poller_recovery.stash_enqueued_event(
                tmp_path, event, pending_enqueue=not accepted,
            )
            if not accepted:
                expected_pending.append(sid)
                if len(expected_pending) > 8:
                    expected_pending.pop(0)
                    retired += 1
            state = poller_recovery._load_state(tmp_path)["inflight"]
            pending = [sid for sid, entry in state.items() if entry.get("pending_enqueue")]
            assert pending == expected_pending
            assert len(pending) <= 8  # bound holds even within a burst
            assert all(sid in state for sid in delivered)  # no accepted eviction
        now += timedelta(minutes=10)

    assert len(delivered) == 20
    assert retired == 22
    assert sum(signal["retired"] for signal in signals) == retired
    assert all(signal["type"] == "poller_pending_gave_up" for signal in signals)
    assert all(signal["reason"] == "pending_count_limit" for signal in signals)
    assert all(signal["poller"] == "gmail" and signal["limit"] == 8 for signal in signals)
    assert all("do the thing" not in json.dumps(signal) for signal in signals)


@pytest.mark.parametrize("log_raises", [False, True])
async def test_pending_cap_trims_legacy_ledger_before_deferred_replay(
    tmp_path, monkeypatch, log_raises,
):
    signals = []

    async def capture(type_, **fields):
        signals.append({"type": type_, **fields})
        if log_raises:
            raise OSError("logger unavailable")

    monkeypatch.setattr(poller_recovery, "log_event", capture)
    # Build a pre-ceiling ledger, then apply the new smaller bound on restart.
    for sid in ("newest", "oldest", "middle"):
        await poller_recovery.stash_enqueued_event(
            tmp_path, _make_event(sid), pending_enqueue=True,
        )
    state = poller_recovery._load_state(tmp_path)
    for sid, age in (("oldest", 300), ("middle", 200), ("newest", 100)):
        state["inflight"][sid]["stashed_at"] = _ts(age)
    poller_recovery._save_state(tmp_path, state)
    monkeypatch.setattr(poller_recovery, "MAX_PENDING_ENQUEUE", 2)
    common = dict(
        poller_name="gmail", channel_id="poller:gmail", persist_dir=tmp_path,
        events_path=tmp_path / "events.jsonl", enqueue=_FullEnqueue(),
        recover_failed_turns=False,
    )
    summary = await poller_recovery.reconcile_failed_turns(**common)
    assert summary["gave_up"] == 1
    assert summary["deferred"] == 1
    assert set(poller_recovery._load_state(tmp_path)["inflight"]) == {"middle", "newest"}
    assert signals[0]["retired"] == 1
    await poller_recovery.reconcile_failed_turns(**common)
    assert len(signals) == 1  # retirement stays durable even if logging failed
