"""A whole review turn, before and after it starts, when GitHub stops answering."""

from __future__ import annotations

import asyncio
import fcntl
import json
import os
import sys
from contextlib import nullcontext, suppress
from dataclasses import replace
from io import BytesIO
from pathlib import Path
from types import MethodType, SimpleNamespace

import pytest
from langchain_core.tools import ToolException

from mimir import github_checks, github_identity, poller_recovery, pollers
from mimir.feedback import _render_event_line, classify
from mimir.models import AgentEvent
from mimir.plugins.core import policy_scope
from mimir.repo_test_jobs import RepoTestCompletion
from mimir.tools import budget_gate
from mimir_cultivate import ci, forge, repository

# The poller's own tests hold the offline GitHub provider, origin and checkout.
_POLLER_TESTS = Path(forge.__file__).parent / "defaults/skills/github-poller/tests"
sys.path.insert(0, str(_POLLER_TESTS))

from test_github_poller_own_feedback import (  # noqa: E402
    _READ_GITHUB, _READ_MERGE_QUEUE, BOT, PR_URL, REPO, _ci_job, _pending_repairs, _repair_hints,  # noqa: F401
    _review_tool, fork_review, poller,  # noqa: F401
    review_only_changes,  # noqa: F401
)

TARGET = {"repository": REPO, "pull_request": 372}
NOTICE = "pr_review_github_unreachable_gave_up"
PULL, BASE = f"repos/{REPO}/pulls/372", f"repos/{REPO}/git/ref/heads/main"


@pytest.fixture
def real_base_tip_read():
    """The imported fixture reads the base tip from the offline provider."""


def _offline_transport(api, monkeypatch):
    """Put the offline provider below the two functions every read goes through."""
    provider = forge._client_for_repository(REPO)._request
    api.reads, api.waits, api.waits_under_lock, api.waits_on_loop = [], [], [], []
    api.silent, api.no_answer = lambda number, endpoint: False, 503
    api.while_waiting, api.elapsed = lambda: None, 0.0

    def read(endpoint, authorization, **kwargs):
        api.reads.append(endpoint)
        if api.silent(len(api.reads), endpoint):
            return api.no_answer, None
        return api.http(endpoint, authorization.removeprefix("Bearer "), **kwargs)

    def urlopen(request, *, timeout):
        body = json.loads(request.data) if request.data else None
        status, payload = read(
            request.full_url.removeprefix("https://api.github.com/"), request.get_header("Authorization"), body=body,
        )
        raw = json.dumps(payload).encode() if payload is not None else b""
        if status >= 400:
            raise pollers.urllib.error.HTTPError(request.full_url, status, "refused", {}, BytesIO(raw))
        return nullcontext(SimpleNamespace(status=status, read=lambda: raw))

    def request(method, url, *, headers, json, **_):
        endpoint = url.removeprefix("https://api.github.com")
        if method == "GET":
            status, payload = read(endpoint.lstrip("/"), headers["Authorization"], accept=headers["Accept"])
        else:
            status, payload = 200, provider(method, endpoint, body=json)
        text = isinstance(payload, str)
        raw = payload if text else globals()["json"].dumps(payload)
        return SimpleNamespace(
            status_code=status, headers={"Content-Type": "text/plain" if text else "application/json"},
            close=lambda: None, iter_content=lambda chunk_size: [raw.encode()],
        )

    def sleep(seconds):
        api.waits.append(seconds)
        api.while_waiting()
        with suppress(RuntimeError):
            api.waits_on_loop.append(asyncio.get_running_loop())
        root = os.open(os.environ["MIMIR_PR_CHECKOUT_LEASE_ROOT"], os.O_RDONLY)
        try:
            fcntl.flock(root, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            api.waits_under_lock.append(len(api.reads))
        finally:
            os.close(root)

    client = forge.GitHubForgeClient(token="offline-provider-token", session=SimpleNamespace(request=request))
    monkeypatch.setattr(client, "is_pull_request_queued", MethodType(_READ_MERGE_QUEUE, client))
    monkeypatch.setattr(forge, "_client_for_repository", lambda _: client)
    monkeypatch.setattr(pollers, "_github_api_attestation", _READ_GITHUB)
    monkeypatch.setattr(pollers.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(github_checks, "_sleep", sleep)
    monkeypatch.setattr(github_checks, "_clock", lambda: api.elapsed)  # A slow host is not a slow GitHub.


@pytest.fixture
def turn(fork_review, monkeypatch, tmp_path):  # noqa: F811
    """Deliver one event to the real agent, with a model that calls PR tools."""
    from tests.test_agent import _build_agent, _FakeAgent

    api = fork_review
    _offline_transport(api, monkeypatch)
    api.tools = [("repo_status", TARGET)]
    api.results = []
    api.before_tools = lambda: None

    class Model(_FakeAgent):
        async def astream(self, state, *, config, context=None, stream_mode="values"):
            self.invocations.append(str(state))
            api.context = context
            api.before_tools()
            for name, args in api.tools:
                result, _ = await _review_tool(api, context, name, args)
                api.results.append(result)
            yield {"messages": list(state.get("messages") or [])}

    api.model = Model([])
    agent = _build_agent(tmp_path, fake_agent=api.model)
    agent._config = replace(
        agent._config, access_control_enforced=True,
        plugin_manager=SimpleNamespace(policy=api.policy, plugins=(), turn_preflight=None),
    )

    async def run(event):
        with policy_scope(api.policy):
            await agent.run_turn(event)

    api.run, api.agent = run, agent
    api.events_path = tmp_path / "home/logs/events.jsonl"
    api.events = lambda *kinds: [
        event for event in map(json.loads, api.events_path.read_text().splitlines()) if event["type"] in kinds
    ]
    monkeypatch.setattr(github_identity, "_verified_identity", (
        BOT, github_identity.credential_fingerprint(api.config.env["GITHUB_TOKEN"])))
    yield api
    assert not api.waits_under_lock  # Every other checkout would fail meanwhile.


def review_request(api):
    """The item the poller emits when a person asks for a review."""
    pr = api.pr
    pr["requested_reviewers"] = [{"login": BOT}]
    api.collaborators.add("outside-author")
    api.records[f"repos/outside-author/fork/commits/{api.head}"] = {
        "sha": api.head, "commit": {"verification": {"verified": True}}, "committer": {"login": "outside-author"},
    }
    api.timeline.append({
        "event": "review_requested", "id": 77, "created_at": api.stamp(api.now - 5),
        "actor": {"login": "collaborator"}, "requested_reviewer": {"login": BOT},
    })
    return {
        "prompt": "Please review PR #372", "event_type": "pr_review_requested", "repo": REPO, "number": 372,
        "url": PR_URL, "requested_reviewer": BOT, "actor": "collaborator", "author": pr["user"]["login"],
        "pr_author_is_trusted": True, "head_remote": "source",
        "head_sha": pr["head"]["sha"], "head_ref": pr["head"]["ref"], "head_repo": pr["head"]["repo"]["full_name"],
        "base_sha": pr["base"]["sha"], "base_ref": "main", "pr_state": "open", "recovery_key": "request-77",
        "review_request_at": api.stamp(api.now - 5),
    }


# Whose collaborator lookup decides the trust of each kind of delivery.
DECIDES = {"feedback": "collaborator", "request": "outside-author"}


async def deliver(api, kind, monkeypatch=None):
    if kind == "feedback":
        await api.fire()
        api.now += 10
        event, _ = await api.fire(api.feedback(tag=True)[0])
    elif kind == "ci":
        api.pr["user"]["login"], api.pr["head"]["repo"]["full_name"] = BOT, REPO
        monkeypatch.setenv("WORKLINK_REPO", str(api.source))
        monkeypatch.setattr(ci, "capture_job_log", lambda *_, **__: (b"FAILED tests/test_input.py::test_input\n", ""))
        api.checks = [_ci_job(api)]
        event, _ = await api.fire({
            "event_type": "pr_ci_failure", "repo": REPO, "number": 372, "url": PR_URL, "author": BOT,
            "prompt": "A check failed", "head_sha": api.head, "head_repo": REPO, "head_remote": "origin",
            "head_ref": api.pr["head"]["ref"], "base_ref": "main", "base_sha": api.alternate,
            "source_version": forge.remediation_check_version(api.checks),
        })
    else:
        event, _ = await api.fire(review_request(api))
    return event


async def poll_again(api, event):
    """Reconcile the finished turn as the next poll does; return its summary."""
    return await poller_recovery.reconcile_failed_turns(
        poller_name="github-activity", channel_id=event.channel_id, persist_dir=api.persist,
        events_path=api.events_path, enqueue=None, recover_failed_turns=False,
    )


# The tools each kind of turn calls, and the number of its reads that the sweep covers: all
# before the turn and those of the first call. Raise the number when a check gains a read.
SWEPT = {
    "request": (["pr_metadata", "pr_comments", "repo_status"], 8),
    "feedback": (["pr_comments", "repo_checkout", "repo_status", "pr_diff"], 60),
    "ci": (["repo_status", "pr_diff", "pr_comment"], 41),
}


async def _run_swept(turn, monkeypatch, kind, silent):
    event = await deliver(turn, kind, monkeypatch)
    turn.tools = [(tool, TARGET | ({"body": "hello"} if tool == "pr_comment" else {})) for tool in SWEPT[kind][0]]
    turn.reads.clear()
    turn.waits.clear()
    turn.silent = silent
    try:
        await turn.run(event)
    except (RuntimeError, repository.LeaseAttestationRefusal) as raised:
        assert not turn.model.invocations, raised
    assert not turn.waits_on_loop
    [outcome] = turn.events("turn_completed", "turn_failed")
    return event, outcome


@pytest.mark.asyncio
@pytest.mark.parametrize("offset", range(4))
@pytest.mark.parametrize("kind", SWEPT)
async def test_short_silences_change_nothing(turn, monkeypatch, kind, offset):
    """With the four offsets, every single read fails once and is answered when asked again."""
    asked = failed = 0

    def silent(_number, _endpoint):
        nonlocal asked, failed
        asked += not failed
        failed = not failed and asked % 4 == offset
        return failed

    _, outcome = await _run_swept(turn, monkeypatch, kind, silent)
    assert len(turn.reads) > asked >= SWEPT[kind][1]
    assert [result.content for result in turn.results if result.status != "success"] == []
    assert len(turn.results) == len(turn.tools)
    assert (outcome["type"], outcome["attempt_disposition"]) == ("turn_completed", "charge")
    assert "github_unreachable" not in outcome
    assert not turn.events(NOTICE, "pr_checkout_lease_attestation_refused")


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,first", [
    ("request", 1), ("request", 4), ("feedback", 1), ("feedback", 17), ("feedback", 24), ("ci", 1), ("ci", 21),
])
async def test_a_read_that_may_wait_survives_two_failures(turn, monkeypatch, kind, first):
    """Before the turn, up to the last check of its checkout, and in a PR tool: the fourth read of a request."""
    _, outcome = await _run_swept(turn, monkeypatch, kind, lambda number, _endpoint: number in {first, first + 1})
    assert turn.waits == [1.0, 3.0]
    assert outcome["attempt_disposition"] == "charge"
    assert {result.status for result in turn.results} == {"success"}


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,first", [(kind, n + 1) for kind, (_, reads) in SWEPT.items() for n in range(reads)])
async def test_silence_from_any_read_on_is_named_and_never_starts_a_second_turn(turn, monkeypatch, kind, first):
    event, outcome = await _run_swept(turn, monkeypatch, kind, lambda number, _endpoint: number >= first)
    assert len(turn.reads) >= first
    started = len(turn.model.invocations)
    refused = [result.content for result in turn.results if result.status != "success"]
    said = json.dumps([outcome, refused, turn.events("pr_checkout_lease_attestation_refused")])
    for wrong in ("no_author_trust", "head moved", "not trusted", "remediate"):
        assert wrong not in said
    if started:
        assert started == 1 and refused
        for refusal in refused:
            # Reading the comments themselves is no check of who changed the PR.
            assert "GitHub could not be reached" in refusal or refusal == "forge request failed (HTTP 503, retryable)"
    else:
        assert outcome["error"].endswith("GitHub could not be reached (http_503)"), outcome["error"]
        assert outcome["phase"] == "pre_model_loop" and "github_unreachable" not in outcome
    checked = not started or any("GitHub could not be reached" in refusal for refusal in refused)
    assert outcome.get("github_unreachable", False) is bool(started and checked)
    # A request comes back by itself until its turn starts; a repair, until its queue gives up.
    told = checked and (kind == "feedback" or kind == "request" and started)
    assert [notice["cause"] for notice in turn.events(NOTICE)] == ["http_503"] * told
    # Only a request whose turn never started, or merely failed to read a comment, is still open.
    await poll_again(turn, event)
    waiting = poller_recovery._load_state(turn.persist)["inflight"]
    assert bool(waiting) is (kind == "request" and not (started and checked))


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", DECIDES)
async def test_turn_does_not_start_while_github_is_silent(turn, kind):
    event = await deliver(turn, kind)
    turn.unavailable.add(DECIDES[kind])
    pollers._github_author_trust_cause.set("membership_timeout")  # Left by an earlier check.
    with pytest.raises(RuntimeError, match="github_unreachable"):
        await turn.run(event)
    assert turn.model.invocations == []
    assert turn.waits == [1.0, 3.0]
    [outcome] = turn.events("turn_completed", "turn_failed")
    # The poller counts exactly this shape as a failure of infrastructure, not of
    # the turn, and offers the review again.
    assert (outcome["type"], outcome["phase"], outcome["tool_call_count"], outcome["attempt_disposition"]) == (
        "turn_failed", "pre_model_loop", 0, "charge",
    )
    assert "github_unreachable" not in outcome
    assert outcome["error"].endswith("GitHub could not be reached (http_503)"), outcome["error"]
    assert {(refusal["reason"], refusal["cause"])
            for refusal in turn.events("pr_checkout_lease_attestation_refused")} == {("github_unreachable", "http_503")}
    # Feedback already acknowledged has no queue left to bring it back.
    assert [notice["turn_started"] for notice in turn.events(NOTICE)] == ([False] if kind == "feedback" else [])


@pytest.mark.asyncio
async def test_unstarted_review_is_offered_again_and_then_runs(turn, monkeypatch):
    event = await deliver(turn, "request")
    turn.unavailable.add("outside-author")
    with pytest.raises(RuntimeError):
        await turn.run(event)
    await poll_again(turn, event)
    monkeypatch.setattr(poller, "STATE_DIR", turn.persist)
    state = poller._review_recovery_state(REPO, "372", head_sha=turn.head)
    started, pending, found, *_, infrastructure, _at, cause = state
    assert (started, pending, found, infrastructure) == (0, False, True, 1)
    assert "GitHub could not be reached" in cause
    assert not poller._review_refusal_settled("request-77")
    turn.unavailable.clear()
    again, _ = await turn.fire(event.extra["items"][0] | {"prompt": "Please review PR #372"})
    await turn.run(again)
    assert len(turn.model.invocations) == 1 and turn.results[0].status == "success"


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,tool", [
    ("feedback", "repo_status"), ("feedback", "repo_checkout"), ("feedback", "pr_metadata"),
    ("request", "pr_metadata"),
])
async def test_silence_during_the_turn_refuses_the_action_and_never_runs_it_again(turn, monkeypatch, kind, tool):
    event = await deliver(turn, kind)
    turn.tools = [(tool, TARGET), (tool, TARGET)]

    def silence():
        turn.unavailable.add(DECIDES[kind])
        turn.pr_available = kind == "feedback"

    turn.before_tools = silence
    await turn.run(event)
    assert len(turn.results) == 2
    for result in turn.results:
        assert result.status == "error" and "GitHub could not be reached" in result.content
    [outcome] = turn.events("turn_completed", "turn_failed")
    assert (outcome["type"], outcome["attempt_disposition"], outcome["github_unreachable"]) == (
        "turn_completed", "exempt_hard_refusal", True,
    )
    assert "github_unreachable" in outcome["attempt_reason"] and "no_author_trust" not in outcome["attempt_reason"]
    # Two refused actions, one message to the operator.
    [notice] = turn.events(NOTICE)
    assert notice["operator_visible"] is True and notice["turn_started"] is True
    assert _render_event_line(classify(NOTICE)[1], notice) == (
        f"poller gave up on pr review github unreachable — {REPO}#372: the review may need to be requested again"
    )

    turn.unavailable.clear()
    turn.pr_available = True
    monkeypatch.setattr(poller, "STATE_DIR", turn.persist)
    await poll_again(turn, event)
    recovery = poller._review_recovery_state(REPO, "372", head_sha=turn.head)
    assert recovery is None or recovery[2] is False
    if kind == "request":
        assert poller._review_refusal_settled("request-77")
        assert not poller._review_refusal_settled("request-78")
    else:
        await turn.fire(turn.feedback(tag=True)[0], expected=0)
    assert len(turn.events(NOTICE)) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("started", [False, True])
@pytest.mark.parametrize("kind", DECIDES)
async def test_a_definite_no_is_refused_without_a_wait_or_a_notice(turn, kind, started):
    event = await deliver(turn, kind)

    def revoke():
        turn.collaborators.discard(DECIDES[kind])

    turn.tools = [("pr_metadata", TARGET)]
    if started:
        turn.before_tools = revoke
    else:
        revoke()
    await turn.run(event)
    assert turn.waits == []
    assert not turn.events(NOTICE)
    [outcome] = turn.events("turn_completed", "turn_failed")
    assert outcome["type"] == "turn_completed" and "github_unreachable" not in outcome
    for result in turn.results:
        assert "GitHub could not be reached" not in result.content
    if not started:
        assert outcome["attempt_disposition"] == "exempt_hard_refusal"
        assert "no_author_trust" in outcome["attempt_reason"]


@pytest.mark.asyncio
async def test_repeated_checkout_names_github_and_not_the_lease_it_revoked(turn):
    event = await deliver(turn, "feedback")
    context = turn.authorize(event)
    checkout, _ = await _review_tool(turn, context, "repo_checkout", TARGET)
    assert checkout.status == "success", checkout.content
    turn.unavailable.add("collaborator")
    with policy_scope(turn.policy), pytest.raises(repository.LeaseAttestationRefusal) as refused:
        repository.repo_checkout.func(REPO, 372, runtime=SimpleNamespace(context=context))
    assert refused.value.reason == "github_unreachable"
    assert context.repo_review_state.checkout_lease is None
    # The checkout stays refused, and so does its reason, once GitHub is back.
    turn.unavailable.clear()
    with policy_scope(turn.policy):
        with pytest.raises(repository.LeaseAttestationRefusal) as refused:
            repository.repo_checkout.func(REPO, 372, runtime=SimpleNamespace(context=context))
        assert refused.value.reason == "github_unreachable"


@pytest.mark.asyncio
@pytest.mark.parametrize("silent,failures,refusal,reads", [
    ("author", 9, "GitHub could not be reached to confirm review authority", 0),
    ("closing read", 1, None, 2),
    ("closing read", 9, "GitHub could not be reached to confirm review authority", 3),
])
async def test_result_of_a_pinned_review_is_withheld_only_while_github_is_silent(
    turn, monkeypatch, silent, failures, refusal, reads,
):
    context = turn.authorize(await deliver(turn, "feedback"))
    scope = context.repo_review_state.action_scope
    if silent == "author":
        turn.unavailable.add("collaborator")
        monkeypatch.setattr(forge, "_live_pr_head", lambda *_: pytest.fail("asked again after no answer"))
    else:
        monkeypatch.setattr(forge, "pr_trust_verdict", lambda *_, **__: True)
        turn.silent = lambda number, endpoint: number <= failures
    turn.reads.clear()
    client = forge._client_for_repository(REPO)
    assert forge._pinned_review_result_refusal(context, scope, client) == refusal
    if reads:
        assert turn.reads == [f"repos/{REPO}/pulls/372"] * reads
    assert turn.waits == ([1.0, 3.0] if refusal else [1.0])
    assert bool(context.ifc_state.pr_trust_unanswered) is (refusal is not None)


@pytest.mark.asyncio
async def test_triage_that_met_silence_is_not_presented_again(review_only_changes):  # noqa: F811
    api = review_only_changes
    event, _ = await api.fire(api.produce())
    api.finish(event, attempt_disposition="exempt_hard_refusal", github_unreachable=True)
    api.now += 60
    await api.fire(api.produce(), expected=0)


@pytest.mark.asyncio
@pytest.mark.parametrize("trigger,notices", [("poller", 1), ("repo_test_complete", 1), ("user_message", 0)])
async def test_only_unattended_turns_send_the_notice(turn, trigger, notices):
    turn.tools = []
    turn.before_tools = lambda: turn.context.ifc_state.pr_trust_unanswered.update({(REPO, 372): "author_unresolved"})
    # A person in the conversation already sees the refusal.
    await turn.run(AgentEvent(trigger=trigger, channel_id="channel", content="review", extra={"items": []}))
    assert len(turn.model.invocations) == 1
    assert len(turn.events(NOTICE)) == notices


def _binding(number=372, **fields):
    return SimpleNamespace(**{"delivery_transport": None, "discovery_complete": False} | fields,
                           head=SimpleNamespace(repo="Owner/Repo", number=number))


@pytest.mark.parametrize("scope,items,before,after", [
    (None, [{"event_type": "pr_review_requested"}], True, False),
    (None, [{"event_type": "pr_synchronize"}], True, False),
    (None, [{"event_type": "pr_checks_completed"}], False, False),
    (None, [{"event_type": "pr_ci_starved_retry"}], False, False),
    ((_binding(),), [{}], True, False),
    ((_binding(discovery_complete=True),), [{}], False, False),
    ((_binding(delivery_transport="queue", discovery_complete=True),), [{}], True, True),
    # Another PR of the same batch does not decide.
    ((_binding(delivery_transport="queue"), _binding(373, discovery_complete=True)), [{}] * 2, True, True),
    ((_binding(discovery_complete=True), _binding(373, delivery_transport="queue")), [{}] * 2, False, False),
    ((_binding(373, delivery_transport="queue"),), [{"event_type": "pr_review_requested"}] * 2, True, False),
    ((_binding(373, delivery_transport="queue"),), [{"event_type": "pr_checks_completed"}] * 2, False, False),
])
def test_operator_is_told_only_when_no_queue_brings_the_delivery_back(scope, items, before, after):
    event = AgentEvent(trigger="poller", channel_id="c", repo_pr_action_scope=scope, extra={"items": items})
    assert pollers.github_delivery_returns(event, REPO, 372, started=False) is before
    assert pollers.github_delivery_returns(event, REPO, 372, started=True) is after


@pytest.mark.asyncio
async def test_a_batch_reports_only_the_pull_request_that_no_queue_brings_back(turn):
    """Both PRs went unanswered; the repair queue brings one of them back."""
    turn.tools = []
    turn.before_tools = lambda: turn.context.ifc_state.pr_trust_unanswered.update(
        {(REPO, 372): "http_503", (REPO, 373): "timeout"})
    event = AgentEvent(trigger="poller", channel_id="channel", content="review", extra={"items": []},
                       repo_pr_action_scope=(_binding(delivery_transport="queue"), _binding(373)))
    await turn.run(event)
    assert [(notice["pull_request"], notice["cause"]) for notice in turn.events(NOTICE)] == [(373, "timeout")]


@pytest.mark.asyncio
async def test_the_handoff_lookup_shares_the_time_limit_of_its_check(turn):
    event = await deliver(turn, "feedback")
    turn.reads.clear()

    def silent(number, _endpoint):
        turn.elapsed += 3.0 * (number % 2)  # Each read fails once, after three seconds.
        return number % 2

    turn.silent = silent
    with pytest.raises(RuntimeError):
        await turn.run(event)
    assert turn.waits == [1.0, 1.0] and turn.model.invocations == []
    assert turn.reads == [f"repos/{REPO}/pulls/372"] * 4 + [f"repos/{REPO}/issues/comments/101"]


def _revoke_recorded_handoff(api):
    store = api.control / "verified-handoffs-v1.json"
    recorded = json.loads(store.read_text())
    for record in recorded["records"][f"{REPO}#372"].values():
        record["revoked"] = True
    store.write_text(json.dumps(recorded))


def _expire_handoff(api):
    api.while_waiting = lambda: setattr(api, "now", api.now + 10**6)


@pytest.mark.asyncio
@pytest.mark.parametrize("definite,waits", [(_revoke_recorded_handoff, []), (_expire_handoff, [1.0, 3.0])])
async def test_a_recorded_no_ends_the_check_although_github_is_silent(turn, definite, waits):
    context = turn.authorize(await deliver(turn, "feedback"))
    definite(turn)
    turn.silent = lambda _number, endpoint: "/collaborators/" in endpoint
    scope, client = context.repo_review_state.action_scope, forge._client_for_repository(REPO)
    assert forge.pr_trust_verdict(context, scope, client, wait=True) is False
    assert turn.waits == waits
    assert not context.ifc_state.pr_trust_unanswered


REVIEW = "pr_submit_review", {**TARGET, "verdict": "comment", "body": "The full review"}


@pytest.fixture
def posted(turn, monkeypatch):
    """The reviews that were submitted."""
    bodies = []
    fields = dict.fromkeys(forge.ReviewProjection.__dataclass_fields__, "")
    monkeypatch.setattr(forge._client_for_repository(REPO), "submit_review", lambda _scope, _verdict, body: (
        bodies.append(body) or forge.ReviewProjection(**fields | {"body": body})
    ))
    return bodies


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", DECIDES)
async def test_a_review_is_submitted_once_when_github_answers_again(turn, posted, kind):
    event = await deliver(turn, kind)
    turn.tools = [REVIEW]
    turn.before_tools = lambda: turn.reads.clear() or setattr(turn, "silent", lambda number, _endpoint: number % 2)
    await turn.run(event)
    assert turn.results[0].status == "success", turn.results[0].content
    assert posted == ["The full review"] and 1.0 in turn.waits


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,reason", [("feedback", "GitHub could not be reached"), ("request", "HTTP 503")])
async def test_a_review_is_not_submitted_while_github_stays_silent(turn, posted, kind, reason):
    event = await deliver(turn, kind)
    turn.tools = [REVIEW]
    turn.before_tools = lambda: setattr(turn, "silent", lambda *_: True)
    await turn.run(event)
    assert posted == [] and reason in turn.results[0].content
    assert turn.waits == [1.0, 3.0] and len(turn.events(NOTICE)) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("review_at,notices", [(1, 0), (0, 1)])
async def test_only_silence_after_the_posted_review_sends_the_notice(turn, posted, review_at, notices):
    event = await deliver(turn, "request")
    turn.tools = [("pr_metadata", TARGET)]
    turn.tools.insert(review_at, REVIEW)
    turn.silent = lambda *_: turn.model.invocations and turn.tools[len(turn.results)] is not REVIEW
    await turn.run(event)
    assert posted == ["The full review"]
    assert turn.results[review_at].status == "success" and turn.results[not review_at].status == "error"
    assert len(turn.events(NOTICE)) == notices


def _test_result(event, queueing, content):
    """The event that brings a finished test job back after its turn has ended."""
    completion = RepoTestCompletion(None, REPO, 372, queueing.repo_review_state.action_scope.observed_head_sha,
                                    "completed", False)
    return AgentEvent(
        trigger="repo_test_complete", channel_id=event.channel_id, source="system", content=content,
        extra={"job_id": "rt_1", "status": "completed", "starting_turn_id": "t", "_repo_test_completion": completion},
        ifc_labels=queueing.ifc_labels, continuation_auth_context=queueing,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("answers_again", [True, False])
async def test_a_test_result_withheld_after_its_turn_sends_one_notice(turn, answers_again):
    event = await deliver(turn, "feedback")
    await turn.run(event)
    queueing = turn.context
    scope = queueing.repo_review_state.action_scope
    assert turn.results[0].status == "success" and not turn.events(NOTICE)
    turn.silent, turn.no_answer = lambda *_: True, 403
    with policy_scope(turn.policy):
        withheld = forge._pinned_review_result_refusal(queueing, scope, forge._client_for_repository(REPO))
    assert withheld == "GitHub could not be reached to confirm review authority"
    if answers_again:
        turn.silent = lambda *_: False
    await turn.run(_test_result(event, queueing, withheld))
    [notice] = turn.events(NOTICE)
    assert notice["cause"] == "http_403"  # So that a missing permission can be recognised.


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,notices", [("feedback", 1), ("request", 1), ("ci", 0)])
async def test_a_withheld_test_result_whose_own_turn_fails_is_still_reported(turn, monkeypatch, kind, notices):
    """Nothing offers a test result again, but a repair comes back from its own queue."""
    event = await deliver(turn, kind, monkeypatch)
    await turn.run(event)
    queueing = turn.context
    turn.silent = lambda *_: True
    with policy_scope(turn.policy):
        assert forge.pr_trust_verdict(
            queueing, queueing.repo_review_state.action_scope, forge._client_for_repository(REPO)) is None

    async def full(_):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(type(turn.agent), "_snapshot_wiki_mtimes_async", full)
    with pytest.raises(OSError, match="No space left"):
        await turn.run(_test_result(event, queueing, "stale: GitHub could not be reached"))
    assert len(turn.model.invocations) == 1
    assert [notice["turn_started"] for notice in turn.events(NOTICE)] == [False] * notices


@pytest.mark.asyncio
@pytest.mark.parametrize("error,named", [
    (OSError(28, "No space left on device"), "OSError: [Errno 28] No space left on device"),
    (ToolException("repository checkout rejected: fetch failed"), "ToolException: repository checkout rejected: fetch failed"),
])
async def test_a_turn_that_fails_for_another_reason_keeps_its_error(turn, monkeypatch, error, named):
    """GitHub was silent as well, and the acknowledged feedback does not come back."""
    event = await deliver(turn, "feedback")
    hook = "cultivate", "pr_checkout"
    checkout = turn.policy.turn_hooks[hook]

    def fail(*args):
        turn.silent = lambda *_: True
        assert checkout(*args)["reason"] == "github_unreachable"
        raise error

    monkeypatch.setitem(turn.policy._turn_hooks, hook, fail)
    with pytest.raises(type(error)):
        await turn.run(event)
    [outcome] = turn.events("turn_completed", "turn_failed")
    assert (outcome["type"], outcome["error"]) == ("turn_failed", named)
    assert [notice["cause"] for notice in turn.events(NOTICE)] == ["http_503"]


@pytest.mark.asyncio
@pytest.mark.parametrize("trigger,recorded", [("poller", 1), ("saga_session_end", 1), ("user_message", 0)])
async def test_a_failure_before_the_turn_has_a_context_keeps_its_error(turn, monkeypatch, trigger, recorded):
    event = await deliver(turn, "request")
    if trigger != "poller":
        event = AgentEvent(trigger=trigger, channel_id=event.channel_id, content="hello")

    def full(*_, **__):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr("mimir.agent.classify_turn_interactivity", full)
    with pytest.raises(OSError, match="No space left"):
        await turn.run(event)
    assert [(outcome["type"], outcome["error"]) for outcome in turn.events("turn_completed", "turn_failed")] == [
        ("turn_failed", "OSError: [Errno 28] No space left on device")] * recorded
    if trigger == "poller":
        await poll_again(turn, event)
        monkeypatch.setattr(poller, "STATE_DIR", turn.persist)
        *_, infrastructure, _at, cause = poller._review_recovery_state(REPO, "372", head_sha=turn.head)
        assert infrastructure == 1 and "No space left" in cause


@pytest.mark.asyncio
async def test_a_test_result_does_not_report_the_silence_of_its_turn_again(turn):
    event = await deliver(turn, "feedback")
    turn.before_tools = lambda: setattr(turn, "silent", lambda *_: True)
    await turn.run(event)
    assert len(turn.events(NOTICE)) == 1
    turn.before_tools, turn.silent, turn.tools = lambda: None, lambda *_: False, []
    await turn.run(_test_result(event, turn.context, "tests passed"))
    assert len(turn.model.invocations) == 2 and len(turn.events(NOTICE)) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,answered,lease", [("feedback", 24, "existing lease"), ("feedback", 39, "lease"), ("ci", 9, "lease")])
async def test_checkout_during_the_turn_names_github(turn, monkeypatch, kind, answered, lease):
    event = await deliver(turn, kind, monkeypatch)
    turn.tools = [("repo_checkout", TARGET)] * 2
    turn.before_tools = lambda: turn.reads.clear() or setattr(
        turn, "silent", lambda number, _endpoint: answered < number < answered + 3)
    await turn.run(event)
    refused, second = turn.results
    assert refused.content == (
        "GitHub could not be reached to confirm who changed this pull request.\n"
        f"repository checkout rejected: {lease} attestation refused (github_unreachable)"
    )
    assert second.status == "error" and "nothing to remediate" not in second.content  # Silence ended the review.
    [audit] = turn.events("pr_checkout_lease_attestation_refused")
    assert audit["reason"] == "github_unreachable" and turn.context.repo_review_state.pinned_checkout_refused
    assert turn.waits == []  # Inside a turn, the tool gate holds the lease-root lock around a checkout.


@pytest.mark.asyncio
async def test_checkout_that_cannot_read_the_base_is_deferred_and_ends_nothing(turn, monkeypatch):
    """The attempt of the repair is returned, so this silence is not a refusal."""
    event = await deliver(turn, "ci", monkeypatch)
    turn.tools = [("repo_checkout", TARGET)]
    turn.before_tools = lambda: setattr(turn, "silent", lambda _number, endpoint: endpoint == BASE)
    await turn.run(event)
    [deferred] = turn.results
    assert deferred.status == "success" and '"status": "deferred"' in deferred.content
    assert not turn.events("pr_checkout_lease_attestation_refused")
    assert not turn.context.repo_review_state.pinned_checkout_refused


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,silent,during,starts,returned,said", [
    # The CI repair checks its base before the turn, and the repair of a review when it asks for the work.
    ("pr_ci_failure", BASE, False, False, True, None),
    ("pr_ci_failure", PULL, False, False, False, None),
    ("pr_ci_failure", BASE, True, True, True, "the current PR base tip could not be verified"),
    ("pr_ci_failure", PULL, True, True, False, "the current PR could not be verified"),
    ("pr_review", BASE, False, True, True, "the current PR base tip could not be verified"),
    ("pr_review", PULL, False, False, False, None),
    ("pr_review", PULL, True, True, False, "the current PR could not be verified"),
])
async def test_a_repair_that_meets_silence_comes_back_up_to_the_limit_of_its_queue(
    turn, monkeypatch, kind, silent, during, starts, returned, said,
):
    """An unread base returns the attempt, any other silence uses it, and only the queue reports."""
    [hint] = await _repair_hints(turn, monkeypatch, kind, (turn.alternate,))
    for offer in range(1, 4):
        turn.silent = lambda *_: False
        event, _ = await turn.fire(hint if offer == 1 else None, expected=1)
        turn.tools = [("worklink_run", {"pr_remediation": {
            "candidate_id": event.repo_pr_action_scope[0].candidate_id, "decision": "code_change",
            "requested_changes": "Fix file",
        }})]
        turn.results.clear()

        def silence():
            turn.silent = lambda _number, endpoint: endpoint == silent

        turn.before_tools = silence
        if not during:
            silence()
        with nullcontext() if starts else pytest.raises(RuntimeError, match="github_unreachable"):
            await turn.run(event)
        assert len(turn.model.invocations) == offer * starts
        assert [said in result.content for result in turn.results] == [True] * starts
        [record] = _pending_repairs(turn).values()
        assert (record["attempts"], record["base_refusals"]) == ((0, offer) if returned else (offer, 0))
        await poll_again(turn, event)
        del event  # The queue sees that this turn is over.
        turn.context = None
        turn.now += 301
    turn.silent = lambda *_: False
    await turn.fire(expected=0)
    [gave_up] = turn.events("pr_remediation_delivery_gave_up")
    assert gave_up["reason"] == ("base_refusal_limit" if returned else "attempt_limit")
    assert not turn.events(NOTICE)
    refusals = turn.events("pr_checkout_lease_attestation_refused")
    assert [refusal["reason"] for refusal in refusals] == ["github_unreachable"] * (0 if starts else 3)


@pytest.mark.asyncio
async def test_an_unrelated_refusal_does_not_blame_github(turn):
    turn.tools = [("pr_metadata", TARGET), ("pr_comment", {**TARGET, "body": ""})]
    event = await deliver(turn, "request")
    turn.before_tools = lambda: setattr(turn, "silent", lambda *_: True)
    await turn.run(event)
    unanswered, unrelated = turn.results
    assert unanswered.content.startswith("GitHub could not be reached")
    assert unrelated.status == "error" and unrelated.content.startswith("body must be non-empty text")


def test_a_checkout_grant_that_was_used_up_does_not_blame_github():
    context = SimpleNamespace(ifc_state=SimpleNamespace(pr_trust_unanswered={("acme/repo", 7): "http_503"}))
    call = SimpleNamespace(auth_context=context, arguments={"repository": "acme/repo", "pull_request": 7})
    used, lease = "scoped PR checkout grant already used", "scoped PR checkout lease is unavailable"
    assert budget_gate._name_unanswered_github(used, call) == used
    assert budget_gate._name_unanswered_github(lease, call).startswith("GitHub could not be reached")


@pytest.mark.asyncio
@pytest.mark.parametrize("change,tool,refusal", [
    (lambda api: api.pr["head"].update(sha="f" * 40), "pr_metadata", "pr_head_sha_mismatch"),
    (lambda api: api.collaborators.discard("text-author"), "pr_metadata", "the pull request's author is not trusted"),
    (lambda api: None, "repo_push", "scope does not grant repo.push"),
])
async def test_an_answered_refusal_after_a_silence_does_not_blame_github(turn, change, tool, refusal):
    """The head really moved, the author really has no access, or the turn may not do this at all."""
    turn.pr["user"]["login"] = "text-author"
    turn.collaborators.add("text-author")
    event = await deliver(turn, "request")

    class Results(list):
        def append(self, result):
            super().append(result)
            if len(self) == 1:
                turn.silent = lambda *_: False
                change(turn)

    turn.tools, turn.results = [("pr_metadata", TARGET), (tool, TARGET)], Results()
    turn.before_tools = lambda: setattr(turn, "silent", lambda *_: True)
    await turn.run(event)
    unanswered, answered = turn.results
    assert unanswered.content.startswith("GitHub could not be reached")
    assert refusal in answered.content and "GitHub could not be reached" not in answered.content


@pytest.mark.asyncio
async def test_unanswered_lookup_of_who_wrote_the_text_is_named(turn):
    """The description can be by someone other than the last contributor."""
    turn.pr["user"]["login"] = "text-author"
    turn.collaborators.add("text-author")
    event = await deliver(turn, "request")
    turn.tools = [("pr_metadata", TARGET)]
    turn.silent = lambda _number, endpoint: endpoint.endswith("/collaborators/text-author")
    await turn.run(event)
    assert turn.results[0].content.startswith("GitHub could not be reached")
    assert len(turn.events(NOTICE)) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("number,refused", [(372, False), (373, True)])
async def test_text_of_another_pull_request_is_withheld(turn, monkeypatch, number, refused):
    """GitHub answered, but about another PR at the same head."""
    turn.collaborators.add(turn.pr["user"]["login"])
    read = forge.GitHubForgeClient.get_pull_request
    monkeypatch.setattr(forge.GitHubForgeClient, "get_pull_request",
                        lambda self, scope: replace(read(self, scope), number=number))
    event = await deliver(turn, "request")
    turn.tools = [("pr_metadata", TARGET)]
    await turn.run(event)
    [result] = turn.results
    assert (result.status == "error") is refused, result.content
    assert ("moved during the read; nothing was returned" in str(result.content)) is refused
