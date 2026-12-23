"""A whole review turn, before and after it starts, when GitHub stops answering."""

from __future__ import annotations

import json
import sys
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from mimir import poller_recovery, pollers
from mimir.feedback import _render_event_line, classify
from mimir.models import AgentEvent
from mimir.plugins.core import policy_scope
from mimir_cultivate import forge, repository

# The poller's own tests hold the offline GitHub provider, origin and checkout.
_POLLER_TESTS = Path(forge.__file__).parent / "defaults/skills/github-poller/tests"
sys.path.insert(0, str(_POLLER_TESTS))

from test_github_poller_own_feedback import (  # noqa: E402
    BOT, PR_URL, REPO, _review_tool, fork_review, poller, review_only_changes,  # noqa: F401
)

TARGET = {"repository": REPO, "pull_request": 372}
NOTICE = "pr_review_github_unreachable_gave_up"


@pytest.fixture
def real_base_tip_read():
    """The imported fixture reads the base tip from the offline provider."""


@pytest.fixture
def turn(fork_review, monkeypatch, tmp_path):  # noqa: F811
    """Deliver one event to the real agent, with a model that calls PR tools."""
    from tests.test_agent import _build_agent, _FakeAgent

    api = fork_review
    api.waits = []
    monkeypatch.setattr(forge, "_retry_sleep", api.waits.append, raising=False)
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

    api.run = run
    api.events_path = tmp_path / "home/logs/events.jsonl"
    api.events = lambda *kinds: [
        event for event in map(json.loads, api.events_path.read_text().splitlines()) if event["type"] in kinds
    ]
    return api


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


class AnswersAfterOneFailure(set):
    """Logins whose next lookup fails, and whose later lookups are answered."""

    def __contains__(self, login):
        failing = super().__contains__(login)
        self.discard(login)
        return failing


# Whose collaborator lookup decides the trust of each kind of delivery.
DECIDES = {"feedback": "collaborator", "request": "outside-author"}


async def deliver(api, kind):
    if kind == "feedback":
        await api.fire()
        api.now += 10
        event, _ = await api.fire(api.feedback(tag=True)[0])
    else:
        event, _ = await api.fire(review_request(api))
    return event


async def poll_again(api, event):
    """Reconcile the finished turn as the next poll does; return its summary."""
    return await poller_recovery.reconcile_failed_turns(
        poller_name="github-activity", channel_id=event.channel_id, persist_dir=api.persist,
        events_path=api.events_path, enqueue=None, recover_failed_turns=False,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", DECIDES)
async def test_checkout_before_the_turn_survives_one_unanswered_lookup(turn, kind):
    event = await deliver(turn, kind)
    turn.unavailable = AnswersAfterOneFailure({DECIDES[kind]})
    await turn.run(event)
    assert turn.waits == [1.0]
    [prompt] = turn.model.invocations
    assert "already checked out this PR" in prompt
    [result] = turn.results
    assert result.status == "success", result.content
    [outcome] = turn.events("turn_completed", "turn_failed")
    assert outcome["type"] == "turn_completed" and "github_unreachable" not in outcome
    assert not turn.events(NOTICE, "pr_checkout_lease_attestation_refused")


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", DECIDES)
async def test_turn_does_not_start_while_github_is_silent(turn, kind):
    event = await deliver(turn, kind)
    turn.unavailable.add(DECIDES[kind])
    pollers._github_author_trust_cause.set("membership_timeout")  # Left by an earlier check.
    with pytest.raises(RuntimeError, match="GitHub could not be reached"):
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
    causes = {"feedback": "author_unresolved", "request": "collaborator_unexpected_status"}
    assert {(refusal["reason"], refusal["cause"])
            for refusal in turn.events("pr_checkout_lease_attestation_refused")} == {
        ("github_unreachable", causes[kind]),
    }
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
    ("feedback", "repo_status"), ("feedback", "repo_checkout"), ("request", "pr_metadata"),
])
async def test_action_during_the_turn_survives_one_unanswered_lookup(turn, monkeypatch, kind, tool):
    event = await deliver(turn, kind)
    turn.tools = [(tool, TARGET)]

    def one_failure():
        turn.unavailable = AnswersAfterOneFailure({DECIDES[kind]})

    if kind == "request":
        # An ordinary review rereads the PR itself; its author is already known.
        read = turn.http
        failures = iter([(503, None)])

        def one_failure():
            monkeypatch.setattr(forge._client_for_repository(REPO), "_request", failing_request)

        def failing_request(method, endpoint, **kwargs):
            status, payload = next(failures, None) or read(endpoint.lstrip("/"), "offline-provider-token")
            if status >= 400:
                raise forge._GitHubRequestError("fixture", retryable=True, status_code=status)
            return payload

    turn.before_tools = one_failure
    await turn.run(event)
    [result] = turn.results
    assert result.status == "success", result.content
    [outcome] = turn.events("turn_completed", "turn_failed")
    assert outcome["attempt_disposition"] == "charge" and "github_unreachable" not in outcome
    assert not turn.events(NOTICE)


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
        assert repository.checkout_scoped_pr(
            REPO, 372, SimpleNamespace(context=context, pre_turn_checkout=True),
        ) == {"status": "attestation_refused", "reason": "github_unreachable"}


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
        monkeypatch.setattr(forge, "pr_trust_verdict", lambda *_: True)
        answers = iter([(503, None)] * failures)
        monkeypatch.setattr(pollers, "_github_api_attestation", lambda endpoint, token: (
            next(answers, None) or turn.http(endpoint, token)
        ))
    turn.calls.clear()
    client = forge._client_for_repository(REPO)
    assert forge._pinned_review_result_refusal(context, scope, client) == refusal
    if reads:
        assert failures - len(list(answers)) + turn.calls.count(f"repos/{REPO}/pulls/372") == reads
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


def _binding(**fields):
    return SimpleNamespace(**{"delivery_transport": None, "discovery_complete": False} | fields)


@pytest.mark.parametrize("scope,items,before,after", [
    (None, [{"event_type": "pr_review_requested"}], True, False),
    (None, [{"event_type": "pr_synchronize"}], True, False),
    (None, [{"event_type": "pr_checks_completed"}], False, False),
    (None, [{"event_type": "pr_ci_starved_retry"}], False, False),
    ((_binding(),), [{}], True, False),
    ((_binding(discovery_complete=True),), [{}], False, False),
    ((_binding(delivery_transport="queue", discovery_complete=True),), [{}], True, True),
])
def test_operator_is_told_only_when_no_queue_brings_the_delivery_back(scope, items, before, after):
    event = SimpleNamespace(repo_pr_action_scope=scope, extra={"items": items})
    assert pollers.github_delivery_returns(event, started=False) is before
    assert pollers.github_delivery_returns(event, started=True) is after
