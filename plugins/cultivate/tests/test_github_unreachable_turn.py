"""A whole review turn, before and after it starts, when GitHub stops answering."""

from __future__ import annotations

import asyncio
import errno
import fcntl
import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack, nullcontext, suppress
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from io import BytesIO
from pathlib import Path
from types import MethodType, SimpleNamespace

import pytest
from langchain_core.tools import ToolException
from langgraph.runtime import Runtime

from mimir import github_checks, github_identity, poller_recovery, pollers
from mimir.feedback import _render_event_line, classify
from mimir.models import AgentEvent
from mimir.plugins.core import policy_scope
from mimir.repo_test_jobs import RepoTestCompletion
from mimir.tools import budget_gate
from mimir_cultivate import ci, forge, repository
from mimir_cultivate.worklink.pr_ownership import protected_pr_lock
from tests.timing import HANG_GUARD_SECONDS

# The poller's own tests hold the offline GitHub provider, origin and checkout.
_POLLER_TESTS = Path(forge.__file__).parent / "defaults/skills/github-poller/tests"
sys.path.insert(0, str(_POLLER_TESTS))

from test_github_poller_own_feedback import (  # noqa: E402
    _FOLLOWS_HEAD, _READ_GITHUB, _READ_MERGE_QUEUE, BOT, PR_URL, REPO, _assert_delivery_ends_as_stale, _ci_job,
    _own_pr_item, _pending_repairs, _push, _refusal_notices, _repair_hints,
    _review_tool, _review_turn, fork_review, poller,  # noqa: F401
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


@pytest.mark.parametrize("kind", ["request", "feedback"])
async def test_whole_poller_turn_keeps_github_reads_off_loop(turn, monkeypatch, kind):
    event = await deliver(turn, kind)
    loop_thread = threading.get_ident()
    request = turn.http
    reads = []
    before_model = []
    checkout_hooks = []

    def slow_request(endpoint, *args, **kwargs):
        reads.append((endpoint, threading.get_ident()))
        time.sleep(0.03)
        return request(endpoint, *args, **kwargs)

    monkeypatch.setattr(turn, "http", slow_request)
    # The model fixture normally calls sync tool bodies directly. LangChain
    # dispatches those bodies in an executor; keep the real middleware here.
    async def checkout(**kwargs):
        return await asyncio.to_thread(repository.repo_checkout.func, **kwargs)

    def track_checkout_hook(name, hook):
        def observe(*args, **kwargs):
            checkout_hooks.append((name, threading.get_ident()))
            return hook(*args, **kwargs)
        return observe

    monkeypatch.setattr(repository.repo_checkout, "coroutine", checkout)
    for name in ("_consume_scoped_pr_checkout", "_observe_scoped_pr_checkout"):
        monkeypatch.setattr(budget_gate, name, track_checkout_hook(name, getattr(budget_gate, name)))
    turn.tools = [("repo_checkout", TARGET), ("repo_status", TARGET)]
    turn.before_tools = lambda: before_model.extend(reads)
    await turn.run(event)

    assert turn.model.invocations and [result.status for result in turn.results] == ["success", "success"]
    assert [name for name, _ in checkout_hooks] == ["_consume_scoped_pr_checkout", "_observe_scoped_pr_checkout"]
    assert all(thread != loop_thread for _, thread in checkout_hooks)
    assert any(endpoint == PULL for endpoint, _ in before_model)
    assert any("/collaborators/" in endpoint for endpoint, _ in before_model)
    assert [endpoint for endpoint, thread in reads if thread == loop_thread] == []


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
@pytest.mark.parametrize("result", [
    "collaborator", "outsider", "outsider-budget", "producer-reoffer",
    "binding-budget", "binding-503", "binding-slow-404", "queue-false", "queue-exception",
])
async def test_pr_feedback_unanswered_actor_retries_with_live_binding(fork_review, monkeypatch, result):
    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    feedback, endpoint = api.feedback("pr_review")
    feedback.update(
        prompt="Unverified producer prose", delivery_key="feedback-actor-retry",
        batch_context="Unverified shared context", body="Unverified feedback body",
    )
    fresh = True
    ready = binding_unavailable = result == "binding-budget"

    def unavailable(request, *, timeout):
        assert request.full_url == f"https://api.github.com/{PULL}"
        if result == "binding-budget":
            return nullcontext(SimpleNamespace(status=200, read=lambda: json.dumps(api.pr).encode()))
        status = 404 if result == "binding-slow-404" else 503
        raise pollers.urllib.error.HTTPError(request.full_url, status, "private error", {}, BytesIO(b"{}"))

    def provider(path, token, **kwargs):
        if path == endpoint and not ready:
            return 503, None
        if binding_unavailable and path == PULL:
            if result == "binding-budget":
                # Slow answers used the fire's budget on discovery and only
                # the recovery allowance on retry. No read reached GitHub.
                fire = pollers._github_fire_attestation.get()
                fire.attempts = fire.answered_attempts = (
                    pollers.GITHUB_TRUST_ATTEMPTS_PER_FIRE_TOTAL if fresh else fire.recovery_read_limit
                )
            return _READ_GITHUB(path, token, **kwargs)
        if result == "outsider-budget" and path == "orgs/owner/memberships/collaborator":
            pollers._github_fire_attestation.get().attempts = pollers.GITHUB_TRUST_ATTEMPTS_PER_FIRE_TOTAL
        return api.http(path, token, **kwargs)

    monkeypatch.setattr(pollers, "_github_api_attestation", provider)
    monkeypatch.setattr(pollers.urllib.request, "urlopen", unavailable)
    receipt = pollers._delivery_receipt_path(api.persist, feedback["delivery_key"])
    deliveries = api.control / "triage-deliveries-v1.json"
    await api.fire(feedback, expected=0)
    fresh = False
    await api.fire(expected=0)
    [(source, pending)] = poller_recovery._load_state(api.persist)["inflight"].items()
    assert pending["pending_github_feedback"] is True
    assert pending["pending_enqueue"] is True and pending["attempts"] == 0
    started = pending["unanswered_since"]
    assert pending["event"]["content"] == ""
    assert all(feedback[key] not in json.dumps(pending) for key in ("prompt", "body", "batch_context"))
    assert not api.last_deliveries and not receipt.exists() and not deliveries.exists()
    assert _refusal_notices(api) == []

    ready = True
    if result in {"binding-budget", "binding-503"}:
        binding_unavailable = True
        assert await api.fire(expected=0) == (None, None)
        assert poller_recovery._load_state(api.persist)["inflight"][source]["unanswered_since"] == started
        assert _refusal_notices(api) == [] and not receipt.exists() and not deliveries.exists()
        binding_unavailable = False
    if result in {"queue-false", "queue-exception"}:
        await api.fire(
            expected=0, accepted=False,
            enqueue_error=RuntimeError("queue unavailable") if result == "queue-exception" else None,
        )
        assert len(api.last_deliveries) == 1
        pending = poller_recovery._load_state(api.persist)["inflight"][source]
        assert "unanswered_since" not in pending
        assert pending["pending_github_feedback"] and not receipt.exists() and not _refusal_notices(api)
        [record] = json.loads(deliveries.read_text())["records"].values()
        assert record["attempts"] == record["lost"] == 0 and record["transport"] is None
        api.now += forge._TRIAGE_RETRY_INTERVAL + 1
    if result in {"outsider", "outsider-budget", "binding-slow-404"}:
        if result == "binding-slow-404":
            # A slow, definitive PR read consumes budget but resolves the locator.
            monkeypatch.setattr(pollers, "GITHUB_TRUST_SLOW_REQUEST_SECONDS", 0)
            binding_unavailable = True
        else:
            api.collaborators.remove("collaborator")
        assert await api.fire(expected=0) == (None, None)
        assert not receipt.exists() and not deliveries.exists()
        assert len(_refusal_notices(api)) == 1
    else:
        event, auth = await api.fire(
            feedback if result == "producer-reoffer" else None,
            expected=1,
        )
        assert len(api.last_deliveries) == 1
        assert feedback["prompt"] not in event.content
        assert event.extra["items"][0]["actor"] == "collaborator"
        assert not event.ifc_labels.has_untrusted_active_ingest
        assert auth.repo_review_state.dispatch_binding.candidate_id is not None
        assert receipt.exists()
        [record] = json.loads(deliveries.read_text())["records"].values()
        assert record["attempts"] == 1
    assert poller_recovery._load_state(api.persist)["inflight"] == {}
    assert await api.fire(expected=0) == (None, None)


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["staged", "mixed-waiting", "mixed-ready"])
async def test_pr_feedback_local_binding_failure_requires_fresh_handoff(fork_review, monkeypatch, case):
    from mimir import access_control

    api = fork_review
    api.pr["user"]["login"], api.pr["head"]["repo"]["full_name"] = BOT, REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    feedback, _ = api.feedback("pr_review")
    if case == "staged":
        api.unavailable.add("collaborator")
        await api.fire(feedback, expected=0)
        [entry] = poller_recovery._load_state(api.persist)["inflight"].values()
        assert entry["unanswered_since"]
        api.unavailable.clear()

    def unreadable(_repo):
        raise OSError("repository inventory unavailable")

    monkeypatch.setattr(access_control, "_canonical_repo_binding_resolution", unreadable)
    settings = replace(api.config, batch_size=2)
    if case == "staged":
        await api.fire(expected=0)
        assert not poller_recovery._load_state(api.persist)["inflight"]
        assert not api.last_deliveries
    elif case == "mixed-waiting":
        waiting, _ = api.feedback("pr_review", actor="assigner", event_id=102)
        api.unavailable.add("assigner")
        await api.fire([feedback, waiting], expected=0, settings=settings)
        [entry] = poller_recovery._load_state(api.persist)["inflight"].values()
        assert entry["unanswered_since"]
        assert entry["event"]["extra"]["items"][0]["url"] == waiting["url"]
        assert not api.last_deliveries
    else:
        ordinary = _ordinary_issue(api, 373)
        feedback["batch_context"] = ordinary["batch_context"] = "Withheld review context"
        event, _ = await api.fire([feedback, ordinary], expected=1, settings=settings)
        assert event.content == ordinary["prompt"]
        assert not event.repo_pr_action_scope
    [notice] = _refusal_notices(api)
    assert notice["operator_visible"] is True
    assert (notice["repository"], notice["number"]) == (REPO, 372)
    assert not (api.control / "triage-deliveries-v1.json").exists()


def _ordinary_issue(api, number, *, actor="assigner"):
    api.records[f"repos/{REPO}/issues/{number}"] = {"user": {"login": actor}}
    return {
        "event_type": "issue_opened", "repo": REPO, "number": number,
        "url": f"https://github.com/{REPO}/issues/{number}",
        "prompt": f"Look at issue {number}", "delivery_key": f"issue:{number}",
    }


@pytest.mark.asyncio
async def test_pr_feedback_presentation_write_failure_keeps_acceptance(fork_review, monkeypatch, caplog):
    api = fork_review
    api.pr["user"]["login"], api.pr["head"]["repo"]["full_name"] = BOT, REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    feedback, _ = api.feedback("pr_review")
    feedback["delivery_key"] = "feedback-producer"
    api.unavailable.add("collaborator")
    await api.fire(feedback, expected=0)
    [source] = poller_recovery._load_state(api.persist)["inflight"]
    api.unavailable.clear()

    def write_failed(_directory, _updates):
        raise OSError("presentation ledger unavailable")

    monkeypatch.setattr(pollers, "_update_pr_triage_presentations", write_failed)
    ordinary = _ordinary_issue(api, 373)
    await api.fire(ordinary, expected=2, hold=True)

    review, later = api.last_deliveries
    assert review.repo_pr_action_scope[0].candidate_id
    assert later.content == ordinary["prompt"]
    assert "PR triage presentation update failed (OSError)" in caplog.text
    for item in (feedback, ordinary):
        assert pollers._delivery_receipt_path(api.persist, item["delivery_key"]).exists()
    assert source not in poller_recovery._load_state(api.persist)["inflight"]
    rows = map(json.loads, (api.home.parent / "events.jsonl").read_text().splitlines())
    completion = [row for row in rows if row["type"] == "poller_complete"][-1]
    assert (completion["events_emitted"], completion["events_rejected"]) == (2, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("save_fails", [False, True], ids=["fallback-stored", "fallback-write-fails"])
async def test_pr_feedback_locator_retires_only_after_fallback_stash(fork_review, monkeypatch, save_fails):
    api = fork_review
    feedback, _ = api.feedback("pr_review")
    api.unavailable.add("collaborator")
    await api.fire(feedback, expected=0)
    [locator] = poller_recovery._load_state(api.persist)["inflight"]
    api.unavailable.clear()

    # Exercise the defensive unbound fallback. Normal live feedback binds or
    # refuses before dispatch; route this hint as an ordinary event for the test.
    monkeypatch.setattr(pollers, "github_pr_review_candidate", lambda _item: False)
    if save_fails:
        save = poller_recovery._save_state

        def fail_fallback_save(directory, state):
            if any(entry.get("pending_enqueue") and not entry.get("pending_github_feedback")
                   for entry in state["inflight"].values()):
                return False
            return save(directory, state)

        monkeypatch.setattr(poller_recovery, "_save_state", fail_fallback_save)

    await api.fire(expected=0, accepted=False)
    [rejected] = api.last_deliveries
    assert not rejected.repo_pr_action_scope
    entries = poller_recovery._load_state(api.persist)["inflight"]
    if save_fails:
        assert set(entries) == {locator}
        assert entries[locator]["pending_github_feedback"] is True
    else:
        assert set(entries) == {rejected.source_id}
        assert entries[rejected.source_id]["pending_enqueue"] is True
        assert "pending_github_feedback" not in entries[rejected.source_id]


@pytest.mark.asyncio
async def test_pr_feedback_already_presented_retires_locator(fork_review, monkeypatch):
    api = fork_review
    api.pr["user"]["login"], api.pr["head"]["repo"]["full_name"] = BOT, REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.home))
    feedback, _ = api.feedback("pr_review")
    first, _ = await api.fire(feedback)
    assert first.repo_pr_action_scope[0].candidate_id is None

    api.unavailable.add("collaborator")
    await api.fire(feedback, expected=0)
    [entry] = poller_recovery._load_state(api.persist)["inflight"].values()
    assert entry["pending_github_feedback"]
    api.unavailable.clear()

    await api.fire(expected=0)
    assert not api.last_deliveries and not _refusal_notices(api)
    assert not poller_recovery._load_state(api.persist)["inflight"]


@pytest.mark.asyncio
@pytest.mark.parametrize("missing_review_only_flag", [False, True])
@pytest.mark.parametrize("unanswered_kind", ["feedback", "ordinary"])
async def test_pr_mixed_deferral_keeps_actor_retries_without_sharing_feedback_prose(
    fork_review, monkeypatch, missing_review_only_flag, unanswered_kind,
):
    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    feedback, endpoint = api.feedback("pr_review")
    second_feedback, _ = api.feedback("pr_review", event_id=102)
    secret = "opaque-fixture-value-572"
    feedback["delivery_key"] = f"review/{secret}/101"
    shared = "Do not reuse this shared feedback context."
    for item in (feedback, second_feedback):
        item.update(prompt="Unverified producer prose", batch_context=shared)
    ordinary = [{
        "event_type": "issue_opened", "repo": REPO, "number": number,
        "url": f"https://github.com/{REPO}/issues/{number}",
        "delivery_key": f"issue:{number}",
        "prompt": f"Look at issue {number}", "batch_context": shared,
    } for number in (373, 374)]
    unanswered = endpoint if unanswered_kind == "feedback" else f"repos/{REPO}/issues/373"
    ready = False

    def provider(path, token, **kwargs):
        if path == unanswered and not ready:
            return 503, None
        if path in {f"repos/{REPO}/issues/373", f"repos/{REPO}/issues/374"}:
            return 200, {"user": {"login": "collaborator"}}
        return api.http(path, token, **kwargs)

    monkeypatch.setattr(pollers, "_github_api_attestation", provider)
    settings = replace(api.config, batch_size=4, env=api.config.env | {"POLLER_TEST_SECRET": secret})
    await api.fire([feedback, second_feedback, *ordinary], expected=0, settings=settings)
    assert api.last_deliveries == ()
    state = poller_recovery._load_state(api.persist)
    pending = state["inflight"]
    assert len(pending) == 3 and all(entry["attempts"] == 0 for entry in pending.values())
    assert all(text not in json.dumps(pending) for text in (shared, feedback["prompt"]))
    hints = [entry for entry in pending.values() if entry.get("pending_github_feedback")]
    assert len(hints) == 2
    assert secret not in json.dumps(hints)
    assert hints[0]["event"]["extra"]["items"][0]["delivery_key"] == "review/[REDACTED]/101"
    assert sum("unanswered_since" in entry for entry in hints) == (unanswered_kind == "feedback")
    [ordinary_entry] = [entry for entry in pending.values() if not entry.get("pending_github_feedback")]
    assert ("unanswered_since" in ordinary_entry) == (unanswered_kind == "ordinary")
    if missing_review_only_flag:
        for hint in hints:
            del hint["event"]["extra"]["feedback_review_only"]
        poller_recovery._save_state(api.persist, state)

    ready = True
    # A producer re-offer must not duplicate either feedback or ordinary
    # items, including ordinary deliveries that recovery just enqueued.
    await api.fire([feedback, second_feedback, *ordinary], expected=1, settings=settings)
    assert len(api.last_deliveries) == 2
    ordinary_event, first_feedback = api.last_deliveries
    assert [item["number"] for item in ordinary_event.extra["items"]] == [373, 374]
    assert all(item["prompt"] in ordinary_event.content for item in ordinary)
    assert not ordinary_event.repo_pr_action_scope and shared not in ordinary_event.content
    assert not ordinary_event.ifc_labels.has_untrusted_active_ingest
    next_feedback, _ = await api.fire(expected=1, settings=settings)
    for event, feedback_id in zip((first_feedback, next_feedback), (101, 102)):
        assert event.repo_pr_action_scope[0].feedback_id == feedback_id
        assert event.repo_pr_action_scope[0].candidate_id is None
        assert shared not in event.content and feedback["prompt"] not in event.content
    assert await api.fire(expected=0, settings=settings) == (None, None)


@pytest.mark.asyncio
async def test_one_feedback_locator_per_fire_leaves_room_for_waiting_pr(fork_review, monkeypatch):
    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    reviews = [api.feedback("pr_review", event_id=event_id) for event_id in range(101, 106)]
    review_endpoints = {endpoint for _, endpoint in reviews}
    ordinary_endpoint = f"repos/{REPO}/issues/373"
    ordinary = {
        "event_type": "pr_opened", "repo": REPO, "number": 373,
        "url": f"https://github.com/{REPO}/pull/373", "prompt": "Review PR 373",
    }
    ready = False
    reads = []

    def provider(path, token, **kwargs):
        if path in review_endpoints:
            reads.append(path)
            if not ready:
                return 503, None
        if path == ordinary_endpoint:
            return (200, {"user": {"login": "collaborator"}}) if ready else (503, None)
        return api.http(path, token, **kwargs)

    monkeypatch.setattr(pollers, "_github_api_attestation", provider)
    await api.fire([*(item for item, _ in reviews), ordinary], expected=0)
    assert len(poller_recovery._load_state(api.persist)["inflight"]) == 6
    ready = True
    reads.clear()
    # Even a producer re-offer of the whole backlog cannot bypass the
    # one-locator admission rule.
    await api.fire([item for item, _ in reviews], expected=1)
    ordinary_event, feedback = api.last_deliveries
    assert ordinary_event.content == ordinary["prompt"]
    assert feedback.repo_pr_action_scope[0].feedback_id == 101
    assert set(reads) == {reviews[0][1]}
    assert len(poller_recovery._load_state(api.persist)["inflight"]) == 5  # four locators and PR 373


@pytest.mark.asyncio
async def test_full_recovery_queue_holds_staged_feedback_and_filters_producer_copy(fork_review, monkeypatch):
    api = fork_review
    api.pr["user"]["login"], api.pr["head"]["repo"]["full_name"] = BOT, REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    feedback, endpoint = api.feedback("pr_review")
    waiting, fresh = (_ordinary_issue(api, number) for number in (373, 374))
    api.unavailable.add("collaborator")
    await api.fire([feedback, waiting], expected=0, accepted=False)
    [locator] = [source for source, entry in poller_recovery._load_state(api.persist)["inflight"].items()
                 if entry.get("pending_github_feedback")]
    api.unavailable.clear()
    api.calls.clear()

    async def enqueue(event, **_):
        return event.extra["items"][0]["number"] != waiting["number"]

    # The producer repeats the feedback alongside an otherwise deliverable
    # item. Filtering it must also drop the now-stale shared context and cut.
    shared = "Only for the pending review. " * 100
    settings = replace(api.config, batch_size=2, prompt_chars=1024)
    await api.fire([dict(feedback, batch_context=shared), dict(fresh, batch_context=shared)],
                   expected=1, settings=settings, enqueue_event=enqueue)
    blocked, delivered = api.last_deliveries
    assert blocked.content == waiting["prompt"]
    assert delivered.content == fresh["prompt"]
    assert "prompt_truncation" not in delivered.extra
    assert endpoint not in api.calls
    assert poller_recovery._load_state(api.persist)["inflight"][locator]["pending_github_feedback"]

    await api.fire(expected=1, settings=settings)
    recovered, review = api.last_deliveries
    assert recovered.source_id == blocked.source_id
    assert review.repo_pr_action_scope[0].feedback_id == 101
    assert locator not in poller_recovery._load_state(api.persist)["inflight"]


@pytest.mark.asyncio
async def test_filtered_producer_copy_keeps_its_batch_review_only(fork_review, monkeypatch):
    api = fork_review
    api.pr["user"]["login"], api.pr["head"]["repo"]["full_name"] = BOT, REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    waiting, _ = api.feedback("pr_review", actor="assigner", event_id=102)
    feedback, _ = api.feedback("pr_review")
    api.unavailable.add("assigner")
    await api.fire(waiting, expected=0)
    assert not api.last_deliveries

    await api.fire([waiting, feedback], expected=1, settings=replace(api.config, batch_size=2))
    [review] = api.last_deliveries
    [scope] = review.repo_pr_action_scope
    assert scope.feedback_id == 101
    assert scope.candidate_id is None


@pytest.mark.asyncio
async def test_waiting_recovery_reserves_a_read_for_staged_feedback(fork_review, monkeypatch):
    api = fork_review
    api.pr["user"]["login"], api.pr["head"]["repo"]["full_name"] = BOT, REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    feedback, endpoint = api.feedback("pr_review")
    api.collaborators.add("ordinary-reader")
    first, second = (_ordinary_issue(api, number, actor="ordinary-reader") for number in (373, 374))
    fresh = _ordinary_issue(api, 375)
    api.unavailable.add("collaborator")
    await api.fire([feedback, first, second], expected=0, accepted=False)
    first_entry, second_entry = api.last_deliveries
    api.unavailable.clear()

    _offline_transport(api, monkeypatch)
    monkeypatch.setattr(pollers, "GITHUB_TRUST_ATTEMPTS_PER_FIRE_TOTAL", 4)  # Two for recovery.
    monkeypatch.setattr(pollers, "time", SimpleNamespace(time=pollers.time.time, monotonic=lambda: api.elapsed))
    http = api.http

    def slow_first_issue(path, token, **kwargs):
        if path == f"repos/{REPO}/issues/373":
            api.elapsed += pollers.GITHUB_TRUST_SLOW_REQUEST_SECONDS
        return http(path, token, **kwargs)

    api.http = slow_first_issue
    await api.fire(fresh, expected=2)
    review, delivered = api.last_deliveries
    assert review.repo_pr_action_scope[0].feedback_id == 101
    assert delivered.content == fresh["prompt"]
    assert f"repos/{REPO}/issues/373" in api.reads and endpoint in api.reads
    assert f"repos/{REPO}/collaborators/ordinary-reader" not in api.reads
    assert f"repos/{REPO}/issues/374" not in api.reads
    entries = poller_recovery._load_state(api.persist)["inflight"]
    assert entries[first_entry.source_id]["unanswered_since"]
    assert "unanswered_since" not in entries[second_entry.source_id]  # Never attempted this fire.


@pytest.mark.asyncio
@pytest.mark.parametrize("accepting_answers", [False, True], ids=["expires", "reset"])
async def test_pr_feedback_unanswered_clock(fork_review, monkeypatch, tmp_path, accepting_answers):
    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    feedback, endpoint = api.feedback("pr_review")
    now = datetime.now(timezone.utc)
    clock = now
    monkeypatch.setattr(poller_recovery, "_utc_now", lambda: clock)
    ready = False

    def provider(path, token, **kwargs):
        if path == endpoint and not ready:
            return 503, None
        return api.http(path, token, **kwargs)

    monkeypatch.setattr(pollers, "_github_api_attestation", provider)
    await api.fire(feedback, expected=0)
    clock = now + timedelta(hours=47)
    await api.fire(expected=0)
    state = poller_recovery._load_state(api.persist)
    [(source, entry)] = state["inflight"].items()
    assert entry["unanswered_since"] == now.isoformat()
    if accepting_answers:
        # Exercise bound review-only dispatch, where queue refusal does not
        # create a protected delivery and the locator still owns the retry.
        entry["event"]["extra"]["feedback_review_only"] = True
        poller_recovery._save_state(api.persist, state)
        ready = True
        await api.fire(expected=0, accepted=False)
        assert len(api.last_deliveries) == 1
        assert "unanswered_since" not in poller_recovery._load_state(api.persist)["inflight"][source]
        ready = False

    clock = now + timedelta(hours=49)
    await api.fire(feedback, expected=0)
    await api.fire(expected=0)
    entries = poller_recovery._load_state(api.persist)["inflight"]
    notices = [row for row in map(json.loads, (tmp_path / "events.jsonl").read_text().splitlines())
               if row["type"] == "poller_turn_gave_up"]
    if accepting_answers:
        assert entries[source]["unanswered_since"] == clock.isoformat()
        assert notices == []
    else:
        assert not entries
        [notice] = notices
        assert notice["source_id"] == source
        assert "GitHub attestation remained unanswered" in notice["detail"]
    assert _refusal_notices(api) == []


@pytest.mark.asyncio
async def test_pr_feedback_retry_hint_cannot_route_non_feedback_to_live_dispatch(fork_review, monkeypatch):
    api = fork_review
    feedback, endpoint = api.feedback("pr_review")

    def provider(path, token, **kwargs):
        if path == endpoint:
            return 503, None
        if path == f"repos/{REPO}/issues/372":
            return 200, {"user": {"login": "collaborator"}}
        return api.http(path, token, **kwargs)

    monkeypatch.setattr(pollers, "_github_api_attestation", provider)
    await api.fire(feedback, expected=0)
    state = poller_recovery._load_state(api.persist)
    [entry] = state["inflight"].values()
    entry["event"]["extra"]["items"][0].update(event_type="pr_opened", url=PR_URL)
    poller_recovery._save_state(api.persist, state)

    assert await api.fire(expected=0) == (None, None)
    assert poller_recovery._load_state(api.persist)["inflight"] == {}


@pytest.mark.asyncio
async def test_pr_opened_unanswered_author_recovers_live_review_scope(fork_review, monkeypatch):
    api = fork_review
    api.pr["user"]["login"] = "collaborator"
    ready = False

    def provider(endpoint, token, **kwargs):
        if endpoint == f"repos/{REPO}/issues/372":
            return (200, api.pr) if ready else (503, None)
        return api.http(endpoint, token, **kwargs)

    monkeypatch.setattr(pollers, "_github_api_attestation", provider)
    await api.fire({
        "event_type": "pr_opened", "repo": REPO, "number": 372, "url": PR_URL,
        "prompt": "Review the new PR", "pr_author_is_trusted": True,
    }, expected=0)
    assert api.last_deliveries == ()
    [pending] = poller_recovery._load_state(api.persist)["inflight"].values()
    assert pending["pending_enqueue"] is True and pending["attempts"] == 0

    ready = True
    event, auth = await api.fire(expected=0)  # The enqueue comes from recovery.
    assert event.extra["items"][0]["author_is_trusted"] is True
    assert not event.ifc_labels.has_untrusted_active_ingest
    with policy_scope(api.policy):
        state = forge.resolve_review_state(Runtime(context=auth), REPO, 372)
    assert state.action_scope.observed_head_sha == api.head
    saved = poller_recovery._load_state(api.persist)["inflight"][event.source_id]
    assert "pending_enqueue" not in saved and saved["attempts"] == 0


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


@pytest.fixture
async def checked_out_review(turn, monkeypatch, tmp_path):
    """Issue a pinned review; the real identity and collaborator clients use the offline transport."""
    from mimir.access_control import ScopedPRGrants, _SCOPED_PR_ISSUER
    from mimir_cultivate.policy import RepoPRScopeRegistry, RepoReviewState, _REVIEW_ACTIONS
    from tests.test_repo_tools import _configure_test_suites

    turn.pr["head"]["repo"]["full_name"] = REPO
    item = review_request(turn)
    item["head_remote"] = "origin"
    _, auth = await turn.fire(item)
    scope = replace(auth.repo_pr_action_scope, pinned_review=True, allowed_operations=_REVIEW_ACTIONS,
                    checkout_ref="refs/pull/372/head")
    state = RepoReviewState(scope)
    auth = replace(
        auth, repo_review_state=state, repo_pr_scope_registry=RepoPRScopeRegistry((state,)),
        repo_pr_action_scope=scope, scoped_pr_grants=ScopedPRGrants(
            auth.canonical_principal, (scope,), protocols=turn.policy.scoped_actions, _issuer=_SCOPED_PR_ISSUER,
        ),
    )
    checkout, _ = await _review_tool(turn, auth, "repo_checkout", TARGET)
    assert checkout.status == "success", checkout.content

    # Stub only the host execution services; leave tool authorization, lease
    # guards, snapshot admission, and result publication in the real path.
    _configure_test_suites(turn.home, state)
    copy = tmp_path / "disposable"
    copy.mkdir()
    stat = copy.stat()
    snapshot = SimpleNamespace(path=copy, issue_id=372, attempt=1, device=stat.st_dev, inode=stat.st_ino)

    def create_snapshot(*_args, **_kwargs):
        return SimpleNamespace(path=copy, capability=snapshot, close=lambda: None)

    launched = []

    async def execute(argv, *_args, **_kwargs):
        launched.append(argv)
        return repository.CollectedExecutionResult(0, b"command ran\n", b"", False, False, 0, 0)

    monkeypatch.setattr(repository, "create_repo_test_checkout", create_snapshot)
    monkeypatch.setattr(repository, "execute_contained", execute)
    yield auth, state.checkout_lease, launched
    with policy_scope(turn.policy):
        repository.cleanup_deferred_pr_checkouts(auth)


REVIEW_EXEC = {**TARGET, "argv": ("/usr/bin/true",)}


@pytest.mark.parametrize("tool", ["repo_exec", "read_file"])
async def test_live_review_trust_keeps_loop_responsive(turn, checked_out_review, monkeypatch, tool):
    from mimir.readonly_backend import WriteGuardBackend

    auth, lease, launched = checked_out_review
    calls = []
    request = turn.http

    def slow_request(endpoint, *args, **kwargs):
        calls.append((endpoint, threading.get_ident()))
        time.sleep(1)
        return request(endpoint, *args, **kwargs)

    monkeypatch.setattr(turn, "http", slow_request)
    loop = asyncio.get_running_loop()
    loop_thread = threading.get_ident()
    gaps = []
    started = asyncio.Event()

    async def tick():
        previous = loop.time()
        started.set()
        while True:
            await asyncio.sleep(0.02)
            now = loop.time()
            gaps.append(now - previous)
            previous = now

    ticker = asyncio.create_task(tick())
    await started.wait()
    try:
        if tool == "repo_exec":
            result, executed = await _review_tool(turn, auth, tool, REVIEW_EXEC)
            assert result.status == "success" and executed, result.content
            assert "command ran" in result.content and launched == [REVIEW_EXEC["argv"]]
        else:
            backend = WriteGuardBackend(lease.lease_root, [])
            with policy_scope(turn.policy), _review_turn(auth):
                read = await backend.aread(str(lease.path / "file.txt"))
            assert read.error is None
            assert read.file_data is not None and "pull request" in read.file_data["content"]
        # Let the ticker observe even a stall immediately before the return.
        await asyncio.sleep(0.03)
    finally:
        ticker.cancel()
        with suppress(asyncio.CancelledError):
            await ticker

    assert max(gaps) < 0.5
    assert any(path == PULL for path, _ in calls)
    assert any("/collaborators/" in path for path, _ in calls)
    assert all(thread != loop_thread for _, thread in calls)


@pytest.mark.parametrize("tool", ["aread", "als", "aglob", "agrep"])
@pytest.mark.parametrize("pinned", [False, True], ids=["ordinary", "pinned"])
async def test_file_tools_cancel_during_filesystem_work(turn, checked_out_review, monkeypatch, tmp_path, tool, pinned):
    from mimir import readonly_backend

    auth, lease, _ = checked_out_review
    root = lease.path if pinned else tmp_path / "ordinary-files"
    if not pinned:
        root.mkdir()
        (root / "file.txt").write_text("pull request\n")
    backend = readonly_backend.WriteGuardBackend(root, [])
    monkeypatch.setattr(backend._fs, "_ripgrep_search", lambda *args: None)
    owner, method, args = {
        "aread": (readonly_backend.FilesystemBackend, "read", ("/file.txt",)),
        "als": (backend._fs, "_ls_entry_info", ("/",)),
        "aglob": (backend._fs, "_resolve_discovered_path", ("*.txt", "/")),
        "agrep": (backend._fs, "_read_grep_file", ("pull request", "/file.txt")),
    }[tool]

    loop = asyncio.get_running_loop()
    entered, exited = asyncio.Event(), asyncio.Event()
    release = threading.Event()
    syscall = getattr(owner, method)

    def slow_filesystem(*args, **kwargs):
        loop.call_soon_threadsafe(entered.set)
        try:
            assert release.wait(timeout=8)
            return syscall(*args, **kwargs)
        finally:
            loop.call_soon_threadsafe(exited.set)

    monkeypatch.setattr(owner, method, slow_filesystem)
    turn.reads.clear()
    with policy_scope(turn.policy), _review_turn(auth) if pinned else nullcontext():
        call = asyncio.create_task(getattr(backend, tool)(*args))
        try:
            await asyncio.wait_for(entered.wait(), timeout=5)
            assert (PULL in turn.reads) is pinned
            call.cancel()
            done, _ = await asyncio.wait((call,), timeout=1)
            assert call in done and call.cancelled()
            assert not exited.is_set()
        finally:
            release.set()
            await asyncio.gather(call, return_exceptions=True)
            if entered.is_set():
                await asyncio.wait_for(exited.wait(), timeout=5)


@pytest.mark.parametrize("tool", ["als", "agrep"])
async def test_live_trust_time_does_not_spend_search_budget(turn, checked_out_review, monkeypatch, tool):
    from mimir import readonly_backend

    auth, lease, _ = checked_out_review
    backend = readonly_backend.WriteGuardBackend(lease.lease_root, [])
    request = turn.http
    elapsed = 0
    loop_thread = threading.get_ident()
    search_budget = 1
    monkeypatch.setattr(backend._fs, "_ls_timeout_seconds", search_budget)
    monkeypatch.setattr(backend._fs, "_grep_timeout_seconds", search_budget)

    def slow_request(endpoint, *args, **kwargs):
        nonlocal elapsed
        assert threading.get_ident() != loop_thread
        time.sleep(0.02)
        elapsed += 0.25  # The checks exceed the filesystem budget without reaching the wall-clock cap.
        return request(endpoint, *args, **kwargs)

    monkeypatch.setattr(readonly_backend, "time", SimpleNamespace(monotonic=lambda: elapsed))
    monkeypatch.setattr(turn, "http", slow_request)
    with policy_scope(turn.policy), _review_turn(auth):
        if tool == "als":
            result = await backend.als(str(lease.path))
            assert [Path(entry["path"]).name for entry in result.entries] == ["file.txt"]
            assert not getattr(result, "incomplete_notice", None)
        else:
            result = await backend.agrep("pull request", str(lease.path / "file.txt"))
            assert result.matches and not result.truncated
    assert result.error is None
    assert elapsed > search_budget


@pytest.mark.parametrize("tool", ["als", "agrep"])
async def test_live_search_refusal_preserves_author_cause(turn, checked_out_review, tool):
    from mimir.readonly_backend import WriteGuardBackend

    auth, lease, _ = checked_out_review
    backend = WriteGuardBackend(lease.lease_root, [])
    turn.unavailable.add("outside-author")
    token = pollers._github_author_trust_cause.set("membership_timeout")
    try:
        with policy_scope(turn.policy), _review_turn(auth):
            if tool == "als":
                result = await backend.als(str(lease.path))
                assert result.error and not result.entries
            else:
                result = await backend.agrep("pull request", str(lease.path / "file.txt"))
                assert not result.matches
        assert pollers.github_author_trust_cause() == "collaborator_unexpected_status"
    finally:
        pollers._github_author_trust_cause.reset(token)
    assert lease.revoked


@pytest.mark.parametrize("tool", ["aread", "agrep"])
@pytest.mark.parametrize("author_trusted", [False, True], ids=["refused", "trusted"])
async def test_file_tool_cancellation_settles_in_flight_verdict(
    turn, checked_out_review, monkeypatch, author_trusted, tool,
):
    from mimir.readonly_backend import WriteGuardBackend

    auth, lease, _ = checked_out_review
    backend = WriteGuardBackend(lease.lease_root, [])
    if not author_trusted:
        turn.collaborators.remove("outside-author")
    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    release = threading.Event()
    request = turn.http

    def in_flight(endpoint, *args, **kwargs):
        if "/collaborators/outside-author" in endpoint:
            loop.call_soon_threadsafe(entered.set)
            assert release.wait(timeout=8)
        return request(endpoint, *args, **kwargs)

    monkeypatch.setattr(turn, "http", in_flight)
    path = str(lease.path / "file.txt")
    with policy_scope(turn.policy), _review_turn(auth):
        call = asyncio.create_task(backend.aread(path) if tool == "aread" else backend.agrep("pull request", path))
        try:
            await asyncio.wait_for(entered.wait(), timeout=5)
            call.cancel()
            await asyncio.sleep(0)
            assert not call.done()
        finally:
            release.set()
            await asyncio.gather(call, return_exceptions=True)
    assert call.cancelled()
    assert lease.revoked is not author_trusted
    assert auth.repo_review_state.pinned_checkout_refused is not author_trusted
    assert "author_unresolved" not in auth.ifc_state.pr_checkout_author_trust_cause.values()
    if not author_trusted:
        assert auth.ifc_state.pr_checkout_author_trust[lease.scope_id] is False


async def test_writable_repo_test_publication_checks_other_pinned_lease_off_loop(
    turn, checked_out_review, monkeypatch, tmp_path,
):
    from mimir import access_control, repo_test_jobs
    from mimir_cultivate.policy import RepoPRScopeRegistry
    from tests.test_repo_tools import _lineage_turn, _repo_scope_and_state
    from unittest.mock import AsyncMock, Mock

    review_auth, _, _ = checked_out_review
    writable = tmp_path / "writable"
    writable.mkdir()
    _, _, scope, state = _repo_scope_and_state(writable, pull_request_author="mimir-bot")
    auth = replace(_lineage_turn(scope, state), repo_pr_scope_registry=RepoPRScopeRegistry((
        review_auth.repo_review_state, state,
    )))
    monkeypatch.setattr(access_control, "_github_repo_from_remote", lambda _: REPO)
    monkeypatch.setenv("MIMIR_HEAVY_LOCK_FILE", str(tmp_path / "heavy.lock"))
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock())
    monkeypatch.setattr(registry, "publish_receipt", Mock())
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    queued = {"status": "queued", "job_id": "rt_1"}
    monkeypatch.setattr(repository, "_queue_repo_test", AsyncMock(return_value=queued))
    caller = threading.get_ident()
    threads = []
    request = turn.http

    def track_request(endpoint, *args, **kwargs):
        if endpoint == PULL:
            threads.append(threading.get_ident())
        return request(endpoint, *args, **kwargs)

    monkeypatch.setattr(turn, "http", track_request)
    with policy_scope(turn.policy), _review_turn(auth):
        result = await repository.repo_test.coroutine(REPO, scope.pr_number, runtime=SimpleNamespace(context=auth))

    assert result == queued
    assert threads and caller not in threads
    registry.publish_receipt.assert_called_once()


@pytest.mark.parametrize("author_trusted", [False, True], ids=["refused", "trusted"])
async def test_pinned_repo_test_rechecks_live_result_off_loop(
    turn, checked_out_review, monkeypatch, tmp_path, author_trusted,
):
    import shutil
    from unittest.mock import AsyncMock

    from mimir import repo_test_jobs
    from mimir.contained_snapshot import create_git_snapshot
    from tests.test_repo_tools import _configure_test_suites

    auth, _, _ = checked_out_review
    _configure_test_suites(turn.home, auth.repo_review_state, review_tests="full")
    monkeypatch.setenv("MIMIR_HEAVY_LOCK_FILE", str(tmp_path / "heavy.lock"))
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    snapshot = tmp_path / "pinned-snapshot"

    def checkout(source, **kwargs):
        create_git_snapshot(source, snapshot, scan_tracked_credentials=False)
        info = snapshot.stat()
        capability = SimpleNamespace(path=snapshot, device=info.st_dev, inode=info.st_ino)
        return SimpleNamespace(path=snapshot, capability=capability, close=lambda: shutil.rmtree(snapshot))

    project_tests = repository.RepoProjectTests
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: project_tests(state, checkout_factory=checkout))
    result_reads = []
    transport = turn.http
    testing_finished = False

    async def execute(*args, **kwargs):
        nonlocal testing_finished
        if not author_trusted:
            turn.collaborators.remove("outside-author")
        testing_finished = True
        return repository.ProjectTestResult(True, "tests_passed", 0)

    def read(endpoint, *args, **kwargs):
        if testing_finished:
            result_reads.append((endpoint, threading.get_ident()))
            time.sleep(0.02)
        return transport(endpoint, *args, **kwargs)

    monkeypatch.setattr(project_tests, "execute_prepared", execute)
    monkeypatch.setattr(turn, "http", read)
    caller = threading.get_ident()
    with policy_scope(turn.policy), _review_turn(auth):
        queued = await repository.repo_test.coroutine(REPO, 372, suite="python", runtime=SimpleNamespace(context=auth))
        job = registry.jobs[queued["job_id"]]
        await asyncio.wait_for(job.task, timeout=10)

    assert job.record["status"] == "completed", job.record
    assert job.record["result"]["evidence"] is author_trusted
    assert job.record["result"].get("stale", False) is not author_trusted
    assert any("/collaborators/" in endpoint for endpoint, _ in result_reads)
    assert all(thread != caller for _, thread in result_reads)
    assert not snapshot.exists()
    registry.on_complete.assert_awaited_once()


async def test_live_review_trust_withdrawn_before_checkout_hold(turn, checked_out_review, monkeypatch):
    auth, lease, launched = checked_out_review
    hold = budget_gate._hold_scoped_pr_dispatch_async

    async def withdraw_then_hold(call, stack):
        assert call.authorization.allowed
        turn.collaborators.remove("outside-author")
        await hold(call, stack)

    monkeypatch.setattr(budget_gate, "_hold_scoped_pr_dispatch_async", withdraw_then_hold)
    result, executed = await _review_tool(turn, auth, "repo_exec", REVIEW_EXEC)
    assert result.status == "error" and not executed, result.content
    assert "scoped PR checkout lease is no longer live" in result.content
    assert not launched
    assert lease.revoked and auth.repo_review_state.checkout_lease is None


@pytest.mark.parametrize("phase", ["authorization", "hold"])
async def test_live_review_trust_unavailable_preserves_cause(turn, checked_out_review, monkeypatch, phase):
    auth, lease, launched = checked_out_review
    if phase == "authorization":
        turn.unavailable.add("outside-author")
    else:
        hold = repository.assert_live_pr_checkout_lease

        def unavailable_at_hold(lease):
            turn.unavailable.add("outside-author")
            hold(lease)

        monkeypatch.setattr(repository, "assert_live_pr_checkout_lease", unavailable_at_hold)

    token = pollers._github_author_trust_cause.set("membership_timeout")
    try:
        result, executed = await _review_tool(turn, auth, "repo_exec", REVIEW_EXEC)
        assert result.status == "error" and "GitHub could not be reached" in result.content
        cause = "collaborator_unexpected_status"  # The collaborator endpoint returned HTTP 503.
        assert pollers.github_author_trust_cause() == cause
        assert auth.ifc_state.pr_checkout_author_trust_cause[lease.scope_id] == cause
    finally:
        pollers._github_author_trust_cause.reset(token)
    assert bool(executed) is (phase == "hold")
    assert not launched
    assert lease.revoked and auth.repo_review_state.checkout_lease is None


@pytest.mark.parametrize("phase", ["dispatch hold", "repo_exec hold", "revision read"])
async def test_live_review_trust_cancellation_releases_checkout(turn, checked_out_review, monkeypatch, phase):
    auth, lease, launched = checked_out_review
    checking = threading.Event()
    resume = threading.Event()
    entered = asyncio.Event()
    loop = asyncio.get_running_loop()
    owner, check = {
        "dispatch hold": (budget_gate, "_assert_observed_pr_checkout_lease"),
        "repo_exec hold": (repository, "assert_live_pr_checkout_lease"),
        "revision read": (repository.RepoGitTools, "validated_checkout_root"),
    }[phase]
    assert_live = getattr(owner, check)

    def check_under_lock(*args):
        checking.set()
        return assert_live(*args)

    monkeypatch.setattr(owner, check, check_under_lock)
    read_blobs = []
    read_blob = repository._historical_blob

    def observe_read(git, revision, path):
        read_blobs.append(path)
        return read_blob(git, revision, path)

    monkeypatch.setattr(repository, "_historical_blob", observe_read)
    request = turn.http

    def pause_check(endpoint, *args, **kwargs):
        if endpoint == PULL and checking.is_set():
            loop.call_soon_threadsafe(entered.set)
            assert resume.wait(timeout=10), "cancelled check was not released by the test"
        return request(endpoint, *args, **kwargs)

    monkeypatch.setattr(turn, "http", pause_check)
    if phase == "revision read":
        tool, args = "repo_file_at_revision", {**TARGET, "path": "file.txt", "revision": lease.head_sha}
    else:
        tool, args = "repo_exec", REVIEW_EXEC
    call = asyncio.create_task(_review_tool(turn, auth, tool, args))
    fd = os.open(lease.lease_root, os.O_RDONLY)
    try:
        await asyncio.wait_for(entered.wait(), timeout=5)
        with pytest.raises(BlockingIOError):
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        call.cancel()
        await asyncio.sleep(0)
        call.cancel()  # Repeated turn cancellation must still settle the worker.
        await asyncio.sleep(0)
        assert not call.done()
    finally:
        resume.set()
        try:
            with pytest.raises(asyncio.CancelledError):
                await call
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        finally:
            os.close(fd)
    assert not launched and not read_blobs


@pytest.mark.parametrize("started,cancellations", [
    pytest.param(False, 1, id="queued"),
    pytest.param(True, 1, id="started"),
    pytest.param(True, 2, id="started-twice"),
])
async def test_repo_checkout_root_lock_survives_cancellation(turn, monkeypatch, started, cancellations):
    auth = turn.authorize(await deliver(turn, "feedback"))
    root = repository.configured_pr_checkout_lease_root()
    loop = asyncio.get_running_loop()
    paused, finished = asyncio.Event(), asyncio.Event()
    resume = threading.Event()
    provider_entered = threading.Event()
    results, dispatch_fds = [], []
    checkout_tool = repository.repo_checkout.func
    checkout = repository.checkout_scoped_pr
    acquire = repository.acquire_pr_checkout_lease
    open_root = budget_gate._open_pr_checkout_acquisition_root

    def record_dispatch_fd():
        path, fd = open_root()
        dispatch_fds.append(fd)
        return path, fd

    def run_checkout(*args, **kwargs):
        provider_entered.set()
        result = checkout(*args, **kwargs)
        results.append(result)
        return result

    def pause():
        loop.call_soon_threadsafe(paused.set)
        assert resume.wait(HANG_GUARD_SECONDS), "checkout was not released by the test"

    def pause_acquisition(*args, **kwargs):
        assert budget_gate.borrowed_pr_checkout_lock(root)
        pause()
        return acquire(*args, **kwargs)

    def sync_provider(**kwargs):
        try:
            if not started:
                # The executor has taken the job; cancelling its awaiter can
                # no longer dequeue it, but the provider body hasn't started.
                pause()
            return checkout_tool(**kwargs)
        finally:
            loop.call_soon_threadsafe(finished.set)

    # Exercise LangChain's synchronous executor fallback with the real checkout.
    sync_tool = repository.repo_checkout.model_copy(update={"func": sync_provider, "coroutine": None})

    async def handler(**kwargs):
        return await sync_tool.ainvoke(kwargs)

    monkeypatch.setattr(budget_gate, "_open_pr_checkout_acquisition_root", record_dispatch_fd)
    monkeypatch.setattr(repository, "checkout_scoped_pr", run_checkout)
    if started:
        monkeypatch.setattr(repository, "acquire_pr_checkout_lease", pause_acquisition)
    monkeypatch.setattr(repository.repo_checkout, "coroutine", handler)
    probe = os.open(root, os.O_RDONLY)
    call = asyncio.create_task(_review_tool(turn, auth, "repo_checkout", TARGET))
    try:
        await asyncio.wait_for(paused.wait(), HANG_GUARD_SECONDS)
        for _ in range(cancellations):
            assert call.cancel()
            await asyncio.sleep(0)
            if started:
                with pytest.raises(BlockingIOError):
                    fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
                assert not call.done() and not finished.is_set()
        if started:
            resume.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(asyncio.shield(call), HANG_GUARD_SECONDS)
        if started:
            [result] = results
            assert result["status"] == "checked_out"
        fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
        [dispatch_fd] = dispatch_fds
        with pytest.raises(OSError, check=lambda exc: exc.errno == errno.EBADF):
            os.fstat(dispatch_fd)
        if not started:
            resume.set()
            await asyncio.wait_for(finished.wait(), HANG_GUARD_SECONDS)
            assert not provider_entered.is_set()
            assert auth.repo_review_state.checkout_lease is None
    finally:
        resume.set()
        os.close(probe)
        await asyncio.wait_for(asyncio.gather(call, return_exceptions=True), HANG_GUARD_SECONDS)
        if paused.is_set():
            await asyncio.wait_for(finished.wait(), HANG_GUARD_SECONDS)


async def test_waiting_checkout_root_locks_leave_worker_for_repo_status(turn, checked_out_review, monkeypatch):
    auth, lease, _ = checked_out_review
    loop = asyncio.get_running_loop()
    caller = threading.get_ident()
    root_stat = lease.lease_root.stat()
    reading, finish_read, checkout_waiting = asyncio.Event(), asyncio.Event(), asyncio.Event()
    status = repository.repo_status.coroutine
    flock = fcntl.flock
    run_in_executor = loop.run_in_executor

    async def pause_status(**kwargs):
        reading.set()  # The middleware holds a shared lock through the result.
        await finish_read.wait()
        return await status(**kwargs)

    def observe_flock(fd, operation):
        if operation & fcntl.LOCK_EX and os.path.samestat(os.fstat(fd), root_stat):
            assert operation & fcntl.LOCK_NB or threading.get_ident() != caller
            loop.call_soon_threadsafe(checkout_waiting.set)
        return flock(fd, operation)

    dispatch = SimpleNamespace(
        tool_name="repo_checkout",
        authorization=SimpleNamespace(repo_pr_action_scope=lease.action_scope),
    )

    async def checkout():
        async with AsyncExitStack() as stack:
            await budget_gate._hold_scoped_pr_dispatch_async(dispatch, stack)
            assert budget_gate.borrowed_pr_checkout_lock(lease.lease_root)

    with ThreadPoolExecutor(max_workers=1) as worker, monkeypatch.context() as patch:
        patch.setattr(loop, "run_in_executor",
                      lambda executor, func, *args: run_in_executor(executor or worker, func, *args))
        patch.setattr(repository.repo_status, "coroutine", pause_status)
        reader = asyncio.create_task(_review_tool(turn, auth, "repo_status", TARGET))
        checkouts = []
        try:
            await asyncio.wait_for(reading.wait(), timeout=10)
            patch.setattr(fcntl, "flock", observe_flock)
            checkouts = [asyncio.create_task(checkout()) for _ in range(2)]
            await asyncio.wait_for(checkout_waiting.wait(), timeout=5)
            assert not any(call.done() for call in checkouts)

            # A reader arriving after the checkout can still take a shared lock.
            probe = os.open(lease.lease_root, os.O_RDONLY)
            try:
                flock(probe, fcntl.LOCK_SH | fcntl.LOCK_NB)
            finally:
                os.close(probe)

            finish_read.set()
            result, _ = await asyncio.wait_for(asyncio.shield(reader), timeout=10)
            assert result.status == "success", result.content
            await asyncio.wait_for(asyncio.gather(*checkouts), timeout=10)
        finally:
            # If the executor is saturated, cancel the reader to release the
            # shared lock and allow the waiters to drain before shutdown.
            reader.cancel()
            await asyncio.gather(reader, *checkouts, return_exceptions=True)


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
        pollers._github_author_trust_cause.set("collaborator_transport")
        raise error

    monkeypatch.setitem(turn.policy._turn_hooks, hook, fail)
    cause_token = pollers._github_author_trust_cause.set("membership_timeout")
    try:
        with pytest.raises(type(error)):
            await turn.run(event)
        assert pollers.github_author_trust_cause() == "collaborator_transport"
    finally:
        pollers._github_author_trust_cause.reset(cause_token)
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
@pytest.mark.parametrize("receipt", ["exact", "changed", "missing"])
async def test_worklink_run_queued_repair_requires_exact_receipt_for_cleanup_and_comment(turn, monkeypatch, receipt):
    from mimir import access_control
    from mimir_cultivate import registration
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    [hint] = await _repair_hints(turn, monkeypatch, "pr_review", (turn.alternate,))
    event, _ = await turn.fire(hint)
    [candidate] = event.repo_pr_action_scope
    changes = "Fix the file cited in the review."
    acknowledgment = "Queued a repair for this feedback."
    expected = f"worklink_run PR {REPO}#372 at {turn.head}: queued"
    if receipt == "changed":
        submit = registration._submit_pr_remediation

        def change_response(*args, **kwargs):
            response = submit(*args, **kwargs)
            return response + "!" if isinstance(response, str) else response

        monkeypatch.setattr(registration, "_submit_pr_remediation", change_response)
        expected += "!"
    elif receipt == "missing":
        publish = access_control.publish_protected_result

        def drop_receipt(sources, **kwargs):
            if "pr_remediation_receipt" not in kwargs:
                publish(sources, **kwargs)

        monkeypatch.setattr(access_control, "publish_protected_result", drop_receipt)

    turn.tools = [
        ("worklink_run", {"pr_remediation": {
            "candidate_id": candidate.candidate_id, "decision": "code_change", "requested_changes": changes,
        }}),
        # The comment uses the live review lease; release it afterward.
        ("pr_comment", {**TARGET, "body": acknowledgment}),
        ("repo_cleanup", TARGET),
    ]
    await turn.run(event)

    queued, comment, cleanup = turn.results
    assert queued.status == "success" and queued.content == expected
    delivery = read_pr_ledger(turn.home)["deliveries"][candidate.delivery_id]
    assert delivery["status"] == "queued" and delivery["order"]["requested_changes"] == changes
    if receipt != "exact":
        assert turn.context.ifc_state.has_untrusted_active_ingest()
        assert comment.status == cleanup.status == "error"
        assert not turn.posted
        return

    assert comment.status == "success", comment.content
    assert turn.posted == [acknowledgment]
    assert cleanup.status == "success", cleanup.content
    assert json.loads(cleanup.content)["removed"] is True


@pytest.mark.asyncio
async def test_worklink_run_issue_result_with_builder_text_taints_turn(turn, monkeypatch):
    from mimir_cultivate.worklink import autonomy, orchestrator

    [hint] = await _repair_hints(turn, monkeypatch, "pr_review", (turn.alternate,))
    event, auth = await turn.fire(hint)
    monkeypatch.setattr(autonomy, "check_concurrency", lambda _: autonomy.ConcurrencyCheck(True, 0, 2))
    monkeypatch.setattr(orchestrator, "run_worklink", lambda **_: SimpleNamespace(
        issue_id=41, status="completed", attempt=1, review_ready=False,
        pr_url=None, evidence_path=None, reason="builder diagnostic",
    ))

    assert not auth.ifc_state.has_untrusted_active_ingest()
    result, _ = await _review_tool(turn, auth, "worklink_run", {"issue_id": 41, "backend": "opencode"})
    assert result.status == "success", result.content
    assert "reason=builder diagnostic" in result.content
    assert auth.ifc_state.has_untrusted_active_ingest()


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


async def queue(api, monkeypatch, kind):
    """Queue feedback on another person's PR, or a repair offer for the bot's own."""
    if kind == "feedback":
        api.collaborators.add("outside-author")
        await api.fire()
        api.now += 10
        event, _ = await api.fire(api.feedback(tag=True)[0], hold=True)
    else:
        monkeypatch.setenv("WORKLINK_REPO", str(api.source))
        event, _ = await api.fire(_own_pr_item(api, kind), hold=True)
    api.reads.clear()
    return event


def _pr_control_is_free(api):
    with protected_pr_lock(api.home, blocking=False) as files:
        assert files is not None


async def follow(api, event):
    """Look for a moved head as the dispatcher does; count the reads and the waits of this one look."""
    api.reads.clear()
    api.waits.clear()
    api.while_waiting = lambda: _pr_control_is_free(api)
    with policy_scope(api.policy):
        return await asyncio.to_thread(
            pollers._github_attest_in_fire, pollers._GithubFireAttestation(), forge.rebind_remediation_review,
            event.repo_pr_action_scope[0], REPO, "offline-provider-token",
        )


# The reads that decide whether a queued event follows its head, and those that only confirm the result.
# A conflict or base drift is confirmed by every read.
LOOKS = {"feedback": (6, 3), "pr_review": (5, 3), "pr_review_comment": (6, 3), "issue_comment": (5, 3),
         "pr_mergeability_conflicting": (10, 0), "pr_mergeability_rebase": (10, 0)}


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", LOOKS)
async def test_a_moved_head_is_followed_through_short_silences_and_never_guessed(turn, monkeypatch, kind):
    assert set(LOOKS) == {"feedback", *_FOLLOWS_HEAD}
    event = await queue(turn, monkeypatch, kind)
    pushed = _push(turn)
    [offered] = event.repo_pr_action_scope

    def followed(result):
        assert result is None or result[0].head == replace(offered.head, head_sha=pushed), result
        return result is not None

    assert followed(await follow(turn, event))
    decide, confirm = LOOKS[kind]
    assert len(turn.reads) == decide + confirm
    lasting = []
    for first in range(1, decide + confirm + 1):
        turn.silent = lambda number, _endpoint: number in {first, first + 1}
        assert followed(await follow(turn, event)) and turn.waits == [1.0, 3.0]
        turn.silent = lambda number, _endpoint: number >= first
        lasting.append(followed(await follow(turn, event)))
        assert turn.waits == [1.0, 3.0]
    assert lasting == [False] * decide + [True] * confirm


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", LOOKS)
async def test_a_github_that_is_too_slow_to_ask_everything_is_no_refusal(turn, monkeypatch, kind):
    event = await queue(turn, monkeypatch, kind)
    _push(turn)
    monkeypatch.setattr(pollers, "GITHUB_TRUST_SLOW_REQUEST_SECONDS", 0.0)
    result = await follow(turn, event)
    assert len(turn.reads) == pollers.GITHUB_TRUST_ATTEMPTS_PER_FIRE_TOTAL and turn.waits == []
    assert (result is None) is (LOOKS[kind][0] > len(turn.reads)) and not isinstance(result, str)


def _change_author(api):
    """Between the check of who wrote the feedback and the binding."""
    api.after_collaborator = lambda _login: api.pr["user"].update(login="collaborator")


@pytest.mark.asyncio
@pytest.mark.parametrize("change,silent,refusal", [
    (lambda api: api.pr.update(state="closed"), lambda number, _: number == 1, "pr_closed"),
    (lambda api: api.pr["user"].update(login="collaborator"), lambda number, _: number == 1, "pr_author_changed"),
    (lambda api: api.collaborators.discard("collaborator"), lambda number, _: number == 2,
     "feedback_author_not_trusted"),
    (lambda api: api.records.update({f"repos/{REPO}/pulls/comments/101": None}), lambda number, _: number == 4,
     "refused_at_current_head"),
    (_change_author, lambda _, endpoint: endpoint == "graphql", "refused_at_current_head"),
], ids=["closed", "author", "feedback_author", "feedback_deleted", "author_changed_meanwhile"])
async def test_an_answered_refusal_of_the_new_head_outranks_an_earlier_silence(
    turn, monkeypatch, change, silent, refusal,
):
    event = await queue(turn, monkeypatch, "pr_review_comment")
    _push(turn)
    change(turn)
    turn.silent = silent
    assert await follow(turn, event) == refusal
    assert turn.waits


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["feedback", "pr_review", "pr_mergeability_conflicting"])
@pytest.mark.parametrize("silence", ["short", "until the checkout", "lasting"])
async def test_a_head_that_moves_while_github_is_silent(turn, monkeypatch, kind, silence):
    """The dispatcher's check, the turn and the polls after it."""
    turn.turn_events = lambda: list(map(json.loads, turn.events_path.read_text().splitlines()))
    event = await queue(turn, monkeypatch, kind)
    [offered] = event.repo_pr_action_scope
    assert (offered.candidate_id is None) is (kind == "feedback")
    pushes = []

    def push_once():
        _pr_control_is_free(turn)
        if not pushes:
            pushes.append(_push(turn))
            turn.records[f"repos/outside-author/fork/commits/{pushes[0]}"] = {
                "sha": pushes[0], "commit": {"verification": {"verified": True}},
                "committer": {"login": "outside-author"},
            }

    turn.while_waiting = push_once
    unanswered = {"short": 2, "until the checkout": 3, "lasting": float("inf")}[silence]
    turn.silent = lambda number, _endpoint: number <= unanswered
    turn.tools = [("repo_checkout", TARGET)]
    offer = turn.queued_offers.pop(event.source_id)
    used = await offer(event)
    assert used is (None if kind == "feedback" or silence == "short" else True)
    assert turn.waits == [1.0, 3.0] and not turn.waits_on_loop and pushes
    [bound] = event.repo_pr_action_scope
    assert bound.head.head_sha == (pushes[0] if silence == "short" else offered.head.head_sha)
    with pytest.raises(RuntimeError, match="github_unreachable") if silence == "lasting" else nullcontext():
        await turn.run(event)

    refused = [(row["reason"], row["cause"]) for row in turn.events("pr_checkout_lease_attestation_refused")]
    [outcome] = turn.events("turn_completed", "turn_failed")
    assert "github_unreachable" not in outcome
    if silence == "short":
        assert refused == [] and turn.results[0].status == "success", turn.results[0].content
        assert json.loads(turn.results[0].content)["head_sha"] == pushes[0]
    elif silence == "until the checkout":
        assert refused == [("pr_head_moved", "pr_head_sha_mismatch")] and turn.results[0].status == "error"
        assert len(turn.model.invocations) == 1 and "GitHub could not be reached" not in turn.results[0].content
    else:
        assert refused == [("github_unreachable", "http_503")] and not turn.model.invocations
    # Nothing brings feedback on another person's PR back, so only then is the operator told.
    told = kind == "feedback" and silence == "lasting"
    assert [notice["turn_started"] for notice in turn.events(NOTICE)] == [False] * told

    turn.silent = lambda *_: False
    if kind == "feedback":
        return
    [record] = _pending_repairs(turn).values()
    assert (record["attempts"], record["lost"], record["base_refusals"]) == (int(silence != "short"), 0, 0)
    await poll_again(turn, event)
    del event, offer  # The queue sees that this turn is over.
    turn.context = None
    await _assert_delivery_ends_as_stale(turn, offered)
    assert not turn.events("pr_remediation_delivery_gave_up", NOTICE)


@pytest.mark.asyncio
@pytest.mark.parametrize("first", [6, 100])  # Whether the reads that only confirm the new head are answered.
async def test_followed_feedback_comes_back_only_if_its_event_was_not_acknowledged(turn, monkeypatch, first):
    event = await queue(turn, monkeypatch, "pr_review")
    [offered] = event.repo_pr_action_scope
    _push(turn)
    turn.silent = lambda number, _endpoint: number >= first
    for returns, fields in (
        (False, {}), (False, {"delivery_transport": None, "discovery_complete": True}),
        (True, {"delivery_transport": None}),
    ):
        event.repo_pr_action_scope = (replace(offered, **fields),)
        rebound, _ = await follow(turn, event)
        event.repo_pr_action_scope = (rebound,)
        assert pollers.github_delivery_returns(event, REPO, 372, started=False) is returns


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,first,notices", [
    ("feedback", 7, 1), ("pr_review", 6, 1), ("pr_review", 9, 1), ("pr_mergeability_conflicting", 11, 0),
])
async def test_an_event_that_followed_its_head_before_a_lasting_silence(turn, monkeypatch, kind, first, notices):
    """The poller finds the conflict of the new head by itself, but not the feedback it has acknowledged."""
    event = await queue(turn, monkeypatch, kind)
    pushed = _push(turn)
    turn.silent = lambda number, _endpoint: number >= first
    assert await turn.queued_offers.pop(event.source_id)(event) is None
    assert event.repo_pr_action_scope[0].head.head_sha == pushed
    with pytest.raises(RuntimeError, match="github_unreachable"):
        await turn.run(event)
    assert not turn.model.invocations
    assert [notice["turn_started"] for notice in turn.events(NOTICE)] == [False] * notices


@pytest.mark.asyncio
@pytest.mark.parametrize("change,reason", [
    (_push, "pr_head_moved"), (lambda api: api.collaborators.discard("collaborator"), "no_author_trust"),
])
async def test_a_checkout_refused_by_an_answer_ignores_the_silence_that_another_call_met(
    turn, monkeypatch, change, reason,
):
    context = turn.authorize(await deliver(turn, "feedback"))
    change(turn)
    read = forge.pr_trust_verdict

    def verdict(context, scope, client, **kwargs):
        answered = read(context, scope, client, **kwargs)
        context.ifc_state.pr_trust_unanswered[REPO, 372] = "http_503"  # The other call ends just now.
        return answered

    monkeypatch.setattr(forge, "pr_trust_verdict", verdict)
    with policy_scope(turn.policy), pytest.raises(repository.LeaseAttestationRefusal) as refused:
        repository.repo_checkout.func(REPO, 372, runtime=SimpleNamespace(context=context))
    assert refused.value.reason == reason
