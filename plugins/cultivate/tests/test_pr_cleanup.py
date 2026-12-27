from __future__ import annotations

import asyncio
import json
import shlex
from collections import OrderedDict
from concurrent.futures import CancelledError
from dataclasses import replace
from threading import Event
from types import SimpleNamespace

import pytest
from deepagents import create_deep_agent
from deepagents.backends import StateBackend
from langchain.agents import create_agent
from langchain_core.exceptions import ModelRefusalError
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.runnables import RunnableLambda
from langgraph.graph.message import add_messages
from langgraph.types import Command

from mimir import access_control, event_logger
from mimir._deepagents_subagent_auth import install_subagent_auth_context_patch
from mimir.models import AuthContext, SourceLabel, TurnInteractivity
from mimir.plugins.core import policy_scope
from mimir.plugins.manager import load_plugins
from mimir.tools import budget_gate, extra
from mimir.tools.budget_gate import BudgetGateMiddleware, _checkout_target, _pr_cleanup_dependencies
from mimir_cultivate import forge, repository
from mimir_cultivate.policy import (
    RepoPRAction, RepoPRScopeRegistry, RepoReviewState, ServerDiscoveredPRStates,
    _REVIEW_ACTIONS, _live_scoped_pr_lease,
    rearm_released_pr_checkout,
)
from tests.test_budget_gate_and_alias import _make_request, _untainted_ifc_auth
from tests.test_pr_checkout_lease import _git, _repo_and_scope
from tests.test_shell_exec import _shell_session
from tests.timing import HANG_GUARD_SECONDS


class _ReviewModel(GenericFakeChatModel):
    def bind_tools(self, tools, **kwargs):
        return self


def _call(name, number=7, call_id=None, **extra):
    return {
        "name": name,
        "id": call_id or f"{name}-{number}",
        "args": {"repository": "Owner/Repo", "pull_request": number, **extra},
        "type": "tool_call",
    }


def _review(number=7, call_id=None):
    return _call("pr_submit_review", number, call_id, verdict="comment", body="No blockers")


def _task(call_id="delegate", *, subagent_type="reviewer"):
    return {
        "name": "task", "id": call_id, "type": "tool_call",
        "args": {"subagent_type": subagent_type, "description": "Post a review to the PR."},
    }


@pytest.fixture
def review_turn(tmp_path, monkeypatch):
    source, seed = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(lease_root))
    monkeypatch.setenv("GITHUB_REPOS", "owner/repo")
    monkeypatch.setattr(access_control, "_github_repo_from_remote", lambda _: "owner/repo")
    monkeypatch.setattr(forge, "_github_origin_matches", lambda _: True)

    states = {}
    for number in (7, 8):
        ref = f"refs/pull/{number}/head"
        _git(source, "push", "-q", "origin", f"HEAD:{ref}")
        states[number] = RepoReviewState(replace(
            seed, pr_number=number, event_type="pr_opened", checkout_ref=ref,
            pinned_review=True, allowed_operations=_REVIEW_ACTIONS, pull_request_author="author",
        ))
    policy = load_plugins(enable="cultivate").policy
    grants = access_control.ScopedPRGrants(
        seed.principal, (state.action_scope for state in states.values()),
        protocols=policy.scoped_actions, _issuer=access_control._SCOPED_PR_ISSUER,
    )
    auth = replace(
        _untainted_ifc_auth(), canonical_principal=seed.principal,
        repo_pr_scope_registry=RepoPRScopeRegistry(tuple(states.values())),
        scoped_pr_grants=grants, _plugin_slot_policy=policy,
    )

    posts = []
    client = forge.GitHubForgeClient(token="test")

    def request(method, path, *, body):
        assert method == "POST" and path.endswith("/reviews"), (method, path)
        number = int(path.split("/")[-2])
        state = states[number]
        assert state.checkout_lease.is_active and state.checkout_lease.path.exists()
        assert body["commit_id"] == state.action_scope.observed_head_sha
        posts.append((number, body["commit_id"]))
        return {"id": 1, "state": "COMMENTED", "body": body["body"], "commit_id": body["commit_id"]}

    monkeypatch.setattr(forge, "_client_for_repository", lambda _: client)
    monkeypatch.setattr(client, "_confirm_effect_identity", lambda _: None)
    monkeypatch.setattr(client, "_request", request)
    monkeypatch.setattr(forge, "pr_trust_verdict", lambda *args, **kwargs: True)
    return SimpleNamespace(policy=policy, auth=auth, states=states, client=client, posts=posts)


def _graph(turn, *steps, gate=None, backend=None, unavailable=()):
    model = _ReviewModel(
        messages=iter([*(AIMessage(content="", tool_calls=step) for step in steps), AIMessage(content="Done")]),
        disable_streaming=True,
    )
    create = create_agent if backend is None else create_deep_agent
    options = {} if backend is None else {"backend": backend}
    return create(
        model=model, context_schema=AuthContext,
        tools=[turn.policy.tools[name].factory() for name in (
            "repo_checkout", "repo_cleanup", "repo_status",
            "pr_submit_review", "pr_inline_review_comment", "pr_comment",
        ) if name not in unavailable],
        middleware=[gate or BudgetGateMiddleware(turn.policy)],
        **options,
    )


async def _invoke_messages(graph, turn, *, max_concurrency=None):
    with policy_scope(turn.policy):
        result = await asyncio.wait_for(
            graph.ainvoke(
                {"messages": [HumanMessage(content="Review this PR")]}, context=turn.auth,
                config={"max_concurrency": max_concurrency},
            ),
            timeout=HANG_GUARD_SECONDS,
        )
    return [msg for msg in result["messages"] if isinstance(msg, ToolMessage)]


async def _invoke(graph, turn, *, max_concurrency=None):
    messages = await _invoke_messages(graph, turn, max_concurrency=max_concurrency)
    return {msg.tool_call_id: msg for msg in messages}


def _invoke_sync(graph, turn, *, max_concurrency=None):
    with policy_scope(turn.policy):
        result = graph.invoke(
            {"messages": [HumanMessage(content="Review this PR")]}, context=turn.auth,
            config={"max_concurrency": max_concurrency},
        )
    return {msg.tool_call_id: msg for msg in result["messages"] if isinstance(msg, ToolMessage)}


def _assert_cleanup_refused(message, turn, reason):
    assert message.status == "error", message.content
    assert f"repo_cleanup refused: {reason}" in message.content
    assert "did not release the checkout" in message.content
    assert "verify whether the post already exists" in message.content
    lease = turn.states[7].checkout_lease
    assert lease is not None and lease.is_active and lease.path.is_dir()


def _batch_requests(turn, *calls, answered=()):
    """ToolNode-style requests sharing one model batch and runtime tool inventory."""
    tools = {
        call["name"]: turn.policy.tools[call["name"]].factory()
        for call in calls
    }
    runtime = SimpleNamespace(context=turn.auth, tools=list(tools.values()))
    state = {"messages": add_messages([AIMessage(content="", tool_calls=list(calls))], list(answered))}
    return [
        replace(
            _make_request(call["name"], call["id"], turn.auth, call["args"]),
            tool=tools[call["name"]], runtime=runtime, state=state,
        )
        for call in calls
    ]


@pytest.mark.asyncio
@pytest.mark.timeout(HANG_GUARD_SECONDS)
@pytest.mark.parametrize("write_count", [1, 2], ids=["single-write", "same-path-writes"])
async def test_deepagents_outer_file_refusal_preserves_checkout(review_turn, monkeypatch, tmp_path, write_count):
    # Exercise real file writes from an authenticated operator turn. An admin
    # role alone cannot send the checkout's protected result to a file sink.
    monkeypatch.setattr(event_logger, "_logger", event_logger.EventLogger(tmp_path / "events.jsonl", "review"))
    auth = review_turn.auth
    review_turn.auth = replace(
        auth, interactivity=TurnInteractivity.INTERACTIVE, slack_channel_type="channel",
        ifc_labels=auth.ifc_labels.with_source(SourceLabel(
            principal=auth.canonical_principal, domain=auth.domain,
            resource_id=auth.resource_id, bridge_instance=auth.bridge_instance,
            sensitivity="public", authorized_principals=frozenset({auth.canonical_principal}),
            integrity="trusted", integrity_effect="active_ingest",
        )),
    )
    await _invoke(_graph(review_turn, [_call("repo_checkout")]), review_turn)
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    lease_path = review_turn.states[7].checkout_lease.path
    path = lease_path / "findings.txt"
    writes = [
        {"name": "write_file", "id": f"write-{i}", "args": {"file_path": str(path), "content": str(i)}}
        for i in range(write_count)
    ]
    gate = BudgetGateMiddleware(review_turn.policy)
    wrap = gate.awrap_tool_call
    entered = set()

    async def observe_gate(request, handler):
        entered.add(request.tool_call["id"])
        return await wrap(request, handler)

    monkeypatch.setattr(gate, "awrap_tool_call", observe_gate)
    if write_count == 2:
        monkeypatch.setattr(budget_gate, "_PR_CLEANUP_WAIT_SECONDS", 0.5)
    results = await _invoke(_graph(
        review_turn, [_call("repo_cleanup"), *writes, _review()], gate=gate,
        # Use DeepAgents' real virtual filesystem so the writes don't dirty
        # the pinned review checkout and invalidate its lease.
        backend=StateBackend(),
    ), review_turn)

    assert results["pr_submit_review-7"].status == "success", results["pr_submit_review-7"].content
    assert len(review_turn.posts) == 1
    cleanup = results["repo_cleanup-7"]
    if write_count == 1:
        assert "write-0" in entered and results["write-0"].status == "success", results["write-0"].content
        assert json.loads(cleanup.content)["removed"] is True
        assert review_turn.states[7].checkout_lease is None
        return

    refused, = [
        result for result in (results[write["id"]] for write in writes)
        if "parallel file mutations to the same path are not allowed" in result.content
    ]
    assert refused.tool_call_id not in entered
    accepted, = (write["id"] for write in writes if write["id"] != refused.tool_call_id)
    assert accepted in entered and results[accepted].status == "success", results[accepted].content
    _assert_cleanup_refused(cleanup, review_turn, "another call's outcome is unknown")


@pytest.mark.asyncio
@pytest.mark.timeout(HANG_GUARD_SECONDS)
@pytest.mark.parametrize("cleanup_shares_id", [True, False])
async def test_duplicate_tool_call_ids_refuse_only_affected_cleanup(review_turn, cleanup_shares_id):
    review = _review(call_id="duplicate")
    cleanup = _call("repo_cleanup", call_id="duplicate" if cleanup_shares_id else "cleanup")
    calls = [cleanup, review, _call("repo_cleanup", 8)]
    if not cleanup_shares_id:
        calls.append(_call("repo_status", call_id="duplicate"))
    results = await _invoke_messages(_graph(
        review_turn, [_call("repo_checkout"), _call("repo_checkout", 8)], calls,
    ), review_turn)

    cleanups = {msg.tool_call_id: msg for msg in results if msg.name == "repo_cleanup"}
    _assert_cleanup_refused(cleanups[cleanup["id"]], review_turn, "tool-call IDs were missing or duplicated")
    assert json.loads(cleanups["repo_cleanup-8"].content)["removed"] is True
    assert review_turn.states[8].checkout_lease is None


@pytest.mark.asyncio
async def test_duplicate_cleanup_ids_across_prs_preserve_both_checkouts(review_turn):
    cleanup = _call("repo_cleanup")
    results = await _invoke_messages(_graph(
        review_turn, [_call("repo_checkout"), _call("repo_checkout", 8)],
        [cleanup, _call("repo_cleanup", 8, call_id=cleanup["id"]), _review()],
    ), review_turn)

    review, = [msg for msg in results if msg.name == "pr_submit_review"]
    assert review.status == "success"
    cleanups = [msg for msg in results if msg.name == "repo_cleanup" and msg.tool_call_id == cleanup["id"]]
    assert len(cleanups) == 2
    for result in cleanups:
        _assert_cleanup_refused(result, review_turn, "tool-call IDs were missing or duplicated")
    lease = review_turn.states[8].checkout_lease
    assert lease is not None and lease.is_active and lease.path.is_dir()


@pytest.mark.asyncio
async def test_same_batch_cleanup_refuses_when_a_pr_tool_is_unavailable(review_turn):
    results = await _invoke(_graph(
        review_turn, [_call("repo_checkout")], [_call("repo_cleanup"), _review()],
        unavailable=("pr_submit_review",),
    ), review_turn)

    assert results["pr_submit_review-7"].status == "error"
    _assert_cleanup_refused(results["repo_cleanup-7"], review_turn, "a related tool is unavailable")


@pytest.mark.asyncio
@pytest.mark.parametrize(("answers", "refusal"), [
    pytest.param(['{"id": "1"}'], None, id="confirmed"),
    pytest.param(['{"error": "Delivery was not confirmed"}'], "a PR post was not confirmed", id="error"),
    pytest.param(["Posted"], "a PR post was not confirmed", id="non-json"),
    pytest.param(['{"id": "1"}', '{"id": "2"}'], "tool-call IDs were missing or duplicated", id="two-answers"),
])
async def test_cleanup_checks_terminal_peer_answers(review_turn, monkeypatch, answers, refusal):
    await _invoke(_graph(review_turn, [_call("repo_checkout")]), review_turn)
    review = _review()
    # The graph merges by message ID, so separate tool messages can have the
    # same tool_call_id in the history seen by a resumed wrapper.
    answered = [
        ToolMessage(content=content, name=review["name"], tool_call_id=review["id"], id=f"answer-{i}")
        for i, content in enumerate(answers)
    ]
    cleanup, _ = _batch_requests(
        review_turn, _call("repo_cleanup"), review, answered=answered,
    )
    gate = BudgetGateMiddleware(review_turn.policy)
    # A known terminal outcome requires no completion from a wrapper invocation.
    monkeypatch.setattr(budget_gate, "_PR_CLEANUP_WAIT_SECONDS", 0)
    expected = ToolMessage(content="cleanup handler ran", tool_call_id=cleanup.tool_call["id"])

    async def execute_cleanup(_request):
        assert refusal is None, "cleanup ran without a confirmed review"
        return expected

    result = await gate.awrap_tool_call(cleanup, execute_cleanup)
    if refusal is None:
        assert result is expected
    else:
        _assert_cleanup_refused(result, review_turn, refusal)


_UNKNOWN_SUBAGENT = "We cannot invoke subagent missing-reviewer because it does not exist"
_MODEL_REFUSAL = "The subagent stopped because a model refused the request."


@pytest.mark.asyncio
@pytest.mark.parametrize(("content", "status", "failed"), [
    pytest.param("Child finished", "success", False, id="successful-task"),
    pytest.param("Child finished", "error", True, id="error-status"),
    pytest.param(
        f"{_UNKNOWN_SUBAGENT}, the only allowed types are `reviewer`", "success", True, id="unknown-subagent",
    ),
    pytest.param(f"{_MODEL_REFUSAL} Retrying is unlikely to succeed.", "success", True, id="model-refusal"),
    pytest.param(
        "You are a subagent and cannot delegate to another subagent. Complete this task yourself instead.",
        "success", True, id="delegation-forbidden",
    ),
])
async def test_cleanup_checks_resumed_task_answer(review_turn, monkeypatch, content, status, failed):
    await _invoke(_graph(review_turn, [_call("repo_checkout")]), review_turn)
    cleanup_call = _call("repo_cleanup")
    task_call = _task()
    cleanup, = _batch_requests(review_turn, cleanup_call)
    cleanup = replace(cleanup, state={"messages": [
        AIMessage(content="", tool_calls=[task_call, cleanup_call]),
        ToolMessage(content=content, name="task", tool_call_id=task_call["id"], status=status),
    ]})
    monkeypatch.setattr(budget_gate, "_PR_CLEANUP_WAIT_SECONDS", 0)
    expected = ToolMessage(content="cleanup handler ran", tool_call_id=cleanup_call["id"])

    async def execute_cleanup(_request):
        assert not failed, "cleanup ran after a failed task"
        return expected

    result = await BudgetGateMiddleware(review_turn.policy).awrap_tool_call(cleanup, execute_cleanup)
    if failed:
        _assert_cleanup_refused(result, review_turn, "a subagent task failed")
    else:
        assert result is expected


@pytest.mark.asyncio
async def test_cleanup_refuses_plain_live_task_answer(review_turn, monkeypatch):
    await _invoke(_graph(review_turn, [_call("repo_checkout")]), review_turn)
    cleanup_call = _call("repo_cleanup")
    task_call = _task()
    cleanup, = _batch_requests(review_turn, cleanup_call)
    cleanup.runtime.tools.append(SimpleNamespace(name="task"))
    cleanup.state["messages"] = [AIMessage(content="", tool_calls=[task_call, cleanup_call])]
    task = replace(cleanup, tool_call=task_call, tool=None)
    gate = BudgetGateMiddleware(review_turn.policy)
    monkeypatch.setattr(budget_gate, "_PR_CLEANUP_WAIT_SECONDS", 0)

    async def execute_task(_request):
        return ToolMessage(content="Child finished", name="task", tool_call_id=task_call["id"], status="success")

    async def unexpected_cleanup(_request):
        pytest.fail("cleanup ran after a plain live task answer")

    answer = await gate.awrap_tool_call(task, execute_task)
    assert isinstance(answer, ToolMessage)
    assert answer.status == "success" and answer.content == "Child finished"
    result = await gate.awrap_tool_call(cleanup, unexpected_cleanup)
    _assert_cleanup_refused(result, review_turn, "a subagent task failed")


@pytest.mark.asyncio
@pytest.mark.parametrize("call_id", ["", None], ids=["empty", "null"])
async def test_same_batch_cleanup_refuses_missing_call_id(review_turn, call_id):
    cleanup = _call("repo_cleanup") | {"id": call_id}
    results = await _invoke(_graph(
        review_turn, [_call("repo_checkout")], [cleanup, _review()],
    ), review_turn)

    assert results["pr_submit_review-7"].status == "success"
    _assert_cleanup_refused(results[""], review_turn, "tool-call IDs were missing or duplicated")


@pytest.mark.asyncio
@pytest.mark.timeout(HANG_GUARD_SECONDS)
@pytest.mark.parametrize("cancelled", [False, True], ids=["exception", "cancelled"])
@pytest.mark.parametrize("async_mode", [True, False])
async def test_exception_and_cancellation_complete_batch_peer(review_turn, monkeypatch, cancelled, async_mode):
    await _invoke(_graph(review_turn, [_call("repo_checkout")]), review_turn)
    # An ordinary checkout user that raises is also unsafe; it need not be a post.
    cleanup, status = _batch_requests(review_turn, _call("repo_cleanup"), _call("repo_status"))
    gate = BudgetGateMiddleware(review_turn.policy)
    monkeypatch.setattr(budget_gate, "_PR_CLEANUP_WAIT_SECONDS", 0)

    def unexpected_cleanup(_request):
        pytest.fail("cleanup ran after interrupted checkout work")

    message = "checkout operation interrupted"
    if async_mode:
        started = asyncio.Event()

        async def fail_async(_request):
            started.set()
            if cancelled:
                await asyncio.Future()
            raise RuntimeError(message)

        task = asyncio.create_task(gate.awrap_tool_call(status, fail_async))
        if cancelled:
            await asyncio.wait_for(started.wait(), HANG_GUARD_SECONDS)
            task.cancel(message)
        with pytest.raises(asyncio.CancelledError if cancelled else RuntimeError, match=message):
            await task
        result = await gate.awrap_tool_call(cleanup, unexpected_cleanup)
    else:
        failure = CancelledError if cancelled else RuntimeError

        def fail_peer(_request):
            raise failure(message)

        with pytest.raises(failure, match=message):
            gate.wrap_tool_call(status, fail_peer)
        result = gate.wrap_tool_call(cleanup, unexpected_cleanup)
    _assert_cleanup_refused(result, review_turn, "another call was interrupted")


@pytest.mark.asyncio
@pytest.mark.timeout(HANG_GUARD_SECONDS)
async def test_cancelling_cleanup_waiter_leaves_running_peer_observable(review_turn, monkeypatch):
    await _invoke(_graph(review_turn, [_call("repo_checkout")]), review_turn)
    cleanup, status = _batch_requests(review_turn, _call("repo_cleanup"), _call("repo_status"))
    gate = BudgetGateMiddleware(review_turn.policy)
    monkeypatch.setattr(budget_gate, "_PR_CLEANUP_WAIT_SECONDS", 0)
    entered = asyncio.Event()
    finish = asyncio.Event()
    waiting_for_completion = asyncio.Event()
    wait = asyncio.wait

    async def observe_wait(fs, **kwargs):
        if kwargs.get("timeout") is None:
            waiting_for_completion.set()
        return await wait(fs, **kwargs)

    async def run_status(request):
        entered.set()
        await finish.wait()
        return ToolMessage(content="ready", tool_call_id=request.tool_call["id"])

    async def unexpected_cleanup(_request):
        pytest.fail("cleanup ran while the checkout was still in use")

    async def run_tool(request, handler):
        return await handler(request)

    monkeypatch.setattr(asyncio, "wait", observe_wait)
    monkeypatch.setattr(gate, "_run_tool_call_async", run_tool)
    peer = asyncio.create_task(gate.awrap_tool_call(status, run_status))
    await entered.wait()
    waiter = asyncio.create_task(gate.awrap_tool_call(cleanup, unexpected_cleanup))
    try:
        await waiting_for_completion.wait()
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
    finally:
        finish.set()
        await peer
    assert review_turn.states[7].checkout_lease.is_active

    expected = ToolMessage(content="cleanup handler ran", tool_call_id=cleanup.tool_call["id"])

    async def run_cleanup(_request):
        return expected

    assert await gate.awrap_tool_call(cleanup, run_cleanup) is expected


@pytest.mark.asyncio
@pytest.mark.timeout(HANG_GUARD_SECONDS)
async def test_sync_cleanup_retains_checkout_if_peer_never_enters_gate(review_turn, monkeypatch):
    await _invoke(_graph(review_turn, [_call("repo_checkout")]), review_turn)
    cleanup, _ = _batch_requests(review_turn, _call("repo_cleanup"), _call("repo_status"))
    monkeypatch.setattr(budget_gate, "_PR_CLEANUP_WAIT_SECONDS", 0)

    def unexpected_cleanup(_request):
        pytest.fail("cleanup ran without a known same-checkout outcome")

    result = BudgetGateMiddleware(review_turn.policy).wrap_tool_call(cleanup, unexpected_cleanup)
    _assert_cleanup_refused(result, review_turn, "another call's outcome is unknown")


@pytest.mark.asyncio
@pytest.mark.parametrize(("cleanup_first", "review_fails"), [(True, False), (False, False), (True, True)])
async def test_review_and_cleanup_in_same_step(review_turn, monkeypatch, cleanup_first, review_fails):
    ready = asyncio.Event()
    status_started = asyncio.Event()
    cleanup_dispatched = asyncio.Event()
    finish_review = asyncio.Event()
    finish_status = asyncio.Event()
    review_ended = asyncio.Event()
    events = []
    gate = BudgetGateMiddleware(review_turn.policy)
    run = gate._run_tool_call_async
    wrap = gate.awrap_tool_call

    async def observe_dispatch(request, handler):
        if request.tool_call["name"] == "repo_cleanup":
            cleanup_dispatched.set()
        return await wrap(request, handler)

    async def observe_execution(request, handler):
        name = request.tool_call["name"]
        if name == "pr_submit_review":
            ready.set()
            await finish_review.wait()
        if name == "repo_status":
            status_started.set()
            await finish_status.wait()
        if name == "repo_cleanup":
            events.append("cleanup started")
        result = await run(request, handler)
        if name == "pr_submit_review":
            events.append("review ended")
            review_ended.set()
        if name == "repo_status":
            events.append("status ended")
        return result

    monkeypatch.setattr(gate, "awrap_tool_call", observe_dispatch)
    monkeypatch.setattr(gate, "_run_tool_call_async", observe_execution)
    if review_fails:
        def forge_failure(*args, **kwargs):
            raise forge.ForgeError("review was not accepted")
        monkeypatch.setattr(review_turn.client, "_request", forge_failure)
    calls = [_review(), _call("repo_cleanup")]
    if cleanup_first:
        calls.reverse()
    calls.append(_call("repo_status"))
    graph = _graph(review_turn, [_call("repo_checkout")], calls, gate=gate)
    task = asyncio.create_task(_invoke(graph, review_turn))
    try:
        await asyncio.wait_for(ready.wait(), HANG_GUARD_SECONDS)
        await asyncio.wait_for(status_started.wait(), HANG_GUARD_SECONDS)
        await asyncio.wait_for(cleanup_dispatched.wait(), HANG_GUARD_SECONDS)
        finish_review.set()
        await asyncio.wait_for(review_ended.wait(), HANG_GUARD_SECONDS)
    finally:
        finish_review.set()
        finish_status.set()
        results = await task

    cleanup = results["repo_cleanup-7"]
    review = results["pr_submit_review-7"]
    state = review_turn.states[7]
    if review_fails:
        assert events == ["review ended", "status ended"]
        assert review.status == "error" and "review was not accepted" in review.content
        _assert_cleanup_refused(cleanup, review_turn, "a PR post was not confirmed")
        assert review_turn.posts == []
    else:
        assert events == ["review ended", "status ended", "cleanup started"]
        assert review.status == "success", review.content
        assert json.loads(cleanup.content)["removed"] is True
        assert state.checkout_lease is None
        assert review_turn.posts == [(7, state.action_scope.observed_head_sha)]


@pytest.mark.asyncio
@pytest.mark.timeout(HANG_GUARD_SECONDS)
@pytest.mark.parametrize("async_mode", [True, False], ids=["async", "sync"])
@pytest.mark.parametrize(("cleanup_first", "task_fails"), [
    pytest.param(True, False, id="cleanup-first"),
    pytest.param(False, False, id="task-first"),
    pytest.param(True, True, id="failed-task"),
])
async def test_task_and_cleanup_in_same_step(review_turn, monkeypatch, async_mode, cleanup_first, task_fails):
    await _invoke(_graph(review_turn, [_call("repo_checkout")]), review_turn)
    state = review_turn.states[7]
    checkout_path = state.checkout_lease.path
    child_can_start = Event()
    barrier = budget_gate._pr_cleanup_barrier
    release = repository.cleanup_pr_checkout_lease

    def observe_barrier(request, policy):
        completion, peers = barrier(request, policy)
        if request.tool_call["name"] == "repo_cleanup" and peers:
            child_can_start.set()
        return completion, peers

    def observe_release(*args, **kwargs):
        removed = release(*args, **kwargs)
        child_can_start.set()
        return removed

    class ReviewGate(BudgetGateMiddleware):
        # Start the child review only after cleanup either waits at the
        # barrier or (without the dependency) has already released the lease.
        def before_model(self, state, runtime):
            assert child_can_start.wait(HANG_GUARD_SECONDS)

        async def abefore_model(self, state, runtime):
            assert await asyncio.to_thread(child_can_start.wait, HANG_GUARD_SECONDS)

    def child_messages():
        if task_fails:
            raise RuntimeError("subagent failed before posting")
        yield AIMessage(content="", tool_calls=[_review()])
        yield AIMessage(content="Child finished")

    monkeypatch.setattr(budget_gate, "_pr_cleanup_barrier", observe_barrier)
    monkeypatch.setattr(repository, "cleanup_pr_checkout_lease", observe_release)
    install_subagent_auth_context_patch()
    calls = [_call("repo_cleanup"), _task()]
    if not cleanup_first:
        calls.reverse()
    graph = create_deep_agent(
        model=_ReviewModel(messages=iter([
            AIMessage(content="", tool_calls=calls), AIMessage(content="Done"),
        ]), disable_streaming=True),
        context_schema=AuthContext,
        backend=StateBackend(),
        tools=[review_turn.policy.tools["repo_cleanup"].factory()],
        middleware=[BudgetGateMiddleware(review_turn.policy)],
        subagents=[{
            "name": "reviewer",
            "description": "Post a PR review.",
            "model": _ReviewModel(messages=child_messages(), disable_streaming=True),
            "tools": [review_turn.policy.tools["pr_submit_review"].factory()],
            "middleware": [ReviewGate(review_turn.policy)],
        }],
    )
    results = await _invoke(graph, review_turn) if async_mode else _invoke_sync(graph, review_turn)
    cleanup = results["repo_cleanup-7"]
    task = results["delegate"]
    if task_fails:
        assert task.status == "error", task.content
        _assert_cleanup_refused(cleanup, review_turn, "a subagent task failed")
        assert review_turn.posts == []
    else:
        assert task.status == "success" and task.content == "Child finished"
        assert review_turn.posts == [(7, state.action_scope.observed_head_sha)]
        assert json.loads(cleanup.content)["removed"] is True
        assert state.checkout_lease is None and not checkout_path.exists()


@pytest.mark.asyncio
@pytest.mark.timeout(HANG_GUARD_SECONDS)
@pytest.mark.parametrize("async_mode", [True, False], ids=["async", "sync"])
@pytest.mark.parametrize("failure", ["unknown-subagent", "refusal-error", "refusal-command"])
async def test_real_task_failure_with_success_status_preserves_checkout(review_turn, monkeypatch, async_mode, failure):
    await _invoke(_graph(review_turn, [_call("repo_checkout")]), review_turn)
    install_subagent_auth_context_patch()
    unknown = failure == "unknown-subagent"
    task = _task(subagent_type="missing-reviewer" if unknown else "reviewer")
    task_results = []
    classify = budget_gate._pr_peer_cleanup_reason

    def observe_result(name, result, policy, **kwargs):
        if name == "task":
            task_results.append(result)
        return classify(name, result, policy, **kwargs)

    monkeypatch.setattr(budget_gate, "_pr_peer_cleanup_reason", observe_result)

    def child_result(_state):
        assert not unknown, "an unknown subagent must not run the reviewer"
        refusal = AIMessage(content_blocks=[{"type": "refusal", "refusal": "Review request refused"}])
        if failure == "refusal-error":
            raise ModelRefusalError(raw_message=refusal)
        # A compiled child can return its refusal block as graph state, so
        # DeepAgents wraps the notice in a Command.
        return {"messages": [refusal]}

    graph = create_deep_agent(
        model=_ReviewModel(messages=iter([
            AIMessage(content="", tool_calls=[_call("repo_cleanup"), task]), AIMessage(content="Done"),
        ]), disable_streaming=True),
        context_schema=AuthContext,
        backend=StateBackend(),
        tools=[review_turn.policy.tools["repo_cleanup"].factory()],
        middleware=[BudgetGateMiddleware(review_turn.policy)],
        subagents=[{
            "name": "reviewer",
            "description": "Post a PR review.",
            "runnable": RunnableLambda(child_result),
        }],
    )
    results = await _invoke(graph, review_turn) if async_mode else _invoke_sync(graph, review_turn)
    task_result, = task_results
    assert isinstance(task_result, Command if failure == "refusal-command" else ToolMessage)
    answer = results[task["id"]]
    assert answer.status == "success"
    assert answer.content.startswith(_UNKNOWN_SUBAGENT if unknown else _MODEL_REFUSAL), answer.content
    _assert_cleanup_refused(results["repo_cleanup-7"], review_turn, "a subagent task failed")
    assert review_turn.posts == []


@pytest.mark.asyncio
@pytest.mark.parametrize(("tool_name", "endpoint", "arguments"), [
    ("pr_inline_review_comment", "pulls/7/comments", {"path": "file.txt", "line": 1}),
    ("pr_comment", "issues/7/comments", {}),
    ("pr_submit_review", "pulls/7/reviews", {"verdict": "comment"}),
])
@pytest.mark.parametrize("delivery", ["failed", "unconfirmed", "confirmed"])
async def test_cleanup_requires_confirmed_post(
    review_turn, monkeypatch, tool_name, endpoint, arguments, delivery,
):
    attempts = []

    def post(method, path, *, body):
        assert method == "POST" and path == f"/repos/owner/repo/{endpoint}"
        assert review_turn.states[7].checkout_lease.is_active
        attempts.append(body["body"])
        if delivery == "failed":
            raise forge.ForgeError("post response was lost")
        if delivery == "unconfirmed":
            return {}  # A response without a post ID can't confirm delivery.
        return {"id": 1, "body": body["body"], "state": "COMMENTED"}

    monkeypatch.setattr(review_turn.client, "_request", post)
    results = await _invoke(_graph(
        review_turn, [_call("repo_checkout")],
        [_call("repo_cleanup"), _call(tool_name, body="No blockers", **arguments)],
    ), review_turn)
    assert attempts == ["No blockers"]
    cleanup = results["repo_cleanup-7"]
    if delivery == "confirmed":
        assert results[f"{tool_name}-7"].status == "success"
        assert json.loads(cleanup.content)["removed"] is True
        assert review_turn.states[7].checkout_lease is None
        return
    if delivery == "failed":
        assert results[f"{tool_name}-7"].status == "error"
    _assert_cleanup_refused(cleanup, review_turn, "a PR post was not confirmed")


@pytest.mark.asyncio
@pytest.mark.parametrize(("name", "target"), [
    pytest.param("pr_submit_review", {"repository": "Owner/Repo", "pull_request": "#7"}, id="bad-number"),
    pytest.param("pr_comment", {"pull_request": 7}, id="missing-repository"),
    pytest.param("pr_comment", {"repository": "", "pull_request": 7}, id="invalid-repository"),
])
async def test_cleanup_refuses_after_a_failed_post_with_unreadable_target(review_turn, name, target):
    post = _call(name)
    post["args"] = {**target, "body": "No blockers"}
    if name == "pr_submit_review":
        post["args"]["verdict"] = "comment"
    results = await _invoke(_graph(
        review_turn, [_call("repo_checkout")], [_call("repo_cleanup"), post],
    ), review_turn)

    assert results[post["id"]].status == "error"
    assert review_turn.posts == []
    _assert_cleanup_refused(results["repo_cleanup-7"], review_turn, "a PR post was not confirmed")


@pytest.mark.asyncio
async def test_cleanup_does_not_wait_for_another_pr(review_turn, monkeypatch):
    other_cleanup_done = asyncio.Event()
    gate = BudgetGateMiddleware(review_turn.policy)
    run = gate._run_tool_call_async

    async def wait_on_other_pr(request, handler):
        if request.tool_call["id"] == "pr_submit_review-7":
            await asyncio.wait_for(other_cleanup_done.wait(), HANG_GUARD_SECONDS)
        result = await run(request, handler)
        if request.tool_call["id"] == "repo_cleanup-8":
            assert json.loads(result.content)["removed"] is True
            assert review_turn.states[7].checkout_lease.is_active
            other_cleanup_done.set()
        return result

    monkeypatch.setattr(gate, "_run_tool_call_async", wait_on_other_pr)
    results = await _invoke(_graph(
        review_turn, [_call("repo_checkout"), _call("repo_checkout", 8)],
        [_call("repo_cleanup"), _call("repo_cleanup", 8), _review()], gate=gate,
    ), review_turn)
    assert json.loads(results["repo_cleanup-7"].content)["removed"] is True
    assert results["pr_submit_review-7"].status == "success"


@pytest.mark.asyncio
async def test_cleanup_waits_for_file_tools_addressing_the_same_checkout(review_turn, tmp_path):
    await _invoke(_graph(review_turn, [_call("repo_checkout"), _call("repo_checkout", 8)]), review_turn)
    alias = tmp_path / "checkout-alias"
    alias.symlink_to(review_turn.states[7].checkout_lease.path, target_is_directory=True)
    message = AIMessage(content="", tool_calls=[
        _call("repo_cleanup"),
        {"name": "read_file", "id": "same-pr", "args": {"file_path": str(alias / "file.txt")}},
        {"name": "read_file", "id": "other-pr", "args": {"file_path": str(
            review_turn.states[8].checkout_lease.path / "file.txt",
        )}},
    ])
    assert _pr_cleanup_dependencies(message, review_turn.auth, review_turn.policy) == {
        "repo_cleanup-7": [("same-pr", "read_file")],
    }


@pytest.mark.parametrize(("cleanup_number", "review_number"), [("7", 7), (7, "7")])
def test_checkout_dependency_matches_numeric_text_target(review_turn, cleanup_number, review_number):
    message = AIMessage(content="", tool_calls=[
        _call("repo_cleanup", cleanup_number), _call("repo_cleanup", 8), _review(review_number),
    ])
    assert _pr_cleanup_dependencies(message, review_turn.auth, review_turn.policy) == {
        "repo_cleanup-7": [("pr_submit_review-7", "pr_submit_review")],
    }


@pytest.mark.parametrize("number", [True, 0], ids=["boolean", "zero"])
def test_checkout_target_rejects_invalid_pr_number(review_turn, number):
    assert _checkout_target(_call("repo_cleanup", number), review_turn.auth, review_turn.policy) is None


def test_cleanup_depends_on_all_tasks_but_not_send_message(review_turn):
    message = AIMessage(content="", tool_calls=[
        _call("repo_cleanup"), _task(),
        {
            "name": "send_message", "id": "message", "type": "tool_call",
            "args": {"text": "Review in progress", "channel_id": review_turn.auth.channel_id},
        },
        _task("other-task"), _call("repo_cleanup", 8),
    ])
    tasks = [("delegate", "task"), ("other-task", "task")]
    assert _pr_cleanup_dependencies(message, review_turn.auth, review_turn.policy) == {
        "repo_cleanup-7": tasks,
        "repo_cleanup-8": tasks,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("cwd_source", ["remembered", "tilde", "relative"])
async def test_checkout_dependency_matches_operator_shell_cwd(review_turn, monkeypatch, tmp_path, cwd_source):
    await _invoke(_graph(review_turn, [_call("repo_checkout")]), review_turn)
    checkout = review_turn.states[7].checkout_lease.path
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setitem(extra._SHELL_STATE, "cwd_by_session", OrderedDict())
    args = {"command": "git status"}
    with _shell_session("review-operator"):
        if cwd_source == "remembered":
            extra._remember_shell_cwd("review-operator", checkout)
        elif cwd_source == "relative":
            # Leave the shell startup directory at tmp_path.
            monkeypatch.chdir(checkout.parent)
            args["cwd"] = checkout.name
        else:
            args["cwd"] = f"~/{checkout.relative_to(tmp_path.resolve())}"
        message = AIMessage(content="", tool_calls=[
            _call("repo_cleanup"), {"name": "shell_exec", "id": "shell", "args": args},
        ])
        assert _pr_cleanup_dependencies(message, review_turn.auth, review_turn.policy) == {
            "repo_cleanup-7": [("shell", "shell_exec")],
        }


@pytest.mark.asyncio
@pytest.mark.parametrize("cwd_source", ["explicit", "remembered"])
@pytest.mark.parametrize("operand", ["sub", "."])
async def test_checkout_target_resolves_relative_git_c(review_turn, monkeypatch, tmp_path, cwd_source, operand):
    await _invoke(_graph(review_turn, [_call("repo_checkout")]), review_turn)
    checkout = review_turn.states[7].checkout_lease.path
    start = checkout
    if operand == "sub":
        start = tmp_path / "shell-start"
        start.mkdir()
        (start / "sub").symlink_to(checkout, target_is_directory=True)
    # The startup default must not be confused with either effective directory.
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setitem(extra._SHELL_STATE, "cwd_by_session", OrderedDict())
    args = {"command": f"git -C {operand} status"}
    with _shell_session("relative-git"):
        if cwd_source == "explicit":
            args["cwd"] = str(start)
        else:
            extra._remember_shell_cwd("relative-git", start)
        assert _checkout_target({"name": "shell_exec", "args": args}, review_turn.auth, review_turn.policy) == (
            "owner/repo", 7,
        )


@pytest.mark.parametrize(("name", "args"), [
    pytest.param("shell_exec", {"command": "git status", "cwd": 123}, id="non-string-cwd"),
    pytest.param("shell_exec", {"command": "git -C . status"}, id="no-starting-directory"),
    pytest.param("read_file", {"file_path": 123}, id="non-string-file-path"),
])
def test_checkout_target_handles_invalid_or_missing_paths(review_turn, monkeypatch, name, args):
    monkeypatch.delenv("MIMIR_HOME", raising=False)
    monkeypatch.setitem(extra._SHELL_STATE, "cwd_by_session", OrderedDict())
    with _shell_session("no-remembered-cwd"):
        assert _checkout_target({"name": name, "args": args}, review_turn.auth, review_turn.policy) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("args", [
    pytest.param({"command": "git status", "cwd": "~mimir-missing-test-user/x"}, id="cwd"),
    pytest.param({"command": "git -C ~mimir-missing-test-user/x status"}, id="git-c"),
])
async def test_checkout_target_refuses_unknown_user_path(review_turn, monkeypatch, args):
    await _invoke(_graph(review_turn, [_call("repo_checkout")]), review_turn)
    monkeypatch.setenv("MIMIR_HOME", str(review_turn.states[7].checkout_lease.path))

    def missing_user(user):
        raise KeyError(user)

    monkeypatch.setattr("pwd.getpwnam", missing_user)
    default = {"name": "shell_exec", "args": {"command": "git status"}}
    assert _checkout_target(default, review_turn.auth, review_turn.policy) == ("owner/repo", 7)
    assert _checkout_target({"name": "shell_exec", "args": args}, review_turn.auth, review_turn.policy) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(("args", "expected_pr"), [
    pytest.param({"command": "git status", "cwd": "{checkout}"}, 8, id="explicit-cwd"),
    pytest.param({"command": "git status", "cwd": ""}, 7, id="empty-cwd"),
    pytest.param({"command": "git -C {quoted_checkout} status"}, 8, id="absolute-git-c"),
])
async def test_checkout_target_prefers_explicit_shell_target_to_service_scope(
    review_turn, monkeypatch, args, expected_pr,
):
    await _invoke(_graph(review_turn, [_call("repo_checkout"), _call("repo_checkout", 8)]), review_turn)
    scoped, other = (review_turn.states[number] for number in (7, 8))
    auth = replace(
        review_turn.auth, repo_pr_scope_registry=RepoPRScopeRegistry((scoped,)), repo_review_state=other,
    )
    service = SimpleNamespace(sink_policy_for=lambda _: SimpleNamespace(destination="repo_review"))
    monkeypatch.setattr(budget_gate, "get_trusted_service_from_auth_context", lambda _: service)
    checkout = str(other.checkout_lease.path)
    call = {
        "name": "shell_exec",
        "args": {
            key: value.format(checkout=checkout, quoted_checkout=shlex.quote(checkout))
            for key, value in args.items()
        },
    }
    assert _checkout_target(call, auth, review_turn.policy) == ("owner/repo", expected_pr)


@pytest.mark.asyncio
@pytest.mark.parametrize(("name", "args"), [
    pytest.param("shell_exec", {"command": "git status", "cwd": "{checkout}"}, id="shell-cwd"),
    pytest.param("bash_async", {"command": "git status", "cwd": "{checkout}"}, id="async-cwd"),
    pytest.param("shell_exec", {
        "command": "git -C {quoted_checkout} status", "cwd": "{other}",
    }, id="git-C"),
    pytest.param("shell_exec", {
        "command": "git -C ~/{relative_checkout} status", "cwd": "{other}",
    }, id="git-C-tilde"),
    pytest.param("shell_exec", {"command": "git status"}, id="scoped-shell-without-cwd"),
    pytest.param("glob", {"pattern": "{checkout}/**/*.py"}, id="glob-pattern"),
    pytest.param("ls", {"path": "{relative_checkout}"}, id="ls-relative-to-home"),
    pytest.param("grep", {"path": "{checkout}", "pattern": "text"}, id="grep-path"),
    pytest.param("edit_file", {"file_path": "{checkout}/file.txt"}, id="edit-file"),
    pytest.param("replace_file", {"file_path": "{checkout}/file.txt"}, id="replace-file"),
])
async def test_checkout_dependency_matches_shell_and_file_targets(review_turn, monkeypatch, tmp_path, name, args):
    await _invoke(_graph(review_turn, [_call("repo_checkout"), _call("repo_checkout", 8)]), review_turn)
    checkout = review_turn.states[7].checkout_lease.path
    other = review_turn.states[8].checkout_lease.path
    monkeypatch.setenv("HOME", str(tmp_path))
    if name == "shell_exec" and "cwd" not in args:
        review_turn.auth = replace(review_turn.auth, repo_pr_scope_registry=RepoPRScopeRegistry((
            review_turn.states[7],
        )))
        service = SimpleNamespace(sink_policy_for=lambda _: SimpleNamespace(destination="repo_review"))
        monkeypatch.setattr(budget_gate, "get_trusted_service_from_auth_context", lambda _: service)
    if name in {"ls", "grep", "edit_file", "replace_file"}:
        discovered = ServerDiscoveredPRStates()
        discovered.remember(review_turn.states[7])
        review_turn.auth = replace(
            review_turn.auth, server_discovered_pr_states=discovered,
            repo_pr_scope_registry=RepoPRScopeRegistry((review_turn.states[8],)),
        )
        monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    message = AIMessage(content="", tool_calls=[
        _call("repo_cleanup"), _call("repo_cleanup", 8),
        {"name": name, "id": "peer", "args": {
            key: value.format(
                checkout=checkout, quoted_checkout=shlex.quote(str(checkout)), other=other,
                relative_checkout=checkout.relative_to(tmp_path),
            )
            for key, value in args.items()
        }},
    ])
    assert _pr_cleanup_dependencies(message, review_turn.auth, review_turn.policy) == {
        "repo_cleanup-7": [("peer", name)],
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("enforced", [True, False])
async def test_cleanup_releases_and_allows_same_turn_checkout_for_review(review_turn, enforced):
    review_turn.auth = replace(review_turn.auth, enforcement_enabled=enforced)
    results = await _invoke(_graph(
        review_turn, [_call("repo_checkout")], [_call("repo_cleanup")],
        [_review(call_id="released-review"), _call("pr_comment", body="No blockers")],
        [_call("repo_checkout", call_id="recheckout")], [_review()],
    ), review_turn)
    for call_id in ("released-review", "pr_comment-7"):
        refused = results[call_id]
        assert refused.status == "error"
        assert "checkout for this PR was released" in refused.content
        assert "repo_checkout(repository, pull_request)" in refused.content and "repeat" in refused.content
    head = review_turn.states[7].action_scope.observed_head_sha
    assert json.loads(results["recheckout"].content)["head_sha"] == head
    assert results["pr_submit_review-7"].status == "success"
    assert review_turn.posts == [(7, head)]


@pytest.mark.asyncio
@pytest.mark.parametrize("released", [True, False], ids=["released", "still-attached"])
async def test_review_waiting_for_permission_only_gets_hint_for_released_checkout(
    review_turn, monkeypatch, released,
):
    await _invoke(_graph(review_turn, [_call("repo_checkout")]), review_turn)
    gate = BudgetGateMiddleware(review_turn.policy)
    review = _review()
    request = replace(
        _make_request(review["name"], review["id"], review_turn.auth, review["args"]),
        tool=review_turn.policy.tools[review["name"]].factory(),
    )
    original = budget_gate._request_permission_async
    lease = review_turn.states[7].checkout_lease
    late_policy_checks = []

    async def invalidate_while_waiting(request, *args):
        if request.tool_call["name"] == "pr_submit_review":
            if released:
                results = await _invoke(_graph(review_turn, [_call("repo_cleanup")]), review_turn)
                assert json.loads(results["repo_cleanup-7"].content)["removed"] is True
            else:
                lease.revoke()
                authorize = access_control.authorize_repo_pr_tool

                def observe_late_policy(*args, **kwargs):
                    late_policy_checks.append(kwargs["review_state"])
                    return authorize(*args, **kwargs)

                monkeypatch.setattr(access_control, "authorize_repo_pr_tool", observe_late_policy)
        return await original(request, *args)

    async def unexpected_review(_request):
        pytest.fail("review executed without a checkout")

    monkeypatch.setattr(budget_gate, "_request_permission_async", invalidate_while_waiting)
    refused = await gate.awrap_tool_call(request, unexpected_review)
    assert refused.status == "error"
    if released:
        assert "checkout for this PR was released" in refused.content
        assert "repo_checkout(repository, pull_request)" in refused.content and "repeat" in refused.content
    else:
        assert review_turn.states[7].checkout_lease is lease and lease.path.is_dir()
        assert "checkout for this PR was released" not in refused.content
        assert late_policy_checks == []
    assert review_turn.posts == []


@pytest.mark.asyncio
async def test_review_on_never_acquired_checkout_does_not_claim_release(review_turn):
    results = await _invoke(_graph(review_turn, [_review()]), review_turn)
    refused = results["pr_submit_review-7"]
    assert refused.status == "error"
    assert "for this repository and PR first" in refused.content
    assert "checkout for this PR was released" not in refused.content
    assert review_turn.states[7].checkout_lease is None and review_turn.posts == []


@pytest.mark.asyncio
@pytest.mark.timeout(HANG_GUARD_SECONDS)
@pytest.mark.parametrize("async_mode", [True, False])
@pytest.mark.parametrize("cleanup_first", [True, False])
async def test_single_worker_cleanup_respects_model_order(review_turn, monkeypatch, async_mode, cleanup_first):
    calls = [_call("repo_cleanup"), _review()]
    if not cleanup_first:
        calls.reverse()
    monkeypatch.setattr(budget_gate, "_PR_CLEANUP_WAIT_SECONDS", 0.05)

    async def run(*steps):
        graph = _graph(review_turn, *steps)
        if async_mode:
            return await _invoke(graph, review_turn, max_concurrency=1)
        return _invoke_sync(graph, review_turn, max_concurrency=1)

    results = await run([_call("repo_checkout")], calls)
    assert results["pr_submit_review-7"].status == "success", results["pr_submit_review-7"].content
    if cleanup_first:
        _assert_cleanup_refused(results["repo_cleanup-7"], review_turn, "another call's outcome is unknown")
        results = await run([_call("repo_cleanup")])
    assert json.loads(results["repo_cleanup-7"].content)["removed"] is True
    state = review_turn.states[7]
    assert state.checkout_lease is None
    assert review_turn.posts == [(7, state.action_scope.observed_head_sha)]


@pytest.mark.asyncio
@pytest.mark.timeout(HANG_GUARD_SECONDS)
@pytest.mark.parametrize("async_mode", [True, False])
async def test_slow_review_posts_past_entry_deadline_before_cleanup(review_turn, monkeypatch, async_mode):
    post_started = Event()
    entry_expired = Event()
    timeout = 0.05
    monkeypatch.setattr(budget_gate, "_PR_CLEANUP_WAIT_SECONDS", timeout)
    post = review_turn.client._request

    def slow_post(*args, **kwargs):
        post_started.set()
        assert entry_expired.wait(HANG_GUARD_SECONDS)
        return post(*args, **kwargs)

    monkeypatch.setattr(review_turn.client, "_request", slow_post)
    # Start the admission timer with the review already blocked at the forge.
    # Release the post only after the actual timed wait has expired.
    if async_mode:
        wait = asyncio.wait

        async def async_wait(fs, **kwargs):
            timed = kwargs.get("timeout") == timeout
            if timed:
                assert await asyncio.to_thread(post_started.wait, HANG_GUARD_SECONDS)
            done, pending = await wait(fs, **kwargs)
            if timed:
                assert pending
                entry_expired.set()
            return done, pending

        monkeypatch.setattr(asyncio, "wait", async_wait)
    else:
        wait = budget_gate.concurrent.futures.wait

        def sync_wait(fs, **kwargs):
            timed = kwargs.get("timeout") == timeout
            if timed:
                assert post_started.wait(HANG_GUARD_SECONDS)
            done, pending = wait(fs, **kwargs)
            if timed:
                assert pending
                entry_expired.set()
            return done, pending

        monkeypatch.setattr(budget_gate.concurrent.futures, "wait", sync_wait)

    graph = _graph(review_turn, [_call("repo_checkout")], [_call("repo_cleanup"), _review()])
    results = await _invoke(graph, review_turn) if async_mode else _invoke_sync(graph, review_turn)
    assert entry_expired.is_set()
    assert results["pr_submit_review-7"].status == "success", results["pr_submit_review-7"].content
    assert json.loads(results["repo_cleanup-7"].content)["removed"] is True
    state = review_turn.states[7]
    assert state.checkout_lease is None
    assert review_turn.posts == [(7, state.action_scope.observed_head_sha)]


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["revoked", "wrong_head"])
async def test_review_and_comment_refuse_other_lease_failures_without_release_hint(
    review_turn, monkeypatch, change,
):
    gate = BudgetGateMiddleware(review_turn.policy)
    run = gate._run_tool_call_async
    state = review_turn.states[7]

    async def change_checkout(request, handler):
        result = await run(request, handler)
        if request.tool_call["name"] == "repo_checkout":
            assert result.status == "success", result.content
            lease = state.checkout_lease
            if change == "revoked":
                lease.revoke()
            else:
                _git(lease.path, "reset", "--hard", state.action_scope.observed_base_sha)
                assert not lease.is_active
            assert _live_scoped_pr_lease(state.action_scope, state) is None
        return result

    monkeypatch.setattr(gate, "_run_tool_call_async", change_checkout)
    results = await _invoke(_graph(
        review_turn, [_call("repo_checkout")], [_review(), _call("pr_comment", body="No blockers")], gate=gate,
    ), review_turn)
    for name in ("pr_submit_review", "pr_comment"):
        refused = results[f"{name}-7"]
        assert refused.status == "error" and "repo_checkout" not in refused.content
    assert review_turn.posts == []


@pytest.mark.asyncio
async def test_recheckout_refuses_a_new_head_without_rescoping(review_turn):
    await _invoke(_graph(review_turn, [_call("repo_checkout")], [_call("repo_cleanup")]), review_turn)
    state = review_turn.states[7]
    _git(state.action_scope.canonical_origin, "update-ref", state.action_scope.checkout_ref,
         state.action_scope.observed_base_sha)
    results = await _invoke(_graph(
        review_turn, [_call("repo_checkout", call_id="moved-head")], [_review()],
    ), review_turn)
    assert results["moved-head"].status == "error"
    assert results["pr_submit_review-7"].status == "error"
    assert review_turn.posts == [] and state.checkout_lease is None


@pytest.mark.asyncio
@pytest.mark.parametrize("released", [False, True])
async def test_checkout_rearm_requires_the_exact_released_grant(review_turn, released):
    await _invoke(_graph(review_turn, [_call("repo_checkout"), _call("repo_checkout", 8)]), review_turn)
    state = review_turn.states[7]
    lease = state.checkout_lease
    if released:
        # The cleanup callback may only re-arm the grant belonging to the
        # checkout it removed; another PR's lease is not proof for this PR.
        assert repository.cleanup_pr_checkout_lease(lease, review_state=state)
        lease = review_turn.states[8].checkout_lease
    rearm_released_pr_checkout(review_turn.auth, state, lease)
    assert review_turn.auth.scoped_pr_grants.get(
        "cultivate", state.action_scope, RepoPRAction.CHECKOUT.value,
    ) is None


@pytest.mark.asyncio
async def test_stale_cleanup_cannot_rearm_a_checkout_already_in_progress(review_turn):
    await _invoke(_graph(review_turn, [_call("repo_checkout")]), review_turn)
    state = review_turn.states[7]
    lease = state.checkout_lease
    await _invoke(_graph(review_turn, [_call("repo_cleanup")]), review_turn)
    grants = review_turn.auth.scoped_pr_grants
    assert grants.consume_checkout("cultivate", state.action_scope) is not None
    rearm_released_pr_checkout(review_turn.auth, state, lease)
    assert grants.consume_checkout("cultivate", state.action_scope) is None
