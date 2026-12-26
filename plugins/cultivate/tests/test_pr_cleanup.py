from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from types import SimpleNamespace

import pytest
from langchain.agents import create_agent
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

from mimir import access_control
from mimir.models import AuthContext
from mimir.plugins.core import policy_scope
from mimir.plugins.manager import load_plugins
from mimir.tools import budget_gate
from mimir.tools.budget_gate import BudgetGateMiddleware, _pr_cleanup_dependencies
from mimir_cultivate import forge, repository
from mimir_cultivate.policy import (
    RepoPRAction, RepoPRScopeRegistry, RepoReviewState, _REVIEW_ACTIONS, _live_scoped_pr_lease,
    rearm_released_pr_checkout,
)
from tests.test_budget_gate_and_alias import _make_request, _untainted_ifc_auth
from tests.test_pr_checkout_lease import _git, _repo_and_scope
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


def _graph(turn, *steps, gate=None):
    model = _ReviewModel(
        messages=iter([*(AIMessage(content="", tool_calls=step) for step in steps), AIMessage(content="Done")]),
        disable_streaming=True,
    )
    return create_agent(
        model, context_schema=AuthContext,
        tools=[turn.policy.tools[name].factory() for name in (
            "repo_checkout", "repo_cleanup", "repo_status", "pr_submit_review", "pr_comment",
        )],
        middleware=[gate or BudgetGateMiddleware(turn.policy)],
    )


async def _invoke(graph, turn, *, max_concurrency=None):
    with policy_scope(turn.policy):
        result = await asyncio.wait_for(
            graph.ainvoke(
                {"messages": [HumanMessage(content="Review this PR")]}, context=turn.auth,
                config={"max_concurrency": max_concurrency},
            ),
            timeout=HANG_GUARD_SECONDS,
        )
    return {msg.tool_call_id: msg for msg in result["messages"] if isinstance(msg, ToolMessage)}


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
        assert cleanup.status == "error" and "did not release the checkout" in cleanup.content
        assert state.checkout_lease.is_active and state.checkout_lease.path.exists()
        assert review_turn.posts == []
    else:
        assert events == ["review ended", "status ended", "cleanup started"]
        assert review.status == "success", review.content
        assert json.loads(cleanup.content)["removed"] is True
        assert state.checkout_lease is None
        assert review_turn.posts == [(7, state.action_scope.observed_head_sha)]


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
async def test_review_waiting_for_permission_gets_checkout_retry_hint(review_turn, monkeypatch):
    await _invoke(_graph(review_turn, [_call("repo_checkout")]), review_turn)
    gate = BudgetGateMiddleware(review_turn.policy)
    review = _review()
    request = replace(
        _make_request(review["name"], review["id"], review_turn.auth, review["args"]),
        tool=review_turn.policy.tools[review["name"]].factory(),
    )
    original = budget_gate._request_permission_async

    async def release_while_waiting(request, *args):
        if request.tool_call["name"] == "pr_submit_review":
            results = await _invoke(_graph(review_turn, [_call("repo_cleanup")]), review_turn)
            assert json.loads(results["repo_cleanup-7"].content)["removed"] is True
        return await original(request, *args)

    async def unexpected_review(_request):
        pytest.fail("review executed without a checkout")

    monkeypatch.setattr(budget_gate, "_request_permission_async", release_while_waiting)
    refused = await gate.awrap_tool_call(request, unexpected_review)
    assert refused.status == "error"
    assert "checkout for this PR was released" in refused.content
    assert "repo_checkout(repository, pull_request)" in refused.content and "repeat" in refused.content
    assert review_turn.posts == []


@pytest.mark.asyncio
@pytest.mark.parametrize("async_mode", [True, False])
async def test_cleanup_first_with_single_worker_still_runs_after_review(review_turn, async_mode):
    graph = _graph(
        review_turn, [_call("repo_checkout")], [_call("repo_cleanup"), _review()],
    )
    if async_mode:
        results = await _invoke(graph, review_turn, max_concurrency=1)
    else:
        with policy_scope(review_turn.policy):
            result = graph.invoke(
                {"messages": [HumanMessage(content="Review this PR")]},
                context=review_turn.auth, config={"max_concurrency": 1},
            )
        results = {msg.tool_call_id: msg for msg in result["messages"] if isinstance(msg, ToolMessage)}
    assert results["pr_submit_review-7"].status == "success"
    assert json.loads(results["repo_cleanup-7"].content)["removed"] is True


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
