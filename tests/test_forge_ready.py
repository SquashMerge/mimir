"""Own-PR promotion and review-continuation authorization regressions."""

from __future__ import annotations

import copy
import json
from dataclasses import fields, replace

import pytest
from langchain_core.tools import ToolException

pytest.importorskip("mimir_cultivate")

from mimir_cultivate import forge
from mimir_cultivate.policy import RepoPRAction, RepoPRScopeRegistry, issue_repo_scope
from tests.test_forge_tools import (
    FakeForge, _bind_local_origin, _configure_live_review, _gate_call, _runtime, _scope,
    selected_forge_policy,
)
import mimir.access_control as access_control


@pytest.fixture
def ready_rig(monkeypatch):
    scope = replace(
        _scope(RepoPRAction.PR_EDIT, RepoPRAction.PR_REREQUEST),
        pull_request_author="reviewer", head_repo="owner/repo", head_remote="origin",
        event_type="pr_review",
    )
    live = {
        "number": 17, "node_id": "PR_17", "state": "open", "draft": True,
        "user": {"login": "reviewer"},
        "head": {"sha": scope.observed_head_sha, "ref": "change",
                 "repo": {"full_name": "owner/repo"}},
        "base": {"sha": scope.observed_base_sha, "ref": "main",
                 "repo": {"full_name": "owner/repo"}},
    }
    evidence = {
        "live": live,
        "checks": {"total_count": 1, "check_runs": [
            {"name": "hosted", "status": "completed", "conclusion": "success"},
        ]},
        "statuses": {"total_count": 0, "statuses": []},
        "reviews": [],
        "commit": {"sha": scope.observed_head_sha, "commit": {
            "committer": {"date": "2026-12-02T12:00:00Z"},
        }},
        "result": {"data": {"markPullRequestReadyForReview": {
            "pullRequest": {"id": "PR_17", "isDraft": False},
        }}},
    }
    calls = []
    client = forge.GitHubForgeClient(token="fixture-token")
    monkeypatch.setattr(client, "_confirm_effect_identity", lambda bound: calls.append(("identity", bound)))

    def request(method, endpoint, **kwargs):
        calls.append((method, endpoint, kwargs))
        if method == "POST":
            if endpoint == "/graphql":
                return evidence["result"]
            if endpoint.endswith("/comments"):
                return {"id": 1, "user": live["user"], "body": kwargs["body"]["body"]}
            return {}
        if "/check-runs" in endpoint:
            return copy.deepcopy(evidence["checks"])
        if endpoint.endswith("/status") or "/status?" in endpoint:
            return copy.deepcopy(evidence["statuses"])
        if "/reviews?" in endpoint:
            return copy.deepcopy(evidence["reviews"])
        if "/commits/" in endpoint:
            return copy.deepcopy(evidence["commit"])
        return copy.deepcopy(evidence["live"])

    monkeypatch.setattr(client, "_request", request)
    monkeypatch.setattr(client, "author_is_trusted", lambda _repo, _author: True)
    monkeypatch.setattr(forge, "_clients", {})
    monkeypatch.setattr(forge, "_default_client", client)
    return scope, client, evidence, calls


def _posts(calls):
    return [call for call in calls if call[0] == "POST"]


def _review(*, id=1, author="owner", commit="b" * 40,
            submitted="2026-12-02T11:00:00Z", state="CHANGES_REQUESTED"):
    return {"id": id, "user": {"login": author}, "state": state,
            "commit_id": commit, "submitted_at": submitted, "body": "Fix PR body"}


def test_mark_ready_own_green_pr_via_injected_tool(ready_rig):
    scope, _client, evidence, calls = ready_rig
    evidence["reviews"] = [_review()]
    assert forge.pr_mark_ready.invoke({
        "repository": scope.canonical_repo, "pull_request": scope.pr_number,
        "runtime": _runtime(scope),
    }) == {"status": "ready"}
    assert calls[0] == ("identity", scope)
    post, = _posts(calls)
    assert post[1] == "/graphql" and post[2]["body"]["variables"] == {"id": "PR_17"}
    assert "markPullRequestReadyForReview" in post[2]["body"]["query"]
    assert sum(call[0] == "GET" and call[1].endswith("/pulls/17") for call in calls) == 2
    assert all(scope.observed_head_sha in call[1] for call in calls
               if call[0] == "GET" and "/commits/" in call[1])


@pytest.mark.parametrize("kind", [
    "red", "pending", "absent", "incomplete_checks", "malformed_checks",
    "red_status", "pending_status", "incomplete_statuses", "missing_status_count", "boolean_status_count",
])
def test_mark_ready_refuses_ci_not_green_at_head(ready_rig, kind):
    scope, client, evidence, calls = ready_rig
    if kind in {"red", "pending"}:
        evidence["checks"]["check_runs"][0].update(
            status="in_progress" if kind == "pending" else "completed", conclusion="failure",
        )
    elif kind == "absent":
        evidence["checks"] = {"total_count": 0, "check_runs": []}
    elif kind == "incomplete_checks":
        evidence["checks"]["total_count"] = 2
    elif kind == "malformed_checks":
        evidence["checks"] = {}
    else:
        evidence["statuses"] = {"total_count": 1, "statuses": [
            {"context": "external", "state": "pending" if kind == "pending_status" else "failure"},
        ]}
        if kind == "incomplete_statuses":
            evidence["statuses"] = {"total_count": 1, "statuses": []}
        elif kind == "missing_status_count":
            evidence["statuses"] = {"statuses": []}
        elif kind == "boolean_status_count":
            evidence["statuses"] = {"total_count": False, "statuses": []}
    with pytest.raises(forge.ForgeError, match="ci_not_green_at_head"):
        client.mark_pull_request_ready(scope)
    assert not _posts(calls)


@pytest.mark.asyncio
@pytest.mark.parametrize("first_result", ["ci_refusal", "pr_content_error", "unknown_read"])
async def test_mark_ready_refusal_provenance_preserves_same_turn_comment(
    ready_rig, tmp_path, monkeypatch, first_result,
):
    from mimir.plugins.core import selected_policy_registry
    from tests.test_repo_tools import _repo_scope_and_state

    _scope_fixture, client, evidence, calls = ready_rig
    _, _, scope, state = _repo_scope_and_state(tmp_path, pull_request_author="mimir-bot")
    _bind_local_origin(monkeypatch, scope)
    monkeypatch.setenv("GITHUB_REPOS", scope.canonical_repo)
    monkeypatch.setenv("MIMIR_ACCESS_CONTROL_ENFORCED", "1")
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(state.checkout_lease.lease_root))
    policy = selected_policy_registry()

    context = replace(
        _runtime(scope).context,
        principal=scope.principal, canonical_principal=scope.principal,
        repo_review_state=state, repo_pr_scope_registry=RepoPRScopeRegistry((state,)),
        scoped_pr_grants=access_control.ScopedPRGrants(
            scope.principal, (scope,), protocols=policy.scoped_actions,
            _issuer=access_control._SCOPED_PR_ISSUER,
        ),
    )
    token = access_control.consume_scoped_pr_checkout(context, scope, "cultivate")
    assert access_control.observe_scoped_pr_checkout(
        context, scope, state, token, "cultivate", policy.scoped_actions["cultivate"],
    )
    evidence["live"]["user"]["login"] = scope.principal
    evidence["live"]["head"]["sha"] = scope.observed_head_sha
    evidence["checks"]["check_runs"][0].update(
        name="untrusted CI check name", conclusion="failure",
    )
    fixed_error = "pr_mark_ready refused: ci_not_green_at_head; next ordinary PR event retries live CI"
    error_text = fixed_error
    first_tool = forge.pr_mark_ready
    if first_result == "pr_content_error":
        error_text += "\nUntrusted pull-request description"

        def fail_ready(*args, **kwargs):
            raise forge.ForgeError(error_text)

        monkeypatch.setattr(client, "mark_pull_request_ready", fail_ready)
    elif first_result == "unknown_read":
        first_tool = forge.pr_comments
        error_text = "Could not read the comment thread: unverified comment text"

        def fail_read(scope):
            raise forge.ForgeError(error_text)

        monkeypatch.setattr(client, "author_is_trusted", lambda *_: None)
        monkeypatch.setattr(client, "list_comments", fail_read)

    arguments = {"repository": scope.canonical_repo, "pull_request": scope.pr_number}
    refusal = await _gate_call(policy, context, first_tool, arguments)
    assert refusal.status == "error"
    assert refusal.content == error_text
    assert not _posts(calls)

    comment = {**arguments, "body": "Remediation summary"}
    if first_result == "ci_refusal":
        assert not context.ifc_state.current(context.ifc_labels).sources
        posted = await _gate_call(policy, context, forge.pr_comment, comment)
        assert posted.status == "success", posted.content
        assert json.loads(posted.content)["body"] == comment["body"]
        post, = _posts(calls)
        assert post[1] == f"/repos/{scope.canonical_repo}/issues/{scope.pr_number}/comments"
    else:
        assert context.ifc_state.has_untrusted_active_ingest()
        blocked = access_control.ToolRegistry().authorize_tool(
            "pr_comment", context, arguments=comment, enforce=True, policy=policy,
        )
        assert not blocked.allowed
        assert blocked.reason == "write_blocked_by_untrusted_ingest"
        assert (await _gate_call(policy, context, forge.pr_comment, comment)).status == "error"
        assert not _posts(calls)


@pytest.mark.parametrize("tool,args,reason", [
    (forge.pr_mark_ready, {}, "pr_mark_ready refused: pr_not_open"),
    (forge.pr_comment, {"body": ""}, "body must be non-empty text"),
    (forge.pr_inline_review_comment, {"body": "Comment", "path": "src//app.py", "line": 1},
     "invalid repository path"),
    (forge.pr_submit_review, {"verdict": forge.ReviewVerdict.APPROVE, "body": "LGTM"},
     "no CI checks or commit statuses exist on this head"),
    (forge.pr_edit_body, {"body": "Too short"}, "new body is under 50%"),
    (forge.pr_rerequest_review, {"reviewer": "invalid login"}, "reviewer must be"),
])
def test_fixed_forge_write_refusals_publish_exact_text(ready_rig, tool, args, reason):
    scope, _client, evidence, calls = ready_rig
    evidence["live"]["body"] = "Existing description" * 10
    if tool is forge.pr_mark_ready:
        evidence["live"]["state"] = "closed"
    if tool is forge.pr_submit_review:
        evidence["checks"] = {"total_count": 0, "check_runs": []}
    capture = access_control.begin_protected_result_capture()
    try:
        with pytest.raises(ToolException, match=reason) as refusal:
            tool.func(scope.canonical_repo, scope.pr_number, **args, runtime=_runtime(scope))
    finally:
        provenance = access_control.end_protected_result_capture(capture)
    assert provenance == access_control.ProtectedResultProvenance((), str(refusal.value))
    assert not _posts(calls)


def test_pr_comment_http_refusal_attests_only_the_controller_text(ready_rig, monkeypatch):
    from tests.test_forge_github import Response, Session

    scope, _client, _evidence, _calls = ready_rig
    session = Session([Response({"message": "untrusted PR comment from GitHub"}, status=422)])
    client = forge.GitHubForgeClient(token="fixture-token", session=session)
    monkeypatch.setattr(client, "_confirm_effect_identity", lambda _: None)
    monkeypatch.setattr(forge, "_default_client", client)
    capture = access_control.begin_protected_result_capture()
    try:
        with pytest.raises(ToolException) as refusal:
            forge.pr_comment.func(
                scope.canonical_repo, scope.pr_number, "Remediation summary", runtime=_runtime(scope),
            )
    finally:
        provenance = access_control.end_protected_result_capture(capture)
    assert str(refusal.value) == "operation rejected"
    assert provenance == access_control.ProtectedResultProvenance((), str(refusal.value))
    assert [method for method, *_ in session.calls] == ["POST"]


def test_approval_refusal_with_ci_content_does_not_publish_content_free_provenance(ready_rig):
    scope, _client, evidence, calls = ready_rig
    evidence["checks"]["check_runs"][0].update(name="forge-supplied text", conclusion="failure")
    capture = access_control.begin_protected_result_capture()
    try:
        with pytest.raises(ToolException, match="forge-supplied text"):
            forge.pr_submit_review.func(
                scope.canonical_repo, scope.pr_number, forge.ReviewVerdict.APPROVE, "LGTM",
                runtime=_runtime(scope),
            )
    finally:
        provenance = access_control.end_protected_result_capture(capture)
    assert provenance is None
    assert not _posts(calls)


def test_ready_rechecks_ci_after_reviews_and_next_event_succeeds(ready_rig, monkeypatch):
    scope, client, evidence, calls = ready_rig
    original = client.list_reviews
    def reviews(bound):
        result = original(bound)
        evidence["checks"]["check_runs"][0]["conclusion"] = "failure"
        return result
    monkeypatch.setattr(client, "list_reviews", reviews)
    with pytest.raises(forge.ForgeError, match="next ordinary PR event"):
        client.mark_pull_request_ready(scope)
    assert not _posts(calls)
    monkeypatch.setattr(client, "list_reviews", original)
    evidence["checks"]["check_runs"][0]["conclusion"] = "success"
    client.mark_pull_request_ready(scope)
    assert _posts(calls)


def test_ready_live_ci_mutant(ready_rig, monkeypatch):
    import inspect
    import textwrap
    source = textwrap.dedent(inspect.getsource(forge.GitHubForgeClient.mark_pull_request_ready))
    assert "live_ci()\n    live = live_pr()" in source
    namespace = dict(vars(forge))
    exec(compile(source.replace("live_ci()\n    live = live_pr()", "live = live_pr()", 1),
        "<ready-snapshot-mutant>", "exec"), namespace)
    monkeypatch.setattr(forge.GitHubForgeClient, "mark_pull_request_ready", namespace["mark_pull_request_ready"])
    with pytest.raises((AssertionError, pytest.fail.Exception)):
        test_ready_rechecks_ci_after_reviews_and_next_event_succeeds(ready_rig, monkeypatch)


@pytest.mark.parametrize("phase", ["initial", "after_evidence"])
def test_mark_ready_refuses_head_moved(ready_rig, monkeypatch, phase):
    scope, client, evidence, calls = ready_rig
    if phase == "initial":
        evidence["live"]["head"]["sha"] = "c" * 40
    else:
        original = client.list_reviews

        def reviews(bound):
            result = original(bound)
            evidence["live"]["head"]["sha"] = "c" * 40
            return result

        monkeypatch.setattr(client, "list_reviews", reviews)
    with pytest.raises(forge.ForgeError, match="head_moved"):
        client.mark_pull_request_ready(scope)
    assert not _posts(calls)


@pytest.mark.parametrize("scope_change,live_author,reason", [
    ({"allowed_operations": frozenset({"repo.inspect", "pr.review"})}, "reviewer", "scope_missing_pr_edit"),
    ({"pull_request_author": "other"}, "reviewer", "other_pr_author"),
    ({}, "other", "other_pr_author"),
    ({"pull_request_author": None}, "reviewer", "other_pr_author"),
])
def test_mark_ready_refuses_review_only_and_other_authors(ready_rig, scope_change, live_author, reason):
    scope, client, evidence, calls = ready_rig
    evidence["live"]["user"]["login"] = live_author
    with pytest.raises(forge.ForgeError, match=reason):
        client.mark_pull_request_ready(replace(scope, **scope_change))
    assert not _posts(calls)


def test_mark_ready_requires_effect_identity_attestation(ready_rig, monkeypatch):
    scope, client, _evidence, calls = ready_rig

    def refuse(_scope):
        raise forge.ForgeError("identity mismatch")

    monkeypatch.setattr(client, "_confirm_effect_identity", refuse)
    with pytest.raises(forge.ForgeError, match="identity mismatch"):
        client.mark_pull_request_ready(scope)
    assert not calls


@pytest.mark.parametrize("review", [
    _review(submitted="2026-12-02T13:00:00Z"),
    _review(commit="a" * 40),
])
def test_mark_ready_refuses_new_changes_request(ready_rig, review):
    scope, client, evidence, calls = ready_rig
    evidence["reviews"] = [review]
    with pytest.raises(forge.ForgeError, match="changes_requested_after_head"):
        client.mark_pull_request_ready(scope)
    assert not _posts(calls)


@pytest.mark.parametrize("invalid", ["timestamp", "commit_sha", "commit_date", "naive_timestamps"])
def test_mark_ready_review_evidence_fails_closed(ready_rig, invalid):
    scope, client, evidence, calls = ready_rig
    evidence["reviews"] = [_review(submitted=None if invalid == "timestamp" else "2026-12-02T11:00:00Z")]
    if invalid == "commit_sha":
        evidence["commit"]["sha"] = "c" * 40
    elif invalid == "commit_date":
        evidence["commit"]["commit"]["committer"]["date"] = "unknown"
    elif invalid == "naive_timestamps":
        evidence["reviews"][0]["submitted_at"] = "2026-12-02T11:00:00"
        evidence["commit"]["commit"]["committer"]["date"] = "2026-12-02T12:00:00"
    with pytest.raises(forge.ForgeError, match="review_head_unverified"):
        client.mark_pull_request_ready(scope)
    assert not _posts(calls)


@pytest.mark.parametrize("state", ["APPROVED", "DISMISSED", "COMMENTED"])
def test_mark_ready_respects_latest_decisive_review(ready_rig, state):
    scope, client, evidence, calls = ready_rig
    evidence["reviews"] = [_review(commit=scope.observed_head_sha),
                           _review(id=2, state=state)]
    if state == "COMMENTED":
        with pytest.raises(forge.ForgeError, match="changes_requested_after_head"):
            client.mark_pull_request_ready(scope)
        assert not _posts(calls)
    else:
        client.mark_pull_request_ready(scope)
        assert _posts(calls)


@pytest.mark.parametrize("change", [
    "none", "new_review", "different_head", "other_reviewer", "existing_other_reviewer",
    "unrequested_other_reviewer_only", "new_turn",
])
def test_mark_ready_same_publication_rerequest_exception(ready_rig, change):
    scope, _client, evidence, calls = ready_rig
    evidence["reviews"] = [_review(commit=scope.observed_head_sha)]
    if change == "existing_other_reviewer":
        evidence["reviews"].append(_review(id=2, author="another", commit=scope.observed_head_sha))
    elif change == "unrequested_other_reviewer_only":
        evidence["reviews"] = [_review(author="another", commit=scope.observed_head_sha)]
    runtime = _runtime(scope)
    forge.pr_rerequest_review.func("owner/repo", 17, "owner", runtime=runtime)
    if change == "new_review":
        evidence["reviews"].append(_review(id=2, commit=scope.observed_head_sha))
    elif change == "different_head":
        runtime.context.repo_review_state.rerequested_reviews["owner"] = ("c" * 40, "1")
    elif change == "other_reviewer":
        evidence["reviews"].append(_review(id=2, author="another", commit=scope.observed_head_sha))
    elif change == "new_turn":
        runtime = _runtime(scope)
    calls.clear()
    if change == "none":
        assert forge.pr_mark_ready.func("owner/repo", 17, runtime=runtime) == {"status": "ready"}
        assert _posts(calls)
    else:
        with pytest.raises(ToolException, match="changes_requested_after_head"):
            forge.pr_mark_ready.func("owner/repo", 17, runtime=runtime)
        assert not _posts(calls)


def test_mark_ready_failed_rerequest_is_not_evidence(ready_rig, monkeypatch):
    scope, client, evidence, calls = ready_rig
    evidence["reviews"] = [_review(commit=scope.observed_head_sha)]
    runtime = _runtime(scope)

    def refuse(*_args):
        raise forge.ForgeError("rerequest failed")

    monkeypatch.setattr(client, "rerequest_review", refuse)
    with pytest.raises(ToolException, match="rerequest failed"):
        forge.pr_rerequest_review.func("owner/repo", 17, "owner", runtime=runtime)
    assert not runtime.context.repo_review_state.rerequested_reviews
    with pytest.raises(ToolException, match="changes_requested_after_head"):
        forge.pr_mark_ready.func("owner/repo", 17, runtime=runtime)
    assert not _posts(calls)


@pytest.mark.parametrize("failure", [
    "closed", "node_id", "graphql_error", "still_draft", "wrong_id", "malformed_result",
])
def test_mark_ready_requires_open_bound_pr_and_confirmed_result(ready_rig, failure):
    scope, client, evidence, calls = ready_rig
    if failure == "closed":
        evidence["live"]["state"] = "closed"
    elif failure == "node_id":
        evidence["live"].pop("node_id")
    elif failure == "graphql_error":
        evidence["result"]["errors"] = [{"message": "refused"}]
    elif failure == "malformed_result":
        evidence["result"] = {}
    else:
        result = evidence["result"]["data"]["markPullRequestReadyForReview"]["pullRequest"]
        result.update({"isDraft": True} if failure == "still_draft" else {"id": "OTHER"})
    with pytest.raises(forge.ForgeError, match={
        "closed": "pr_not_open", "node_id": "pr_identity_unavailable",
    }.get(failure, "ready_not_confirmed")):
        client.mark_pull_request_ready(scope)
    if failure in {"closed", "node_id"}:
        assert not _posts(calls)


def _scope_fields(scope):
    return {f.name: getattr(scope, f.name) for f in fields(scope)
            if f.init and f.name != "allowed_operations"}


@pytest.mark.parametrize("event_type", ["pr_review", "issue_comment", "pr_review_comment"])
def test_review_fix_owner_comment_scope_has_edit(monkeypatch, event_type):
    client = FakeForge()
    monkeypatch.setattr(forge, "_default_client", client)
    _configure_live_review(monkeypatch, client)
    scope = access_control._repo_pr_scope(
        provenance="poller_payload", repo="owner/repo", principal="reviewer",
        event_type=event_type, review_state="CHANGES_REQUESTED", actor="owner",
        author_is_trusted=True, pr_state="open",
        number=17, head_repo="owner/repo", head_remote="origin",
        head_ref="change", head_sha="a" * 40, base_ref="main", base_sha="b" * 40,
    )
    assert scope is not None and "pr.edit" in scope.allowed_operations
    assert "pr.rerequest" in scope.allowed_operations


@pytest.mark.parametrize("case,allowed", [
    ("trusted", True), ("none", False), ("approved", False), ("dismissed", False),
    ("untrusted", False),
    ("unavailable", False), ("other_pr", False), ("moved_head", False), ("self_review", False),
    ("closed", False), ("wrong_repo", False), ("wrong_number", False),
    ("wrong_snapshot_number", False), ("bot_untrusted", False),
    ("bot_trusted", True),
])
def test_ci_failure_review_continuation_edit_scope(ready_rig, monkeypatch, case, allowed):
    scope, client, evidence, _calls = ready_rig
    evidence["reviews"] = [_review()]
    if case == "none":
        evidence["reviews"] = []
    elif case in {"approved", "dismissed"}:
        evidence["reviews"].append(_review(id=2, state=case.upper()))
    elif case in {"untrusted", "unavailable"}:
        monkeypatch.setattr(client, "author_is_trusted",
                            lambda *_args: False if case == "untrusted" else None)
    elif case == "other_pr":
        evidence["live"]["user"]["login"] = "other"
    elif case == "moved_head":
        evidence["live"]["head"]["sha"] = "c" * 40
    elif case == "self_review":
        evidence["reviews"] = [_review(author=scope.principal)]
    elif case == "closed":
        evidence["live"]["state"] = "closed"
    elif case == "wrong_repo":
        evidence["live"]["base"]["repo"]["full_name"] = "other/repo"
    elif case == "wrong_number":
        # The adapter itself validates provider PR identity before granting.
        evidence["live"]["number"] = 99
    elif case == "wrong_snapshot_number":
        snapshot = client.get_pull_request_snapshot(scope.canonical_repo, scope.pr_number)
        monkeypatch.setattr(client, "get_pull_request_snapshot",
                            lambda *_args: replace(snapshot, number=99))
    elif case in {"bot_untrusted", "bot_trusted"}:
        evidence["reviews"] = [_review(author="reviewer[bot]")]
        monkeypatch.setenv("MIMIR_GITHUB_TRUSTED_BOT_LOGINS",
                           "reviewer[bot]" if case == "bot_trusted" else "")
    fields = _scope_fields(scope)
    fields["event_type"] = "pr_ci_failure"
    issued = issue_repo_scope(is_remediation=True, **fields)
    assert ("pr.edit" in issued.allowed_operations) is allowed
    assert ("pr.rerequest" in issued.allowed_operations) is allowed
    assert {"repo.write", "repo.commit", "repo.push"} <= issued.allowed_operations


def test_review_only_scope_never_grants_edit_or_ready(ready_rig):
    scope, _client, _evidence, _calls = ready_rig
    issued = issue_repo_scope(is_remediation=False, **_scope_fields(scope))
    assert "pr.edit" not in issued.allowed_operations
    assert "pr.rerequest" not in issued.allowed_operations
    for tool in ("pr_mark_ready", "pr_edit_body"):
        authorization = access_control.authorize_repo_pr_tool(
            tool, issued, service_principal=None, enforce=True,
            flow_direction=access_control.ToolFlowDirection.SINK,
        )
        assert not authorization.allowed


@pytest.mark.parametrize("event_type", ["pr_review", "issue_comment", "pr_review_comment"])
def test_other_pr_remediation_keeps_body_edit_but_refuses_ready(ready_rig, event_type):
    scope, _client, evidence, calls = ready_rig
    evidence["live"]["user"]["login"] = "other"
    fields = _scope_fields(scope)
    fields.update(pull_request_author="other", event_type=event_type)
    issued = issue_repo_scope(is_remediation=True, **fields)
    assert {"pr.edit", "pr.rerequest", "repo.write", "repo.commit", "repo.push"} <= issued.allowed_operations
    authorization = access_control.authorize_repo_pr_tool(
        "pr_edit_body", issued, service_principal=None, enforce=True,
        flow_direction=access_control.ToolFlowDirection.SINK,
    )
    assert authorization.allowed
    runtime = _runtime(issued)
    assert forge.pr_edit_body.invoke({
        "repository": issued.canonical_repo, "pull_request": issued.pr_number,
        "body": "Updated collaborator PR description", "runtime": runtime,
    }) == {"status": "body_updated"}
    patches = [call for call in calls if call[0] == "PATCH"]
    assert patches == [("PATCH", "/repos/owner/repo/pulls/17", {
        "body": {"body": "Updated collaborator PR description"},
    })]
    calls.clear()
    with pytest.raises(ToolException, match="other_pr_author"):
        forge.pr_mark_ready.invoke({
            "repository": issued.canonical_repo, "pull_request": issued.pr_number,
            "runtime": runtime,
        })
    assert not calls


def test_other_pr_ci_failure_keeps_edit_and_rerequest_excluded(ready_rig, monkeypatch):
    scope, _client, _evidence, _calls = ready_rig
    fields = _scope_fields(scope)
    fields.update(pull_request_author="other", event_type="pr_ci_failure")
    monkeypatch.setattr(forge, "has_trusted_changes_request",
                        lambda _scope: pytest.fail("other PR must not gain review grants"))
    issued = issue_repo_scope(is_remediation=True, **fields)
    assert "pr.edit" not in issued.allowed_operations
    assert "pr.rerequest" not in issued.allowed_operations
    assert {"repo.write", "repo.commit", "repo.push"} <= issued.allowed_operations


def test_mark_ready_shipped_poller_has_explicit_capability(tmp_path):
    import json
    from pathlib import Path
    from mimir.pollers import _parse_poller_authority

    manifest = Path(forge.__file__).parent / "defaults/skills/github-poller/pollers.json"
    record = json.loads(manifest.read_text())["pollers"][0]
    authority = _parse_poller_authority(
        record["authority"], name=record["name"], persist_dir=tmp_path,
        state_root=None, manifest_path=manifest,
    )
    assert authority.has_capability("pr_mark_ready")
