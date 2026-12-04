"""Approval requires complete, passing CI evidence at the exact reviewed head."""

from __future__ import annotations

import json
import re
from types import SimpleNamespace

import pytest

from mimir.tools.refusals import ToolPolicyRefusal
from mimir_cultivate import forge, review_guard
from mimir_cultivate.review_checks import approval_blocker
from test_forge import _runtime


_MALFORMED_CI_CASES = [
    ("null_checks", "CI checks could not be read"),
    ("list_checks", "CI checks could not be read"),
    ("null_statuses", "CI checks could not be read"),
    ("list_statuses", "CI checks could not be read"),
    ("check_missing_status", "CI check response is malformed"),
    ("check_non_string_status", "CI check response is malformed"),
    ("check_missing_name", "CI check response is malformed"),
    ("check_empty_name", "CI check response is malformed"),
    ("status_missing_state", "CI status response is malformed"),
    ("status_non_string_state", "CI status response is malformed"),
    ("status_empty_context", "CI status response is malformed"),
]


def _ci_evidence(scenario):
    check = {"name": "tests", "status": "completed", "conclusion": "success"}
    if scenario == "pending":
        check.update(status="in_progress", conclusion=None)
    if scenario == "failing":
        check["conclusion"] = "failure"
    checks = [] if scenario == "missing" else [check]
    check_data = {"check_runs": checks, "total_count": len(checks)}
    if scenario == "incomplete":
        check_data["total_count"] += 1
    if scenario == "malformed":
        del check_data["total_count"]
    status_data = {"statuses": ([{"context": "legacy", "state": "pending"}]
                                if scenario == "status_pending" else [])}
    if scenario == "null_checks":
        check_data = None
    elif scenario == "list_checks":
        check_data = []
    elif scenario == "null_statuses":
        status_data = None
    elif scenario == "list_statuses":
        status_data = []
    elif scenario == "check_missing_status":
        del check["status"]
    elif scenario == "check_non_string_status":
        check["status"] = 1
    elif scenario == "check_missing_name":
        del check["name"]
    elif scenario == "check_empty_name":
        check["name"] = ""
    elif scenario in {"status_missing_state", "status_non_string_state", "status_empty_context"}:
        status = {"context": "legacy", "state": "success"}
        if scenario == "status_missing_state":
            del status["state"]
        elif scenario == "status_non_string_state":
            status["state"] = 1
        elif scenario == "status_empty_context":
            status["context"] = ""
        status_data["statuses"] = [status]
    return check_data, status_data


@pytest.mark.parametrize("scenario,reason", _MALFORMED_CI_CASES)
def test_approval_blocker_refuses_malformed_ci(scenario, reason):
    # All other evidence is green, so skipping a malformed row would approve.
    assert approval_blocker(*_ci_evidence(scenario)) == reason


def test_approval_blocker_accepts_green_ci():
    assert approval_blocker(*_ci_evidence("green")) is None


@pytest.mark.parametrize("kind", ["checks", "status", "status_envelope"])
def test_approval_blocker_rejects_other_reported_head(kind):
    checks, statuses = _ci_evidence("green")
    if kind == "checks":
        checks["check_runs"][0]["head_sha"] = "b" * 40
    elif kind == "status":
        statuses["statuses"] = [{"context": "external", "state": "success", "sha": "b" * 40}]
    else:
        statuses["sha"] = "b" * 40
    assert "authorized head" in approval_blocker(checks, statuses, expected_head="a" * 40)


@pytest.mark.parametrize("kind,expression", [
    ("checks", 'row.get("head_sha", expected_head) != expected_head'),
    ("status", 'row.get("sha", expected_head) != expected_head'),
    ("status_envelope", 'status_data.get("sha", expected_head) != expected_head'),
])
def test_approval_reported_head_mutants(monkeypatch, kind, expression):
    import inspect
    import mimir_cultivate.review_checks as checks_module
    source = inspect.getsource(checks_module.approval_blocker)
    namespace = dict(vars(checks_module))
    exec(compile(source.replace(expression, "False", 1), "<ci-head-mutant>", "exec"), namespace)
    monkeypatch.setattr(__import__(__name__, fromlist=["x"]), "approval_blocker", namespace["approval_blocker"])
    with pytest.raises((AssertionError, TypeError)):
        test_approval_blocker_rejects_other_reported_head(kind)


def test_cli_approval_rechecks_after_review_discovery(monkeypatch):
    checks, statuses = _ci_evidence("green")
    def text(spec, args):
        if "/check-runs?" in " ".join(args):
            return json.dumps(checks)
        return json.dumps(statuses)
    monkeypatch.setattr(review_guard, "_text", text)
    monkeypatch.setattr(review_guard, "_head", lambda *a: "a" * 40)
    monkeypatch.setattr(review_guard, "_reviewer", lambda *a: "reviewer")
    def discover(*args):
        checks["check_runs"][0]["conclusion"] = "failure"
        return False
    monkeypatch.setattr(review_guard, "_matching_review_exists", discover)
    spec = review_guard.ReviewSubmission("gh", "owner/repo", 17, "APPROVED", None)
    claim = None
    try:
        with pytest.raises(ToolPolicyRefusal, match="next ordinary review event"):
            claim = review_guard.claim_review_submission(spec)
    finally:
        if claim is not None:
            claim.release()
    checks["check_runs"][0]["conclusion"] = "success"
    monkeypatch.setattr(review_guard, "_matching_review_exists", lambda *a: False)
    claim = review_guard.claim_review_submission(spec)
    assert claim
    claim.release()


def test_cli_approval_effect_verification_mutant(monkeypatch):
    import inspect
    source = inspect.getsource(review_guard.claim_review_submission)
    source = source.replace('if blocker or _head(spec, repo) != head:', "if False:", 1)
    namespace = dict(vars(review_guard))
    exec(compile(source, "<approval-snapshot-mutant>", "exec"), namespace)
    monkeypatch.setattr(review_guard, "claim_review_submission", namespace["claim_review_submission"])
    with pytest.raises((AssertionError, pytest.fail.Exception)):
        test_cli_approval_rechecks_after_review_discovery(monkeypatch)


@pytest.mark.parametrize("scenario,reason", [
    ("green", None), ("pending", "tests (in_progress)"),
    ("failing", "tests (failure)"), ("missing", "no CI checks"),
    ("read_error", "could not be read"), ("status_pending", "legacy (pending)"),
    ("incomplete", "could not be read completely"),
    ("malformed", "could not be read completely"),
    ("status_error", "could not be read"),
    *_MALFORMED_CI_CASES,
])
def test_both_approval_paths(monkeypatch, scenario, reason):
    head = "a" * 40
    check_data, status_data = _ci_evidence(scenario)
    calls = []

    def api(_spec, argv):
        calls.append(argv)
        if argv[-1] == ".head.sha":
            data = head
        elif argv[:2] == ["api", "user"]:
            data = "reviewer"
        elif argv[-1] == "--paginate":
            data = "[]"
        elif "/check-runs?" in argv[1]:
            data = json.dumps(check_data)
        elif argv[1].endswith("/status"):
            data = json.dumps(status_data)
        else:
            raise AssertionError(argv)
        failed = ((scenario == "read_error" and "/check-runs?" in argv[1])
                  or (scenario == "status_error" and argv[1].endswith("/status")))
        return SimpleNamespace(returncode=1 if failed else 0, stdout=data)

    monkeypatch.setattr(review_guard, "_run", api)
    for state in ("APPROVED", "CHANGES_REQUESTED", "COMMENTED"):
        spec = review_guard.ReviewSubmission("gh", "owner/repo", 17, state, None)
        if state == "APPROVED" and reason:
            claim = None
            try:
                with pytest.raises(ToolPolicyRefusal, match=re.escape(reason)):
                    claim = review_guard.claim_review_submission(spec)
            finally:
                # A fail-open mutation must not strand the submission lock.
                if claim is not None:
                    claim.release()
        else:
            claim = review_guard.claim_review_submission(spec)
            assert claim and claim.head == head
            claim.release()
    assert any(f"/commits/{head}/check-runs?" in " ".join(call) for call in calls)

    client = forge.GitHubForgeClient(token="test")
    monkeypatch.setattr(client, "_target", lambda scope: ("owner/repo", 17))
    monkeypatch.setattr(client, "_confirm_effect_identity", lambda scope: None)
    posts = []

    def request(method, path, **kwargs):
        if method == "POST":
            posts.append(kwargs["body"])
            return {"id": 1, "user": {"login": "reviewer"}, "state": "APPROVED"}
        if path.endswith("/pulls/17"):
            return {"head": {"sha": head}}
        if (scenario == "read_error" and "/check-runs?" in path
                or scenario == "status_error" and path.endswith("/status")):
            raise forge.ForgeError("transport failure")
        return check_data if "/check-runs?" in path else status_data

    monkeypatch.setattr(client, "_request", request)
    scope = _runtime().context.repo_pr_action_scope
    for verdict in forge.ReviewVerdict:
        if verdict == forge.ReviewVerdict.APPROVE and reason:
            with pytest.raises(forge.ForgeError, match=re.escape(reason)):
                client.submit_review(scope, verdict, "review")
        else:
            client.submit_review(scope, verdict, "review")
    assert [post["event"] for post in posts] == (
        ["APPROVE", "COMMENT", "REQUEST_CHANGES"] if not reason
        else ["COMMENT", "REQUEST_CHANGES"]
    )
    assert all(post["commit_id"] == head for post in posts)
    if reason:
        # The next ordinary review event reuses the same exact authority, but
        # consumes new CI, including recovery from missing/malformed reads.
        scenario = "green"
        check_data, status_data = _ci_evidence("green")
        claim = review_guard.claim_review_submission(
            review_guard.ReviewSubmission("gh", "owner/repo", 17, "APPROVED", None))
        assert claim
        claim.release()
        client.submit_review(scope, forge.ReviewVerdict.APPROVE, "review")
        assert posts[-1]["event"] == "APPROVE"


def test_approval_status_completeness_recovers():
    checks, statuses = _ci_evidence("green")
    statuses["total_count"] = 1
    assert "completely" in approval_blocker(checks, statuses)
    statuses["statuses"] = [{"context": "external", "state": "success"}]
    assert approval_blocker(checks, statuses) is None


def test_approval_status_completeness_mutant(monkeypatch):
    import inspect
    import mimir_cultivate.review_checks as checks_module
    source = inspect.getsource(checks_module.approval_blocker)
    namespace = dict(vars(checks_module))
    exec(compile(source.replace('"total_count" in status_data and (', "False and (", 1),
        "<status-completeness-mutant>", "exec"), namespace)
    monkeypatch.setattr(__import__(__name__, fromlist=["x"]), "approval_blocker", namespace["approval_blocker"])
    with pytest.raises((AssertionError, TypeError)):
        test_approval_status_completeness_recovers()


@pytest.mark.parametrize("boundary", ["forge", "cli"])
def test_approval_live_ci_verification_mutants(monkeypatch, boundary):
    from test_ci_live_guards import mutate
    if boundary == "forge":
        mutate(monkeypatch, forge.GitHubForgeClient, "submit_review",
            "blocker = approval_blocker(checks, statuses, expected_head=scope.observed_head_sha)",
            "blocker = None")
    else:
        monkeypatch.setattr(review_guard, "_approval_blocker", lambda *a: "")
    with pytest.raises((AssertionError, pytest.fail.Exception)):
        test_both_approval_paths(monkeypatch, "failing", "tests (failure)")


def test_forge_approval_checks_head_again_after_ci(monkeypatch):
    client = forge.GitHubForgeClient(token="test")
    monkeypatch.setattr(client, "_confirm_effect_identity", lambda scope: None)
    head, posts = ["a" * 40], []
    def request(method, path, **kwargs):
        if method == "POST":
            posts.append(kwargs["body"])
            return {"id": 1, "user": {"login": "reviewer"}, "state": "APPROVED"}
        if "/check-runs?" in path:
            return _ci_evidence("green")[0]
        if path.endswith("/status"):
            head[0] = "b" * 40
            return _ci_evidence("green")[1]
        return {"head": {"sha": head[0]}}
    monkeypatch.setattr(client, "_request", request)
    with pytest.raises(forge.ForgeError, match="operator action required"):
        client.submit_review(_runtime().context.repo_pr_action_scope, forge.ReviewVerdict.APPROVE, "review")
    assert not posts


def test_forge_approval_final_head_mutant(monkeypatch):
    import inspect
    import textwrap
    source = textwrap.dedent(inspect.getsource(forge.GitHubForgeClient.submit_review))
    clause = 'if not isinstance(live, Mapping) or not isinstance(live.get("head"), Mapping) or live["head"].get("sha") != scope.observed_head_sha:'
    before, after = source.rsplit(clause, 1)
    namespace = dict(vars(forge))
    exec(compile(before + "if False:" + after, "<approval-head-mutant>", "exec"), namespace)
    monkeypatch.setattr(forge.GitHubForgeClient, "submit_review", namespace["submit_review"])
    with pytest.raises((AssertionError, pytest.fail.Exception)):
        test_forge_approval_checks_head_again_after_ci(monkeypatch)


def test_forge_refuses_approval_after_head_moves(monkeypatch):
    client = forge.GitHubForgeClient(token="test")
    monkeypatch.setattr(client, "_confirm_effect_identity", lambda scope: None)
    calls = []

    def request(method, path, **kwargs):
        calls.append((method, path))
        return {"head": {"sha": "b" * 40}}

    monkeypatch.setattr(client, "_request", request)
    with pytest.raises(forge.ForgeError, match="head is no longer current"):
        client.submit_review(_runtime().context.repo_pr_action_scope,
                             forge.ReviewVerdict.APPROVE, "review")
    assert calls == [("GET", "/repos/owner/repo/pulls/17")]
