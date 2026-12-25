"""Approval requires complete, passing CI evidence at the exact reviewed head."""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from mimir.tools.refusals import ToolPolicyRefusal
from mimir_cultivate import forge, review_checks, review_guard
from mimir_cultivate.review_checks import (
    LocalVerifyAttestation, StarvedCIReview, approval_blocker, ci_pending_review_marker, local_verify_qualifier,
)
from mimir_cultivate.worklink.ci_gate import queued_runner_starvation_blocker
from test_ci_live_guards import mutate
from test_forge import _runtime


def test_ci_pending_marker_is_stable_and_names_one_review():
    # Submitted reviews carry this line, so its value must not change.
    marker = ci_pending_review_marker("Owner/Repo", 42, "a" * 40, "Review-Bot")
    assert marker == "ci-pending:911c29f37b59e2d0"
    # The server and the poller script can spell the names differently.
    assert ci_pending_review_marker("owner/repo", 42, "a" * 40, "review-bot") == marker
    others = {
        ci_pending_review_marker("owner/other", 42, "a" * 40, "review-bot"),
        ci_pending_review_marker("owner/repo", 43, "a" * 40, "review-bot"),
        ci_pending_review_marker("owner/repo", 42, "b" * 40, "review-bot"),
        ci_pending_review_marker("owner/repo", 42, "a" * 40, "other-bot"),
    }
    assert len(others) == 4 and marker not in others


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
    ("checks", 'row.get("head_sha", head_default) != expected_head'),
    ("status", 'row.get("sha", expected_head) != expected_head'),
    ("status_envelope", 'status_data.get("sha", head_default) != expected_head'),
])
def test_approval_reported_head_mutants(monkeypatch, kind, expression):
    mutate(monkeypatch, review_checks, "approval_decision", expression, "False")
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
    mutate(monkeypatch, review_checks, "approval_decision", '"total_count" in status_data and (', "False and (")
    with pytest.raises((AssertionError, TypeError)):
        test_approval_status_completeness_recovers()


@pytest.mark.parametrize("boundary", ["forge", "cli"])
def test_approval_live_ci_verification_mutants(monkeypatch, boundary):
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


_QUALIFIER = "d" * 40
_ATTESTATION_HEADER = "**Supervisor local-verify attestation**"
_QUALIFIER_LINE = f"- **Qualifier:** `{_QUALIFIER}`"
_VERIFY_LINE = "- **Local verify:** `./tools/verify` passed (CARGO_INCREMENTAL=0, medium lease)."


def test_existing_supervisor_report_format():
    text = (
        f"{_ATTESTATION_HEADER} (owner ruling 2026-12-16).\n\n"
        f"- **Batch qualifier:** `{_QUALIFIER}`, signed (G). Sole parent main `a507c01f`.\n"
        "- **Composition:** PR heads listed here.\n"
        "- **Local verify:** a fresh `./tools/verify` on the host Mac (CARGO_INCREMENTAL=0, medium lease). "
        "5/5 lanes (rust, tests, semantic, cohorts, checks): 6,274 nextest passed, 42 skipped. Evidence follows.\n"
    )
    assert local_verify_qualifier(text) == _QUALIFIER
    assert local_verify_qualifier(text.replace("5/5 lanes", "4/5 lanes")) is None


@pytest.mark.parametrize("old,new", [
    (_ATTESTATION_HEADER, "> " + _ATTESTATION_HEADER),
    (_QUALIFIER, _QUALIFIER[:8]),
    (_QUALIFIER_LINE, f"{_QUALIFIER_LINE}\n- **Batch qualifier:** `{'e' * 40}`"),
    (_VERIFY_LINE, ""),
    (" passed ", " failed "),
    ("CARGO_INCREMENTAL=0", "CARGO_INCREMENTAL=1"),
    ("medium lease", "small lease"),
])
def test_attestation_must_declare_passing_full_verify(old, new):
    body = f"{_ATTESTATION_HEADER}\n\n{_QUALIFIER_LINE}\n{_VERIFY_LINE}"
    assert local_verify_qualifier(body) == _QUALIFIER
    assert local_verify_qualifier(body.replace(old, new)) is None


def test_attestation_cannot_use_an_example_in_a_code_block(monkeypatch):
    body = f"{_ATTESTATION_HEADER}\n\n```markdown\n{_QUALIFIER_LINE}\n{_VERIFY_LINE}\n```"
    assert review_checks.local_verify_qualifier(body) is None
    mutate(monkeypatch, review_checks, "local_verify_qualifier",
           'list(takewhile(lambda line: line.startswith("- "), (line for line in lines[1:] if line.strip())))',
           "lines[1:]")
    with pytest.raises(AssertionError):
        assert review_checks.local_verify_qualifier(body) is None


@pytest.mark.parametrize("clause, old, new", [
    (" or not _ATTESTATION_HEADING.fullmatch(lines[0])", _ATTESTATION_HEADER, "> " + _ATTESTATION_HEADER),
    ("len(qualifiers) != 1 or ", _QUALIFIER_LINE, f"{_QUALIFIER_LINE}\n{_QUALIFIER_LINE}"),
    (" or len(verifies) != 1", _VERIFY_LINE, f"{_VERIFY_LINE}\n{_VERIFY_LINE}"),
    (" or not _VERIFY_PASSED.fullmatch(verifies[0])", " passed ", " failed "),
])
def test_attestation_parser_mutants(monkeypatch, clause, old, new):
    mutate(monkeypatch, review_checks, "local_verify_qualifier", clause, "")
    body = f"{_ATTESTATION_HEADER}\n\n{_QUALIFIER_LINE}\n{_VERIFY_LINE}".replace(old, new)
    assert local_verify_qualifier(body) is None
    # The same rejection assertion detects the permissive replacement.
    with pytest.raises(AssertionError):
        assert review_checks.local_verify_qualifier(body) is None


def _starved_ci_approval(*, updates=None, job_blocker=None, attestation=None, expected_head="a" * 40):
    head = "a" * 40
    rows = {
        name: {"name": name, "head_sha": head, "app": {"slug": "github-actions"},
               "status": state, "conclusion": conclusion}
        for name, state, conclusion in [
            ("ubuntu", "completed", "success"), ("macOS", "completed", "success"),
            ("browser", "queued", None), ("tests", "queued", None),
        ]
    }
    checks = {"check_runs": list(rows.values()), "total_count": len(rows)}
    status = {"context": "legacy", "state": "success"}
    statuses = {"sha": head, "statuses": [status], "total_count": 1}
    for target, patch in (updates or {}).items():
        targets = {**rows, "status": status, "statuses": statuses}
        targets[target].update(patch)
    if statuses["total_count"] is None:
        del statuses["total_count"]
    evidence = StarvedCIReview(
        frozenset({"ubuntu", "macOS"}), job_blocker or (lambda row: None),
        lambda: attestation or LocalVerifyAttestation(_QUALIFIER, 42),
    )
    return approval_blocker(checks, statuses, expected_head=expected_head, starved_ci=evidence)


def test_approval_blocker_allows_only_runner_starved_unfinished_checks(monkeypatch):
    observed = []
    assert _starved_ci_approval(job_blocker=lambda row: observed.append(row["name"])) is None
    assert observed == ["browser", "tests"]

    def assert_blocked():
        blocker = _starved_ci_approval(
            job_blocker=lambda row: "CI job has a runner" if row["name"] == "tests" else None,
        )
        assert blocker == "CI job has a runner"

    assert_blocked()
    mutate(monkeypatch, review_checks, "approval_decision",
           "if blocker := starved_ci.queued_job_blocker(row):",
           "if (blocker := starved_ci.queued_job_blocker(row)) and False:")
    with pytest.raises(AssertionError):
        assert_blocked()


@pytest.mark.parametrize("conclusion", ["neutral", "skipped"])
def test_completed_non_required_checks_keep_existing_passing_conclusions(conclusion):
    assert _starved_ci_approval(updates={"tests": {"status": "completed", "conclusion": conclusion}}) is None


@pytest.mark.parametrize("target,patch,reason,clause,replacement", [
    ("ubuntu", {"conclusion": "failure"}, "non-passing completed check",
     'if state != "completed" or not isinstance(conclusion, str) or conclusion not in _PASSING:',
     'if starved_ci is None and (state != "completed" or conclusion not in _PASSING):'),
    ("status", {"state": "error"}, "non-passing commit status",
     "if state not in _PASSING:", "if starved_ci is None and state not in _PASSING:"),
    ("statuses", {"total_count": None}, "could not be read completely",
     'or (starved_ci is not None and "total_count" not in status_data)', ""),
    ("macOS", {"name": "missing macOS check"}, "every configured platform",
     "if not starved_ci.required_passing_checks <= passed:", "if False:"),
    ("macOS", {"conclusion": "neutral"}, "every configured platform",
     'if starved_ci is not None and conclusion == "success":',
     "if starved_ci is not None and conclusion in _PASSING:"),
    ("ubuntu", {"app": {"slug": "other-app"}}, "every configured platform",
     'and app.get("slug") == "github-actions"', ""),
    ("browser", {"status": "in_progress"}, "every unfinished check to be queued",
     'row["status"] != "queued" or ', ""),
    ("tests", {"conclusion": "failure"}, "every unfinished check to be queued",
     ' or row.get("conclusion") is not None', ""),
    ("ubuntu", {"head_sha": None}, "check head does not match",
     'row.get("head_sha", head_default) != expected_head', "False"),
    ("statuses", {"sha": None}, "status head does not match",
     'status_data.get("sha", head_default) != expected_head', "False"),
])
def test_starved_ci_refusal_and_mutant(monkeypatch, target, patch, reason, clause, replacement):
    def assert_blocked():
        blocker = _starved_ci_approval(updates={target: patch})
        assert blocker is not None and reason in blocker

    assert_blocked()
    mutate(monkeypatch, review_checks, "approval_decision", clause, replacement)
    with pytest.raises(AssertionError):
        assert_blocked()


def test_starved_ci_requires_exact_head_and_attestation(monkeypatch):
    assert _starved_ci_approval(expected_head=None) == "CI exception requires an exact head"
    with monkeypatch.context() as patch:
        mutate(patch, review_checks, "approval_decision",
               "not isinstance(expected_head, str) or not _FULL_SHA.fullmatch(expected_head)", "False")
        with pytest.raises(AssertionError):
            assert _starved_ci_approval(expected_head=None) == "CI exception requires an exact head"
    denial = "CI exception requires a passing local verify attestation"
    assert _starved_ci_approval(attestation=denial) == denial
    mutate(monkeypatch, review_checks, "approval_decision", "if isinstance(attestation, str):", "if False:")
    with pytest.raises(AssertionError):
        assert _starved_ci_approval(attestation=denial) == denial


def test_live_runner_starvation_requires_a_verified_queue_time_at_least_the_minimum(monkeypatch):
    from mimir_cultivate.worklink import ci_gate

    now = datetime(2026, 12, 16, 17, 3, 8, tzinfo=timezone.utc)
    threshold = now - timedelta(minutes=90)
    job = {
        "status": "queued", "conclusion": None, "steps": [],
        "runner_id": 0, "runner_name": "", "created_at": threshold.isoformat(),
    }
    assert queued_runner_starvation_blocker(job, min_queued_minutes=90, now=now) is None
    job["created_at"] = (threshold + timedelta(microseconds=1)).isoformat()
    assert queued_runner_starvation_blocker(job, min_queued_minutes=90, now=now) == (
        "CI job has not been queued for the required time"
    )
    del job["created_at"]
    reason = "CI job queue time could not be verified"
    assert ci_gate.queued_runner_starvation_blocker(job, min_queued_minutes=90, now=now) == reason
    mutate(monkeypatch, ci_gate, "queued_runner_starvation_blocker", f'return "{reason}"', "return None")
    with pytest.raises(AssertionError):
        assert ci_gate.queued_runner_starvation_blocker(job, min_queued_minutes=90, now=now) == reason
