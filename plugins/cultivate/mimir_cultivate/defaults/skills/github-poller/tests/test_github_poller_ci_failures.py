from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
import subprocess
from types import SimpleNamespace
from unittest.mock import Mock

from github_poller_test_support import poller
import pytest


SINCE = "2026-08-16T10:00:00Z"
HEAD = "a" * 40
_REAL_PR_AUTHOR_IS_TRUSTED = poller._pr_author_is_trusted
_REAL_PR_AUTHOR_TRUST = poller._pr_author_trust
_REAL_AUTHOR_IS_TRUSTED = poller._github_author_is_trusted


def test_ci_remediation_dispatch_classifies_before_editing(monkeypatch, tmp_path):
    prompts = []
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    monkeypatch.setattr(poller, "_emit", lambda prompt, **_: prompts.append(prompt))
    monkeypatch.setattr(poller, "_remediation_logs", lambda *_: "")
    poller._deliver_pr_ci(
        "o/r", _pr(), "token", "mimir-bot", [_check()], {},
        datetime(2026, 8, 16, 10, 2, tzinfo=timezone.utc),
        datetime(2026, 8, 16, 10, 0, tzinfo=timezone.utc),
    )
    prompt, = prompts
    # Since #2379 this turn is review-only triage: it classifies and requests
    # Worklink changes; it never edits or publishes the PR itself.
    assert "repo_diff(mode='base', failing_test=" in prompt
    assert "when the classifier links the failure to the PR or attests an exact repair scope" in prompt
    assert "report unrelated or insufficient evidence with `pr_comment` or operator escalation" in prompt
    assert "leave the PR unchanged" in prompt
    assert "repo_push" not in prompt and "Fix failures your changes caused" not in prompt


@pytest.fixture
def captured_emits(monkeypatch: pytest.MonkeyPatch, tmp_path) -> list[dict]:
    events: list[dict] = []
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    monkeypatch.setattr(
        poller, "_emit", lambda _prompt, **extras: events.append(extras),
    )
    return events


def _pr(author: str = "mimir-bot", *, state: str = "open", head: str = HEAD) -> dict:
    return {
        "number": 42,
        "state": state,
        "merged": False,
        "merged_at": None,
        "title": "Fix CI",
        "html_url": "https://github.com/o/r/pull/42",
        "user": {"login": author},
        "head": {"sha": head, "ref": "worklink/42", "repo": {"full_name": "o/r"}},
        "base": {"sha": "b" * 40, "ref": "main"},
    }


def _check(conclusion: str = "failure", *, completed_at: str = "2026-08-16T10:01:00Z") -> dict:
    return {
        "id": 99,
        "head_sha": HEAD,
        "name": "tests",
        "status": "completed",
        "conclusion": conclusion,
        "completed_at": completed_at,
        "html_url": "https://github.com/o/r/runs/99",
        "details_url": "https://ci.example.test/o/r/build/99",
        "external_id": "job-99",
    }


def _actions_check(run, check_id=99, job_id=101, *, conclusion="failure", **changes):
    return dict(
        _check(conclusion), id=check_id, head_sha=run["head_sha"], check_suite={"id": run["check_suite_id"]},
        details_url=f"https://github.com/o/r/actions/runs/{run['id']}/job/{job_id}",
        app={"id": 15368, "slug": "github-actions"},
    ) | changes


def _api(pr: dict, checks: list[dict], runs: list[dict] | None = None,
         *, reviews: list[dict] | None = None, timeline: list[dict] | None = None,
         historical_checks: tuple[dict, ...] = (), attempts: dict[int, int] | None = None,
         attempt_conclusions: dict[tuple[int, int], str] | None = None,
         job_checks: dict[int, tuple[int, int]] | None = None):
    def jobs():
        # Actions jobs come from each attempt's inventory; ``job_checks`` maps a
        # check ID to its (run, job) when the listed row itself is partial.
        for check in [*checks, *historical_checks]:
            url = check["details_url"]
            if check["id"] in (job_checks or {}):
                run_id, job_id = job_checks[check["id"]]
            elif not url.startswith("https://github.com/o/r/actions/runs/") or "/job/" not in url:
                continue
            else:
                run_id, job_id = map(int, url.split("/runs/")[1].split("/job/"))
            yield dict(
                id=job_id, run_id=run_id, run_attempt=(attempts or {}).get(job_id, 1),
                run_url=f"https://api.github.com/repos/o/r/actions/runs/{run_id}",
                check_run_url=f"https://api.github.com/repos/o/r/check-runs/{check['id']}",
                **{key: check[key] for key in ("head_sha", "status", "conclusion", "completed_at", "name")},
            )

    number = pr["number"]

    def fake(endpoint: str, _token: str, *, paginate=True):
        if endpoint.startswith("repos/o/r/pulls?state=open"):
            return [pr]
        if endpoint == f"repos/o/r/pulls/{number}":
            return pr
        if endpoint == f"repos/o/r/pulls/{number}/reviews":
            return reviews or []
        if endpoint == "repos/o/r/issues/42/timeline?per_page=100":
            return timeline or []
        check_path = f"repos/o/r/commits/{pr['head']['sha']}/check-runs?"
        if endpoint == check_path + "per_page=100":
            assert paginate
            return {"check_runs": checks, "total_count": len(checks)}
        if endpoint == check_path + "filter=all&per_page=100":
            assert not paginate
            return {"check_runs": [*checks, *historical_checks],
                    "total_count": len(checks) + len(historical_checks)}
        if endpoint == f"repos/o/r/commits/{pr['head']['sha']}/status":
            return {"statuses": []}
        if endpoint == f"repos/o/r/actions/runs?head_sha={pr['head']['sha']}&per_page=100":
            return {"workflow_runs": runs or [], "total_count": len(runs or [])}
        if endpoint.startswith("repos/o/r/actions/jobs/"):
            assert not paginate
            return next(job for job in jobs() if str(job["id"]) == endpoint.rsplit("/", 1)[1])
        for run in runs or []:
            path = f"repos/o/r/actions/runs/{run['id']}"
            if endpoint == path:
                return run
            if endpoint.startswith(f"{path}/attempts/") and "/jobs" not in endpoint:
                # Each attempt keeps its own record; only the latest is the run's.
                attempt = int(endpoint.rsplit("/", 1)[1])
                if attempt == run["run_attempt"]:
                    return run
                conclusions = {job["conclusion"] for job in jobs()
                               if job["run_id"] == run["id"] and job["run_attempt"] == attempt}
                return dict(run, run_attempt=attempt, conclusion=(attempt_conclusions or {}).get(
                    (run["id"], attempt), "failure" if conclusions & {"failure", "timed_out"} else "success",
                ))
            if endpoint.startswith(f"{path}/attempts/"):
                attempt = int(endpoint.split("/attempts/")[1].split("/")[0])
                rows = [job for job in jobs() if job["run_id"] == run["id"] and job["run_attempt"] == attempt]
                return {"jobs": rows, "total_count": len(rows)}
        raise AssertionError(endpoint)

    return fake


def _owned_api(conclusion="failure", *, completed_at="2026-08-16T10:01:00Z"):
    run = _run(conclusion=conclusion)
    check = _actions_check(run, conclusion=conclusion)
    check["completed_at"] = completed_at
    return _api(_pr(), [check], [run])


def _deferred_review(**changes):
    return {
        "user": {"login": "mimir-bot"}, "commit_id": HEAD,
        "state": "COMMENTED", "submitted_at": SINCE, **changes,
    }


@pytest.mark.parametrize("conclusion", ["success", "failure", "neutral", "skipped"])
@pytest.mark.parametrize("request_cleared", [False, True])
def test_deferred_review_resumes_once_when_checks_conclude(
    monkeypatch, tmp_path, capsys, conclusion, request_cleared,
):
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    pr = _pr("contributor")
    pr["requested_reviewers"] = [] if request_cleared else [{"login": "mimir-bot"}]
    checks = [dict(_check(), status="in_progress", conclusion=None)]
    timeline = [{"event": "review_requested", "requested_reviewer": {"login": "mimir-bot"},
                 "created_at": "2026-08-16T09:00:00Z"}]
    monkeypatch.setattr(poller, "_gh_api", _api(
        pr, checks, reviews=[_deferred_review()], timeline=timeline,
    ))
    _, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", {})
    assert capsys.readouterr().out == ""
    assert "42:review_ci" not in cursor

    checks[:] = [_check(conclusion)]
    _, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", cursor)
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    prompts = [e for e in events if e.get("reason") == "checks_concluded"]
    assert len(prompts) == 1
    event = prompts[0]
    assert event["event_type"] == "pr_checks_completed"
    assert "prompt" in event and "signal" not in event
    assert "CI follow-up" in event["prompt"]
    assert ("approve without a full re-review" if conclusion != "failure" else "Request changes") in event["prompt"]
    assert "This is a review-only turn" in event["prompt"]
    assert all(tool not in event["prompt"] for tool in ("repo_commit", "repo_push", "pr_edit_body"))
    assert event["head_sha"] == HEAD
    assert event["requested_reviewer"] == "mimir-bot"
    assert event["dedup_scope"] == "head_sha,reviewer,failed_checks"
    assert cursor["42:review_ci"]["completed_reviews"] == [event["delivery_key"]]
    for hours in (1, 24):
        poller._check_pr_ci_failures(
            "o/r", SINCE, "token", "mimir-bot", json.loads(json.dumps(cursor)),
            now=datetime(2026, 8, 16, 10, 2, tzinfo=timezone.utc) + timedelta(hours=hours),
        )
        assert "checks_concluded" not in capsys.readouterr().out


@pytest.mark.parametrize("state", ["APPROVED", "CHANGES_REQUESTED"])
@pytest.mark.parametrize("running", [False, True])
def test_terminal_review_does_not_resume_for_ci(monkeypatch, captured_emits, state, running):
    pr = _pr("contributor")
    pr["requested_reviewers"] = [{"login": "mimir-bot"}]
    check = dict(_check("success"), status="in_progress") if running else _check("success")
    monkeypatch.setattr(poller, "_gh_api", _api(
        pr, [check], reviews=[_deferred_review(), _deferred_review(
            state=state, submitted_at="2026-08-16T10:01:00Z",
        )],
    ))
    count, _ = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", {})
    assert count == 0 and captured_emits == []


@pytest.mark.parametrize("review_kind", ["ci_only", "code_finding", "wrong_marker",
                                         "wrong_head_cursor", "approved_with_marker"])
def test_failed_ci_review_resumes_only_its_own_ci_only_request_on_green(
    monkeypatch, tmp_path, capsys, review_kind,
):
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    pr = _pr("contributor")
    checks = [_check()]
    reviews = [_deferred_review()]
    monkeypatch.setattr(poller, "_gh_api", _api(pr, checks, reviews=reviews))

    count, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", {})
    first = [json.loads(line) for line in capsys.readouterr().out.splitlines()
             if '"event_type": "pr_checks_completed"' in line]
    assert count == 2 and len(first) == 1  # The external failure signal is independent.
    assert "Request changes" in first[0]["prompt"]
    marker = cursor["42:review_ci"]["ci_failure_marker"]
    assert marker == "ci-only:" + hashlib.sha256(first[0]["delivery_key"].encode()).hexdigest()[:16]
    assert marker in first[0]["prompt"]
    assert first[0]["delivery_key"] not in first[0]["prompt"]
    assert '99:2026-08-16T10:01:00Z:failure' in first[0]["delivery_key"]

    reviews.append(_deferred_review(
        state="APPROVED" if review_kind == "approved_with_marker" else "CHANGES_REQUESTED",
        submitted_at="2026-08-16T10:01:30Z",
        body=(marker if review_kind in {"ci_only", "wrong_head_cursor", "approved_with_marker"}
              else "CI failed, and there is a code finding" if review_kind == "code_finding"
              else "CI-only follow-up [unrelated]"),
    ))
    checks[:] = [_check(completed_at="2026-08-16T10:02:00Z")]
    count, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", cursor)
    red_events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert not [e for e in red_events if e.get("reason") == "checks_concluded"]
    assert cursor["42:review_ci"]["ci_failure_marker"] == marker

    checks[:] = [_check("success", completed_at="2026-08-16T10:04:00Z")]
    if review_kind == "wrong_head_cursor":
        cursor["42:review_ci"]["head_sha"] = "c" * 40
    count, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", cursor)
    followups = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    if review_kind != "ci_only":
        assert count == 0 and not [e for e in followups if e.get("reason") == "checks_concluded"]
        return
    green = [e for e in followups if e.get("reason") == "checks_concluded"]
    assert count == 1 and len(green) == 1
    assert "CI is green; approve without a full re-review" in green[0]["prompt"]
    assert green[0]["delivery_key"] != first[0]["delivery_key"]
    assert green[0]["delivery_key"] in cursor["42:review_ci"]["completed_reviews"]
    assert cursor["42:review_ci"]["ci_failure_marker"] is None

    count, cursor = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", json.loads(json.dumps(cursor)),
    )
    assert count == 0 and capsys.readouterr().out == ""


@pytest.mark.parametrize("review_state", ["CHANGES_REQUESTED", "COMMENTED"])
@pytest.mark.parametrize("rerun", ["green", "sibling_failed", "missing_job_inventory"])
def test_owned_review_followup_uses_proven_effective_checks(
    monkeypatch, tmp_path, capsys, review_state, rerun,
):
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    monkeypatch.setattr(poller, "_remediation_logs", lambda *_: "")
    pr = _pr()
    run = _run(conclusion="failure" if rerun == "sibling_failed" else "success", run_attempt=2)
    historical = [_actions_check(run, name="superseded tests")]
    if rerun == "sibling_failed":
        historical.append(_actions_check(run, 98, 100, name="unrerun sibling"))
    successor = _actions_check(run, 105, 107, name="superseded tests", conclusion="success")
    marker = "ci-only:verified-previous-review"
    prior = {"42:review_ci": {"head_sha": HEAD, "ci_failure_marker": marker, "completed_reviews": []}}
    read = _api(pr, [successor], [run], reviews=[_deferred_review(state=review_state, body=marker)],
                historical_checks=tuple(historical), attempts={107: 2})

    missing = [rerun == "missing_job_inventory"]

    def fake(endpoint, token, *, paginate=True):
        if missing[0] and endpoint.endswith("/attempts/2/jobs?per_page=100"):
            return {"jobs": [], "total_count": 0}
        return read(endpoint, token, paginate=paginate)

    monkeypatch.setattr(poller, "_gh_api", fake)
    _, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", prior)
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    if missing[0]:
        # The listed successor has no job in its attempt's inventory. Neither
        # the hint nor the follow-up is proven: hold the window and cursors.
        assert events == [] and cursor["_last_checked"] == SINCE
        assert cursor["42:review_ci"] == prior["42:review_ci"]
        missing[0] = False
        _, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", cursor)
        events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    [hint] = [event for event in events if event["event_type"] == "pr_ci_failure"]
    assert hint["source_version"] == poller.remediation_check_version(historical)
    followups = [event["prompt"] for event in events if event["event_type"] == "pr_checks_completed"]
    if rerun in {"green", "missing_job_inventory"}:
        [prompt] = followups
        assert "CI is green; approve without a full re-review" in prompt
    elif rerun == "sibling_failed" and review_state == "COMMENTED":
        [prompt] = followups
        assert "Request changes naming failed checks (unrerun sibling)" in prompt
        assert "superseded tests" not in prompt
    else:
        assert not followups
        assert cursor["42:review_ci"] == prior["42:review_ci"]


def _external_check(check_id=77, *, conclusion="success", completed_at="2026-08-16T10:03:00Z", **changes):
    """A check from another GitHub App: never an Actions job, never in a job inventory."""
    return dict(
        id=check_id, head_sha=HEAD, name="codecov/patch", status="completed", conclusion=conclusion,
        completed_at=completed_at, html_url=f"https://github.com/o/r/runs/{check_id}",
        details_url=f"https://codecov.example.test/o/r/pull/42?check={check_id}",
        app={"id": 254, "slug": "codecov"}, check_suite={"id": 9000},
    ) | changes


@pytest.mark.parametrize("review_state", ["CHANGES_REQUESTED", "COMMENTED"])
@pytest.mark.parametrize("external", ["green", "failed", "replaced", "re_requested", "pending", "unidentified"])
def test_owned_review_followup_keeps_external_checks_in_review_status_only(
    monkeypatch, tmp_path, capsys, review_state, external,
):
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    monkeypatch.setattr(poller, "_remediation_logs", lambda *_: "")
    pr = _pr()
    run = _run(conclusion="success", run_attempt=2)
    historical = [_actions_check(run, name="superseded tests")]
    successor = _actions_check(run, 105, 107, name="superseded tests", conclusion="success")
    others = {
        "green": [_external_check()],
        "failed": [_external_check(conclusion="failure")],
        # A re-requested external check is current only by a strictly later
        # completion; an equal completion leaves its current state unproven.
        "replaced": [_external_check(conclusion="failure"), _external_check(78, completed_at="2026-08-16T10:04:00Z")],
        "re_requested": [_external_check(conclusion="failure"), _external_check(78)],
        # A pending replacement leaves the review status open, not the hint.
        "pending": [_external_check(conclusion="failure"),
                    _external_check(78, status="in_progress", conclusion=None, completed_at=None)],
        "unidentified": [_external_check(app=None)],
    }[external]
    marker = "ci-only:verified-previous-review"
    prior = {"42:review_ci": {"head_sha": HEAD, "ci_failure_marker": marker, "completed_reviews": []}}
    monkeypatch.setattr(poller, "_gh_api", _api(
        pr, [successor, *others], [run], reviews=[_deferred_review(state=review_state, body=marker)],
        historical_checks=tuple(historical), attempts={107: 2},
    ))
    _, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", prior)
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    hints = [event for event in events if event["event_type"] == "pr_ci_failure"]
    followups = [event["prompt"] for event in events if event["event_type"] == "pr_checks_completed"]
    if external == "unidentified":
        # Without a positive app identity the row is neither a job nor an
        # external check. Nothing is decided; the window and cursors hold.
        assert events == [] and cursor["_last_checked"] == SINCE
        assert cursor["42:review_ci"] == prior["42:review_ci"]
        return
    # An external check never becomes an Actions remediation hint.
    [hint] = hints
    assert [row["id"] for row in hint["failed_checks"]] == [99]
    assert hint["source_version"] == poller.remediation_check_version(historical)
    if external in {"green", "replaced"}:
        # A complete external green check does not block the CI-only follow-up.
        [prompt] = followups
        assert "CI is green; approve without a full re-review" in prompt
    elif external == "failed" and review_state == "COMMENTED":
        # Its existing review-status role: a failed external check is named.
        [prompt] = followups
        assert "Request changes naming failed checks (codecov/patch)" in prompt
        assert "superseded tests" not in prompt
    else:
        assert not followups
        assert cursor["42:review_ci"] == prior["42:review_ci"]


@pytest.mark.parametrize("case", [
    "control", "earlier_control", "cancelled_selective_rerun", "startup_failure_run",
    "earlier_attempt_wrong_id", "earlier_attempt_wrong_number", "earlier_attempt_running",
    "earlier_attempt_other_repo", "earlier_attempt_bad_conclusion", "earlier_attempt_other_suite",
    "latest_attempt_contradicts_run", "duplicate_check_link", "locator_mismatch", "running_job_in_completed_run",
    "unlisted_job_locator", "external_no_slug", "external_no_app_id", "external_no_name", "external_no_completion",
    "malformed_row_without_failure", "malformed_run_without_failure", "failed_run_without_failed_row",
    "newest_run_without_jobs",
])
def test_owned_ci_discovery_binds_rows_only_through_the_job_inventory(monkeypatch, tmp_path, capsys, case):
    """Hints come from the server's own CI proof gate; anything unproven defers."""
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    run = _run(conclusion="failure")
    runs = [run]
    failing = _actions_check(run)
    checks = [failing]
    historical = ()
    attempts = None
    attempt_conclusions = None
    expected = [99]
    if case.startswith("earlier_") or case == "cancelled_selective_rerun":
        # Attempt 1 failed; attempt 2 reran "tests" only. The run ID is shared.
        sibling = _actions_check(run, 98, 100, name="lint")
        historical = (failing, sibling)
        rerun_conclusion = "cancelled" if case == "cancelled_selective_rerun" else "success"
        run.update(run_attempt=2, conclusion="cancelled" if case == "cancelled_selective_rerun" else "failure")
        checks = [_actions_check(run, 105, 107, conclusion=rerun_conclusion)]
        attempts = {107: 2}
        # The selective rerun was cancelled; attempt 1 itself was not.
        attempt_conclusions = {(50, 1): "failure"}
        expected = [99, 98]
    elif case == "unlisted_job_locator":
        checks.append(dict(_external_check(), details_url="https://github.com/o/r/actions/runs/50/job/999"))
    elif case.startswith("external_"):
        external = _external_check()
        if case == "external_no_slug":
            external["app"] = {"id": 254}
        elif case == "external_no_app_id":
            external["app"] = {"slug": "codecov"}
        else:
            external[{"external_no_name": "name", "external_no_completion": "completed_at"}[case]] = None
        checks.append(external)
    elif case in {"malformed_row_without_failure", "malformed_run_without_failure"}:
        run["conclusion"] = failing["conclusion"] = "success"
        if case == "malformed_row_without_failure":
            checks.append(dict(_external_check(), status=None))
        else:
            runs.append(_run(51, conclusion="success", head_sha="c" * 40, workflow_id=8))
    elif case == "failed_run_without_failed_row":
        # "tests" is in the job inventory but missing from the check listing; a
        # hint built from the listed "lint" failure alone would be unproven.
        historical = (failing,)
        checks = [_actions_check(run, 98, 100, name="lint"), _external_check()]
    elif case == "startup_failure_run":
        runs.append(_run(60, conclusion="startup_failure", workflow_id=9))
    elif case == "newest_run_without_jobs":
        runs.append(_run(60, conclusion="startup_failure"))  # Same workflow, no slot successor.
    elif case == "running_job_in_completed_run":
        # The run completed failed; one of its listed jobs claims to still run.
        failing.update(status="in_progress", conclusion=None, completed_at=None)
        checks.append(_actions_check(run, 98, 100, name="lint"))
    elif case == "duplicate_check_link":
        checks.append(_external_check())  # Room in the row bound for a second job.
    read = _api(_pr(), checks, runs, historical_checks=historical, attempts=attempts,
                attempt_conclusions=attempt_conclusions)
    hidden = case == "failed_run_without_failed_row"

    def fake(endpoint, token, *, paginate=True):
        data = read(endpoint, token, paginate=paginate)
        if hidden and "/check-runs?" in endpoint:
            return {"check_runs": checks, "total_count": len(checks)}
        if endpoint == "repos/o/r/actions/runs/50/attempts/1":
            data = dict(data)
            if case == "earlier_attempt_wrong_id":
                data["id"] = 51
            elif case == "earlier_attempt_wrong_number":
                data["run_attempt"] = 3
            elif case == "earlier_attempt_running":
                data.update(status="in_progress", conclusion=None)
            elif case == "earlier_attempt_other_repo":
                data["repository"] = {"full_name": "o/other"}
            elif case == "earlier_attempt_bad_conclusion":
                data["conclusion"] = "unknown"
            elif case == "earlier_attempt_other_suite":
                data["check_suite_id"] += 1
            elif case == "latest_attempt_contradicts_run":
                data["conclusion"] = "success"
        elif endpoint == "repos/o/r/actions/runs/50/attempts/1/jobs?per_page=100" and case in {
            "duplicate_check_link", "locator_mismatch", "unlisted_job_locator",
        }:
            job = data["jobs"][0]
            if case == "unlisted_job_locator":
                # No attempt lists job 999, whatever the external row's URL says.
                data = {"jobs": [row for row in data["jobs"] if row["id"] != 999], "total_count": 1}
            elif case == "duplicate_check_link":
                # A second job claiming the same check run, listed first.
                data = {"jobs": [dict(job, id=103, name="tests (twin)"), job], "total_count": 2}
            else:
                # The row's job locator and the inventory disagree.
                data = {"jobs": [dict(job, id=103)], "total_count": 1}
        return data

    monkeypatch.setattr(poller, "_gh_api", fake)
    prior = {"42": {"head_sha": HEAD, "delivery_key": "older", "emitted_at": SINCE}}
    _, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", prior)
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    hints = [event for event in events if event.get("event_type") == "pr_ci_failure"]
    if case in {"control", "earlier_control", "cancelled_selective_rerun", "startup_failure_run"}:
        # Every attempt-1 failure is a hint unless attempt 1 itself was
        # cancelled. A run that started no job is positively empty.
        [hint] = hints
        assert [row["id"] for row in hint["failed_checks"]] == expected
        assert cursor["_last_checked"] != SINCE
    else:
        # Not proven: no hint, and the window and repair cursor are retained.
        assert hints == [] and cursor["_last_checked"] == SINCE and cursor["42"] == prior["42"]


def test_external_notice_defers_when_listings_disagree(monkeypatch, tmp_path, capsys):
    # The all-attempts listing and job inventory agree with each other, but
    # GitHub's default listing shows a failure neither contains. Whether it
    # belongs to the cancelled run is unproven, so nothing is decided.
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    cancelled = _run()
    check = _actions_check(cancelled)
    read = _api(_pr("contributor"), [check], [cancelled])

    def fake(endpoint, token, *, paginate=True):
        if "filter=all" in endpoint:
            return {"check_runs": [], "total_count": 0}
        if endpoint.endswith("/attempts/1/jobs?per_page=100"):
            return {"jobs": [], "total_count": 0}
        return read(endpoint, token, paginate=paginate)

    monkeypatch.setattr(poller, "_gh_api", fake)
    monkeypatch.setattr(poller, "_rerun_infrastructure_jobs", Mock(return_value=True))
    monkeypatch.setattr(poller, "_trusted_pr", lambda *a, **kw: True)
    _, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", {})
    assert '"signal": "pr_ci_failure_external"' not in capsys.readouterr().out
    assert cursor["_last_checked"] == SINCE and "42" not in cursor


def test_external_notice_keeps_failure_from_an_uncancelled_attempt(monkeypatch, tmp_path, capsys):
    # Another author's PR: attempt 1 failed "lint" and "tests"; a selective
    # rerun of "tests" was then cancelled. The run's latest conclusion is
    # cancelled, but "lint" failed in attempt 1, which was not.
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    run = _run(conclusion="cancelled", run_attempt=2)
    lint = _actions_check(run, 98, 100, name="lint")
    tests = _actions_check(run, 99, 101)
    rerun = _actions_check(run, 105, 107, conclusion="cancelled")
    read = _api(_pr("contributor"), [lint, rerun], [run], historical_checks=(tests,),
                attempts={107: 2}, attempt_conclusions={(50, 1): "failure"})
    monkeypatch.setattr(poller, "_gh_api", read)
    monkeypatch.setattr(poller, "_rerun_infrastructure_jobs", Mock(return_value=True))
    monkeypatch.setattr(poller, "_trusted_pr", lambda *a, **kw: True)
    _, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", {})
    [notice] = [json.loads(line) for line in capsys.readouterr().out.splitlines()
                if '"signal": "pr_ci_failure_external"' in line]
    assert [row["id"] for row in notice["failed_checks"]] == [98]
    assert cursor["_last_checked"] != SINCE


def test_new_failed_check_snapshot_gets_a_new_followup_for_deferred_review(
    monkeypatch, tmp_path, capsys,
):
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    pr = _pr("contributor")
    checks = [_check()]
    monkeypatch.setattr(poller, "_gh_api", _api(pr, checks, reviews=[_deferred_review()]))
    _, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", {})
    capsys.readouterr()
    checks[0]["completed_at"] = "2026-08-16T10:05:00Z"
    _, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", cursor)
    followups = [json.loads(line) for line in capsys.readouterr().out.splitlines()
                 if '"event_type": "pr_checks_completed"' in line]
    assert len(followups) == 1
    assert len(cursor["42:review_ci"]["completed_reviews"]) == 2
    _, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", cursor)
    assert "checks_concluded" not in capsys.readouterr().out


@pytest.mark.parametrize("conclusion", ["success", "failure"])
def test_legacy_completion_baselines_current_snapshot_without_reemitting(
    monkeypatch, tmp_path, capsys, conclusion,
):
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    pr = _pr("contributor")
    checks = [_check(conclusion)]
    monkeypatch.setattr(poller, "_gh_api", _api(pr, checks, reviews=[_deferred_review()]))
    legacy = f"o/r:42:{HEAD}:mimir-bot:review_ci_completed"
    other = f"o/r:42:{'c' * 40}:mimir-bot:review_ci_completed"
    cursor = {"42:review_ci": {
        "completed_reviews": [legacy, other], "head_sha": HEAD,
        "rerun_attempted": True, "rerun_ok": False,
    }}
    _, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", cursor)
    assert "checks_concluded" not in capsys.readouterr().out
    entry = cursor["42:review_ci"]
    assert legacy not in entry["completed_reviews"]
    assert other in entry["completed_reviews"]
    assert len(entry["completed_reviews"]) == 2
    assert entry["rerun_attempted"] is True and entry["rerun_ok"] is False

    # Persist/reload the migrated cursor: an unchanged observation stays quiet.
    monkeypatch.setattr(poller, "CURSOR_FILE", tmp_path / "cursor.json")
    poller._save_cursor({"pr_ci_failures": {"o/r": cursor}})
    restored = poller._load_cursor()["pr_ci_failures"]["o/r"]
    _, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", restored)
    assert capsys.readouterr().out == ""

    # A later failure snapshot is new work, not covered forever by the old key.
    checks[:] = [_check(completed_at="2026-08-16T10:05:00Z")]
    _, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", cursor)
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    followups = [e for e in events if e.get("reason") == "checks_concluded"]
    assert len(followups) == 1
    assert followups[0]["delivery_key"] in cursor["42:review_ci"]["completed_reviews"]
    poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", cursor)
    assert capsys.readouterr().out == ""


@pytest.mark.parametrize("component", ["repo", "number", "head", "reviewer"])
def test_unrelated_legacy_completion_does_not_suppress_followup(
    monkeypatch, captured_emits, component,
):
    parts = {"repo": "o/r", "number": 42, "head": HEAD, "reviewer": "mimir-bot"}
    parts[component] = {"repo": "other/repo", "number": 43, "head": "c" * 40,
                        "reviewer": "other-bot"}[component]
    legacy = (f"{parts['repo']}:{parts['number']}:{parts['head']}:"
              f"{parts['reviewer']}:review_ci_completed")
    monkeypatch.setattr(poller, "_gh_api", _api(
        _pr("contributor"), [_check("success")], reviews=[_deferred_review()],
    ))
    count, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", {
        "42:review_ci": {"completed_reviews": [legacy], "head_sha": HEAD},
    })
    assert count == 1 and len(captured_emits) == 1
    assert legacy in cursor["42:review_ci"]["completed_reviews"]


def test_completion_dedup_is_per_head_and_reviewer(monkeypatch, captured_emits):
    pr = _pr("contributor")
    reviews = [_deferred_review()]
    checks = [_check("success")]
    api = _api(pr, checks, reviews=reviews)
    monkeypatch.setattr(poller, "_gh_api", api)
    cursor = {}
    for head, reviewer in [(HEAD, "mimir-bot"), ("c" * 40, "mimir-bot"),
                           ("c" * 40, "another-bot"), (HEAD, "mimir-bot")]:
        pr["head"]["sha"] = head
        checks[0]["head_sha"] = head
        pr["requested_reviewers"] = [{"login": reviewer}]
        reviews[:] = [_deferred_review(commit_id=head, user={"login": reviewer})]
        _, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", reviewer, cursor)
    assert len(captured_emits) == 3
    assert len({e["delivery_key"] for e in captured_emits}) == 3
    assert len(cursor["42:review_ci"]["completed_reviews"]) == 3

    # An incomplete next poll must not forget that these heads were delivered.
    monkeypatch.setattr(poller, "_gh_api", lambda endpoint, token: (
        None if "/check-runs?" in endpoint else api(endpoint, token)
    ))
    _, preserved = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", cursor)
    assert preserved["42:review_ci"] == cursor["42:review_ci"]
    monkeypatch.setattr(poller, "_gh_api", api)
    poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", preserved)
    assert len(captured_emits) == 3


@pytest.mark.parametrize("reason", ["wrong_head", "wrong_reviewer", "workflow_running",
                                          "check_unknown", "malformed_check", "incomplete_checks", "draft", "no_checks",
                                          "check_wrong_head", "status_wrong_head", "run_wrong_head"])
def test_deferred_review_completion_requires_evidence(monkeypatch, captured_emits, reason):
    pr = _pr("contributor")
    pr["requested_reviewers"] = [{"login": "mimir-bot"}]
    if reason == "draft":
        pr["draft"] = True
    review = _deferred_review()
    if reason == "wrong_head":
        review["commit_id"] = "c" * 40
    if reason == "wrong_reviewer":
        review["user"] = {"login": "someone-else"}
    checks = [_check("success")]
    if reason == "no_checks":
        checks = []
    if reason == "check_unknown":
        checks[0]["conclusion"] = None
    if reason == "malformed_check":
        checks = [None]
    if reason == "check_wrong_head":
        checks[0]["head_sha"] = "c" * 40
    runs = [_run(status="in_progress", conclusion=None)] if reason == "workflow_running" else []
    if reason == "run_wrong_head":
        runs = [dict(_run(), head_sha="c" * 40)]
    api = _api(pr, checks, runs, reviews=[review])
    monkeypatch.setattr(poller, "_gh_api", lambda endpoint, token: (
        {"check_runs": checks, "total_count": 2}
        if reason == "incomplete_checks" and "/check-runs?" in endpoint else
        {"sha": "c" * 40, "statuses": []}
        if reason == "status_wrong_head" and endpoint.endswith("/status") else api(endpoint, token)
    ))
    count, _ = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", {})
    assert count == 0 and captured_emits == []


def test_followup_waits_for_commit_status_and_restart_preserves_dedupe(monkeypatch, capsys, tmp_path):
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    pr = _pr("contributor")
    api = _api(pr, [_check("success")], reviews=[_deferred_review()])
    status = {"statuses": [{"context": "legacy", "state": "pending"}]}
    monkeypatch.setattr(poller, "_gh_api", lambda endpoint, token: (
        status if endpoint.endswith("/status") else api(endpoint, token)
    ))
    _, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", {})
    assert capsys.readouterr().out == ""
    status["statuses"][0]["state"] = "success"
    count, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", cursor)
    assert count == 1
    assert "approve without a full re-review" in capsys.readouterr().out
    monkeypatch.setattr(poller, "CURSOR_FILE", tmp_path / "cursor.json")
    poller._save_cursor({"pr_ci_failures": {"o/r": cursor}})
    restored = poller._load_cursor()["pr_ci_failures"]["o/r"]
    count, _ = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", restored)
    assert count == 0 and capsys.readouterr().out == ""


def test_commit_status_only_ci_can_resume_a_withheld_review(monkeypatch, capsys):
    pr = _pr("contributor")
    api = _api(pr, [], reviews=[_deferred_review()])
    monkeypatch.setattr(poller, "_gh_api", lambda endpoint, token: (
        {"statuses": [{"context": "legacy", "state": "success"}]}
        if endpoint.endswith("/status") else api(endpoint, token)
    ))
    count, _cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", {})
    assert count == 1
    assert "approve without a full re-review" in capsys.readouterr().out


@pytest.mark.parametrize("failure,log", [
    ("startup_failure", "CI log limitation: unavailable"),
    ("failure", "registry toomanyrequests"),
    ("failure", "registry HTTP 429"),
])
def test_infrastructure_rerun_is_capped_per_head(monkeypatch, captured_emits, failure, log):
    pr = _pr("contributor")
    checks = [dict(_check(failure), details_url="https://github.com/o/r/actions/runs/21/job/4")]
    reviews = [_deferred_review()]
    monkeypatch.setattr(poller, "_gh_api", _api(pr, checks, reviews=reviews))
    attempts = []
    monkeypatch.setattr(poller, "_rerun_infrastructure_jobs", lambda *args: attempts.append(args) or True)
    monkeypatch.setattr(poller, "_remediation_logs", lambda *args: "\n" + log)
    count, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", {})
    assert count == 0 and len(attempts) == 1
    assert cursor["42:review_ci"]["rerun_attempted"] is True
    count, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", cursor)
    assert len(attempts) == 1
    assert count == 0
    checks[0]["completed_at"] = "2026-08-16T10:05:00Z"
    count, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", cursor)
    assert len(attempts) == 1
    assert count == 1
    assert captured_emits[0]["event_type"] == "pr_checks_completed"
    count, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", cursor)
    assert count == 0 and len(attempts) == 1
    pr["head"]["sha"] = "b" * 40
    checks[0]["head_sha"] = pr["head"]["sha"]
    reviews[:] = [_deferred_review(commit_id="b" * 40)]
    count, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", cursor)
    assert count == 0 and len(attempts) == 2


@pytest.mark.parametrize("current_suite", [1075, 1050], ids=["distinct-suite", "shared-suite"])
def test_owned_failure_emits_bound_remediation(monkeypatch, captured_emits, current_suite):
    # A failed check from a cancelled historical run is present only in the
    # unfiltered inventory. It must not appear in the remediation hint.
    check = dict(_check(), app={"id": 15368, "slug": "github-actions"}, check_suite={"id": current_suite},
                 details_url="https://github.com/o/r/actions/runs/75/job/99")
    cancelled = dict(check, id=98, check_suite={"id": 1050},
                     details_url="https://github.com/o/r/actions/runs/50/job/98")
    read = Mock(wraps=_api(
        _pr(), [check], [_run(), _run(75, conclusion="failure", check_suite_id=current_suite)],
        historical_checks=(cancelled,),
    ))
    monkeypatch.setattr(poller, "_gh_api", read)

    count, cursor = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", {},
    )

    assert count == 1
    event = captured_emits[0]
    assert event["event_type"] == "pr_ci_failure"
    assert event["repo"] == "o/r"
    assert event["number"] == 42
    assert event["head_sha"] == HEAD
    assert event["author"] == "mimir-bot"
    assert event["failed_checks"] == [{
        "id": 99,
        "name": "tests",
        "conclusion": "failure",
        "url": "https://github.com/o/r/runs/99",
        "details_url": "https://github.com/o/r/actions/runs/75/job/99",
        "external_id": "job-99",
    }]
    assert event["source_version"] == poller.remediation_check_version([check])
    assert cursor["42"]["delivery_key"] == event["delivery_key"]
    read.assert_any_call(f"repos/o/r/commits/{HEAD}/check-runs?filter=all&per_page=100", "token", paginate=False)
    read.assert_any_call(f"repos/o/r/actions/runs?head_sha={HEAD}&per_page=100", "token", paginate=False)


def test_external_failure_routes_to_signal_only(monkeypatch, captured_emits):
    signals: list[tuple[str, dict]] = []
    monkeypatch.setattr(poller, "_gh_api", _api(_pr("contributor"), [_check()]))
    monkeypatch.setattr(
        poller, "_emit_signal", lambda signal, **extra: signals.append((signal, extra)),
    )

    count, _cursor = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", {},
    )

    assert count == 1
    assert captured_emits == []
    assert signals[0][0] == "pr_ci_failure_external"
    assert signals[0][1]["author"] == "contributor"


def test_same_failure_is_deduped_during_overlapping_poll(monkeypatch, captured_emits):
    now = datetime(2026, 8, 16, 10, 2, tzinfo=timezone.utc)
    monkeypatch.setattr(poller, "_gh_api", _owned_api())
    count, cursor = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", {}, now=now,
    )
    assert count == 1

    count, cursor2 = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", cursor,
        now=now + timedelta(seconds=1),
    )
    assert count == 0
    assert cursor2["42"] == cursor["42"]
    assert len(captured_emits) == 1


def test_unacknowledged_delivery_retries_but_receipt_dedupes(monkeypatch, captured_emits):
    now = datetime(2026, 8, 16, 10, 2, tzinfo=timezone.utc)
    monkeypatch.setattr(poller, "_gh_api", _owned_api())
    _, cursor = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", {}, now=now,
    )
    count, retried = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", cursor,
        now=now + poller.CI_DELIVERY_RETRY_INTERVAL,
    )
    assert count == 1

    monkeypatch.setattr(poller, "_delivery_receipt_exists", lambda _key: True)
    count, _ = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", retried,
        now=now + timedelta(hours=1),
    )
    assert count == 0
    assert len(captured_emits) == 2


def test_closed_and_green_races_terminate_and_clear_cursor(monkeypatch, captured_emits):
    prior = {"42": {"head_sha": HEAD, "delivery_key": "old", "emitted_at": SINCE}}
    closed = _pr(state="closed")
    monkeypatch.setattr(poller, "_gh_api", _api(closed, [_check()]))
    count, cursor = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", prior,
    )
    assert count == 0
    assert "42" not in cursor

    monkeypatch.setattr(poller, "_gh_api", _owned_api("success"))
    count, cursor = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", prior,
    )
    assert count == 0
    assert "42" not in cursor
    assert captured_emits == []


@pytest.mark.parametrize("checks", [
    None,
    {"check_runs": [_check()]},
    {"check_runs": [_check()], "total_count": 0},
    {"check_runs": [_check()], "total_count": 101},
], ids=["unavailable", "missing-count", "contradictory-count", "truncated"])
def test_check_api_failure_preserves_cursor(monkeypatch, captured_emits, checks):
    prior = {
        "42": {"head_sha": HEAD, "delivery_key": "old", "emitted_at": SINCE},
        "42:attention": {"head_sha": HEAD, "delivery_key": "attention"},
        "42:review_ci": {"completed_reviews": ["completed"]},
    }

    def fake(endpoint: str, _token: str, *, paginate=True):
        if endpoint.startswith("repos/o/r/pulls?state=open"):
            return [_pr()]
        if endpoint == "repos/o/r/pulls/42":
            return _pr()
        if "/check-runs?" in endpoint:
            assert not paginate and "filter=all" in endpoint
            return checks
        assert not paginate and "/actions/runs?" in endpoint
        return {"workflow_runs": [], "total_count": 0}

    monkeypatch.setattr(poller, "_gh_api", fake)
    count, cursor = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", prior,
    )
    assert count == 0
    assert cursor == {**prior, "_last_checked": SINCE}
    assert captured_emits == []


def test_check_api_failure_does_not_advance_new_failure_window(
    monkeypatch, captured_emits,
):
    def failed_api(endpoint: str, _token: str, *, paginate=True):
        if endpoint.startswith("repos/o/r/pulls?state=open"):
            return [_pr()]
        if endpoint == "repos/o/r/pulls/42":
            return _pr()
        if "/check-runs?" in endpoint:
            assert not paginate and "filter=all" in endpoint
            return None
        assert not paginate and "/actions/runs?" in endpoint
        return {"workflow_runs": [], "total_count": 0}

    monkeypatch.setattr(poller, "_gh_api", failed_api)
    count, cursor = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", {},
    )
    assert count == 0
    assert cursor == {"_last_checked": SINCE}

    monkeypatch.setattr(poller, "_gh_api", _owned_api())
    count, _ = poller._check_pr_ci_failures(
        "o/r", "2026-08-16T10:10:00Z", "token", "mimir-bot", cursor,
    )
    assert count == 1
    assert len(captured_emits) == 1


def test_old_red_head_is_baselined_without_later_retry(monkeypatch, captured_emits):
    monkeypatch.setattr(poller, "_gh_api", _owned_api(completed_at="2026-08-16T09:00:00Z"))
    first_now = datetime(2026, 8, 16, 10, 2, tzinfo=timezone.utc)

    count, cursor = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", {}, now=first_now,
    )
    assert count == 0
    assert cursor["42"]["baseline"] is True

    count, _ = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", cursor,
        now=first_now + timedelta(hours=1),
    )
    assert count == 0
    assert captured_emits == []


# --- chainlink #1433: per-tick reconciliation bound -------------------------


def _pr_n(number: int, *, author: str = "mimir-bot") -> dict:
    pr = _pr(author=author, head=f"{number:040d}")
    pr["number"] = number
    pr["html_url"] = f"https://github.com/o/r/pull/{number}"
    pr["head"]["ref"] = f"worklink/{number}"
    return pr


def _multi_api(prs: list[dict], checks: list[dict]):
    by_number = {}
    by_head = {}
    for pr in prs:
        number, head = pr["number"], pr["head"]["sha"]
        run = _run(number, head_sha=head, conclusion="failure")
        actions_checks = [
            dict(check, head_sha=head, check_suite={"id": run["check_suite_id"]},
                 details_url=f"https://github.com/o/r/actions/runs/{number}/job/{number}",
                 app={"id": 15368, "slug": "github-actions"})
            for check in checks
        ]
        by_number[number] = by_head[head] = _api(pr, actions_checks, [run])

    def fake(endpoint: str, _token: str, *, paginate=True):
        if endpoint.startswith("repos/o/r/pulls?state=open"):
            return prs
        if endpoint.endswith("/reviews"):
            return []
        if "/check-runs?" in endpoint:
            return by_head[endpoint.split("/commits/", 1)[1].split("/", 1)[0]](endpoint, _token, paginate=paginate)
        if "/actions/runs?head_sha=" in endpoint:
            return by_head[endpoint.split("head_sha=")[1].split("&")[0]](endpoint, _token, paginate=paginate)
        if "/actions/jobs/" in endpoint:
            return by_number[int(endpoint.rsplit("/", 1)[1])](endpoint, _token, paginate=paginate)
        if endpoint.startswith("repos/o/r/actions/runs/"):
            run_id = int(endpoint.split("/actions/runs/", 1)[1].split("/", 1)[0])
            return by_number[run_id](endpoint, _token, paginate=paginate)
        if endpoint.startswith("repos/o/r/pulls/"):
            return by_number[int(endpoint.rsplit("/", 1)[1])](endpoint, _token, paginate=paginate)
        raise AssertionError(endpoint)

    return fake


def test_truncated_ci_pass_holds_the_window_so_nothing_is_lost(
    monkeypatch, captured_emits,
):
    """Truncation must go through the same no-advance path as an API failure:
    an incomplete collection keeps ``_last_checked`` at ``window_since``, so the
    PRs this tick skipped are re-examined next tick instead of being dropped."""
    numbers = [41, 42, 43, 44, 45]
    monkeypatch.setattr(poller, "_gh_api", _multi_api([_pr_n(n) for n in numbers], [_check()]))

    spent = poller.TickBudget(deadline_seconds=0.0)
    count, cursor = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", {}, tick_budget=spent,
    )
    assert count == poller.PR_RECONCILE_MIN_PER_PASS
    assert spent.truncated == {
        "ci_failures": len(numbers) - poller.PR_RECONCILE_MIN_PER_PASS,
    }
    assert cursor["_last_checked"] == SINCE  # window pinned, not advanced

    # A later tick with budget left picks up exactly the skipped PRs; the two
    # already delivered stay deduped by their cursor entries.
    count2, _ = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", cursor,
        tick_budget=poller.TickBudget(deadline_seconds=600.0),
    )
    assert count2 == len(numbers) - poller.PR_RECONCILE_MIN_PER_PASS
    assert sorted(e["number"] for e in captured_emits) == numbers


def test_unbudgeted_ci_pass_reconciles_every_pr(monkeypatch, captured_emits):
    numbers = [41, 42, 43]
    monkeypatch.setattr(poller, "_gh_api", _multi_api([_pr_n(n) for n in numbers], [_check()]))
    fresh = poller.TickBudget(deadline_seconds=600.0)
    count, cursor = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", {}, tick_budget=fresh,
    )
    assert count == len(numbers)
    assert fresh.truncated == {}
    assert cursor["_last_checked"] != SINCE  # complete collection advances


def _run(run_id=50, *, status="completed", conclusion="cancelled", **extra):
    return {
        "id": run_id, "head_sha": HEAD, "workflow_id": 7,
        "check_suite_id": run_id + 1000,
        "repository": {"full_name": "o/r"}, "head_branch": "worklink/42",
        "event": "pull_request", "run_number": run_id, "run_attempt": 1,
        "status": status, "conclusion": conclusion,
        "created_at": "2026-08-16T10:00:00Z",
        "updated_at": "2026-08-16T10:01:00Z", **extra,
    }


@pytest.mark.parametrize("author", ["mimir-bot", "contributor"])
@pytest.mark.parametrize("outcome", ["UNKNOWN", "SUPERSEDED", "OVERTAKEN_BY_SUCCESS"])
@pytest.mark.parametrize("binding", ["no_checks", "details_url", "html_url", "check_suite"])
def test_cancelled_run_never_authorizes_remediation(
    monkeypatch, tmp_path, capsys, author, outcome, binding,
):
    cancelled = _run()
    runs = [cancelled]
    if outcome != "UNKNOWN":
        runs.append(_run(
            51, status="in_progress" if outcome == "SUPERSEDED" else "completed",
            conclusion=None if outcome == "SUPERSEDED" else "success",
            workflow_id=7 if outcome == "SUPERSEDED" else 8,
        ))
    checks = []
    if binding != "no_checks":
        # A failed job in a cancelled run is not authority, but these partial
        # views must not prove that a failed check was part of that run. The
        # job is in its attempt's inventory; only the listed row is partial.
        check = _actions_check(cancelled)
        if binding != "details_url":
            check["details_url"] = _check()["details_url"]
        if binding == "html_url":
            check["html_url"] = "https://github.com/o/r/actions/runs/50/job/101"
        checks = [check, _actions_check(cancelled, 100, 102, conclusion="cancelled", name="lint")]
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    monkeypatch.setattr(poller, "_gh_api", _api(_pr(author), checks, runs, job_checks={99: (50, 101)}))
    monkeypatch.setattr(poller, "capture_job_log", lambda *a, **kw: pytest.fail("log capture"))
    rerun = Mock(return_value=True)
    monkeypatch.setattr(poller, "_rerun_infrastructure_jobs", rerun)
    count, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", {})
    output = capsys.readouterr().out
    if binding in {"html_url", "check_suite"}:
        assert cursor["_last_checked"] == SINCE and "42" not in cursor
        if author == "mimir-bot":
            assert count == 0 and output == ""
            rerun.assert_not_called()
            return
    if outcome != "UNKNOWN":
        assert count == 0 and output == ""
        assert set(cursor) == {"_last_checked"}
        rerun.assert_not_called()
        return
    assert count == 0 and output == ""
    rerun.assert_called_once_with(
        "o/r", [{"html_url": "https://github.com/o/r/actions/runs/50"}], "token",
    )
    assert cursor["42:attention"]["rerun_attempted"] is True
    assert cursor["42:attention"]["rerun_ok"] is True


def _real_attention_trust(monkeypatch):
    """Undo legacy policy stubs; replace only the two GitHub API boundaries."""
    monkeypatch.setattr(poller, "_pr_author_is_trusted", _REAL_PR_AUTHOR_IS_TRUSTED)
    monkeypatch.setattr(poller, "_pr_author_trust", _REAL_PR_AUTHOR_TRUST)
    monkeypatch.setattr(poller, "_github_author_is_trusted", _REAL_AUTHOR_IS_TRUSTED)
    author = Mock(return_value="contributor")
    collaborator = Mock(return_value=(204, None))
    monkeypatch.setattr(poller, "_github_content_author", author)
    monkeypatch.setattr("mimir.pollers._github_api_attestation", collaborator)
    return author, collaborator


@pytest.mark.parametrize("supply_cache", [False, True])
def test_external_cancelled_run_reuses_admission_trust_at_delivery(
    monkeypatch, captured_emits, supply_cache,
):
    author, collaborator = _real_attention_trust(monkeypatch)
    api = _api(_pr("contributor"), [], [_run()])

    def after_admission(endpoint, token):
        if "/check-runs?" in endpoint:
            # Both lookups already happened before CI collection and delivery.
            author.assert_called_once()
            collaborator.assert_called_once_with("repos/o/r/collaborators/contributor", "token")
        return api(endpoint, token)

    monkeypatch.setattr(poller, "_gh_api", after_admission)
    rerun = Mock(return_value=True)
    monkeypatch.setattr(poller, "_rerun_infrastructure_jobs", rerun)
    cache = {}
    count, _ = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", {},
        trust_cache=cache if supply_cache else None, tick_budget=poller.TickBudget(),
    )
    assert count == 0 and captured_emits == []
    rerun.assert_called_once()
    author.assert_called_once()
    collaborator.assert_called_once_with("repos/o/r/collaborators/contributor", "token")
    if supply_cache:
        assert cache == {("o/r", 42): "contributor", ("o/r", "contributor"): True}


@pytest.mark.parametrize("cache_state", ["empty", "author_only", "fully_attested"])
def test_external_ci_attention_exhausted_delivery_budget_never_looks_up(
    monkeypatch, captured_emits, cache_state,
):
    author, collaborator = _real_attention_trust(monkeypatch)
    cache = {}
    if cache_state != "empty":
        cache[("o/r", 42)] = "contributor"
    if cache_state == "fully_attested":
        cache[("o/r", "contributor")] = True
    spent = poller.TickBudget(hard_deadline_seconds=0.0)
    rerun = Mock(side_effect=AssertionError("budget-refused rerun"))
    monkeypatch.setattr(poller, "_rerun_infrastructure_jobs", rerun)
    # Production projects cancelled runs to delivery items with completed_at;
    # without it, first observation is baselined before trust resolution.
    cancelled = _run()
    attention = dict(cancelled, completed_at=cancelled["updated_at"])
    count, entry = poller._deliver_pr_ci(
        "o/r", _pr("contributor"), "token", "mimir-bot", [attention], {},
        datetime(2026, 8, 16, 10, 2, tzinfo=timezone.utc), None,
        attention=True, trust_cache=cache, tick_budget=spent,
    )
    if cache_state == "fully_attested":
        assert count == 0 and captured_emits == []
        assert not entry.get("rerun_attempted")
        author.assert_not_called()
        collaborator.assert_not_called()
        return
    assert count == 1
    event, = captured_emits
    assert event["event_type"] == "pr_ci_attention"
    assert event["pr_author_is_trusted"] is (True if cache_state == "fully_attested" else None)
    assert event["pr_author_trust_cause"] == (
        None if cache_state == "fully_attested" else "budget_exhausted"
    )
    author.assert_not_called()
    collaborator.assert_not_called()
    assert "head_ref" not in event and "failed_checks" not in event


def test_attention_and_independent_failure_have_separate_deliveries(monkeypatch, captured_emits):
    cancelled = _run()
    failed = _run(55, conclusion="failure", workflow_id=9)
    cancelled_check = _actions_check(cancelled)
    legitimate = {**_actions_check(failed, 102, 104), "name": "legitimate"}
    monkeypatch.setattr(poller, "_gh_api", _api(_pr(), [cancelled_check, legitimate], [cancelled, failed]))
    monkeypatch.setattr(poller, "_rerun_infrastructure_jobs", Mock(return_value=True))
    count, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", {})
    assert count == 1
    failure, = captured_emits
    assert failure["event_type"] == "pr_ci_failure"
    assert [check["id"] for check in failure["failed_checks"]] == [102]
    assert cursor["42:attention"]["rerun_attempted"] is True


def test_attention_retries_claims_receipts_and_resolution(monkeypatch, captured_emits, tmp_path):
    now = datetime(2026, 8, 16, 10, 2, tzinfo=timezone.utc)
    runs = [_run()]
    # Preserve the content-only delivery path when trust is lost after admission.
    monkeypatch.setattr(poller, "_pr_author_trust", lambda *a, **kw: (False, None))
    monkeypatch.setattr(poller, "_gh_api", _api(_pr("contributor"), [], runs))
    _, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", {}, now=now)
    key = cursor["42:attention"]["delivery_key"]
    # Even an overlapping process with an old cursor respects the atomic claim.
    count, _ = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", {}, now=now)
    assert count == 0
    count, _ = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", cursor, now=now + timedelta(minutes=1),
    )
    assert count == 0
    count, cursor = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", cursor,
        now=now + poller.CI_DELIVERY_RETRY_INTERVAL,
    )
    assert count == 1
    assert [e["delivery_key"] for e in captured_emits] == [key, key]
    digest = hashlib.sha256(key.encode()).hexdigest()
    receipt = tmp_path / poller._DELIVERY_RECEIPTS_DIR / digest
    receipt.parent.mkdir()
    receipt.touch()
    count, cursor = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", cursor, now=now + timedelta(hours=1),
    )
    assert count == 0 and receipt.exists()
    runs.append(_run(51, conclusion="success"))
    count, cursor = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", cursor, now=now + timedelta(hours=2),
    )
    assert count == 0 and "42:attention" not in cursor
    assert not receipt.exists()
    assert not (tmp_path / poller._DELIVERY_CLAIMS_DIR / digest).exists()


@pytest.mark.parametrize("listing", [
    None, poller._GH_API_BUDGET_REFUSED, {},
    {"workflow_runs": [_run()], "total_count": 2},
    {"workflow_runs": [None], "total_count": 1},
])
@pytest.mark.parametrize("existing", [False, True])
def test_run_listing_failure_preserves_both_cursors_and_window(
    monkeypatch, captured_emits, listing, existing,
):
    prior = {"_last_checked": SINCE}
    if existing:
        prior.update({"42": {"delivery_key": "failure"}, "42:attention": {"delivery_key": "attention"}})
    api = _api(_pr(), [_check()], [_run()])
    monkeypatch.setattr(poller, "_gh_api", lambda endpoint, token, **options: (
        listing if "/actions/runs?" in endpoint else api(endpoint, token, **options)
    ))
    monkeypatch.setattr(poller, "_remove_delivery_artifacts", lambda *a: pytest.fail("discarded receipt"))
    count, cursor = poller._check_pr_ci_failures(
        "o/r", "2026-08-16T10:10:00Z", "token", "mimir-bot", prior,
    )
    assert count == 0 and cursor == prior and captured_emits == []


@pytest.mark.parametrize("change", [
    {"head_sha": "c" * 40}, {"status": "in_progress"}, {"conclusion": "success"},
])
def test_only_completed_cancelled_current_head_runs_are_classified(monkeypatch, captured_emits, change):
    monkeypatch.setattr(poller, "_gh_api", _api(_pr(), [], [_run(**change)]))
    monkeypatch.setattr(poller, "classify_cancelled_run", lambda *a: pytest.fail("ineligible run"))
    count, _ = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", {})
    assert count == 0 and captured_emits == []


def test_run_listing_recovers_without_losing_attention(monkeypatch, captured_emits):
    api = _api(_pr(), [], [_run()])
    rerun = Mock(return_value=True)
    monkeypatch.setattr(poller, "_rerun_infrastructure_jobs", rerun)
    monkeypatch.setattr(poller, "_gh_api", lambda endpoint, token, **options: (
        None if "/actions/runs?" in endpoint else api(endpoint, token, **options)
    ))
    count, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", {})
    assert count == 0 and cursor == {"_last_checked": SINCE}
    monkeypatch.setattr(poller, "_gh_api", api)
    count, _ = poller._check_pr_ci_failures(
        "o/r", "2026-08-16T10:10:00Z", "token", "mimir-bot", cursor,
    )
    assert count == 0 and captured_emits == []
    rerun.assert_called_once()


def test_old_cancelled_run_is_baselined_without_retry(monkeypatch, captured_emits):
    monkeypatch.setattr(poller, "_gh_api", _api(
        _pr(), [], [_run(updated_at="2026-08-16T09:00:00Z")],
    ))
    now = datetime(2026, 8, 16, 10, 2, tzinfo=timezone.utc)
    count, cursor = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", {}, now=now,
    )
    assert count == 0 and cursor["42:attention"]["baseline"] is True
    count, _ = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", cursor, now=now + timedelta(hours=1),
    )
    assert count == 0 and captured_emits == []


@pytest.fixture
def trusted_cancellation(monkeypatch, captured_emits):
    pr = _pr("contributor")
    runs = [_run(run_attempt=1)]
    checks = []
    reviews = []
    signals = []
    post = Mock(return_value=SimpleNamespace(returncode=0))
    monkeypatch.setattr(poller, "_gh_api", _api(pr, checks, runs, reviews=reviews))
    monkeypatch.setattr(poller.subprocess, "run", post)
    monkeypatch.setattr(poller, "_emit_signal", lambda signal, **extra: signals.append((signal, extra)))
    monkeypatch.setattr(poller, "_remediation_logs", lambda *a: pytest.fail("cancellation log fetch"))
    now = datetime(2026, 8, 16, 10, 2, tzinfo=timezone.utc)

    def observe(prior=None):
        # Round-trip as production does between poller processes.
        count, cursor = poller._check_pr_ci_failures(
            "o/r", SINCE, "token", "mimir-bot", json.loads(json.dumps(prior or {})),
            now=now,
        )
        assert captured_emits == []  # Never queue a model turn.
        return count, cursor

    return SimpleNamespace(
        pr=pr, runs=runs, checks=checks, reviews=reviews,
        signals=signals, post=post, observe=observe,
    )


def test_trusted_cancellation_reruns_once_without_turn(trusted_cancellation):
    ci = trusted_cancellation
    count, cursor = ci.observe()
    assert count == 0 and ci.signals == []
    assert ci.post.call_count == 1
    args, kwargs = ci.post.call_args
    assert args == ([
        "gh", "api", "--method", "POST", "repos/o/r/actions/runs/50/rerun-failed-jobs",
    ],)
    assert kwargs["env"]["GH_TOKEN"] == "token"
    assert 0 < kwargs["timeout"] <= poller.GH_API_TIMEOUT_SECONDS
    assert cursor["42:attention"] == {
        "head_sha": HEAD, "rerun_attempted": True, "rerun_ok": True,
        "rerun_baseline": ["50:1:2026-08-16T10:01:00Z"],
    }
    assert cursor["_last_checked"] == "2026-08-16T10:02:00Z"


def test_trusted_cancellation_legacy_turn_receipt_does_not_suppress_rerun(
    monkeypatch, trusted_cancellation,
):
    ci = trusted_cancellation
    attention = [dict(ci.runs[0], name="run 50")]
    key = poller._delivery_key("o/r", 42, HEAD, attention) + ":attention"
    monkeypatch.setattr(poller, "_delivery_receipt_exists", lambda key: True)
    count, cursor = ci.observe({
        "_last_checked": "2026-08-16T10:02:00Z",
        "42:attention": {"head_sha": HEAD, "delivery_key": key, "emitted_at": SINCE},
    })
    assert count == 0 and ci.signals == []
    assert cursor["42:attention"]["rerun_attempted"] is True
    assert ci.post.call_count == 1


def test_trusted_cancellation_does_not_resume_withheld_review(monkeypatch, trusted_cancellation):
    ci = trusted_cancellation
    monkeypatch.setattr(poller, "_remediation_logs", lambda *a: "")
    ci.reviews.append(_deferred_review())
    ci.checks.append(dict(
        _check("cancelled"), details_url="https://github.com/o/r/actions/runs/50/job/101",
    ))
    count, cursor = ci.observe()
    assert count == 0 and ci.signals == []
    assert ci.post.call_count == 1
    ci.runs[0]["run_attempt"] = 2
    count, _ = ci.observe(cursor)
    assert count == 1 and ci.signals[0][0] == "pr_ci_attention_gave_up"
    assert ci.post.call_count == 1


def test_trusted_cancellation_unchanged_snapshot_waits_without_rerunning(trusted_cancellation):
    ci = trusted_cancellation
    _, cursor = ci.observe()
    count, repeated = ci.observe(cursor)
    assert count == 0 and ci.signals == []
    assert repeated == cursor
    assert ci.post.call_count == 1


@pytest.mark.parametrize("changed", ["attempt", "timestamp"])
def test_trusted_cancellation_second_attempt_signals_once_then_stays_quiet(
    trusted_cancellation, changed,
):
    ci = trusted_cancellation
    _, cursor = ci.observe()
    ci.runs[0].update(
        {"run_attempt": 2} if changed == "attempt" else {"updated_at": "2026-08-16T10:03:00Z"},
    )
    count, cursor = ci.observe(cursor)
    assert count == 1
    assert ci.signals == [("pr_ci_attention_gave_up", {
        "repo": "o/r", "number": 42, "head_sha": HEAD, "cancelled_run_ids": [50],
        "rerun_attempted": True, "rerun_ok": True,
    })]
    assert cursor["42:attention"]["notice_emitted"] is True
    # Even a different cancelled run does not re-arm the notice for this head.
    ci.runs[:] = [_run(60, run_attempt=1, updated_at="2026-08-16T10:04:00Z")]
    count, cursor = ci.observe(cursor)
    assert count == 0 and len(ci.signals) == 1
    assert ci.post.call_count == 1


@pytest.mark.parametrize("failure", ["http", "timeout", "oserror"])
def test_trusted_cancellation_rerun_request_failure_signals_once(trusted_cancellation, failure):
    ci = trusted_cancellation
    if failure == "http":
        ci.post.return_value = SimpleNamespace(returncode=1)
    else:
        ci.post.side_effect = (
            subprocess.TimeoutExpired("gh", 1) if failure == "timeout" else OSError("unavailable")
        )
    count, cursor = ci.observe()
    assert count == 1 and len(ci.signals) == 1
    assert ci.signals[0][0] == "pr_ci_attention_gave_up"
    assert ci.signals[0][1]["rerun_ok"] is False
    assert cursor["42:attention"]["rerun_ok"] is False
    assert cursor["42:attention"]["rerun_attempted"] is True
    assert cursor["42:attention"]["notice_emitted"] is True
    count, _ = ci.observe(cursor)
    assert count == 0 and len(ci.signals) == 1
    assert ci.post.call_count == 1


def test_trusted_cancellation_new_head_resets_rerun_and_notice(trusted_cancellation):
    ci = trusted_cancellation
    _, cursor = ci.observe()
    ci.runs[0].update(run_attempt=2, updated_at="2026-08-16T10:03:00Z")
    _, cursor = ci.observe(cursor)
    assert len(ci.signals) == 1
    ci.pr["head"]["sha"] = "c" * 40
    ci.runs[:] = [_run(60, head_sha="c" * 40, updated_at="2026-08-16T10:04:00Z")]
    count, cursor = ci.observe(cursor)
    assert count == 0 and len(ci.signals) == 1
    assert ci.post.call_count == 2
    assert cursor["42:attention"]["head_sha"] == "c" * 40
    assert not cursor["42:attention"].get("notice_emitted")
    ci.runs[0].update(run_attempt=2, updated_at="2026-08-16T10:05:00Z")
    count, _ = ci.observe(cursor)
    assert count == 1 and len(ci.signals) == 2


@pytest.mark.parametrize("interim", ["in_progress", "success", "superseded"])
def test_trusted_cancellation_keeps_head_budget_through_interim_observations(
    trusted_cancellation, interim,
):
    ci = trusted_cancellation
    _, cursor = ci.observe()
    original = cursor["42:attention"]
    if interim == "superseded":
        ci.runs.append(_run(51, status="in_progress", conclusion=None))
    else:
        ci.runs[0].update(
            status="in_progress" if interim == "in_progress" else "completed",
            conclusion=None if interim == "in_progress" else "success",
        )
    count, cursor = ci.observe(cursor)
    assert count == 0 and cursor["42:attention"] == original
    ci.runs[:] = [_run(run_attempt=2, updated_at="2026-08-16T10:04:00Z")]
    count, _ = ci.observe(cursor)
    assert count == 1 and len(ci.signals) == 1
    assert ci.post.call_count == 1


def test_trusted_cancellation_budget_refusal_defers_without_spending_attempt(
    monkeypatch, trusted_cancellation,
):
    ci = trusted_cancellation
    monkeypatch.setattr(poller, "_ACTIVE_TICK_BUDGET", poller.TickBudget(hard_deadline_seconds=0))
    count, cursor = ci.observe()
    assert count == 0 and ci.signals == []
    assert not cursor["42:attention"].get("rerun_attempted")
    assert ci.post.call_count == 0
    monkeypatch.setattr(poller, "_ACTIVE_TICK_BUDGET", None)
    count, cursor = ci.observe(cursor)
    assert count == 0 and cursor["42:attention"]["rerun_ok"] is True
    assert ci.post.call_count == 1


def test_trusted_cancellation_rerun_timeout_is_clamped(monkeypatch, trusted_cancellation):
    ci = trusted_cancellation
    budget = poller.TickBudget()
    monkeypatch.setattr(budget, "hard_remaining", lambda: 3.0)
    monkeypatch.setattr(poller, "_ACTIVE_TICK_BUDGET", budget)
    count, _ = ci.observe()
    assert count == 0 and ci.signals == []
    assert ci.post.call_args.kwargs["timeout"] == 3.0


@pytest.mark.parametrize("verdict,cause", [(False, None), (None, "collaborator_transport")])
def test_untrusted_or_unattested_cancellation_keeps_content_only_attention(
    monkeypatch, captured_emits, verdict, cause,
):
    # Admission policy is unchanged; independently exercise the delivery boundary
    # for a lost/unavailable attestation after collection.
    monkeypatch.setattr(poller, "_pr_author_trust", lambda *a, **kw: (verdict, cause))
    monkeypatch.setattr(poller, "_rerun_infrastructure_jobs", lambda *a: pytest.fail("untrusted rerun"))
    count, _ = poller._deliver_pr_ci(
        "o/r", _pr("contributor"), "token", "mimir-bot",
        [dict(_run(), completed_at="2026-08-16T10:01:00Z")], {},
        datetime(2026, 8, 16, 10, 2, tzinfo=timezone.utc), None, attention=True,
    )
    assert count == 1
    event, = captured_emits
    assert event["event_type"] == "pr_ci_attention"
    assert event["pr_author_is_trusted"] is verdict
    assert event["pr_author_trust_cause"] == cause
    assert event["head_sha"] == HEAD and event["cancelled_run_ids"] == [50]
    assert not {"head_ref", "head_repo", "base_sha", "failed_checks"} & event.keys()


@pytest.mark.parametrize("reason", ["Worklink owns this PR", "Ownership could not be verified"])
def test_worklink_owned_cancellation_never_reruns_or_notifies(
    monkeypatch, trusted_cancellation, reason,
):
    ci = trusted_cancellation
    monkeypatch.setattr(
        "mimir_cultivate.worklink.pr_ownership.remediation_ownership_refusal",
        lambda *a: reason,
    )
    count, _ = ci.observe()
    assert count == 0 and ci.signals == []
    assert ci.post.call_count == 0
