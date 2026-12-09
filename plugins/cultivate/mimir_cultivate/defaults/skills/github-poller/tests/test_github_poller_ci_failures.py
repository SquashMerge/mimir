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
    assert "repo_diff(mode='base', failing_test=" in prompt
    assert "Remediate when the failing test or an imported module is in the PR's changed paths" in prompt
    assert "report the unrelated failure with pr_comment or operator escalation" in prompt
    assert "leave the PR unchanged" in prompt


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
        "name": "tests",
        "status": "completed",
        "conclusion": conclusion,
        "completed_at": completed_at,
        "html_url": "https://github.com/o/r/runs/99",
        "details_url": "https://github.com/o/r/runs/99/logs",
        "external_id": "job-99",
    }


def _api(pr: dict, checks: list[dict], runs: list[dict] | None = None,
         *, reviews: list[dict] | None = None, timeline: list[dict] | None = None):
    def fake(endpoint: str, _token: str):
        if endpoint.startswith("repos/o/r/pulls?state=open"):
            return [pr]
        if endpoint == "repos/o/r/pulls/42":
            return pr
        if endpoint == "repos/o/r/pulls/42/reviews":
            return reviews or []
        if endpoint == "repos/o/r/issues/42/timeline?per_page=100":
            return timeline or []
        if endpoint == f"repos/o/r/commits/{pr['head']['sha']}/check-runs?per_page=100":
            return {"check_runs": checks, "total_count": len(checks)}
        if endpoint == f"repos/o/r/commits/{pr['head']['sha']}/status":
            return {"statuses": []}
        if endpoint == f"repos/o/r/actions/runs?head_sha={pr['head']['sha']}&per_page=100":
            return {"workflow_runs": runs or [], "total_count": len(runs or [])}
        raise AssertionError(endpoint)

    return fake


def _deferred_review(**changes):
    return {
        "user": {"login": "mimir-bot"}, "commit_id": HEAD,
        "state": "COMMENTED", "submitted_at": SINCE, **changes,
    }


def test_owned_failure_emits_bound_remediation(monkeypatch, captured_emits):
    monkeypatch.setattr(poller, "_gh_api", _api(_pr(), [_check()]))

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
        "details_url": "https://github.com/o/r/runs/99/logs",
        "external_id": "job-99",
    }]
    assert cursor["42"]["delivery_key"] == event["delivery_key"]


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
    monkeypatch.setattr(poller, "_gh_api", _api(_pr(), [_check()]))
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
    monkeypatch.setattr(poller, "_gh_api", _api(_pr(), [_check()]))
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

    monkeypatch.setattr(poller, "_gh_api", _api(_pr(), [_check("success")]))
    count, cursor = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", prior,
    )
    assert count == 0
    assert "42" not in cursor
    assert captured_emits == []


def test_check_api_failure_preserves_cursor(monkeypatch, captured_emits):
    prior = {"42": {"head_sha": HEAD, "delivery_key": "old", "emitted_at": SINCE}}

    def fake(endpoint: str, _token: str):
        if endpoint.startswith("repos/o/r/pulls?state=open"):
            return [_pr()]
        if endpoint == "repos/o/r/pulls/42":
            return _pr()
        return None

    monkeypatch.setattr(poller, "_gh_api", fake)
    count, cursor = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", prior,
    )
    assert count == 0
    assert cursor["42"] == prior["42"]
    assert cursor["_last_checked"] == SINCE
    assert captured_emits == []


def test_check_api_failure_does_not_advance_new_failure_window(
    monkeypatch, captured_emits,
):
    def failed_api(endpoint: str, _token: str):
        if endpoint.startswith("repos/o/r/pulls?state=open"):
            return [_pr()]
        if endpoint == "repos/o/r/pulls/42":
            return _pr()
        return None

    monkeypatch.setattr(poller, "_gh_api", failed_api)
    count, cursor = poller._check_pr_ci_failures(
        "o/r", SINCE, "token", "mimir-bot", {},
    )
    assert count == 0
    assert cursor == {"_last_checked": SINCE}

    monkeypatch.setattr(poller, "_gh_api", _api(_pr(), [_check()]))
    count, _ = poller._check_pr_ci_failures(
        "o/r", "2026-08-16T10:10:00Z", "token", "mimir-bot", cursor,
    )
    assert count == 1
    assert len(captured_emits) == 1


def test_old_red_head_is_baselined_without_later_retry(monkeypatch, captured_emits):
    old_check = _check(completed_at="2026-08-16T09:00:00Z")
    monkeypatch.setattr(poller, "_gh_api", _api(_pr(), [old_check]))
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
    by_number = {p["number"]: p for p in prs}

    def fake(endpoint: str, _token: str):
        if endpoint.startswith("repos/o/r/pulls?state=open"):
            return prs
        if endpoint.endswith("/reviews"):
            return []
        if "/check-runs" in endpoint:
            return {"check_runs": checks}
        if "/actions/runs?head_sha=" in endpoint:
            return {"workflow_runs": [], "total_count": 0}
        if endpoint.startswith("repos/o/r/pulls/"):
            return by_number[int(endpoint.rsplit("/", 1)[1])]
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
        check = _check("failure")  # A failed job in a cancelled run is NOT authority.
        if binding == "check_suite":
            check["check_suite"] = {"id": 1050}
        else:
            check[binding] = "https://github.com/o/r/actions/runs/50/job/101"
        checks = [check, dict(check, id=100, conclusion="cancelled")]
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    monkeypatch.setattr(poller, "_gh_api", _api(_pr(author), checks, runs))
    monkeypatch.setattr(poller, "capture_job_log", lambda *a, **kw: pytest.fail("log capture"))
    rerun = Mock(return_value=True)
    monkeypatch.setattr(poller, "_rerun_infrastructure_jobs", rerun)
    count, cursor = poller._check_pr_ci_failures("o/r", SINCE, "token", "mimir-bot", {})
    output = capsys.readouterr().out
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
    cancelled_check = dict(
        _check(), details_url="https://github.com/o/r/actions/runs/50/job/101",
    )
    legitimate = dict(_check(), id=102, name="legitimate")
    monkeypatch.setattr(poller, "_gh_api", _api(_pr(), [cancelled_check, legitimate], [_run()]))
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
    monkeypatch.setattr(poller, "_gh_api", lambda endpoint, token: (
        listing if "/actions/runs?" in endpoint else api(endpoint, token)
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
    monkeypatch.setattr(poller, "_gh_api", lambda endpoint, token: (
        None if "/actions/runs?" in endpoint else api(endpoint, token)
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
