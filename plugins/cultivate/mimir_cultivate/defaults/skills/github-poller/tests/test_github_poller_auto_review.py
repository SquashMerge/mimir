"""Repository auto-review mode gates only unsolicited PR review turns."""
from __future__ import annotations

from datetime import datetime, timedelta
import fcntl
import json
import time
from types import SimpleNamespace

import pytest
import yaml

from github_poller_test_support import poller
from mimir import pollers as framework
from mimir_cultivate.repository import RepositoryInventory


REPO = "o/r"
BOT = "bot"
SINCE = "2026-10-27T18:00:00Z"
FIRST_POLL = "2026-10-27T18:30:00Z"


def _pr(author="alice", *, requested=False, sha="new"):
    return {
        "number": 42, "title": "A PR", "state": "open",
        "created_at": "2026-10-27T18:15:00Z",
        "html_url": f"https://github.com/{REPO}/pull/42",
        "user": {"login": author},
        "head": {"sha": sha, "ref": "feature", "repo": {"full_name": REPO}},
        "base": {"sha": "base", "ref": "main"},
        "requested_reviewers": [{"login": BOT}] if requested else [],
    }


def _drive(monkeypatch, tmp_path, capsys, *, mode, pr, heads=None, comment=False,
           ci_failure=False, item=None, kind=None, reply_root=None,
           reply_items=None, root_calls=None, now=FIRST_POLL,
           check_state="completed", run_state=None, status_state=None,
           check_head=None, status_head=None, timeline=(), reviews=(), starved_min=None):
    home = tmp_path / "home"
    home.mkdir(exist_ok=True)
    inventory_path = home / "repositories.yaml"
    config = {
        "slug": REPO, "root": str(tmp_path / "checkout"), "mode": "rw",
        "origin": f"https://github.com/{REPO}.git", "base_branch": "main",
        **({"auto_review": mode} if mode is not None else {}),
    }
    if starved_min is not None:
        config["review"] = {"starved_ci_exception": {
            "min_queued_minutes": starved_min,
            "required_passing_checks": ["tests (ubuntu-latest)", "checks (macos-latest)"],
        }}
    inventory_path.write_text(yaml.safe_dump({"repositories": [config]}))
    assert RepositoryInventory.load(inventory_path).repository(REPO).auto_review == (mode or "all")
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("GITHUB_REPOS", REPO)
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", BOT)
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path / "state")
    monkeypatch.setattr(poller, "CURSOR_FILE", tmp_path / "state" / "cursor.json")
    monkeypatch.setattr(poller, "_PROCESS_START", poller.time.monotonic())
    monkeypatch.setattr(poller, "_utc_now_iso", lambda: now)
    monkeypatch.setattr(poller, "_resolve_token", lambda: "token")
    monkeypatch.setattr(poller, "_pr_author_is_trusted",
                        lambda *args, **kw: pr["user"]["login"] != "outsider")
    monkeypatch.setattr(poller, "_pr_author_trust",
                        lambda *args, **kw: (pr["user"]["login"] != "outsider", None))
    monkeypatch.setattr(poller, "_github_author_is_trusted",
                        lambda repo, author, token: author != "outsider")
    if not poller.CURSOR_FILE.exists():
        poller._save_cursor({"last_checked": SINCE, "pr_heads": {REPO: heads or {}}})

    owned_ci = {}
    if ci_failure and pr["user"]["login"] == BOT:
        head = pr["head"]["sha"]
        failure = {"head_sha": head, "status": "completed", "conclusion": "failure"}
        completed_at = "2026-10-27T18:20:00Z"
        check = dict(
            failure, id=99, name="tests", completed_at=completed_at,
            app={"id": 15368, "slug": "github-actions"}, check_suite={"id": 101},
            details_url=f"https://github.com/{REPO}/actions/runs/102/job/103",
        )
        run = dict(
            failure, id=102, check_suite_id=101, run_attempt=1, run_number=1,
            workflow_id=104, event="pull_request", head_branch=pr["head"]["ref"],
            repository={"full_name": REPO},
        )
        job = dict(
            failure, id=103, name="tests", completed_at=completed_at, run_id=102, run_attempt=1,
            run_url=f"https://api.github.com/repos/{REPO}/actions/runs/102",
            check_run_url=f"https://api.github.com/repos/{REPO}/check-runs/99",
        )
        owned_ci = {
            f"repos/{REPO}/commits/{head}/check-runs?filter=all&per_page=100": {
                "check_runs": [check], "total_count": 1,
            },
            f"repos/{REPO}/actions/runs?head_sha={head}&per_page=100": {
                "workflow_runs": [run], "total_count": 1,
            },
            f"repos/{REPO}/actions/jobs/103": job,
            # Each run attempt's own record and job inventory.
            f"repos/{REPO}/actions/runs/102": run,
            f"repos/{REPO}/actions/runs/102/attempts/1": run,
            f"repos/{REPO}/actions/runs/102/attempts/1/jobs?per_page=100": {"jobs": [job], "total_count": 1},
        }

    def api(endpoint, token, *, paginate=True):
        assert token == "token"
        if endpoint in owned_ci:
            assert not paginate
            return owned_ci[endpoint]
        assert paginate, f"unexpected bounded CI read: {endpoint}"
        if endpoint.startswith(f"repos/{REPO}/pulls?state=open"):
            return [pr]
        if endpoint == f"repos/{REPO}/pulls/42":
            return pr
        if endpoint.endswith("/pulls/42/reviews"):
            if kind == "pr_review":
                return [item]
            return None if reviews is None else list(reviews)
        if endpoint.endswith("/timeline?per_page=100"):
            return None if timeline is None else list(timeline)
        if endpoint == f"repos/{REPO}/pulls/comments/901":
            if root_calls is not None:
                root_calls.append(endpoint)
            return reply_root
        if "/pulls/comments?" in endpoint:
            if kind == "pr_review_comment":
                return reply_items if reply_items is not None else [item]
            return []
        if "/issues/comments?" in endpoint:
            return ([item] if kind == "issue_comment" else
                    [{"id": 123, "user": {"login": "alice"},
                      "body": "@bot please look", "created_at": "2026-10-27T18:20:00Z",
                      "html_url": pr["html_url"] + "#issuecomment-123",
                      "issue_url": f"https://api.github.com/repos/{REPO}/issues/42"}]
                    if comment else [])
        if endpoint.endswith("/issues/42"):
            return {"pull_request": {"url": pr["html_url"]}, "state": "open"}
        if endpoint.endswith("/check-runs?per_page=100"):
            if check_state == "unavailable":
                return None
            checks = [] if check_state is None else [{
                "id": 99, "name": "tests", "status": check_state,
                "conclusion": "failure" if check_state == "completed" else None,
                "completed_at": "2026-10-27T18:20:00Z",
                "head_sha": check_head or pr["head"]["sha"],
                "html_url": f"https://github.com/{REPO}/runs/99",
            }]
            if starved_min is not None and checks:
                checks[0]["name"] = "tests (macos-latest)"
                if check_state == "completed":
                    checks[0]["conclusion"] = "success"
                checks.extend(
                    {**checks[0], "id": check_id, "name": name, "status": "completed", "conclusion": "success"}
                    for check_id, name in enumerate(config["review"]["starved_ci_exception"]["required_passing_checks"], 100)
                )
            return {"check_runs": checks, "total_count": len(checks)}
        if endpoint.endswith(("/status?per_page=100", "/status")):
            return {"statuses": [{"context": "legacy", "state": status_state}] if status_state else [],
                    "sha": status_head or pr["head"]["sha"]}
        if "/actions/runs?" in endpoint:
            runs = [] if run_state is None else [{
                "head_sha": pr["head"]["sha"], "status": run_state,
                "conclusion": "success" if run_state == "completed" else None,
            }]
            return {"workflow_runs": runs, "total_count": len(runs)}
        if "compare/" in endpoint:
            return None
        return []

    monkeypatch.setattr(poller, "_gh_api", api)
    # Other reconciliation passes are unrelated to automatic review; keep the
    # real issue-comment pass to prove a mention still creates a turn.
    if kind is None:
        for name in ("_check_pr_review_comments", "_check_pr_reviews"):
            monkeypatch.setattr(poller, name, lambda *a, **kw: 0)
    for name in ("_check_own_changes_requested", "_check_own_mergeability"):
        monkeypatch.setattr(poller, name, lambda *a, **kw: (0, {}))
    if not ci_failure:
        monkeypatch.setattr(poller, "_check_pr_ci_failures", lambda *a, **kw: (0, {}))
    poller.main()
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    return events, json.loads(poller.CURSOR_FILE.read_text())


def test_requested_only_suppresses_open_and_push_but_advances_head(monkeypatch, tmp_path, capsys):
    pr = _pr()
    events, cursor = _drive(monkeypatch, tmp_path, capsys, mode="requested-only", pr=pr,
                            heads={"42": "old"})
    assert events == []
    assert cursor["pr_heads"][REPO] == {"42": "new"}
    assert cursor["last_checked"] != SINCE
    events, _ = _drive(monkeypatch, tmp_path, capsys, mode="all", pr=pr)
    assert events == []  # Switching modes cannot replay the old push.
    pr["head"]["sha"] = "later"
    events, _ = _drive(monkeypatch, tmp_path, capsys, mode="all", pr=pr)
    assert [e["event_type"] for e in events] == ["pr_synchronize"]


def test_requested_only_request_and_later_push(monkeypatch, tmp_path, capsys):
    pr = _pr(requested=True)
    events, cursor = _drive(monkeypatch, tmp_path, capsys, mode="requested-only", pr=pr,
                            heads={"42": "new"})
    assert [e["event_type"] for e in events] == ["pr_review_requested"]
    pending = cursor["pr_review_heads"][REPO]["42:new"]
    assert pending["emitted_at"] == "2026-10-27T18:30:00+00:00"
    assert "reviewed_at" not in pending
    pr["head"]["sha"] = "later"
    events, cursor = _drive(monkeypatch, tmp_path, capsys, mode="requested-only", pr=pr)
    assert [e["event_type"] for e in events] == ["pr_synchronize"]
    assert cursor["pr_heads"][REPO] == {"42": "later"}


def test_default_all_coalesces_open_and_push(monkeypatch, tmp_path, capsys):
    events, _ = _drive(monkeypatch, tmp_path, capsys, mode=None, pr=_pr(), heads={"42": "old"})
    assert [e["event_type"] for e in events] == ["pr_opened"]


def _submitted(head="new", *, at="2026-10-27T18:55:00Z", **changes):
    return {"state": "COMMENTED", "commit_id": head, "user": {"login": BOT},
            "submitted_at": at, **changes}


def test_open_waits_for_all_ci_then_reviews_once(monkeypatch, tmp_path, capsys):
    pr = _pr()

    def tick(now, **ci):
        events, _ = _drive(monkeypatch, tmp_path, capsys, mode="all", pr=pr, now=now, **ci)
        return events

    assert tick(FIRST_POLL, check_state="in_progress") == []
    assert tick("2026-10-27T18:35:00Z", run_state="in_progress") == []
    assert tick("2026-10-27T18:40:00Z", status_state="pending") == []
    assert tick("2026-10-27T18:45:00Z", check_head="superseded") == []
    assert tick("2026-10-27T18:46:00Z", status_head="superseded") == []
    event, = tick("2026-10-27T18:50:00Z", status_state="success")
    assert event["event_type"] == "pr_opened"
    assert event["head_sha"] == "new"
    assert "CI has completed on this head" in event["prompt"]
    assert event["expected_tool_call"]["signal_on_missing"] == "poller_review_missed_submission"
    assert tick("2026-10-27T19:00:00Z", reviews=[_submitted()]) == []


@pytest.mark.parametrize(("check_state", "limitation"), [
    (None, "not started"), ("queued", "incomplete"), ("unavailable", "unavailable"),
])
def test_bounded_ci_wait_and_no_followup(monkeypatch, tmp_path, capsys, check_state, limitation):
    pr = _pr()

    def tick(now, check_state, reviews=()):
        events, _ = _drive(monkeypatch, tmp_path, capsys, mode="all", pr=pr, now=now,
                           check_state=check_state, reviews=reviews)
        return events

    assert tick(FIRST_POLL, check_state) == []
    assert tick("2026-10-27T19:29:59Z", check_state) == []
    event, = tick("2026-10-27T19:30:00Z", check_state)
    assert f"CI is {limitation}" in event["prompt"]
    assert tick("2026-10-27T19:45:00Z", "completed", [_submitted(at="2026-10-27T19:31:00Z")]) == []


def _request(at, login="operator", actor_type="User", reviewer=BOT):
    return {
        "event": "review_requested", "created_at": at, "requested_reviewer": {"login": reviewer},
        "actor": {"login": login, "type": actor_type},
    }


@pytest.mark.parametrize("origin", ["pr_opened", "pr_synchronize", "pr_review_requested"])
@pytest.mark.parametrize("ci_finishes", [False, True], ids=["starved", "ci-completes"])
def test_starved_ci_wait_from_inventory_applies_to_each_review_origin(
    monkeypatch, tmp_path, capsys, origin, ci_finishes,
):
    rerequested = origin == "pr_review_requested"
    pr = _pr(requested=rerequested)
    if origin != "pr_opened":
        pr["created_at"] = "2026-10-20T18:00:00Z"
    heads = {"42": "old" if origin == "pr_synchronize" else "new"}
    reviews = [_submitted(at="2026-10-27T18:22:00Z")] if rerequested else []
    timeline = [_request("2026-10-27T18:26:00Z")] if rerequested else []

    def tick(minutes=0, check_state="queued"):
        now = (datetime.fromisoformat(FIRST_POLL) + timedelta(minutes=minutes)).isoformat()
        return _drive(
            monkeypatch, tmp_path, capsys, mode="requested-only" if rerequested else "all",
            pr=pr, heads=heads, now=now, reviews=reviews, timeline=timeline,
            check_state=check_state, run_state="in_progress" if check_state == "queued" else "completed",
            starved_min=105,
        )[0]

    assert tick() == []
    if ci_finishes:
        offered, = tick(20, "completed")
        assert "CI has completed on this head." in offered["prompt"]
    else:
        assert tick(60) == []
        assert tick(109) == []
        offered, = tick(110)
        assert "after waiting 110 minutes" in offered["prompt"]
        assert "follow the scoped starved-CI approval guidance" in offered["prompt"]
    assert offered["event_type"] == origin
    assert offered["head_sha"] == "new"
    assert ("review_request_at" in offered) == rerequested


def test_duplicate_requests_do_not_spend_another_turn(monkeypatch, tmp_path, capsys):
    pr = _pr(requested=True)
    requests = [_request("2026-10-27T18:16:00Z"), _request("2026-10-27T18:20:00Z")]
    events, _ = _drive(monkeypatch, tmp_path, capsys, mode="all", pr=pr, timeline=requests)
    assert [e["event_type"] for e in events] == ["pr_review_requested"]

    # Listing can lag the submission; neither of these old requests reopens it.
    events, _ = _drive(monkeypatch, tmp_path, capsys, mode="all", pr=pr, timeline=requests,
                       now="2026-10-27T18:45:00Z", reviews=[_submitted(at="2026-10-27T18:32:00Z")])
    assert events == []


def test_only_newer_trusted_human_request_rearms_review(monkeypatch, tmp_path, capsys):
    pr = _pr()
    event, = _drive(monkeypatch, tmp_path, capsys, mode="all", pr=pr)[0]
    assert event["event_type"] == "pr_opened"
    pr["requested_reviewers"] = [{"login": BOT}]
    submitted = "2026-10-27T18:32:00Z"
    prior = {"state": "COMMENTED", "commit_id": "new", "user": {"login": BOT},
             "submitted_at": submitted}
    monkeypatch.setenv("MIMIR_FACTORY_PUBLISHING_IDENTITY", "worklink-bot")

    def tick(timeline, now="2026-10-27T18:45:00Z", reviews=(prior,)):
        return _drive(monkeypatch, tmp_path, capsys, mode="all", pr=pr,
                      timeline=timeline, reviews=reviews, now=now)[0]

    assert tick(None) == []  # Timeline lookup failed.
    assert tick([_request(submitted)]) == []
    assert tick([_request("2026-10-27T18:31:00Z")]) == []
    for rejected in (
        _request("2026-10-27T18:36:00Z", login=BOT.upper()),
        _request("2026-10-27T18:36:00Z", login="WORKLINK-BOT"),
        _request("2026-10-27T18:36:00Z", login="app[bot]", actor_type="Bot"),
        _request("2026-10-27T18:36:00Z", login="outsider"),
        _request("2026-10-27T18:36:00Z", actor_type=None),
        _request("2026-10-27T18:36:00Z", reviewer="another-reviewer"),
    ):
        assert tick([rejected]) == []
    request = _request("2026-10-27T18:36:00Z")
    removed = dict(request, event="review_request_removed", created_at="2026-10-27T18:37:00Z")
    assert tick([request, removed]) == []
    assert tick([dict(request, actor=None)]) == []
    bot_request = _request("2026-10-27T18:38:00Z", login=BOT)
    event, = tick([request, bot_request])
    assert event["event_type"] == "pr_review_requested"
    assert event["head_sha"] == "new"
    assert event["review_request_at"] == "2026-10-27T18:36:00+00:00"
    assert tick([request], "2026-10-27T19:00:00Z", [prior, _submitted()]) == []


def test_new_head_has_its_own_cycle_even_with_a_stale_request(monkeypatch, tmp_path, capsys):
    pr = _pr(requested=True)

    def tick(now, **ci):
        return _drive(monkeypatch, tmp_path, capsys, mode="all", pr=pr, now=now, **ci)[0]

    assert [e["head_sha"] for e in tick(FIRST_POLL)] == ["new"]
    pr["head"]["sha"] = "next"
    assert tick("2026-10-27T18:45:00Z", check_state="queued") == []
    event, = tick("2026-10-27T19:00:00Z")
    assert event["event_type"] == "pr_synchronize"
    assert event["head_sha"] == "next"
    pr["head"]["sha"] = "new"
    assert tick("2026-10-27T19:15:00Z", reviews=[_submitted()]) == []


def test_draft_becoming_ready_reviews_same_head(monkeypatch, tmp_path, capsys):
    pr = dict(_pr(), draft=True)
    assert _drive(monkeypatch, tmp_path, capsys, mode="all", pr=pr)[0] == []
    pr["draft"] = False
    event, = _drive(monkeypatch, tmp_path, capsys, mode="all", pr=pr,
                    now="2026-10-27T18:45:00Z")[0]
    assert event["event_type"] == "pr_opened"


@pytest.mark.parametrize("ci_finishes", [True, False], ids=["ci-completes", "ready-timeout"])
def test_draft_time_does_not_count_toward_ci_wait(monkeypatch, tmp_path, capsys, ci_finishes):
    pr = dict(_pr(), draft=True)

    def tick(now, check_state="in_progress"):
        return _drive(monkeypatch, tmp_path, capsys, mode="all", pr=pr,
                      now=now, check_state=check_state)[0]

    assert tick(FIRST_POLL) == []
    assert tick("2026-10-27T19:00:00Z") == []
    assert tick("2026-10-27T19:45:00Z") == []

    pr["draft"] = False
    assert tick("2026-10-27T20:00:00Z") == []
    if ci_finishes:
        event, = tick("2026-10-27T20:15:00Z", "completed")
        assert "CI has completed on this head" in event["prompt"]
    else:
        assert tick("2026-10-27T20:59:59Z") == []
        event, = tick("2026-10-27T21:00:00Z")
        assert "CI is incomplete on this head after waiting one hour" in event["prompt"]
    assert event["event_type"] == "pr_opened"
    assert event["head_sha"] == pr["head"]["sha"]


@pytest.mark.parametrize("review_head", ["new", "previous-head"])
def test_existing_review_only_baselines_its_own_head(monkeypatch, tmp_path, capsys, review_head):
    review = {"state": "COMMENTED", "commit_id": review_head, "user": {"login": BOT},
              "submitted_at": "2026-10-27T18:26:00Z"}
    events, _ = _drive(monkeypatch, tmp_path, capsys, mode="all", pr=_pr(requested=True),
                       reviews=[review])
    assert [event["event_type"] for event in events] == (
        [] if review_head == "new" else ["pr_review_requested"]
    )


def test_review_history_lookup_failure_defers_instead_of_guessing(monkeypatch, tmp_path, capsys):
    pr = _pr(requested=True)
    assert _drive(monkeypatch, tmp_path, capsys, mode="all", pr=pr, reviews=None)[0] == []
    event, = _drive(monkeypatch, tmp_path, capsys, mode="all", pr=pr,
                    now="2026-10-27T18:45:00Z")[0]
    assert event["event_type"] == "pr_review_requested"


@pytest.mark.parametrize("queued_head", ["new", "old"])
@pytest.mark.parametrize("queued_origin", ["pr_review_requested", "pr_synchronize"])
def test_only_same_head_queued_review_blocks_emission(
    monkeypatch, tmp_path, capsys, queued_head, queued_origin,
):
    state = tmp_path / "state"
    state.mkdir()
    (state / ".recovery.json").write_text(json.dumps({"inflight": {"review-turn": {
        "event": {"extra": {"items": [{
            "event_type": queued_origin, "repo": REPO, "number": 42,
            "head_sha": queued_head,
        }]}},
    }}}))
    events, _ = _drive(monkeypatch, tmp_path, capsys, mode="all", pr=_pr(requested=True))
    assert [event["event_type"] for event in events] == (
        [] if queued_head == "new" else ["pr_review_requested"]
    )



def _recovery_entry(event, *, at=None, reason="turn_completed_without_state_change", **fields):
    return {
        "event": {"extra": {"items": [event]}},
        "attempts": int(at is not None),
        **({"last_outcome_at": at, "attempt_reasons": [reason]} if at else {}),
        **fields,
    }


def _accept_feedback_turn(monkeypatch, tmp_path, *, minutes, kind="issue_comment", feedback_id=123, turn="turn-1"):
    """What the framework records once the dispatcher accepted the turn."""
    clock = datetime.fromisoformat("2026-10-28T00:00:00+00:00").timestamp()
    monkeypatch.setattr(framework, "time", SimpleNamespace(**{**vars(time), "time": lambda: clock}))
    accepted = (datetime.fromisoformat(FIRST_POLL) + timedelta(minutes=minutes)).timestamp()
    framework._update_pr_triage_presentations(tmp_path / "state", {
        framework.pr_triage_presentation_source(REPO, 42, kind, feedback_id):
            framework._PrTriagePresentation("f" * 64, accepted, turn, "server"),
    })


def _log_outcome(tmp_path, *, minutes, turn="turn-1", kind="turn_completed"):
    """The framework's own record still calls the turn pending: it reads outcomes only with new feedback."""
    path = tmp_path / "home" / "logs" / "events.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    at = (datetime.fromisoformat(FIRST_POLL) + timedelta(minutes=minutes)).isoformat()
    with path.open("a") as log:
        log.write(json.dumps({"timestamp": at, "type": kind, "source_id": turn,
                              "channel_id": f"poller:{poller.POLLER_NAME}"}) + "\n")


def _write_recovery(tmp_path, *, entries, settled=()):
    state = tmp_path / "state"
    state.mkdir(exist_ok=True)
    (state / ".recovery.json").write_text(json.dumps({
        "inflight": {str(i): entry for i, entry in enumerate(entries)},
        "settled_refusals": {f"review:{key}": FIRST_POLL for key in settled},
    }))


def _retry_driver(monkeypatch, tmp_path, capsys, *, pr=None, mode="requested-only", ci_failure=False):
    pr = _pr(requested=True) if pr is None else pr

    def tick(minutes=0, **kwargs):
        now = (datetime.fromisoformat(FIRST_POLL) + timedelta(minutes=minutes)).isoformat()
        return _drive(monkeypatch, tmp_path, capsys, mode=mode, pr=pr, now=now,
                      ci_failure=ci_failure, **kwargs)[0]

    return tick


@pytest.mark.parametrize("reason", ["turn_completed_without_state_change", "turn_failed"])
def test_charged_completion_without_review_reemits_within_budget(monkeypatch, tmp_path, capsys, reason):
    tick = _retry_driver(monkeypatch, tmp_path, capsys)
    entries = []
    for attempt in (1, 2, 3):
        event, = tick(15 * (attempt - 1))
        assert event["event_type"] == "pr_review_requested"
        marker = event["expected_tool_call"]
        assert {k: marker[k] for k in ("repo", "number", "reviewer", "head_sha", "signal_on_missing")} == {
            "repo": REPO, "number": 42, "reviewer": BOT, "head_sha": "new",
            "signal_on_missing": "poller_review_missed_submission",
        }
        assert event["attempt"] == attempt
        assert event["max_attempts"] == 3
        at = (datetime.fromisoformat(FIRST_POLL) + timedelta(minutes=15 * attempt - 5)).isoformat()
        entries.append(_recovery_entry(event, at=at, reason=reason))
        _write_recovery(tmp_path, entries=entries)
    notice, = tick(45)
    assert notice["signal"] == "pr_review_request_gave_up"
    assert "prompt" not in notice
    assert notice["repo"] == REPO
    assert notice["number"] == 42
    assert notice["url"] == _pr()["html_url"]
    assert notice["head_sha"] == "new"
    assert notice["requested_reviewer"] == BOT
    assert notice["attempts"] == 3
    assert notice["infrastructure_failures"] == 0
    assert notice["attempt_reasons"] == [reason] * 3
    assert tick(60) == []
    assert tick(75, timeline=[_request("2026-10-27T19:31:00Z")])[0]["attempt"] == 1


def test_current_head_review_suppresses_give_up(monkeypatch, tmp_path, capsys):
    tick = _retry_driver(monkeypatch, tmp_path, capsys)
    first, = tick()
    _write_recovery(tmp_path, entries=[_recovery_entry(
        first, at="2026-10-27T18:40:00+00:00",
    ) | {"attempts": 3}])
    review = _submitted(at="2026-10-27T18:42:00Z", state="CHANGES_REQUESTED")
    assert tick(15, reviews=[review]) == []
    assert tick(30, reviews=[review]) == []


def test_synchronize_and_request_share_head_recovery(monkeypatch, tmp_path, capsys):
    kwargs = dict(mode="all", pr=_pr(requested=True))
    events, cursor = _drive(monkeypatch, tmp_path, capsys, heads={"42": "old"}, **kwargs)
    first, = events
    assert first["event_type"] == "pr_synchronize"
    assert first["attempt"] == 1
    assert cursor["pr_heads"][REPO] == {"42": "new"}
    _write_recovery(tmp_path, entries=[_recovery_entry(first)])
    assert _drive(monkeypatch, tmp_path, capsys, now="2026-10-27T18:45:00Z", **kwargs)[0] == []
    _write_recovery(tmp_path, entries=[_recovery_entry(first, at="2026-10-27T18:48:00+00:00")])
    retried, = _drive(monkeypatch, tmp_path, capsys, now="2026-10-27T19:00:00Z", **kwargs)[0]
    assert retried["event_type"] == "pr_synchronize"
    assert retried["head_sha"] == "new"
    assert retried["attempt"] == 2


def test_queued_review_request_does_not_spend_attempts_or_duplicate(monkeypatch, tmp_path, capsys):
    tick = _retry_driver(monkeypatch, tmp_path, capsys)
    first, = tick()
    # No outcome yet. A clock restart or delayed handoff must not double-emit.
    assert tick(1) == []
    _write_recovery(tmp_path, entries=[_recovery_entry(first)])
    assert tick(15) == []
    _write_recovery(tmp_path, entries=[_recovery_entry(first, at="2026-10-27T18:50:00+00:00")])
    second, = tick(30)
    assert second["attempt"] == 2
    _write_recovery(tmp_path, entries=[_recovery_entry(first, at="2026-10-27T18:50:00+00:00"),
                                       _recovery_entry(second)])
    assert tick(45) == []


@pytest.mark.parametrize("scheduled", [True, False])
def test_framework_transport_retry_owns_head(monkeypatch, tmp_path, capsys, scheduled):
    tick = _retry_driver(monkeypatch, tmp_path, capsys)
    first, = tick()
    _write_recovery(tmp_path, entries=[_recovery_entry(
        first, at="2026-10-27T18:32:00+00:00", outcome_disposition="transient_provider",
        outcome_tool_call_count=0,
        **({"transient_due_at": "2026-10-27T18:46:00+00:00"} if scheduled else
           {"enqueued_at": "2026-10-27T18:44:00+00:00"}),
    )])
    assert tick(30) == []


def test_review_requested_reviews_api_failure_preserves_retry(monkeypatch, tmp_path, capsys):
    tick = _retry_driver(monkeypatch, tmp_path, capsys)
    first, = tick()
    _write_recovery(tmp_path, entries=[_recovery_entry(first, at="2026-10-27T18:40:00+00:00")])
    assert tick(15, reviews=None) == []
    assert tick(30)[0]["attempt"] == 2


def test_settled_refusal_suppresses_only_original_review_request(monkeypatch, tmp_path, capsys):
    tick = _retry_driver(monkeypatch, tmp_path, capsys)
    first, = tick()
    _write_recovery(tmp_path, entries=[], settled=[first["recovery_key"]])
    assert tick(15) == []
    original = _submitted(at="2026-10-27T18:33:00Z")
    next_request = _request("2026-10-27T18:46:00Z")
    second, = tick(30, reviews=[original], timeline=[next_request])
    assert second["recovery_key"] != first["recovery_key"]
    assert second["attempt"] == 1


@pytest.mark.parametrize("phase, calls, disposition, expected", [
    (None, 0, "transient_provider", 1),
    ("pre_model_loop", None, "charge", 1),
    (None, 1, "transient_provider", 2),
    ("pre_model_loop", 1, "charge", 2),
])
def test_prework_infrastructure_does_not_charge(monkeypatch, tmp_path, capsys,
                                                phase, calls, disposition, expected):
    tick = _retry_driver(monkeypatch, tmp_path, capsys)
    first, = tick()
    _write_recovery(tmp_path, entries=[_recovery_entry(
        first, at="2026-10-27T18:40:00+00:00", reason="connect_error",
        outcome_disposition=disposition, outcome_phase=phase, outcome_tool_call_count=calls,
    )])
    assert tick(30)[0]["attempt"] == expected


@pytest.mark.parametrize("recover", [True, False])
def test_infrastructure_backoff_and_bound_record_cause(monkeypatch, tmp_path, capsys, recover):
    tick = _retry_driver(monkeypatch, tmp_path, capsys)
    event, = tick()
    entries = []
    elapsed = 0
    for i, delay in enumerate((15, 30, 60, 120, 120, 120), start=1):
        failed_at = elapsed + 1
        at = (datetime.fromisoformat(FIRST_POLL) + timedelta(minutes=failed_at)).isoformat()
        entries.append(_recovery_entry(event, at=at, reason="connect_error",
                                       outcome_disposition="transient_provider",
                                       outcome_tool_call_count=0))
        _write_recovery(tmp_path, entries=entries)
        elapsed = failed_at + delay
        if recover and i == 3:
            assert tick(elapsed - 1) == []
            event, = tick(elapsed)
            assert event["attempt"] == 1
            assert tick(elapsed + 15, reviews=[_submitted(at=at)]) == []
            return
        if i == 6:
            notice, = tick(failed_at + 5)
            assert notice["signal"] == "pr_review_request_gave_up"
            assert notice["attempts"] == 0
            assert notice["infrastructure_failures"] == 6
            assert notice["infrastructure_cause"] == "connect_error"
            assert tick(elapsed) == []
        else:
            assert tick(elapsed - 1) == []
            event, = tick(elapsed)
            assert event["attempt"] == 1


@pytest.mark.parametrize("reviewer", ["another-reviewer", ""])
def test_review_requested_other_reviewer_does_not_trigger(monkeypatch, tmp_path, capsys, reviewer):
    pr = _pr(requested=True)
    if reviewer:
        pr["requested_reviewers"] = [{"login": reviewer}]
    else:
        monkeypatch.setitem(globals(), "BOT", "")
    assert _retry_driver(monkeypatch, tmp_path, capsys, pr=pr)() == []


def test_review_request_removed_waits_then_rearms_after_rerequest(monkeypatch, tmp_path, capsys):
    pr = _pr(requested=True)
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=pr, mode="all")
    assert tick(check_state="queued") == []
    pr["requested_reviewers"] = []
    assert tick(15) == []
    pr["requested_reviewers"] = [{"login": BOT}]
    assert tick(30, timeline=[_request("2026-10-27T18:50:00Z")])[0]["event_type"] == "pr_review_requested"


def test_removed_request_rearms_after_give_up(monkeypatch, tmp_path, capsys):
    pr = _pr(requested=True)
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=pr)
    event, = tick()
    _write_recovery(tmp_path, entries=[_recovery_entry(
        event, at="2026-10-27T18:40:00+00:00",
    ) | {"attempts": 3}])
    notice, = tick(15)
    assert notice["signal"] == "pr_review_request_gave_up"
    pr["requested_reviewers"] = []
    assert tick(30) == []
    pr["requested_reviewers"] = [{"login": BOT}]
    assert tick(45, timeline=[_request("2026-10-27T18:55:00Z")]) == []
    retried, = tick(60, timeline=[_request("2026-10-27T19:05:00Z")])
    assert retried["attempt"] == 1
    assert retried["recovery_key"] != event["recovery_key"]


@pytest.mark.parametrize("rejected", [
    {"state": "PENDING"}, {"user": {"login": "another-reviewer"}}, {"commit_id": "old"},
])
def test_only_substantive_same_head_review_by_self_settles_recovery(monkeypatch, tmp_path, capsys, rejected):
    tick = _retry_driver(monkeypatch, tmp_path, capsys)
    first, = tick()
    _write_recovery(tmp_path, entries=[_recovery_entry(first, at="2026-10-27T18:40:00+00:00")])
    assert tick(15, reviews=[_submitted(**rejected)])[0]["attempt"] == 2
    assert tick(30, reviews=[_submitted()]) == []


@pytest.mark.parametrize("marked", [False, True])
def test_only_ci_deferred_current_head_review_gets_lightweight_followup(monkeypatch, tmp_path, capsys, marked):
    pr = _pr()
    # Keep the real CI pass enabled from the first tick; a monkeypatch on
    # an earlier tick otherwise remains active for the rest of this test.
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=pr, mode="all", ci_failure=True)
    assert tick(check_state=None, run_state="in_progress") == []
    initial, = tick(60, check_state=None, status_state="pending")
    marker = poller.ci_pending_review_marker(REPO, 42, "new", BOT)
    assert marker in initial["prompt"]
    review = _submitted(at="2026-10-27T19:31:00Z", body=marker if marked else "Unresolved questions")
    completed = tick(75, check_state=None, status_state="success", reviews=[review])
    assert [event["event_type"] for event in completed] == (["pr_checks_completed"] if marked else [])
    if marked:
        assert "approve without a full re-review" in completed[0]["prompt"]
    assert tick(90, check_state=None, status_state="success", reviews=[review]) == []


@pytest.mark.parametrize("starved_min", [90, None], ids=["opted-in", "non-opted-in"])
def test_ci_completion_after_requested_ci_pending_review(monkeypatch, tmp_path, capsys, starved_min):
    pr = _pr(requested=True)
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=pr, ci_failure=True)
    previous = _submitted(at="2026-10-27T18:22:00Z")
    requested_at = "2026-10-27T18:26:00+00:00"
    pending = dict(check_state=None, status_state="pending", starved_min=starved_min,
                   reviews=[previous], timeline=[_request(requested_at)])
    assert tick(**pending) == []
    offered, = tick(95, **pending)
    assert offered["event_type"] == "pr_review_requested"
    assert offered["review_request_at"] == requested_at
    marker = poller.ci_pending_review_marker(REPO, 42, offered["head_sha"], BOT)
    assert marker in offered["prompt"]

    pr["requested_reviewers"] = []
    submitted_at = "2026-10-27T20:06:00Z"
    completion = dict(check_state=None, status_state="success", starved_min=starved_min,
                      reviews=[previous, _submitted(at=submitted_at, body=marker)])
    followup, = tick(110, **completion)
    assert followup["event_type"] == "pr_checks_completed"
    assert followup["head_sha"] == offered["head_sha"]
    assert "CI is green; approve without a full re-review" in followup["prompt"]
    assert tick(120, **completion) == []


@pytest.mark.parametrize("starved_min", [90, None], ids=["opted-in", "non-opted-in"])
def test_feedback_during_a_repeated_request_keeps_the_ci_followup(monkeypatch, tmp_path, capsys, starved_min):
    pr = _pr(requested=True)
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=pr, mode="all", ci_failure=True)
    question = _submitted(at="2026-10-27T18:22:00Z", body="Why is this needed?")
    common = dict(starved_min=starved_min, timeline=[_request("2026-10-27T18:26:00+00:00")])
    assert tick(reviews=[question], **CI_PENDING, **common) == []
    answer = {**_activity("issue_comment", "I answered your question"), "created_at": "2026-10-27T18:40:00Z"}
    feedback, = tick(15, kind="issue_comment", item=answer, reviews=[question], **CI_PENDING, **common)
    assert feedback["event_type"] == "issue_comment"

    # The early review settles the request, which GitHub then removes.
    pr["requested_reviewers"] = []
    marker = poller.ci_pending_review_marker(REPO, 42, "new", BOT)
    reviews = [question, _submitted(at="2026-10-27T18:50:00Z", body=marker)]
    followup, = tick(30, reviews=reviews, **CI_GREEN, **common)
    assert followup["event_type"] == "pr_checks_completed"
    assert tick(45, reviews=reviews, **CI_GREEN, **common) == []


def test_request_after_a_ci_pending_review_gets_its_own_review(monkeypatch, tmp_path, capsys):
    pr = _pr()
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=pr, mode="all", ci_failure=True)
    review = _ci_pending_review(tick)
    pr["requested_reviewers"] = [{"login": BOT}]
    events = tick(75, reviews=[review], timeline=[_request("2026-10-27T19:40:00+00:00")], **CI_GREEN)
    assert [event["event_type"] for event in events] == ["pr_review_requested"]


def test_starved_ci_queue_age_refusal_gets_one_uncharged_reoffer(monkeypatch, tmp_path, capsys):
    pr = _pr(requested=True)
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=pr, ci_failure=True)
    assert tick(check_state="queued", starved_min=90) == []
    first, = tick(95, check_state="queued", starved_min=90)
    assert first["event_type"] == "pr_review_requested"
    assert first["attempt"] == 1
    marker = poller.ci_pending_review_marker(REPO, 42, "new", BOT)
    assert marker in first["prompt"]

    # The late-queued job was still too young at the first offer. A submitted
    # COMMENT clears requested_reviewers, but must not settle this head's CI.
    pr["requested_reviewers"] = []
    reason = "CI job has not been queued for the required time"
    start = datetime.fromisoformat(FIRST_POLL)
    at = (start + timedelta(minutes=96)).isoformat()
    review = _submitted(at=at, body=f"{reason}\n{marker}")
    assert tick(190, check_state="queued", starved_min=90, reviews=[review]) == []
    followup, = tick(191, check_state="queued", starved_min=90, reviews=[review])
    assert followup["event_type"] == "pr_ci_starved_retry"
    assert followup["reason"] == "queued_job_too_young"
    assert followup["head_sha"] == first["head_sha"]
    assert followup["recovery_key"] != first["recovery_key"]
    assert "attempt" not in followup
    assert "earlier approval was refused because a queued job was too young" in followup["prompt"]
    assert marker in followup["prompt"]

    _write_recovery(tmp_path, entries=[_recovery_entry(followup, at=at)])
    charged, pending, found, *_ = poller._review_recovery_state(REPO, "42", head_sha="new")
    assert not (charged or pending or found)
    assert tick(192, check_state="queued", starved_min=90, reviews=[review]) == []

    # A new request replaces the ordinary review entry on the same head.
    pr["requested_reviewers"] = [{"login": BOT}]
    requested_at = (start + timedelta(minutes=195)).isoformat()
    rerequest = dict(check_state="queued", starved_min=90, reviews=[review],
                     timeline=[_request(requested_at)])
    assert tick(200, **rerequest) == []
    offered, = tick(295, **rerequest)
    assert offered["event_type"] == "pr_review_requested"
    assert offered["head_sha"] == first["head_sha"]
    assert offered["review_request_at"] == requested_at

    # The new refusal is after the request and has aged a full extra wait.
    pr["requested_reviewers"] = []
    later_at = (start + timedelta(minutes=296)).isoformat()
    reviews = [review, _submitted(at=later_at, body=f"{reason}\n{marker}")]
    events = tick(391, check_state="queued", starved_min=90, reviews=reviews)
    assert [event["event_type"] for event in events] == []

    # A later ordinary CI completion is still eligible after the extra offer.
    completed, = tick(400, check_state="completed", starved_min=90, reviews=reviews)
    assert completed["event_type"] == "pr_checks_completed"


@pytest.mark.parametrize("case", [
    "not-opted-in", "wrong-head", "wrong-reviewer", "wrong-verdict", "no-ci-marker",
    "no-queue-age-refusal", "job-started", "check-on-other-head", "inflight", "new-request",
    "untrusted-author-with-assignment",
])
def test_starved_ci_reoffer_requires_exact_head_bot_refusal(monkeypatch, tmp_path, capsys, case):
    pr = _pr(requested=case == "new-request")
    timeline = []
    if case == "new-request":
        timeline.append(_request("2026-10-27T18:35:00Z"))
    elif case == "untrusted-author-with-assignment":
        pr["user"]["login"] = "outsider"
        pr["assignees"] = [{"login": BOT}]

        def attest(endpoint, token):
            assert (endpoint, token) == (f"repos/{REPO}/collaborators/operator", "token")
            return 204, None

        monkeypatch.setattr(poller, "_github_api_attestation", attest)
        timeline.append({
            "event": "assigned", "id": 1, "assignee": {"login": BOT},
            "actor": {"login": "operator"}, "created_at": FIRST_POLL,
        })
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=pr, ci_failure=True)
    marker = poller.ci_pending_review_marker(REPO, 42, "new", BOT)
    reason = "CI job has not been queued for the required time"
    review = _submitted(at=FIRST_POLL, body=f"{reason}\n{marker}")
    changes = {
        "wrong-head": {"commit_id": "old"},
        "wrong-reviewer": {"user": {"login": "alice"}},
        "wrong-verdict": {"state": "CHANGES_REQUESTED"},
        "no-ci-marker": {"body": reason},
        "no-queue-age-refusal": {"body": f"CI exception requires a passing local verify attestation\n{marker}"},
    }
    review.update(changes.get(case, {}))
    if case == "inflight":
        _write_recovery(tmp_path, entries=[_recovery_entry({
            "event_type": "pr_review_requested", "repo": REPO, "number": 42, "head_sha": "new",
        })])
    events = tick(
        120, check_state="in_progress" if case == "job-started" else "queued",
        check_head="old" if case == "check-on-other-head" else None,
        starved_min=None if case == "not-opted-in" else 90, reviews=[review], timeline=timeline,
    )
    if case == "untrusted-author-with-assignment":
        assert [event.get("signal") for event in events] == ["pr_auto_review_skipped_untrusted_author"]
    else:
        assert events == []


def test_starved_ci_reoffer_waits_for_a_feedback_turn(monkeypatch, tmp_path, capsys):
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=_pr(), mode="all", ci_failure=True)
    marker = poller.ci_pending_review_marker(REPO, 42, "new", BOT)
    review = _submitted(at=FIRST_POLL, body=f"CI job has not been queued for the required time\n{marker}")
    queued = dict(check_state="queued", starved_min=90, reviews=[review])
    comment = {**_later_comment(), "created_at": "2026-10-27T18:45:00Z"}
    feedback, = tick(20, kind="issue_comment", item=comment, **queued)
    assert feedback["event_type"] == "issue_comment"
    _accept_feedback_turn(monkeypatch, tmp_path, minutes=21)
    assert tick(120, **queued) == []
    _log_outcome(tmp_path, minutes=121)
    event, = tick(122, **queued)
    assert event["event_type"] == "pr_ci_starved_retry"


def test_overlapping_tick_cannot_enter_cursor_transaction(monkeypatch, tmp_path):
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    ticks = []
    monkeypatch.setattr(poller, "_poll", lambda: ticks.append("ran"))
    with (tmp_path / "cursor.lock.tmp").open("a") as competing_tick:
        fcntl.flock(competing_tick, fcntl.LOCK_EX)
        poller.main()
        assert ticks == []
    poller.main()
    assert ticks == ["ran"]


def test_requested_only_preserves_mentions_and_untrusted_notices(monkeypatch, tmp_path, capsys):
    events, _ = _drive(monkeypatch, tmp_path, capsys, mode="requested-only", pr=_pr(),
                       comment=True)
    assert [e["event_type"] for e in events] == ["issue_comment"]


def test_requested_only_preserves_untrusted_notices(monkeypatch, tmp_path, capsys):
    events, _ = _drive(monkeypatch, tmp_path, capsys, mode="requested-only", pr=_pr("outsider"))
    assert [e["signal"] for e in events] == ["pr_auto_review_skipped_untrusted_author"]


def test_requested_only_preserves_own_pr_feedback(monkeypatch, tmp_path, capsys):
    events, _ = _drive(monkeypatch, tmp_path, capsys, mode="requested-only", pr=_pr(BOT),
                       comment=True)
    [event] = events
    assert event["event_type"] == "issue_comment"
    assert event["author"] == BOT and event["actor"] == "alice"
    assert event["pr_remediation_review"] is True
    prompt = event["prompt"]
    assert "exact-head, review-only triage" in prompt
    assert "Do not edit the checkout, commit or push" in prompt
    assert "Leave remediation and publication to Worklink" in prompt
    assert "repo_commit" not in prompt and "repo_push" not in prompt


def test_requested_only_preserves_own_pr_ci_remediation(monkeypatch, tmp_path, capsys):
    head = "a" * 40
    events, _ = _drive(monkeypatch, tmp_path, capsys, mode="requested-only", pr=_pr(BOT, sha=head),
                       ci_failure=True)
    [event] = events
    assert event["event_type"] == "pr_ci_failure"
    assert event["author"] == BOT and event["head_sha"] == head
    assert event["pr_remediation_review"] is True
    [check] = event["failed_checks"]
    assert check["id"] == 99 and check["conclusion"] == "failure"
    assert check["details_url"] == f"https://github.com/{REPO}/actions/runs/102/job/103"


def _activity(kind, body):
    item = {
        "id": 123, "user": {"login": "collaborator"}, "body": body,
        "created_at": "2026-10-27T18:20:00Z",
        "html_url": f"https://github.com/{REPO}/pull/42#comment-123",
    }
    if kind == "issue_comment":
        item["issue_url"] = f"https://api.github.com/repos/{REPO}/issues/42"
    elif kind == "pr_review_comment":
        item["pull_request_url"] = f"https://api.github.com/repos/{REPO}/pulls/42"
    else:
        item.update(submitted_at=item["created_at"], state="COMMENTED")
    return item


FEEDBACK_KINDS = ["issue_comment", "pr_review_comment", "pr_review"]
CI_PENDING = dict(check_state=None, status_state="pending")
CI_GREEN = dict(check_state=None, status_state="success")


@pytest.mark.parametrize(("outcome", "verdict"), [
    ("success", "approve without a full re-review"), ("failure", "Request changes"),
])
@pytest.mark.parametrize("kind", FEEDBACK_KINDS)
def test_feedback_during_ci_wait_keeps_the_ci_followup(monkeypatch, tmp_path, capsys, kind, outcome, verdict):
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=_pr(), mode="all", ci_failure=True)
    # The feedback is handled at once, although the ordinary review still waits.
    feedback, = tick(kind=kind, item=_activity(kind, "No blocking findings"), **CI_PENDING)
    assert feedback["event_type"] == kind
    marker = poller.ci_pending_review_marker(REPO, 42, "new", BOT)

    review = _submitted(at="2026-10-27T18:36:00Z", body=f"No findings.\n{marker}")
    assert tick(15, reviews=[review], **CI_PENDING) == []
    completed = dict(check_state=None, status_state=outcome, reviews=[review])
    followup, = tick(30, **completed)
    assert followup["event_type"] == "pr_checks_completed"
    assert followup["head_sha"] == "new"
    assert verdict in followup["prompt"]
    assert tick(120, **completed) == []


@pytest.mark.parametrize("state", ["APPROVED", "CHANGES_REQUESTED"])
def test_verdict_of_another_reviewer_keeps_the_ci_followup(monkeypatch, tmp_path, capsys, state):
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=_pr(), mode="all", ci_failure=True)
    item = {**_activity("pr_review", "My verdict"), "state": state}
    feedback, *signals = tick(kind="pr_review", item=item, **CI_PENDING)
    assert not any("event_type" in signal for signal in signals)
    marker = poller.ci_pending_review_marker(REPO, 42, "new", BOT)
    assert feedback["state"] == state
    followup, = tick(15, reviews=[_submitted(at="2026-10-27T18:36:00Z", body=marker)], **CI_GREEN)
    assert followup["event_type"] == "pr_checks_completed"


def _ci_pending_review(tick, **kwargs):
    """The ordinary review ran before CI was done and is waiting for it."""
    assert tick(**CI_PENDING, **kwargs) == []
    initial, = tick(60, **CI_PENDING, **kwargs)
    marker = poller.ci_pending_review_marker(REPO, 42, "new", BOT)
    assert marker in initial["prompt"]
    return _submitted(at="2026-10-27T19:31:00Z", body=marker)


def _later_comment(kind="issue_comment"):
    return {**_activity(kind, "Please look at this as well"), "created_at": "2026-10-27T19:40:00Z"}


@pytest.mark.parametrize("ci_only", [True, False], ids=["ci-only", "open-question"])
def test_feedback_after_a_ci_pending_review_keeps_the_ci_followup(monkeypatch, tmp_path, capsys, ci_only):
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=_pr(), mode="all", ci_failure=True)
    first = _ci_pending_review(tick)
    feedback, = tick(75, kind="issue_comment", item=_later_comment(), reviews=[first], **CI_PENDING)
    assert feedback["event_type"] == "issue_comment"

    # The latest review decides: a question must not look like a CI-only hold.
    body = first["body"] if ci_only else f"Why is this needed? I left out {first['body']} on purpose."
    latest = _submitted(at="2026-10-27T19:46:00Z", body=body)
    events = tick(90, reviews=[first, latest], **CI_GREEN)
    assert [event["event_type"] for event in events] == (["pr_checks_completed"] if ci_only else [])


@pytest.mark.parametrize("ci_only", [True, False], ids=["ci-only", "open-question"])
@pytest.mark.parametrize("mode", ["requested-only", "all"])
def test_feedback_on_an_unrecorded_head_needs_the_marker(monkeypatch, tmp_path, capsys, mode, ci_only):
    pr = _pr()
    pr["created_at"] = SINCE  # Open before the first poll: no ordinary review of this head.
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=pr, mode=mode, ci_failure=True)
    feedback, = tick(heads={"42": "new"}, kind="issue_comment",
                     item=_activity("issue_comment", "@bot please look"), **CI_PENDING)
    assert feedback["event_type"] == "issue_comment"
    marker = poller.ci_pending_review_marker(REPO, 42, "new", BOT)
    review = _submitted(at="2026-10-27T18:36:00Z", body=marker if ci_only else "Why is this needed?")
    events = tick(15, reviews=[review], **CI_GREEN)
    assert [event["event_type"] for event in events] == (["pr_checks_completed"] if ci_only else [])


def test_comment_does_not_turn_an_open_question_into_a_ci_only_hold(monkeypatch, tmp_path, capsys):
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=_pr(), mode="all", ci_failure=True)
    # The ordinary review was asked for the marker and left it out.
    review = {**_ci_pending_review(tick), "body": "Why is this needed?"}
    feedback, = tick(75, kind="issue_comment", item=_later_comment(), reviews=[review], **CI_PENDING)
    assert feedback["event_type"] == "issue_comment"
    assert tick(90, reviews=[review], **CI_GREEN) == []


@pytest.mark.parametrize("mode", ["requested-only", "all"])
def test_review_older_than_the_first_feedback_needs_no_marker(monkeypatch, tmp_path, capsys, mode):
    pr = _pr()
    pr["created_at"] = SINCE  # Open before the first poll: no ordinary review of this head.
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=pr, mode=mode, ci_failure=True)
    review = _submitted(at="2026-10-27T18:36:00Z", body="No findings, waiting for CI.")
    comment = {**_activity("issue_comment", "@bot please look"), "created_at": "2026-10-27T18:40:00Z"}
    feedback, = tick(15, heads={"42": "new"}, kind="issue_comment", item=comment, reviews=[review], **CI_PENDING)
    assert feedback["event_type"] == "issue_comment"
    followup, = tick(30, reviews=[review], **CI_GREEN)  # The turn only replied.
    assert followup["event_type"] == "pr_checks_completed"


def test_review_between_two_feedback_turns_needs_the_marker(monkeypatch, tmp_path, capsys):
    pr = _pr()
    pr["created_at"] = SINCE
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=pr, mode="all", ci_failure=True)
    tick(heads={"42": "new"}, kind="issue_comment",
         item=_activity("issue_comment", "@bot please look"), **CI_PENDING)
    review = _submitted(at="2026-10-27T18:36:00Z", body="Why is this needed?")
    second = {**_activity("issue_comment", "@bot and this"), "id": 124, "created_at": "2026-10-27T18:40:00Z"}
    feedback, = tick(15, kind="issue_comment", item=second, reviews=[review], **CI_PENDING)
    assert feedback["event_type"] == "issue_comment"
    assert tick(30, reviews=[review], **CI_GREEN) == []


def test_feedback_read_twice_does_not_make_a_newer_review_older(monkeypatch, tmp_path, capsys):
    pr = _pr()
    pr["created_at"] = SINCE
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=pr, mode="all", ci_failure=True)
    theirs = {**_activity("pr_review", "Looks odd"), "id": 501, "commit_id": "new"}
    passes = dict(kind="pr_review_comment", reply_items=[])  # Keeps the real review pass enabled.
    feedback, = tick(heads={"42": "new"}, reviews=[theirs], **passes, **CI_PENDING)
    assert feedback["event_type"] == "pr_review"
    cursor = json.loads(poller.CURSOR_FILE.read_text())
    poller.CURSOR_FILE.write_text(json.dumps({**cursor, "last_checked": SINCE}))  # The poll was truncated.
    question = _submitted(at="2026-10-27T18:36:00Z", body="Why is this needed?")
    repeated, = tick(15, reviews=[theirs, question], **passes, **CI_PENDING)
    assert repeated["event_type"] == "pr_review"
    assert tick(30, reviews=[theirs, question], **passes, **CI_GREEN) == []


def test_feedback_read_twice_holds_the_followup_again(monkeypatch, tmp_path, capsys):
    pr = _pr()
    pr["created_at"] = SINCE
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=pr, mode="all", ci_failure=True)
    theirs = {**_activity("pr_review", "Looks odd"), "id": 501, "commit_id": "new"}
    passes = dict(kind="pr_review_comment", reply_items=[])
    tick(heads={"42": "new"}, reviews=[theirs], **passes, **CI_PENDING)
    cursor = json.loads(poller.CURSOR_FILE.read_text())
    poller.CURSOR_FILE.write_text(json.dumps({**cursor, "last_checked": SINCE}))
    review = _submitted(at="2026-10-27T18:36:00Z", body=poller.ci_pending_review_marker(REPO, 42, "new", BOT))
    repeated, = tick(15, reviews=[theirs, review], **passes, **CI_GREEN)
    assert repeated["event_type"] == "pr_review"
    followup, = tick(30, reviews=[theirs, review], **passes, **CI_GREEN)
    assert followup["event_type"] == "pr_checks_completed"


@pytest.mark.parametrize("extra", [{}, {"starved_retry_offered": True}, {"reviewed_at": "2026-10-27T18:36:00+00:00"}])
def test_only_a_head_known_from_feedback_alone_excuses_a_missing_marker(extra):
    entry = {"feedback_since": "2026-10-27T18:40:00+00:00", "feedback_turns": {"source": "2026-10-27T18:40:00+00:00"}}
    review = _submitted(at="2026-10-27T18:36:00Z", body="Waiting for CI.")
    assert poller._review_predates_feedback({**entry, **extra}, review) is not bool(extra)


@pytest.mark.parametrize("outcome", ["turn_completed", "turn_failed", "poller_delivery_stale_dropped"])
def test_ci_followup_waits_for_a_feedback_turn(monkeypatch, tmp_path, capsys, outcome):
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=_pr(), mode="all", ci_failure=True)
    review = _ci_pending_review(tick)
    feedback, = tick(75, kind="issue_comment", item=_later_comment(), reviews=[review], **CI_PENDING)
    assert feedback["event_type"] == "issue_comment"
    _accept_feedback_turn(monkeypatch, tmp_path, minutes=76)
    _log_outcome(tmp_path, minutes=77, turn="another-turn", kind=outcome)
    assert tick(90, reviews=[review], **CI_GREEN) == []
    _log_outcome(tmp_path, minutes=91, kind=outcome)
    followup, = tick(105, reviews=[review], **CI_GREEN)
    assert followup["event_type"] == "pr_checks_completed"


def test_ci_followup_waits_for_each_of_two_feedback_turns(monkeypatch, tmp_path, capsys):
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=_pr(), mode="all", ci_failure=True)
    review = _ci_pending_review(tick)
    tick(75, kind="issue_comment", item=_later_comment(), reviews=[review], **CI_PENDING)
    _accept_feedback_turn(monkeypatch, tmp_path, minutes=76)
    _log_outcome(tmp_path, minutes=77)
    # The first turn is over, but the framework has not recorded the second one yet.
    second = {**_later_comment(), "id": 124, "created_at": "2026-10-27T19:55:00Z"}
    events = tick(90, kind="issue_comment", item=second, reviews=[review], **CI_GREEN)
    assert [event["event_type"] for event in events] == ["issue_comment"]
    _accept_feedback_turn(monkeypatch, tmp_path, minutes=91, feedback_id=124, turn="turn-2")
    _log_outcome(tmp_path, minutes=92, turn="turn-2")
    followup, = tick(100, reviews=[review], **CI_GREEN)
    assert followup["event_type"] == "pr_checks_completed"


def test_ci_followup_does_not_wait_for_a_turn_the_framework_settled(monkeypatch, tmp_path, capsys):
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=_pr(), mode="all", ci_failure=True)
    review = _ci_pending_review(tick)
    tick(75, kind="issue_comment", item=_later_comment(), reviews=[review], **CI_PENDING)
    _accept_feedback_turn(monkeypatch, tmp_path, minutes=76, turn=None)
    followup, = tick(90, reviews=[review], **CI_GREEN)
    assert followup["event_type"] == "pr_checks_completed"


def test_ci_followup_does_not_wait_for_feedback_on_something_else(monkeypatch, tmp_path, capsys):
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=_pr(), mode="all", ci_failure=True)
    review = _ci_pending_review(tick)
    tick(75, kind="issue_comment", item=_later_comment(), reviews=[review], **CI_PENDING)
    _accept_feedback_turn(monkeypatch, tmp_path, minutes=76, feedback_id=999)
    followup, = tick(90, reviews=[review], **CI_GREEN)
    assert followup["event_type"] == "pr_checks_completed"


@pytest.mark.parametrize("kind", ["issue_comment", "pr_review_comment"])
def test_ci_followup_waits_for_feedback_from_the_same_poll(monkeypatch, tmp_path, capsys, kind):
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=_pr(), mode="all", ci_failure=True)
    # A kind without items keeps the real feedback passes enabled.
    review = _ci_pending_review(tick, kind="pr_review_comment", reply_items=[])
    events = tick(75, kind=kind, item=_later_comment(kind), reviews=[review], **CI_GREEN)
    assert [event["event_type"] for event in events] == [kind]
    followup, = tick(85, reviews=[review], **CI_GREEN)
    assert followup["event_type"] == "pr_checks_completed"


@pytest.mark.parametrize("kind", FEEDBACK_KINDS)
def test_ordinary_review_waits_for_a_feedback_turn(monkeypatch, tmp_path, capsys, kind):
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=_pr(), mode="all", ci_failure=True)
    feedback, = tick(kind=kind, item=_activity(kind, "Nice"), **CI_PENDING)
    assert tick(4, **CI_GREEN) == []  # Not recorded by the framework yet.
    assert feedback["event_type"] == kind
    _accept_feedback_turn(monkeypatch, tmp_path, minutes=1, kind=kind)
    assert tick(15, **CI_GREEN) == []
    _log_outcome(tmp_path, minutes=20)  # The turn completed with a reply only.
    event, = tick(30, **CI_GREEN)
    assert event["event_type"] == "pr_opened"


@pytest.mark.parametrize("waiting", ["pr_opened", "pr_review_requested", "pr_checks_completed"])
def test_lost_feedback_turn_holds_reviews_back_for_two_hours(monkeypatch, tmp_path, capsys, waiting):
    pr = _pr()
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=pr, mode="all", ci_failure=True)
    context = dict(reviews=[] if waiting == "pr_opened" else [_ci_pending_review(tick)])
    tick(75, kind="issue_comment", item=_later_comment(), **context, **CI_PENDING)
    if waiting == "pr_review_requested":
        pr["requested_reviewers"] = [{"login": BOT}]
        context["timeline"] = [_request("2026-10-27T20:00:00+00:00")]
    # A shutdown cancelled the turn, so no outcome is ever logged.
    _accept_feedback_turn(monkeypatch, tmp_path, minutes=76)
    assert tick(195, **context, **CI_GREEN) == []
    event, = tick(196, **context, **CI_GREEN)
    assert event["event_type"] == waiting


def test_lost_feedback_turn_does_not_hide_one_that_may_still_run(monkeypatch, tmp_path, capsys):
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=_pr(), mode="all", ci_failure=True)
    review = _ci_pending_review(tick)
    tick(75, kind="issue_comment", item=_later_comment(), reviews=[review], **CI_PENDING)
    second = {**_later_comment(), "id": 124, "created_at": "2026-10-27T21:15:00Z"}
    tick(170, kind="issue_comment", item=second, reviews=[review], **CI_PENDING)
    _accept_feedback_turn(monkeypatch, tmp_path, minutes=76)
    _accept_feedback_turn(monkeypatch, tmp_path, minutes=171, feedback_id=124, turn="turn-2")
    assert tick(200, reviews=[review], **CI_GREEN) == []
    _log_outcome(tmp_path, minutes=201, turn="turn-2")
    followup, = tick(210, reviews=[review], **CI_GREEN)
    assert followup["event_type"] == "pr_checks_completed"


def test_review_of_a_draft_keeps_the_ci_followup_once_ready(monkeypatch, tmp_path, capsys):
    pr = {**_pr(), "draft": True}
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=pr, mode="all", ci_failure=True)
    feedback, = tick(kind="pr_review", item=_activity("pr_review", "Looks fine"), **CI_PENDING)
    marker = poller.ci_pending_review_marker(REPO, 42, "new", BOT)
    assert feedback["event_type"] == "pr_review"
    review = _submitted(at="2026-10-27T18:36:00Z", body=marker)
    assert tick(15, reviews=[review], **CI_GREEN) == []
    pr["draft"] = False
    followup, = tick(30, reviews=[review], **CI_GREEN)
    assert followup["event_type"] == "pr_checks_completed"


def test_new_head_replaces_a_ci_pending_feedback_review(monkeypatch, tmp_path, capsys):
    pr = _pr()
    tick = _retry_driver(monkeypatch, tmp_path, capsys, pr=pr, mode="all", ci_failure=True)
    feedback, = tick(kind="issue_comment", item=_activity("issue_comment", "Nice"), **CI_PENDING)
    marker = poller.ci_pending_review_marker(REPO, 42, "new", BOT)
    assert feedback["event_type"] == "issue_comment"
    review = _submitted(at="2026-10-27T18:36:00Z", body=marker)
    # A turn that still runs for the old head does not hold up the new one.
    _accept_feedback_turn(monkeypatch, tmp_path, minutes=0)
    pr["head"]["sha"] = "later"
    event, = tick(15, reviews=[review], **CI_GREEN)
    assert (event["event_type"], event["head_sha"]) == ("pr_synchronize", "later")


@pytest.mark.parametrize("missing", ["head", "login", "id"])
def test_feedback_without_head_login_or_id_is_not_recorded(monkeypatch, capsys, missing):
    monkeypatch.setattr(poller, "_gh_api", lambda *args, **kwargs: None)  # The PR lookup failed.
    review_heads = {}
    assert poller._emit_pr_review_needed(
        "Please look", token="token", reviewer="" if missing == "login" else BOT, review_heads=review_heads,
        event_type="issue_comment", repo=REPO, number=42, author="alice",
        **({} if missing == "head" else {"head_sha": "new"}), **({} if missing == "id" else {"feedback_id": 123}),
    )
    assert "Please look" in json.loads(capsys.readouterr().out)["prompt"]
    assert review_heads == {}


def test_review_of_own_pr_is_not_recorded(monkeypatch, tmp_path, capsys):
    approval = {**_activity("pr_review", "Looks fine"), "state": "APPROVED"}
    (event,), _ = _drive(monkeypatch, tmp_path, capsys, mode="all", pr=_pr(author=BOT),
                         heads={"42": "new"}, kind="pr_review", item=approval)
    assert event["event_type"] == "pr_review"
    assert "feedback_turns" not in poller.CURSOR_FILE.read_text()


@pytest.mark.parametrize("kind", ["issue_comment", "pr_review_comment", "pr_review"])
def test_requested_only_comment_scope_and_cursor(monkeypatch, tmp_path, capsys, kind):
    pr = _pr()
    pr["created_at"] = SINCE  # Only the comment can produce a turn.

    def poll(mode, item, *, root=None):
        return _drive(monkeypatch, tmp_path, capsys, mode=mode, pr=pr,
                      heads={"42": "new"}, kind=kind, item=item, reply_root=root)

    events, cursor = poll("requested-only", _activity(kind, "please fix the UI"))
    assert [event["signal"] for event in events] == ["pr_remediation_skipped_not_owned"]
    assert events[0]["by_event_type"] == {kind: 1}
    assert cursor["last_checked"] != SINCE
    # The same item is no longer in the since window after a mode switch.
    events, _ = poll("all", _activity(kind, "please fix the UI"))
    assert events == []


@pytest.mark.parametrize("kind", ["issue_comment", "pr_review_comment", "pr_review"])
@pytest.mark.parametrize("reason", ["own", "requested", "mention", "reply", "all"])
def test_comment_turns_when_addressed(monkeypatch, tmp_path, capsys, kind, reason):
    pr = _pr(author=BOT if reason == "own" else "alice", requested=reason == "requested")
    pr["created_at"] = SINCE
    item = _activity(kind, "Please fix")
    root = None
    if reason == "mention":
        item["body"] = "Hi @BoT, please fix"
    if reason == "reply":
        item["in_reply_to_id"] = 901
        root = {"id": 901, "user": {"login": BOT},
                "pull_request_url": f"https://api.github.com/repos/{REPO}/pulls/42"}
    if reason == "requested":
        # Isolate the comment pass: a new review-request turn on this same
        # tick coalesces an issue comment as supporting context.
        monkeypatch.setattr(poller, "_check_pr_pushes",
                            lambda *args, **kw: (0, {"42": "new"}, {}))
    events, _ = _drive(monkeypatch, tmp_path, capsys,
                       mode="all" if reason == "all" else "requested-only",
                       pr=pr, heads={"42": "new"}, kind=kind, item=item, reply_root=root)
    assert [event["event_type"] for event in events] == [kind]


@pytest.mark.parametrize("kind", ["issue_comment", "pr_review_comment", "pr_review"])
@pytest.mark.parametrize("body", ["```text\n@bot\n```", "~~~python\n@bot\n~~~",
                                  "    @bot", "\t@bot",
                                  "`@bot`", "hi @bot-team", "hi @bot_name",
                                  "x@bot", "@@bot"])
def test_code_and_partial_mentions_do_not_wake_bot(monkeypatch, tmp_path, capsys, kind, body):
    pr = _pr()
    pr["created_at"] = SINCE
    events, cursor = _drive(monkeypatch, tmp_path, capsys, mode="requested-only",
                            pr=pr, heads={"42": "new"}, kind=kind,
                            item=_activity(kind, body))
    assert events == []
    assert cursor["last_checked"] != SINCE


@pytest.mark.parametrize("kind", ["issue_comment", "pr_review_comment", "pr_review"])
@pytest.mark.parametrize("root", [
    {"id": 902, "user": {"login": BOT},
     "pull_request_url": f"https://api.github.com/repos/{REPO}/pulls/42"},
    {"id": 901, "user": {"login": "alice"},
     "pull_request_url": f"https://api.github.com/repos/{REPO}/pulls/42"},
    {"id": 901, "user": {"login": BOT},
     "pull_request_url": f"https://api.github.com/repos/{REPO}/pulls/43"},
])
def test_reply_must_reference_own_thread_on_same_pr(monkeypatch, tmp_path, capsys, kind, root):
    pr = _pr()
    pr["created_at"] = SINCE
    item = _activity(kind, "Please fix")
    item["in_reply_to_id"] = 901
    events, cursor = _drive(monkeypatch, tmp_path, capsys, mode="requested-only",
                            pr=pr, heads={"42": "new"}, kind=kind, item=item,
                            reply_root=root)
    assert events == []
    assert cursor["last_checked"] != SINCE


@pytest.mark.parametrize("root", [None, poller._GH_API_BUDGET_REFUSED, []],
                         ids=["api-error", "budget-refused", "malformed"])
def test_reply_root_unavailable_holds_cursor_and_retries(monkeypatch, tmp_path, capsys, root):
    pr = _pr()
    pr["created_at"] = SINCE
    item = _activity("pr_review_comment", "Please fix")
    item["in_reply_to_id"] = 901
    calls = []
    events, cursor = _drive(monkeypatch, tmp_path, capsys, mode="requested-only",
                            pr=pr, heads={"42": "new"}, kind="pr_review_comment",
                            item=item, reply_root=root, root_calls=calls)
    assert not [event for event in events if "event_type" in event]
    assert cursor["last_checked"] == SINCE
    assert len(calls) == 1
    assert any(event.get("truncated", {}).get("review_comment_reply_root") == 1
               for event in events)
    root = {"id": 901, "user": {"login": BOT},
            "pull_request_url": f"https://api.github.com/repos/{REPO}/pulls/42"}
    events, cursor = _drive(monkeypatch, tmp_path, capsys, mode="requested-only",
                            pr=pr, heads={"42": "new"}, kind="pr_review_comment",
                            item=item, reply_root=root, root_calls=calls)
    assert [event["event_type"] for event in events] == ["pr_review_comment"]
    assert cursor["last_checked"] != SINCE
    assert len(calls) == 2  # No negative cache survives into the next tick.


@pytest.mark.parametrize("available", [True, False])
def test_reply_root_is_cached_for_tick(monkeypatch, tmp_path, capsys, available):
    pr = _pr()
    pr["created_at"] = SINCE
    items = []
    for comment_id in (123, 124, 125):
        item = _activity("pr_review_comment", "Please fix")
        item.update(id=comment_id, in_reply_to_id=901)
        items.append(item)
    root = {"id": 901, "user": {"login": BOT},
            "pull_request_url": f"https://api.github.com/repos/{REPO}/pulls/42"}
    calls = []
    events, cursor = _drive(monkeypatch, tmp_path, capsys, mode="requested-only",
                            pr=pr, heads={"42": "new"}, kind="pr_review_comment",
                            reply_items=items, reply_root=root if available else None,
                            root_calls=calls)
    assert len(calls) == 1
    turns = [event for event in events if "event_type" in event]
    assert len(turns) == (3 if available else 0)
    assert (cursor["last_checked"] != SINCE) is available


def test_reply_root_lookup_obeys_passed_tick_budget(monkeypatch):
    pr = _pr()
    item = _activity("pr_review_comment", "Please fix")
    item["in_reply_to_id"] = 901
    budget = poller.TickBudget(hard_deadline_seconds=0)
    calls = []
    monkeypatch.setattr(poller, "_gh_api", lambda *args: calls.append(args))
    assert not poller._requested_only_comment_allowed(
        REPO, "token", pr, item, BOT, tick_budget=budget, reply_root_cache={})
    assert calls == []
    assert budget.hard_truncated
    assert budget.truncated == {"review_comment_reply_root": 1}


def test_missing_login_and_invalid_reply_id_fail_closed(monkeypatch):
    pr = _pr()
    item = _activity("pr_review_comment", "Please fix")
    item["in_reply_to_id"] = 901
    monkeypatch.setattr(poller, "_gh_api", lambda *args: {
        "id": 901, "user": {"login": ""},
        "pull_request_url": f"https://api.github.com/repos/{REPO}/pulls/42",
    })
    assert not poller._requested_only_comment_allowed(REPO, "token", pr, item, "")
    item["in_reply_to_id"] = None
    assert not poller._requested_only_comment_allowed(REPO, "token", pr, item, BOT)


def test_mention_after_prompt_preview_is_still_addressed(monkeypatch, tmp_path, capsys):
    pr = _pr()
    pr["created_at"] = SINCE
    events, _ = _drive(monkeypatch, tmp_path, capsys, mode="requested-only",
                       pr=pr, heads={"42": "new"}, kind="pr_review",
                       item=_activity("pr_review", "a" * 350 + " @bot"))
    assert [event["event_type"] for event in events] == ["pr_review"]


@pytest.mark.parametrize("bad", ["sometimes", None, True, 1])
def test_inventory_rejects_invalid_auto_review(tmp_path, bad):
    path = tmp_path / "repositories.yaml"
    path.write_text(yaml.safe_dump({"repositories": [{
        "slug": REPO, "root": str(tmp_path / "checkout"), "mode": "rw",
        "origin": f"https://github.com/{REPO}.git", "base_branch": "main",
        "auto_review": bad,
    }]}))
    with pytest.raises(ValueError, match="auto_review must be"):
        RepositoryInventory.load(path)
