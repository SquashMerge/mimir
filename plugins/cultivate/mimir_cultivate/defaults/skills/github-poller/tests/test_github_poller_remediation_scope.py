"""Exercise remediation admission through complete, offline poller ticks."""
from __future__ import annotations

import json
from hashlib import sha256

import pytest

from github_poller_test_support import poller


REPO = "owner/repo"
PR_URL = f"https://github.com/{REPO}/pull/42"
HEAD, BASE = "a" * 40, "b" * 40
SINCE = "2026-12-09T10:00:00Z"
HANDOFF = "2026-12-09T10:08:00Z"
AFTER = "2026-12-09T10:15:00Z"
NOW = "2026-12-09T10:30:00Z"
FOLLOWUP = "2026-12-09T11:15:00Z"


class Poll:
    def __init__(self, monkeypatch, tmp_path, capsys):
        self.capsys = capsys
        self.home = tmp_path / "home"
        self.home.mkdir()
        self.now = NOW
        self.pr = {
            "number": 42, "html_url": PR_URL, "state": "open", "title": "Fix tests",
            "created_at": "2026-12-09T10:01:00Z", "user": {"login": "alice"},
            "head": {"sha": HEAD, "ref": "feature", "repo": {"full_name": REPO}},
            "base": {"sha": BASE, "ref": "main"}, "mergeable": True,
        }
        self.behind = 0
        self.items = {}
        self.timeline = []
        self.checks = []
        self.runs = []
        self.jobs = {}
        self.collaborators = {"alice", "maintainer"}
        self.inventory()
        monkeypatch.setenv("MIMIR_HOME", str(self.home))
        monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", "bot")
        monkeypatch.setenv("GITHUB_REPOS", REPO)
        monkeypatch.delenv("MIMIR_FACTORY_PUBLISHING_IDENTITY", raising=False)
        monkeypatch.setattr(poller, "STATE_DIR", tmp_path / "state")
        monkeypatch.setattr(poller, "CURSOR_FILE", poller.STATE_DIR / "cursor.json")
        monkeypatch.setattr(poller, "_resolve_token", lambda: "token")
        monkeypatch.setattr(poller, "_utc_now_iso", lambda: self.now)
        monkeypatch.setattr(poller, "_gh_api", self.api)
        monkeypatch.setattr(poller, "_github_api_attestation", self.attest)
        monkeypatch.setattr(poller, "_head_ci_state", lambda *_: "completed")
        monkeypatch.setattr(poller, "_base_update_required", lambda *_: True)
        monkeypatch.setattr(poller, "_remediation_logs", lambda *_: "")
        poller._save_cursor({"last_checked": SINCE})

    def inventory(self, **settings):
        (self.home / "repositories.yaml").write_text(json.dumps({"repositories": [{
            "slug": REPO, "root": str(self.home / "checkout"), "mode": "rw",
            "origin": f"https://github.com/{REPO}.git", "base_branch": "main", **settings,
        }]}))

    def api(self, endpoint, token, *, paginate=True):
        if "/pulls?state=open" in endpoint:
            return [self.pr]
        if endpoint.endswith("/pulls/42"):
            return self.pr
        if endpoint.endswith("/issues/42"):
            return {"pull_request": {"url": PR_URL}, "state": "open"}
        if "/timeline?" in endpoint:
            return self.timeline
        if "/issues/comments?" in endpoint:
            return self.items.get("issue_comment", [])
        if "/pulls/comments?" in endpoint:
            return self.items.get("pr_review_comment", [])
        if endpoint.endswith("/reviews"):
            return self.items.get("pr_review", [])
        if "/check-runs?" in endpoint:
            return {"check_runs": self.checks, "total_count": len(self.checks)}
        if "/actions/runs?" in endpoint:
            return {"workflow_runs": self.runs, "total_count": len(self.runs)}
        if "/actions/jobs/" in endpoint:
            return self.jobs.get(endpoint)
        for run in self.runs:
            # Each run attempt's own record and job inventory.
            path = f"repos/{REPO}/actions/runs/{run['id']}"
            if endpoint in (path, f"{path}/attempts/1"):
                return run
            if endpoint == f"{path}/attempts/1/jobs?per_page=100":
                jobs = [job for job in self.jobs.values() if job["run_id"] == run["id"]]
                return {"jobs": jobs, "total_count": len(jobs)}
        if "/git/ref/heads/" in endpoint:
            return {"ref": "refs/heads/main", "object": {"sha": BASE, "type": "commit"}}
        if "/compare/" in endpoint:
            return {"behind_by": self.behind}
        if "/commits/" in endpoint:
            return {"commit": {"committer": {"date": SINCE}}}
        return []

    def attest(self, endpoint, token):
        slug, login = endpoint.removeprefix("repos/").split("/collaborators/")
        assert slug == REPO and token == "token"
        if login == "unavailable":
            return None
        return (204 if login in self.collaborators else 404), None

    def feedback(self, kind, body, *, author="maintainer", state="COMMENTED", at=HANDOFF):
        item = {"id": 19, "body": body, "user": {"login": author}, "created_at": at, "updated_at": at}
        if kind == "issue_comment":
            item.update(html_url=f"{PR_URL}#issuecomment-19",
                        issue_url=f"https://api.github.com/repos/{REPO}/issues/42")
        elif kind == "pr_review_comment":
            item.update(html_url=f"{PR_URL}#discussion_r19", path="app.py",
                        pull_request_url=f"https://api.github.com/repos/{REPO}/pulls/42")
        else:
            item.update(html_url=f"{PR_URL}#pullrequestreview-19", state=state, submitted_at=at)
        self.items[kind] = [item]

    def red(self, at=AFTER):
        completed = {"status": "completed", "conclusion": "failure", "head_sha": HEAD}
        self.checks = [dict(
            completed, name="tests", id=1, completed_at=at,
            details_url=f"https://github.com/{REPO}/actions/runs/2/job/3",
            check_suite={"id": 4}, app={"slug": "github-actions", "id": 15368},
        )]
        self.runs = [dict(
            completed, id=2, check_suite_id=4, workflow_id=5, run_number=1, run_attempt=1,
            event="pull_request", head_branch="feature", repository={"full_name": REPO},
        )]
        self.jobs[f"repos/{REPO}/actions/jobs/3"] = dict(
            completed, id=3, name="tests", completed_at=at, run_id=2, run_attempt=1,
            run_url=f"https://api.github.com/repos/{REPO}/actions/runs/2",
            check_run_url=f"https://api.github.com/repos/{REPO}/check-runs/1",
        )

    def assignment(self, *, actor="maintainer", target="bot", event="assigned", at=HANDOFF):
        self.pr["assignees"] = [{"login": "BOT"}]
        self.timeline.append({"id": len(self.timeline) + 1, "event": event, "assignee": {"login": target},
                              "actor": {"login": actor}, "created_at": at})

    def tick(self, monkeypatch):
        monkeypatch.setattr(poller, "_PROCESS_START", poller.time.monotonic())
        poller.main()
        return [json.loads(line) for line in self.capsys.readouterr().out.splitlines()]


@pytest.fixture
def tick(monkeypatch, tmp_path, capsys):
    return Poll(monkeypatch, tmp_path, capsys)


def _turns(events, event_type):
    return [item["prompt"] for item in events if item.get("event_type") == event_type and "prompt" in item]


def _skipped(events):
    signals = [item for item in events if item.get("signal") == "pr_remediation_skipped_not_owned"]
    if not signals:
        return {}
    [signal] = signals
    assert "prompt" not in signal
    assert signal["count"] == sum(signal["by_event_type"].values())
    return signal["by_event_type"]


@pytest.mark.parametrize("event", [
    "pr_ci_failure", "pr_mergeability_conflicting", "pr_mergeability_rebase", "pr_changes_requested_stale",
])
@pytest.mark.parametrize("owner", ["none", "self", "assigned", "publisher"])
def test_pr_remediation_framework_turns_require_same_repo_bot_author(tick, monkeypatch, event, owner):
    if owner == "self":
        tick.pr["user"]["login"] = "bot"
    elif owner == "assigned":
        tick.assignment()
    elif owner == "publisher":
        # Owner ruling 7 (#2379): Worklink's recorded publication under the
        # configured publishing identity stays eligible for mergeability triage.
        monkeypatch.setenv("MIMIR_FACTORY_PUBLISHING_IDENTITY", "alice")
        evidence = tick.home / "state/worklink/evidence/100-1.json"
        evidence.parent.mkdir(parents=True)
        evidence.write_text(json.dumps({"pr_url": PR_URL, "branch": "feature", "head_sha": "c" * 40}))
    triaged = owner == "self" or owner == "publisher" and event.startswith("pr_mergeability_")
    if event == "pr_ci_failure":
        tick.red()
    elif event == "pr_mergeability_conflicting":
        tick.pr["mergeable"] = False
    elif event == "pr_mergeability_rebase":
        tick.behind = 1
    else:
        tick.feedback("pr_review", "", state="CHANGES_REQUESTED", at=AFTER)
    events = tick.tick(monkeypatch)
    if not triaged:
        assert not _turns(events, event)
        assert _skipped(events)[event] == 1
    else:
        [emitted] = [item for item in events if item.get("event_type") == event and "prompt" in item]
        assert emitted["pr_remediation_review"] is True
        assert emitted["author"] == tick.pr["user"]["login"] and emitted["head_remote"] == "origin"
        assert "exact-head, review-only triage" in emitted["prompt"]
        assert not _skipped(events)


@pytest.mark.parametrize("case", [
    "removed", "outsider", "self", "wrong_target", "unavailable", "unassigned_event", "unknown_time",
])
def test_assignment_requires_current_bot_assignment_by_a_collaborator(tick, monkeypatch, case):
    if case in {"removed", "unassigned_event", "unknown_time"}:
        tick.assignment()
    if case == "removed":
        # Visit once while assigned, then revoke the assignment on the live PR.
        tick.feedback("issue_comment", "Please fix app.py", at=AFTER)
        tick.red()
        [feedback] = [item for item in tick.tick(monkeypatch) if item.get("event_type") == "issue_comment"]
        assert feedback["pr_remediation_review"] is True
        tick.now = "2026-12-09T12:00:00Z"
        tick.items = {}
        tick.red(FOLLOWUP)
        tick.pr["assignees"] = []
    elif case == "unassigned_event":
        tick.assignment(event="unassigned", at=AFTER)
        tick.red()
    elif case == "unknown_time":
        tick.assignment(at="")
        tick.red()
    else:
        if case == "self":
            tick.collaborators.add("bot")
        tick.assignment(actor=case if case in {"outsider", "unavailable"} else
                        "bot" if case == "self" else "maintainer",
                        target="someone-else" if case == "wrong_target" else "bot")
        tick.red()
    events = tick.tick(monkeypatch)
    assert not _turns(events, "pr_ci_failure")
    assert _skipped(events)["pr_ci_failure"] == 1


@pytest.mark.parametrize("kind,state", [
    ("issue_comment", ""), ("pr_review_comment", ""), ("pr_review", "COMMENTED"),
    ("pr_review", "CHANGES_REQUESTED"),
])
@pytest.mark.parametrize("body", ["Fix app.py", "@BoT, please fix app.py"])
def test_pr_remediation_feedback_marks_only_direct_versioned_tag_hints(tick, monkeypatch, kind, state, body):
    tick.pr["created_at"] = SINCE  # Exercise a standalone conversation turn.
    tick.feedback(kind, body, state=state)
    events = tick.tick(monkeypatch)
    [prompt] = _turns(events, kind)
    if body.startswith("@") and kind != "pr_review":
        assert "exact-head, review-only triage" in prompt
        assert "repo_push" not in prompt
        [emitted] = [item for item in events if item.get("event_type") == kind]
        assert emitted["pr_remediation_review"] is True
        assert not _skipped(events)
    else:
        _assert_review_only(prompt)
        assert _skipped(events)[kind] == 1


def _assert_review_only(prompt):
    assert "Do not edit files or PR metadata, commit, push" in prompt
    for instruction in (
        "bulk edits", "repo_push", "repo_commit", "repo_merge", "pr_edit_body",
        "pr_mark_ready", "Use `repo_push` only after scoped tests pass", "Address the requested changes",
    ):
        assert instruction not in prompt


@pytest.mark.parametrize("author,body", [
    ("outsider", "@bot please fix app.py"),
    ("unavailable", "@bot please fix app.py"),
    pytest.param("maintainer", "@bot please review this PR", id="review-request"),
    ("maintainer", "@bot please update your review"),
    ("maintainer", "@bot please take this into account"),
    ("maintainer", "Please thank @bot. Fix app.py."),
    ("maintainer", "@bot please do not fix app.py"),
    ("maintainer", "@bot-other please fix app.py"),
    pytest.param("maintainer", "> @bot please fix app.py", id="quote"),
    pytest.param("maintainer", "> Reviewer wrote:\n@bot please fix app.py", id="lazy-quote"),
    pytest.param("maintainer", "`@bot please fix app.py`", id="inline-code"),
    pytest.param("maintainer", "@`someone`bot please fix app.py", id="split-mention"),
    pytest.param("maintainer", "```\n@bot please fix app.py\n```", id="fenced-code"),
    pytest.param("maintainer", "<!--\n@bot please fix app.py\n-->", id="html-comment"),
])
def test_requests_without_trusted_explicit_handoff_cannot_authorize_ci(tick, monkeypatch, author, body):
    # Wider review trust cannot substitute for GitHub collaborator membership.
    monkeypatch.setenv("MIMIR_GITHUB_TRUSTED_BOT_LOGINS", author)
    tick.pr["created_at"] = SINCE
    tick.feedback("issue_comment", body, author=author)
    tick.red()
    events = tick.tick(monkeypatch)
    assert not _turns(events, "pr_ci_failure")
    assert _skipped(events)["pr_ci_failure"] == 1
    for prompt in _turns(events, "issue_comment"):
        _assert_review_only(prompt)
    assert not poller._load_cursor()["pr_remediation_handoffs"][REPO]


@pytest.mark.parametrize("handoff", ["mention", "assignment"])
def test_handoff_starts_at_request_and_mentions_survive_ticks(tick, monkeypatch, handoff):
    if handoff == "mention":
        tick.feedback("issue_comment", "@bot please take this PR on")
    else:
        tick.assignment()
    tick.red(SINCE.replace("10:00", "10:04"))
    events = tick.tick(monkeypatch)
    assert not _turns(events, "pr_ci_failure")
    [notice] = [item for item in events if item.get("signal") == "pr_ci_failure_external"]
    receipt = poller.STATE_DIR / poller._DELIVERY_RECEIPTS_DIR / sha256(notice["delivery_key"].encode()).hexdigest()
    receipt.parent.mkdir()
    receipt.touch()
    tick.now = "2026-12-09T12:00:00Z"
    tick.items = {}
    tick.red(FOLLOWUP)
    tick.feedback("pr_review_comment", "Please fix app.py", at=FOLLOWUP)
    events = tick.tick(monkeypatch)
    assert not _turns(events, "pr_ci_failure")
    [feedback] = [item for item in events if item.get("event_type") == "pr_review_comment"]
    assert feedback["pr_remediation_review"] is True
    if handoff == "mention":
        assert poller._load_cursor()["pr_remediation_handoffs"][REPO]["42"]["login"] == "bot"


def test_a_mention_for_another_bot_does_not_authorize_repairs(tick, monkeypatch):
    tick.feedback("issue_comment", "@bot please fix app.py")
    assert _turns(tick.tick(monkeypatch), "issue_comment")
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", "different-bot")
    tick.now = "2026-12-09T12:00:00Z"
    tick.red(FOLLOWUP)
    events = tick.tick(monkeypatch)
    assert not _turns(events, "pr_ci_failure")
    assert _skipped(events) == {"pr_ci_failure": 1}


@pytest.mark.parametrize("repo,number", [("other/repo", "42"), (REPO, "41")])
def test_mention_handoff_does_not_cross_prs(tick, monkeypatch, repo, number):
    cursor = poller._load_cursor()
    cursor["pr_remediation_handoffs"] = {repo: {number: {"login": "bot", "at": HANDOFF}}}
    poller._save_cursor(cursor)
    tick.red()
    events = tick.tick(monkeypatch)
    assert not _turns(events, "pr_ci_failure")
    assert _skipped(events) == {"pr_ci_failure": 1}


def test_a_review_request_does_not_authorize_repairs(tick, monkeypatch):
    tick.pr["requested_reviewers"] = [{"login": "bot"}]
    tick.inventory(auto_review="requested-only")
    tick.red()
    events = tick.tick(monkeypatch)
    [prompt] = _turns(events, "pr_review_requested")
    _assert_review_only(prompt)
    assert not _turns(events, "pr_ci_failure")
    assert _skipped(events) == {"pr_ci_failure": 1}


def test_a_discussion_reply_on_an_assigned_pr_is_still_a_reply(tick, monkeypatch):
    tick.pr["created_at"] = SINCE
    tick.assignment()
    tick.feedback("pr_review_comment", "What did you think of this approach?", at=AFTER)
    [prompt] = _turns(tick.tick(monkeypatch), "pr_review_comment")
    assert "exact-head, review-only triage" in prompt
    assert "Acknowledgement or silence is enough for feedback that needs no change" in prompt


def test_trusted_collaborator_can_take_on_outsider_pr_without_forwarding_its_title(tick, monkeypatch):
    tick.pr["user"]["login"] = "outsider"
    monkeypatch.setattr(poller, "_pr_author_is_trusted", lambda *a, **kw: False)
    monkeypatch.setattr(poller, "_pr_author_trust", lambda *a, **kw: (False, None))
    tick.feedback("issue_comment", "@bot please fix app.py")
    tick.red()
    events = tick.tick(monkeypatch)
    [prompt] = _turns(events, "issue_comment")
    assert "exact-head, review-only triage" in prompt
    assert tick.pr["title"] not in prompt
    assert not _turns(events, "pr_ci_failure")
    assert not _turns(events, "pr_opened")


def test_invalid_activity_timestamp_cannot_reuse_a_mention_handoff(tick, monkeypatch):
    tick.feedback("issue_comment", "@bot please fix app.py")
    assert _turns(tick.tick(monkeypatch), "issue_comment")
    tick.now = "2026-12-09T12:00:00Z"
    tick.items = {}
    tick.feedback("pr_review_comment", "Fix app.py", at="unknown")
    events = tick.tick(monkeypatch)
    [prompt] = _turns(events, "pr_review_comment")
    _assert_review_only(prompt)
    assert _skipped(events) == {"pr_review_comment": 1}


@pytest.mark.parametrize("mode", [None, "all", "requested-only"])
@pytest.mark.parametrize("base_update", ["always", "required"])
def test_configuration_cannot_widen_scope_but_auto_review_still_applies(tick, monkeypatch, mode, base_update):
    settings = {"base_update": base_update}
    if mode is not None:
        settings["auto_review"] = mode
    tick.inventory(**settings)
    tick.behind = 1
    tick.red()
    monkeypatch.setenv("MIMIR_FACTORY_PUBLISHING_IDENTITY", "alice")
    events = tick.tick(monkeypatch)
    assert _skipped(events) == {"pr_ci_failure": 1, "pr_mergeability_rebase": 1}
    assert not _turns(events, "pr_ci_failure")
    assert not _turns(events, "pr_mergeability_rebase")
    reviews = _turns(events, "pr_opened")
    if mode == "requested-only":
        assert not reviews
    else:
        [prompt] = reviews
        _assert_review_only(prompt)
        assert "the findings and verdict are on GitHub via `pr_submit_review`" in prompt


@pytest.mark.parametrize("mismatch", [None, "branch", "pr_url", "head_sha", "publisher"])
def test_worklink_ownership_requires_exact_publication(tick, monkeypatch, mismatch):
    monkeypatch.setenv("MIMIR_FACTORY_PUBLISHING_IDENTITY", "someone-else" if mismatch == "publisher" else "alice")
    publication = {"pr_url": PR_URL, "branch": "feature", "head_sha": "c" * 40}
    if mismatch in publication:
        publication[mismatch] = "https://github.com/other/repo/pull/42" if mismatch == "pr_url" else "bad"
    evidence = tick.home / "state/worklink/evidence/100-1.json"
    evidence.parent.mkdir(parents=True)
    evidence.write_text(json.dumps(publication))
    assert poller._RemediationOwnership(REPO, "bot", "token", None).owns(tick.pr) is (mismatch is None)
    tick.red()
    events = tick.tick(monkeypatch)
    assert not _turns(events, "pr_ci_failure")
