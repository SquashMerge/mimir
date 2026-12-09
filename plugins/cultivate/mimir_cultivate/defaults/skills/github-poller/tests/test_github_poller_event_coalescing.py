"""Regression tests for per-PR event coalescing and terminal comments."""
from __future__ import annotations

import pytest

from github_poller_test_support import poller

pytestmark = pytest.mark.usefixtures("completed_review_ci")


SINCE = "2026-06-28T15:45:00Z"
CREATED = "2026-06-28T15:55:30Z"


def _pr(
    number: int,
    sha: str,
    *,
    requested_reviewers: list[str] | None = None,
) -> dict:
    return {
        "number": number,
        "title": "Fix the thing",
        "html_url": f"https://github.com/o/r/pull/{number}",
        "user": {"login": "alice"},
        "head": {"sha": sha},
        "requested_reviewers": [
            {"login": login} for login in (requested_reviewers or [])
        ],
    }


def _comment(number: int, *, pull_request: bool = True) -> dict:
    kind = "pull" if pull_request else "issues"
    return {
        "created_at": CREATED,
        "user": {"login": "jason"},
        "body": "Updated the description.",
        "html_url": (
            f"https://github.com/o/r/{kind}/{number}#issuecomment-123"
        ),
        "issue_url": f"https://api.github.com/repos/o/r/issues/{number}",
    }


@pytest.fixture
def captured_emits(monkeypatch: pytest.MonkeyPatch) -> list[dict]:
    events: list[dict] = []

    def fake_emit(prompt: str, **extras: object) -> None:
        events.append({"prompt": prompt, **extras})

    monkeypatch.setattr(poller, "_emit", fake_emit)
    return events


def test_pr_comment_created_before_merge_is_dropped_when_polled_after_merge(
    monkeypatch: pytest.MonkeyPatch,
    captured_emits: list[dict],
) -> None:
    calls: list[str] = []

    def fake_api(endpoint: str, token: str):
        calls.append(endpoint)
        if "/issues/comments?" in endpoint:
            comment = _comment(1234)
            comment["html_url"] = (
                "https://github.com/o/r/issues/1234#issuecomment-123"
            )
            return [comment]
        if endpoint == "repos/o/r/issues/1234":
            return {
                "state": "closed",
                "pull_request": {"merged_at": "2026-06-28T15:59:22Z"},
            }
        raise AssertionError(endpoint)

    monkeypatch.setattr(poller, "_gh_api", fake_api)

    count = poller._check_issue_comments("o/r", SINCE, "t", "mimir-carreira")

    assert count == 0
    assert captured_emits == []
    assert "repos/o/r/issues/1234" in calls


def test_open_pr_comment_still_emits_when_it_is_the_only_signal(
    monkeypatch: pytest.MonkeyPatch,
    captured_emits: list[dict],
) -> None:
    def fake_api(endpoint: str, token: str):
        if "/issues/comments?" in endpoint:
            return [_comment(42)]
        if endpoint == "repos/o/r/issues/42":
            return {"state": "open", "pull_request": {"url": "api/pr/42"}}
        if endpoint == "repos/o/r/pulls/42":
            return _pr(42, "head-sha")
        if endpoint == "repos/o/r/pulls/42/reviews":
            return []
        raise AssertionError(endpoint)

    monkeypatch.setattr(poller, "_gh_api", fake_api)

    count = poller._check_issue_comments("o/r", SINCE, "t", "mimir-carreira")

    assert count == 1
    assert [event["event_type"] for event in captured_emits] == ["issue_comment"]
    assert captured_emits[0]["subject_type"] == "pull_request"
    assert captured_emits[0]["number"] == 42


def test_pr_parent_lookup_failure_waits_for_attestation(
    monkeypatch: pytest.MonkeyPatch,
    captured_emits: list[dict],
) -> None:
    def fake_api(endpoint: str, token: str):
        if "/issues/comments?" in endpoint:
            return [_comment(42)]
        if endpoint == "repos/o/r/issues/42":
            return None
        if endpoint == "repos/o/r/pulls/42":
            return None
        raise AssertionError(endpoint)

    monkeypatch.setattr(poller, "_gh_api", fake_api)

    budget = poller.TickBudget()
    count = poller._check_issue_comments(
        "o/r", SINCE, "t", "mimir-carreira", tick_budget=budget,
    )

    assert count == 0
    assert captured_emits == []
    assert budget.hard_truncated


def test_closed_issue_comment_never_starts_turn(
    monkeypatch: pytest.MonkeyPatch,
    captured_emits: list[dict],
) -> None:
    def fake_api(endpoint: str, token: str):
        if "/issues/comments?" in endpoint:
            return [_comment(42, pull_request=False)]
        if endpoint == "repos/o/r/issues/42":
            return {"state": "closed"}
        raise AssertionError(endpoint)

    monkeypatch.setattr(poller, "_gh_api", fake_api)

    count = poller._check_issue_comments(
        "o/r",
        SINCE,
        "t",
        "mimir-carreira",
        review_needed_pr_numbers={"42"},
    )

    assert count == 0
    assert captured_emits == []


def test_same_poll_comment_and_synchronize_emit_one_review_turn(
    monkeypatch: pytest.MonkeyPatch,
    captured_emits: list[dict],
) -> None:
    def fake_api(endpoint: str, token: str):
        if endpoint.startswith("repos/o/r/pulls?state=open"):
            return [_pr(42, "new-sha")]
        if "compare/old-sha...new-sha" in endpoint:
            return None
        if endpoint == "repos/o/r/pulls/42/reviews":
            return []
        if "/issues/comments?" in endpoint:
            return [_comment(42)]
        if endpoint == "repos/o/r/issues/42":
            raise AssertionError("coalesced comment should not need a parent lookup")
        raise AssertionError(endpoint)

    monkeypatch.setattr(poller, "_gh_api", fake_api)
    review_needed: set[str] = set()

    push_count, _, _ = poller._check_pr_pushes(
        "o/r",
        token="t",
        me="mimir-carreira",
        pr_heads={"42": "old-sha"},
        review_needed_pr_numbers=review_needed,
    )
    comment_count = poller._check_issue_comments(
        "o/r",
        SINCE,
        "t",
        "mimir-carreira",
        review_needed_pr_numbers=review_needed,
    )

    assert push_count == 1
    assert comment_count == 0
    assert [event["event_type"] for event in captured_emits] == ["pr_synchronize"]
    assert review_needed == {"42"}


def test_current_head_review_suppresses_a_later_poll_from_another_pass(
    monkeypatch: pytest.MonkeyPatch,
    captured_emits: list[dict],
) -> None:
    reviewed = False

    def fake_api(endpoint: str, token: str):
        if endpoint.startswith("repos/o/r/pulls?state=open"):
            return [_pr(42, "new-sha")]
        if "compare/old-sha...new-sha" in endpoint:
            return None
        if endpoint == "repos/o/r/pulls/42/reviews":
            if not reviewed:
                return []
            return [{
                "user": {"login": "mimir-carreira"},
                "commit_id": "new-sha",
                "state": "APPROVED",
            }]
        if "/issues/comments?" in endpoint:
            return [_comment(42)]
        if endpoint == "repos/o/r/issues/42":
            return {"state": "open", "pull_request": {"url": "api/pr/42"}}
        if endpoint == "repos/o/r/pulls/42":
            return _pr(42, "new-sha")
        raise AssertionError(endpoint)

    monkeypatch.setattr(poller, "_gh_api", fake_api)

    first_count, _, _ = poller._check_pr_pushes(
        "o/r",
        token="t",
        me="mimir-carreira",
        pr_heads={"42": "old-sha"},
        review_needed_pr_numbers=set(),
    )
    reviewed = True
    second_count = poller._check_issue_comments(
        "o/r", SINCE, "t", "mimir-carreira", review_needed_pr_numbers=set(),
    )

    assert first_count + second_count == 1
    assert [event["event_type"] for event in captured_emits] == ["pr_synchronize"]


@pytest.mark.parametrize(
    ("comment_created_at", "expected_count"),
    [
        ("2026-06-28T15:55:30Z", 1),
        ("2026-06-28T15:47:00Z", 0),
    ],
)
def test_pr_comment_is_actionable_only_after_current_head_review(
    monkeypatch: pytest.MonkeyPatch,
    captured_emits: list[dict],
    comment_created_at: str,
    expected_count: int,
) -> None:
    comment = _comment(42)
    comment["created_at"] = comment_created_at
    comment["user"] = {"login": "alice"}

    def fake_api(endpoint: str, token: str):
        if "/issues/comments?" in endpoint:
            return [comment]
        if endpoint == "repos/o/r/issues/42":
            return {"state": "open", "pull_request": {"url": "api/pr/42"}}
        if endpoint == "repos/o/r/pulls/42":
            return _pr(42, "head-sha")
        if endpoint == "repos/o/r/pulls/42/reviews":
            return [{
                "user": {"login": "mimir-carreira"},
                "commit_id": "head-sha",
                "state": "CHANGES_REQUESTED",
                "submitted_at": "2026-06-28T15:50:00Z",
            }]
        raise AssertionError(endpoint)

    monkeypatch.setattr(poller, "_gh_api", fake_api)
    count = poller._check_issue_comments(
        "o/r", SINCE, "t", "mimir-carreira",
    )

    assert count == expected_count
    assert len(captured_emits) == expected_count
    if expected_count:
        assert captured_emits[0]["event_type"] == "issue_comment"


def test_review_on_previous_head_does_not_suppress_updated_pr(
    monkeypatch: pytest.MonkeyPatch,
    captured_emits: list[dict],
) -> None:
    def fake_api(endpoint: str, token: str):
        if endpoint.startswith("repos/o/r/pulls?state=open"):
            return [_pr(42, "new-sha")]
        if "compare/old-sha...new-sha" in endpoint:
            return None
        if endpoint == "repos/o/r/pulls/42/reviews":
            return [{
                "user": {"login": "mimir-carreira"},
                "commit_id": "old-sha",
                "state": "CHANGES_REQUESTED",
            }]
        raise AssertionError(endpoint)

    monkeypatch.setattr(poller, "_gh_api", fake_api)

    count, _, _ = poller._check_pr_pushes(
        "o/r",
        token="t",
        me="mimir-carreira",
        pr_heads={"42": "old-sha"},
        review_needed_pr_numbers=set(),
    )

    assert count == 1
    assert [event["event_type"] for event in captured_emits] == ["pr_synchronize"]


def test_current_head_review_suppresses_new_pr_pass(
    monkeypatch: pytest.MonkeyPatch,
    captured_emits: list[dict],
) -> None:
    pr = _pr(42, "head-sha")
    pr["created_at"] = CREATED

    def fake_api(endpoint: str, token: str):
        if endpoint == "repos/o/r/pulls?state=open&sort=created&direction=desc":
            return [pr]
        if endpoint == "repos/o/r/pulls/42/reviews":
            return [{
                "user": {"login": "mimir-carreira"},
                "commit_id": "head-sha",
                "state": "COMMENTED",
            }]
        raise AssertionError(endpoint)

    monkeypatch.setattr(poller, "_gh_api", fake_api)
    monkeypatch.setattr(
        poller, "_pr_author_is_trusted", lambda *args, **kwargs: True,
    )

    count = poller._check_prs("o/r", SINCE, "t", "mimir-carreira")

    assert count == 0
    assert captured_emits == []


def test_current_head_review_suppresses_review_comment_pass(
    monkeypatch: pytest.MonkeyPatch,
    captured_emits: list[dict],
) -> None:
    review_comment = {
        "created_at": CREATED,
        "user": {"login": "jason"},
        "body": "Please also consider this edge case.",
        "html_url": "https://github.com/o/r/pull/42#discussion_r1",
        "pull_request_url": "https://api.github.com/repos/o/r/pulls/42",
        "path": "src/example.py",
    }

    def fake_api(endpoint: str, token: str):
        if endpoint.startswith("repos/o/r/pulls/comments?"):
            return [review_comment]
        if endpoint == "repos/o/r/pulls/42":
            return _pr(42, "head-sha")
        if endpoint == "repos/o/r/pulls/42/reviews":
            return [{
                "user": {"login": "mimir-carreira"},
                "commit_id": "head-sha",
                "state": "APPROVED",
            }]
        raise AssertionError(endpoint)

    monkeypatch.setattr(poller, "_gh_api", fake_api)

    count = poller._check_pr_review_comments(
        "o/r", SINCE, "t", "mimir-carreira",
    )

    assert count == 0
    assert captured_emits == []


def test_main_threads_one_per_repo_coalescing_set_and_persists_review(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
) -> None:
    emitted: list[dict] = []
    saved: list[dict] = []

    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    monkeypatch.setattr(poller, "_resolve_token", lambda: "t")
    monkeypatch.setattr(
        poller,
        "_load_cursor",
        lambda: {
            "last_checked": SINCE,
            "pr_heads": {"o/r": {"42": "old-sha"}},
        },
    )
    monkeypatch.setattr(poller, "_save_cursor", lambda cursor: saved.append(cursor))
    monkeypatch.setattr(
        poller,
        "_check_issues",
        lambda *args, **kwargs: 0,
    )
    monkeypatch.setattr(
        poller,
        "_check_pr_review_comments",
        lambda *args, **kwargs: 0,
    )
    monkeypatch.setattr(poller, "_check_pr_reviews", lambda *args, **kwargs: 0)
    monkeypatch.setattr(
        poller,
        "_check_own_changes_requested",
        lambda *args, **kwargs: (0, {}),
    )
    monkeypatch.setattr(
        poller,
        "_check_own_mergeability",
        lambda *args, **kwargs: (0, {}),
    )
    monkeypatch.setattr(
        poller,
        "_check_pr_ci_failures",
        lambda *args, **kwargs: (0, {}),
    )
    monkeypatch.setattr(poller, "_emit", lambda prompt, **extras: emitted.append(extras))

    def fake_api(endpoint: str, token: str):
        if endpoint == "repos/o/r/pulls?state=open&sort=created&direction=desc":
            return []
        if endpoint.startswith("repos/o/r/pulls?state=open"):
            return [_pr(42, "new-sha", requested_reviewers=["mimir-carreira"])]
        if "compare/old-sha...new-sha" in endpoint:
            return None
        if endpoint == "repos/o/r/pulls/42/reviews":
            return []
        if "/issues/comments?" in endpoint:
            return [_comment(42)]
        raise AssertionError(endpoint)

    monkeypatch.setattr(poller, "_gh_api", fake_api)
    monkeypatch.setenv("GITHUB_REPOS", "o/r")
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", "mimir-carreira")

    poller.main()

    assert [event["event_type"] for event in emitted] == ["pr_synchronize"]
    assert "reviewed_at" in saved[0]["pr_review_heads"]["o/r"]["42:new-sha"]
