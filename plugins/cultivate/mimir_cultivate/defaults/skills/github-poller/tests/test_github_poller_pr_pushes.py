"""Tests for ``_check_pr_pushes`` — the pr_synchronize handler.

Mocks ``_gh_api`` to return canned PR-list responses and captures
``_emit`` calls via a monkeypatched stdout writer. Each test asserts
both the emit count and the returned ``new_pr_heads`` dict, since the
caller relies on the dict-replacement cleanup contract (closed/merged
PRs drop out because the new dict is rebuilt from the current
``state=open`` snapshot).
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest

from github_poller_test_support import poller

pytestmark = pytest.mark.usefixtures("completed_review_ci")


def _pr(number: int, sha: str, login: str = "alice",
        title: str = "Some PR", url: str | None = None,
        requested_reviewers: list[str] | None = None) -> dict:
    return {
        "number": number,
        "title": title,
        "html_url": url or f"https://github.com/o/r/pull/{number}",
        "user": {"login": login},
        "head": {"sha": sha},
        "requested_reviewers": [
            {"login": r} for r in (requested_reviewers or [])
        ],
    }


@pytest.fixture
def captured_emits(monkeypatch):
    """Capture every ``_emit`` call as a list of parsed-JSON dicts."""
    events: list[dict] = []

    def fake_emit(prompt, **extras):
        events.append({"prompt": prompt, **extras})

    monkeypatch.setattr(poller, "_emit", fake_emit)
    return events


def _patch_api(monkeypatch, response, compare_response=None):
    """Patch ``_gh_api`` to return ``response`` for PR-list calls and
    ``compare_response`` (default None) for compare/ endpoint calls.

    Most existing tests don't care about commit enrichment, so they pass
    no ``compare_response`` and the compare call degrades gracefully to
    ``"(commit details unavailable)"`` in the emitted prompt.
    """
    def fake_api(endpoint: str, token: str):
        if "compare/" in endpoint:
            return compare_response
        return response
    monkeypatch.setattr(poller, "_gh_api", fake_api)


def test_first_sighting_does_not_emit(monkeypatch, captured_emits):
    """First poll after this feature ships sees existing open PRs;
    record their heads but suppress the bulk-fire — pr_opened
    already covered the originally-new ones."""
    _patch_api(monkeypatch, [
        _pr(101, "sha_a"),
        _pr(102, "sha_b"),
    ])
    count, new_heads, _ = poller._check_pr_pushes(
        "o/r", token="t", me="", pr_heads={},
    )
    assert count == 0
    assert captured_emits == []
    assert new_heads == {"101": "sha_a", "102": "sha_b"}


def test_head_advances_emits_pr_synchronize(monkeypatch, captured_emits):
    _patch_api(monkeypatch, [_pr(103, "new_sha", title="Tweak")])
    count, new_heads, _ = poller._check_pr_pushes(
        "o/r", token="t", me="",
        pr_heads={"103": "old_sha"},
    )
    assert count == 1
    assert len(captured_emits) == 1
    ev = captured_emits[0]
    assert ev["event_type"] == "pr_synchronize"
    assert ev["repo"] == "o/r"
    assert ev["number"] == 103
    assert ev["previous_head"] == "old_sha"
    assert ev["new_head"] == "new_sha"
    assert "PR #103 updated on o/r" in ev["prompt"]
    assert new_heads == {"103": "new_sha"}


def test_no_change_does_not_emit(monkeypatch, captured_emits):
    _patch_api(monkeypatch, [_pr(103, "sha_x")])
    count, new_heads, _ = poller._check_pr_pushes(
        "o/r", token="t", me="",
        pr_heads={"103": "sha_x"},
    )
    assert count == 0
    assert captured_emits == []
    # Sha preserved so next poll still has the baseline.
    assert new_heads == {"103": "sha_x"}


def test_closed_pr_drops_out(monkeypatch, captured_emits):
    """API only returns state=open, so a closed/merged PR (#104) is
    absent from the response and therefore absent from the new
    dict — that's the cleanup mechanism."""
    _patch_api(monkeypatch, [_pr(103, "sha_p")])
    count, new_heads, _ = poller._check_pr_pushes(
        "o/r", token="t", me="",
        pr_heads={"103": "sha_p", "104": "sha_q"},
    )
    assert count == 0
    assert captured_emits == []
    assert new_heads == {"103": "sha_p"}
    assert "104" not in new_heads


def test_self_author_filtered_out(monkeypatch, captured_emits):
    """PRs authored by the configured ``me`` login are skipped — they
    don't emit AND they don't end up in the new dict (so if mimir
    later force-pushes its own PR, we don't fire on it)."""
    _patch_api(monkeypatch, [
        _pr(201, "sha_self", login="mimirbot"),
        _pr(202, "sha_other", login="alice"),
    ])
    count, new_heads, _ = poller._check_pr_pushes(
        "o/r", token="t", me="mimirbot", pr_heads={},
    )
    assert count == 0
    assert captured_emits == []
    assert new_heads == {"202": "sha_other"}
    assert "201" not in new_heads


def test_force_push_with_unchanged_diff_still_emits(
    monkeypatch, captured_emits,
):
    """Known false-positive: a rebase that doesn't change the diff vs.
    base still advances ``head.sha``, so we fire on it. The
    alternative (diffing every PR every poll) is too expensive."""
    _patch_api(monkeypatch, [_pr(103, "rebased_sha")])
    count, new_heads, _ = poller._check_pr_pushes(
        "o/r", token="t", me="",
        pr_heads={"103": "old_sha"},
    )
    assert count == 1
    assert captured_emits[0]["event_type"] == "pr_synchronize"
    assert new_heads == {"103": "rebased_sha"}


def test_api_failure_preserves_prior_heads(monkeypatch, captured_emits):
    """If ``_gh_api`` returns None (transient failure), don't drop
    the cached heads — that would cause every PR to look "new" on
    the next successful poll and suppress legitimate pushes."""
    _patch_api(monkeypatch, None)
    count, new_heads, _ = poller._check_pr_pushes(
        "o/r", token="t", me="",
        pr_heads={"103": "sha_x", "104": "sha_y"},
    )
    assert count == 0
    assert captured_emits == []
    assert new_heads == {"103": "sha_x", "104": "sha_y"}


def test_emit_payload_is_jsonable(monkeypatch):
    """Sanity: the real ``_emit`` writes JSONL; make sure our event
    extras serialize cleanly (no datetimes, no sets).

    NOTE: monkeypatching ``poller.print`` works because Python resolves
    bare ``print(...)`` calls inside ``poller`` against the module
    globals first, then falls through to builtins. A future refactor
    that switches to ``from builtins import print`` or
    ``sys.stdout.write(...)`` would silently break this capture (the
    assertions below would fail because nothing got written). If that
    happens, switch to capsys or monkeypatch ``sys.stdout.write``.
    """
    captured_lines: list[str] = []

    import sys as _sys

    def fake_print(*args, file=_sys.stdout, **kwargs):
        # Only stdout-bound JSONL lines are events. Diagnostics go to stderr.
        if file is not _sys.stdout:
            return
        captured_lines.append(args[0])

    monkeypatch.setattr(poller, "print", fake_print, raising=False)
    monkeypatch.setattr(
        poller, "_gh_api",
        lambda endpoint, token: [_pr(103, "new_sha")],
    )
    count, _, _ = poller._check_pr_pushes(
        "o/r", token="t", me="", pr_heads={"103": "old_sha"},
    )
    assert count == 1
    # One JSONL line emitted (the print monkeypatch above swallows the
    # informational stderr prints because they hit the same builtin).
    payloads = [json.loads(line) for line in captured_lines]
    sync_events = [p for p in payloads if p.get("event_type") == "pr_synchronize"]
    assert len(sync_events) == 1
    assert sync_events[0]["number"] == 103


# ─── Review-needed events: brief + expected-tool-call marker ─


def _capture_emits(monkeypatch) -> list[dict]:
    """Replace ``poller.print`` with a capturer. Skill's ``_emit``
    calls ``print(json.dumps(event))`` to stdout (the JSONL contract);
    skill's ``_eprint`` calls ``print(..., file=sys.stderr)`` for
    diagnostics. Filter on ``file=`` so the capturer only collects
    stdout-bound JSON lines — diagnostic stderr stays out.
    """
    import sys as _sys
    captured: list[dict] = []

    def fake_print(*args, file=_sys.stdout, **kw):
        # _eprint passes file=sys.stderr; skip those.
        if file is not _sys.stdout:
            return
        captured.append(json.loads(args[0]))

    monkeypatch.setattr(poller, "print", fake_print, raising=False)
    return captured


def test_review_needed_event_carries_brief_and_marker(monkeypatch):
    """``pr_opened`` and ``pr_synchronize`` events carry the
    review brief in the prompt and the
    ``expected_tool_call`` marker in extras. The marker is the
    framework-side hook (Mimir's PR #234/#235 decoupling) that lets
    agent.py emit ``poller_review_missed_submission`` when the turn
    didn't actually submit.
    """
    captured = _capture_emits(monkeypatch)

    poller._emit(
        "New PR on o/r: #234 Add config.json (by @alice)",
        event_type="pr_opened",
        repo="o/r", number=234,
    )
    ev = captured[0]
    assert ev["event_type"] == "pr_opened"
    assert "Goal: review the bound PR at its current head" in ev["prompt"]
    assert "Done when: the findings and verdict are on GitHub" in ev["prompt"]
    assert "Add config.json" in ev["prompt"]  # base prompt preserved
    prompt = ev["prompt"]
    ordered_tools = (
        "repo_checkout", "pr_metadata", "pr_diff",
        "pr_checks", "pr_comments", "pr_submit_review", "repo_cleanup",
    )
    positions = [prompt.index(f"`{tool}`") for tool in ordered_tools]
    assert positions == sorted(positions)
    assert "`pr_reviews`" not in prompt
    assert "gh pr review" not in prompt  # service turns use the typed submission tool
    assert "This is a review-only turn" in prompt
    assert "`unpublished_own_commits`" in prompt
    assert "discard with `repo_cleanup` only if safe" in prompt
    assert "obtain a new review scope for the published head; otherwise report the blockage" in prompt
    assert "Do not bypass checkout refusal with web or direct HTTP reads" in prompt
    assert "`repo_push`" not in prompt
    assert "fetch_url" not in prompt
    marker = ev.get("expected_tool_call")
    assert isinstance(marker, dict)
    assert marker["signal_on_missing"] == "poller_review_missed_submission"
    assert "pr_submit_review" in marker["tool_names"]
    assert "pull_request_review_write" in marker["tool_names"]
    # chainlink #308: the marker is now PR-specific so the framework can
    # attribute WHICH review wasn't submitted (a duplicate review of one PR
    # no longer masks an unreviewed sibling). The bash substring carries the
    # PR number — ``gh pr review 234`` still discriminates a real submission
    # from ``gh pr review-comment`` (which has no ``review 234`` substring) —
    # and ``ref`` identifies the item in the emitted signal.
    assert marker["bash_substrings"] == [
        "gh pr review 234",
        "gh pr review --repo o/r 234",
        "gh pr review -R o/r 234",
    ]
    assert marker["ref"] == "#234"
    assert marker["repo"] == "o/r"
    assert marker["number"] == 234


def test_non_review_events_carry_no_marker(monkeypatch):
    """``issue_opened`` / ``issue_comment`` / ``pr_review_comment`` /
    ``pr_review`` do not carry the standard review brief or marker —
    they're not review-needed."""
    captured = _capture_emits(monkeypatch)
    for non_review_type in (
        "issue_opened", "issue_comment", "pr_review_comment", "pr_review",
    ):
        captured.clear()
        poller._emit("body", event_type=non_review_type)
        ev = captured[0]
        assert "Goal: review the bound PR at its current head" not in ev["prompt"]
        assert "expected_tool_call" not in ev


# ─── pr_review_requested detection (reviewer added to a PR) ─────────


def _make_commit(message: str, author: str | None = "alice") -> dict:
    commit = {"commit": {"message": message}, "sha": "aabbccdd"}
    if author is not None:
        commit["author"] = {"login": author}
    return commit


def test_commit_subjects_included_in_prompt(monkeypatch, captured_emits):
    """When the compare endpoint returns commits, their first-line subjects
    appear in the prompt so the agent can act on individual changes."""
    compare = {
        "ahead_by": 2,
        "commits": [
            _make_commit("Add feature X\n\nDetails here"),
            _make_commit("Fix edge case Y"),
        ],
    }
    _patch_api(monkeypatch, [_pr(110, "new_sha")], compare_response=compare)
    _, _, _ = poller._check_pr_pushes(
        "o/r", token="t", me="",
        pr_heads={"110": "old_sha"},
    )
    assert len(captured_emits) == 1
    prompt = captured_emits[0]["prompt"]
    assert "2 commit(s)" in prompt
    assert "Add feature X" in prompt
    assert "Fix edge case Y" in prompt
    assert "Details here" not in prompt          # only first line of message
    assert "old_sha" in prompt                   # sha delta preserved
    assert "new_sha" in prompt


def test_push_is_attributed_to_head_commit_author(monkeypatch, captured_emits):
    """Trust classification must inspect who produced the pushed content."""
    compare = {
        "ahead_by": 2,
        "commits": [
            _make_commit("Earlier commit", author="trusted-collaborator"),
            _make_commit("Untrusted head", author="outside-contributor"),
        ],
    }
    _patch_api(
        monkeypatch,
        [_pr(113, "new_sha", login="trusted-pr-author")],
        compare_response=compare,
    )

    poller._check_pr_pushes(
        "o/r", token="t", me="", pr_heads={"113": "old_sha"},
    )

    event = captured_emits[0]
    assert event["author"] == "outside-contributor"
    assert "by @outside-contributor" in event["prompt"]


@pytest.mark.parametrize(("committer", "author", "expected"), [
    pytest.param("collab", "outsider", "collab", id="committer-first"),
    pytest.param("web-flow", "collab", "collab", id="web-flow-fallback"),
    pytest.param(None, "collab", "collab", id="missing-committer"),
    pytest.param("web-flow", None, "unknown", id="web-flow-alone"),
])
def test_synchronize_prompt_names_attested_commit_identity(
    monkeypatch, captured_emits, committer, author, expected,
):
    head = _make_commit("Head commit", author=author)
    if committer is not None:
        head["committer"] = {"login": committer}
    _patch_api(monkeypatch, [_pr(113, "new_sha")], compare_response={
        "commits": [_make_commit("Earlier", author="earlier"), head],
    })

    poller._check_pr_pushes("o/r", token="t", me="", pr_heads={"113": "old_sha"})

    event = captured_emits[0]
    assert f"(by @{expected})" in event["prompt"]
    assert "@web-flow" not in event["prompt"]
    assert event["author"] == (None if expected == "unknown" else expected)


def test_commit_subjects_truncated_at_three(monkeypatch, captured_emits):
    """Only the first 3 commit subjects are shown inline; remainder shown
    as '… (N more)' so the prompt doesn't balloon on large force-pushes."""
    compare = {
        "ahead_by": 5,
        "commits": [_make_commit(f"Commit {i}") for i in range(5)],
    }
    _patch_api(monkeypatch, [_pr(111, "sha_b")], compare_response=compare)
    _, _, _ = poller._check_pr_pushes(
        "o/r", token="t", me="",
        pr_heads={"111": "sha_a"},
    )
    prompt = captured_emits[0]["prompt"]
    assert "Commit 0" in prompt
    assert "Commit 1" in prompt
    assert "Commit 2" in prompt
    assert "Commit 3" not in prompt
    assert "… (2 more)" in prompt


def test_compare_api_failure_degrades_gracefully(monkeypatch, captured_emits):
    """When the compare endpoint returns None (API error), the prompt falls
    back to '(commit details unavailable)' — the event still fires."""
    _patch_api(monkeypatch, [_pr(112, "sha_new")], compare_response=None)
    count, _, _ = poller._check_pr_pushes(
        "o/r", token="t", me="",
        pr_heads={"112": "sha_old"},
    )
    assert count == 1
    prompt = captured_emits[0]["prompt"]
    assert "(commit details unavailable)" in prompt
    assert "PR #112 updated on o/r" in prompt


def test_seeds_state_gitignore(tmp_path, monkeypatch):
    """Poller seeds a write-if-missing .gitignore ignoring its transient cursor."""
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    poller._seed_state_gitignore()
    gi = tmp_path / ".gitignore"
    assert gi.exists()
    assert "cursor.json" in gi.read_text()
    gi.write_text("operator-custom\n")
    poller._seed_state_gitignore()  # write-if-missing → not clobbered
    assert gi.read_text() == "operator-custom\n"
