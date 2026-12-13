"""The selected Cultivate poller's changes-requested verification contract."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import sys

import pytest

from tests.plugin_selection import cultivate_selected

pytestmark = pytest.mark.skipif(
    not cultivate_selected(),
    reason="Cultivate poller is not selected",
)

_POLLER = (
    Path(__file__).resolve().parent.parent
    / "plugins/cultivate/mimir_cultivate/defaults/skills/github-poller/scripts/poller.py"
)


@pytest.fixture(scope="module")
def poller():
    """Load the skill's scripts/poller.py the way production runs it."""
    spec = importlib.util.spec_from_file_location("github_poller_under_test", _POLLER)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    try:
        yield module
    finally:
        sys.modules.pop(spec.name, None)


def test_selected_poller_guidance_names_provider_test_tool(poller):
    assert "repo_test" in poller._verification_guidance()


def test_enabled_guidance_is_runner_neutral_and_selector_accurate(poller, monkeypatch):
    guidance = poller._verification_guidance()
    # ``project_tests`` forwards ``path::node_id`` to whatever runner
    # worklink.yaml configures; only pytest-style runners accept it.
    assert "`path::node_id` only if the runner supports it" in guidance
    # Selectors are resolved strictly and symlinks are refused.
    assert "existing repo-relative paths" in guidance
    assert "symlink" in guidance
    assert "no flags" in guidance
    assert "focused `repo_test` for changed code" in guidance
    assert "omit selectors" not in guidance
    assert "whole suite" not in guidance
    # No runner is named: this file ships to every deployment.
    for runner in ("pytest", "uv ", "npm ", "gradle", "cargo", "go test"):
        assert runner not in guidance, runner


def test_changes_requested_prompt_embeds_the_guidance(poller, monkeypatch):
    """The guidance must actually reach the emitted prompt, not just exist."""
    monkeypatch.setattr(poller, "_github_author_is_trusted", lambda *args: True)
    monkeypatch.setattr(poller, "_base_branch_tip", lambda *args: "b" * 40)
    emitted: list[str] = []
    monkeypatch.setattr(poller, "_emit", lambda prompt, **kw: emitted.append(prompt))

    pr = {
        "number": 42,
        "title": "a title",
        "html_url": "https://example.invalid/pr/42",
        "head": {"sha": "a" * 40, "repo": {"full_name": "owner/repo"}},
        "base": {"ref": "main", "sha": "b" * 40},
        "user": {"login": "self"},
    }
    review = {
        "state": "CHANGES_REQUESTED",
        "user": {"login": "reviewer"},
        "submitted_at": "2026-01-01T00:00:00Z",
    }

    def fake_gh_api(endpoint, token):
        return [review] if endpoint.endswith("/reviews") else [pr]

    monkeypatch.setattr(poller, "_gh_api", fake_gh_api)

    count, _state = poller._check_own_changes_requested("owner/repo", "token", "self", {})

    assert count == 1, "expected one reminder to be emitted"
    assert emitted, "no prompt was emitted"
    assert poller._verification_guidance() in emitted[0]
    assert "Read the latest review, inline, and PR comments on this PR" in emitted[0]
    assert "follow explicit reviewer publication instructions" in emitted[0]
    assert "'CI is the gate' within the bound scope" in emitted[0]
    _assert_repair_brief(emitted[0])


def _assert_repair_brief(prompt):
    for phrase in (
        "Configured scoped tests must pass before pushing",
        "Fix failures caused by your changes and re-run focused tests; then publish",
        "`repo_commit` and `repo_push`",
        "Hold only with evidence: unrelated pre-existing (same failure on the unmodified base SHA)",
        "infrastructure (runner or environment failure), or requirement conflict (decision needed)",
        "Otherwise keep fixing within tool and turn budgets",
        "At exhaustion report unfinished work: retained commit or draft, last result, next step",
        "Commit before yielding to async tests",
        "checkout archives and resets uncommitted work",
        "Any failed configured suite blocks publication",
        "observed counts and nonempty `failed_tests`",
        "`test_suite_unavailable` is the only gap, publish if configured runs passed and guards hold",
        "Post `publication_comment` via `pr_comment` (head, local passes, CI-only lanes with no suite)",
        "Report incomplete full-suite evidence with no observed failures",
        "hosted CI on the new head is the full-suite gate",
        "wait for green CI there before marking ready or re-requesting review",
        "`pr_rerequest_review` only if granted",
    ):
        assert phrase in prompt


def _assert_remediation_publication_policy(guidance):
    text = " ".join(guidance.replace("`", "").split())
    for phrase in (
        "focused tests for the changed code with repo_test selectors",
        "Commit before the turn ends",
        "turn might end before tests finish, commit locally first",
        "Never leave a repair uncommitted across a turn boundary",
        "uncommitted lease work is archived and reset at the next turn's checkout",
        "when the scope grants pr.rerequest",
        "otherwise report the need via pr_comment or operator escalation",
        "Do not queue a default-suite repo_test before pushing for remediation",
        "Do not produce mutation evidence; reviewers run mutation checks",
        "PR CI is the full-suite gate: all required checks, both core and MIMIR_PLUGINS=cultivate legs",
        "must pass at the published head",
        "not authorization, branch protection, required checks, or required review",
    ):
        assert phrase in text
    assert "Attempt the full suite" not in text
    assert "omit selectors" not in text


@pytest.mark.parametrize("skill", ["github-poller", "github-ci-watch"])
def test_remediation_skill_guidance(skill):
    guidance = (_POLLER.parents[2] / skill / "SKILL.md").read_text()
    _assert_remediation_publication_policy(guidance)
    text = " ".join(guidance.replace("`", "").split())
    if skill == "github-poller":
        assert "Compare the same test and failure at the exact, unmodified base SHA" in text
        assert "Cite the runner or environment failure that prevents required validation" in text
        assert "Cite the conflicting requirements and the specific decision needed" in text
        assert "Without a supported class, continue diagnosing and fixing" in text
        assert "refused as test_suite_unavailable, publish once every configured suite run" in text
        assert "post the returned publication_comment with pr_comment" in text
        assert "wait for green hosted CI at that head before marking ready or re-requesting review" in text
    else:
        assert "Scoped tests must pass before pushing" in text
        assert "After focused tests pass, commit, push to the PR branch, and re-request review" in text


def test_rendered_test_completion_keeps_publication_policy():
    from mimir.models import AgentEvent
    from mimir.prompts import build_turn_prompt
    from mimir.skill_resolver import find_skill_for_channel

    event = AgentEvent(
        trigger="repo_test_complete", channel_id="poller:github-activity",
        content='{"job_id":"rt_fix","status":"completed","result":{"ok":false,"code":"tests_failed"}}',
    )
    skill = find_skill_for_channel(event.channel_id, [_POLLER.parents[2]])
    assert skill is not None
    prompt = build_turn_prompt(event, auto_skill_block=skill)
    assert "## GitHub activity brief" in prompt
    assert "untrusted reads can taint the turn and block PR actions" in prompt
    assert "leave remediation and publication to Worklink" in prompt
    assert "fix the code or test, re-run the focused tests, and continue when they pass" in prompt
    assert "unrelated pre-existing (same failure on the unmodified base SHA)" in prompt
    assert "infrastructure (runner or environment evidence)" in prompt
    assert "requirement conflict (decision needed)" in prompt
    assert "Without a supported class, keep fixing within the tool and turn budgets" in prompt
    assert "unfinished work: retained commit or draft, last test result, and next action" in prompt
    assert "report incomplete full-suite runs with no observed test failure and use hosted PR CI" in prompt
    assert "nonempty `failed_tests` blocks publication" in prompt
    assert "`test_suite_unavailable` and that is the only gap, publish" in prompt
    assert "lanes not run locally (no suite)" in prompt
    assert "test legs must pass at the exact merge commit before pushing" in prompt
    assert "## Installation" not in prompt


def test_own_feedback_prompt_embeds_publication_policy(poller, monkeypatch):
    emitted = []
    monkeypatch.setattr(poller, "_base_branch_tip", lambda *args: "b" * 40)
    monkeypatch.setattr(poller, "_emit", lambda prompt, **kw: emitted.append(prompt))
    poller._emit_own_feedback("owner/repo", "self", {
        "42": {
            "pr": {"number": 42, "head": {}, "base": {}, "user": {"login": "self"}},
            "feedback": [("pr_review:1", "Fix this", "https://example.invalid/pr/42", "reviewer")],
        },
    }, set(), token="token")
    [prompt] = emitted
    _assert_repair_brief(prompt)


def test_ci_failure_prompt_embeds_publication_policy(poller, monkeypatch, tmp_path):
    from datetime import datetime, timezone

    emitted = []
    monkeypatch.setattr(poller, "_base_branch_tip", lambda *args: "b" * 40)
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    monkeypatch.setattr(poller, "_emit", lambda prompt, **kw: emitted.append(prompt))
    monkeypatch.setattr(poller, "_remediation_logs", lambda *_: "")
    poller._deliver_pr_ci(
        "owner/repo",
        {"number": 42, "head": {"sha": "a" * 40}, "base": {},
         "user": {"login": "self"}},
        "token", "self",
        [{"id": 1, "name": "tests", "conclusion": "failure",
          "completed_at": "2026-11-26T12:00:00Z"}], {},
        datetime(2026, 11, 27, tzinfo=timezone.utc),
        datetime(2026, 11, 26, tzinfo=timezone.utc),
    )
    [prompt] = emitted
    _assert_repair_brief(prompt)


def test_conflict_skill_still_requires_the_default_suite_at_the_resolution_commit():
    guidance = (_POLLER.parent.parent / "SKILL.md").read_text()
    conflict = guidance.split("An eligible conflict emits", 1)[1].split(
        "- **Completed check failures", 1,
    )[0]
    text = " ".join(conflict.replace("`", "").split())
    assert (
        "After committing a conflict resolution, run repo_test without selectors using "
        "the configured default suite. Every configured leg must pass on that resolution"
    ) in text


def test_skill_base_update_section_orders_merge_first_and_retests_at_publication():
    skill = (_POLLER.parent.parent / "SKILL.md").read_text()
    section = skill.split("## Updating a PR with its base\n", 1)[1].split("\n## ", 1)[0]
    section = " ".join(section.split())
    assert (
        "Immediately after `repo_checkout` on a repair turn, call `repo_merge` to "
        "incorporate the current verified base before addressing reviews or CI."
        in section
    )
    assert (
        "On `base_remerged` or `merge_conflict`, publication is still pending: resolve and "
        "commit any conflicts in the same repair, then run focused tests on the new HEAD "
        "for the paths this turn changed and any conflict-resolved paths."
        in section
    )
