"""The selected Cultivate poller's remediation-turn contract.

Since #2379, PR repair and publication run as Worklink builder jobs. The
github-poller's remediation turns (changes requested, CI failure, own-PR
feedback, mergeability) are exact-head, review-only triage that asks Worklink
for changes; the former repair brief and publication policy left the poller.
"""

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


# Phrases of the retired model-side repair brief and publication policy.
_REPAIR_BRIEF = (
    "Fix failures your changes caused",
    "Use `repo_push` only after scoped tests pass",
    "`repo_merge` the verified base",
    "publication_comment",
    "Hold only with evidence",
)


def _assert_no_repair_brief(prompt):
    for phrase in _REPAIR_BRIEF:
        assert phrase not in prompt, phrase


def test_remediation_guidance_is_review_only_triage(poller):
    guidance = poller._REMEDIATION_PUBLICATION_GUIDANCE
    assert "This is exact-head, review-only triage" in guidance
    assert "Do not edit the checkout, commit or push" in guidance
    assert "Leave remediation and publication to Worklink" in guidance
    _assert_no_repair_brief(guidance)
    # No runner is named: this file ships to every deployment.
    for runner in ("pytest", "uv ", "npm ", "gradle", "cargo", "go test"):
        assert runner not in guidance, runner


def test_changes_requested_prompt_is_review_only_triage(poller, monkeypatch):
    """The reminder must reach the emitted prompt as triage, not as a repair brief."""
    monkeypatch.setattr(poller, "_github_author_is_trusted", lambda *args: True)
    monkeypatch.setattr(poller, "_base_branch_tip", lambda *args: "b" * 40)
    emitted: list[tuple[str, dict]] = []
    monkeypatch.setattr(poller, "_emit", lambda prompt, **kw: emitted.append((prompt, kw)))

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
    [(prompt, extras)] = emitted
    assert extras["remediation"] is True
    assert extras["event_type"] == "pr_changes_requested_stale"
    assert "@reviewer requested changes (current head aaaaaaaa)" in prompt
    assert "Read the current reviews, inline and PR comments" in prompt
    _assert_no_repair_brief(prompt)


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
    text = " ".join(guidance.replace("`", "").split())
    if skill == "github-poller":
        assert "a change request does not authorize a local edit or push" in text
        assert "A test result does not grant authority to publish" in text
        assert "report that lane as left to hosted CI" in text
        assert "Use repo_push only after scoped tests pass" not in text
        assert "post the returned publication_comment with pr_comment" not in text
    else:
        # github-ci-watch keeps its own repair turns and publication policy.
        _assert_remediation_publication_policy(guidance)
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


def test_own_feedback_prompt_is_review_only_triage(poller, monkeypatch):
    emitted: list[tuple[str, dict]] = []
    monkeypatch.setattr(poller, "_base_branch_tip", lambda *args: "b" * 40)
    monkeypatch.setattr(poller, "_emit", lambda prompt, **kw: emitted.append((prompt, kw)))
    poller._emit_own_feedback("owner/repo", "self", {
        "42": {
            "pr": {"number": 42, "head": {}, "base": {}, "user": {"login": "self"}},
            # (key, text, url, author, review state, feedback version)
            "feedback": [("pr_review:1:v1", "Fix this", "https://example.invalid/pr/42",
                          "reviewer", "COMMENTED", "v1")],
        },
    }, set(), token="token")
    [(prompt, extras)] = emitted
    assert extras["remediation"] is True and extras["pr_remediation_review"] is True
    assert extras["actor"] == "reviewer" and extras["source_version"] == "v1"
    assert "Read reviews, inline and conversation comments before deciding what is needed" in prompt
    assert 'Feedback (quoted): @reviewer https://example.invalid/pr/42: "Fix this"' in prompt
    _assert_no_repair_brief(prompt)


def test_conflict_skill_reports_without_resolving_in_the_review_lease():
    guidance = (_POLLER.parent.parent / "SKILL.md").read_text()
    conflict = guidance.split("An eligible conflict emits", 1)[1].split(
        "- **Completed check failures", 1,
    )[0]
    text = " ".join(conflict.replace("`", "").split())
    assert "Report the conflict or ask about unclear intent; do not resolve it in the review lease" in text
    assert "repo_push" not in text and "conflict_evidence" not in text


def test_skill_reports_base_drift_without_merging_in_the_review_lease():
    skill = (_POLLER.parent.parent / "SKILL.md").read_text()
    assert "## Updating a PR with its base" not in skill
    text = " ".join(skill.split())
    assert (
        "Use the scoped checkout to inspect and report base drift. Do not merge the "
        "base into the lease or publish a mechanical update."
    ) in text
