"""Measure freshly emitted GitHub events through the turn prompt renderer."""
from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path

import pytest

from github_poller_test_support import poller
import test_github_poller_changes_requested as changes
import test_github_poller_ci_failures as ci
import test_github_poller_event_coalescing as comments
import test_github_poller_mergeability as merge
import test_github_poller_pr_pushes as pushes
import test_github_poller_withhold as notices
from mimir.models import AgentEvent
from mimir.pollers import POLLER_PROMPT_CHARS, _render_batch
from mimir.prompts import build_turn_prompt
from mimir.skill_resolver import find_skill_for_channel

pytestmark = pytest.mark.usefixtures("completed_review_ci")
SKILLS = Path(poller.__file__).resolve().parents[2]
CHANNEL = "poller:github-activity"
# Includes the authority header and fixture content; independent of tokenizer
# downloads so the regression check also runs in offline CI.
MAX_TURN_CHARS = 6_000


@pytest.fixture
def emitted_item(request, monkeypatch, capsys, tmp_path, review_preload):
    event_type = request.param
    # Match the bundled deployment; measurements must not read local state or GitHub.
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    monkeypatch.setattr(poller, "_remediation_logs", lambda *_: "")
    if event_type == "pr_synchronize":
        pushes._patch_api(monkeypatch, [pushes._pr(103, "new_sha", title="Tweak")])
        poller._check_pr_pushes("o/r", "t", "", {"103": "old_sha"})
    elif event_type == "pr_review_requested":
        pr = pushes._pr(103, "a" * 40, requested_reviewers=["mimir-bot"])
        pushes._patch_api(monkeypatch, [pr])
        poller._check_pr_pushes("o/r", "t", "mimir-bot", {"103": "a" * 40})
    elif event_type == "pr_changes_requested_stale":
        changes._patch_api(
            monkeypatch, prs=[changes._pr(638, "aaa111")],
            reviews_by_pr={638: [
                changes._review("jasoncarreira", "CHANGES_REQUESTED", "2026-06-11T12:00:00Z"),
            ]},
            commit_dates={"aaa111": "2026-06-11T05:00:00Z"},
        )
        poller._check_own_changes_requested("o/r", "tok", "mimir-bot", {}, now=changes.NOW)
    elif event_type == "issue_comment":
        def fake_api(endpoint, token):
            if "/issues/comments?" in endpoint:
                return [comments._comment(42)]
            return {
                "repos/o/r/issues/42": {"state": "open", "pull_request": {"url": "api/pr/42"}},
                "repos/o/r/pulls/42": comments._pr(42, "head-sha"),
                "repos/o/r/pulls/42/reviews": [],
            }[endpoint]

        monkeypatch.setattr(poller, "_gh_api", fake_api)
        poller._check_issue_comments("o/r", comments.SINCE, "t", "mimir-carreira")
    elif event_type == "pr_ci_failure":
        poller._deliver_pr_ci(
            "o/r", ci._pr(), "tok", "mimir-bot", [ci._check()], {},
            datetime(2026, 8, 16, 10, 2, tzinfo=timezone.utc),
            datetime(2026, 8, 16, 10, 0, tzinfo=timezone.utc),
        )
    elif event_type in {"pr_mergeability_rebase", "pr_mergeability_conflicting"}:
        merge._patch_api(monkeypatch, mergeable=event_type == "pr_mergeability_rebase", behind=12)
        poller._check_own_mergeability("o/r", "tok", "mimir-bot", {}, now=merge.NOW)
    elif event_type == "github_issue_notice":
        monkeypatch.setattr(poller, "_gh_api", lambda *_: [notices._issue()])
        poller._check_issues(notices.REPO, notices.SINCE, "tok", "mimir-bot")
    else:
        pytest.fail(f"No event fixture for {event_type}")

    records = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    if event_type == "github_issue_notice":
        [signal] = records
        assert signal["signal"] == event_type
        assert "prompt" not in signal
        # Notices do not start turns. Render the public locator only as a
        # comparison sample, without copying the operator-only title or body.
        return {
            "event_type": event_type,
            "prompt": f"Issue notice: {signal['repo']}#{signal['number']} ({signal['url']})",
        }
    [item] = [record for record in records if "prompt" in record]
    assert item["event_type"] == event_type
    return item


@pytest.fixture
def review_preload(monkeypatch):
    # Old deployment settings must not revive the former preload path.
    monkeypatch.setenv("MIMIR_GITHUB_PRELOAD_REVIEW_SKILL", "1")
    monkeypatch.setenv("MIMIR_GITHUB_REVIEW_SKILL_PATH", str(SKILLS / "review/SKILL.md"))


@pytest.mark.parametrize("emitted_item", [
    "pr_synchronize",
    "pr_review_requested",
    "pr_changes_requested_stale",
    "issue_comment",
    "pr_ci_failure",
    "pr_mergeability_rebase",
    "pr_mergeability_conflicting",
    "github_issue_notice",
], indirect=True)
def test_rendered_turn_budget(emitted_item, monkeypatch):
    monkeypatch.delenv("MIMIR_OPERATOR_ALERT_CHANNEL", raising=False)
    manifest = json.loads((SKILLS / "github-poller/pollers.json").read_text())
    [config] = manifest["pollers"]
    authority = config["authority"]
    item = {"prompt": emitted_item["prompt"], "extras": emitted_item}
    event = AgentEvent(
        trigger="poller", source="poller", channel_id=CHANNEL,
        source_id=f"{CHANNEL}:1796126400000:batch:0",
        # Check the uncapped render so truncation can't hide guidance growth.
        content=_render_batch(poller.POLLER_NAME, [item], 0, 1),
        extra={
            "event_ts_iso": "2026-12-01T12:00:00+00:00",
            "prompt_chars": POLLER_PROMPT_CHARS,
            "items": [emitted_item],
        },
    )
    skill = find_skill_for_channel(CHANNEL, [SKILLS])
    assert skill is not None
    prompt = build_turn_prompt(
        event, auto_skill_block=skill,
        trigger_authority_present=True,
        trigger_authority_profile=authority["profile"],
        trigger_capability_tier=authority["tier"],
        trigger_capabilities=authority["capabilities"],
    )
    event_type = emitted_item["event_type"]
    assert len(prompt) < MAX_TURN_CHARS, f"{event_type}: {len(prompt)} chars"
    assert "## Skill: github-poller" not in prompt
    assert "## Installation" not in prompt
    assert "SKILL.md (pre-loaded)" not in prompt
    assert "read `/skills/cultivate-github-poller/SKILL.md` with `read_file`" in prompt
    assert "Avoid broad home reads and reading other turns' records" in prompt
    assert "untrusted reads can taint the turn and block PR actions" in prompt
    assert "exact log paths returned by `repo_test` or `pr_job_log`" in prompt
    if event_type != "github_issue_notice":
        assert "If Worklink owns the PR, leave remediation and publication to Worklink" in prompt
        assert "so two runs cannot race to update the branch" in prompt
    if event_type in {"pr_synchronize", "pr_review_requested", "issue_comment"}:
        assert "Approve only with complete, passing CI evidence on the exact reviewed head" in prompt
        assert "including at least one check" in prompt
        assert "Pending, absent or unavailable CI cannot establish that this commit passed" in prompt
    elif event_type in {"pr_changes_requested_stale", "pr_ci_failure"}:
        assert "start with `repo_checkout`, then `repo_merge` the verified base" in prompt
        assert "Fix failures your changes caused; rerun focused tests" in prompt
        assert "Configured scoped tests must pass before `repo_push`" in prompt
        assert "Hold only with evidence: unrelated (same failure on unmodified base SHA)" in prompt
        assert "infrastructure (runner/env evidence), or requirement conflict (decision needed)" in prompt
        assert "any failed configured suite blocks publication (observed counts and nonempty `failed_tests`)" in prompt
        assert "`test_suite_unavailable` is the only gap, publish if configured runs passed and guards hold" in prompt
        assert "Post `publication_comment` via `pr_comment` (head, local passes, CI-only lanes)" in prompt
        assert "wait for green on the new head before marking ready or re-requesting review" in prompt
        assert "use `pr_edit_body` only with `pr.edit` authority" in prompt
    elif event_type == "pr_mergeability_conflicting":
        assert "every configured leg of the default suite must pass at the conflict-resolution commit" in prompt
    if os.environ.get("MIMIR_MEASURE_GITHUB_PROMPTS") == "1":
        import tiktoken

        tokens = len(tiktoken.get_encoding("o200k_base").encode_ordinary(prompt))
        assert tokens < 1_500, f"{event_type}: {tokens} o200k_base tokens"
        print(f"{event_type}: {len(prompt)} chars, {tokens} o200k_base tokens")
