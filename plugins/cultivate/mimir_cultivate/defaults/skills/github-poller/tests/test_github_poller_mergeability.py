from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path

import pytest

from github_poller_test_support import poller


NOW = datetime(2026, 7, 31, 12, 0, tzinfo=timezone.utc)
HEAD = "a" * 40
BASE = "b" * 40
NEXT_BASE = "c" * 40


def _pr(*, mergeable: bool | None, number: int = 42) -> dict:
    return {
        "number": number,
        "title": "Ready after rebase",
        "html_url": f"https://github.com/o/r/pull/{number}",
        "state": "open",
        "merged": False,
        "merged_at": None,
        "user": {"login": "mimir-bot"},
        "head": {
            "sha": HEAD,
            "ref": f"worklink/{number}",
            "repo": {"full_name": "o/r"},
        },
        "base": {"sha": BASE, "ref": "main"},
        "mergeable": mergeable,
    }


def _patch_api(monkeypatch, *, mergeable, behind, reviews=None,
               listed_author="mimir-bot", detail_author="mimir-bot",
               base_tip=BASE, recorded_base=BASE, base_ref="main", protection="classic",
               classic_visibility="visible", snapshot=None):
    detail = _pr(mergeable=mergeable) if snapshot is None else {**snapshot, "mergeable": mergeable}
    number = detail["number"]
    listed = _pr(mergeable=None, number=number)
    listed["user"]["login"] = listed_author
    detail["user"]["login"] = detail_author
    detail["base"] = {"sha": recorded_base, "ref": base_ref}

    def fake_api(endpoint: str, token: str):
        if "/git/ref/heads/" in endpoint:
            return {"ref": f"refs/heads/{base_ref}", "object": {"type": "commit", "sha": base_tip}}
        if endpoint.endswith(f"/pulls/{number}/reviews"):
            return reviews or []
        if endpoint.endswith(f"/pulls/{number}"):
            return detail
        if "/compare/" in endpoint:
            return {"behind_by": behind}
        if "pulls?state=open" in endpoint:
            return [listed]
        raise AssertionError(endpoint)

    monkeypatch.setattr(poller, "_gh_api", fake_api)

    def protection_request(self, method, endpoint, *, body):
        assert mergeable is True  # The conflicting path does not read protection.
        assert (method, endpoint) == ("POST", "/graphql")
        assert body["variables"]["ref"] == f"refs/heads/{base_ref}"
        if protection == "unavailable":
            raise poller.ForgeError("operation forbidden")
        result = {"data": {"repository": {"ref": {
            "name": "other" if protection == "wrong_branch" else base_ref,
            "prefix": "refs/tags/" if protection == "tag" else "refs/heads/",
            "target": {"oid": HEAD if protection == "moved" else base_tip},
            "branchProtectionRule": {
                "requiresStatusChecks": protection != "disabled",
                "requiresStrictStatusChecks": protection in {"classic", "disabled"},
            },
            "rules": {
                "nodes": [{
                    "type": "REQUIRED_STATUS_CHECKS",
                    "parameters": {
                        "strictRequiredStatusChecksPolicy": protection != "loose",
                        "requiredStatusChecks": [] if protection == "empty" else [{"context": "ci"}],
                    },
                }] if protection in {"ruleset", "loose", "empty"} else [],
                "pageInfo": {"hasNextPage": False},
            },
        }}}}
        if classic_visibility != "visible":
            result["data"]["repository"]["ref"]["branchProtectionRule"] = None
        if classic_visibility in {"forbidden", "rules_forbidden"}:
            result["errors"] = [{
                "type": "FORBIDDEN",
                "path": ["repository", "ref", "branchProtectionRule"],
                "message": "Resource not accessible by personal access token",
            }]
            if classic_visibility == "rules_forbidden":
                result["errors"].append({"type": "FORBIDDEN", "path": ["repository", "ref", "rules"]})
        return result

    monkeypatch.setattr(poller.GitHubForgeClient, "_request", protection_request)


@pytest.fixture
def events(monkeypatch):
    captured = []
    monkeypatch.setattr(poller, "_pr_merge_queue_status", lambda *args: False)
    monkeypatch.setattr(
        poller, "_emit", lambda prompt, **extra: captured.append({"prompt": prompt, **extra}),
    )
    monkeypatch.setattr(
        poller, "_emit_signal", lambda signal, **extra: captured.append({"signal": signal, **extra}),
    )
    return captured


@pytest.mark.parametrize("base_ref", ["main", "feature/integration"])
@pytest.mark.parametrize("protection", ["classic", "ruleset"])
def test_behind_clean_emits_exact_head_review(monkeypatch, events, base_ref, protection):
    _patch_api(monkeypatch, mergeable=True, behind=12, base_ref=base_ref, protection=protection)

    count, cursor = poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", {}, now=NOW,
    )

    assert count == 1
    assert cursor["42"] == {
        "head_sha": HEAD,
        "base_sha": BASE,
        "reason": "behind_base",
        "last_attempt_at": "2026-07-31T12:00:00Z",
        "attempts": 1,
    }
    [event] = events
    assert event["event_type"] == "pr_mergeability_rebase"
    assert event["base_ref"] == base_ref
    assert event["base_sha"] == BASE
    assert event["head_sha"] == HEAD
    assert f"Inspect exact head {HEAD} and report the base drift" in event["prompt"]
    _assert_review_prompt(event)


def _assert_review_prompt(event):
    prompt = event["prompt"]
    assert f"Inspect exact head {event['head_sha']}" in prompt
    for instruction in ("repo_merge", "repo_rebase", "repo_commit", "repo_push",
                        "conflict_evidence", "retained unpublished", "merge the PR"):
        assert instruction not in prompt


@pytest.mark.parametrize("protection", [
    "none", "disabled", "loose", "empty", "unavailable", "moved", "wrong_branch", "tag",
])
def test_behind_base_requires_positive_protection(monkeypatch, events, protection):
    _patch_api(monkeypatch, mergeable=True, behind=2, protection=protection)
    budget = [1]
    prior = {"42": {"head_sha": HEAD, "base_sha": BASE, "reason": "behind_base", "attempts": 1}}
    assert poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", prior, now=NOW, attempt_budget=budget,
    ) == (0, prior)
    assert budget == [1]
    if protection in {"unavailable", "moved", "wrong_branch", "tag"}:
        [event] = events
        assert event["signal"] == "pr_mergeability_skipped"
        assert event["reason"] == "branch_protection_unavailable"
        assert "prompt" not in event
    else:
        assert events == []


@pytest.mark.parametrize("classic_visibility", ["null", "forbidden"])
def test_behind_base_hidden_classic_protection_is_unknown(monkeypatch, events, classic_visibility):
    _patch_api(monkeypatch, mergeable=True, behind=2, protection="none",
               classic_visibility=classic_visibility)
    budget = [1]
    prior = {"42": {"head_sha": HEAD, "base_sha": BASE, "reason": "behind_base", "attempts": 1}}
    assert poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", prior, now=NOW, attempt_budget=budget,
    ) == (0, prior)
    assert budget == [1]
    [event] = events
    assert event["signal"] == "pr_mergeability_skipped"
    assert event["reason"] == "branch_protection_unavailable"
    assert "prompt" not in event


@pytest.mark.parametrize("classic_visibility", ["null", "forbidden"])
def test_behind_base_hidden_classic_rule_allows_readable_strict_ruleset(monkeypatch, events, classic_visibility):
    _patch_api(monkeypatch, mergeable=True, behind=2, protection="ruleset",
               classic_visibility=classic_visibility)
    count, cursor = poller._check_own_mergeability("o/r", "tok", "mimir-bot", {}, now=NOW)
    assert count == 1
    assert cursor["42"]["attempts"] == 1
    [event] = events
    assert event["event_type"] == "pr_mergeability_rebase"
    assert event["base_sha"] == BASE
    assert event["head_sha"] == HEAD


def test_behind_base_does_not_accept_ruleset_data_with_ruleset_error(monkeypatch, events):
    _patch_api(monkeypatch, mergeable=True, behind=2, protection="ruleset",
               classic_visibility="rules_forbidden")
    assert poller._check_own_mergeability("o/r", "tok", "mimir-bot", {}, now=NOW) == (0, {})
    [event] = events
    assert event["signal"] == "pr_mergeability_skipped"
    assert event["reason"] == "branch_protection_unavailable"
    assert "prompt" not in event


def test_base_update_opt_in_from_repository_yaml(monkeypatch, tmp_path, events):
    (tmp_path / "repositories.yaml").write_text(f"""repositories:
  - slug: o/r
    root: {tmp_path / "checkout"}
    mode: rw
    origin: https://github.com/o/r.git
    base_branch: main
    base_update: always
""")
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setenv("GITHUB_REPOS", "o/r")
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", "mimir-bot")
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path / "state")
    monkeypatch.setattr(poller, "CURSOR_FILE", tmp_path / "state" / "cursor.json")
    monkeypatch.setattr(poller, "_PROCESS_START", poller.time.monotonic())
    monkeypatch.setattr(poller, "_resolve_token", lambda: "token")
    _patch_api(monkeypatch, mergeable=True, behind=2, protection="none")
    api = poller._gh_api
    monkeypatch.setattr(
        poller, "_gh_api", lambda ep, tok: [] if "/issues" in ep or "/pulls/comments" in ep else api(ep, tok),
    )
    monkeypatch.setattr(
        poller, "_base_update_required",
        lambda *_: pytest.fail("an opted-in repository does not need a protection lookup"),
    )
    for name, result in (
        ("_check_prs", 0),
        ("_check_own_changes_requested", (0, {})),
        ("_check_pr_ci_failures", (0, {})),
    ):
        monkeypatch.setattr(poller, name, lambda *a, _result=result, **kw: _result)
    poller.main()
    [event] = events
    assert event["event_type"] == "pr_mergeability_rebase"


def test_conflict_emits_exact_head_report_or_ask(monkeypatch, events):
    _patch_api(monkeypatch, mergeable=False, behind=3)

    count, cursor = poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", {}, now=NOW,
    )

    assert count == 1
    assert cursor["42"]["reason"] == "conflicting"
    [event] = events
    assert event["event_type"] == "pr_mergeability_conflicting"
    assert BASE in event["prompt"]
    assert f"Inspect exact head {HEAD} and ask" in event["prompt"]
    assert "Report the conflict without changing the published head" in event["prompt"]
    _assert_review_prompt(event)


def _completed_turn(item, now, *, refusals=None):
    binding = {
        "tool": "repo_merge", "boundary": "repo_merge_base_binding",
        "reason": "base_advanced_since_event", "repo": item["repo"],
        "number": str(item["number"]), "head_sha": item["head_sha"],
        "base_ref": item["base_ref"], "base_sha": item["base_sha"], "author": item["author"],
    }
    return {
        "type": "turn_completed", "channel_id": "poller:github-activity",
        "turn_id": str(now.timestamp()), "timestamp": now.isoformat(), "items": [item],
        "attempt_disposition": "charge", "remediation_effects": ["pr_comment"],
        "hard_refusals": [binding] if refusals is None else refusals(binding),
    }


@pytest.fixture
def mergeability_ticks(tmp_path, monkeypatch, events):
    home = tmp_path / "home"
    log = home / "logs" / "events.jsonl"
    log.parent.mkdir(parents=True)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("GITHUB_REPOS", "o/r")
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", "mimir-bot")
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path / "state")
    monkeypatch.setattr(poller, "CURSOR_FILE", tmp_path / "state" / "cursor.json")
    monkeypatch.setattr(poller, "_resolve_token", lambda: "token")
    for name, result in (
        ("_check_issues", 0), ("_collect_issue_comment_context", ([], {})),
        ("_check_prs", 0), ("_check_pr_review_comments", 0), ("_check_pr_reviews", 0),
        ("_check_pr_pushes", (0, {}, {})), ("_check_issue_comments", 0),
        ("_check_own_changes_requested", (0, {})), ("_check_pr_ci_failures", (0, {})),
    ):
        monkeypatch.setattr(poller, name, lambda *a, _result=result, **kw: _result)

    def tick(now, *, base_tip=BASE, mergeable=False, behind=2, **api_options):
        monkeypatch.setattr(poller, "_utc_now_iso", lambda: now.strftime("%Y-%m-%dT%H:%M:%SZ"))
        monkeypatch.setattr(poller, "_PROCESS_START", poller.time.monotonic())
        _patch_api(monkeypatch, mergeable=mergeable, behind=behind, base_tip=base_tip, **api_options)
        events.clear()
        poller.main()
        return list(events)

    def complete(record):
        with log.open("a") as handle:
            handle.write(json.dumps(record) + "\n")

    return tick, complete


@pytest.mark.parametrize("mergeable", [False, True])
def test_base_advance_reemits_one_fresh_bound_turn_on_next_tick(mergeability_ticks, mergeable):
    tick, complete = mergeability_ticks
    [original] = tick(NOW, mergeable=mergeable)
    complete(_completed_turn(original, NOW + timedelta(minutes=1)))

    # Still the same head, and GitHub's recorded PR base remains BASE.
    [retry] = tick(NOW + timedelta(minutes=15), base_tip=NEXT_BASE, mergeable=mergeable)
    assert retry["base_sha"] == NEXT_BASE
    for key in ("repo", "number", "event_type", "head_sha", "base_ref", "head_repo", "author"):
        assert retry[key] == original[key]
    assert "Inspect the published head against this turn's bound base" in retry["prompt"]
    _assert_review_prompt(retry)
    # Neither the same tip nor a subsequent movement without a new refusal
    # consumes the same outcome again.
    assert tick(NOW + timedelta(minutes=30), base_tip=NEXT_BASE, mergeable=mergeable) == []
    assert tick(NOW + timedelta(minutes=45), base_tip="d" * 40, mergeable=mergeable) == []


def test_three_base_advance_refusals_back_off_with_one_operator_note(mergeability_ticks):
    tick, complete = mergeability_ticks
    [event] = tick(NOW)
    for minutes, base_tip in [(1, NEXT_BASE), (16, "d" * 40)]:
        complete(_completed_turn(event, NOW + timedelta(minutes=minutes)))
        [event] = tick(NOW + timedelta(minutes=minutes + 14), base_tip=base_tip)
        assert event["base_sha"] == base_tip
        assert event["event_type"] == "pr_mergeability_conflicting"

    complete(_completed_turn(event, NOW + timedelta(minutes=31)))
    [note] = tick(NOW + timedelta(minutes=45), base_tip="e" * 40)
    assert note["signal"] == "pr_mergeability_base_advanced_gave_up"
    assert note["attempts"] == 3
    assert "prompt" not in note
    assert tick(NOW + timedelta(minutes=60), base_tip="f" * 40) == []
    [ordinary] = tick(NOW + timedelta(minutes=105), base_tip="f" * 40)
    assert ordinary["event_type"] == "pr_mergeability_conflicting"
    assert ordinary["base_sha"] == "f" * 40


def test_non_refused_turn_breaks_base_advance_streak(mergeability_ticks):
    tick, complete = mergeability_ticks
    [event] = tick(NOW)
    for minutes, base_tip in [(1, NEXT_BASE), (16, "d" * 40)]:
        complete(_completed_turn(event, NOW + timedelta(minutes=minutes)))
        [event] = tick(NOW + timedelta(minutes=minutes + 14), base_tip=base_tip)
    complete(_completed_turn(event, NOW + timedelta(minutes=31), refusals=lambda _: []))
    complete(_completed_turn(event, NOW + timedelta(minutes=32)))
    [retry] = tick(NOW + timedelta(minutes=45), base_tip="e" * 40)
    assert retry["event_type"] == "pr_mergeability_conflicting"
    assert retry["base_sha"] == "e" * 40


@pytest.mark.parametrize("refusals", [
    lambda typed: [{**typed, "reason": "base_history_rewritten"}],
    lambda typed: [{**typed, "tool": "repo_rebase"}],
    lambda typed: [{"reason": "base_advanced_since_event [copied into error text]"}],
    lambda typed: [typed, {"reason": "another_boundary_denial"}],
    lambda typed: [{**typed, "repo": "other/repo"}],
    lambda typed: [{**typed, "number": "43"}],
    lambda typed: [{**typed, "author": "another-bot"}],
    lambda typed: [{**typed, "head_sha": "9" * 40}],
    lambda typed: [{**typed, "base_ref": "other-branch"}],
    lambda typed: [{**typed, "base_sha": NEXT_BASE}],
], ids=[
    "rewrite", "rebase", "text-only", "mixed", "other-repo", "other-pr", "other-owner",
    "other-head", "other-base-ref", "other-bound-base",
])
def test_other_refusals_do_not_trigger_base_advance_retry(mergeability_ticks, refusals):
    tick, complete = mergeability_ticks
    [event] = tick(NOW)
    complete(_completed_turn(event, NOW + timedelta(minutes=1), refusals=refusals))
    assert tick(NOW + timedelta(minutes=15), base_tip=NEXT_BASE) == []


def test_base_advance_waits_for_a_different_verified_tip(mergeability_ticks):
    tick, complete = mergeability_ticks
    [event] = tick(NOW)
    complete(_completed_turn(event, NOW + timedelta(minutes=1)))
    assert tick(NOW + timedelta(minutes=15)) == []
    [retry] = tick(NOW + timedelta(minutes=30), base_tip=NEXT_BASE)
    assert retry["base_sha"] == NEXT_BASE


@pytest.mark.parametrize("exempt", [True, False])
def test_failed_turn_only_retries_when_framework_classifies_it_as_a_refusal(
    mergeability_ticks, exempt,
):
    tick, complete = mergeability_ticks
    [event] = tick(NOW)
    complete({
        **_completed_turn(event, NOW + timedelta(minutes=1)),
        "type": "turn_failed",
        "attempt_disposition": "exempt_hard_refusal" if exempt else "charge",
    })
    assert len(tick(NOW + timedelta(minutes=15), base_tip=NEXT_BASE)) == int(exempt)


def _record_worklink_publication(home, pr):
    evidence = home / "state/worklink/evidence" / f"{pr['number']}-1.json"
    evidence.parent.mkdir(parents=True, exist_ok=True)
    evidence.write_text(json.dumps({
        "pr_url": pr["html_url"], "branch": pr["head"]["ref"], "head_sha": pr["head"]["sha"],
    }))
    return evidence


@pytest.mark.parametrize(("prior_verdict", "live_author"), [
    (True, "mimir-bot"), (False, "mimir-bot"), (None, "mimir-bot"),
    (True, "worklink-bot"), (True, None),
])
def test_base_advance_rechecks_bound_bot_author_and_prior_trust(
    mergeability_ticks, prior_verdict, live_author,
):
    tick, complete = mergeability_ticks
    [event] = tick(NOW)
    assert event["author"] == "mimir-bot" and event["head_repo"] == "o/r"
    complete(_completed_turn(
        {**event, "pr_author_is_trusted": prior_verdict}, NOW + timedelta(minutes=1),
    ))
    items = tick(NOW + timedelta(minutes=15), base_tip=NEXT_BASE, detail_author=live_author)
    if prior_verdict is True and live_author == "mimir-bot":
        [retry] = items
        assert retry["author"] == event["author"] and retry["base_sha"] == NEXT_BASE
    elif live_author is None:
        [notice] = items
        assert notice["signal"] == "pr_remediation_discovery_deferred" and "prompt" not in notice
    elif live_author != "mimir-bot":
        [notice] = items
        assert notice["signal"] == "pr_remediation_skipped_not_owned" and "prompt" not in notice
    else:
        assert items == []


@pytest.mark.parametrize("live_author", ["worklink-bot", None])
def test_consumed_base_advance_refusal_survives_ownership_gap(
    mergeability_ticks, live_author,
):
    tick, complete = mergeability_ticks
    [event] = tick(NOW)
    complete(_completed_turn(event, NOW + timedelta(minutes=1)))
    [retry] = tick(NOW + timedelta(minutes=15), base_tip=NEXT_BASE)
    assert retry["base_sha"] == NEXT_BASE
    expected = poller._load_cursor()["pr_mergeability"]["o/r"]["42"]
    assert expected["base_advanced_handled"] is not None

    [notice] = tick(NOW + timedelta(minutes=30), base_tip=NEXT_BASE, detail_author=live_author)
    assert notice["signal"] == (
        "pr_remediation_discovery_deferred" if live_author is None else "pr_remediation_skipped_not_owned"
    )
    assert "prompt" not in notice
    assert poller._load_cursor()["pr_mergeability"]["o/r"].get("42") == expected
    assert tick(NOW + timedelta(minutes=45), base_tip="d" * 40) == []


def test_consumed_base_advance_refusal_survives_clean_ownership_gap(mergeability_ticks):
    tick, complete = mergeability_ticks
    [event] = tick(NOW, mergeable=True)
    complete(_completed_turn(event, NOW + timedelta(minutes=1)))
    [retry] = tick(NOW + timedelta(minutes=15), base_tip=NEXT_BASE, mergeable=True)
    assert retry["base_sha"] == NEXT_BASE
    expected = poller._load_cursor()["pr_mergeability"]["o/r"]["42"]
    assert expected["reason"] == "behind_base" and expected["base_advanced_handled"]

    assert tick(NOW + timedelta(minutes=30), base_tip=NEXT_BASE, mergeable=True,
                behind=0, detail_author="worklink-bot") == []
    assert poller._load_cursor()["pr_mergeability"]["o/r"].get("42") == expected
    assert tick(NOW + timedelta(minutes=45), base_tip="d" * 40, mergeable=True) == []
    assert poller._load_cursor()["pr_mergeability"]["o/r"].get("42") == expected


@pytest.mark.parametrize("case", [
    "advanced", "conflicting", "rewritten", "unverified", "other_poller", "other_trigger",
])
def test_base_merge_limit_reuses_candidate_with_fresh_base(
    tmp_path, monkeypatch, mergeability_ticks, repository_policy, case,
):
    from mimir._context import reset_current_turn, set_current_turn
    from mimir.models import TurnContext
    from mimir_cultivate import repository
    from tests.lease_attestation_helper import assert_lease_attested
    from tests.test_repo_tools import _advance_main, _git, _lineage_turn, _repo_scope_and_state

    tick, complete = mergeability_ticks
    mergeable = case != "conflicting"
    event_type = "pr_mergeability_rebase" if mergeable else "pr_mergeability_conflicting"
    origin, source, scope, state = _repo_scope_and_state(
        tmp_path, event_type=event_type, advance_base=True, pull_request_author="mimir-bot",
    )
    monkeypatch.setenv("GITHUB_REPOS", scope.canonical_repo)
    pr = _pr(mergeable=mergeable, number=scope.pr_number)
    pr["html_url"] = f"https://github.com/{scope.canonical_repo}/pull/{scope.pr_number}"
    pr["head"] = {
        "sha": scope.observed_head_sha, "ref": scope.head_ref,
        "repo": {"full_name": scope.canonical_repo},
    }
    author = scope.principal
    snapshot = dict(mergeable=mergeable, snapshot=pr, listed_author=author, detail_author=author)
    [event] = tick(NOW, base_tip=scope.observed_base_sha, **snapshot)
    auth = _lineage_turn(scope, state)
    tools = repository.RepoGitTools(state, auth_context=auth)
    assert tools.execute(repository.GitMerge()).ok
    held = state.checkout_lease
    assert _git(held.path, "rev-parse", "HEAD^2") == scope.observed_base_sha

    # Only an exhausted re-merge budget should re-arm the old fallback.
    if case not in {"rewritten", "unverified"}:
        for attempt in range(3):
            tip = _advance_main(source, f"advance-{attempt}.txt")
            assert tools.execute(repository.GitMerge()).ok
            assert _git(held.path, "rev-parse", "HEAD^2") == tip
    unpublished = held.head_sha
    if case == "rewritten":
        _git(source, "checkout", "-q", "--detach", "main^")
    (source / "sibling.txt").write_text("another base change\n")
    _git(source, "add", "sibling.txt")
    _git(source, "commit", "-qm", "move base")
    _git(source, "push", "-q", *(["--force"] if case == "rewritten" else []), "origin", "HEAD:main")
    live_base = _git(origin, "rev-parse", "refs/heads/main")

    if case == "unverified":
        run = tools._runner

        def runner(argv, **kwargs):
            if argv[-4:] == ("merge-base", "--is-ancestor", scope.observed_base_sha, live_base):
                return repository.GitProcessResult(128)
            return run(argv, **kwargs)

        tools._runner = runner
    channel = "poller:other" if case == "other_poller" else "poller:github-activity"
    trigger = "user_message" if case == "other_trigger" else "poller"
    turn = TurnContext("refused-turn", channel, trigger, channel, 0)
    token = set_current_turn(turn)
    try:
        with pytest.raises(repository.GitRefusal) as refusal:
            tools.execute(repository.GitMerge())
    finally:
        reset_current_turn(token)
    assert _git(held.path, "rev-parse", "HEAD") == unpublished
    record = _completed_turn(
        event, NOW + timedelta(minutes=1), refusals=lambda _: turn.hard_boundary_denials,
    )
    complete(record)
    expected_code = {
        "rewritten": "base_history_rewritten", "unverified": "unverified_base",
    }.get(case, "base_merge_limit_reached")
    assert refusal.value.code == expected_code
    if case not in {"advanced", "conflicting"}:
        assert not turn.hard_boundary_denials
        assert held.explicit_restore_head == (None if case in {"rewritten", "unverified"} else unpublished)
        return
    repository.cleanup_deferred_pr_checkouts(auth)
    assert held.path.exists()
    assert repository.list_pr_lease_recovery(held.lease_root) == []

    [fresh_event] = tick(NOW + timedelta(minutes=15), base_tip=live_base, **snapshot)
    assert fresh_event["author"] == event["author"] == author
    assert fresh_event.get("pr_author_is_trusted") == event.get("pr_author_is_trusted")
    fresh_scope = replace(scope, observed_base_sha=fresh_event["base_sha"])
    fresh_state = repository.RepoReviewState(fresh_scope)
    fresh_auth = _lineage_turn(fresh_scope, fresh_state)
    monkeypatch.setattr(repository, "_observe_current_pr_head", lambda scope: scope.observed_head_sha)
    lease, candidates = repository.acquire_pr_checkout_lease(
        fresh_scope, owner=fresh_scope.principal, lease_root=held.lease_root,
        review_state=fresh_state,
        attest_resume=lambda lease: assert_lease_attested(fresh_auth, fresh_scope, lease),
    )
    assert candidates == (unpublished,)
    assert _git(lease.path, "rev-parse", "HEAD") == unpublished
    assert repository.RepoGitTools(fresh_state, auth_context=fresh_auth).execute(repository.GitMerge()).ok
    assert _git(lease.path, "rev-parse", "HEAD^1") == unpublished
    assert _git(lease.path, "rev-parse", "HEAD^2") == live_base
    assert _git(origin, "rev-parse", scope.destination_ref) == scope.observed_head_sha


@pytest.fixture
def repository_policy():
    from mimir.plugins.core import policy_scope
    from mimir.plugins.manager import load_plugins

    with policy_scope(load_plugins(enable="cultivate").policy):
        yield


def test_current_pr_is_noop_and_consumes_no_cycle_budget(monkeypatch, events):
    _patch_api(monkeypatch, mergeable=True, behind=0)
    budget = [1]

    count, cursor = poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", {}, now=NOW, attempt_budget=budget,
    )

    assert count == 0
    assert cursor == {}
    assert budget == [1]
    assert events == []


def test_pr_merged_between_listing_and_detail_is_not_actioned(monkeypatch, events):
    listed = _pr(mergeable=None)
    detail = {**_pr(mergeable=True), "state": "closed", "merged": True,
              "merged_at": "2026-07-31T11:59:00Z"}

    def fake_api(endpoint: str, token: str):
        if endpoint.endswith("/pulls/42"):
            return detail
        if "pulls?state=open" in endpoint:
            return [listed]
        raise AssertionError(endpoint)

    monkeypatch.setattr(poller, "_gh_api", fake_api)

    count, cursor = poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", {}, now=NOW,
    )

    assert count == 0
    assert cursor == {}
    assert events == []


def test_unknown_mergeability_waits_without_acting(monkeypatch, events):
    _patch_api(monkeypatch, mergeable=None, behind=2)
    prior = {"42": {"head_sha": HEAD, "reason": "behind_base", "attempts": 1}}

    count, cursor = poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", prior, now=NOW,
    )

    assert count == 0
    assert cursor == prior
    assert events == []


def test_blocking_review_prevents_content_free_auto_rebase(monkeypatch, events):
    _patch_api(monkeypatch, mergeable=True, behind=2, reviews=[{
        "user": {"login": "reviewer"},
        "state": "CHANGES_REQUESTED",
        "submitted_at": "2026-07-31T11:00:00Z",
    }])

    count, cursor = poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", {}, now=NOW,
    )

    assert count == 0
    assert cursor == {}
    assert events == []


def test_blocking_review_prevents_conflict_resolution_push_turn(monkeypatch, events):
    _patch_api(monkeypatch, mergeable=False, behind=2, reviews=[{
        "user": {"login": "reviewer"},
        "state": "CHANGES_REQUESTED",
        "submitted_at": "2026-07-31T11:00:00Z",
    }])

    count, cursor = poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", {}, now=NOW,
    )

    assert count == 0
    assert cursor == {}
    assert events == []


def test_conflict_attempts_share_backoff_and_named_exhaustion(monkeypatch, events):
    _patch_api(monkeypatch, mergeable=False, behind=2)
    cap = poller.REVIEW_REQUEST_MAX_ATTEMPTS
    prior = {"42": {
        "head_sha": HEAD,
        "base_sha": BASE,
        "reason": "conflicting",
        "last_attempt_at": "2026-07-31T10:00:00Z",
        "attempts": cap,
    }}

    count, cursor = poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", prior, now=NOW,
    )

    assert count == 1
    assert cursor["42"]["attempts"] == cap + 1
    assert events == [{
        "signal": "pr_mergeability_rebase_gave_up",
        "repo": "o/r",
        "number": 42,
        "url": "https://github.com/o/r/pull/42",
        "head_sha": HEAD,
        "base_sha": BASE,
        "reason": "conflicting",
        "attempts": cap,
    }]


@pytest.mark.parametrize("queued", [True, None])
def test_conflict_queued_or_unknown_pr_has_no_resolution_authority(monkeypatch, events, queued):
    _patch_api(monkeypatch, mergeable=False, behind=2)
    monkeypatch.setattr(poller, "_pr_merge_queue_status", lambda *args: queued)
    count, _ = poller._check_own_mergeability("o/r", "tok", "mimir-bot", {}, now=NOW)
    assert count == 0 and events == []


def test_conflict_ineligible_live_author_has_no_resolution_authority(monkeypatch, events):
    _patch_api(
        monkeypatch, mergeable=False, behind=2,
        listed_author="mimir-bot", detail_author="outsider",
    )
    count, _ = poller._check_own_mergeability("o/r", "tok", "mimir-bot", {}, now=NOW)
    assert count == 0 and events == []


@pytest.mark.parametrize("mergeable", [False, True])
@pytest.mark.parametrize("case", ["bot", "publisher", "unrecorded_publisher", "unconfigured_author"])
def test_mergeability_keeps_verified_worklink_publication_eligible(
    monkeypatch, tmp_path, events, mergeable, case,
):
    """Owner ruling 7 (#2379): a recorded factory publication stays eligible."""
    author = "mimir-bot" if case == "bot" else "worklink-bot"
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setenv("MIMIR_FACTORY_PUBLISHING_IDENTITY",
                       "someone-else" if case == "unconfigured_author" else "worklink-bot")
    monkeypatch.setattr(poller, "_pr_author_trust", lambda *args, **kwargs: (True, None))
    pr = _pr(mergeable=mergeable)
    pr["user"]["login"] = author
    if case != "unrecorded_publisher":
        _record_worklink_publication(tmp_path, pr)
    _patch_api(monkeypatch, mergeable=mergeable, behind=2,
               listed_author=author, detail_author=author)
    budget = poller.TickBudget()
    ownership = poller._RemediationOwnership("o/r", "mimir-bot", "tok", budget)
    count, cursor = poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", {}, now=NOW, tick_budget=budget, ownership=ownership,
    )
    event_type = "pr_mergeability_rebase" if mergeable else "pr_mergeability_conflicting"
    if case in {"bot", "publisher"}:
        [event] = events
        assert count == 1 and event["event_type"] == event_type and event["remediation"] is True
        assert event["author"] == author and event["head_remote"] == "origin"
        assert cursor["42"]["reason"] == ("behind_base" if mergeable else "conflicting")
    else:
        # Neither an unrecorded PR by the publishing identity nor a recorded
        # one by any other author is the deployment's publication.
        assert count == 0 and cursor == {} and events == []
        assert budget.remediation_skipped == {event_type: 1}


def test_conflict_poller_receives_worklink_publication_identity():
    manifest = Path(poller.__file__).resolve().parents[1] / "pollers.json"
    entry = json.loads(manifest.read_text())["pollers"][0]
    assert "MIMIR_FACTORY_PUBLISHING_IDENTITY" in entry["pass_env"]


def test_conflict_backoff_and_gave_up_do_not_restart_same_head(monkeypatch, events):
    _patch_api(monkeypatch, mergeable=False, behind=2)
    count, cursor = poller._check_own_mergeability("o/r", "tok", "mimir-bot", {}, now=NOW)
    assert count == 1
    events.clear()
    count, same = poller._check_own_mergeability("o/r", "tok", "mimir-bot", cursor, now=NOW)
    assert count == 0 and same == cursor and events == []
    exhausted = {"42": {**cursor["42"], "attempts": poller.REVIEW_REQUEST_MAX_ATTEMPTS + 1}}
    count, same = poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", exhausted, now=NOW + timedelta(hours=2),
    )
    assert count == 0 and same == exhausted and events == []


@pytest.mark.parametrize("response,expected", [
    ({"data": {"repository": {"pullRequest": {"headRefOid": HEAD, "mergeQueueEntry": None}}}}, False),
    ({"data": {"repository": {"pullRequest": {"headRefOid": HEAD, "mergeQueueEntry": {"id": "Q"}}}}}, True),
    ({"data": {"repository": {"pullRequest": {"headRefOid": BASE, "mergeQueueEntry": None}}}}, None),
    ({"data": {"repository": {"pullRequest": {"headRefOid": HEAD}}}}, None),
    ({"errors": [{"message": "denied"}], "data": None}, None),
    (None, None),
    ({"data": {"repository": None}}, None),
    ({"data": {"repository": {"pullRequest": {"headRefOid": HEAD, "mergeQueueEntry": {}}}}}, None),
])
def test_conflict_queue_lookup_fails_closed(monkeypatch, response, expected, real_merge_queue_read):
    calls = []
    if isinstance(response, dict):
        pr = ((response.get("data") or {}).get("repository") or {}).get("pullRequest")
        if isinstance(pr, dict):
            pr["number"] = 42

    def request(self, method, endpoint, **kwargs):
        calls.append((method, endpoint, kwargs))
        return response

    monkeypatch.setattr(poller.GitHubForgeClient, "_request", request)
    assert poller._pr_merge_queue_status("o/r", 42, HEAD, "tok") is expected
    assert calls[0][:2] == ("POST", "/graphql")
    assert "mergeQueueEntry" in calls[0][2]["body"]["query"]
    assert "headRefOid" in calls[0][2]["body"]["query"]


def test_attempt_budget_backs_off_then_reports_named_exhaustion(monkeypatch, events):
    _patch_api(monkeypatch, mergeable=True, behind=2)
    cap = poller.REVIEW_REQUEST_MAX_ATTEMPTS
    prior = {"42": {
        "head_sha": HEAD,
        "base_sha": BASE,
        "reason": "behind_base",
        "last_attempt_at": "2026-07-31T11:30:00Z",
        "attempts": cap,
    }}

    count, cursor = poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", prior, now=NOW,
    )
    assert count == 0
    assert cursor == prior
    assert events == []

    count, cursor = poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", prior, now=NOW + timedelta(minutes=31),
    )
    assert count == 1
    assert cursor["42"]["attempts"] == cap + 1
    assert events[0]["signal"] == "pr_mergeability_rebase_gave_up"
    assert events[0]["reason"] == "behind_base"


# --- chainlink #1433: per-tick reconciliation bound -------------------------


def _patch_many(monkeypatch, numbers, *, mergeable=False, behind=2):
    listed = [_pr(mergeable=None, number=n) for n in numbers]
    details = {n: _pr(mergeable=mergeable, number=n) for n in numbers}

    def fake_api(endpoint: str, token: str):
        if endpoint.endswith("/git/ref/heads/main"):
            return {"ref": "refs/heads/main", "object": {"type": "commit", "sha": BASE}}
        if endpoint.endswith("/reviews"):
            return []
        if "/compare/" in endpoint:
            return {"behind_by": behind}
        if "pulls?state=open" in endpoint:
            return listed
        if "/pulls/" in endpoint:
            return details[int(endpoint.rsplit("/", 1)[1])]
        raise AssertionError(endpoint)

    monkeypatch.setattr(poller, "_gh_api", fake_api)


def test_truncated_mergeability_pass_preserves_skipped_cursor_entries(
    monkeypatch, events,
):
    """A skipped PR must keep its prior entry — the pass rebuilds its cursor
    from scratch, so an omitted key would rewind the rebase attempt count."""
    numbers = [41, 42, 43, 44, 45]
    _patch_many(monkeypatch, numbers)
    prior = {
        str(n): {
            "head_sha": HEAD,
            "base_sha": BASE,
            "reason": "conflicting",
            "attempts": 2,
            "last_attempt_at": "2026-07-30T12:00:00Z",
        }
        for n in numbers
    }

    spent = poller.TickBudget(deadline_seconds=0.0)
    count, cursor = poller._check_own_mergeability(
        "o/r", "token", "mimir-bot", prior, now=NOW,
        attempt_budget=[10], tick_budget=spent,
    )
    assert spent.truncated == {
        "mergeability": len(numbers) - poller.PR_RECONCILE_MIN_PER_PASS,
    }
    # Reconciled PRs got fresh entries; truncated ones were carried over verbatim
    # so their attempt count and retry floor survive the skip.
    assert sorted(cursor) == sorted(str(n) for n in numbers)
    for n in numbers[poller.PR_RECONCILE_MIN_PER_PASS:]:
        assert cursor[str(n)] == prior[str(n)]
    assert count == poller.PR_RECONCILE_MIN_PER_PASS


def test_unbudgeted_mergeability_pass_reconciles_every_pr(monkeypatch, events):
    """The bound is inert when the tick has time left (attempt budget raised so
    it is not the thing doing the limiting)."""
    numbers = [41, 42, 43]
    _patch_many(monkeypatch, numbers)
    fresh = poller.TickBudget(deadline_seconds=600.0)
    count, cursor = poller._check_own_mergeability(
        "o/r", "token", "mimir-bot", {}, now=NOW,
        attempt_budget=[10], tick_budget=fresh,
    )
    assert fresh.truncated == {}
    assert sorted(cursor) == [str(n) for n in numbers]
    assert count == len(numbers)


def test_spent_attempt_budget_still_costs_api_calls_without_the_tick_bound(
    monkeypatch, events,
):
    """Why the tick bound is needed here at all: an exhausted attempt budget
    `continue`s rather than breaking, so every remaining PR is still fetched."""
    numbers = [41, 42, 43, 44, 45]
    _patch_many(monkeypatch, numbers)
    calls: list[str] = []
    real = poller._gh_api
    monkeypatch.setattr(
        poller, "_gh_api",
        lambda ep, tok: (calls.append(ep), real(ep, tok))[1],
    )
    poller._check_own_mergeability(
        "o/r", "token", "mimir-bot", {}, now=NOW, attempt_budget=[1],
    )
    detail_calls = [c for c in calls if c.endswith(tuple(f"/pulls/{n}" for n in numbers))]
    assert len(detail_calls) == len(numbers)  # all five, for one emission

    calls.clear()
    poller._check_own_mergeability(
        "o/r", "token", "mimir-bot", {}, now=NOW, attempt_budget=[1],
        tick_budget=poller.TickBudget(deadline_seconds=0.0),
    )
    bounded = [c for c in calls if c.endswith(tuple(f"/pulls/{n}" for n in numbers))]
    assert len(bounded) == poller.PR_RECONCILE_MIN_PER_PASS


def test_sibling_merge_binds_live_base_and_retries_clean_update_immediately(monkeypatch, events):
    tip = "c" * 40
    _patch_api(monkeypatch, mergeable=True, behind=1, base_tip=tip)
    count, cursor = poller._check_own_mergeability("o/r", "tok", "mimir-bot", {}, now=NOW)
    assert count == 1
    assert events[-1]["base_sha"] == tip
    assert BASE not in events[-1]["prompt"]
    # Even an exhausted old base gets a fresh attempt, without waiting for backoff.
    cursor["42"]["attempts"] = poller.REVIEW_REQUEST_MAX_ATTEMPTS + 1
    newer = "d" * 40
    _patch_api(monkeypatch, mergeable=True, behind=2, base_tip=newer)
    count, fresh = poller._check_own_mergeability("o/r", "tok", "mimir-bot", cursor, now=NOW)
    assert count == 1
    assert fresh["42"]["attempts"] == 1
    assert events[-1]["base_sha"] == newer
    assert fresh["42"]["base_sha"] == newer


@pytest.mark.parametrize("later_mergeable", [False, True])
def test_conflicted_update_never_reemits_behind_base_at_unchanged_head(
    monkeypatch, events, later_mergeable,
):
    _patch_api(monkeypatch, mergeable=True, behind=1)
    count, cursor = poller._check_own_mergeability("o/r", "tok", "mimir-bot", {}, now=NOW)
    assert count == 1
    assert events[-1]["event_type"] == "pr_mergeability_rebase"

    # The attempted base update did not advance H, and the live PR now conflicts.
    _patch_api(monkeypatch, mergeable=False, behind=1)
    count, cursor = poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", cursor, now=NOW + timedelta(hours=1),
    )
    assert count == 1
    assert cursor["42"]["reason"] == "conflicting"
    assert events[-1]["event_type"] == "pr_mergeability_conflicting"
    events.clear()

    # A new base cannot reset this head's conflict backoff, even if GitHub
    # reports it as mergeable again. The prompt still binds the fresh base.
    newer = "d" * 40
    _patch_api(monkeypatch, mergeable=later_mergeable, behind=2, base_tip=newer)
    count, same = poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", cursor, now=NOW + timedelta(hours=1, minutes=1),
    )
    assert (count, same, events) == (0, cursor, [])
    count, cursor = poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", cursor, now=NOW + timedelta(hours=2),
    )
    assert count == 1
    assert cursor["42"]["reason"] == "conflicting"
    assert cursor["42"]["attempts"] == 2
    assert events[-1]["event_type"] == "pr_mergeability_conflicting"
    assert events[-1]["base_sha"] == newer
    assert "reviewers" in events[-1]
    assert not any(e.get("event_type") == "pr_mergeability_rebase" for e in events)


@pytest.mark.parametrize("mergeable", [False, True])
def test_conflict_gave_up_survives_base_move(monkeypatch, events, mergeable):
    prior = {"42": {
        "head_sha": HEAD, "base_sha": BASE, "reason": "conflicting",
        "last_attempt_at": "2026-07-31T10:00:00Z",
        "attempts": poller.REVIEW_REQUEST_MAX_ATTEMPTS,
    }}
    _patch_api(monkeypatch, mergeable=mergeable, behind=2, base_tip="c" * 40)
    count, cursor = poller._check_own_mergeability("o/r", "tok", "mimir-bot", prior, now=NOW)
    assert count == 1
    assert events[-1]["signal"] == "pr_mergeability_rebase_gave_up"
    assert events[-1]["reason"] == "conflicting"
    assert cursor["42"]["attempts"] == poller.REVIEW_REQUEST_MAX_ATTEMPTS + 1
    events.clear()
    _patch_api(monkeypatch, mergeable=mergeable, behind=3, base_tip="d" * 40)
    assert poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", cursor, now=NOW + timedelta(hours=2),
    ) == (0, cursor)
    assert events == []


@pytest.mark.parametrize("pause", ["current", "blocking"])
def test_conflict_latch_survives_no_action_snapshot(monkeypatch, events, pause):
    _patch_api(monkeypatch, mergeable=False, behind=1)
    _, cursor = poller._check_own_mergeability("o/r", "tok", "mimir-bot", {}, now=NOW)
    events.clear()
    _patch_api(monkeypatch, mergeable=True, behind=0 if pause == "current" else 2,
               reviews=[{
                   "user": {"login": "reviewer"}, "state": "CHANGES_REQUESTED",
                   "submitted_at": "2026-07-31T11:00:00Z",
               }] if pause == "blocking" else [])
    assert poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", cursor, now=NOW + timedelta(hours=2),
    ) == (0, cursor)
    _patch_api(monkeypatch, mergeable=True, behind=2, base_tip="c" * 40)
    count, cursor = poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", cursor, now=NOW + timedelta(hours=3),
    )
    assert count == 1
    assert events[-1]["event_type"] == "pr_mergeability_conflicting"


@pytest.mark.parametrize("mergeable", [False, True])
def test_changed_head_rearms_update_after_conflict(monkeypatch, events, mergeable):
    prior = {"42": {
        "head_sha": "e" * 40, "base_sha": BASE, "reason": "conflicting",
        "last_attempt_at": "2026-07-31T12:00:00Z",
        "attempts": poller.REVIEW_REQUEST_MAX_ATTEMPTS + 1,
    }}
    _patch_api(monkeypatch, mergeable=mergeable, behind=1)
    count, cursor = poller._check_own_mergeability("o/r", "tok", "mimir-bot", prior, now=NOW)
    assert count == 1
    assert events[-1]["event_type"] == (
        "pr_mergeability_rebase" if mergeable else "pr_mergeability_conflicting"
    )
    assert cursor["42"]["reason"] == ("behind_base" if mergeable else "conflicting")
    assert cursor["42"]["attempts"] == 1


def test_conflicted_update_is_latched_even_without_cycle_budget(monkeypatch, events):
    _patch_api(monkeypatch, mergeable=True, behind=1)
    _, cursor = poller._check_own_mergeability("o/r", "tok", "mimir-bot", {}, now=NOW)
    events.clear()
    _patch_api(monkeypatch, mergeable=False, behind=1)
    count, cursor = poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", cursor, now=NOW, attempt_budget=[0],
    )
    assert count == 0
    assert events == []
    assert cursor["42"]["reason"] == "conflicting"
    assert cursor["42"]["attempts"] == 0
    _patch_api(monkeypatch, mergeable=True, behind=2, base_tip="c" * 40)
    count, cursor = poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", cursor, now=NOW + timedelta(hours=2),
    )
    assert count == 1
    assert events[-1]["event_type"] == "pr_mergeability_conflicting"
    assert cursor["42"]["attempts"] == 1


@pytest.mark.parametrize("recorded", [None, "", "stale", "e" * 40])
def test_recorded_base_is_never_needed_for_mergeability(monkeypatch, events, recorded):
    _patch_api(monkeypatch, mergeable=False, behind=1, recorded_base=recorded)
    calls = []
    api = poller._gh_api
    monkeypatch.setattr(poller, "_gh_api", lambda ep, tok: (calls.append(ep), api(ep, tok))[1])
    assert poller._check_own_mergeability("o/r", "tok", "mimir-bot", {}, now=NOW)[0] == 1
    assert events[-1]["base_sha"] == BASE
    assert f"repos/o/r/compare/{BASE}...{HEAD}" in calls


@pytest.mark.parametrize("response", [
    None, [], {}, {"ref": "refs/heads/main"}, {"ref": "refs/heads/main", "object": []},
    {"ref": "refs/heads/other", "object": {"type": "commit", "sha": BASE}},
    {"ref": "refs/heads/main", "object": {"type": "tag", "sha": BASE}},
    {"ref": "refs/heads/main", "object": {"type": "commit", "sha": None}},
    {"ref": "refs/heads/main", "object": {"type": "commit", "sha": "b" * 39}},
])
def test_unavailable_or_invalid_base_tip_defers_without_payload_fallback(monkeypatch, events, response):
    _patch_api(monkeypatch, mergeable=False, behind=1)
    api = poller._gh_api
    monkeypatch.setattr(
        poller, "_gh_api",
        lambda ep, tok: response if "/git/ref/heads/" in ep else api(ep, tok),
    )
    prior = {"42": {"head_sha": HEAD, "base_sha": BASE, "attempts": 1}}
    budget = [1]
    assert poller._check_own_mergeability(
        "o/r", "tok", "mimir-bot", prior, now=NOW, attempt_budget=budget,
    ) == (0, prior)
    assert events == []
    assert budget == [1]


def test_base_branch_ref_is_encoded(monkeypatch, events):
    _patch_api(monkeypatch, mergeable=False, behind=1, base_ref="release/next")
    calls = []
    api = poller._gh_api
    monkeypatch.setattr(poller, "_gh_api", lambda ep, tok: (calls.append(ep), api(ep, tok))[1])
    assert poller._check_own_mergeability("o/r", "tok", "mimir-bot", {}, now=NOW)[0] == 1
    assert "repos/o/r/git/ref/heads/release%2Fnext" in calls
