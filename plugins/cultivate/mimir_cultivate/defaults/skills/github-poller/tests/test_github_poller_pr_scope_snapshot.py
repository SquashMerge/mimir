"""The PR snapshot contract between this poller and mimir's authorization layer.

Every pass that can start a PR work turn must emit the head/base snapshot
``mimir/access_control.py`` needs to issue a ``RepoPRActionScope``. Without it
the framework refuses every PR tool for that turn, and the refusal the agent
sees names the live-discovery operator gate rather than the missing snapshot --
so the agent concludes it lacks authority and escalates to a human instead of
reviewing the PR it was just woken for.

These tests assert the contract end to end: they feed what the poller actually
emits to the real validator. Asserting field presence alone would not catch a
value the validator rejects.
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
from unittest.mock import Mock

import pytest

from github_poller_test_support import poller

pytestmark = pytest.mark.usefixtures("completed_review_ci")
from mimir import access_control
from mimir.access_control import _repo_pr_scope
from mimir.plugins.core import policy_scope
from mimir.plugins.manager import load_plugins
from mimir_cultivate.policy import RepoPRAction, RepoPRScopeProvenance

REPO = "owner/repo"
SELF = "mimir-carreira"
_REAL_PR_AUTHOR_IS_TRUSTED = poller._pr_author_is_trusted
_REAL_PR_AUTHOR_TRUST = poller._pr_author_trust
_REAL_AUTHOR_IS_TRUSTED = poller._github_author_is_trusted
_REAL_EMIT = poller._emit


@pytest.fixture(autouse=True)
def _scope_preconditions(monkeypatch: pytest.MonkeyPatch, tmp_path):
    """Satisfy the validator's environment so only the snapshot is under test."""
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", SELF)
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    monkeypatch.setattr(
        access_control, "_canonical_repo_binding_resolution",
        lambda _repo: access_control.RepoBindingResolution(
            ("/server/configured/repo", f"git@github.com:{REPO}.git"),
            ("/server/configured/repo",), 1,
        ),
    )
    with policy_scope(load_plugins(enable="cultivate").policy):
        yield


def _full_pr(number: int, *, author: str = "alice", head_repo: str = REPO) -> dict:
    """A PR shaped like the API returns it, with head and base populated."""
    return {
        "number": number,
        "state": "open",
        "title": "Some PR",
        "created_at": "2026-06-01T00:00:00Z",
        "html_url": f"https://github.com/{REPO}/pull/{number}",
        "user": {"login": author},
        "body": "",
        "requested_reviewers": [],
        "head": {
            "sha": "a" * 40,
            "ref": "feature/branch",
            "repo": {"full_name": head_repo},
        },
        "base": {"sha": "b" * 40, "ref": "main"},
    }


def _scope_from(event: dict):
    """Issue a scope from an emitted event exactly as the framework does."""
    return _repo_pr_scope(
        provenance=RepoPRScopeProvenance.POLLER_PAYLOAD,
        repo=event.get("repo"),
        principal=event.get("pr_author") if event.get("event_type") == "pr_synchronize"
        else event.get("author"),
        pull_request_author=event.get("pr_author") or event.get("author"),
        actor=event.get("actor"),
        author_is_trusted=event.get("author_is_trusted"),
        event_type=event.get("event_type"),
        review_state=event.get("state"),
        pr_author_is_trusted=event.get("pr_author_is_trusted"),
        number=event.get("number"),
        head_repo=event.get("head_repo"),
        head_remote=event.get("head_remote"),
        head_ref=event.get("head_ref"),
        head_sha=event.get("head_sha"),
        base_ref=event.get("base_ref"),
        base_sha=event.get("base_sha"),
    )


@pytest.fixture
def captured(monkeypatch):
    events: list[dict] = []
    monkeypatch.setattr(
        poller, "_emit",
        lambda prompt, **extras: events.append({"prompt": prompt, **extras}),
    )
    return events


def test_pr_opened_emits_a_scopeable_snapshot(monkeypatch, captured):
    monkeypatch.setattr(poller, "_gh_api", lambda *a, **k: [_full_pr(7)])
    monkeypatch.setattr(poller, "_emit_pr_review_needed", _passthrough_emit)

    assert _check_prs_count(monkeypatch) == 1
    event = _only_of(captured, "pr_opened")
    assert event["pr_author_is_trusted"] is True
    scope = _scope_from(event)

    assert scope is not None
    assert scope.pr_number == 7
    assert RepoPRAction.PR_REVIEW.value in scope.allowed_operations


def _check_prs_count(monkeypatch) -> int:
    return poller._check_prs(REPO, "2026-01-01T00:00:00Z", "token", SELF)


def _only_of(events: list[dict], event_type: str) -> dict:
    matching = [e for e in events if e.get("event_type") == event_type]
    assert len(matching) == 1, f"expected one {event_type}, got {len(matching)}"
    return matching[0]


def test_pr_synchronize_emits_a_scopeable_snapshot(monkeypatch, captured):
    monkeypatch.setattr(poller, "_gh_api", lambda *a, **k: None)
    monkeypatch.setattr(poller, "_emit_pr_review_needed", _passthrough_emit)

    emitted = poller._emit_pr_synchronize(
        REPO, 9, "Some PR", f"https://github.com/{REPO}/pull/9",
        "c" * 40, "a" * 40, "token", SELF, pr=_full_pr(9),
    )

    assert emitted is True
    event = _only_of(captured, "pr_synchronize")
    assert event["pr_author_is_trusted"] is True
    scope = _scope_from(event)
    assert scope is not None
    assert scope.pr_number == 9
    assert RepoPRAction.PR_REVIEW.value in scope.allowed_operations


def _passthrough_emit(prompt, *, token, reviewer, **extras):
    """Bypass the already-reviewed choke point; the snapshot is what matters."""
    poller._emit(prompt, **extras)
    return True


def test_pr_review_on_own_pr_routes_to_review_only_triage(monkeypatch, captured):
    """A CHANGES_REQUESTED review on this agent's own PR reaches exact-head triage.

    Since #2379 the poller no longer grants a write scope for it: the triage
    turn asks Worklink for the change. The event must still name the PR author
    (not the reviewer) as its principal and the reviewer as the actor.
    """
    pr = _full_pr(11, author=SELF)
    monkeypatch.setattr(poller, "_gh_api", lambda endpoint, token: (
        [{"id": 1, "user": {"login": "jasoncarreira"}, "state": "CHANGES_REQUESTED",
          "submitted_at": "2026-06-01T00:00:00Z", "body": "please fix",
          "html_url": f"https://github.com/{REPO}/pull/11#r1"}]
        if "/reviews" in endpoint else [pr]
    ))
    # Own-PR remediation binds the live base tip, not the recorded base.sha.
    monkeypatch.setattr(poller, "_base_branch_tip", lambda *args: "c" * 40)

    assert poller._check_pr_reviews(REPO, "2026-01-01T00:00:00Z", "token", SELF) == 1
    event = _only_of(captured, "pr_review")

    assert event["author"] == SELF, "author must be the PR author, not the reviewer"
    assert event["actor"] == "jasoncarreira"
    assert event["pr_state"] == "open"
    assert event["state"] == "CHANGES_REQUESTED"
    assert event["base_sha"] == "c" * 40
    assert event["pr_remediation_review"] is True
    assert event["remediation"] is True
    assert '@jasoncarreira https://github.com/owner/repo/pull/11#r1: "please fix"' in event["prompt"]


@pytest.mark.parametrize("event_type", ["issue_comment", "pr_review_comment"])
def test_pr_comment_emits_live_scope_snapshot(monkeypatch, captured, event_type):
    pr = _full_pr(12)
    monkeypatch.setattr(
        poller,
        "_gh_api",
        lambda endpoint, token: [] if endpoint.endswith("/reviews") else pr,
    )

    assert poller._emit_pr_review_needed(
        "please fix",
        token="token",
        reviewer=SELF,
        activity_at="2026-06-02T00:00:00Z",
        event_type=event_type,
        repo=REPO,
        number="12",
        url=(
            f"https://github.com/{REPO}/pull/12#issuecomment-1"
            if event_type == "issue_comment"
            else f"https://github.com/{REPO}/pull/12#discussion_r1"
        ),
        author="jasoncarreira",
    ) is True

    event = _only_of(captured, event_type)
    assert event["actor"] == "jasoncarreira"
    assert event["author"] == "alice"
    assert event["number"] == 12
    assert event["pr_state"] == "open"
    scope = _scope_from(event)
    assert scope is not None
    assert scope.observed_head_sha == "a" * 40


def test_pr_review_from_a_fork_reports_the_source_remote(monkeypatch, captured):
    pr = _full_pr(13, head_repo="contributor/repo")
    monkeypatch.setattr(poller, "_gh_api", lambda endpoint, token: (
        [{"user": {"login": "alice"}, "state": "COMMENTED",
          "submitted_at": "2026-06-01T00:00:00Z", "body": "",
          "html_url": f"https://github.com/{REPO}/pull/13#r1"}]
        if "/reviews" in endpoint else [pr]
    ))

    assert poller._check_pr_reviews(REPO, "2026-01-01T00:00:00Z", "token", SELF) == 1
    event = _only_of(captured, "pr_review")

    assert event["head_remote"] == "source"
    assert _scope_from(event) is not None


def _framework_scope_from(event: dict, monkeypatch):
    """Consume the emitted payload through the registered-service ingress."""
    from mimir.models import AgentEvent

    monkeypatch.setenv("GITHUB_REPOS", REPO)
    authority = access_control.build_trigger_service_principal(
        canonical="poller:github-activity", trigger="poller", profile="github",
        tier=access_control.CapabilityTier.CODE_EXECUTION,
        capabilities=(), creation_path="test",
    )
    return access_control.create_auth_context(AgentEvent(
        trigger="poller", channel_id="poller:github-activity",
        service_principal=authority.canonical, service_authority=authority,
        extra={"poller_name": "github-activity", "items": [event]},
    ), enforce=True).repo_pr_action_scope


def _requested_collaborator_event(monkeypatch, captured, *, head_repo=REPO):
    """Use real admission and snapshot trust, stubbing only the API boundary."""
    pr = _full_pr(20, author="collaborator", head_repo=head_repo)
    pr["draft"] = False
    monkeypatch.setattr(poller, "_pr_author_is_trusted", _REAL_PR_AUTHOR_IS_TRUSTED)
    monkeypatch.setattr(poller, "_pr_author_trust", _REAL_PR_AUTHOR_TRUST)
    monkeypatch.setattr(poller, "_github_author_is_trusted", _REAL_AUTHOR_IS_TRUSTED)
    author = Mock(return_value="collaborator")
    collaborator_api = Mock(return_value=(204, None))
    monkeypatch.setattr(poller, "_github_content_author", author)
    monkeypatch.setattr("mimir.pollers._github_api_attestation", collaborator_api)

    assert _drive_trust_event(monkeypatch, pr, "review_requested") == 1
    author.assert_called_once()
    collaborator_api.assert_called_once_with(
        f"repos/{REPO}/collaborators/collaborator", "token",
    )
    return _only_of(captured, "pr_review_requested"), pr


@pytest.mark.parametrize("head_repo,remote", [(REPO, "origin"), ("alice/repo", "source")])
def test_pr_review_requested_emits_attested_snapshot(
    monkeypatch, captured, head_repo, remote,
):
    event, pr = _requested_collaborator_event(monkeypatch, captured, head_repo=head_repo)

    assert event["pr_author_is_trusted"] is True
    assert event["pr_author_trust_cause"] is None
    assert event["head_repo"] == head_repo
    assert event["head_remote"] == remote
    assert event["head_ref"] == pr["head"]["ref"]
    assert event["head_sha"] == pr["head"]["sha"]
    assert event["base_ref"] == pr["base"]["ref"]
    assert event["base_sha"] == pr["base"]["sha"]
    assert event["pr_draft"] is False
    assert event["requested_reviewer"] == SELF


def test_pr_review_requested_payload_grants_framework_scope(monkeypatch, captured):
    event, pr = _requested_collaborator_event(monkeypatch, captured)
    logged = []
    monkeypatch.setattr(
        "mimir.event_logger.log_event_sync",
        lambda name, **fields: logged.append((name, fields)),
    )

    scope = _framework_scope_from(event, monkeypatch)

    assert scope is not None
    assert scope.pull_request_author == "collaborator"
    assert scope.observed_head_sha == pr["head"]["sha"]
    assert RepoPRAction.PR_REVIEW.value in scope.allowed_operations
    assert not any(name == "github_outsider_pr_refused" for name, _ in logged)


def _drive_trust_event(monkeypatch, pr, path):
    review = {
        "user": {"login": "reviewer"}, "state": "COMMENTED",
        "submitted_at": "2026-06-02T00:00:00Z", "body": "review",
        "html_url": f"{pr['html_url']}#r1",
    }

    def api(endpoint, token):
        if endpoint.endswith("/reviews"):
            return [review]
        if "/compare/" in endpoint:
            return {"commits": [], "ahead_by": 0}
        if "/timeline?" in endpoint:
            return [{"event": "review_requested", "requested_reviewer": {"login": SELF},
                     "created_at": "2026-06-02T00:00:00Z"}]
        if endpoint == f"repos/{REPO}/pulls/{pr['number']}":
            return pr
        return [pr]

    monkeypatch.setattr(poller, "_gh_api", api)
    if path == "opened":
        return poller._check_prs(REPO, "2026-01-01T00:00:00Z", "token", SELF)
    if path == "review_requested":
        pr["requested_reviewers"] = [{"login": SELF}]
        return poller._check_pr_pushes(
            REPO, "token", SELF, {str(pr["number"]): pr["head"]["sha"]},
            trust_cache={}, tick_budget=poller.TickBudget(),
        )[0]
    if path == "synchronize":
        return poller._emit_pr_synchronize(
            REPO, pr["number"], pr["title"], pr["html_url"],
            "c" * 40, "a" * 40, "token", SELF, pr=pr,
        )
    if path == "review":
        return poller._check_pr_reviews(
            REPO, "2026-01-01T00:00:00Z", "token", SELF,
        )
    if path == "ci_attention":
        return poller._deliver_pr_ci(
            REPO, pr, "token", SELF,
            [{"id": 100, "completed_at": "2026-06-02T00:00:00Z"}], {},
            datetime(2026, 6, 2, tzinfo=timezone.utc), None, attention=True,
        )[0]
    return poller._emit_pr_review_needed(
        "trusted comment", token="token", reviewer=SELF,
        activity_at="2026-06-02T00:00:00Z", event_type="issue_comment",
        repo=REPO, number=pr["number"], url=f"{pr['html_url']}#issuecomment-1",
        author="reviewer",
    )


@pytest.mark.parametrize("path", [
    "opened", "synchronize", "review", "comment", "review_requested",
])
@pytest.mark.parametrize("author,verdict", [
    ("outsider", False), ("outsider", None), ("collaborator", True),
])
def test_scope_verdict_survives_each_poller_emitter(
    monkeypatch, captured, path, author, verdict,
):
    """The real scope builder, not the permissive legacy fixture, must decide.

    Open/review selection already withholds outsiders before emission. Bypass
    only that earlier admission here to independently test the last-line scope
    verdict (including an admission-to-emission trust change). The scope builder
    and all emitters remain real. The next test covers the admission layer.
    """
    pr = _full_pr(21, author=author)
    calls = []

    def author_trust(repo, number, url, token, cache, **kwargs):
        calls.append((repo, number, token))
        assert number == pr["number"]
        return {"outsider": verdict, "collaborator": True}[author]

    monkeypatch.setattr(poller, "_pr_author_is_trusted", author_trust)
    cause = "collaborator_timeout" if verdict is None else None
    monkeypatch.setattr(poller, "_pr_author_trust",
                        lambda *args, **kwargs: (author_trust(*args, **kwargs), cause))
    monkeypatch.setattr(
        poller, "_github_author_is_trusted",
        lambda repo, login, token: login in {"collaborator", "reviewer", SELF},
    )
    if path in {"opened", "review_requested"}:
        if author == "outsider":
            monkeypatch.setattr(
                poller, "_partition_activity", lambda *args, **kwargs: (args[2], []),
            )
        assert _drive_trust_event(monkeypatch, pr, path)
    else:
        if path == "review" and author == "outsider":
            monkeypatch.setattr(poller, "_trusted_pr", lambda *args: True)
        assert _drive_trust_event(monkeypatch, pr, path)

    event_type = {
        "opened": "pr_opened", "synchronize": "pr_synchronize",
        "review": "pr_review", "comment": "issue_comment",
        "review_requested": "pr_review_requested",
    }[path]
    event = _only_of(captured, event_type)
    assert event["pr_author_is_trusted"] is verdict
    assert event["pr_author_trust_cause"] == cause
    expected_lookups = 2 if author == "collaborator" and path in {
        "opened", "review", "review_requested",
    } else 1
    assert calls == [(REPO, 21, "token")] * expected_lookups
    logged = []
    monkeypatch.setattr(
        "mimir.event_logger.log_event_sync",
        lambda name, **fields: logged.append((name, fields)),
    )
    scope = _framework_scope_from(event, monkeypatch)
    if verdict is True:
        assert scope is not None
        assert scope.pull_request_author == author
        assert scope.observed_head_sha == "a" * 40
    else:
        assert scope is None
        refusal, = [fields for name, fields in logged if name == "github_outsider_pr_refused"]
        assert refusal["reason"] == (
            "attestation_unavailable" if verdict is None else "non_collaborator"
        )
        if verdict is None:
            assert refusal["cause"] == cause


@pytest.mark.parametrize("path", ["opened", "review", "review_requested"])
@pytest.mark.parametrize("verdict", [False, None])
def test_outsider_admission_withholds_before_scope_emission(
    monkeypatch, captured, path, verdict,
):
    """Do not weaken the real earlier gate to make the transport tests pass."""
    pr = _full_pr(22, author="outsider")
    calls = []

    def author_trust(repo, number, url, token, cache, **kwargs):
        calls.append(number)
        return verdict

    monkeypatch.setattr(poller, "_pr_author_is_trusted", author_trust)
    monkeypatch.setattr(poller, "_pr_author_trust",
                        lambda *args, **kwargs: (author_trust(*args, **kwargs), None))
    monkeypatch.setattr(poller, "_emit_signal", lambda *args, **kwargs: None)
    _drive_trust_event(monkeypatch, pr, path)
    assert calls == [22]
    assert captured == []


def test_check_prs_skips_self_without_attestation(monkeypatch, captured):
    def unexpected(*args, **kwargs):
        pytest.fail("self-authored PR must not require a trust lookup")

    monkeypatch.setattr(poller, "_pr_author_is_trusted", unexpected)
    assert _drive_trust_event(monkeypatch, _full_pr(23, author=SELF), "opened") == 0
    assert captured == []


@pytest.mark.parametrize("verdict,cause", [
    (False, None), (None, "collaborator_timeout"),
])
def test_external_ci_attention_carries_verdict_without_granting_scope(
    monkeypatch, captured, verdict, cause,
):
    pr = _full_pr(23)
    trust = Mock(return_value=(verdict, cause))
    monkeypatch.setattr(poller, "_pr_author_trust", trust)
    assert _drive_trust_event(monkeypatch, pr, "ci_attention") == 1
    event = _only_of(captured, "pr_ci_attention")
    trust.assert_called_once()
    assert event["pr_author_is_trusted"] is verdict
    assert event["pr_author_trust_cause"] == cause
    assert "head_ref" not in event
    assert "head_repo" not in event
    assert _framework_scope_from(event, monkeypatch) is None


@pytest.mark.parametrize("author", [SELF, "factory-publisher"])
@pytest.mark.parametrize("verdict,cause", [
    (True, None), (False, None), (None, "collaborator_timeout"),
])
def test_conflict_emitter_attests_other_publisher_but_preserves_own_payload(
    monkeypatch, tmp_path, capsys, captured, author, verdict, cause,
):
    """A factory-published PR stays eligible for review-only mergeability triage.

    Owner ruling 7 (#2379): the configured publisher is a separate author whose
    collaborator trust is consulted, as before #2379, and its PR is kept current
    through the same exact-head triage payload as the bot's own PR.
    """
    pr = _full_pr(24, author=author)
    pr["mergeable"] = False
    monkeypatch.setenv("MIMIR_FACTORY_PUBLISHING_IDENTITY", "factory-publisher")
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    evidence = tmp_path / "state/worklink/evidence/24-1.json"
    evidence.parent.mkdir(parents=True)
    evidence.write_text(json.dumps({
        "pr_url": f"https://github.com/{REPO}/pull/24", "branch": pr["head"]["ref"],
        "head_sha": pr["head"]["sha"],
    }))
    trust = Mock(return_value=(verdict, cause))
    monkeypatch.setattr(poller, "_pr_author_trust", trust)
    monkeypatch.setattr(poller, "_pr_merge_queue_status", lambda *args: False)

    def api(endpoint, token):
        if endpoint.endswith("/git/ref/heads/main"):
            return {"ref": "refs/heads/main", "object": {"type": "commit", "sha": "c" * 40}}
        if endpoint.endswith("/reviews"):
            return []
        if "/compare/" in endpoint:
            return {"behind_by": 1}
        if endpoint.endswith("/pulls/24"):
            return pr
        return [pr]

    monkeypatch.setattr(poller, "_gh_api", api)
    cache = {}
    budget = poller.TickBudget()
    assert poller._check_own_mergeability(
        REPO, "token", SELF, {}, trust_cache=cache, tick_budget=budget,
    )[0] == 1
    event = _only_of(captured, "pr_mergeability_conflicting")
    if author == SELF:
        trust.assert_not_called()
        assert "pr_author_is_trusted" not in event
        assert "pr_author_trust_cause" not in event
        assert "pr_draft" not in event
    else:
        trust.assert_called_once_with(
            REPO, 24, pr["html_url"], "token", cache, tick_budget=budget,
        )
        assert event["pr_author_is_trusted"] is verdict
        assert event["pr_author_trust_cause"] == cause
    # Both authors take the exact-head, review-only triage route, never a write turn.
    payload = {key: value for key, value in event.items() if key not in {"prompt", "remediation"}}
    capsys.readouterr()
    assert _REAL_EMIT(event["prompt"], remediation=event["remediation"], **payload) is True
    [line] = capsys.readouterr().out.splitlines()
    emitted = json.loads(line)
    assert emitted["pr_remediation_review"] is True
    assert emitted["author"] == author and emitted["head_remote"] == "origin"
    assert "exact-head, review-only triage" in emitted["prompt"]
    # The existing deployment-owned conflict authorization is unchanged.
    scope = _framework_scope_from(event, monkeypatch)
    assert scope is not None
    assert scope.observed_base_sha == event["base_sha"] == "c" * 40
    assert event["base_sha"] != pr["base"]["sha"]
