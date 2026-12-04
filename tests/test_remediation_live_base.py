"""Fresh remediation authority with an idle PR's stale recorded base."""
from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import importlib.util
from pathlib import Path
import sys

import pytest

pytest.importorskip("mimir_cultivate")

from mimir import access_control
from mimir_cultivate import policy, repository
from tests.test_repo_tools import (
    _bounded_subprocess_runner, _git, _repo_scope_and_state,
    provider_test_identities,  # noqa: F401 -- fixture installs the selected policy
)


_SCRIPT = (Path(__file__).parents[1] /
           "plugins/cultivate/mimir_cultivate/defaults/skills/github-poller/scripts/poller.py")
_SPEC = importlib.util.spec_from_file_location("_remediation_live_base_poller", _SCRIPT)
poller = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = poller
_SPEC.loader.exec_module(poller)
NOW = datetime(2026, 12, 3, 12, tzinfo=timezone.utc)


def _tip(sha, ref="main"):
    return {"ref": f"refs/heads/{ref}", "object": {"type": "commit", "sha": sha}}


@pytest.mark.parametrize("payload", [
    None, [], {}, _tip("b" * 39), _tip("z" * 40), _tip("b" * 40, "other"),
    {"ref": "refs/heads/main", "object": {"type": "tag", "sha": "b" * 40}},
])
@pytest.mark.parametrize("reader", ["poller", "scope"])
def test_base_tip_unavailable_never_falls_back(monkeypatch, payload, reader):
    monkeypatch.setattr(poller, "_gh_api", lambda *args: payload)
    monkeypatch.setattr("mimir.pollers._github_api_attestation", lambda *args: (200, payload))
    if reader == "poller":
        assert poller._base_branch_tip("o/r", "main", "token") is None
    else:
        assert policy._live_base_sha("o/r", "main") is None


@pytest.mark.parametrize("reader", ["poller", "scope"])
def test_base_tip_reads_exact_encoded_ref_each_time(monkeypatch, reader):
    calls = []
    tips = iter(["B" * 40, "c" * 40])

    def api(endpoint, token):
        calls.append((endpoint, token))
        return _tip(next(tips), "release/next")

    monkeypatch.setattr(poller, "_gh_api", api)
    monkeypatch.setenv("GITHUB_TOKEN", "credential")
    monkeypatch.setattr("mimir.pollers._github_api_attestation", lambda *args: (200, api(*args)))
    read_tip = (
        lambda: poller._base_branch_tip("o/r", "release/next", "credential")
    ) if reader == "poller" else lambda: policy._live_base_sha("o/r", "release/next")
    assert read_tip() == "b" * 40
    assert read_tip() == "c" * 40
    assert calls == [("repos/o/r/git/ref/heads/release%2Fnext", "credential")] * 2


@pytest.mark.parametrize("event_type", [
    "pr_review", "issue_comment", "pr_review_comment", "pr_ci_failure",
])
@pytest.mark.parametrize("tip_available", [True, False])
def test_remediation_emitters_bind_live_tip_or_defer(
    tmp_path, monkeypatch, event_type, tip_available,
):
    pr = {
        "number": 42, "state": "open", "title": "Idle PR",
        "user": {"login": "mimir-bot"}, "html_url": "https://github.com/o/r/pull/42",
        "head": {"sha": "a" * 40, "ref": "worklink/42", "repo": {"full_name": "o/r"}},
        "base": {"sha": "b" * 40, "ref": "main"},
    }
    review = {"id": 1, "user": {"login": "reviewer"}, "state": "CHANGES_REQUESTED",
              "submitted_at": "2026-12-03T11:00:00Z", "body": "fix",
              "html_url": pr["html_url"] + "#review-1"}
    calls, events = [], []

    def api(endpoint, token):
        if "/git/ref/heads/" in endpoint:
            calls.append((endpoint, token))
            return _tip("c" * 40) if tip_available else None
        if endpoint.endswith("/reviews"):
            return [review]
        return [pr]

    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    monkeypatch.setattr(poller, "_gh_api", api)
    monkeypatch.setattr(poller, "_github_author_is_trusted", lambda *args, **kwargs: True)
    monkeypatch.setattr(poller, "_remediation_logs", lambda *args: "")
    monkeypatch.setattr(poller, "_emit", lambda prompt, **extras: events.append(extras))
    if event_type == "pr_review":
        count = poller._check_pr_reviews("o/r", "2026-12-02T00:00:00Z", "token", "mimir-bot")
    elif event_type == "pr_ci_failure":
        monkeypatch.setattr(poller, "_claim_delivery", lambda *args: True)
        count, _ = poller._deliver_pr_ci(
            "o/r", pr, "token", "mimir-bot",
            [{"id": 1, "name": "tests", "conclusion": "failure",
              "completed_at": "2026-12-03T11:00:00Z"}],
            {}, NOW, NOW - timedelta(days=1),
        )
    else:
        seen = set()
        count = poller._emit_own_feedback(
            "o/r", "mimir-bot",
            {"42": {"pr": pr, "feedback": [(f"{event_type}:1", "fix", pr["html_url"], "reviewer")]}},
            seen, token="token",
        )
        assert bool(seen) is tip_available
    assert calls == [("repos/o/r/git/ref/heads/main", "token")]
    assert count == int(tip_available)
    assert len(events) == int(tip_available)
    if tip_available:
        assert events[0]["base_sha"] == "c" * 40 != pr["base"]["sha"]


@pytest.mark.parametrize("has_prior", [False, True])
def test_reminder_defers_unchanged_without_tip_then_recovers(
    tmp_path, monkeypatch, has_prior,
):
    from copy import deepcopy

    pr = {
        "number": 42, "state": "open", "title": "Idle PR",
        "html_url": "https://github.com/o/r/pull/42",
        "user": {"login": "mimir-bot"},
        "head": {"sha": "a" * 40, "ref": "worklink/42",
                 "repo": {"full_name": "o/r"}},
        "base": {"sha": "b" * 40, "ref": "main"},
    }
    prior = {"42": {
        "head_sha": pr["head"]["sha"],
        "base_sha": "c" * 40,  # The live tip this series was charged against (#2306).
        "last_reminded_at": "2026-12-03T10:00:00Z",
        "attempts": 1,
        "rearmed_at": "2026-12-02T10:00:00Z",
    }} if has_prior else {}
    original = deepcopy(prior)
    tip_available = False
    reads, events = [], []

    def api(endpoint, token):
        if endpoint == "repos/o/r/git/ref/heads/main":
            reads.append((endpoint, token))
            return _tip("c" * 40) if tip_available else None
        if endpoint == "repos/o/r/pulls/42/reviews":
            return [{"user": {"login": "reviewer"}, "state": "CHANGES_REQUESTED",
                     "submitted_at": "2026-12-02T12:00:00Z",
                     "commit_id": pr["head"]["sha"]}]
        if endpoint == "repos/o/r/commits/" + pr["head"]["sha"]:
            return {"commit": {"committer": {"date": "2026-12-01T12:00:00Z"}}}
        assert endpoint == "repos/o/r/pulls?state=open&sort=created&direction=desc&per_page=100"
        return [pr]

    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    monkeypatch.setattr(poller, "_gh_api", api)
    monkeypatch.setattr(poller, "_github_author_is_trusted", lambda *args, **kwargs: True)
    monkeypatch.setattr(poller, "_review_recovery_state", lambda *args, **kwargs: None)
    monkeypatch.setattr(poller, "_remediation_logs", lambda *args: "")
    monkeypatch.setattr(poller, "_emit", lambda prompt, **extras: events.append(extras))
    monkeypatch.setattr(poller, "_emit_signal", lambda *args, **kwargs: pytest.fail("unexpected signal"))

    count, deferred = poller._check_own_changes_requested(
        "o/r", "token", "mimir-bot", prior, now=NOW,
    )
    assert count == 0
    assert events == []
    assert deferred == original  # Includes attempts, cadence and re-arm timestamps.
    assert prior == original  # No in-place mutation of the persisted cursor either.
    assert reads == [("repos/o/r/git/ref/heads/main", "token")]

    # Feed the deferred cursor into the very next tick with the identical PR.
    # It must remain eligible; failed resolution must not renew the debounce.
    tip_available = True
    next_tick = NOW + timedelta(minutes=1)
    count, recovered = poller._check_own_changes_requested(
        "o/r", "token", "mimir-bot", deferred, now=next_tick,
    )
    assert count == 1
    [event] = events
    assert event["base_sha"] == "c" * 40 != pr["base"]["sha"]
    assert event["head_sha"] == pr["head"]["sha"]
    expected_attempt = 2 if has_prior else 1
    assert event["attempt"] == expected_attempt
    assert recovered == {"42": {
        "head_sha": pr["head"]["sha"],
        "base_sha": "c" * 40,
        "last_reminded_at": next_tick.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "attempts": expected_attempt,
        **({"rearmed_at": original["42"]["rearmed_at"]} if has_prior else {}),
    }}
    assert deferred == original
    assert reads == [("repos/o/r/git/ref/heads/main", "token")] * 2


def test_reminder_refreshes_scope_after_base_advanced_refusal(
    tmp_path, monkeypatch, provider_test_identities,
):
    origin, source, old_scope, old_state = _repo_scope_and_state(
        tmp_path, event_type="pr_changes_requested_stale",
    )
    _git(source, "checkout", "-q", "main")
    (source / "sibling.txt").write_text("landed while PR was idle\n")
    _git(source, "add", "sibling.txt")
    _git(source, "commit", "-qm", "advance base")
    _git(source, "push", "-q", "origin", "HEAD:main")
    current = _git(source, "rev-parse", "HEAD")
    with pytest.raises(repository.GitRefusal) as refused:
        repository.RepoGitTools(old_state).execute(repository.GitMerge())
    assert refused.value.code == "base_advanced_since_event"

    pr = {
        "number": old_scope.pr_number, "state": "open", "title": "Idle PR",
        "html_url": f"https://github.com/{old_scope.canonical_repo}/pull/{old_scope.pr_number}",
        "user": {"login": old_scope.principal},
        "head": {"sha": old_scope.observed_head_sha, "ref": old_scope.head_ref,
                 "repo": {"full_name": old_scope.canonical_repo}},
        "base": {"ref": old_scope.base_ref, "sha": old_scope.observed_base_sha},
    }
    reads = []

    def api(endpoint, token):
        if "/git/ref/heads/" in endpoint:
            reads.append(endpoint)
            return _tip(_git(origin, "rev-parse", "refs/heads/main"))
        if endpoint.endswith("/reviews"):
            return [{"user": {"login": "reviewer"}, "state": "CHANGES_REQUESTED",
                     "submitted_at": "2026-12-02T12:00:00Z",
                     "commit_id": old_scope.observed_head_sha}]
        if "/commits/" in endpoint:
            return {"commit": {"committer": {"date": "2026-12-01T12:00:00Z"}}}
        if "/compare/" in endpoint:
            return None
        return [pr]

    monkeypatch.setattr(poller, "_gh_api", api)
    monkeypatch.setattr(poller, "_remediation_logs", lambda *args: "")
    monkeypatch.setattr(poller, "_github_author_is_trusted", lambda *args, **kwargs: True)
    monkeypatch.setattr(poller, "_review_recovery_state", lambda *args, **kwargs: None)
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", old_scope.principal)
    monkeypatch.setattr(
        access_control, "_canonical_repo_binding_resolution",
        lambda repo: access_control.RepoBindingResolution(
            (old_scope.canonical_root, old_scope.canonical_origin), (old_scope.canonical_root,), 1,
        ),
    )
    events = []
    monkeypatch.setattr(poller, "_emit", lambda prompt, **extras: events.append(extras))
    prior = {}
    for hour in (0, 1):
        if hour:
            (source / "another-sibling.txt").write_text("base advanced again\n")
            _git(source, "add", "another-sibling.txt")
            _git(source, "commit", "-qm", "advance base again")
            _git(source, "push", "-q", "origin", "HEAD:main")
            current = _git(source, "rev-parse", "HEAD")
        count, prior = poller._check_own_changes_requested(
            old_scope.canonical_repo, "token", old_scope.principal, prior,
            now=NOW + timedelta(hours=hour),
        )
        assert count == 1
        assert events[-1]["base_sha"] == current != pr["base"]["sha"]
    assert len(reads) == 2
    assert events[0]["base_sha"] != events[1]["base_sha"]
    event = events[-1]
    from mimir import pollers as framework

    monkeypatch.setattr(framework, "_github_api_attestation", lambda endpoint, token: (
        (200, _tip(current)) if "/git/ref/" in endpoint else (200, pr)
    ))
    assert framework._github_framework_trigger_is_trusted(
        event["repo"], event, "token", old_scope.principal,
    )
    scope = access_control._repo_pr_scope(
        provenance="poller_payload", repo=event["repo"], principal=event["author"],
        event_type=event["event_type"], number=event["number"],
        **{name: event[name] for name in (
            "head_repo", "head_remote", "head_ref", "head_sha", "base_ref", "base_sha",
        )},
    )
    assert scope.observed_base_sha == current
    state = policy.RepoReviewState(scope)
    repository.create_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=old_state.checkout_lease.lease_root,
        review_state=state,
    )
    calls = []

    def runner(argv, **kwargs):
        calls.append(argv)
        return _bounded_subprocess_runner(argv, **kwargs)

    assert repository.RepoGitTools(state, runner=runner).execute(repository.GitMerge()).ok
    assert next(argv for argv in calls if "merge" in argv)[-1] == current
    assert _git(state.checkout_lease.path, "rev-parse", "HEAD^2") == current


@pytest.mark.parametrize("event_type", [
    "heartbeat_pr_maintenance", "pr_changes_requested_stale", "pr_ci_failure", "pr_review",
])
def test_server_discovered_remediation_resolves_tip_at_issuance(
    tmp_path, monkeypatch, provider_test_identities, event_type,
):
    _, _, scope, _ = _repo_scope_and_state(tmp_path)
    from dataclasses import asdict

    fields = asdict(replace(scope, provenance="server_discovered", event_type=event_type))
    for key in ("scope_id", "allowed_operations"):
        fields.pop(key)
    monkeypatch.setattr("mimir.pollers._github_api_attestation", lambda *args: (200, _tip("c" * 40)))
    issued = policy.issue_repo_scope(is_remediation=True, **fields)
    assert issued.observed_base_sha == "c" * 40 != scope.observed_base_sha
    monkeypatch.setattr("mimir.pollers._github_api_attestation", lambda *args: None)
    refused = policy.issue_repo_scope(is_remediation=True, **fields)
    assert isinstance(refused, access_control.RepoPRScopeResolution)
    assert refused.scope is None
    assert refused.refusal_reason == (
        "pull-request operation deferred: live base tip for main unavailable; "
        "the next event for this PR re-resolves it (no action needed)"
    )


@pytest.mark.parametrize("event_type", [
    "heartbeat_pr_maintenance", "pr_changes_requested_stale", "pr_ci_failure", "pr_review",
])
@pytest.mark.parametrize("unavailable", [None, (503, {}), (200, _tip("c" * 40, "other"))])
def test_scope_resolution_defers_with_recovery_reason_then_reissues_live_tip(
    tmp_path, monkeypatch, provider_test_identities, event_type, unavailable,
):
    _, _, scope, _ = _repo_scope_and_state(tmp_path)
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", scope.principal)
    monkeypatch.setattr(
        access_control, "_canonical_repo_binding_resolution",
        lambda repo: access_control.RepoBindingResolution(
            (scope.canonical_root, scope.canonical_origin), (scope.canonical_root,), 1,
        ),
    )
    attestation = unavailable
    reads, events = [], []

    def attest(endpoint, token):
        reads.append(endpoint)
        return attestation

    monkeypatch.setattr("mimir.pollers._github_api_attestation", attest)
    monkeypatch.setattr(
        "mimir.event_logger.log_event_sync",
        lambda kind, **payload: events.append((kind, payload)),
    )
    snapshot = dict(
        provenance="server_discovered", repo=scope.canonical_repo,
        principal=scope.principal, event_type=event_type, number=scope.pr_number,
        head_repo=scope.head_repo, head_remote=scope.head_remote,
        head_ref=scope.head_ref, head_sha=scope.observed_head_sha,
        base_ref=scope.base_ref, base_sha=scope.observed_base_sha,
        review_state="CHANGES_REQUESTED",
    )
    refused = access_control._repo_pr_scope_resolution(**snapshot)
    assert isinstance(refused, access_control.RepoPRScopeResolution)
    assert refused.scope is None  # A valid but stale payload base cannot authorize a scope.
    assert refused.refusal_reason == (
        "pull-request operation deferred: live base tip for main unavailable; "
        "the next event for this PR re-resolves it (no action needed)"
    )
    assert events == [("github_base_tip_unavailable", dict(
        repo=scope.canonical_repo, number=scope.pr_number,
        base_ref=scope.base_ref, trigger_event_type=event_type,
    ))]

    # Reuse the identical PR snapshot: recovery must not require a new PR head/base.sha.
    attestation = (200, _tip("c" * 40))
    recovered = access_control._repo_pr_scope_resolution(**snapshot)
    assert recovered.refusal_reason is None
    assert isinstance(recovered.scope, policy.RepoPRActionScope)
    assert recovered.scope.observed_base_sha == "c" * 40 != snapshot["base_sha"]
    assert recovered.scope.observed_head_sha == snapshot["head_sha"]
    assert recovered.scope.pr_number == scope.pr_number
    assert reads == [f"repos/{scope.canonical_repo}/git/ref/heads/main"] * 2
    assert len(events) == 1


@pytest.mark.parametrize("event_type", ["pr_mergeability_conflicting", "pr_mergeability_rebase"])
def test_mergeability_scope_retains_exact_event_binding(
    tmp_path, monkeypatch, provider_test_identities, event_type,
):
    from dataclasses import asdict

    _, _, scope, _ = _repo_scope_and_state(tmp_path, event_type=event_type)
    fields = asdict(replace(scope, provenance="server_discovered"))
    for key in ("scope_id", "allowed_operations"):
        fields.pop(key)
    monkeypatch.setattr(policy, "_live_base_sha", lambda *args: pytest.fail("must not rebind"))
    assert policy.issue_repo_scope(is_remediation=True, **fields).observed_base_sha == scope.observed_base_sha
