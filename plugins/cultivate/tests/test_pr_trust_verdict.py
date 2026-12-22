"""PR checkout trusts the last authenticated contributor, not commit text."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from mimir.models import InformationFlowState
from mimir_cultivate.forge import GitHubForgeClient, pr_trust_verdict


def _scope(**fields):
    # pr_trust_verdict reads RepoPRActionScope.pinned_review (default False)
    # since #2379 (9b2e2483d). These cases are ordinary, non-pinned scopes.
    return SimpleNamespace(pinned_review=False, **fields)


@pytest.mark.parametrize(
    ("verified", "login", "owner", "collaborator", "expected"),
    [
        (False, "collaborator", "outsider", True, False),
        (True, "collaborator", "outsider", True, True),
        (False, "collaborator", "collaborator", True, True),
        (True, "outsider", "outsider", True, False),
        (True, "collaborator", "outsider", None, None),
        (False, "collaborator", "collaborator", None, None),
        (None, "collaborator", "collaborator", True, None),
    ],
)
def test_fork_head_identity(verified, login, owner, collaborator, expected):
    scope = _scope(
        canonical_repo="acme/repo", head_repo=f"{owner}/repo",
        pr_number=7, observed_head_sha="a" * 40, pull_request_author="outsider",
    )
    context = SimpleNamespace(ifc_state=InformationFlowState())
    metadata = SimpleNamespace(number=7, head_sha="a" * 40, author="outsider",
                               repo=scope.canonical_repo, head_repo=scope.head_repo)
    client = SimpleNamespace(
        get_pull_request_identity=lambda *_: metadata,
        get_head_commit_identity=lambda _: (verified, login) if verified is not None else None,
        author_is_trusted=lambda _, author: collaborator if author == "collaborator" else False,
    )
    assert pr_trust_verdict(context, scope, client) is expected


def test_base_head_ignores_event_actor_and_unavailable_collaborator_api():
    scope = _scope(
        canonical_repo="acme/repo", head_repo="acme/repo", pr_number=7,
        observed_head_sha="a" * 40, pull_request_author="dependabot[bot]",
    )
    metadata = SimpleNamespace(number=7, head_sha="a" * 40, author="dependabot[bot]",
                               repo=scope.canonical_repo, head_repo=scope.head_repo)
    context = SimpleNamespace(ifc_state=InformationFlowState(), principal="outsider")
    client = SimpleNamespace(get_pull_request_identity=lambda *_: metadata,
                             author_is_trusted=lambda *_: None)
    assert pr_trust_verdict(context, scope, client) is True
    metadata.author = "outsider"
    assert pr_trust_verdict(context, scope, client) is None


def test_native_identity_snapshot_must_match_scoped_head_repository():
    scope = _scope(
        canonical_repo="acme/repo", head_repo="acme/repo", pr_number=7,
        observed_head_sha="a" * 40, pull_request_author="dependabot[bot]",
    )
    metadata = SimpleNamespace(
        number=7, head_sha="a" * 40, author="dependabot[bot]",
        repo="acme/repo", head_repo="elsewhere/repo",
    )
    context = SimpleNamespace(ifc_state=InformationFlowState())
    client = SimpleNamespace(
        get_pull_request_identity=lambda *_: metadata,
        get_pull_request=lambda *_: pytest.fail("checkout read PR text"),
    )
    assert pr_trust_verdict(context, scope, client) is None
    metadata.head_repo = "acme/repo"
    metadata.repo = "elsewhere/repo"
    assert pr_trust_verdict(context, scope, client) is None
    metadata.repo = "acme/repo"
    assert pr_trust_verdict(context, scope, client) is True
    metadata.number = 8
    assert pr_trust_verdict(context, scope, client) is None


@pytest.mark.parametrize("case", ["unconfigured_repo", "unverified_login", "wrong_pr_number"])
def test_deferred_review_readiness_requires_configured_identity(monkeypatch, case):
    from mimir_cultivate import forge

    item = {"event_type": "pr_review_requested", "repo": "acme/repo", "number": 7, "head_sha": "a" * 40}
    cause = "github_identity_verification_failed" if case == "unverified_login" else "author_unresolved"
    calls = []

    def provider(endpoint, _token):
        calls.append(endpoint)
        if case == "unverified_login":
            assert endpoint == "user"
            return 200, {"login": "other-bot"}
        assert endpoint == "repos/acme/repo/pulls/7"
        return 200, {
            "state": "open", "number": 8, "user": {"login": "bot"},
            "base": {"repo": {"full_name": "acme/repo"}},
            "head": {"repo": {"full_name": "acme/repo"}, "ref": "change", "sha": item["head_sha"]},
            "requested_reviewers": [{"login": "bot"}],
        }

    monkeypatch.setattr(forge, "_api_pr_read", provider)
    configured = "acme/other" if case == "unconfigured_repo" else "acme/repo"
    assert forge.deferred_review_attestation_ready([item], configured, "token", "bot", cause) is None
    assert calls == {
        "unconfigured_repo": [], "unverified_login": ["user"], "wrong_pr_number": ["repos/acme/repo/pulls/7"],
    }[case]


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("pr_503", None), ("pr_absent", None), ("malformed_reviewers", None), ("empty_recipient", None),
        ("unknown_contributor", None), ("unreadable_commit", None), ("untrusted_author", True),
        ("trusted_contributor", True), ("pr_opened", True), ("pr_synchronize", True),
        ("pr_checks_completed", True), ("pr_ci_starved_retry", True), ("draft_feedback", True), ("closed", False),
        ("pr_mergeability_conflicting", None),
    ],
)
def test_deferred_review_readiness(case, expected, monkeypatch):
    from mimir import pollers
    from mimir_cultivate import forge

    repo, sha = "acme/repo", "a" * 40
    fork = case in {"unknown_contributor", "unreadable_commit", "trusted_contributor", "untrusted_author"}
    head_repo = "outside/fork" if fork else repo
    event_type = case if case in {
        "pr_opened", "pr_synchronize", "pr_checks_completed", "pr_ci_starved_retry", "pr_mergeability_conflicting",
    } else "pr_review_requested"
    if case == "draft_feedback":
        event_type = "pr_review"
    item = {"repo": repo, "number": 7, "event_type": event_type}
    item["new_head" if case == "pr_synchronize" else "head_sha"] = sha
    pr = {
        "state": "closed" if case == "closed" else "open", "number": 7, "draft": case == "draft_feedback",
        "user": {"login": "author"}, "base": {"repo": {"full_name": repo}},
        "head": {"repo": {"full_name": head_repo}, "ref": "change", "sha": sha},
    }
    if item["event_type"] == "pr_review_requested":
        pr["requested_reviewers"] = ({"users": [{"login": "bot"}]} if case == "malformed_reviewers"
                                     else [{"login": "bot"}])
    calls = []

    def read(endpoint, token):
        assert token == "token"
        calls.append(endpoint)
        if endpoint == f"repos/{repo}/pulls/7":
            return {"pr_503": (503, pr), "pr_absent": None}.get(case, (200, pr))
        assert endpoint == f"repos/{head_repo}/commits/{sha}"
        commit = {
            "sha": sha, "commit": {"verification": {"verified": True}},
            "committer": {"login": "signed-contributor"},
        }
        return (503 if case == "unreadable_commit" else 200), commit

    def attest(repository, login, token):
        assert (repository, token) == (repo, "token")
        calls.append(login)
        if login == "author":
            return case != "untrusted_author"
        assert login == "signed-contributor"
        return None if case == "unknown_contributor" else True

    monkeypatch.setattr(forge, "_api_pr_read", read)
    monkeypatch.setattr(pollers, "_github_author_is_trusted", attest)
    recipient = "" if case == "empty_recipient" else "bot"
    assert forge.deferred_review_attestation_ready([item], repo, "token", recipient, "author_unresolved") is expected
    if case in {"empty_recipient", "pr_mergeability_conflicting"}:
        assert not calls
    elif case == "untrusted_author":
        assert calls == [f"repos/{repo}/pulls/7", "author"]  # No need to attest a fork after conclusive distrust.
    elif case in {"unknown_contributor", "trusted_contributor"}:
        assert calls == [f"repos/{repo}/pulls/7", "author", f"repos/{head_repo}/commits/{sha}", "signed-contributor"]


def test_fork_head_identity_lookup_unavailable():
    scope = _scope(
        canonical_repo="acme/repo", head_repo="collaborator/repo", pr_number=7,
        observed_head_sha="a" * 40, pull_request_author="outsider",
    )
    context = SimpleNamespace(ifc_state=InformationFlowState())
    client = SimpleNamespace(
        get_pull_request_identity=lambda *_: SimpleNamespace(
            number=7, head_sha="a" * 40, author="outsider",
            repo=scope.canonical_repo, head_repo=scope.head_repo),
        get_head_commit_identity=lambda _: None,
        author_is_trusted=lambda *_: True,
    )
    assert pr_trust_verdict(context, scope, client) is None


def test_github_head_commit_identity_uses_verified_and_linked_login(monkeypatch):
    scope = SimpleNamespace(head_repo="external/repo", observed_head_sha="a" * 40)
    payload = {"sha": "a" * 40, "commit": {
        "verification": {"verified": True}, "author": {"email": "collaborator@example.com"},
    }, "author": {"login": "spoofed-author"}, "committer": {"login": "collaborator"}}
    calls = []

    def request(_self, method, path):
        calls.append((method, path))
        return payload

    monkeypatch.setattr(GitHubForgeClient, "_request", request)
    client = object.__new__(GitHubForgeClient)
    assert client.get_head_commit_identity(scope) == (True, "collaborator")
    assert calls == [("GET", f"/repos/external/repo/commits/{'a' * 40}")]
    payload["author"] = None
    assert client.get_head_commit_identity(scope) == (True, "collaborator")
    payload["committer"] = None
    assert client.get_head_commit_identity(scope) == (True, None)
    payload["commit"]["verification"] = {}
    assert client.get_head_commit_identity(scope) is None
    payload["sha"] = "b" * 40
    payload["commit"]["verification"] = {"verified": True}
    assert client.get_head_commit_identity(scope) is None


def _native_case():
    scope = _scope(
        canonical_repo="acme/repo", head_repo="acme/repo", pr_number=7,
        observed_head_sha="a" * 40, pull_request_author="collaborator",
    )
    metadata = SimpleNamespace(
        number=7, head_sha="a" * 40, author="collaborator",
        repo=scope.canonical_repo, head_repo=scope.head_repo,
    )
    return scope, metadata, SimpleNamespace(ifc_state=InformationFlowState())


def test_no_ifc_state_refuses_before_identity_read():
    scope, _, context = _native_case()
    context.ifc_state = None
    client = SimpleNamespace(get_pull_request_identity=lambda *_: pytest.fail("identity read"))
    assert pr_trust_verdict(context, scope, client) is None


def test_legacy_projection_cannot_attest_payload_head_repo():
    scope, metadata, context = _native_case()
    client = SimpleNamespace(get_pull_request=lambda *_: pytest.fail("text read"))
    assert pr_trust_verdict(context, scope, client) is None
    client.get_pull_request_identity = lambda *_: metadata
    assert pr_trust_verdict(context, scope, client) is True


@pytest.mark.parametrize("stage", ["pr_identity", "head_identity", "contributor"])
@pytest.mark.parametrize("error_kind", ["generic", "rate_limit", "server", "transport", "identity"])
def test_identity_lookup_failures_are_unresolved_with_specific_causes(monkeypatch, stage, error_kind):
    from mimir import pollers
    from mimir_cultivate import forge

    scope, metadata, context = _native_case()
    if stage != "pr_identity":
        scope.head_repo = metadata.head_repo = "outsider/repo"
    errors = {
        "generic": forge.ForgeError("untrusted error text"),
        "rate_limit": forge._GitHubRequestError("untrusted", retryable=True, status_code=429),
        "server": forge._GitHubRequestError("untrusted", retryable=True, status_code=503),
        "transport": forge._GitHubRequestError("untrusted", retryable=True),
        "identity": forge.GitHubIdentityVerificationError("untrusted"),
    }
    error = errors[error_kind]
    latched = []
    monkeypatch.setattr(forge, "_latch_github_identity_degraded", latched.append)

    def fail(*_):
        raise error

    client = SimpleNamespace(
        get_pull_request_identity=fail if stage == "pr_identity" else lambda *_: metadata,
        get_head_commit_identity=fail if stage == "head_identity" else lambda *_: (True, "collaborator"),
        author_is_trusted=fail if stage == "contributor" else lambda *_: True,
    )
    token = pollers._github_author_trust_cause.set(None)
    try:
        assert pr_trust_verdict(context, scope, client) is None
        suffix = {"generic": "unavailable", "rate_limit": "rate_limited",
                  "server": "server_error", "transport": "transport_failed",
                  "identity": "github_identity_verification_failed"}[error_kind]
        assert pollers.github_author_trust_cause() == (
            suffix if error_kind == "identity" else
            f"{'contributor_trust' if stage == 'contributor' else stage}_{suffix}"
        )
        assert latched == ([error] if error_kind == "identity" else [])
    finally:
        pollers._github_author_trust_cause.reset(token)


def test_pr_trust_verdict_clears_previous_lookup_cause():
    from mimir import pollers
    from mimir_cultivate import forge

    scope, metadata, context = _native_case()

    def unavailable(*_):
        raise forge._GitHubRequestError("identity read failed", retryable=True, status_code=503)

    client = SimpleNamespace(get_pull_request_identity=unavailable)
    token = pollers._github_author_trust_cause.set(None)
    try:
        assert pr_trust_verdict(context, scope, client) is None
        assert pollers.github_author_trust_cause() == "pr_identity_server_error"
        client.get_pull_request_identity = lambda *_: metadata
        assert pr_trust_verdict(context, scope, client) is True
        assert pollers.github_author_trust_cause() is None
    finally:
        pollers._github_author_trust_cause.reset(token)


@pytest.mark.parametrize("author,committer,owner,expected", [
    ("collaborator", "outsider", "outsider", False),
    ("outsider", "collaborator", "outsider", True),
    ("collaborator", "web-flow", "outsider", False),
    ("outsider", "WEB-FLOW", "collaborator", True),
    ("collaborator", None, "collaborator", None),
])
def test_verified_committer_not_spoofable_author(monkeypatch, author, committer, owner, expected):
    scope, metadata, context = _native_case()
    scope.head_repo = metadata.head_repo = f"{owner}/repo"
    payload = {
        "sha": scope.observed_head_sha, "commit": {"verification": {"verified": True}},
        "author": {"login": author}, "committer": {"login": committer},
    }
    monkeypatch.setattr(GitHubForgeClient, "_request", lambda *_: payload)
    monkeypatch.setattr(GitHubForgeClient, "get_pull_request_identity", lambda *_: metadata)
    calls = []

    def attest(_self, repo, login):
        calls.append(login)
        return login == "collaborator"

    monkeypatch.setattr(GitHubForgeClient, "author_is_trusted", attest)
    client = object.__new__(GitHubForgeClient)
    assert pr_trust_verdict(context, scope, client) is expected
    assert calls == ([] if committer is None else [owner if committer.casefold() == "web-flow" else committer])
