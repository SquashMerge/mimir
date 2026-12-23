"""A read GitHub did not answer is asked again, briefly; an answer, or a write, never is."""

from __future__ import annotations

import json
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from io import BytesIO
from itertools import chain, repeat
from types import SimpleNamespace

import pytest

from mimir import access_control, github_checks, pollers
from mimir.models import InformationFlowState
from mimir_cultivate import forge

HEAD = "a" * 40
RATE_LIMITED = {"Retry-After": "2"}


class _GitHub:
    """GitHub behind both HTTP clients that a trust check uses."""

    def __init__(self, clock) -> None:
        self.clock = clock
        self.calls: list[str] = []
        self.methods: list[str] = []
        self.failures: dict[str, object] = {}
        self.latency = 0.0
        self.collaborators = {"collaborator"}
        self.head_sha = HEAD

    def _read(self, path: str):
        kind = ("author" if "/collaborators/" in path else "membership" if "/memberships/" in path
                else "head" if "/commits/" in path else "identity")
        self.calls.append(kind)
        self.clock.now += self.latency
        failure = next(self.failures.get(kind, iter(())), None)
        if failure is not None:
            return failure
        if kind == "author":
            return (204 if path.rsplit("/", 1)[-1] in self.collaborators else 404), {}, None
        if kind == "membership":
            return 404, {}, None
        if kind == "head":
            return 200, {}, {"sha": HEAD, "commit": {"verification": {"verified": True}},
                             "committer": {"login": "collaborator"}}
        return 200, {}, {
            "number": 7, "state": "open", "user": {"login": "outsider"},
            "head": {"sha": self.head_sha, "ref": "change", "repo": {"full_name": "fork/repo"}},
            "base": {"sha": "b" * 40, "ref": "main", "repo": {"full_name": "acme/repo"}},
        }

    def urlopen(self, request, *, timeout):
        answer = self._read(request.full_url)
        if answer == "transport":
            raise OSError("connection reset")
        status, headers, payload = answer
        raw = json.dumps(payload).encode() if payload is not None else b""
        if status >= 400:
            raise pollers.urllib.error.HTTPError(request.full_url, status, "refused", headers, BytesIO(raw))
        return nullcontext(SimpleNamespace(status=status, read=lambda: raw))

    def request(self, method, url, **_):
        self.methods.append(method)
        answer = self._read(url)
        if answer == "transport":
            raise forge.requests.ConnectionError("connection reset")
        status, headers, payload = answer
        return SimpleNamespace(
            status_code=status, headers={"Content-Type": "application/json", **headers}, close=lambda: None,
            iter_content=lambda chunk_size: [json.dumps(payload).encode()],
        )


@pytest.fixture
def github(monkeypatch):
    clock = SimpleNamespace(now=0.0, waits=[])

    def sleep(seconds):
        clock.waits.append(seconds)
        clock.now += seconds

    monkeypatch.setattr(github_checks, "_sleep", sleep)
    monkeypatch.setattr(github_checks, "_clock", lambda: clock.now)
    provider = _GitHub(clock)
    monkeypatch.setattr(pollers.urllib.request, "urlopen", provider.urlopen)
    provider.client = forge.GitHubForgeClient(token="token", session=provider)
    provider.scope = SimpleNamespace(
        pinned_review=False, canonical_repo="acme/repo", head_repo="fork/repo", pr_number=7, scope_id="scope",
        observed_head_sha=HEAD, pull_request_author="outsider",
    )
    provider.context = SimpleNamespace(ifc_state=InformationFlowState())
    provider.verdict = lambda wait=True: forge.pr_trust_verdict(
        provider.context, provider.scope, provider.client, wait=wait,
    )
    provider.unanswered = lambda: github_checks.github_trust_unanswered(provider.context, "Acme/repo", 7)
    return provider


STAGES = ["identity", "head", "author", "membership"]
NO_ANSWER = {
    "transport": ("transport", 1.0),
    "server_error": ((503, {}, None), 1.0),
    "rate_limited": ((429, {}, None), 1.0),
    "short_retry_after": ((429, RATE_LIMITED, None), 2.0),
    "secondary_rate_limit": ((403, RATE_LIMITED, None), 2.0),
    "unexpected_status": ((418, {}, None), 1.0),
}


@pytest.mark.parametrize("stage", STAGES)
@pytest.mark.parametrize("failure", NO_ANSWER)
def test_one_unanswered_lookup_is_asked_again(github, stage, failure):
    if stage == "membership":
        github.collaborators.clear()
    answer, wait = NO_ANSWER[failure]
    github.failures[stage] = iter([answer])
    assert github.verdict() is (stage != "membership")
    assert github.calls.count(stage) == 2
    assert github.clock.waits == [wait]
    assert not github.unanswered()


@pytest.mark.parametrize("stage", STAGES)
def test_lookup_that_is_never_answered_stops_after_three_tries(github, stage):
    if stage == "membership":
        github.collaborators.clear()
    github.failures[stage] = repeat((503, {}, None))
    assert github.verdict() is None
    assert github.calls.count(stage) == 3
    assert github.clock.waits == [1.0, 3.0]
    assert github.unanswered() == "http_503"
    # The next check starts afresh, and its answer replaces the failure.
    github.failures.clear()
    github.verdict()
    assert not github.unanswered()


@pytest.mark.parametrize("stage", ["identity", "head", "author"])
@pytest.mark.parametrize("status", [401, 404, 406, 409, 410, 422])
def test_an_answered_lookup_is_never_asked_again(github, stage, status):
    github.failures[stage] = repeat((status, {}, None))
    # Neither a collaborator nor an organization member: GitHub said no.
    assert github.verdict() is (False if (stage, status) == ("author", 404) else None)
    assert github.calls.count(stage) == 1
    assert github.clock.waits == []
    assert not github.unanswered()


def test_a_mismatch_is_never_asked_again(github):
    github.head_sha = "c" * 40
    assert github.verdict() is None
    assert github.calls == ["identity"]
    assert github.clock.waits == [] and not github.unanswered()


@pytest.mark.parametrize("headers", [
    {"Retry-After": "60"}, {"Retry-After": "Tue, 22 Dec 2026 18:00:00 GMT"}, {"X-RateLimit-Remaining": "0"},
    {"Retry-After": "\u00b2"},  # A digit, but no number.
])
@pytest.mark.parametrize("stage,status", [("identity", 429), ("author", 429), ("author", 403)])
def test_a_long_rate_limit_is_not_waited_out(github, stage, status, headers):
    github.failures[stage] = repeat((status, headers, None))
    assert github.verdict() is None
    assert github.calls.count(stage) == 1
    assert github.clock.waits == []
    assert github.unanswered() == f"http_{status}"  # So that a missing permission can be recognised.


def test_all_lookups_of_one_check_share_one_time_limit(github):
    github.latency = 2.0
    github.failures["identity"] = iter([(503, {}, None), (503, {}, None)])  # Answers at 2+1+2+3+2 = 10 s.
    github.failures["head"] = repeat((503, {}, None))
    assert github.verdict() is None
    assert github.calls == ["identity"] * 3 + ["head"]
    assert github.clock.waits == [1.0, 3.0]


def test_a_lookup_that_timed_out_is_not_started_again(github):
    github.latency = forge.GitHubForgeClient()._timeout
    github.failures["identity"] = repeat("transport")
    assert github.verdict() is None
    assert github.calls == ["identity"] and github.clock.waits == []


def test_a_check_that_may_not_wait_tries_once_more_at_once(github):
    github.failures["author"] = repeat((503, {}, None))
    assert github.verdict(wait=None) is None
    assert github.calls.count("author") == 2 and github.unanswered() == "http_503"
    github.failures["author"] = iter([(503, {}, None)])
    assert github.verdict(wait=None) is True
    assert github.calls.count("author") == 4 and not github.unanswered()
    assert github.clock.waits == []


@pytest.mark.parametrize("latency,failure", [(1.0, (503, {}, None)), (0.0, (429, RATE_LIMITED, None))])
def test_a_check_that_may_not_wait_does_not_repeat_a_slow_or_limited_lookup(github, latency, failure):
    github.latency = latency
    github.failures["identity"] = repeat(failure)
    assert github.verdict(wait=None) is None
    assert github.calls == ["identity"] and github.clock.waits == []


def test_a_later_answer_replaces_the_unanswered_check(github):
    github.failures["identity"] = repeat("transport")
    assert github.verdict() is None and github.unanswered()
    github.failures.clear()
    github.collaborators.clear()
    assert github.verdict() is False
    assert not github.unanswered()


def _content(github):
    with github_checks.github_check(None, "acme/repo", 7, wait=True):
        github.client.get_pull_request_identity("acme/repo", 7)


def _nothing(github):
    with github_checks.github_check(github.context, "acme/repo", 7):
        pass


@pytest.mark.parametrize("later,named", [
    # Another check, whatever GitHub says about the head or the author.
    (lambda github: forge._live_pr_head(github.client, github.scope, github.context), False),
    (lambda github: github.failures.update(author=iter([(404, {}, None)])) or github.verdict(), False),
    # No check of who changed the PR, or one that asked nothing.
    (_content, True),
    (_nothing, True),
])
@pytest.mark.parametrize("inside", [False, True])
def test_only_a_later_check_that_asked_github_replaces_the_mark(github, later, named, inside):
    github.failures["author"] = repeat((503, {}, None))
    assert github.verdict() is None and github.unanswered() == "http_503"
    github.failures.clear()
    # A tool reads the content inside a check of its own, which keeps no marks.
    with github_checks.github_check(None, "acme/repo", 7) if inside else nullcontext():
        github.client.get_pull_request_identity("acme/repo", 7)
        later(github)
    assert github.unanswered() == ("http_503" if named else None)


def test_a_later_answer_of_the_same_check_does_not_hide_what_stayed_unanswered(github):
    """The author check failed; the closing read of the head, in the same check, is answered."""
    github.failures["author"] = repeat((503, {}, None))
    with github_checks.github_check(github.context, "Acme/Repo", 7):
        assert github.verdict() is None
        assert forge._live_pr_head(github.client, github.scope, github.context) == HEAD
    assert github.unanswered() == "http_503"


@pytest.mark.parametrize("stored,unanswered,reason", [
    (None, True, "github_unreachable"), (None, False, "no_author_trust"), (False, True, "no_author_trust"),
])
def test_checkout_refusal_names_the_unanswered_lookup(github, stored, unanswered, reason):
    scope = github.scope
    state = github.context.ifc_state
    state.pr_checkout_author_trust["scope"] = stored
    if unanswered:
        github.failures["identity"] = repeat("transport")
        assert github.verdict() is None
    assert access_control.pr_checkout_lease_attestation(github.context, scope, None).reason == reason


@pytest.fixture
def pinned(github, monkeypatch):
    """A pinned review of someone else's PR, issued without a handoff."""
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", "reviewer")
    monkeypatch.setattr(forge, "_scope_binding_misbound", lambda _scope: False)
    vars(github.scope).update(
        pinned_review=True, principal="reviewer", head_ref="change", pr_handoff=None, head_repo="acme/repo",
    )
    original = github._read

    def same_repository(path):
        answer = original(path)
        if isinstance(answer, tuple) and isinstance(answer[2], dict) and "head" in answer[2]:
            answer[2]["head"]["repo"]["full_name"] = "acme/repo"
        return answer

    monkeypatch.setattr(github, "_read", same_repository)
    github.collaborators.add("outsider")
    return github


def test_author_of_a_pinned_review_is_asked_again(pinned):
    pinned.failures["author"] = iter([(503, {}, None)])
    assert pinned.verdict() is True
    assert pinned.calls == ["identity", "author", "author"]
    pinned.failures["author"] = repeat((503, {}, None))
    assert pinned.verdict() is None
    assert pinned.unanswered() == "http_503"


def test_an_answer_that_does_not_match_ends_the_retries(github, monkeypatch):
    github.failures["head"] = iter([(503, {}, None), (200, {}, {"sha": "d" * 40})])
    assert github.verdict() is None
    assert github.calls == ["identity", "head", "head"]
    assert not github.unanswered()


def test_a_rate_limit_wait_does_not_outlive_its_answer(github):
    github.failures["author"] = iter([(429, {"Retry-After": "5"}, None), "transport"])
    assert github.verdict() is True
    assert github.clock.waits == [5.0, 3.0]


def test_silence_about_one_pull_request_says_nothing_about_another(github):
    github.failures["identity"] = repeat("transport")
    assert github.verdict() is None
    other = SimpleNamespace(**vars(github.scope) | {"pr_number": 8})
    assert forge.pr_trust_verdict(github.context, other, SimpleNamespace()) is None
    assert github.unanswered()
    assert github_checks.github_trust_unanswered(github.context, "acme/repo", 8) is None


@pytest.mark.parametrize("repository,pull_request", [(None, 7), (["acme/repo"], 7), ("acme/repo", [7]), ("acme/repo", "7")])
def test_malformed_tool_arguments_name_no_pull_request(github, repository, pull_request):
    github.failures["identity"] = repeat("transport")
    assert github.verdict() is None and github.unanswered()
    assert github_checks.github_trust_unanswered(github.context, repository, pull_request) is None


@pytest.mark.parametrize("pinned_review,unanswered,reason", [
    (True, True, "github_unreachable"), (True, False, "inactive_lease"), (False, True, "inactive_lease"),
])
def test_revoked_lease_names_the_unanswered_lookup(github, pinned_review, unanswered, reason):
    scope = SimpleNamespace(**vars(github.scope) | {"pinned_review": pinned_review})
    github.context.ifc_state.pr_checkout_author_trust["scope"] = True
    if unanswered:
        github.failures["identity"] = repeat("transport")
        assert github.verdict() is None
    lease = SimpleNamespace(scope_id="scope", canonical_repo="acme/repo", pr_number=7, is_active=False)
    assert access_control.pr_checkout_lease_attestation(github.context, scope, lease).reason == reason


@pytest.mark.parametrize("failures,head,reads", [(1, HEAD, 2), (9, None, 3)])
def test_live_head_read_is_asked_again(github, failures, head, reads):
    github.failures["identity"] = iter([(503, {}, None)] * failures)
    with github_checks.github_check(None, "acme/repo", 7, wait=True):
        assert forge._live_pr_head(github.client, github.scope, github.context) == head
    assert github.calls == ["identity"] * reads
    assert bool(github.unanswered()) is (head is None)


@pytest.mark.parametrize("read", ["author", "identity"])
def test_a_read_outside_a_check_is_tried_once_as_before(github, read):
    github.failures[read] = repeat((503, {}, None))
    if read == "author":
        assert pollers._github_api_attestation("repos/acme/repo/collaborators/someone", "token") == (503, None)
    else:
        with pytest.raises(forge._GitHubRequestError):
            github.client.get_pull_request_identity("acme/repo", 7)
    assert github.calls == [read] and github.clock.waits == []


@pytest.mark.parametrize("failure", ["transport", (503, {}, None), (429, RATE_LIMITED, None)])
def test_a_write_is_never_sent_twice(github, failure):
    github.failures["identity"] = repeat(failure)
    with github_checks.github_check(github.context, "acme/repo", 7, wait=True):
        with pytest.raises(forge._ContentFreeForgeError):
            github.client._request("POST", "/repos/acme/repo/issues/7/comments", body={"body": "once"})
    assert github.methods == ["POST"]
    assert github.clock.waits == [] and not github.unanswered()


def test_checks_inside_one_check_share_its_time_limit(github):
    github.failures["identity"] = iter([(503, {}, None)] * 2)
    github.failures["head"] = repeat((503, {}, None))
    with github_checks.github_check(None, "Acme/Repo", 7, wait=True):  # As a tool call may spell it.
        assert github.client.get_pull_request_identity("acme/repo", 7).number == 7
        assert github.verdict(wait=None) is None
        assert github.verdict(wait=None) is None  # The limit is used up: one try each.
    assert github.clock.waits == [1.0, 3.0, 1.0, 3.0]
    assert github.calls == ["identity"] * 4 + ["head"] * 3 + ["identity", "head"]


def test_a_check_that_may_not_wait_is_not_held_up_by_one_that_waits(github, monkeypatch):
    """Both need the same author. Nothing pauses while the turn's record of authors is locked."""
    github.failures["author"] = iter([(503, {}, None)])
    pausing, go_on = threading.Event(), threading.Event()
    monkeypatch.setattr(github_checks, "_sleep", lambda _seconds: pausing.set() or go_on.wait(20))
    with ThreadPoolExecutor(2) as threads:
        waiting = threads.submit(github.verdict)
        try:
            assert pausing.wait(20)
            assert threads.submit(github.verdict, wait=None).result(timeout=20) is True
            assert not waiting.done()
        finally:
            go_on.set()
        assert waiting.result(timeout=20) is True
    assert github.calls.count("author") == 2  # The other check's answer served both.


def test_a_check_of_another_pull_request_has_its_own_time_limit(github):
    github.failures["identity"] = repeat((503, {}, None))
    with github_checks.github_check(github.context, "acme/repo", 8, wait=True):
        with pytest.raises(forge._GitHubRequestError):
            github.client.get_pull_request_identity("acme/repo", 8)
        assert github.clock.waits == [1.0, 3.0]
        assert github.verdict() is None
    assert github.clock.waits == [1.0, 3.0] * 2


@pytest.mark.parametrize("number", [None, "7", [7], True])
def test_a_check_of_no_pull_request_changes_nothing(github, number):
    github.failures["author"] = repeat((503, {}, None))
    with github_checks.github_check(github.context, "acme/repo", number, wait=True):
        assert pollers._github_api_attestation("repos/acme/repo/collaborators/someone", "token") == (503, None)
    assert github.calls == ["author"] and not github.context.ifc_state.pr_trust_unanswered


def test_own_push_whose_live_head_stays_unanswered_is_marked(github, monkeypatch):
    """The head moved, and the read that would recognise our own push gets no answer."""
    monkeypatch.setattr(forge, "_scope_binding_misbound", lambda _scope: False)
    github.context.ifc_state.pr_checkout_author_trust["scope"] = True
    github.head_sha = "c" * 40
    github.failures["identity"] = chain([None], repeat((503, {}, None)))
    with pytest.raises(forge.ToolPolicyRefusal, match="withheld: contributor attestation unavailable"):
        forge._trusted_pr_head(SimpleNamespace(context=github.context), github.scope, github.client, "pr_diff")
    assert github.unanswered() == "http_503"


@pytest.mark.parametrize("pinned_review", [False, True])
@pytest.mark.parametrize("read_head", ["", "c" * 40])
def test_a_read_that_named_no_or_another_head_is_refused(pinned, monkeypatch, pinned_review, read_head):
    """``""`` is a read's own verdict. It is not a missing head to look up again."""
    pinned.scope.pinned_review = pinned_review
    monkeypatch.setattr("mimir_cultivate.repository.invalidate_pinned_review", lambda *_: None)
    with pytest.raises(forge.ToolPolicyRefusal, match="moved during the read; nothing was returned"):
        forge._confirm_pr_head(
            pinned.scope, pinned.client, "pr_metadata", HEAD, read_head, context=pinned.context)
