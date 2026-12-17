"""Retained work keeps its producing base and survives recurring event scopes."""

from __future__ import annotations

from dataclasses import replace
from datetime import timedelta
import inspect
import json
import subprocess

import pytest

from mimir import access_control
from mimir.access_control import pr_checkout_lease_attestation
from mimir.git_bootstrap import DEFAULT_USER_EMAIL, DEFAULT_USER_NAME
from mimir.plugins.core import policy_scope
from mimir.plugins.manager import load_plugins
from mimir_cultivate import repository
from mimir_cultivate.policy import RepoReviewState
from tests.lease_attestation_helper import assert_lease_attested
from tests.test_repo_tools import _git, _interrupted_lease, _lineage_turn, _repo_scope_and_state


@pytest.fixture(autouse=True)
def selected_policy():
    with policy_scope(load_plugins(enable="cultivate").policy):
        yield


def _server_git(path, *args):
    return _git(path, "-c", f"user.name={DEFAULT_USER_NAME}",
                "-c", f"user.email={DEFAULT_USER_EMAIL}", *args)


def _merged_repair(tmp_path):
    origin, source, scope, state = _repo_scope_and_state(tmp_path, advance_base=True)
    auth = _lineage_turn(scope, state)
    tools = repository.RepoGitTools(state, auth_context=auth)
    assert tools.execute(repository.GitMerge()).ok
    merged = _git(state.checkout_lease.path, "rev-parse", "HEAD")
    (state.checkout_lease.path / "repair.txt").write_text("server repair\n")
    assert tools.execute(repository.GitCommit(("repair.txt",), "repair")).ok
    lease = state.checkout_lease
    assert lease.head_sha != merged
    assert lease.lineage == {merged: True, lease.head_sha: True}
    assert_lease_attested(auth, scope, lease)
    return origin, source, scope, lease


def _advance_base(source):
    _git(source, "checkout", "main")
    (source / "later-base.txt").write_text("base moved after repair\n")
    _git(source, "add", "later-base.txt")
    _git(source, "commit", "-qm", "advance base again")
    _git(source, "push", "origin", "main")
    return _git(source, "rev-parse", "HEAD")


def _attester(scope, state):
    auth = _lineage_turn(scope, state)

    def attest(lease):
        verdict = pr_checkout_lease_attestation(auth, scope, lease)
        if not verdict.ok:
            raise repository.LeaseAttestationRefusal(verdict.reason, existing=True)

    return auth, attest


@pytest.mark.parametrize("advance_base", [False, True])
def test_lease_rebind_then_creating_scope_recurs(tmp_path, monkeypatch, advance_base):
    origin, source, scope_a, original = _merged_repair(tmp_path)
    if advance_base:
        assert _advance_base(source) != original.base_sha
    scope_b = replace(scope_a, event_type="pr_ci_failure")
    assert scope_a.scope_id != scope_b.scope_id
    monkeypatch.setattr(repository, "_observe_current_pr_head",
                        lambda _: scope_a.observed_head_sha)
    prior = original
    for scope in (scope_b, scope_a):
        state = RepoReviewState(scope)
        auth, attest = _attester(scope, state)
        resumed, candidates = repository.acquire_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=original.lease_root,
            review_state=state, attest_resume=attest,
        )
        assert resumed.path == original.path
        assert resumed.path.name.startswith(scope_a.scope_id[:16] + "-")
        assert resumed.scope_id == scope.scope_id
        assert resumed.recovery_id != prior.recovery_id
        assert resumed.base_sha == original.base_sha
        assert resumed.verified_base_sha == original.verified_base_sha
        assert resumed.lineage == original.lineage
        assert candidates == (original.head_sha,)
        assert _git(resumed.path, "rev-parse", "HEAD") == original.head_sha
        assert _git(origin, "rev-parse", scope.destination_ref) == scope.observed_head_sha
        assert_lease_attested(auth, scope, resumed)  # Also verify persisted metadata.
        raw = json.loads((resumed.path / repository._METADATA).read_text())
        assert raw["base_sha"] == raw["verified_base_sha"] == original.base_sha
        prior = resumed


@pytest.mark.parametrize("invalid", [
    "missing", "malformed", "list", "incomplete", "missing_scope",
    "repo", "pr", "owner", "origin",
])
def test_lease_rebind_prefix_still_refuses_invalid_identity(tmp_path, monkeypatch, invalid):
    if invalid == "owner":
        # A retained repair is independently checked for a matching principal.
        # A published-only checkout exercises the directory-prefix guard itself.
        _, _, scope, state = _repo_scope_and_state(tmp_path)
        lease = state.checkout_lease
    else:
        _, _, scope, lease = _merged_repair(tmp_path)
    metadata = lease.path / repository._METADATA
    raw = json.loads(metadata.read_text())
    raw["scope_id"] = replace(scope, event_type="pr_ci_failure").scope_id
    if invalid == "missing":
        metadata.unlink()
    elif invalid == "malformed":
        metadata.write_text("{")
    elif invalid == "list":
        metadata.write_text("[]")
    else:
        if invalid == "incomplete":
            raw.pop("created_at")
        elif invalid == "missing_scope":
            raw.pop("scope_id")
        else:
            field, value = {
                "repo": ("canonical_repo", "other/repo"),
                "pr": ("pr_number", 8),
                "owner": ("owner", "other-bot"),
                "origin": ("canonical_origin", "https://example.com/other.git"),
            }[invalid]
            raw[field] = value
        metadata.write_text(json.dumps(raw))
    before = metadata.read_bytes() if metadata.exists() else None
    monkeypatch.setattr(repository, "_observe_current_pr_head",
                        lambda _: scope.observed_head_sha)
    error = repository.LeaseAttestationRefusal if invalid == "origin" else RuntimeError
    with pytest.raises(error) as refusal:
        repository.acquire_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=lease.lease_root,
        )
    if invalid == "origin":
        assert refusal.value.reason == "scope_lease_mismatch"
    assert (metadata.read_bytes() if metadata.exists() else None) == before
    assert lease.path.is_dir()


@pytest.mark.parametrize("boundary", ["observed_newer", "live_rewritten"])
@pytest.mark.parametrize("probe_error", [False, True])
def test_lease_rebind_base_bracket_refuses_without_renewal(
    tmp_path, boundary, probe_error,
):
    origin, source, scope, lease = _merged_repair(tmp_path)
    live = _advance_base(source)
    if boundary == "observed_newer":
        scope = replace(scope, observed_base_sha=live)
        rejected = (live, lease.base_sha)
    else:
        live = _git(source, "rev-parse", f"{scope.observed_head_sha}^")
        _git(origin, "update-ref", "refs/heads/main", live)
        rejected = (lease.base_sha, live)
    scope = replace(scope, event_type="pr_ci_failure")
    metadata = lease.path / repository._METADATA
    before = metadata.read_bytes()
    probes = []

    def runner(argv):
        if argv[3:] == ["merge-base", "--is-ancestor", *rejected]:
            probes.append(argv)
            if probe_error:
                return subprocess.CompletedProcess(argv, 128, "", "probe failed")
        return repository._default_runner(argv)

    with pytest.raises(RuntimeError, match="base ancestry check failed|probe failed"):
        repository._rebind_foreign_candidate(
            lease, scope, head=lease.head_sha, ttl=timedelta(hours=2),
            review_state=None, runner=runner,
        )
    assert probes
    assert metadata.read_bytes() == before


def test_lease_rebind_accepts_observed_ancestor_of_recorded_base(tmp_path):
    _, _, scope, lease = _merged_repair(tmp_path)
    older = _git(lease.path, "rev-parse", f"{scope.observed_head_sha}^")
    scope = replace(scope, observed_base_sha=older, event_type="pr_ci_failure")
    state = RepoReviewState(scope)
    auth, attest = _attester(scope, state)
    resumed = repository._rebind_foreign_candidate(
        lease, scope, head=lease.head_sha, ttl=timedelta(hours=2),
        review_state=state, runner=repository._default_runner, attest_resume=attest,
    )
    assert resumed.scope_base_sha == older
    assert resumed.base_sha == resumed.verified_base_sha == lease.base_sha
    assert_lease_attested(auth, scope, resumed)


@pytest.mark.parametrize("kind", ["rebase", "merge"])
@pytest.mark.parametrize("probe_error", [False, True])
def test_lease_rebind_interrupted_observed_base_still_must_precede_live_base(
    tmp_path, monkeypatch, kind, probe_error,
):
    lease, scope, _, _ = _interrupted_lease(tmp_path, monkeypatch, kind=kind)
    # Keep the interrupted target bound to the producing event even though the
    # new event names an unrelated base. Target validation must pass so this
    # regression exercises the independent observed-to-live ancestry guard.
    lease = replace(lease, scope_base_sha=scope.observed_base_sha)
    # The published PR head is on a different branch from the conflicting base.
    scope = replace(scope, observed_base_sha=scope.observed_head_sha)
    metadata = lease.path / repository._METADATA
    metadata.write_text(json.dumps(repository._metadata(lease)))
    before = metadata.read_bytes()
    probes = []

    def runner(argv):
        if argv[3:6] == ["merge-base", "--is-ancestor", scope.observed_base_sha]:
            probes.append(argv)
            if probe_error:
                return subprocess.CompletedProcess(argv, 128, "", "probe failed")
        return repository._default_runner(argv)

    with pytest.raises(RuntimeError, match="base ancestry check failed|probe failed"):
        repository._rebind_foreign_candidate(
            lease, scope, head=lease.head_sha, ttl=timedelta(hours=2),
            review_state=None, runner=runner,
        )
    assert probes
    assert metadata.read_bytes() == before


def test_lease_rebind_does_not_invent_missing_base_verification(tmp_path):
    _, _, scope, lease = _merged_repair(tmp_path)
    lease = replace(lease, verified_base_sha=None)
    metadata = lease.path / repository._METADATA
    metadata.write_text(json.dumps(repository._metadata(lease)))
    resumed = repository._rebind_foreign_candidate(
        lease, replace(scope, event_type="pr_ci_failure"), head=lease.head_sha,
        ttl=timedelta(hours=2), review_state=None, runner=repository._default_runner,
    )
    assert resumed.base_sha == lease.base_sha
    assert resumed.verified_base_sha is None
    assert json.loads(metadata.read_text())["verified_base_sha"] is None


@pytest.mark.parametrize("boundary,reason", [
    ("author", "patch_id_mismatch"),
    ("committer", "commit_identity_mismatch"),
    ("side_merge", "merge_parent_mismatch"),
    ("divergent", "ancestry_failure"),
    ("published_advanced", "ancestry_failure"),
    ("unrecorded", "lineage_commit_mismatch"),
    ("dirty", "dirty"),
    ("interrupted_rebase", "dirty"),
    ("foreign_merge_target", "interrupted"),
])
def test_lease_rebind_unsafe_work_stays_refused(tmp_path, monkeypatch, boundary, reason):
    _, source, scope, lease = _merged_repair(tmp_path)
    scope = replace(scope, event_type="pr_ci_failure")
    if boundary in {"author", "committer", "unrecorded"}:
        (lease.path / "extra.txt").write_text("not a replay of the published PR\n")
        _git(lease.path, "add", "extra.txt")
        author = ("--author=Outsider <outside@example.com>",) if boundary == "author" else ()
        if boundary == "committer":
            _git(lease.path, "-c", "user.name=Outsider", "-c", "user.email=outside@example.com",
                 "commit", "-qm", "extra")
        else:
            _server_git(lease.path, "commit", "-qm", "extra", *author)
    elif boundary == "side_merge":
        _git(lease.path, "checkout", "-b", "side", lease.base_sha)
        (lease.path / "side.txt").write_text("unrelated side work\n")
        _git(lease.path, "add", "side.txt")
        _server_git(lease.path, "commit", "-qm", "side")
        side = _git(lease.path, "rev-parse", "HEAD")
        _git(lease.path, "checkout", scope.head_ref)
        _server_git(lease.path, "merge", "--no-ff", "side", "-m", "side merge")
        lease = replace(lease, lineage={**lease.lineage, side: True})
    elif boundary == "divergent":
        _git(lease.path, "checkout", "-B", scope.head_ref, lease.base_sha)
    elif boundary == "published_advanced":
        _git(source, "checkout", scope.head_ref)
        (source / "published.txt").write_text("new published revision\n")
        _git(source, "add", "published.txt")
        _git(source, "commit", "-qm", "published revision")
        _git(source, "push", "origin", scope.head_ref)
        scope = replace(scope, observed_head_sha=_git(source, "rev-parse", "HEAD"))
    else:
        monkeypatch.setattr(repository, "_lease_turn_id", lambda: "later-turn")
        (lease.path / "tracked.txt").write_text("unfinished repair\n")
        if boundary == "interrupted_rebase":
            # Bound merges are now recoverable; prior-turn rebases still refuse.
            directory = lease.path / ".git/rebase-merge"
            directory.mkdir()
            (directory / "head-name").write_text(f"refs/heads/{scope.head_ref}\n")
            (directory / "orig-head").write_text(lease.head_sha + "\n")
        elif boundary == "foreign_merge_target":
            (lease.path / ".git/MERGE_HEAD").write_text(scope.observed_head_sha + "\n")
        else:
            def unavailable(*_):
                raise OSError("archive unavailable")
            monkeypatch.setattr(repository, "_archive_prior_turn_draft", unavailable)
    head = _git(lease.path, "rev-parse", "HEAD")
    lineage = {**lease.lineage}
    if boundary != "unrecorded":
        lineage[head] = True  # Author/merge validation must independently refuse.
    lease = replace(lease, head_sha=head, lineage=lineage)
    metadata = lease.path / repository._METADATA
    metadata.write_text(json.dumps(repository._metadata(lease)))
    before = metadata.read_bytes()
    state = RepoReviewState(scope)
    _, attest = _attester(scope, state)
    error = {
        "dirty": repository.DirtyPRCheckoutLeaseRefusal,
        "interrupted": repository.InterruptedCheckoutRefusal,
    }.get(reason, repository.LeaseAttestationRefusal)
    with pytest.raises(error) as caught:
        repository._rebind_foreign_candidate(
            lease, scope, head=head, ttl=timedelta(hours=2), review_state=state,
            runner=repository._default_runner, attest_resume=attest,
        )
    if reason == "interrupted":
        assert "interrupted merge target differs from its bound base" in str(caught.value)
    elif reason != "dirty":
        assert caught.value.reason == reason
    assert metadata.read_bytes() == before
    assert state.checkout_lease is None
    assert _git(lease.path, "rev-parse", "HEAD") == head


@pytest.mark.parametrize("guard", [
    "prefix", "prefix_deny_repo", "prefix_deny_pr", "prefix_deny_owner",
    "live_tip", "observed_base", "live_base", "interrupted_only", "interrupted_observed_base",
    "interrupted_merge_observed_base", "merge_target",
])
def test_lease_rebind_guard_mutation_is_killed(tmp_path, monkeypatch, guard):
    # The prefix guard lives in the body behind the #2379 legacy-admission fence.
    function = ("_acquire_pr_checkout_lease_locked" if guard.startswith("prefix")
                else "interrupted_pr_checkout" if guard == "merge_target"
                else "_rebind_foreign_candidate")
    original = getattr(repository, function)
    source = inspect.getsource(original)
    observed_base_bound = "actual_base if interrupted or retained_repair else lease.base_sha.lower()"
    observed_base_probe = f"(scoped_base, {observed_base_bound}),"
    before, after = {
        "prefix": ("path.name.startswith(prefix) and not same_pr",
                   "path.name.startswith(prefix)"),
        **{f"prefix_deny_{field}": ("path.name.startswith(prefix) and not same_pr", "False")
           for field in ("repo", "pr", "owner")},
        "live_tip": ("scope_base_sha=scope.observed_base_sha.lower(),",
                     "scope_base_sha=scope.observed_base_sha.lower(),\n"
                     "        base_sha=actual_base, verified_base_sha=actual_base,"),
        "observed_base": (observed_base_probe, ""),
        "live_base": ("(lease.base_sha.lower(), actual_base),", ""),
        "interrupted_only": (observed_base_bound, "actual_base"),
        "interrupted_observed_base": (observed_base_probe, ""),
        "interrupted_merge_observed_base": (observed_base_probe, ""),
        "merge_target": ("or target not in allowed_targets", ""),
    }[guard]
    assert source.count(before) == 1
    # Use the module globals so the regression's observation patches still apply.
    monkeypatch.setattr(repository, function, original)  # Register restoration.
    exec("from __future__ import annotations\n" + source.replace(before, after), vars(repository))
    if guard == "prefix":
        with pytest.raises(RuntimeError, match="recovery scope mismatch"):
            test_lease_rebind_then_creating_scope_recurs(tmp_path, monkeypatch, False)
    elif guard == "live_tip":
        with pytest.raises(repository.LeaseAttestationRefusal, match="lineage_commit_mismatch"):
            test_lease_rebind_then_creating_scope_recurs(tmp_path, monkeypatch, True)
    else:
        with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
            if guard.startswith("prefix_deny_"):
                test_lease_rebind_prefix_still_refuses_invalid_identity(
                    tmp_path, monkeypatch, guard.removeprefix("prefix_deny_"),
                )
                return
            if guard in {"interrupted_observed_base", "interrupted_merge_observed_base"}:
                test_lease_rebind_interrupted_observed_base_still_must_precede_live_base(
                    tmp_path, monkeypatch,
                    "merge" if guard == "interrupted_merge_observed_base" else "rebase", False,
                )
                return
            if guard == "merge_target":
                test_lease_rebind_unsafe_work_stays_refused(
                    tmp_path, monkeypatch, "foreign_merge_target", "interrupted",
                )
                return
            test_lease_rebind_base_bracket_refuses_without_renewal(
                tmp_path, "live_rewritten" if guard == "live_base" else "observed_newer",
                False,
            )


@pytest.mark.parametrize("function,denial,boundary,reason", [
    ("_lease_has_clean_lineage", "LINEAGE_COMMIT_MISMATCH",
     "unrecorded", "lineage_commit_mismatch"),
    ("_lease_head_is_author_attested", "COMMIT_IDENTITY_MISMATCH",
     "committer", "commit_identity_mismatch"),
    ("_lease_head_is_author_attested", "MERGE_PARENT_MISMATCH",
     "side_merge", "merge_parent_mismatch"),
    ("_lease_head_is_author_attested", "PATCH_ID_MISMATCH",
     "author", "patch_id_mismatch"),
])
def test_lease_rebind_attestation_denial_mutation_is_killed(
    tmp_path, monkeypatch, function, denial, boundary, reason,
):
    original = getattr(access_control, function)
    source = inspect.getsource(original)
    refusal = f"return _lease_refuse(LeaseAttestationReason.{denial})"
    before = refusal
    if denial == "MERGE_PARENT_MISMATCH":
        # This fixture exercises the base-merge denial after the handoff branch.
        before = f"{refusal}\n                continue"
    after = before.replace(refusal, "return True")
    assert source.count(before) == 1
    monkeypatch.setattr(access_control, function, original)
    exec("from __future__ import annotations\n" + source.replace(before, after),
         vars(access_control))
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        test_lease_rebind_unsafe_work_stays_refused(
            tmp_path, monkeypatch, boundary, reason,
        )
