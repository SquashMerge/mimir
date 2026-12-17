"""Published-only disposal does not grant authority over unverified work."""
from __future__ import annotations

import inspect
import json
import subprocess
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from tests.test_pr_checkout_lease import _git, _repo_and_scope
from mimir_cultivate import repository, scheduler
from mimir_cultivate.policy import RepoReviewState


def _handoff(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setattr(scheduler, "active_pr_checkout_lease_paths", lambda: set())
    monkeypatch.setattr(repository, "_pending_pr_checkout_job", lambda _: False)
    # The scope is trusted, but a missing forge observation currently prevents
    # the old foreign-scope resume path, reproducing the retained-lease refusal.
    monkeypatch.setattr(repository, "_observe_current_pr_head", lambda _: None)
    monkeypatch.setattr("mimir.event_logger.log_event_sync", lambda *_a, **_kw: None)
    repo, prior = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    old = repository.create_pr_checkout_lease(prior, owner=prior.principal, lease_root=root)
    scope = replace(prior, event_type="pr_ci_failure")
    assert scope.scope_id != old.scope_id
    assert datetime.now(UTC) < old.expires_at
    return repo, old, scope, root


@pytest.mark.parametrize("resume_observation", [False, True])
def test_clean_retained_lease_new_scope_reclaims_without_notice(
    tmp_path, monkeypatch, resume_observation,
):
    _, old, scope, root = _handoff(tmp_path, monkeypatch)
    if resume_observation:
        monkeypatch.setattr(repository, "_observe_current_pr_head",
                            lambda _: scope.observed_head_sha)
    state = RepoReviewState(scope)

    attested = []

    def attest_candidate(candidate):
        assert candidate.scope_id == scope.scope_id
        assert candidate.path == old.path and candidate is not old
        assert state.checkout_lease is candidate and candidate.is_active
        attested.append(candidate)

    fresh, restored = repository.acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=state,
        attest_resume=attest_candidate,
    )

    assert fresh.path != old.path and not old.path.exists()
    assert fresh.scope_id == scope.scope_id and not fresh.recovered
    assert len(attested) == 1 and attested[0].revoked
    assert fresh.expires_at > old.expires_at
    assert state.checkout_lease is fresh
    assert restored == () and state.checkout_recovery_notices == []
    assert _git(fresh.path, "rev-parse", "HEAD") == scope.observed_head_sha
    bundle, = (root / repository._RECOVERY_DIRECTORY).glob("*.bundle")
    assert scope.observed_head_sha in _git(root, "bundle", "list-heads", str(bundle))
    record = repository._read_recovery_record(bundle, root)
    assert record["lease"]["scope_id"] == old.scope_id
    assert record["consumed"] is True and record["wake_pending"] is False


@pytest.mark.parametrize("expired", [False, True])
@pytest.mark.parametrize("failure", ["refusal", "error"])
def test_clean_retained_attestation_failure_preserves_checkout(
    tmp_path, monkeypatch, expired, failure,
):
    _, old, scope, root = _handoff(tmp_path, monkeypatch)
    metadata = old.path / repository._METADATA
    if expired:
        raw = json.loads(metadata.read_text())
        raw["expires_at"] = (datetime.now(UTC) - timedelta(hours=1)).isoformat()
        metadata.write_text(json.dumps(raw))
    before = metadata.read_bytes()
    state = RepoReviewState(scope)
    candidates = []

    def refuse(candidate):
        assert metadata.read_bytes() == before
        assert state.checkout_lease is candidate and candidate.is_active
        assert not (root / repository._RECOVERY_DIRECTORY).exists()
        candidates.append(candidate)
        if failure == "refusal":
            raise repository.LeaseAttestationRefusal("no_author_trust", existing=True)
        raise RuntimeError("attestation interrupted")

    expected = repository.LeaseAttestationRefusal if failure == "refusal" else RuntimeError
    with pytest.raises(expected, match="no_author_trust|attestation interrupted"):
        repository.acquire_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=root, review_state=state,
            attest_resume=refuse,
        )

    assert len(candidates) == 1 and candidates[0].revoked
    assert state.checkout_lease is None and state.git_expected_head is None
    assert metadata.read_bytes() == before
    assert not (root / repository._RECOVERY_DIRECTORY).exists()


@pytest.mark.parametrize("other_kind", [
    "foreign", "current", "other_owner", "invalid_current", "invalid_rebound_current",
])
def test_clean_retained_handoff_requires_sole_candidate(tmp_path, monkeypatch, other_kind):
    _, old, scope, root = _handoff(tmp_path, monkeypatch)
    other_scope = scope if other_kind in {"current", "invalid_current"} else replace(
        scope, event_type="pr_review_requested",
        principal="other-bot" if other_kind == "other_owner" else scope.principal,
    )
    other = repository.create_pr_checkout_lease(
        other_scope, owner=other_scope.principal, lease_root=root,
    )
    if other_kind in {"invalid_current", "invalid_rebound_current"}:
        metadata = other.path / repository._METADATA
        raw = json.loads(metadata.read_text())
        raw["canonical_repo"] = "other/repo"
        if other_kind == "invalid_rebound_current":
            # A rebind retains its creating scope's directory. Avoid the
            # prefix identity guard so current-scope selection must block
            # reclamation before this candidate's metadata is validated.
            assert not other.path.name.startswith(scope.scope_id[:16] + "-")
            raw["scope_id"] = scope.scope_id
        metadata.write_text(json.dumps(raw))
    state = RepoReviewState(scope)
    with pytest.raises(RuntimeError):
        repository.acquire_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=root, review_state=state,
        )
    assert old.path.exists() and other.path.exists()
    assert not (root / repository._RECOVERY_DIRECTORY).exists()


@pytest.mark.parametrize("kind", ["rebase", "merge"])
def test_clean_retained_handoff_defers_interrupted_checkout(tmp_path, monkeypatch, kind):
    from tests.test_repo_tools import _interrupted_lease

    old, scope, _, _ = _interrupted_lease(tmp_path, monkeypatch, kind=kind)
    monkeypatch.setattr(scheduler, "active_pr_checkout_lease_paths", lambda: set())
    monkeypatch.setattr(repository, "_pending_pr_checkout_job", lambda _: False)
    metadata = (old.path / repository._METADATA).read_bytes()
    head = _git(old.path, "rev-parse", "HEAD")
    status = _git(old.path, "status", "--porcelain=v1")
    if kind == "rebase":
        assert subprocess.run(
            ["git", "-C", str(old.path), "symbolic-ref", "--quiet", "HEAD"],
            capture_output=True,
        ).returncode == 1

    assert not repository._reclaim_clean_retained_candidate(
        old, scope, runner=repository._default_runner,
    )

    assert old.path.exists()
    assert (old.path / repository._METADATA).read_bytes() == metadata
    assert _git(old.path, "rev-parse", "HEAD") == head
    assert _git(old.path, "status", "--porcelain=v1") == status
    assert not (old.lease_root / repository._RECOVERY_DIRECTORY).exists()


def _make_unsafe(old, variant):
    if variant in {"commit", "recorded_commit"}:
        _git(old.path, "commit", "--allow-empty", "-qm", "unpublished")
        if variant == "recorded_commit":
            metadata = old.path / repository._METADATA
            raw = json.loads(metadata.read_text())
            raw["head_sha"] = _git(old.path, "rev-parse", "HEAD")
            metadata.write_text(json.dumps(raw))
    elif variant in {"edit", "index", "untracked", "ignored"}:
        name = "file.txt" if variant in {"edit", "index"} else "draft.txt"
        (old.path / name).write_text("unpublished\n")
        if variant == "index":
            _git(old.path, "add", name)
        elif variant == "ignored":
            (old.path / ".git/info/exclude").write_text("draft.txt\n")
    elif variant in {"MERGE_HEAD", "rebase-merge", "rebase-apply"}:
        path = old.path / ".git" / variant
        if variant == "MERGE_HEAD":
            path.write_text(old.head_sha + "\n")
        else:
            path.mkdir()
            (path / "head-name").write_text(old.destination_ref + "\n")
            (path / "orig-head").write_text(old.head_sha + "\n")


@pytest.mark.parametrize("variant", [
    "commit", "recorded_commit", "edit", "index", "untracked", "ignored",
    "MERGE_HEAD", "rebase-merge", "rebase-apply", "live", "job",
])
def test_unsafe_retained_lease_keeps_refusal_and_notice(tmp_path, monkeypatch, variant):
    _, old, scope, root = _handoff(tmp_path, monkeypatch)
    _make_unsafe(old, variant)
    # Keep the existing dirty-draft refusal, not the separate archival workflow.
    monkeypatch.delenv("MIMIR_HOME")
    if variant == "live":
        monkeypatch.setattr(scheduler, "active_pr_checkout_lease_paths", lambda: {old.path})
    elif variant == "job":
        monkeypatch.setattr(repository, "_pending_pr_checkout_job", lambda _: True)
    metadata = (old.path / repository._METADATA).read_bytes()
    index = (old.path / ".git/index").read_bytes()
    files = {path.name: path.read_bytes() for path in old.path.iterdir() if path.is_file()}
    head = _git(old.path, "rev-parse", "HEAD")
    status = _git(old.path, "status", "--porcelain=v1", "--ignored")
    state = RepoReviewState(scope)

    with pytest.raises(RuntimeError):
        repository.acquire_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=root, review_state=state,
        )

    assert old.path.exists() and state.checkout_lease is None
    assert (old.path / repository._METADATA).read_bytes() == metadata
    assert (old.path / ".git/index").read_bytes() == index
    assert {path.name: path.read_bytes() for path in old.path.iterdir() if path.is_file()} == files
    assert _git(old.path, "rev-parse", "HEAD") == head
    assert _git(old.path, "status", "--porcelain=v1", "--ignored") == status
    notice, = state.checkout_recovery_notices
    assert notice["reason"] == "retained_lease_requires_recovery"
    bundle_id = f"{old.path.name}-{old.recovery_id}"
    assert notice["bundle_id"] == bundle_id
    for detail in (f"{scope.canonical_repo}#{scope.pr_number}", head, old.expires_at.isoformat(),
                   str(old.path), f"mimir cultivate pr-lease recovery restore {bundle_id}"):
        assert detail in notice["message"]
    bundle = root / repository._RECOVERY_DIRECTORY / f"{bundle_id}.bundle"
    if variant == "recorded_commit":
        assert repository._read_recovery_record(bundle, root)["head"] == head
    else:
        assert not bundle.exists()


@pytest.mark.parametrize("boundary", [
    "scope_id", "canonical_repo", "canonical_origin", "source_root", "owner", "pr_number",
    "destination_ref", "branch", "origin", "recorded_head", "published_head",
    "scoped_head", "remote_head", "status_error", "live_race", "job_race", "dirty_race",
    "record_dirty_race",
    "bundle_error",
])
def test_clean_retained_reclaim_fails_closed(tmp_path, monkeypatch, boundary):
    repo, old, scope, root = _handoff(tmp_path, monkeypatch)
    if boundary == "scope_id":
        scope = replace(scope, event_type=old.action_scope.event_type)
    elif boundary in {"canonical_repo", "canonical_origin", "owner", "destination_ref"}:
        old = replace(old, **{boundary: "other"})
    elif boundary == "source_root":
        other = tmp_path / "other"
        other.mkdir()
        old = replace(old, source_root=other)
    elif boundary == "pr_number":
        old = replace(old, pr_number=99)
    elif boundary == "branch":
        _git(old.path, "checkout", "-b", "other")
    elif boundary == "origin":
        other_origin = tmp_path / "other-origin.git"
        _git(repo, "clone", "--bare", scope.canonical_origin, str(other_origin))
        _git(old.path, "remote", "set-url", "origin", str(other_origin))
    elif boundary == "recorded_head":
        old = replace(old, head_sha=scope.observed_base_sha)
    elif boundary == "published_head":
        _git(old.path, "update-ref", repository.PUBLISHED_HEAD_REF, scope.observed_base_sha)
    elif boundary == "scoped_head":
        _git(repo, "commit", "--allow-empty", "-qm", "advanced")
        _git(repo, "push", "origin", scope.destination_ref)
        scope = replace(scope, observed_head_sha=_git(repo, "rev-parse", "HEAD"))
    elif boundary == "remote_head":
        _git(repo, "commit", "--allow-empty", "-qm", "advanced")
        _git(repo, "push", "origin", scope.destination_ref)
    calls = 0

    def active():
        nonlocal calls
        calls += 1
        return {old.path} if boundary == "live_race" and calls > 1 else set()

    monkeypatch.setattr(scheduler, "active_pr_checkout_lease_paths", active)
    pending_calls = 0

    def pending(_):
        nonlocal pending_calls
        pending_calls += 1
        return boundary == "job_race" and pending_calls > 1

    monkeypatch.setattr(repository, "_pending_pr_checkout_job", pending)
    write_record = repository._write_recovery_record

    def write_then_edit(path, record):
        write_record(path, record)
        if boundary == "record_dirty_race" and record["consumed"]:
            (old.path / "file.txt").write_text("edit during manifest write\n")

    monkeypatch.setattr(repository, "_write_recovery_record", write_then_edit)

    def runner(argv):
        if boundary == "status_error" and "status" in argv:
            return subprocess.CompletedProcess(argv, 128, "", "inspection unavailable")
        if boundary == "bundle_error" and "bundle" in argv and "create" in argv:
            return subprocess.CompletedProcess(argv, 1, "", "disk full")
        result = repository._default_runner(argv)
        if boundary == "dirty_race" and "bundle" in argv and "create" in argv:
            (old.path / "file.txt").write_text("concurrent edit\n")
        return result

    metadata = (old.path / repository._METADATA).read_bytes()
    try:
        reclaimed = repository._reclaim_clean_retained_candidate(old, scope, runner=runner)
    except RuntimeError:
        reclaimed = False
    assert not reclaimed
    assert old.path.exists()
    assert (old.path / repository._METADATA).read_bytes() == metadata


# Mutate only in memory, restoring the production function after each case.
_GUARD_MUTATIONS = [
    ("if attest_resume is not None:", "if False:", "refusal", "attestation"),
    ("return not _run(", "return True or _run(", "edit", "unsafe"),
    ('if any((git_dir / name).exists() for name in ("MERGE_HEAD", "rebase-merge", "rebase-apply")):',
     "if False:", "MERGE_HEAD", "unsafe"),
    ('if any((git_dir / name).exists() for name in ("MERGE_HEAD", "rebase-merge", "rebase-apply")):',
     "if False:", "rebase-merge", "unsafe"),
    ('if any((git_dir / name).exists() for name in ("MERGE_HEAD", "rebase-merge", "rebase-apply")):',
     "if False:", "rebase-apply", "unsafe"),
    ("head == lease.head_sha.lower() == published == scope.observed_head_sha.lower()",
     "True", "commit", "unsafe"),
    ("lease.path.resolve() in active()", "False", "live", "unsafe"),
    ("_pending_pr_checkout_job(lease) or not clean()", "not clean()", "job", "unsafe"),
    (" or not clean():", ":", "edit", "unsafe"),
    ("if remote_head != scope.observed_head_sha.lower():", "if False:", "remote_head", "boundary"),
    ("if not clean():", "if False:", "dirty_race", "boundary"),
    ("if not clean():", "if False:", "record_dirty_race", "boundary"),
]
for field in ("canonical_repo", "canonical_origin", "owner", "pr_number", "destination_ref"):
    expression = "scope.principal" if field == "owner" else f"scope.{field}"
    _GUARD_MUTATIONS.append((f"or lease.{field} != {expression}", "", field, "boundary"))
_GUARD_MUTATIONS.extend([
    ("lease.scope_id == scope.scope_id", "False", "scope_id", "boundary"),
    ("or lease.source_root.resolve(strict=True) != Path(scope.canonical_root).resolve(strict=True)",
     "", "source_root", "boundary"),
    ("_retained_branch(lease.path, runner) != scope.head_ref", "False", "branch", "boundary"),
    ('"retained PR checkout has no origin") != scope.canonical_origin',
     '"retained PR checkout has no origin") == None', "origin", "boundary"),
    ("head == lease.head_sha.lower() == published == scope.observed_head_sha.lower()",
     "head == published == scope.observed_head_sha.lower()", "recorded_head", "boundary"),
    ("head == lease.head_sha.lower() == published == scope.observed_head_sha.lower()",
     "head == lease.head_sha.lower() == scope.observed_head_sha.lower()", "published_head", "boundary"),
    ("head == lease.head_sha.lower() == published == scope.observed_head_sha.lower()",
     "head == lease.head_sha.lower() == published", "scoped_head", "boundary"),
])


@pytest.mark.parametrize("before,after,variant,kind", _GUARD_MUTATIONS)
def test_clean_retained_guard_mutant_is_killed(tmp_path, monkeypatch, before, after, variant, kind):
    original = repository._reclaim_clean_retained_candidate
    source = inspect.getsource(original)
    assert before in source
    monkeypatch.setattr(repository, "_reclaim_clean_retained_candidate", original)
    exec("from __future__ import annotations\n" + source.replace(before, after, 1),
         vars(repository))
    with pytest.raises((AssertionError, pytest.fail.Exception)):
        if kind == "unsafe":
            test_unsafe_retained_lease_keeps_refusal_and_notice(tmp_path, monkeypatch, variant)
        elif kind == "attestation":
            test_clean_retained_attestation_failure_preserves_checkout(
                tmp_path, monkeypatch, expired=False, failure=variant,
            )
        else:
            test_clean_retained_reclaim_fails_closed(tmp_path, monkeypatch, variant)


@pytest.mark.parametrize("boundary", ["live_race", "job_race"])
def test_clean_retained_final_liveness_guard_mutant_is_killed(tmp_path, monkeypatch, boundary):
    original = repository._reclaim_tombstone
    before = (
        "if lease.path.resolve(strict=False) in active_paths() or _pending_pr_checkout_job(lease):"
    )
    source = inspect.getsource(original)
    assert before in source
    monkeypatch.setattr(repository, "_reclaim_tombstone", original)
    exec(source.replace(before, "if False:", 1), vars(repository))
    with pytest.raises(AssertionError):
        test_clean_retained_reclaim_fails_closed(tmp_path, monkeypatch, boundary)


@pytest.mark.parametrize("before,after,variant", [
    ("len(retained_pr_paths) == 1", "True", "other_owner"),
    ("and not paths", "", "invalid_rebound_current"),
])
def test_clean_retained_selection_guard_mutant_is_killed(
    tmp_path, monkeypatch, before, after, variant,
):
    # The selection guards live in the body behind the #2379 legacy-admission fence.
    original = repository._acquire_pr_checkout_lease_locked
    source = inspect.getsource(original)
    assert before in source
    monkeypatch.setattr(repository, "_acquire_pr_checkout_lease_locked", original)
    exec("from __future__ import annotations\n" + source.replace(before, after, 1),
         vars(repository))
    with pytest.raises((AssertionError, pytest.fail.Exception)):
        test_clean_retained_handoff_requires_sole_candidate(tmp_path, monkeypatch, variant)
