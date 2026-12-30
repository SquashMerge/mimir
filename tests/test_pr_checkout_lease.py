from __future__ import annotations

import asyncio
import errno
import fcntl
import json
import os
import subprocess
import tarfile
import time
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from types import SimpleNamespace

import pytest

try:
    version("mimir-cultivate")
except PackageNotFoundError:
    pytest.skip("PR checkout leases require installed Cultivate", allow_module_level=True)

from mimir.access_control import (
    CapabilityTier,
    ToolRegistry,
    build_trigger_service_principal,
)
from mimir.models import (
    AuthContext,
    InformationFlowLabels,
    TurnInteractivity,
)
from mimir_cultivate.policy import (
    RepoPRAction, RepoPRActionScope, RepoReviewState, ServerDiscoveredPRStates,
)
from mimir_cultivate.repository import (
    PRCheckoutLease,
    _default_runner,
    _foreign_candidate_head,
    _is_own_unpublished_candidate,
    _retained_candidate_head,
    _preserve_checkout_head,
    _preserve_dirty_worktree,
    _recover_retained_checkout,
    active_pr_checkout_lease_for_path,
    acquire_pr_checkout_lease,
    cleanup_pr_checkout_lease,
    create_pr_checkout_lease,
    reclaim_expired_pr_checkout_leases,
    recover_pr_checkout_lease,
)
from mimir._context import reset_current_turn, set_current_turn
from mimir.readonly_backend import WriteGuardBackend


def _git(cwd: Path, *args: str) -> str:
    result = subprocess.run(
        [
            "git", "-C", str(cwd),
            "-c", "user.name=test", "-c", "user.email=test@example.com",
            *args,
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout.strip()


def _repo_and_scope(tmp_path: Path) -> tuple[Path, RepoPRActionScope]:
    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "-q", "--bare", str(origin)], check=True)
    repo = tmp_path / "source"
    subprocess.run(["git", "clone", "-q", str(origin), str(repo)], check=True)
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "test")
    _git(repo, "checkout", "-q", "-b", "main")
    (repo / "file.txt").write_text("base\n", encoding="utf-8")
    _git(repo, "add", "file.txt")
    _git(repo, "commit", "-q", "-m", "base")
    base_sha = _git(repo, "rev-parse", "HEAD")
    _git(repo, "push", "-q", "origin", "HEAD:main")
    _git(repo, "checkout", "-q", "-b", "worklink/7")
    (repo / "file.txt").write_text("pull request\n", encoding="utf-8")
    _git(repo, "commit", "-qam", "pr")
    head_sha = _git(repo, "rev-parse", "HEAD")
    _git(repo, "push", "-q", "origin", "HEAD:worklink/7")
    return repo, RepoPRActionScope(
        provenance="poller_payload",
        canonical_repo="owner/repo",
        canonical_root=str(repo.resolve()),
        canonical_origin=str(origin),
        principal="mimir-bot",
        event_type="pr_changes_requested_stale",
        allowed_operations=frozenset(action.value for action in RepoPRAction),
        pr_number=7,
        head_repo="owner/repo",
        head_remote="origin",
        destination_ref="refs/heads/worklink/7",
        observed_head_sha=head_sha,
        base_ref="main",
        observed_base_sha=base_sha,
    )


@pytest.mark.parametrize("disposal", ["turn", "expiry"])
def test_pr_remediation_review_fetches_only_exact_pr_ref_and_discards_edits(
    tmp_path, monkeypatch, disposal,
):
    from mimir_cultivate.policy import issue_repo_scope
    from mimir_cultivate.repository import LeaseAttestationRefusal

    _, seed = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    ref = f"refs/pull/{seed.pr_number}/head"
    scope = issue_repo_scope(
        is_remediation=False, pinned_review=True, provenance=seed.provenance,
        canonical_repo=seed.canonical_repo, canonical_root=seed.canonical_root,
        canonical_origin=seed.canonical_origin, principal=seed.principal,
        event_type="pr_review", pr_number=seed.pr_number, head_repo="fork/repo",
        head_remote="origin", destination_ref=seed.destination_ref,
        observed_head_sha=seed.observed_head_sha, base_ref=seed.base_ref,
        observed_base_sha=seed.observed_base_sha, checkout_ref=ref, pull_request_author="contributor",
    )
    state = RepoReviewState(scope)
    remote = Path(seed.canonical_origin)
    # The named branch still matches the scope, but that is not the PR ref.
    _git(remote, "update-ref", ref, seed.observed_base_sha)
    with pytest.raises(RuntimeError, match="fetched head"):
        acquire_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=root, review_state=state,
            review_validator=lambda: True,
        )
    assert state.checkout_lease is None and not list(root.iterdir())

    _git(remote, "update-ref", ref, seed.observed_head_sha)
    for unconfirmed in (None, lambda: False, lambda: None):
        for attached in (None, state):  # Attaching a lease checks it once more.
            with pytest.raises(LeaseAttestationRefusal, match="no_author_trust"):
                acquire_pr_checkout_lease(
                    scope, owner=scope.principal, lease_root=root, review_state=attached,
                    review_validator=unconfirmed,
                )
            assert state.checkout_lease is None and not list(root.iterdir())
    lease, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=state,
        review_validator=lambda: True,
    )
    assert candidates == () and lease.is_active
    (lease.path / "file.txt").write_text("disposable edit\n")
    assert not lease.is_active
    if disposal == "turn":
        assert cleanup_pr_checkout_lease(lease, review_state=state)
    else:
        [result] = reclaim_expired_pr_checkout_leases(
            root, now=lease.expires_at + timedelta(seconds=1), event_logger=lambda *_a, **_kw: None,
        )
        assert result.reclaimed and result.recovery_bundle is None, result
    assert not list(root.iterdir())
    assert not (home / "state/pr-lease-drafts").exists()


def test_a_validator_that_says_no_refuses_an_unpinned_checkout_too(tmp_path):
    """No caller gives an unpinned scope a validator today; one that does is obeyed."""
    from mimir_cultivate.repository import LeaseAttestationRefusal, _create_pr_checkout_lease_locked

    _, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    assert not scope.pinned_review

    def create(validator):
        return _create_pr_checkout_lease_locked(
            scope, owner=scope.principal, lease_root=root, ttl=timedelta(hours=2), review_state=None,
            runner=_default_runner, review_validator=validator,
        )

    for unconfirmed in (lambda: False, lambda: None):
        with pytest.raises(LeaseAttestationRefusal, match="no_author_trust"):
            create(unconfirmed)
        assert not list(root.iterdir())
    assert create(None).is_active


@pytest.mark.usefixtures("selected_tracked_file_policy")
def test_pr_remediation_review_typed_fetch_checks_the_published_ref(tmp_path):
    from mimir_cultivate import repository
    from mimir_cultivate.policy import issue_repo_scope

    _, seed = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    remote = Path(seed.canonical_origin)
    ref = f"refs/pull/{seed.pr_number}/head"
    _git(remote, "update-ref", ref, seed.observed_head_sha)
    scope = issue_repo_scope(
        is_remediation=False, pinned_review=True, provenance=seed.provenance,
        canonical_repo=seed.canonical_repo, canonical_root=seed.canonical_root,
        canonical_origin=seed.canonical_origin, principal=seed.principal,
        event_type="pr_review", pr_number=seed.pr_number, head_repo="fork/repo",
        head_remote="origin", destination_ref=seed.destination_ref,
        observed_head_sha=seed.observed_head_sha, base_ref=seed.base_ref,
        observed_base_sha=seed.observed_base_sha, checkout_ref=ref, pull_request_author="contributor",
    )
    state = RepoReviewState(scope)
    lease, _ = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=state, review_validator=lambda: True,
    )
    git = repository.RepoGitTools(state)
    assert git.execute(repository.GitFetch()).ok
    _git(remote, "update-ref", ref, seed.observed_base_sha)
    with pytest.raises(repository.GitRefusal, match="PR head advanced"):
        git.execute(repository.GitFetch())
    assert lease.revoked and state.checkout_lease is None
    assert _git(lease.path, "rev-parse", "HEAD") == seed.observed_head_sha
    assert cleanup_pr_checkout_lease(lease, review_state=state)
    assert state.detached_review_lease is None


@pytest.fixture
def pr_remediation_admission(tmp_path, monkeypatch):
    from mimir_cultivate.worklink import pr_ownership as ownership

    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "leases"
    root.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(root))
    _, original = _repo_and_scope(tmp_path)
    scope = replace(original, event_type="pr_mergeability_rebase")

    def submit():
        return ownership.admit_or_attach(
            home, scope.canonical_repo, scope.pr_number, head_repo=scope.head_repo,
            head_ref=scope.destination_ref, delivery_id="review",
            order={"head_sha": scope.observed_head_sha}, expires=int(time.time()) + 120,
        )

    def arm():
        return ownership.try_arm_pr(
            home, scope.canonical_repo, scope.pr_number,
            claims=SimpleNamespace(_active_worklink_lock_ids=lambda **_: set(), _list_issue_ids=lambda _: []), cap=2,
            controller_identity={"pid": 10, "start_ticks": 20},
        )

    return scope, root, submit, arm


def test_pr_remediation_legacy_lease_wins_then_only_the_existing_writer_drains(
    pr_remediation_admission, monkeypatch,
):
    from mimir import access_control, repo_test_jobs
    from mimir_cultivate import repository
    from mimir_cultivate.policy import RepoPRScopeRegistry
    from mimir_cultivate.worklink.pr_ownership import PRControlError

    scope, root, submit, arm = pr_remediation_admission
    state = RepoReviewState(scope)
    lease, _ = acquire_pr_checkout_lease(scope, owner=scope.principal, review_state=state,
                                         ttl=timedelta(minutes=20))
    assert submit() == "queued"
    with repository.hold_pr_checkout_lease(lease):
        assert arm() is None  # Kernel exclusion also covers an in-progress handler.
    assert arm() is None  # The active lease still owns cached authority between calls.
    with pytest.raises(PRControlError, match="new legacy write checkout"):
        acquire_pr_checkout_lease(scope, owner=scope.principal)
    with pytest.raises(PRControlError, match="new legacy write checkout"):
        recover_pr_checkout_lease(lease.path, scope, owner=scope.principal)
    assert active_pr_checkout_lease_for_path(lease.path / "file.txt").recovery_id == lease.recovery_id

    auth = AuthContext(
        principal=scope.principal, canonical_principal=scope.principal, roles=("owner",), event_ingress=None,
        trigger="operator", channel_id=None, interactivity=TurnInteractivity.INTERACTIVE,
        repo_pr_scope_registry=RepoPRScopeRegistry((state,)),
    )
    runtime = SimpleNamespace(context=auth)
    monkeypatch.setattr(access_control, "pr_checkout_lease_attestation", lambda *_: SimpleNamespace(ok=True))
    events = []
    monkeypatch.setattr("mimir.event_logger.log_event_sync", lambda event, **_: events.append(event))
    identity = (str(lease.path), lease.recovery_id)
    auth.ifc_state.framework_pr_checkouts[scope.scope_id] = (identity, ())
    cached = repository.checkout_scoped_pr(scope.canonical_repo, scope.pr_number, runtime)
    assert cached["status"] == "resumed" and cached["path"] == str(lease.path)

    # Simulate the host-issued continuation, not an editable recovery record.
    auth.ifc_state.framework_pr_checkouts.clear()
    binding = access_control.RepoTestGrantBinding(
        scope, scope.allowed_operations, identity, scope.observed_head_sha,
        scope.observed_head_sha, lease.last_turn_id, None,
    )
    jobs = repo_test_jobs.RepoTestJobRegistry(root.parent / "repo-test-jobs", lambda _: None)
    jobs.jobs["rt_test"] = repo_test_jobs.RepoTestJob(
        {"job_id": "rt_test", "repository": scope.canonical_repo, "pull_request": scope.pr_number},
        grant_binding=binding,
    )
    monkeypatch.setattr(repo_test_jobs, "get_registry", lambda: jobs)
    runtime.context = replace(auth, scoped_pr_grants=SimpleNamespace(
        repo_test_continuation=binding,
        _protocols={scope.owner: SimpleNamespace(live_lease=lambda *_: lease)},
    ))
    earlier_expiry = lease.expires_at
    assert arm() is None
    completed = repository.checkout_scoped_pr(scope.canonical_repo, scope.pr_number, runtime)
    assert completed["status"] == "resumed" and completed["path"] == str(lease.path)
    assert lease.expires_at > earlier_expiry and jobs.jobs["rt_test"].grant_binding is None
    assert "pr_checkout_lease_completion_handoff" in events
    assert cleanup_pr_checkout_lease(lease, base_ref=scope.base_ref, review_state=state)
    assert active_pr_checkout_lease_for_path(lease.path / "file.txt") is None
    assert arm()["phase"] == "running"
    assert not list(root.iterdir())


def test_pr_remediation_queued_owner_wins_before_checkout_and_review_is_exempt(pr_remediation_admission):
    from mimir_cultivate.worklink.pr_ownership import PRControlError

    scope, root, submit, arm = pr_remediation_admission
    assert submit() == "queued"
    with pytest.raises(PRControlError, match="new legacy write checkout"):
        create_pr_checkout_lease(scope, owner=scope.principal)
    with pytest.raises(PRControlError, match="new legacy write checkout"):
        acquire_pr_checkout_lease(scope, owner=scope.principal)
    assert not list(root.iterdir())

    review = replace(scope, event_type="pr_opened", allowed_operations=frozenset({
        RepoPRAction.CHECKOUT.value, RepoPRAction.PR_REVIEW.value,
    }))
    review_lease, _ = acquire_pr_checkout_lease(review, owner=review.principal)
    assert review_lease.review_only
    assert _git(review_lease.path, "rev-parse", "HEAD") == scope.observed_head_sha
    assert arm()["phase"] == "running"  # This lease cannot supply legacy write authority.
    with pytest.raises(PRControlError, match="new legacy write checkout"):
        acquire_pr_checkout_lease(scope, owner=scope.principal)


def test_pr_remediation_cached_drain_distinguishes_contention_from_stale_identity(pr_remediation_admission, monkeypatch):
    import fcntl
    import os

    from mimir import access_control
    from mimir_cultivate import repository
    from mimir_cultivate.policy import RepoPRScopeRegistry

    scope, root, submit, _ = pr_remediation_admission
    state = RepoReviewState(scope)
    lease = create_pr_checkout_lease(scope, owner=scope.principal, review_state=state)
    assert submit() == "queued"
    auth = replace(_recovery_auth(scope, state), repo_pr_scope_registry=RepoPRScopeRegistry((state,)))
    runtime = SimpleNamespace(context=auth)
    identity = (str(lease.path), lease.recovery_id)
    auth.ifc_state.framework_pr_checkouts[scope.scope_id] = (identity, ())
    monkeypatch.setattr(access_control, "pr_checkout_lease_attestation", lambda *_: SimpleNamespace(ok=True))

    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        with pytest.raises(RuntimeError, match="lease root is busy"):
            repository.checkout_scoped_pr(scope.canonical_repo, scope.pr_number, runtime)
        assert state.checkout_lease is lease and not lease.revoked
        assert scope.scope_id in auth.ifc_state.framework_pr_checkouts
    finally:
        os.close(fd)

    metadata = lease.path / repository._METADATA
    metadata.write_text(json.dumps({**json.loads(metadata.read_text()), "recovery_id": "f" * 32}))
    with pytest.raises(repository.LeaseAttestationRefusal, match="checkout_state_mismatch"):
        repository.checkout_scoped_pr(scope.canonical_repo, scope.pr_number, runtime)
    assert lease.revoked and state.checkout_lease is None
    assert scope.scope_id not in auth.ifc_state.framework_pr_checkouts


@pytest.mark.usefixtures("selected_tracked_file_policy")
@pytest.mark.parametrize("queued", [False, True])
def test_pr_remediation_verified_restore_ignores_review_lease_and_respects_queue(tmp_path, monkeypatch, queued):
    from mimir_cultivate import repository
    from mimir_cultivate.worklink import pr_ownership as ownership

    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    _, scope, root, bundle, head = _reclaimed_repair(tmp_path)
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(root))
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    review = replace(scope, allowed_operations=frozenset({RepoPRAction.CHECKOUT.value, RepoPRAction.PR_REVIEW.value}))
    review_lease = create_pr_checkout_lease(review, owner=review.principal, lease_root=root)
    monkeypatch.setattr("mimir_cultivate.forge._client", lambda *_: object())
    monkeypatch.setattr("mimir_cultivate.forge.pr_trust_verdict", lambda *_: True)
    if queued:
        assert ownership.admit_or_attach(
            home, scope.canonical_repo, scope.pr_number, head_repo=scope.head_repo, head_ref=scope.destination_ref,
            delivery_id="review", order={"head_sha": scope.observed_head_sha}, expires=int(time.time()) + 60,
        ) == "queued"
        with pytest.raises(RuntimeError, match="new legacy write checkout"):
            repository.restore_pr_lease_recovery(bundle.stem)
        assert not json.loads(bundle.with_suffix(".json").read_text())["consumed"]
        assert _git(lease.path, "rev-parse", "HEAD") == scope.observed_head_sha
    else:
        result = repository.restore_pr_lease_recovery(bundle.stem)
        assert result["status"] == "restored" and result["path"] == str(lease.path)
        assert _git(lease.path, "rev-parse", "HEAD") == head
    assert _git(review_lease.path, "rev-parse", "HEAD") == scope.observed_head_sha


@pytest.mark.parametrize("queued", [False, True])
def test_pr_remediation_maintenance_drains_without_reminting_over_queue(pr_remediation_admission, queued):
    from mimir_cultivate import repository

    scope, _, submit, arm = pr_remediation_admission
    source = Path(scope.canonical_root)
    _git(source, "checkout", "main")
    _git(source, "commit", "--allow-empty", "-qm", "advance base")
    _git(source, "push", "origin", "main")
    scope = replace(scope, observed_base_sha=_git(source, "rev-parse", "HEAD"))
    state = RepoReviewState(scope)
    lease = create_pr_checkout_lease(scope, owner=scope.principal)
    _git(lease.path, "merge", "--no-ff", "--no-edit", scope.observed_base_sha)
    lease = replace(lease, head_sha=_git(lease.path, "rev-parse", "HEAD"))
    (lease.path / repository._METADATA).write_text(json.dumps(repository._metadata(lease)))
    state.attach_checkout_lease(lease)
    if queued:
        assert submit() == "queued"
    assert cleanup_pr_checkout_lease(lease, review_state=state, maintenance_only=True)
    assert not lease.path.exists()
    if queued:
        assert state.checkout_lease is None
        assert arm()["phase"] == "running"
    else:
        fresh = state.checkout_lease
        assert fresh.recovery_id != lease.recovery_id and fresh.head_sha == scope.observed_head_sha


def test_pr_checkout_lease_checks_out_exact_authorized_head_and_recovers(tmp_path: Path) -> None:
    repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    state = RepoReviewState(scope)

    lease = create_pr_checkout_lease(
        scope, owner="mimir-bot", lease_root=lease_root, review_state=state,
    )

    assert lease.path.parent == lease_root.resolve()
    assert lease.path != repo
    assert lease.destination_ref == scope.destination_ref
    assert lease.scope_base_sha == scope.observed_base_sha
    assert lease.base_sha == scope.observed_base_sha
    assert _git(lease.path, "rev-parse", "HEAD") == scope.observed_head_sha
    assert state.root == str(lease.path)
    assert state.checkout_lease is lease
    recovered = recover_pr_checkout_lease(
        lease.path, scope, owner="mimir-bot", lease_root=lease_root, review_state=state,
    )
    assert recovered.recovered is True
    assert recovered.scope_id == scope.scope_id

    assert cleanup_pr_checkout_lease(recovered, review_state=state) is True
    assert cleanup_pr_checkout_lease(recovered, review_state=state) is False
    assert state.checkout_lease is None


@pytest.mark.parametrize("reuse", ["acquire", "recover"])
def test_unexpired_lease_renews_on_new_turn_with_injected_clock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reuse: str,
) -> None:
    from mimir_cultivate import repository as leases

    _repo, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    ttl = timedelta(hours=2)
    start = datetime.now(UTC)

    class Clock(datetime):
        current = start

        @classmethod
        def now(cls, tz=None):
            return cls.current.astimezone(tz) if tz else cls.current.replace(tzinfo=None)

    monkeypatch.setattr(leases, "datetime", Clock)
    first = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root, ttl=ttl)
    assert first.expires_at == start + ttl
    Clock.current = start + timedelta(minutes=90)
    state = RepoReviewState(scope)
    if reuse == "acquire":
        renewed, _ = acquire_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=root, ttl=ttl, review_state=state,
        )
    else:
        renewed = recover_pr_checkout_lease(
            first.path, scope, owner=scope.principal, lease_root=root,
            ttl=ttl, review_state=state,
        )
    assert renewed.expires_at >= Clock.current + ttl
    assert state.checkout_lease is renewed
    metadata = json.loads((first.path / ".git" / "mimir-pr-checkout-lease.json").read_text())
    assert datetime.fromisoformat(metadata["expires_at"]) == renewed.expires_at
    Clock.current = renewed.expires_at - timedelta(seconds=1)
    assert renewed.is_active
    Clock.current = renewed.expires_at
    assert not renewed.is_active


def test_unused_lease_expires_without_renewal(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from mimir_cultivate import repository as leases

    _repo, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    start = datetime.now(UTC)

    class Clock(datetime):
        current = start

        @classmethod
        def now(cls, tz=None):
            return cls.current.astimezone(tz) if tz else cls.current.replace(tzinfo=None)

    monkeypatch.setattr(leases, "datetime", Clock)
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    assert lease.expires_at == start + timedelta(hours=2)
    Clock.current = lease.expires_at
    assert not lease.is_active
    with pytest.raises(RuntimeError, match="expired"):
        recover_pr_checkout_lease(lease.path, scope, owner=scope.principal, lease_root=root)


@pytest.mark.parametrize("boundary", [
    "active", "pending", "identity", "head", "archive", "race", "remote_stale", "ancestry_error",
])
def test_changed_base_reclaim_preserves_unsafe_candidates(tmp_path, monkeypatch, boundary):
    from mimir_cultivate import repository, scheduler

    repo, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    (lease.path / "repair.txt").write_text("unpublished\n")
    _git(lease.path, "add", ".")
    _git(lease.path, "commit", "-qm", "retained repair")
    head = _git(lease.path, "rev-parse", "HEAD")
    requested_head = head
    if boundary == "head":
        (lease.path / "repair.txt").write_text("concurrent later commit\n")
        _git(lease.path, "commit", "-qam", "another local commit")
        head = _git(lease.path, "rev-parse", "HEAD")
    new_scope = replace(scope, observed_base_sha="b" * 40)
    before = (lease.path / repository._METADATA).read_bytes()
    calls = 0

    def active():
        nonlocal calls
        calls += 1
        return {lease.path} if boundary == "active" or (boundary == "race" and calls > 1) else set()

    monkeypatch.setattr(scheduler, "active_pr_checkout_lease_paths", active)
    monkeypatch.setattr(repository, "_pending_pr_checkout_job", lambda _: boundary == "pending")
    if boundary == "identity":
        lease = replace(lease, owner="another-principal")
    if boundary == "archive":
        def fail_archive(*_args, **_kwargs):
            raise RuntimeError("archive unavailable")
        monkeypatch.setattr(repository, "_preserve_dirty_worktree", fail_archive)
    if boundary == "remote_stale":
        (repo / "new.txt").write_text("new published head\n")
        _git(repo, "add", ".")
        _git(repo, "commit", "-qm", "new publication")
        _git(repo, "push", "origin", scope.destination_ref)
    def runner(argv):
        if boundary == "ancestry_error" and "merge-base" in argv:
            return subprocess.CompletedProcess(argv, 128, "", "inspection failed")
        return repository._default_runner(argv)
    with pytest.raises(RuntimeError):
        repository._reclaim_changed_base_candidate(
            lease, new_scope, requested_head,
            runner=runner, notices=[],
        )
    assert lease.path.exists()
    assert (lease.path / repository._METADATA).read_bytes() == before
    assert _git(lease.path, "rev-parse", "HEAD") == head
    if boundary in {"active", "pending", "identity", "head", "ancestry_error", "remote_stale"}:
        assert not (root / repository._RECOVERY_DIRECTORY).exists()


def test_changed_base_reclaim_keeps_index_dirty_untracked_and_ignored_work(tmp_path, monkeypatch):
    from mimir_cultivate import repository

    _, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    (lease.path / "repair.txt").write_text("unpublished commit\n")
    _git(lease.path, "add", ".")
    _git(lease.path, "commit", "-qm", "repair")
    head = _git(lease.path, "rev-parse", "HEAD")
    (lease.path / "file.txt").write_text("staged\n")
    _git(lease.path, "add", "file.txt")
    index = (lease.path / ".git/index").read_bytes()
    (lease.path / "file.txt").write_text("unstaged\n")
    (lease.path / "untracked.txt").write_text("untracked\n")
    (lease.path / ".git/info/exclude").write_text("ignored.txt\n")
    (lease.path / "ignored.txt").write_text("ignored\n")
    notices = []
    assert repository._reclaim_changed_base_candidate(
        lease, replace(scope, observed_base_sha="b" * 40), head,
        runner=repository._default_runner, notices=notices,
    )
    assert not lease.path.exists()
    bundle = Path(notices[0]["bundle"])
    assert head in _git(root, "bundle", "list-heads", str(bundle))
    with tarfile.open(bundle.with_suffix(".checkout.tar.gz")) as archive:
        for name, contents in (
            (".git/index", index), ("file.txt", b"unstaged\n"),
            ("untracked.txt", b"untracked\n"), ("ignored.txt", b"ignored\n"),
        ):
            assert archive.extractfile(f"worktree/{name}").read() == contents
    record = repository._read_recovery_record(bundle, root)
    assert record["wake_pending"] is True
    assert record["lease"]["scope_id"] == scope.scope_id


def test_second_attempt_resumes_unpushed_commit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    first = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=lease_root)
    (first.path / "fix.txt").write_text("retained fix\n", encoding="utf-8")
    _git(first.path, "add", "fix.txt")
    _git(first.path, "commit", "-q", "-m", "retained fix")
    fix_head = _git(first.path, "rev-parse", "HEAD")
    state = RepoReviewState(scope)
    events: list[tuple[str, dict[str, object]]] = []
    monkeypatch.setattr(
        "mimir.event_logger.log_event_sync",
        lambda kind, **fields: events.append((kind, fields)),
    )

    resumed, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=lease_root, review_state=state,
    )

    assert resumed.path == first.path
    assert resumed.recovered is True
    assert candidates == (fix_head,)
    assert state.checkout_lease is resumed
    assert state.git_expected_head == fix_head
    assert len([path for path in lease_root.iterdir() if path.is_dir()]) == 1
    assert events[-1] == (
        "pr_checkout_lease_acquired",
        {
            "repository": scope.canonical_repo,
            "pull_request": scope.pr_number,
            "scope_id": scope.scope_id,
            "head_sha": _git(resumed.path, "rev-parse", "HEAD"),
            "path": str(resumed.path),
            "owner": scope.principal,
            "acquisition": "resume",
        },
    )


@pytest.mark.parametrize("work_kind", ["uncommitted", "committed"])
def test_later_turn_reuses_same_pr_fast_forward_candidate(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    work_kind: str,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    earlier_scope = replace(scope, event_type="pr_review_requested")
    earlier = create_pr_checkout_lease(
        earlier_scope, owner=earlier_scope.principal, lease_root=lease_root,
    )
    (earlier.path / "fix.txt").write_text("same PR fix\n", encoding="utf-8")
    if work_kind == "committed":
        _git(earlier.path, "add", "fix.txt")
        _git(earlier.path, "commit", "-q", "-m", "same PR fix")
    candidate_head = _git(earlier.path, "rev-parse", "HEAD")
    state = RepoReviewState(scope)
    monkeypatch.setattr(
        "mimir_cultivate.repository._observe_current_pr_head",
        lambda _scope: scope.observed_head_sha,
    )

    if work_kind == "uncommitted":
        monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
        monkeypatch.setattr("mimir.event_logger.log_event_sync", lambda *_a, **_kw: None)
        resumed, _ = acquire_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=lease_root, review_state=state,
        )
        assert state.checkout_lease is resumed
        assert not (resumed.path / "fix.txt").exists()
        notice, = state.checkout_recovery_notices
        import tarfile
        with tarfile.open(Path(notice["artifact"]) / "untracked.tar") as archive:
            assert archive.extractfile("fix.txt").read() == b"same PR fix\n"
        return

    resumed, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=lease_root, review_state=state,
    )

    assert resumed.path == earlier.path
    assert resumed.scope_id == scope.scope_id
    assert resumed.recovered is True
    assert candidates == ((candidate_head,) if work_kind == "committed" else ())
    assert state.checkout_lease is resumed
    assert state.git_expected_head == candidate_head
    assert (resumed.path / "fix.txt").read_text(encoding="utf-8") == "same PR fix\n"


def test_later_turn_refuses_same_pr_candidate_from_another_source_root(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    earlier = create_pr_checkout_lease(
        replace(scope, event_type="pr_review_requested"),
        owner=scope.principal, lease_root=lease_root,
    )
    other_source = tmp_path / "other-source"
    other_source.mkdir()
    metadata_path = earlier.path / ".git/mimir-pr-checkout-lease.json"
    metadata = json.loads(metadata_path.read_text())
    metadata["source_root"] = str(other_source)
    metadata_path.write_text(json.dumps(metadata))
    original_metadata = metadata_path.read_bytes()
    monkeypatch.setattr(
        "mimir_cultivate.repository._observe_current_pr_head",
        lambda _scope: scope.observed_head_sha,
    )

    with pytest.raises(RuntimeError, match="include another scope"):
        acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=lease_root)

    assert earlier.path.is_dir()
    assert metadata_path.read_bytes() == original_metadata


@pytest.mark.parametrize(
    "field", ["canonical_repo", "canonical_origin", "source_root", "owner", "pr_number", "destination_ref"],
)
def test_foreign_candidate_identity_boundary(tmp_path: Path, field: str) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    other_source = tmp_path / "other-source"
    other_source.mkdir()
    values = {
        "canonical_repo": "other/repo",
        "canonical_origin": "https://example.com/other.git",
        "source_root": other_source,
        "owner": "other-bot",
        "pr_number": scope.pr_number + 1,
        "destination_ref": "refs/heads/other",
    }
    mismatched = replace(lease, **{field: values[field]})

    def runner(args):
        return subprocess.run(args, capture_output=True, text=True, check=False)

    assert _foreign_candidate_head(
        mismatched, scope, owner=scope.principal, runner=runner,
    ) == (scope.observed_head_sha, False)


@pytest.mark.parametrize("path", ["foreign", "exact"])
@pytest.mark.parametrize("field", ["origin", "branch"])
def test_recovery_runtime_identity(tmp_path: Path, path: str, field: str) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)

    def runner(args):
        if field == "origin" and "remote.origin.url" in args:
            return subprocess.CompletedProcess(args, 0, "https://example.com/other.git", "")
        if field == "branch" and "symbolic-ref" in args:
            return subprocess.CompletedProcess(args, 0, "other", "")
        return subprocess.run(args, capture_output=True, text=True, check=False)

    if path == "foreign":
        assert _foreign_candidate_head(
            lease, scope, owner=scope.principal, runner=runner,
        ) == (scope.observed_head_sha, False)
    else:
        with pytest.raises(RuntimeError, match="identity mismatch"):
            recover_pr_checkout_lease(
                lease.path, scope, owner=scope.principal, lease_root=root, runner=runner,
            )


@pytest.mark.parametrize("entry", ["acquire", "recover", "retained"])
def test_exact_recovery_metadata_boundary(tmp_path: Path, entry: str) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    metadata_path = lease.path / ".git/mimir-pr-checkout-lease.json"
    metadata = json.loads(metadata_path.read_text())
    metadata["owner"] = "other-bot"
    metadata_path.write_text(json.dumps(metadata))
    original_metadata = metadata_path.read_bytes()
    with pytest.raises(RuntimeError, match="scope mismatch"):
        if entry == "acquire":
            acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
        elif entry == "retained":
            _retained_candidate_head(
                lease.path, scope, owner=scope.principal, root=root,
                runner=lambda args: subprocess.run(args, capture_output=True, text=True, check=False),
            )
        else:
            recover_pr_checkout_lease(lease.path, scope, owner=scope.principal, lease_root=root)
    assert metadata_path.read_bytes() == original_metadata


@pytest.mark.parametrize("publication", ["HEAD~1", 123])
def test_recovery_refuses_malformed_repair_publication(tmp_path: Path, publication: object) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    metadata_path = lease.path / ".git/mimir-pr-checkout-lease.json"
    metadata = json.loads(metadata_path.read_text())
    metadata["repair_publication_sha"] = publication
    metadata_path.write_text(json.dumps(metadata))
    before = metadata_path.read_bytes()

    with pytest.raises(RuntimeError, match="PR checkout lease recovery metadata is invalid") as refusal:
        recover_pr_checkout_lease(lease.path, scope, owner=scope.principal, lease_root=root)
    assert isinstance(refusal.value.__cause__, ValueError)
    assert str(refusal.value.__cause__) == "invalid retained PR repair publication"
    assert metadata_path.read_bytes() == before


def test_live_scoped_lease_refuses_repair_publication_metadata_drift(tmp_path: Path, monkeypatch) -> None:
    from mimir_cultivate.policy import _live_scoped_pr_lease

    _repo, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(root))
    state = RepoReviewState(scope)
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    lease = replace(lease, repair_publication_sha=scope.observed_head_sha)
    state.attach_checkout_lease(lease)
    metadata_path = lease.path / ".git/mimir-pr-checkout-lease.json"
    metadata = json.loads(metadata_path.read_text())
    metadata["repair_publication_sha"] = scope.observed_head_sha
    metadata_path.write_text(json.dumps(metadata))
    assert _live_scoped_pr_lease(scope, state) is lease

    metadata["repair_publication_sha"] = scope.observed_base_sha
    assert metadata["repair_publication_sha"] != lease.repair_publication_sha
    metadata_path.write_text(json.dumps(metadata))
    diagnostics = []
    assert _live_scoped_pr_lease(scope, state, diagnostics=diagnostics) is None
    assert diagnostics == ["lease metadata identity differs from attached lease"]


@pytest.mark.parametrize(
    "control", [None, "equivalent", "edited_patch", "forge_stale", "remote_stale", "origin", "branch", "destination"],
)
def test_later_turn_retires_rebased_candidate_and_preserves_added_fix(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    control: str | None,
) -> None:
    repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    earlier_scope = replace(scope, event_type="pr_review_requested")
    earlier = create_pr_checkout_lease(
        earlier_scope, owner=earlier_scope.principal, lease_root=lease_root,
    )
    _git(repo, "checkout", "-q", "main")
    (repo / "base-update.txt").write_text("new base\n", encoding="utf-8")
    _git(repo, "add", "base-update.txt")
    _git(repo, "commit", "-q", "-m", "advance base")
    advanced_base = _git(repo, "rev-parse", "HEAD")
    _git(repo, "push", "-q", "origin", "HEAD:main")
    _git(earlier.path, "fetch", "-q", "origin", "main")
    _git(earlier.path, "rebase", "origin/main")
    if control == "edited_patch":
        (earlier.path / "file.txt").write_text("corrected PR patch\n", encoding="utf-8")
        _git(earlier.path, "commit", "--amend", "-qam", "correct published patch")
    if control != "equivalent":
        (earlier.path / "fix.txt").write_text("additional fix\n", encoding="utf-8")
        _git(earlier.path, "add", "fix.txt")
        _git(earlier.path, "commit", "-q", "-m", "additional fix after rebase")
    rebased_head = _git(earlier.path, "rev-parse", "HEAD")
    current_scope = replace(
        scope, observed_base_sha=advanced_base,
    )
    assert current_scope.scope_id != earlier_scope.scope_id
    assert subprocess.run(
        ["git", "-C", str(earlier.path), "merge-base", "--is-ancestor",
         scope.observed_head_sha, rebased_head],
        capture_output=True, check=False,
    ).returncode == 1
    if control == "forge_stale":
        current_scope = replace(current_scope, observed_head_sha="f" * 40)
    elif control == "remote_stale":
        _git(repo, "checkout", "-q", "worklink/7")
        _advance_pr_head(repo, scope)
    elif control == "origin":
        _git(earlier.path, "remote", "set-url", "origin", "https://example.com/other.git")
    elif control == "branch":
        _git(earlier.path, "branch", "-m", "other")
    elif control == "destination":
        metadata_path = earlier.path / ".git/mimir-pr-checkout-lease.json"
        metadata = json.loads(metadata_path.read_text())
        metadata["destination_ref"] = "refs/heads/other"
        metadata_path.write_text(json.dumps(metadata))
    metadata_path = earlier.path / ".git/mimir-pr-checkout-lease.json"
    original_metadata = metadata_path.read_bytes()
    monkeypatch.setattr(
        "mimir_cultivate.repository._observe_current_pr_head",
        lambda _scope: scope.observed_head_sha,
    )
    state = RepoReviewState(current_scope)

    if control not in {None, "equivalent", "edited_patch"}:
        with pytest.raises(RuntimeError, match="include another scope|PR head advanced"):
            acquire_pr_checkout_lease(
                current_scope, owner=current_scope.principal, lease_root=lease_root,
                review_state=state,
            )
        assert metadata_path.read_bytes() == original_metadata
        assert _git(earlier.path, "rev-parse", "HEAD") == rebased_head
        assert state.checkout_lease is None
        return

    resumed, candidates = acquire_pr_checkout_lease(
        current_scope, owner=current_scope.principal, lease_root=lease_root,
        review_state=state,
    )

    assert resumed.path != earlier.path
    assert resumed.scope_id == current_scope.scope_id
    assert candidates == ()
    assert resumed.head_sha == current_scope.observed_head_sha
    assert state.checkout_lease is resumed
    assert state.git_expected_head == current_scope.observed_head_sha
    assert _git(resumed.path, "rev-parse", "HEAD") == current_scope.observed_head_sha
    assert not earlier.path.exists()
    if control != "equivalent":
        ref = f"refs/worklink-lease/{scope.pr_number}/{earlier.recovery_id}"
        assert _git(repo, "rev-parse", ref) == rebased_head
        patch = lease_root / ".recovery" / f"{earlier.path.name}-{earlier.recovery_id}.patch"
        assert "fix.txt" in patch.read_text()
    else:
        assert not (lease_root / ".recovery").exists()
    assert _git(resumed.path, "rev-parse", "refs/mimir/pr-checkout-lease/published") == scope.observed_head_sha


@pytest.mark.parametrize("same_scope", [False, True])
@pytest.mark.parametrize("control", [None, "remote_stale", "origin", "branch", "metadata"])
def test_turn_recovers_genuinely_divergent_same_pr_candidate(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    same_scope: bool,
    control: str | None,
) -> None:
    repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    earlier_scope = scope if same_scope else replace(scope, event_type="pr_review_requested")
    earlier = create_pr_checkout_lease(
        earlier_scope, owner=earlier_scope.principal, lease_root=lease_root,
    )
    _git(earlier.path, "reset", "--hard", "refs/remotes/origin/main")
    head = _git(earlier.path, "rev-parse", "HEAD")
    metadata_path = earlier.path / ".git/mimir-pr-checkout-lease.json"
    if control == "remote_stale":
        _advance_pr_head(repo, scope)
    elif control == "origin":
        _git(earlier.path, "remote", "set-url", "origin", "https://example.com/other.git")
    elif control == "branch":
        _git(earlier.path, "branch", "-m", "other")
    elif control == "metadata":
        metadata = json.loads(metadata_path.read_text())
        metadata["canonical_origin"] = "https://example.com/other.git"
        metadata_path.write_text(json.dumps(metadata))
    original_metadata = metadata_path.read_bytes()
    monkeypatch.setattr(
        "mimir_cultivate.repository._observe_current_pr_head",
        lambda _scope: scope.observed_head_sha,
    )

    state = RepoReviewState(scope)
    if control:
        with pytest.raises(RuntimeError, match="mismatch|include another scope|PR head advanced"):
            acquire_pr_checkout_lease(
                scope, owner=scope.principal, lease_root=lease_root, review_state=state,
            )
        assert metadata_path.read_bytes() == original_metadata
        assert state.checkout_lease is None
    else:
        resumed, candidates = acquire_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=lease_root, review_state=state,
        )
        assert resumed.path != earlier.path
        assert not resumed.recovered
        assert candidates == ()
        assert state.git_expected_head == scope.observed_head_sha
        assert state.checkout_lease is resumed
        assert not earlier.path.exists()
    if control:
        assert _git(earlier.path, "rev-parse", "HEAD") == head


def test_fresh_acquisition_records_actual_checkout_head(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    events: list[tuple[str, dict[str, object]]] = []
    monkeypatch.setattr(
        "mimir.event_logger.log_event_sync",
        lambda kind, **fields: events.append((kind, fields)),
    )

    lease, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=lease_root,
    )

    assert candidates == ()
    assert events == [(
        "pr_checkout_lease_acquired",
        {
            "repository": scope.canonical_repo,
            "pull_request": scope.pr_number,
            "scope_id": scope.scope_id,
            "head_sha": _git(lease.path, "rev-parse", "HEAD"),
            "path": str(lease.path),
            "owner": scope.principal,
            "acquisition": "fresh",
        },
    )]


def test_acquisition_succeeds_when_event_logger_raises(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()

    def raise_from_logger(_kind: str, **_fields: object) -> None:
        raise RuntimeError("event log unavailable")

    monkeypatch.setattr("mimir.event_logger.log_event_sync", raise_from_logger)

    lease, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=lease_root,
    )

    assert candidates == ()
    assert lease.path.is_dir()
    assert _git(lease.path, "rev-parse", "HEAD") == scope.observed_head_sha


def test_expired_lease_with_unpushed_work_is_named_and_renewed(tmp_path: Path) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    first = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=lease_root)
    (first.path / "fix.txt").write_text("expired retained fix\n", encoding="utf-8")
    _git(first.path, "add", "fix.txt")
    _git(first.path, "commit", "-q", "-m", "expired retained fix")
    fix_head = _git(first.path, "rev-parse", "HEAD")
    metadata_path = first.path / ".git" / "mimir-pr-checkout-lease.json"
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    metadata["expires_at"] = (datetime.now(UTC) - timedelta(minutes=1)).isoformat()
    metadata_path.write_text(json.dumps(metadata, sort_keys=True) + "\n", encoding="utf-8")

    resumed, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=lease_root,
    )

    assert resumed.path == first.path
    assert resumed.is_active
    assert candidates == (fix_head,)
    renewed = json.loads(metadata_path.read_text(encoding="utf-8"))
    assert datetime.fromisoformat(renewed["expires_at"]) > datetime.now(UTC)


def _expire_lease(lease: PRCheckoutLease) -> datetime:
    expired_at = datetime.now(UTC) - timedelta(minutes=5)
    metadata_path = lease.path / ".git" / "mimir-pr-checkout-lease.json"
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    metadata["expires_at"] = expired_at.isoformat()
    metadata_path.write_text(json.dumps(metadata, sort_keys=True) + "\n", encoding="utf-8")
    return expired_at


def test_reaper_reclaims_expired_published_lease(tmp_path: Path) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=lease_root)
    expired_at = _expire_lease(lease)
    events: list[tuple[str, dict[str, object]]] = []

    results = reclaim_expired_pr_checkout_leases(
        lease_root,
        now=expired_at + timedelta(minutes=5),
        event_logger=lambda kind, **fields: events.append((kind, fields)),
    )

    assert len(results) == 1
    assert results[0].reclaimed is True
    assert not lease.path.exists()
    reclaimed = next(fields for kind, fields in events if kind == "pr_checkout_lease_reclaimed")
    assert reclaimed["lease"] == lease.path.name
    assert reclaimed["expired_by_s"] == 300.0
    assert reclaimed["size_bytes"] > 0
    assert reclaimed["publication_proof_present"] is True
    assert events[-1] == (
        "pr_checkout_lease_reaper_sweep",
        {"expired_count": 1, "reclaimed_count": 1, "retained_count": 0},
    )


@pytest.mark.parametrize("error_number", [
    pytest.param(39, id="linux-enotempty"),
    pytest.param(66, id="darwin-enotempty"),
])
def test_reaper_delete_failure_leaves_only_tombstone_and_retries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error_number: int,
) -> None:
    from mimir_cultivate import repository as leases

    _repo, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    _expire_lease(lease)
    events: list[tuple[str, dict[str, object]]] = []
    real_delete = leases.rmtree_missing_ok
    # ENOTEMPTY is 39 on Linux and 66 on Darwin. Exercise both renderings
    # on every host without weakening the exact event-payload assertion.
    delete_error = OSError(error_number, "Directory not empty")

    def fail_delete(path: Path) -> None:
        assert not lease.path.exists(), "deletion must happen after the rename"
        assert path.name.startswith(".reclaiming-")
        raise delete_error

    monkeypatch.setattr(leases, "rmtree_missing_ok", fail_delete)
    result = reclaim_expired_pr_checkout_leases(
        root, event_logger=lambda kind, **fields: events.append((kind, fields)),
    )
    assert len(result) == 1 and not result[0].reclaimed
    assert not lease.path.exists()
    tombstones = list(root.glob(".reclaiming-*"))
    assert len(tombstones) == 1 and tombstones[0].is_dir()
    assert any(kind == "pr_checkout_lease_reclaim_failed" and fields == {
        "lease": lease.path.name, "recovery_id": lease.recovery_id,
        "step": "delete", "error": str(delete_error),
    } for kind, fields in events)

    monkeypatch.setattr(leases, "rmtree_missing_ok", real_delete)
    assert reclaim_expired_pr_checkout_leases(root, event_logger=lambda *_a, **_k: None) == []
    assert not tombstones[0].exists()


def test_reaper_failure_on_first_lease_does_not_block_second(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mimir_cultivate import repository as leases

    _repo, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    first = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    second = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    for lease in (first, second):
        _expire_lease(lease)
    sorted_leases = sorted((first, second), key=lambda lease: lease.path)
    real_delete = leases.rmtree_missing_ok

    def fail_first(path: Path) -> None:
        if sorted_leases[0].path.name in path.name:
            raise OSError(errno.ENOTEMPTY, "Directory not empty")
        real_delete(path)

    monkeypatch.setattr(leases, "rmtree_missing_ok", fail_first)
    results = reclaim_expired_pr_checkout_leases(root, event_logger=lambda *_a, **_k: None)
    assert [result.reclaimed for result in results] == [False, True]
    assert not sorted_leases[0].path.exists()
    assert not sorted_leases[1].path.exists()


def test_reaper_rechecks_live_paths_immediately_before_rename(tmp_path: Path) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    _expire_lease(lease)
    calls = 0

    def active() -> set[Path]:
        nonlocal calls
        calls += 1
        return {lease.path} if calls > 1 else set()

    assert reclaim_expired_pr_checkout_leases(
        root, active_paths=active, event_logger=lambda *_a, **_k: None,
    ) == []
    assert calls >= 2
    assert lease.path.is_dir()
    assert not list(root.glob(".reclaiming-*"))


@pytest.mark.parametrize("broken", ["marker", "missing_objects"])
def test_broken_lease_is_never_recovered_and_fresh_checkout_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, broken: str,
) -> None:
    from mimir_cultivate import repository as leases

    _repo, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    old = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    if broken == "marker":
        (old.path / leases._RECLAMATION_METADATA).write_text('{"classification":"unreclaimable"}')
    else:
        import shutil

        shutil.rmtree(old.path / ".git/objects")
        assert subprocess.run(
            ["git", "-C", str(old.path), "rev-parse", "--verify", "HEAD"],
            capture_output=True,
        ).returncode != 0
    events: list[tuple[str, dict[str, object]]] = []
    monkeypatch.setattr(
        "mimir.event_logger.log_event_sync",
        lambda kind, **fields: events.append((kind, fields)),
    )
    with pytest.raises(RuntimeError):
        recover_pr_checkout_lease(old.path, scope, owner=scope.principal, lease_root=root)

    state = RepoReviewState(scope)
    fresh, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=state,
    )
    assert candidates == ()
    assert fresh.path != old.path and old.path.is_dir()
    assert state.checkout_lease is fresh
    assert _git(fresh.path, "rev-parse", "HEAD") == scope.observed_head_sha
    assert any(kind == "pr_checkout_lease_retained" and fields["candidates"] == [
        {"commit": "<unverifiable>", "path": str(old.path)},
    ] for kind, fields in events)


def test_marked_unpublished_head_is_preserved_and_alerted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mimir_cultivate.repository import _RECLAMATION_METADATA

    _repo, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    old = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    (old.path / "fix.txt").write_text("unpublished\n")
    _git(old.path, "add", "fix.txt")
    _git(old.path, "commit", "-qm", "local fix")
    head = _git(old.path, "rev-parse", "HEAD")
    (old.path / _RECLAMATION_METADATA).write_text('{"classification":"unreclaimable"}')
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(root))
    assert active_pr_checkout_lease_for_path(old.path / "fix.txt") is None
    events = []
    monkeypatch.setattr(
        "mimir.event_logger.log_event_sync",
        lambda kind, **fields: events.append((kind, fields)),
    )
    fresh, _ = acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    assert fresh.path != old.path
    assert _git(old.path, "rev-parse", "HEAD") == head
    assert any(kind == "pr_checkout_lease_retained" for kind, _ in events)


def test_repo_checkout_after_half_reclaimed_lease_uses_fresh_git_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mimir.models import InformationFlowState
    from mimir_cultivate.repository import repo_checkout

    _repo, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    old = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    import shutil

    shutil.rmtree(old.path / ".git/objects")
    state = RepoReviewState(scope)
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(root))
    monkeypatch.setattr(
        "mimir_cultivate.forge.remediation_checkout_preflight",
        lambda *_args: (state, None),
    )
    monkeypatch.setattr(
        "mimir_cultivate.forge._client",
        lambda *_args: SimpleNamespace(author_is_trusted=None),
    )
    monkeypatch.setattr("mimir_cultivate.repository._publish_attested_lease_result", lambda *_args: None)

    result = repo_checkout.func(
        repository=scope.canonical_repo, pull_request=scope.pr_number,
        runtime=SimpleNamespace(context=SimpleNamespace(ifc_state=InformationFlowState())),
    )
    assert result["status"] == "checked_out"
    assert result["path"] != str(old.path)
    assert _git(Path(result["path"]), "rev-parse", "HEAD") == scope.observed_head_sha
    assert old.path.is_dir()


def test_reaper_preserves_and_reclaims_expired_unpublished_work(tmp_path: Path) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=lease_root)
    (lease.path / "fix.txt").write_text("unpublished fix\n", encoding="utf-8")
    _git(lease.path, "add", "fix.txt")
    _git(lease.path, "commit", "-q", "-m", "unpublished fix")
    fix_head = _git(lease.path, "rev-parse", "HEAD")
    expired_at = _expire_lease(lease)
    events: list[tuple[str, dict[str, object]]] = []

    results = reclaim_expired_pr_checkout_leases(
        lease_root,
        now=expired_at + timedelta(minutes=5),
        event_logger=lambda kind, **fields: events.append((kind, fields)),
    )

    assert len(results) == 1
    assert results[0].reclaimed is True
    assert results[0].error is None
    assert results[0].canonical_origin_contains_head is False
    assert not lease.path.exists()
    bundle = results[0].recovery_bundle
    assert bundle is not None and bundle.is_file()
    assert fix_head in _git(bundle.parent, "bundle", "list-heads", str(bundle))
    reclaimed = next(fields for kind, fields in events if kind == "pr_checkout_lease_reclaimed")
    assert reclaimed["lease"] == lease.path.name
    assert reclaimed["publication_proof_present"] is True
    assert reclaimed["recovery_bundle"] == str(bundle)
    assert reclaimed["repository"] == scope.canonical_repo
    assert reclaimed["pull_request"] == scope.pr_number
    assert reclaimed["local_head"] == fix_head
    assert reclaimed["expires_at"] == expired_at.isoformat()


def test_reaper_preserves_expired_lease_without_publication_proof(tmp_path: Path) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=lease_root)
    (lease.path / "fix.txt").write_text("only local copy\n", encoding="utf-8")
    _git(lease.path, "add", "fix.txt")
    _git(lease.path, "commit", "-q", "-m", "only local copy")
    fix_head = _git(lease.path, "rev-parse", "HEAD")
    _git(lease.path, "update-ref", "-d", "refs/mimir/pr-checkout-lease/published")
    expired_at = _expire_lease(lease)

    results = reclaim_expired_pr_checkout_leases(
        lease_root, now=expired_at + timedelta(minutes=5), event_logger=lambda *_a, **_k: None,
    )

    assert len(results) == 1
    assert results[0].reclaimed is True
    assert results[0].publication_proof_present is False
    assert results[0].canonical_origin_contains_head is False
    assert not lease.path.exists()
    bundle = results[0].recovery_bundle
    assert bundle is not None
    assert fix_head in _git(bundle.parent, "bundle", "list-heads", str(bundle))


def _reclaimed_repair(
    tmp_path: Path, *, published: str | None = None, event_type: str | None = None,
    partial_repair: bool = False, push_partial: bool = False, base_merge: bool = False,
    reclaim: bool = True, foreign_repair: bool = False, side_merge: bool = False,
):
    from mimir.git_bootstrap import DEFAULT_USER_EMAIL, DEFAULT_USER_NAME
    from mimir_cultivate.repository import PUBLISHED_HEAD_REF, _metadata

    repo, scope = _repo_and_scope(tmp_path)
    if event_type is not None:
        scope = replace(scope, event_type=event_type)
    root = tmp_path / "leases"
    root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    lineage = {}
    if base_merge:
        _git(repo, "checkout", "main")
        (repo / "base.txt").write_text("first base advance\n")
        _git(repo, "add", "base.txt")
        _git(repo, "commit", "-qm", "advance main")
        base = _git(repo, "rev-parse", "HEAD")
        _git(repo, "push", "origin", "main")
        _git(lease.path, "fetch", "origin", "main")
        _git(lease.path, "-c", f"user.name={DEFAULT_USER_NAME}",
             "-c", f"user.email={DEFAULT_USER_EMAIL}", "merge", "--no-ff", "--no-edit", base)
        lineage[_git(lease.path, "rev-parse", "HEAD")] = True
        lease = replace(lease, base_sha=base, verified_base_sha=base)
    if side_merge:
        _git(lease.path, "checkout", "-b", "side", scope.observed_base_sha)
        (lease.path / "side.txt").write_text("not a base merge\n")
        _git(lease.path, "add", "side.txt")
        _git(lease.path, "-c", f"user.name={DEFAULT_USER_NAME}",
             "-c", f"user.email={DEFAULT_USER_EMAIL}", "commit", "-qm", "side commit")
        lineage[_git(lease.path, "rev-parse", "HEAD")] = True
        _git(lease.path, "checkout", scope.head_ref)
        _git(lease.path, "-c", f"user.name={DEFAULT_USER_NAME}",
             "-c", f"user.email={DEFAULT_USER_EMAIL}", "merge", "--no-edit", "side")
        lineage[_git(lease.path, "rev-parse", "HEAD")] = True
    if partial_repair:
        (lease.path / "partial.txt").write_text("publishable part of repair\n")
        _git(lease.path, "add", "partial.txt")
        _git(lease.path, "-c", f"user.name={DEFAULT_USER_NAME}",
             "-c", f"user.email={DEFAULT_USER_EMAIL}", "commit", "-qm", "partial repair")
        lineage[_git(lease.path, "rev-parse", "HEAD")] = True
        if push_partial:
            _git(lease.path, "push", "origin", f"HEAD:{scope.destination_ref}")
            _git(lease.path, "update-ref", PUBLISHED_HEAD_REF, _git(lease.path, "rev-parse", "HEAD"))
    (lease.path / "repair.txt").write_text("finished repair\n")
    _git(lease.path, "add", "repair.txt")
    _git(lease.path, "-c", f"user.name={'outsider' if foreign_repair else DEFAULT_USER_NAME}",
         "-c", f"user.email={'outside@example.com' if foreign_repair else DEFAULT_USER_EMAIL}",
         "commit", "-qm", "repair")
    head = _git(lease.path, "rev-parse", "HEAD")
    lease = replace(lease, head_sha=head, lineage={**lineage, head: True})
    (lease.path / ".git/mimir-pr-checkout-lease.json").write_text(json.dumps(_metadata(lease)))
    if published is not None:
        _git(lease.path, "update-ref", PUBLISHED_HEAD_REF,
             scope.observed_base_sha if published == "main" else published)
    if not reclaim:
        return repo, scope, root, lease, head
    expired = _expire_lease(lease)
    result, = reclaim_expired_pr_checkout_leases(
        root, now=expired + timedelta(seconds=1), event_logger=lambda *_a, **_k: None,
    )
    assert result.reclaimed and not lease.path.exists()
    return repo, scope, root, result.recovery_bundle, head


@pytest.fixture
def recovery_prune_artifacts(tmp_path, monkeypatch):
    from mimir_cultivate import forge, repository
    from mimir.models import NormalizedPullRequestSnapshot

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    root = tmp_path / "leases"
    directory = root / ".recovery"
    directory.mkdir(parents=True)
    home_id = repository._recovery_home_id(root, create=True)
    now = datetime.now(UTC)
    snapshot = NormalizedPullRequestSnapshot(
        repo="owner/repo", state="closed", number=1, author="mimir-bot",
        head_repo="owner/repo", head_remote="origin", head_ref="pr",
        head_sha="a" * 40, base_ref="main", base_sha="b" * 40,
    )
    response = SimpleNamespace(snapshot=snapshot, calls=[])

    def lookup(repo, number):
        response.calls.append((repo, number))
        if isinstance(response.snapshot, Exception):
            raise response.snapshot
        return response.snapshot

    monkeypatch.setattr(forge, "_client_for_repository", lambda _: SimpleNamespace(
        get_pull_request_snapshot=lookup,
    ))

    def make(stem, *, days=15, recorded=True):
        bundle = directory / f"{stem}.bundle"
        bundle.write_bytes(b"retained draft" * 1000)
        mtime = (now - timedelta(days=days)).timestamp()
        os.utime(bundle, (mtime, mtime))
        if recorded:
            repository._write_recovery_record(bundle.with_suffix(".json"), {
                "version": 1, "producer": "lease_reclaim", "bundle_id": stem,
                "home": str(tmp_path), "home_id": home_id, "lease_root": str(root),
                "lease": {"canonical_repo": snapshot.repo, "pr_number": snapshot.number},
                "branch": snapshot.head_ref, "head": snapshot.head_sha, "consumed": False,
                "sha256": repository._bundle_digest(bundle),
            })
        return bundle

    return SimpleNamespace(
        root=root, directory=directory, make=make, response=response,
        sweep=lambda: repository.prune_pr_checkout_recovery(root, now=now),
    )


@pytest.mark.parametrize("state", ["closed", "merged"])
def test_recovery_prune_expired_bundles_and_companions(recovery_prune_artifacts, state):
    rig = recovery_prune_artifacts
    rig.response.snapshot = replace(rig.response.snapshot, state=state)
    expired = rig.make("recorded")
    orphan = rig.make("orphan", recorded=False)
    fresh = rig.make("fresh", days=13)
    fresh_orphan = rig.make("fresh-orphan", days=13, recorded=False)
    boundary = rig.make("exact-cutoff", days=14)
    tarballs = [expired.with_suffix(suffix) for suffix in (".worktree.tar.gz", ".checkout.tar.gz")]
    for archive in tarballs:
        archive.write_bytes(b"archive" * 1000)
    checkout = expired.with_suffix(".checkout")
    checkout.mkdir()
    dirty = checkout / "uncommitted"
    dirty.write_bytes(b"dirty" * 1024)
    link = checkout / "external"
    link.symlink_to(fresh)
    unrelated = rig.directory / "operator-events.jsonl"
    unrelated.write_text("audit log")
    export = rig.directory / f"operator-{expired.stem}"
    export.mkdir()
    removed = (expired, expired.with_suffix(".json"), orphan, checkout, dirty, *tarballs)
    size = sum(path.lstat().st_blocks * 512 for path in (*removed, link))

    assert rig.sweep() == (2, size)
    assert all(not path.exists() for path in removed)
    assert all(path.exists() for path in (fresh, fresh_orphan, boundary, unrelated, export))
    assert rig.response.calls == [("owner/repo", 1)]
    assert rig.sweep() == (0, 0)


@pytest.mark.parametrize("defect", [
    "open", "unknown", "error", "untyped", "wrong_repo", "wrong_number", "wrong_number_type",
    "invalid_pr", "invalid_repo", "bad_record", "wrong_digest", "foreign_home",
])
def test_recovery_prune_keeps_uncertain_manifest_or_pr(recovery_prune_artifacts, defect):
    from mimir_cultivate import forge

    rig = recovery_prune_artifacts
    bundle = rig.make("retained")
    manifest = bundle.with_suffix(".json")
    changes = {
        "open": {"state": "open"}, "wrong_repo": {"repo": "other/repo"},
        "wrong_number": {"number": 2}, "wrong_number_type": {"number": True},
    }
    if defect in changes:
        rig.response.snapshot = replace(rig.response.snapshot, **changes[defect])
    elif defect == "unknown":
        rig.response.snapshot = None
    elif defect == "error":
        rig.response.snapshot = forge.ForgeError("GitHub unavailable")
    elif defect == "untyped":
        rig.response.snapshot = SimpleNamespace(**vars(rig.response.snapshot))
    elif defect == "bad_record":
        manifest.write_text("{")
    else:
        record = json.loads(manifest.read_text())
        if defect == "invalid_pr":
            record["lease"]["pr_number"] = True
        elif defect == "invalid_repo":
            record["lease"]["canonical_repo"] = "owner/.."
            rig.response.snapshot = replace(rig.response.snapshot, repo="owner/..")
        elif defect == "wrong_digest":
            record["sha256"] = "0" * 64
        else:
            record["home_id"] = "0" * 32
        manifest.write_text(json.dumps(record))
    assert rig.sweep() == (0, 0)
    assert bundle.exists() and manifest.exists()
    if defect in {"invalid_pr", "invalid_repo", "bad_record", "foreign_home"}:
        assert rig.response.calls == []


@pytest.mark.parametrize("recorded", [False, True])
def test_recovery_prune_skips_bundle_while_operator_restores(
    recovery_prune_artifacts, monkeypatch, recorded,
):
    from mimir_cultivate import repository

    rig = recovery_prune_artifacts
    bundle = rig.make("in-use", recorded=recorded)

    def restore(path, root):
        assert path == bundle and root == rig.root
        assert rig.sweep() == (0, 0)
        assert path.is_file()
        return {"status": "restored"}

    monkeypatch.setattr(repository, "_assert_unverified_recovery_operator", lambda: None)
    monkeypatch.setattr(repository, "_restore_unverified_bundle", restore)
    assert repository.restore_pr_lease_recovery(bundle.stem, rig.root, unverified=True) == {"status": "restored"}
    assert rig.sweep()[0] == 1


def test_recovery_prune_skips_bundle_during_verified_restore_preflight(recovery_prune_artifacts, monkeypatch):
    from mimir_cultivate import repository

    rig = recovery_prune_artifacts
    bundle = rig.make("verified")
    read_record = repository._read_recovery_record
    record = read_record(bundle, rig.root)
    repository._write_recovery_record(bundle.with_suffix(".json"), {**record, "consumed": True})

    def read_during_restore(path, root):
        assert rig.sweep() == (0, 0)
        return read_record(path, root)

    monkeypatch.setattr(repository, "_read_recovery_record", read_during_restore)
    assert repository.restore_pr_lease_recovery(bundle.stem, rig.root)["status"] == "consumed"
    assert rig.sweep()[0] == 1


@pytest.mark.parametrize("changed", ["manifest", "manifest_edit", "bundle", "directory"])
def test_recovery_prune_rechecks_artifacts_after_github_lookup(
    recovery_prune_artifacts, monkeypatch, changed,
):
    from mimir_cultivate import forge, repository

    rig = recovery_prune_artifacts
    bundle = rig.make("recorded")
    manifest = bundle.with_suffix(".json")
    moved = rig.directory.with_name("old-recovery")

    def lookup(*_):
        if changed == "manifest":
            record = json.loads(manifest.read_text())
            repository._write_recovery_record(manifest, {**record, "consumed": True})
        elif changed == "manifest_edit":
            record = json.loads(manifest.read_text())
            record["lease"]["pr_number"] = 2
            manifest.write_text(json.dumps(record, sort_keys=True) + "\n")
            mtime = manifest.stat().st_mtime + 10
            os.utime(manifest, (mtime, mtime))
        elif changed == "bundle":
            staging = rig.directory / "new-bundle"
            staging.write_bytes(bundle.read_bytes())
            staging.replace(bundle)
        else:
            rig.directory.rename(moved)
            rig.directory.mkdir()
        return rig.response.snapshot

    monkeypatch.setattr(forge, "_client_for_repository", lambda _: SimpleNamespace(
        get_pull_request_snapshot=lookup,
    ))
    assert rig.sweep() == (0, 0)
    assert ((moved / bundle.name) if changed == "directory" else bundle).is_file()


def test_recovery_prune_ignores_manifest_access_time_changes(recovery_prune_artifacts, monkeypatch):
    from mimir_cultivate import repository

    rig = recovery_prune_artifacts
    bundle = rig.make("recorded")
    manifest = bundle.with_suffix(".json")
    entry = repository._recovery_entry

    def with_access_time_change(directory, name):
        info = entry(directory, name)
        if name != manifest.name or not rig.response.calls:
            return info
        # Model a read on a filesystem that updates atime, independently of the test mount.
        return os.stat_result(
            (*info[:7], info[7] + 86400, *info[8:]),
            {
                "st_mtime_ns": info.st_mtime_ns, "st_ctime_ns": info.st_ctime_ns,
                "st_blocks": info.st_blocks,
            },
        )

    monkeypatch.setattr(repository, "_recovery_entry", with_access_time_change)
    assert rig.sweep()[0] == 1
    assert not bundle.exists() and not manifest.exists()


def test_recovery_prune_accepts_real_reclamation_record(tmp_path, monkeypatch):
    from mimir.models import NormalizedPullRequestSnapshot
    from mimir_cultivate import forge, repository

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    _, scope, root, bundle, _ = _reclaimed_repair(tmp_path)
    snapshot = NormalizedPullRequestSnapshot(
        repo=scope.canonical_repo, state="closed", number=scope.pr_number, author=scope.principal,
        head_repo=scope.head_repo, head_remote=scope.head_remote, head_ref=scope.head_ref,
        head_sha=scope.observed_head_sha, base_ref=scope.base_ref, base_sha=scope.observed_base_sha,
    )
    monkeypatch.setattr(forge, "_client_for_repository", lambda _: SimpleNamespace(
        get_pull_request_snapshot=lambda *_: snapshot,
    ))
    after_retention = datetime.fromtimestamp(bundle.stat().st_mtime, UTC) + timedelta(days=15)
    assert repository.prune_pr_checkout_recovery(root, now=after_retention)[0] == 1
    assert not bundle.exists() and not bundle.with_suffix(".json").exists()


def test_recovery_prune_rechecks_unrecorded_bundle_at_deletion(recovery_prune_artifacts, monkeypatch):
    rig = recovery_prune_artifacts
    bundle = rig.make("old", recorded=False)
    fresh = rig.directory / "fresh"
    fresh.write_bytes(b"new draft")
    flock = fcntl.flock

    def replace_on_lock(fd, operation):
        flock(fd, operation)
        if operation == fcntl.LOCK_EX | fcntl.LOCK_NB:
            fresh.replace(bundle)

    monkeypatch.setattr(fcntl, "flock", replace_on_lock)
    assert rig.sweep() == (0, 0)
    assert bundle.read_bytes() == b"new draft"


@pytest.mark.parametrize("failed_suffix", [".bundle", ".json", ".checkout.tar.gz"])
def test_recovery_prune_retries_failed_deletion_and_keeps_other_candidates_moving(
    recovery_prune_artifacts, monkeypatch, failed_suffix,
):
    rig = recovery_prune_artifacts
    bundle = rig.make("a-fails")
    manifest = bundle.with_suffix(".json")
    blocked = bundle.with_suffix(failed_suffix)
    if not blocked.exists():
        blocked.write_text("archive")
    other = rig.make("b-succeeds")
    unlink = os.unlink

    def deny(name, **kwargs):
        if name == blocked.name:
            raise PermissionError("cannot unlink")
        return unlink(name, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(os, "unlink", deny)
        assert rig.sweep()[0] == (2 if failed_suffix == ".json" else 1)
    assert not other.exists()
    assert blocked.exists() and manifest.exists()
    # A failed bundle unlink still has PR ownership on the next run.
    if failed_suffix != ".json":
        rig.response.snapshot = replace(rig.response.snapshot, state="open")
        assert rig.sweep() == (0, 0)
        assert bundle.exists()
    rig.response.snapshot = replace(rig.response.snapshot, state="closed")
    assert rig.sweep()[0] == (0 if failed_suffix == ".json" else 1)
    assert not blocked.exists() and not manifest.exists() and not bundle.exists()


def test_recovery_prune_does_not_follow_artifact_symlinks(recovery_prune_artifacts, tmp_path):
    rig = recovery_prune_artifacts
    outside = tmp_path / "outside"
    outside.mkdir()
    target = outside / "uncommitted"
    target.write_text("untouched")

    bundle = rig.make("linked-bundle", recorded=False)
    bundle.rename(target)
    bundle.symlink_to(target)
    old = target.stat().st_mtime
    os.utime(bundle, (old, old), follow_symlinks=False)
    recorded = rig.make("linked-record")
    manifest = recorded.with_suffix(".json")
    external_manifest = outside / manifest.name
    manifest.rename(external_manifest)
    manifest.symlink_to(external_manifest)
    eligible = rig.make("linked-archive")
    eligible.with_suffix(".checkout").symlink_to(outside, target_is_directory=True)

    assert rig.sweep()[0] == 1
    assert bundle.is_symlink() and manifest.is_symlink() and recorded.exists()
    assert not eligible.exists() and not eligible.with_suffix(".checkout").is_symlink()
    assert target.exists() and external_manifest.exists()
    assert rig.response.calls == [("owner/repo", 1)]  # The redirected record was never loaded.


def test_recovery_prune_does_not_scan_a_redirected_directory(recovery_prune_artifacts, tmp_path, monkeypatch):
    rig = recovery_prune_artifacts
    bundle = rig.make("orphan", recorded=False)
    outside = tmp_path / "redirected"
    rig.directory.rename(outside)
    rig.directory.symlink_to(outside, target_is_directory=True)
    listdir = os.listdir

    def checked_listdir(fd):
        assert not os.path.samestat(os.fstat(fd), outside.stat())
        return listdir(fd)

    monkeypatch.setattr(os, "listdir", checked_listdir)
    assert rig.sweep() == (0, 0)
    assert (outside / bundle.name).exists()


def test_recovery_prune_keeps_a_manifest_while_its_archive_survives(recovery_prune_artifacts):
    rig = recovery_prune_artifacts
    bundle = rig.make("lost-bundle")
    archive = bundle.with_suffix(".checkout.tar.gz")
    archive.write_bytes(b"only copy")
    bundle.unlink()
    assert rig.sweep() == (0, 0)
    assert archive.exists() and bundle.with_suffix(".json").exists()


def test_recovery_prune_does_not_count_space_still_held_by_a_hard_link(recovery_prune_artifacts, tmp_path):
    rig = recovery_prune_artifacts
    bundle = rig.make("linked", recorded=False)
    os.link(bundle, tmp_path / "copy")
    # The link changes ctime only, so the bundle remains old enough.
    assert rig.sweep() == (1, 0)
    assert (tmp_path / "copy").read_bytes()


def test_recovery_prune_measures_retention_from_the_record_of_a_reused_bundle(recovery_prune_artifacts):
    rig = recovery_prune_artifacts
    bundle = rig.make("reused")
    manifest = bundle.with_suffix(".json")
    archive = bundle.with_suffix(".worktree.tar.gz")
    archive.write_bytes(b"saved at reclaim")
    record = json.loads(manifest.read_text())
    manifest.write_text(json.dumps({**record, "created_at": datetime.now(UTC).isoformat()}))
    assert rig.sweep() == (0, 0)
    assert bundle.exists() and archive.exists()
    manifest.write_text(json.dumps({
        **record, "created_at": (datetime.now(UTC) - timedelta(days=15)).isoformat(),
    }))
    assert rig.sweep()[0] == 1


def test_recovery_prune_asks_once_per_pr_and_stops_when_github_does_not_answer(recovery_prune_artifacts):
    from mimir_cultivate import forge

    rig = recovery_prune_artifacts
    for name in ("a", "b", "c"):
        rig.make(name)
    other = rig.make("d")
    record = json.loads(other.with_suffix(".json").read_text())
    record["lease"]["pr_number"] = 2
    other.with_suffix(".json").write_text(json.dumps(record))
    orphan = rig.make("orphan", recorded=False)
    answer = rig.response.snapshot
    rig.response.snapshot = forge._GitHubRequestError("rate limited", retryable=True)
    assert rig.sweep()[0] == 1 and not orphan.exists()
    assert rig.response.calls == [("owner/repo", 1)]
    rig.response.calls.clear()
    rig.response.snapshot = answer
    assert rig.sweep()[0] == 3 and other.exists()
    assert rig.response.calls == [("owner/repo", 1), ("owner/repo", 2)]


def test_recovery_prune_removes_read_only_archive_directories(recovery_prune_artifacts):
    rig = recovery_prune_artifacts
    checkout = rig.make("read-only").with_suffix(".checkout")
    cache = checkout / "module-cache"
    cache.mkdir(parents=True)
    (cache / "source").write_text("cached")
    cache.chmod(0o555)
    assert rig.sweep()[0] == 1
    assert not checkout.exists()


@pytest.mark.parametrize("root_is_link", [False, True])
def test_recovery_prune_follows_a_linked_parent_but_not_a_linked_root(recovery_prune_artifacts, tmp_path, root_is_link):
    from mimir_cultivate import repository

    rig = recovery_prune_artifacts
    bundle = rig.make("linked-root")
    link = tmp_path / "link"
    link.symlink_to(rig.root if root_is_link else tmp_path, target_is_directory=True)
    root = link if root_is_link else link / rig.root.name
    assert repository.prune_pr_checkout_recovery(root)[0] == (0 if root_is_link else 1)
    assert bundle.exists() is root_is_link


@pytest.mark.parametrize("defect", ["created_at", "canonical_repo", "pr_number"])
def test_recovery_prune_continues_past_a_malformed_manifest_of_a_known_pr(recovery_prune_artifacts, defect):
    rig = recovery_prune_artifacts
    rig.make("a-valid")  # Its answer is cached before the malformed record is read.
    malformed = rig.make("b-malformed")
    manifest = malformed.with_suffix(".json")
    record = json.loads(manifest.read_text())
    if defect == "created_at":
        record["created_at"] = 5
    else:
        record["lease"][defect] = ["owner/repo"] if defect == "canonical_repo" else True
    manifest.write_text(json.dumps(record))
    orphan = rig.make("c-orphan", recorded=False)
    assert rig.sweep()[0] == 2
    assert malformed.exists() and not orphan.exists()


def test_recovery_prune_requires_safe_archive_walker(recovery_prune_artifacts, monkeypatch):
    import shutil

    rig = recovery_prune_artifacts
    bundle = rig.make("archive")
    archived = bundle.with_suffix(".checkout")
    archived.mkdir()
    (archived / "dirty").touch()
    other = rig.make("orphan", recorded=False)
    monkeypatch.setattr(shutil.rmtree, "avoids_symlink_attacks", False)

    assert rig.sweep()[0] == 1
    assert bundle.exists() and bundle.with_suffix(".json").exists() and archived.exists()
    assert not other.exists()


@pytest.mark.usefixtures("selected_tracked_file_policy")
def test_lease_resume_own_push_then_reclaim_finds_recovery_candidate(tmp_path: Path) -> None:
    from mimir.access_control import pr_checkout_lease_attestation

    _repo, prior, root, bundle, head = _reclaimed_repair(
        tmp_path, partial_repair=True, push_partial=True,
    )
    record = json.loads(bundle.with_suffix(".json").read_text())
    published = record["published_head"]
    assert published != prior.observed_head_sha
    assert record["lease"]["scope_id"] == prior.scope_id
    scope = replace(prior, observed_head_sha=published)
    state = RepoReviewState(scope)
    auth = _recovery_auth(scope, state)
    auth.ifc_state.pr_checkout_author_trust[scope.scope_id] = True

    def attest(candidate):
        result = pr_checkout_lease_attestation(auth, scope, candidate)
        assert result.ok, result.reason

    lease, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=state, attest_resume=attest,
    )
    assert candidates == (head,)
    assert _git(lease.path, "rev-parse", "HEAD") == head
    assert lease.action_scope == scope


def test_recovery_stale_head_refuses_then_next_ordinary_event_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mimir_cultivate.repository import _default_runner, _restore_reclaimed_bundles

    repo, prior, root, bundle, head = _reclaimed_repair(tmp_path, partial_repair=True)
    lease = create_pr_checkout_lease(prior, owner=prior.principal, lease_root=root)
    _git(repo, "fetch", str(bundle), prior.destination_ref)
    published = _git(repo, "rev-parse", f"{head}^")
    _git(repo, "push", "origin", f"{published}:{prior.destination_ref}")
    state = RepoReviewState(prior)
    unchanged, candidates = _restore_reclaimed_bundles(
        lease, prior, review_state=state, runner=_default_runner, attest_resume=None,
    )
    assert candidates == ()
    assert _git(unchanged.path, "rev-parse", "HEAD") == prior.observed_head_sha
    notice, = state.checkout_recovery_notices
    assert notice["detail"] == "scoped_head_stale"
    assert "next ordinary PR event" in notice["recovery"]
    assert f"mimir cultivate pr-lease recovery restore {bundle.stem}" in notice["recovery"]
    scope = replace(prior, observed_head_sha=published)
    monkeypatch.setattr("mimir_cultivate.repository._observe_current_pr_head",
                        lambda _scope: published)
    # No operator repair: normal current-scope acquisition is the next event.
    resumed, candidates = acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    assert candidates == (head,)
    assert _git(resumed.path, "rev-parse", "HEAD") == head


@pytest.mark.parametrize("field,value", [
    ("event_type", "pr_review_requested"),
    ("allowed_operations", frozenset({RepoPRAction.CHECKOUT.value})),
    ("head_repo", "other/repo"), ("head_remote", "other"),
    ("provenance", "server_discovered"), ("pull_request_author", "other"),
])
def test_recovery_rederived_scope_keeps_authorized_facts_exact(
    tmp_path: Path, field: str, value,
) -> None:
    from mimir_cultivate.repository import _recovery_scope_matches

    _repo, prior, _root, bundle, head = _reclaimed_repair(tmp_path, partial_repair=True)
    raw = json.loads(bundle.with_suffix(".json").read_text())["lease"]
    scope = replace(prior, observed_head_sha=head)
    assert _recovery_scope_matches(raw, scope)
    # An independently authorized event is not evidence that the old bundle
    # was produced under the new authority.
    changed = replace(scope, **{field: value})
    assert not _recovery_scope_matches(raw, changed)


@pytest.mark.parametrize("failure", ["missing_manifest", "sha256", "foreign_home", "broken"])
def test_unverified_recovery_inventory_and_resume_notice(
    tmp_path: Path, failure: str,
) -> None:
    from mimir_cultivate.repository import list_pr_lease_recovery

    _repo, scope, root, bundle, head = _reclaimed_repair(tmp_path)
    create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    manifest = bundle.with_suffix(".json")
    record = json.loads(manifest.read_text())
    if failure == "missing_manifest":
        manifest.unlink()
    elif failure == "broken":
        bundle.write_bytes(b"broken bundle")
    else:
        record["sha256" if failure == "sha256" else "home"] = "invalid"
        manifest.write_text(json.dumps(record))
    before = {p: p.read_bytes() for p in bundle.parent.iterdir() if p.is_file()}
    entry, = list_pr_lease_recovery(root)
    assert entry["status"] == "unverified"
    assert entry["reason"]
    assert entry["created_at"]
    if failure != "broken":
        assert entry["pull_request"] == 7
        assert entry["branch"] == scope.head_ref
        assert entry["heads"][scope.destination_ref] == head
    else:
        assert entry["inspection_error"]
    assert before == {p: p.read_bytes() for p in bundle.parent.iterdir() if p.is_file()}
    state = RepoReviewState(scope)
    lease, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=state,
    )
    assert candidates == ()
    assert _git(lease.path, "rev-parse", "HEAD") == scope.observed_head_sha
    notice, = state.checkout_recovery_notices
    assert notice["message"] == (
        f"unverified recovery bundle {bundle.stem} holds "
        f"{scope.head_ref if failure != 'broken' else '<unknown>'}@"
        f"{head if failure != 'broken' else '<unknown>'}; "
        "operator action required: "
        f"`mimir cultivate pr-lease recovery restore --unverified {bundle.stem}` or rebuild"
    )


def _unverified_operator_fixture(tmp_path, monkeypatch):
    from mimir_cultivate import repository

    repo, scope, root, bundle, head = _reclaimed_repair(tmp_path)
    bundle.with_suffix(".json").unlink()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    monkeypatch.setattr(repository.os, "getuid", lambda: 0)
    monkeypatch.setattr(repository.os, "geteuid", lambda: 0)
    monkeypatch.setattr("mimir_cultivate.scheduler.active_pr_checkout_lease_paths", lambda: set())
    comments, events = [], []
    monkeypatch.setattr("mimir_cultivate.forge._client", lambda *_: SimpleNamespace(
        add_pull_request_comment=lambda *args: comments.append(args),
    ))
    monkeypatch.setattr("mimir.event_logger.log_event_sync",
                        lambda kind, **fields: events.append((kind, fields)))
    monkeypatch.setattr(repository, "_log_operator_recovery_event",
                        lambda _root, kind, **fields: events.append((kind, fields)))
    return repo, scope, root, bundle, head, lease, comments, events


def test_unverified_recovery_cli_restores_only_operator_checkout_and_audits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture,
) -> None:
    import argparse
    from mimir_cultivate.setup import add_argparse, dispatch

    _repo, scope, root, bundle, head, lease, comments, events = _unverified_operator_fixture(
        tmp_path, monkeypatch,
    )
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(root))
    before = bundle.read_bytes()
    parser = argparse.ArgumentParser()
    add_argparse(parser.add_subparsers())
    assert dispatch(parser.parse_args([
        "cultivate", "pr-lease", "recovery", "restore", "--unverified", bundle.stem,
    ])) == 0
    output = capsys.readouterr()
    preview = json.loads(output.err)
    assert preview["heads"][scope.destination_ref] == head
    result = json.loads(output.out)
    target = Path(result["path"])
    assert result["status"] == "restored" and result["unverified"] is True
    assert target.stat().st_mode & 0o777 == 0o700
    assert _git(target, "rev-parse", "HEAD") == head
    assert (target / "repair.txt").read_text() == "finished repair\n"
    assert not (target / ".git/mimir-pr-checkout-lease.json").exists()
    assert _git(lease.path, "rev-parse", "HEAD") == scope.observed_head_sha
    assert bundle.read_bytes() == before and not bundle.with_suffix(".json").exists()
    assert len(comments) == 1 and head in comments[0][1]
    assert events[-1][0] == "pr_checkout_lease_unverified_recovery_restored"
    assert events[-1][1]["sha256"] == preview["sha256"]
    _resumed, candidates = acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    assert candidates == ()


@pytest.mark.parametrize("boundary", [
    "uid", "euid", "turn", "divergent", "live_turn", "reserved", "ambiguous", "redirect", "recovery_dir",
    "digest_race", "advertised_head", "head_race", "ancestry_error", "comment_failure", "log_failure",
])
def test_unverified_recovery_operator_fail_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, boundary: str,
) -> None:
    from mimir_cultivate import repository

    repo, scope, root, bundle, head, lease, comments, events = _unverified_operator_fixture(
        tmp_path, monkeypatch,
    )
    if boundary in {"uid", "euid"}:
        monkeypatch.setattr(repository.os, "getuid" if boundary == "uid" else "geteuid", lambda: 1002)
    elif boundary == "turn":
        monkeypatch.setattr("mimir._context.get_current_turn", lambda: SimpleNamespace(turn_id="agent"))
    elif boundary == "divergent":
        _git(repo, "checkout", "-B", "replacement", scope.observed_base_sha)
        (repo / "rewrite.txt").write_text("other history")
        _git(repo, "add", "rewrite.txt")
        _git(repo, "commit", "-qm", "rewrite")
        _git(repo, "push", "--force", "origin", f"HEAD:{scope.destination_ref}")
    elif boundary == "live_turn":
        monkeypatch.setattr("mimir_cultivate.scheduler.active_pr_checkout_lease_paths", lambda: {lease.path})
    elif boundary == "reserved":
        def reserved(*_):
            raise RuntimeError("test pending; wait for repo_test_result")
        monkeypatch.setattr(repository, "_assert_pr_checkout_unreserved", reserved)
    elif boundary == "ambiguous":
        create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    elif boundary == "redirect":
        saved = bundle.with_suffix(".saved")
        bundle.rename(saved)
        bundle.symlink_to(saved)
    elif boundary == "recovery_dir":
        saved = root / ".saved-recovery"
        bundle.parent.rename(saved)
        bundle.parent.symlink_to(saved, target_is_directory=True)
    elif boundary == "digest_race":
        digest = repository._bundle_digest
        calls = []
        def changed(path):
            calls.append(path)
            return digest(path) if len(calls) == 1 else "0" * 64
        monkeypatch.setattr(repository, "_bundle_digest", changed)
    elif boundary in {"head_race", "ancestry_error", "advertised_head"}:
        runner = repository._default_runner
        reads = []
        def race(args):
            if boundary == "advertised_head" and "refs/mimir/operator-recovery^{commit}" in args:
                return subprocess.CompletedProcess(args, 0, scope.observed_head_sha, "")
            if boundary == "ancestry_error" and "merge-base" in args:
                return subprocess.CompletedProcess(args, 128, "", "inspection failed")
            if boundary == "head_race" and "FETCH_HEAD^{commit}" in args:
                reads.append(args)
                if len(reads) == 2:
                    return subprocess.CompletedProcess(args, 0, "0" * 40, "")
            return runner(args)
        monkeypatch.setattr(repository, "_default_runner", race)
    elif boundary == "comment_failure":
        def fail(*_):
            raise RuntimeError("comment failed")
        monkeypatch.setattr("mimir_cultivate.forge._client", lambda *_: SimpleNamespace(
            add_pull_request_comment=fail,
        ))
    elif boundary == "log_failure":
        def fail(*_, **__):
            raise RuntimeError("audit failed")
        monkeypatch.setattr(repository, "_log_operator_recovery_event", fail)
    with pytest.raises(RuntimeError):
        repository.restore_pr_lease_recovery(bundle.stem, root, unverified=True)
    assert _git(lease.path, "rev-parse", "HEAD") == scope.observed_head_sha
    target = bundle.parent / f"operator-{bundle.stem}"
    if target.is_dir():
        assert subprocess.run(["git", "-C", str(target), "rev-parse", "--verify", "HEAD"],
                              capture_output=True).returncode != 0
    assert not any(kind == "pr_checkout_lease_unverified_recovery_restored" for kind, _ in events)


def test_unverified_recovery_list_derives_pr_from_evidence_not_leaf_number(
    tmp_path: Path,
) -> None:
    from mimir_cultivate.repository import _recovery_home, list_pr_lease_recovery

    _repo, scope, root, bundle, head = _reclaimed_repair(tmp_path)
    bundle.with_suffix(".json").unlink()
    # worklink/7 names a leaf, which need not equal the PR number.
    entry, = list_pr_lease_recovery(root)
    assert entry["pull_request"] is None
    evidence = Path(_recovery_home(root)) / "state/worklink/evidence"
    evidence.mkdir(parents=True)
    (evidence / "7-1.json").write_text(json.dumps({
        "branch": scope.head_ref, "pr_url": "https://github.com/owner/repo/pull/1476",
    }))
    entry, = list_pr_lease_recovery(root)
    assert entry["pull_request"] == 1476
    assert entry["repository"] == "owner/repo"
    assert entry["head"] == head and entry["status"] == "unverified"


@pytest.mark.parametrize("conflicting_hint", ["sidecar", "pull_ref", "evidence", "lease"])
def test_unverified_recovery_conflicting_pr_hints_do_not_attribute_or_notify(
    tmp_path: Path, conflicting_hint: str,
) -> None:
    from mimir_cultivate.repository import _recovery_home, list_pr_lease_recovery

    repo, scope, root, bundle, head = _reclaimed_repair(tmp_path)
    other = replace(scope, pr_number=8)
    create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    manifest = bundle.with_suffix(".json")
    record = json.loads(manifest.read_text())
    # Keep an explicit PR 7 sidecar hint, but make provenance unverified.
    record["home"] = "unverified-home"
    if conflicting_hint == "sidecar":
        record["lease"]["pr_number"] = other.pr_number
    elif conflicting_hint == "pull_ref":
        _git(repo, "fetch", str(bundle), scope.destination_ref)
        _git(repo, "update-ref", scope.destination_ref, head)
        _git(repo, "update-ref", "refs/pull/8/head", head)
        _git(repo, "bundle", "create", str(bundle), scope.destination_ref, "refs/pull/8/head")
    elif conflicting_hint == "evidence":
        evidence = Path(_recovery_home(root)) / "state/worklink/evidence"
        evidence.mkdir(parents=True)
        (evidence / "publication.json").write_text(json.dumps({
            "branch": scope.head_ref, "pr_url": "https://github.com/owner/repo/pull/8",
        }))
    else:
        create_pr_checkout_lease(other, owner=other.principal, lease_root=root)
    manifest.write_text(json.dumps(record))
    before = {p: p.read_bytes() for p in bundle.parent.iterdir() if p.is_file()}

    entry, = list_pr_lease_recovery(root)
    assert entry["status"] == "unverified"
    assert entry["pull_request"] is None
    assert entry["identity_hints_conflict"] is True
    assert entry["head"] == head
    assert before == {p: p.read_bytes() for p in bundle.parent.iterdir() if p.is_file()}

    for target in (scope, other):
        state = RepoReviewState(target)
        lease, candidates = acquire_pr_checkout_lease(
            target, owner=target.principal, lease_root=root, review_state=state,
        )
        assert candidates == ()
        assert _git(lease.path, "rev-parse", "HEAD") == target.observed_head_sha
        assert not any(item.get("reason") == "recovery_bundle_unverified"
                       for item in state.checkout_recovery_notices)
    assert before == {p: p.read_bytes() for p in bundle.parent.iterdir() if p.is_file()}


def test_unverified_recovery_operator_journal_is_durable_without_server_logger(tmp_path: Path) -> None:
    from mimir_cultivate.repository import _log_operator_recovery_event

    _log_operator_recovery_event(tmp_path, "pr_checkout_lease_unverified_recovery_authorized",
                                 bundle_id="legacy")
    event, = (tmp_path / ".recovery/operator-events.jsonl").read_text().splitlines()
    assert json.loads(event)["type"] == "pr_checkout_lease_unverified_recovery_authorized"
    assert json.loads(event)["bundle_id"] == "legacy"


def _recovery_auth(scope, state):
    return AuthContext(
        principal=scope.principal, canonical_principal=scope.principal, roles=("owner",),
        event_ingress="cli", trigger="operator", channel_id=None,
        interactivity=TurnInteractivity.INTERACTIVE,
        repo_pr_action_scope=scope, repo_review_state=state,
    )


@pytest.mark.usefixtures("selected_tracked_file_policy")
@pytest.mark.parametrize("prior_publication", [None, "main"])
def test_recovery_bundle_acquire_and_next_admission_attest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, prior_publication: str | None,
) -> None:
    from mimir.access_control import pr_checkout_lease_attestation
    from mimir_cultivate.repository import list_pr_lease_recovery

    _repo, scope, root, bundle, head = _reclaimed_repair(tmp_path, published=prior_publication)
    events = []
    monkeypatch.setattr("mimir.event_logger.log_event_sync",
                        lambda kind, **fields: events.append((kind, fields)))
    state = RepoReviewState(scope)
    auth = _recovery_auth(scope, state)
    auth.ifc_state.pr_checkout_author_trust[scope.scope_id] = True

    def attest(lease):
        verdict = pr_checkout_lease_attestation(auth, scope, lease)
        assert verdict.ok, verdict.reason

    lease, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=state, attest_resume=attest,
    )
    assert candidates == (head,)
    assert _git(lease.path, "rev-parse", "HEAD") == head
    assert lease.head_sha == state.git_expected_head == head
    attest(lease)
    restored = next(fields for kind, fields in events if kind == "pr_checkout_lease_recovery_restored")
    assert restored["bundle_id"] == bundle.stem
    assert restored["commit_range"] == f"{scope.observed_head_sha}..{head}"
    assert list_pr_lease_recovery(root)[0]["status"] == "consumed"
    next_state = RepoReviewState(scope)
    next_auth = _recovery_auth(scope, next_state)
    next_auth.ifc_state.pr_checkout_author_trust[scope.scope_id] = True

    def next_attest(candidate):
        verdict = pr_checkout_lease_attestation(next_auth, scope, candidate)
        assert verdict.ok, verdict.reason

    resumed, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=next_state,
        attest_resume=next_attest,
    )
    assert resumed.path == lease.path and candidates == (head,)
    assert sum(kind == "pr_checkout_lease_recovery_restored" for kind, _ in events) == 1


def test_recovery_bundle_consumed_is_not_reapplied(tmp_path: Path) -> None:
    from mimir_cultivate.repository import _metadata

    _repo, scope, root, _bundle, head = _reclaimed_repair(tmp_path)
    lease, candidates = acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    assert candidates == (head,)
    # Operator deliberately discards the recovered branch. Consumption must
    # prevent a later acquisition from resurrecting it, not merely rely on HEAD.
    _git(lease.path, "reset", "--hard", scope.observed_head_sha)
    lease = replace(lease, head_sha=scope.observed_head_sha, lineage={})
    (lease.path / ".git/mimir-pr-checkout-lease.json").write_text(json.dumps(_metadata(lease)))
    resumed, candidates = acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    assert candidates == ()
    assert _git(resumed.path, "rev-parse", "HEAD") == scope.observed_head_sha


def test_recovery_bundle_from_another_valid_scope_names_operator_recovery(tmp_path: Path) -> None:
    _repo, prior, root, bundle, head = _reclaimed_repair(tmp_path, event_type="pr_ci_failure")
    scope = replace(prior, event_type="pr_changes_requested_stale")
    assert prior.scope_id != scope.scope_id
    state = RepoReviewState(scope)
    lease, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=state,
    )
    assert candidates == ()
    assert state.checkout_recovery_notices[0]["detail"] == "scope_authority_mismatch"
    assert "operator action required:" in state.checkout_recovery_notices[0]["recovery"]
    assert _git(lease.path, "rev-parse", "HEAD") == scope.observed_head_sha
    assert not json.loads(bundle.with_suffix(".json").read_text())["consumed"]


@pytest.mark.usefixtures("selected_tracked_file_policy")
@pytest.mark.parametrize("boundary", [
    None, "owner", "branch", "repository", "pr_number", "origin", "source_root",
    "head_repo", "head_remote", "unverified", "missing_scope", "scope_owner",
    "scope_branch", "scope_repository", "scope_pr_number", "scope_origin",
    "scope_source_root", "scope_head_repo", "scope_head_remote",
    "lease_owner", "bundle_branch", "missing_lineage", "malformed_lineage", "dirty_lineage",
    "missing_commit", "author", "unverified_base", "base_mismatch",
    "base_diverged", "no_attestation", "published_rewrite", "published_sibling",
    "published_contained", "foreign_repair", "side_merge",
])
def test_recovery_bundle_later_comment_attested_base_merge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, boundary: str | None,
) -> None:
    from mimir.access_control import pr_checkout_lease_attestation
    from mimir_cultivate.repository import (
        GitMerge, RepoGitTools, LeaseAttestationRefusal, assert_live_pr_checkout_lease,
    )

    # #1543 shape: published P -> merge(P, B1) -> server repair W.
    # Main subsequently advances to B2, not contained in W.
    repo, prior, root, bundle, head = _reclaimed_repair(
        tmp_path, event_type="pr_ci_failure", base_merge=True,
        foreign_repair=boundary == "foreign_repair", side_merge=boundary == "side_merge",
    )
    (repo / "base.txt").write_text("second base advance\n")
    _git(repo, "commit", "-qam", "advance main again")
    _git(repo, "push", "origin", "main")
    scope = replace(prior, event_type="issue_comment",
                    observed_base_sha=_git(repo, "rev-parse", "HEAD"))
    manifest = bundle.with_suffix(".json")
    record = json.loads(manifest.read_text())
    fields = {
        "owner": ("principal", "another-bot"),
        "branch": ("destination_ref", "refs/heads/other"),
        "repository": ("canonical_repo", "other/repo"),
        "pr_number": ("pr_number", 99),
        "origin": ("canonical_origin", str(tmp_path / "other.git")),
        "source_root": ("canonical_root", str(root)),
        "head_repo": ("head_repo", "other/repo"),
        "head_remote": ("head_remote", "other"),
    }
    binding = boundary.removeprefix("scope_") if boundary else None
    if binding in fields:
        field, value = fields[binding]
        # Alter bundle bindings, not the live checkout's remote (which must
        # remain usable). The producing scope is changed consistently too.
        raw_key = {"principal": "owner", "canonical_root": "source_root"}.get(field, field)
        if not boundary.startswith("scope_"):
            record["lease"][raw_key] = value
        recorded_scope = replace(prior, **{field: value})
        from mimir_cultivate.repository import _scope_metadata
        record["lease"]["action_scope"] = _scope_metadata(recorded_scope)
        record["lease"]["scope_id"] = recorded_scope.scope_id
        if boundary == "branch":
            record["branch"] = "other"
    elif boundary == "lease_owner":
        record["lease"]["owner"] = "another-bot"
    elif boundary == "bundle_branch":
        record["branch"] = "other"
    elif boundary == "missing_scope":
        record["lease"].pop("action_scope")
    elif boundary == "missing_lineage":
        record["lease"].pop("lineage")
    elif boundary == "malformed_lineage":
        record["lease"]["lineage"] = {head: "trusted"}
    elif boundary == "dirty_lineage":
        record["lease"]["lineage"][head] = False
    elif boundary == "missing_commit":
        record["lease"]["lineage"].pop(head)
    elif boundary == "unverified_base":
        record["lease"]["verified_base_sha"] = None
    elif boundary == "base_mismatch":
        record["lease"]["base_sha"] = prior.observed_base_sha
    elif boundary == "base_diverged":
        _git(repo, "checkout", "-B", "replacement-main", prior.observed_base_sha)
        (repo / "unrelated.txt").write_text("replacement base\n")
        _git(repo, "add", "unrelated.txt")
        _git(repo, "commit", "-qm", "replace main")
        _git(repo, "push", "--force", "origin", "HEAD:main")
        scope = replace(scope, observed_base_sha=_git(repo, "rev-parse", "HEAD"))
    elif boundary in {"published_rewrite", "published_sibling"}:
        start = prior.observed_base_sha if boundary == "published_rewrite" else prior.observed_head_sha
        _git(repo, "checkout", "-B", "replacement-pr", start)
        (repo / "elsewhere.txt").write_text("published elsewhere\n")
        _git(repo, "add", "elsewhere.txt")
        _git(repo, "commit", "-qm", "different published history")
        _git(repo, "push", "--force", "origin", f"HEAD:{scope.destination_ref}")
        scope = replace(scope, observed_head_sha=_git(repo, "rev-parse", "HEAD"))
    elif boundary == "published_contained":
        _git(repo, "fetch", str(bundle), scope.destination_ref)
        published = _git(repo, "rev-parse", f"{head}^")
        _git(repo, "push", "origin", f"{published}:{scope.destination_ref}")
        scope = replace(scope, observed_head_sha=published)
    manifest.write_text(json.dumps(record))
    if boundary == "unverified":
        manifest.unlink()

    events = []
    monkeypatch.setattr("mimir.event_logger.log_event_sync",
                        lambda kind, **fields: events.append((kind, fields)))
    state = RepoReviewState(scope)
    auth = replace(_recovery_auth(scope, state), ifc_labels=InformationFlowLabels())
    auth.ifc_state.pr_checkout_author_trust[scope.scope_id] = boundary != "author"
    verdicts = []

    def attest(candidate):
        if boundary == "base_diverged":
            from mimir.access_control import _lease_has_clean_lineage, _lease_head_is_author_attested

            # Isolate both base-exemption guards so neither can mask a mutation
            # of the other in the combined attestation predicate.
            assert not _lease_has_clean_lineage(
                candidate.path, candidate, scope, scope.observed_head_sha, head,
            )
            assert not _lease_head_is_author_attested(
                candidate.path, scope.head_ref, scope.observed_head_sha, head,
                scope=scope, lease=candidate,
            )
        verdict = pr_checkout_lease_attestation(auth, scope, candidate)
        verdicts.append(verdict)
        if not verdict.ok:
            raise LeaseAttestationRefusal(verdict.reason)

    lease, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=state,
        attest_resume=None if boundary == "no_attestation" else attest,
    )
    if boundary is not None:
        assert candidates == ()
        assert _git(lease.path, "rev-parse", "HEAD") == scope.observed_head_sha
        if manifest.exists():
            assert not json.loads(manifest.read_text())["consumed"]
        assert not any(kind == "pr_checkout_lease_recovery_restored" for kind, _ in events)
        if boundary in {
            "missing_lineage", "malformed_lineage", "dirty_lineage",
            "missing_commit", "author", "base_diverged",
            "foreign_repair", "side_merge",
        }:
            assert verdicts and not verdicts[-1].ok
            assert state.checkout_recovery_notices[-1]["detail"] == "lineage_attestation_failed"
        assert_live_pr_checkout_lease(lease)
        return

    assert candidates == (head,)
    assert _git(lease.path, "rev-parse", "HEAD") == head
    assert (lease.path / "repair.txt").read_text() == "finished repair\n"
    assert (lease.path / "base.txt").read_text() == "first base advance\n"
    assert lease.action_scope == scope
    assert lease.base_sha == record["lease"]["base_sha"] != scope.observed_base_sha
    assert lease.lineage == record["lease"]["lineage"]
    assert json.loads(manifest.read_text())["consumed"]
    assert any(kind == "pr_checkout_lease_recovery_restored" for kind, _ in events)
    assert pr_checkout_lease_attestation(auth, scope, lease).ok
    # Exercise the actual typed tool, including its persisted lineage/base
    # update and attestation of both the old and the new base merge.
    assert RepoGitTools(state, auth_context=auth).execute(GitMerge()).ok
    assert (lease.path / "base.txt").read_text() == "second base advance\n"
    assert (lease.path / "repair.txt").is_file()
    assert lease.base_sha == scope.observed_base_sha
    assert pr_checkout_lease_attestation(auth, scope, lease).ok


@pytest.mark.usefixtures("selected_tracked_file_policy")
@pytest.mark.parametrize("shape", [
    "event_only", "changed_base", "stale_scope_base", "narrow_authority", "duplicate_bundle",
])
def test_recovery_bundle_ordinary_scope_restore_shapes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, shape: str,
) -> None:
    from mimir.access_control import pr_checkout_lease_attestation
    from mimir_cultivate.repository import LeaseAttestationRefusal

    repo, prior, root, artifact, head = _reclaimed_repair(
        tmp_path, base_merge=shape in {"changed_base", "stale_scope_base"},
        reclaim=shape != "changed_base",
    )
    scope = replace(prior, event_type="issue_comment")
    if shape == "narrow_authority":
        scope = replace(scope, provenance="server_discovered",
                        allowed_operations=frozenset({RepoPRAction.CHECKOUT.value}))
    if shape == "stale_scope_base":
        # Some ordinary events still carry the forge's older recorded PR base,
        # even though checkout fetches a newer live main.
        (repo / "base.txt").write_text("second base advance\n")
        _git(repo, "commit", "-qam", "advance main again")
        _git(repo, "push", "origin", "main")
    if shape == "changed_base":
        scope = replace(scope, observed_base_sha=_git(repo, "rev-parse", "main"))
        assert artifact.path.exists()
        monkeypatch.setattr("mimir_cultivate.repository._observe_current_pr_head",
                            lambda _: scope.observed_head_sha)
    elif shape == "duplicate_bundle":
        # Identical tips restore once, retaining the other artifact.
        duplicate = artifact.with_name("duplicate.bundle")
        duplicate.write_bytes(artifact.read_bytes())
        record = json.loads(artifact.with_suffix(".json").read_text())
        duplicate.with_suffix(".json").write_text(json.dumps({
            **record, "bundle_id": duplicate.stem,
        }))
    state = RepoReviewState(scope)
    auth = _recovery_auth(scope, state)
    auth.ifc_state.pr_checkout_author_trust[scope.scope_id] = True
    attested = []

    def attest(candidate):
        attested.append(candidate.head_sha)
        verdict = pr_checkout_lease_attestation(auth, scope, candidate)
        if not verdict.ok:
            raise LeaseAttestationRefusal(verdict.reason)

    lease, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=state, attest_resume=attest,
    )
    if shape == "duplicate_bundle":
        assert candidates == (head,)
        assert _git(lease.path, "rev-parse", "HEAD") == head
        assert attested == [head]
        selected, other = sorted((artifact, duplicate), key=lambda p: p.stem, reverse=True)
        notice, = state.checkout_recovery_notices
        assert notice["reason"] == "recovery_bundle_superseded"
        assert notice["bundle_id"] == other.stem and notice["superseded_by"] == selected.stem
        assert json.loads(selected.with_suffix(".json").read_text())["consumed"]
        assert json.loads(other.with_suffix(".json").read_text())["superseded_by"] == selected.stem
    else:
        assert candidates == (head,)
        assert _git(lease.path, "rev-parse", "HEAD") == head
        assert lease.action_scope == scope
        assert pr_checkout_lease_attestation(auth, scope, lease).ok
        if shape == "changed_base":
            assert lease.path == artifact.path
            assert list((root / ".recovery").glob("*.json")) == []
        else:
            assert json.loads(artifact.with_suffix(".json").read_text())["consumed"]


@pytest.mark.usefixtures("selected_tracked_file_policy")
@pytest.mark.parametrize("boundary", [
    None, "draft", "moved_head", "stale_scope", "forge_moved", "foreign_principal", "another_branch",
    "prior_scope_identity", "prior_head_remote", "missing_prior_scope", "retargeted_base",
    "no_attestation", "lineage", "author",
    "missing_publication", "unverified_base", "rewritten_base", "unreachable_scoped_base",
    "active", "active_same_scope",
])
def test_retained_repair_handoff(tmp_path, monkeypatch, boundary):
    from mimir.access_control import pr_checkout_lease_attestation
    from mimir.event_logger import EventLogger
    from mimir_cultivate import repository

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setattr("mimir.event_logger._logger", EventLogger(tmp_path / "events.jsonl", session_id="lease"))
    repo, prior, root, retained, head = _reclaimed_repair(
        tmp_path, reclaim=False, partial_repair=True, base_merge=boundary != "unverified_base",
    )
    scope = replace(prior, event_type="issue_comment")
    if boundary == "active_same_scope":
        scope = prior
    elif boundary in {"moved_head", "stale_scope", "forge_moved"}:
        # The new publication is already contained in the candidate; no
        # extra merge commit is needed, but the repair still has to re-attest.
        published = _git(retained.path, "rev-parse", f"{head}^")
        _git(retained.path, "push", "origin", f"{published}:{prior.destination_ref}")
        if boundary == "moved_head":
            scope = replace(scope, observed_head_sha=published)
    elif boundary == "foreign_principal":
        scope = replace(scope, principal="different-bot")
    elif boundary == "another_branch":
        scope = replace(scope, destination_ref="refs/heads/other")
        _git(repo, "push", "origin", f"{prior.observed_head_sha}:{scope.destination_ref}")
    elif boundary in {"prior_scope_identity", "prior_head_remote"}:
        recorded_scope = (replace(prior, head_remote="other") if boundary == "prior_head_remote"
                          else replace(prior, head_repo="another/repo"))
        retained = replace(retained, action_scope=recorded_scope, scope_id=recorded_scope.scope_id)
    elif boundary == "missing_prior_scope":
        retained = replace(retained, action_scope=None)
    elif boundary == "retargeted_base":
        scope = replace(scope, base_ref="release")
        _git(repo, "push", "origin", "main:release")
    elif boundary == "lineage":
        retained.lineage[head] = False
    elif boundary == "missing_publication":
        _git(retained.path, "update-ref", "-d", repository.PUBLISHED_HEAD_REF)
    elif boundary in {None, "draft", "unverified_base", "rewritten_base", "unreachable_scoped_base"}:
        # Advance beyond the producing turn's verified base on the same PR.
        _git(repo, "checkout", "-B", "next-main",
             prior.observed_base_sha if boundary == "rewritten_base" else "main")
        (repo / "main.txt").write_text("new main work\n")
        _git(repo, "add", "main.txt")
        _git(repo, "commit", "-qm", "advance main")
        if boundary == "unreachable_scoped_base":
            _git(retained.path, "fetch", str(repo), "next-main")
        else:
            _git(repo, "push", "--force", "origin", "HEAD:main")
        if boundary != "rewritten_base":
            scope = replace(scope, observed_base_sha=_git(repo, "rev-parse", "HEAD"))
        if boundary == "unverified_base":
            retained = replace(retained, verified_base_sha=None)
        if boundary == "draft":
            (retained.path / "draft.txt").write_text("uncommitted draft\n")

    metadata = retained.path / repository._METADATA
    repository._write_recovery_record(metadata, repository._metadata(retained))
    before = metadata.read_bytes()
    forge_head = published if boundary == "forge_moved" else scope.observed_head_sha
    monkeypatch.setattr(repository, "_observe_current_pr_head", lambda _: forge_head)
    monkeypatch.setattr("mimir_cultivate.scheduler.active_pr_checkout_lease_paths",
                        lambda: {retained.path} if boundary in {"active", "active_same_scope"} else set())
    state = RepoReviewState(scope)
    auth = _recovery_auth(scope, state)
    auth.ifc_state.pr_checkout_author_trust[scope.scope_id] = boundary != "author"
    attestations = []

    def attest(candidate):
        attestations.append(candidate.scope_id)
        verdict = pr_checkout_lease_attestation(auth, scope, candidate)
        if not verdict.ok:
            raise repository.LeaseAttestationRefusal(verdict.reason, existing=True)

    def acquire():
        return repository.acquire_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=root, review_state=state,
            attest_resume=None if boundary == "no_attestation" else attest,
        )

    if boundary in {None, "draft", "moved_head"}:
        lease, candidates = acquire()
        assert lease.path == retained.path and candidates == (head,)
        assert lease.head_sha == state.git_expected_head == head
        assert attestations == [scope.scope_id]
        assert lease.scope_id == scope.scope_id != prior.scope_id
        assert lease.scope_base_sha == scope.observed_base_sha
        assert lease.base_sha == lease.verified_base_sha == retained.base_sha
        repository.assert_live_pr_checkout_lease(lease)
        assert pr_checkout_lease_attestation(auth, scope, lease).ok
        if boundary == "moved_head":
            assert state.remerge_needs_test
        if boundary == "draft":
            [notice] = state.checkout_recovery_notices
            assert notice["reason"] == "prior_turn_draft_archived"
            with tarfile.open(Path(notice["artifact"]) / "untracked.tar") as archive:
                assert archive.extractfile("draft.txt").read() == b"uncommitted draft\n"
            assert not (lease.path / "draft.txt").exists()
        return

    # Capture the failure without pytest.raises so deleting a guard fails a
    # normal assertion in this test, including when it is run by a mutant.
    try:
        acquire()
    except (RuntimeError, repository.LeaseAttestationRefusal):
        pass
    else:
        pytest.fail("unsafe retained PR repair was admitted")
    assert state.checkout_lease is None
    assert metadata.is_file() and metadata.read_bytes() == before
    assert _git(retained.path, "rev-parse", "HEAD") == head
    [notice] = state.checkout_recovery_notices
    bundle = root / ".recovery" / f"{notice['bundle_id']}.bundle"
    assert f"mimir cultivate pr-lease recovery restore {bundle.stem}" in notice["message"]
    if boundary in {"active", "active_same_scope"}:
        assert not bundle.exists()
        return
    assert repository._read_recovery_record(bundle, root)["head"] == head
    if boundary == "foreign_principal":
        # Prove the refusal's exact bundle is independently restorable under
        # the matching authority, even after the original checkout is gone.
        retained.path.rename(tmp_path / "offline-checkout")
        clean = create_pr_checkout_lease(prior, owner=prior.principal, lease_root=root)
        monkeypatch.setattr("mimir_cultivate.forge._client", lambda *_: object())
        monkeypatch.setattr("mimir_cultivate.forge.pr_trust_verdict", lambda *_: True)
        restored = repository.restore_pr_lease_recovery(bundle.stem, root)
        assert restored["status"] == "restored"
        assert restored["candidate_commits"] == (head,)
        assert _git(clean.path, "rev-parse", "HEAD") == head


@pytest.mark.usefixtures("selected_tracked_file_policy")
@pytest.mark.parametrize("case", [
    "clean", "main_merge", "conflict", "conflict_retry", "conflict_target_rewritten", "conditional", "rewrite",
    "fetch", "fetch_mismatch", "publication_changed", "untrusted", "foreign_repair", "side_merge",
])
def test_retained_repair_after_pr_head_moves(tmp_path, monkeypatch, case):
    from mimir.access_control import (
        ScopedPRGrants, _SCOPED_PR_ISSUER, observe_scoped_pr_checkout,
        pr_checkout_lease_attestation,
    )
    from mimir.event_logger import EventLogger
    from mimir.plugins.core import selected_policy_registry
    from mimir_cultivate import forge, repository
    from mimir_cultivate.policy import RepoPRScopeRegistry, _live_scoped_pr_lease

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setattr("mimir.event_logger._logger", EventLogger(tmp_path / "events.jsonl", session_id="lease"))
    repo, prior, root, retained, repair = _reclaimed_repair(
        tmp_path, reclaim=False, base_merge=True, foreign_repair=case == "foreign_repair",
        side_merge=case == "side_merge",
    )
    monkeypatch.setenv("GITHUB_REPOS", prior.canonical_repo)
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(root))
    prior = replace(prior, head_repo="contributor/fork", pull_request_author="contributor")
    retained = replace(retained, scope_id=prior.scope_id, action_scope=prior)
    metadata = retained.path / repository._METADATA
    repository._write_recovery_record(metadata, repository._metadata(retained))
    before = metadata.read_bytes()
    anchor = prior.observed_head_sha
    _git(repo, "checkout", "-B", "author-update", prior.observed_base_sha if case == "rewrite" else anchor)
    (repo / "author.txt").write_text("author change\n")
    conflict = case in {"conflict", "conflict_retry", "conflict_target_rewritten"}
    if conflict:
        (repo / "repair.txt").write_text("different author change\n")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "update pull request")
    if case == "main_merge":
        _git(repo, "merge", "--no-ff", "--no-edit", "main")
    head = _git(repo, "rev-parse", "HEAD")
    if case != "fetch_mismatch":
        _git(repo, "push", "--force", "origin", f"HEAD:{prior.destination_ref}")
    scope = replace(prior, observed_head_sha=head, event_type="issue_comment")
    protocols = selected_policy_registry().scoped_actions
    target = scope.canonical_repo, scope.pr_number

    def checkout_turn():
        state = RepoReviewState(scope)
        grants = ScopedPRGrants(scope.principal, (scope,), protocols=protocols, _issuer=_SCOPED_PR_ISSUER)
        auth = replace(
            _recovery_auth(scope, state), scoped_pr_grants=grants,
            repo_pr_scope_registry=RepoPRScopeRegistry((state,)),
            ifc_labels=InformationFlowLabels(),
        )
        runtime = SimpleNamespace(context=auth, pre_turn_checkout=True)
        monkeypatch.setattr(forge, "remediation_checkout_preflight", lambda *_: (state, None))
        token = grants.consume_checkout(scope.owner, scope)
        checkout = repository.checkout_scoped_pr(*target, runtime)
        return state, grants, auth, runtime, token, checkout

    reviews = []
    trust_checks = []

    def author_is_trusted(repo, login):
        trust_checks.append((repo, login))
        return case != "untrusted"

    client = SimpleNamespace(
        get_pull_request_identity=lambda repo, number: SimpleNamespace(
            number=number, head_sha=head, repo=repo, head_repo=scope.head_repo, author="contributor",
        ),
        get_head_commit_identity=lambda _: (True, "latest-committer"),
        author_is_trusted=author_is_trusted,
        rerequest_review=lambda current, reviewer: reviews.append((current.observed_head_sha, reviewer)),
    )
    monkeypatch.setattr(forge, "_client", lambda _: client)
    monkeypatch.setattr(repository, "_observe_current_pr_head", lambda _: head)
    if case in {"fetch", "publication_changed"}:
        original = repository.acquire_pr_checkout_lease
        publication_reads = 0

        def runner(argv):
            nonlocal publication_reads
            if case == "fetch" and "fetch" in argv and argv[-1] == scope.destination_ref:
                return subprocess.CompletedProcess(argv, 1, "", "PR head fetch failed")
            if case == "publication_changed" and argv[-1] == f"{repository.PUBLISHED_HEAD_REF}^{{commit}}":
                publication_reads += 1
                if publication_reads == 2:
                    return subprocess.CompletedProcess(argv, 0, head + "\n", "")
            return repository._default_runner(argv)

        monkeypatch.setattr(repository, "acquire_pr_checkout_lease", lambda *a, **kw: original(
            *a, **kw, runner=runner,
        ))

    state, grants, auth, runtime, token, checkout = checkout_turn()
    failure_reasons = {
        "rewrite": "checkout_state_mismatch",
        "fetch": "checkout_state_mismatch",
        "fetch_mismatch": "checkout_state_mismatch",
        "publication_changed": "checkout_state_mismatch",
        "untrusted": "no_author_trust",
        "foreign_repair": "commit_identity_mismatch",
        "side_merge": "merge_parent_mismatch",
    }
    if case in failure_reasons:
        assert checkout["status"] == "attestation_refused"
        assert checkout["reason"] == failure_reasons[case]
        if case == "rewrite":
            assert "PR head history was rewritten" in checkout["message"]
        assert state.checkout_lease is None and metadata.read_bytes() == before
        assert _git(retained.path, "rev-parse", "HEAD") == repair
        [notice] = checkout["details"]["retained_leases"]
        bundle = root / ".recovery" / f"{notice['bundle_id']}.bundle"
        assert f"`mimir cultivate pr-lease recovery restore {bundle.stem}`" in notice["message"]
        assert repository._read_recovery_record(bundle, root)["head"] == repair
        if case == "untrusted":
            assert trust_checks == [(scope.canonical_repo, "latest-committer")]
        return

    assert checkout["status"] == "resumed", checkout
    assert checkout["candidate_commits"] == (repair,)
    [notice] = checkout["preserved_prior_work"]
    assert notice["reason"] == "retained_repair_head_advanced" and "repo_merge" in notice["message"]
    lease = state.checkout_lease
    assert lease.path == retained.path and lease.scope_id == scope.scope_id
    assert observe_scoped_pr_checkout(auth, scope, state, token, scope.owner, protocols[scope.owner])
    assert _live_scoped_pr_lease(scope, state, tool_name="repo_push", turn_nonce=grants.nonce) is None
    assert _live_scoped_pr_lease(scope, state, tool_name="repo_merge", turn_nonce=grants.nonce) is lease

    if conflict:
        with pytest.raises(repository.ToolException, match=r"\[merge_conflict\].*repair\.txt"):
            repository.repo_merge.func(*target, runtime)
        assert "repair.txt" in repository.repo_unmerged.func(*target, runtime)["stdout"]
        assert _live_scoped_pr_lease(scope, state, tool_name="edit_file", turn_nonce=grants.nonce) is lease
        assert _live_scoped_pr_lease(scope, state, tool_name="repo_push", turn_nonce=grants.nonce) is None
        assert _git(lease.path, "rev-parse", "MERGE_HEAD") == head
        (lease.path / "repair.txt").write_text("both intents preserved\n")
        assert repository.repo_stage.func(*target, ("repair.txt",), runtime)["ok"]
        receipt = state.interrupted_operation
        object.__setattr__(state, "interrupted_operation", None)
        try:
            with pytest.raises(repository.ToolException, match="missing matching PR head merge authority"):
                repository.repo_commit.func(*target, ("repair.txt",), "Resolve PR head merge", runtime)
        finally:
            object.__setattr__(state, "interrupted_operation", receipt)
        if case == "conflict_target_rewritten":
            old_target = head
            _git(repo, "checkout", "-B", "rewrite", anchor)
            _git(repo, "commit", "--allow-empty", "-qm", "new sibling of interrupted target")
            _git(repo, "push", "--force", "origin", f"HEAD:{scope.destination_ref}")
            head = _git(repo, "rev-parse", "HEAD")
            scope = replace(scope, observed_head_sha=head)
            state, _, _, _, _, checkout = checkout_turn()
            assert checkout["status"] == "attestation_refused", checkout
            assert "interrupted merge target is not part of the verified PR head" in checkout["message"]
            assert state.checkout_lease is None
            assert _git(lease.path, "rev-parse", "MERGE_HEAD") == old_target
            assert (lease.path / "repair.txt").read_text() == "both intents preserved\n"
            return
        if case == "conflict_retry":
            with pytest.raises(RuntimeError, match="fresh checkout attestation"):
                recover_pr_checkout_lease(lease.path, scope, owner=scope.principal, lease_root=root)
            state, grants, auth, runtime, token, checkout = checkout_turn()
            assert checkout["status"] == "recovery", checkout
            assert state.checkout_lease.recovery_id != lease.recovery_id
            lease = state.checkout_lease
            assert observe_scoped_pr_checkout(auth, scope, state, token, scope.owner, protocols[scope.owner])
            assert _live_scoped_pr_lease(scope, state, tool_name="repo_commit", turn_nonce=grants.nonce) is lease
        assert repository.repo_commit.func(*target, ("repair.txt",), "Resolve PR head merge", runtime)["ok"]
    else:
        assert repository.repo_merge.func(*target, runtime)["ok"]

    merged = _git(lease.path, "rev-parse", "HEAD")
    assert _git(lease.path, "show", "-s", "--format=%P", merged).split() == [repair, head]
    assert (lease.path / "author.txt").read_text() == "author change\n"
    assert (lease.path / "repair.txt").read_text() == (
        "both intents preserved\n" if conflict else "finished repair\n"
    )
    assert lease.base_sha == retained.base_sha
    assert head not in lease.lineage and lease.lineage[merged] is True
    assert pr_checkout_lease_attestation(auth, scope, lease).ok
    assert _live_scoped_pr_lease(scope, state, tool_name="repo_push", turn_nonce=grants.nonce) is lease
    assert repository.repo_push.func(*target, runtime)["code"] == "base_remerge_tests_required"
    from tests.test_repo_tools import _configure_test_suites, _local_contained_runner, _test_checkout_factory

    _configure_test_suites(tmp_path, state, test_suites=[{
        "name": "focused", "default": True, "command": "/usr/bin/grep -qE 'repair|preserved'",
        "selector_suffixes": [".txt"],
    }])
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE", raising=False)
    tested = asyncio.run(repository.RepoProjectTests(
        state, runner=_local_contained_runner, checkout_factory=_test_checkout_factory,
    ).execute(("repair.txt",)))
    assert tested.ok and tested.remerge_test_evidence and not tested.full_suite_evidence
    assert state.remerge_tested_head == merged
    if case == "conditional":
        original = repository.RepoGitTools._command

        def race(self, argv, **kwargs):
            # A rewind after the ls-remote precheck would still let a plain
            # fast-forward push succeed; only the exact lease can reject it.
            if argv[0] == "push":
                _git(repo, "push", "--force", "origin", f"{anchor}:{scope.destination_ref}")
            return original(self, argv, **kwargs)

        monkeypatch.setattr(repository.RepoGitTools, "_command", race)
        with pytest.raises(repository.ToolException, match="stale info"):
            repository.repo_push.func(*target, runtime)
        assert _git(repo, "ls-remote", "origin", scope.destination_ref).split()[0] == anchor
        return
    assert repository.repo_push.func(*target, runtime)["ok"]
    assert _git(repo, "ls-remote", "origin", scope.destination_ref).split()[0] == merged
    assert forge.pr_rerequest_review.func(*target, "reviewer", runtime)["status"] == "review_rerequested"
    assert reviews == [(merged, "reviewer")]


@pytest.mark.usefixtures("selected_tracked_file_policy")
def test_recovery_bundle_lineage_cannot_be_overridden_by_target(tmp_path: Path) -> None:
    from mimir.access_control import pr_checkout_lease_attestation
    from mimir_cultivate.repository import (
        LeaseAttestationRefusal, _default_runner, _metadata, _restore_reclaimed_bundles,
    )

    _repo, scope, root, bundle, head = _reclaimed_repair(tmp_path, partial_repair=True)
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    _git(lease.path, "fetch", str(bundle), scope.destination_ref)
    partial = _git(lease.path, "rev-parse", f"{head}^")
    _git(lease.path, "merge", "--ff-only", partial)
    lease = replace(lease, head_sha=partial, lineage={partial: True})
    metadata = lease.path / ".git/mimir-pr-checkout-lease.json"
    metadata.write_text(json.dumps(_metadata(lease)))
    manifest = bundle.with_suffix(".json")
    record = json.loads(manifest.read_text())
    record["lease"]["lineage"][partial] = False
    manifest.write_text(json.dumps(record))
    state = RepoReviewState(scope)
    state.attach_checkout_lease(lease)
    state.record_git_head(scope.scope_id, partial)
    auth = _recovery_auth(scope, state)
    auth.ifc_state.pr_checkout_author_trust[scope.scope_id] = True
    assert pr_checkout_lease_attestation(auth, scope, lease).ok

    def attest(candidate):
        verdict = pr_checkout_lease_attestation(auth, scope, candidate)
        if not verdict.ok:
            raise LeaseAttestationRefusal(verdict.reason)

    unchanged, candidates = _restore_reclaimed_bundles(
        lease, scope, review_state=state, runner=_default_runner, attest_resume=attest,
    )
    assert unchanged is lease and candidates == ()
    assert _git(lease.path, "rev-parse", "HEAD") == partial
    assert state.checkout_lease is lease and state.git_expected_head == partial
    assert not json.loads(manifest.read_text())["consumed"]
    assert state.checkout_recovery_notices[-1]["detail"] == "lineage_attestation_failed"


@pytest.mark.usefixtures("selected_tracked_file_policy")
@pytest.mark.parametrize("entrypoint", ["acquire", "cli"])
def test_recovery_bundle_advanced_publication_rederives_consumed_scope(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture,
    entrypoint: str,
) -> None:
    import argparse
    from mimir.access_control import pr_checkout_lease_attestation
    from mimir_cultivate.repository import _metadata
    from mimir_cultivate.setup import add_argparse, dispatch

    # Reclaim real history P0 -> P1 -> W, then publish only P1. The bundle
    # remains internally valid: the consumed publication head/scope must be
    # re-derived, not bound to the reclaim-time snapshot.
    repo, prior, root, bundle, head = _reclaimed_repair(tmp_path, partial_repair=True)
    manifest = bundle.with_suffix(".json")
    original_manifest = manifest.read_bytes()
    _git(repo, "fetch", str(bundle), prior.destination_ref)
    published = _git(repo, "rev-parse", f"{head}^")
    assert prior.observed_head_sha != published != head
    _git(repo, "merge-base", "--is-ancestor", prior.observed_head_sha, published)
    _git(repo, "merge-base", "--is-ancestor", published, head)
    _git(repo, "push", "origin", f"{published}:{prior.destination_ref}")
    scope = replace(prior, observed_head_sha=published)
    assert scope.scope_id != prior.scope_id
    assert scope.canonical_repo == prior.canonical_repo
    assert scope.pr_number == prior.pr_number and scope.head_ref == prior.head_ref
    assert json.loads(original_manifest)["published_head"] == prior.observed_head_sha
    events = []
    monkeypatch.setattr("mimir.event_logger.log_event_sync",
                        lambda kind, **fields: events.append((kind, fields)))

    if entrypoint == "acquire":
        state = RepoReviewState(scope)
        auth = _recovery_auth(scope, state)
        auth.ifc_state.pr_checkout_author_trust[scope.scope_id] = True

        def attest(candidate):
            verdict = pr_checkout_lease_attestation(auth, scope, candidate)
            assert verdict.ok, verdict.reason

        lease, candidates = acquire_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=root, review_state=state,
            attest_resume=attest,
        )
        notices = state.checkout_recovery_notices
        assert candidates == (head,)
    else:
        lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
        monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(root))
        monkeypatch.setattr("mimir_cultivate.scheduler.active_pr_checkout_lease_paths", lambda: set())
        monkeypatch.setattr("mimir_cultivate.forge._client", lambda *_: object())
        monkeypatch.setattr("mimir_cultivate.forge.pr_trust_verdict", lambda *_: True)
        parser = argparse.ArgumentParser()
        add_argparse(parser.add_subparsers())
        assert dispatch(parser.parse_args([
            "cultivate", "pr-lease", "recovery", "restore", bundle.stem,
        ])) == 0
        output = capsys.readouterr()
        assert output.err == ""
        result = json.loads(output.out)
        assert result["status"] == "restored"
        assert result["candidate_commits"] == [head]
        notices = result["notices"]

    assert notices == []
    assert _git(lease.path, "rev-parse", "HEAD") == head
    if entrypoint == "acquire":
        assert lease.head_sha == head
    assert (lease.path / "repair.txt").exists()
    assert (lease.path / "partial.txt").read_text() == "publishable part of repair\n"
    assert json.loads((lease.path / ".git/mimir-pr-checkout-lease.json").read_text())["head_sha"] == head
    assert json.loads(manifest.read_text())["consumed"] is True
    assert any(kind == "pr_checkout_lease_recovery_restored" for kind, _ in events)


@pytest.mark.parametrize("kind", ["rewrite", "advanced_sibling", "bundle_publication_rewrite"])
def test_recovery_bundle_stranded_on_divergence(
    tmp_path: Path, kind: str,
) -> None:
    from mimir_cultivate.repository import PUBLISHED_HEAD_REF

    repo, scope, root, bundle, head = _reclaimed_repair(tmp_path)
    if kind == "bundle_publication_rewrite":
        # Preserve a real second reclaim whose publication proof is not an
        # ancestor of the current published head, although its work tip is.
        lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
        _git(lease.path, "checkout", "-B", "other", scope.observed_base_sha)
        (lease.path / "other.txt").write_text("rewritten publication\n")
        _git(lease.path, "add", "other.txt")
        _git(lease.path, "commit", "-qm", "other history")
        other = _git(lease.path, "rev-parse", "HEAD")
        _git(lease.path, "checkout", scope.head_ref)
        _git(lease.path, "update-ref", PUBLISHED_HEAD_REF, other)
        _git(lease.path, "fetch", str(bundle), scope.destination_ref)
        _git(lease.path, "reset", "--hard", head)
        # Remove the first artifact's restore authority without deleting it.
        manifest = bundle.with_suffix(".json")
        record = json.loads(manifest.read_text())
        record["consumed"] = True
        manifest.write_text(json.dumps(record))
        expired = _expire_lease(lease)
        result, = reclaim_expired_pr_checkout_leases(
            root, now=expired + timedelta(seconds=1), event_logger=lambda *_a, **_k: None,
        )
        bundle = result.recovery_bundle
    else:
        start = scope.observed_base_sha if kind == "rewrite" else scope.observed_head_sha
        _git(repo, "checkout", "-B", "replacement", start)
        (repo / "new.txt").write_text("published elsewhere\n")
        _git(repo, "add", "new.txt")
        _git(repo, "commit", "-qm", "published elsewhere")
        published = _git(repo, "rev-parse", "HEAD")
        _git(repo, "push", "--force", "origin", f"HEAD:{scope.head_ref}")
        scope = replace(scope, observed_head_sha=published)
    state = RepoReviewState(scope)
    lease, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=state,
    )
    assert candidates == ()
    assert _git(lease.path, "rev-parse", "HEAD") == scope.observed_head_sha
    notice, = state.checkout_recovery_notices
    assert notice["reason"] == "recovery_bundle_stranded"
    assert notice["bundle_id"] == bundle.stem
    assert notice["head"] == head and notice["published_head"] == scope.observed_head_sha
    assert notice["detail"] == (
        "work_not_descendant" if kind == "advanced_sibling" else "published_history_rewritten"
    )
    assert json.loads(bundle.with_suffix(".json").read_text())["consumed"] is False


@pytest.mark.parametrize("boundary", [
    "home", "home_id", "lease_root", "producer", "version", "bundle_id", "sha256", "scope_id", "canonical_repo",
    "canonical_origin", "owner", "source_root", "pr_number", "destination_ref", "branch",
])
def test_recovery_bundle_identity_boundary(tmp_path: Path, boundary: str) -> None:
    _repo, scope, root, bundle, _head = _reclaimed_repair(tmp_path)
    manifest = bundle.with_suffix(".json")
    record = json.loads(manifest.read_text())
    if boundary in record:
        record[boundary] = "another-home-or-bundle"
    else:
        record["lease"][boundary] = 99 if boundary == "pr_number" else "another-scope"
    manifest.write_text(json.dumps(record))
    lease, candidates = acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    assert candidates == ()
    assert _git(lease.path, "rev-parse", "HEAD") == scope.observed_head_sha
    assert json.loads(manifest.read_text())["consumed"] is False


@pytest.mark.usefixtures("selected_tracked_file_policy")
@pytest.mark.parametrize("refusal", [None, "lineage", "author"])
def test_recovery_bundle_cli_lists_restores_and_preserves_attestation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture, refusal: str | None,
) -> None:
    import argparse
    from mimir.access_control import pr_checkout_lease_attestation
    from mimir_cultivate.setup import add_argparse, dispatch
    from mimir_cultivate.repository import (
        _metadata, acknowledge_pr_checkout_lease_wake, pending_pr_checkout_lease_wakes,
    )

    _repo, scope, root, bundle, head = _reclaimed_repair(tmp_path)
    # The CLI operates on the PR's current clean lease, not a new ad hoc clone.
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    if refusal == "lineage":
        manifest = bundle.with_suffix(".json")
        record = json.loads(manifest.read_text())
        record["lease"]["lineage"] = {head: False}
        manifest.write_text(json.dumps(record))
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(root))
    monkeypatch.setattr("mimir_cultivate.forge._client", lambda *_: object())
    monkeypatch.setattr("mimir_cultivate.forge.pr_trust_verdict", lambda *_: refusal != "author")
    parser = argparse.ArgumentParser()
    add_argparse(parser.add_subparsers())

    def command(*args):
        from mimir.plugins.core import core_policy_registry, policy_scope

        # Operator discovery also works when Cultivate is not the runtime policy.
        with policy_scope(core_policy_registry()):
            return dispatch(parser.parse_args(["cultivate", "pr-lease", "recovery", *args]))

    assert command("list") == 0
    listed, = json.loads(capsys.readouterr().out)
    assert listed.pop("heads")[scope.destination_ref] == head
    assert datetime.fromisoformat(listed.pop("created_at")).tzinfo is not None
    assert listed == {
        "bundle_id": bundle.stem, "repository": scope.canonical_repo,
        "pull_request": scope.pr_number, "scope_id": scope.scope_id,
        "branch": scope.head_ref, "head": head, "published_head": scope.observed_head_sha,
        "status": "available",
    }
    acknowledge_pr_checkout_lease_wake(bundle, root)
    assert command("restore", bundle.stem) == (0 if refusal is None else 1)
    output = capsys.readouterr()
    if refusal is not None:
        assert ("lineage_commit_mismatch" if refusal == "lineage" else "no_author_trust") in output.err
        assert _git(lease.path, "rev-parse", "HEAD") == scope.observed_head_sha
        assert json.loads((lease.path / ".git/mimir-pr-checkout-lease.json").read_text()) == _metadata(lease)
        assert not json.loads(bundle.with_suffix(".json").read_text())["consumed"]
        assert not pending_pr_checkout_lease_wakes(root)
        return
    assert json.loads(output.out)["status"] == "restored"
    assert _git(lease.path, "rev-parse", "HEAD") == head
    wakes = pending_pr_checkout_lease_wakes(root)
    assert len(wakes) == 1
    (pending, record), = wakes
    assert pending == bundle and record["restored_into"] == str(lease.path)
    assert json.loads((lease.path / ".git/mimir-pr-checkout-lease.json").read_text())[
        "explicit_restore_head"
    ] == head
    next_state = RepoReviewState(scope)
    auth = _recovery_auth(scope, next_state)
    auth.ifc_state.pr_checkout_author_trust[scope.scope_id] = True

    def attest(candidate):
        result = pr_checkout_lease_attestation(auth, scope, candidate)
        assert result.ok, result.reason

    resumed, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=next_state, attest_resume=attest,
    )
    assert resumed.head_sha == head and candidates == (head,)
    assert command("restore", bundle.stem) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "consumed"


@pytest.mark.parametrize("target", ["missing", "outside", "symlink", "parent"])
def test_restored_lease_wake_requires_existing_checkout_in_root(tmp_path, target):
    from mimir_cultivate import repository

    _, _, root, bundle, _ = _reclaimed_repair(tmp_path)
    restored_path = {
        "missing": root / "missing",
        "outside": tmp_path,
        "symlink": root / "alias",
        "parent": root / "..",
    }[target]
    if target == "symlink":
        checkout = root / "checkout"
        checkout.mkdir()
        restored_path.symlink_to(checkout, target_is_directory=True)
    record = repository._read_recovery_record(bundle, root)
    repository._write_recovery_record(bundle.with_suffix(".json"), {
        **record, "consumed": True, "wake_pending": True, "restored_into": str(restored_path),
    })
    assert not repository.pending_pr_checkout_lease_wakes(root)


@pytest.mark.parametrize("boundary", [
    "consumed_type", "record_symlink", "bundle_symlink", "head", "published_head",
    "missing_manifest", "missing_published",
])
def test_recovery_bundle_fail_closed_artifacts(tmp_path: Path, boundary: str) -> None:
    from mimir_cultivate.repository import _bundle_digest

    repo, scope, root, bundle, head = _reclaimed_repair(tmp_path)
    manifest = bundle.with_suffix(".json")
    record = json.loads(manifest.read_text())
    if boundary == "consumed_type":
        record["consumed"] = None
    elif boundary in {"head", "published_head"}:
        record[boundary] = scope.observed_base_sha
    elif boundary == "missing_published":
        record["published_head"] = None
    manifest.write_text(json.dumps(record))
    if boundary in {"record_symlink", "bundle_symlink"}:
        target = manifest if boundary == "record_symlink" else bundle
        saved = target.with_suffix(".saved")
        target.rename(saved)
        target.symlink_to(saved)
    elif boundary == "missing_manifest":
        manifest.unlink()
    if boundary in {"head", "published_head"}:
        # The digest still matches: manifest/ref consistency is a distinct guard.
        assert record["sha256"] == _bundle_digest(bundle)
        with pytest.raises(RuntimeError, match="advertised head mismatch"):
            acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
        leases = [p for p in root.iterdir() if p.is_dir() and not p.name.startswith(".")]
        assert len(leases) == 1
        assert _git(leases[0], "rev-parse", "HEAD") == scope.observed_head_sha
    else:
        lease, candidates = acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
        assert candidates == ()
        assert _git(lease.path, "rev-parse", "HEAD") == scope.observed_head_sha


@pytest.mark.parametrize("boundary", [
    "dirty", "branch", "origin", "expired", "ancestry_error", "pending", "alternate",
])
def test_recovery_bundle_target_refusals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, boundary: str,
) -> None:
    from mimir_cultivate.repository import _restore_reclaimed_bundles, RepoTestPendingRefusal

    repo, scope, root, bundle, head = _reclaimed_repair(tmp_path)
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    if boundary == "dirty":
        (lease.path / "draft.txt").write_text("do not discard\n")
    elif boundary == "branch":
        _git(lease.path, "checkout", "-b", "other")
    elif boundary == "origin":
        _git(lease.path, "remote", "set-url", "origin", str(repo))
    elif boundary == "expired":
        _expire_lease(lease)
    elif boundary == "pending":
        def pending(*_args):
            raise RepoTestPendingRefusal("pending-job")

        monkeypatch.setattr("mimir_cultivate.repository._assert_pr_checkout_unreserved", pending)
    elif boundary == "alternate":
        (lease.path / ".git/objects/info/alternates").write_text(str(repo / ".git/objects") + "\n")

    def runner(args):
        if boundary == "ancestry_error" and "merge-base" in args:
            return subprocess.CompletedProcess(args, 128, "", "inspection failed")
        return subprocess.run(args, capture_output=True, text=True)

    with pytest.raises((RuntimeError, RepoTestPendingRefusal)):
        _restore_reclaimed_bundles(
            lease, scope, review_state=RepoReviewState(scope), runner=runner, attest_resume=None,
        )
    assert _git(lease.path, "rev-parse", "HEAD") == scope.observed_head_sha
    assert not json.loads(bundle.with_suffix(".json").read_text())["consumed"]
    if boundary == "dirty":
        assert (lease.path / "draft.txt").read_text() == "do not discard\n"


def test_recovery_bundle_does_not_replace_another_local_candidate(tmp_path: Path) -> None:
    from mimir_cultivate.repository import _metadata

    _repo, scope, root, bundle, head = _reclaimed_repair(tmp_path)
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    (lease.path / "different.txt").write_text("another local repair\n")
    _git(lease.path, "add", "different.txt")
    _git(lease.path, "commit", "-qm", "different repair")
    other = _git(lease.path, "rev-parse", "HEAD")
    lease = replace(lease, head_sha=other)
    (lease.path / ".git/mimir-pr-checkout-lease.json").write_text(json.dumps(_metadata(lease)))
    state = RepoReviewState(scope)
    resumed, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=state,
    )
    assert candidates == (other,)
    assert _git(resumed.path, "rev-parse", "HEAD") == other
    assert state.checkout_recovery_notices[0]["detail"] == "lease_head_not_ancestor"
    assert not json.loads(bundle.with_suffix(".json").read_text())["consumed"]


@pytest.mark.usefixtures("selected_tracked_file_policy")
def test_recovery_bundle_cli_refuses_live_turn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mimir_cultivate.repository import restore_pr_lease_recovery

    _repo, scope, root, bundle, head = _reclaimed_repair(tmp_path)
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    monkeypatch.setattr("mimir_cultivate.scheduler.active_pr_checkout_lease_paths", lambda: {lease.path})
    monkeypatch.setattr("mimir_cultivate.forge._client", lambda *_: object())
    monkeypatch.setattr("mimir_cultivate.forge.pr_trust_verdict", lambda *_: True)
    with pytest.raises(RuntimeError, match="live turn"):
        restore_pr_lease_recovery(bundle.stem, root)
    assert _git(lease.path, "rev-parse", "HEAD") == scope.observed_head_sha
    assert not json.loads(bundle.with_suffix(".json").read_text())["consumed"]


@pytest.mark.parametrize("count", [0, 2])
def test_recovery_bundle_cli_requires_one_current_lease(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, count: int,
) -> None:
    from mimir_cultivate.repository import restore_pr_lease_recovery

    _repo, scope, root, bundle, head = _reclaimed_repair(tmp_path)
    leases = [
        create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
        for _ in range(count)
    ]
    monkeypatch.setattr("mimir_cultivate.forge._client", lambda *_: object())
    monkeypatch.setattr("mimir_cultivate.forge.pr_trust_verdict", lambda *_: True)
    with pytest.raises(RuntimeError, match="exactly one current lease"):
        restore_pr_lease_recovery(bundle.stem, root)
    assert all(_git(lease.path, "rev-parse", "HEAD") == scope.observed_head_sha for lease in leases)
    assert not json.loads(bundle.with_suffix(".json").read_text())["consumed"]


def test_recovery_bundle_refuses_head_moved_after_acquire(tmp_path: Path) -> None:
    from mimir_cultivate.repository import _restore_reclaimed_bundles, _default_runner

    repo, scope, root, bundle, head = _reclaimed_repair(tmp_path)
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    _git(repo, "checkout", "-B", "rewritten", scope.observed_base_sha)
    (repo / "elsewhere.txt").write_text("new published history\n")
    _git(repo, "add", "elsewhere.txt")
    _git(repo, "commit", "-qm", "rewritten")
    remote_head = _git(repo, "rev-parse", "HEAD")
    _git(repo, "push", "--force", "origin", f"HEAD:{scope.head_ref}")
    state = RepoReviewState(scope)
    restored, candidates = _restore_reclaimed_bundles(
        lease, scope, review_state=state, runner=_default_runner, attest_resume=None,
    )
    assert candidates == ()
    assert _git(restored.path, "rev-parse", "HEAD") == scope.observed_head_sha
    notice, = state.checkout_recovery_notices
    assert notice["reason"] == "recovery_bundle_stranded"
    assert notice["detail"] == "scoped_head_stale"
    assert notice["head"] == head and notice["published_head"] == remote_head
    assert not json.loads(bundle.with_suffix(".json").read_text())["consumed"]


def test_recovery_bundle_cli_reports_divergent_current_scope(tmp_path: Path) -> None:
    from mimir_cultivate.repository import restore_pr_lease_recovery

    repo, scope, root, bundle, head = _reclaimed_repair(tmp_path)
    _git(repo, "checkout", "-B", "rewritten", scope.observed_base_sha)
    (repo / "elsewhere.txt").write_text("rewritten published history\n")
    _git(repo, "add", "elsewhere.txt")
    _git(repo, "commit", "-qm", "rewritten")
    published = _git(repo, "rev-parse", "HEAD")
    _git(repo, "push", "--force", "origin", f"HEAD:{scope.head_ref}")
    current_scope = replace(scope, observed_head_sha=published)
    lease = create_pr_checkout_lease(current_scope, owner=scope.principal, lease_root=root)
    result = restore_pr_lease_recovery(bundle.stem, root)
    assert result["status"] == "recovery_bundle_stranded"
    notice, = result["notices"]
    assert notice["detail"] == "published_history_rewritten"
    assert notice["published_head"] == published and notice["head"] == head
    assert _git(lease.path, "rev-parse", "HEAD") == published
    assert not json.loads(bundle.with_suffix(".json").read_text())["consumed"]


def _reclaimed_candidates(tmp_path: Path, shape: str, *, count: int = 3):
    from mimir.git_bootstrap import DEFAULT_USER_EMAIL, DEFAULT_USER_NAME
    from mimir_cultivate.repository import _metadata

    _repo, scope, root, first, _head = _reclaimed_repair(tmp_path)
    bundles = [first]
    for index in range(count - 1):
        lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
        lineage = {}
        if shape == "linear":
            previous = json.loads(bundles[-1].with_suffix(".json").read_text())
            _git(lease.path, "fetch", str(bundles[-1]), scope.destination_ref)
            _git(lease.path, "merge", "--ff-only", previous["head"])
            lineage = previous["lease"]["lineage"]
        (lease.path / f"other-{index}.txt").write_text(f"candidate {index}\n")
        _git(lease.path, "add", f"other-{index}.txt")
        _git(lease.path, "-c", f"user.name={DEFAULT_USER_NAME}",
             "-c", f"user.email={DEFAULT_USER_EMAIL}", "commit", "-qm", f"candidate {index}")
        head = _git(lease.path, "rev-parse", "HEAD")
        lease = replace(lease, head_sha=head, lineage={**lineage, head: True})
        (lease.path / ".git/mimir-pr-checkout-lease.json").write_text(json.dumps(_metadata(lease)))
        expired = _expire_lease(lease)
        result, = reclaim_expired_pr_checkout_leases(
            root, now=expired + timedelta(seconds=1), event_logger=lambda *_a, **_k: None,
        )
        bundles.append(result.recovery_bundle)
    # Deliberately disagree with artifact mtimes and creation order. Include an
    # offset so lexicographic timestamp sorting would select the wrong bundle.
    times = (["2026-12-07T12:00:00+00:00", "2026-12-07T11:00:00+00:00",
              "2026-12-07T10:00:00+00:00"] if shape == "linear" else
             ["2026-12-07T12:00:00+02:00", "2026-12-07T11:00:00+00:00",
              "2026-12-07T10:30:00+00:00"])
    for bundle, created_at in zip(bundles, times):
        manifest = bundle.with_suffix(".json")
        record = json.loads(manifest.read_text())
        manifest.write_text(json.dumps({**record, "created_at": created_at}))
    return scope, root, bundles


@pytest.mark.parametrize("shape", ["linear", "divergent", "tie"])
def test_recovery_bundle_multiple_candidates_restore_newest_tip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, shape: str,
) -> None:
    from mimir_cultivate.repository import list_pr_lease_recovery

    scope, root, bundles = _reclaimed_candidates(tmp_path, shape)
    selected = bundles[-1] if shape == "linear" else bundles[1]
    if shape == "tie":
        for bundle in bundles:
            manifest = bundle.with_suffix(".json")
            record = json.loads(manifest.read_text())
            manifest.write_text(json.dumps({**record, "created_at": "2026-12-07T11:00:00+00:00"}))
        selected = max(bundles, key=lambda p: p.stem)
    records = {b.stem: json.loads(b.with_suffix(".json").read_text()) for b in bundles}
    events = []
    monkeypatch.setattr("mimir.event_logger.log_event_sync",
                        lambda kind, **fields: events.append((kind, fields)))
    state = RepoReviewState(scope)
    fresh, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=state,
    )
    head = records[selected.stem]["head"]
    assert candidates == (head,)
    assert _git(fresh.path, "rev-parse", "HEAD") == head
    assert fresh.head_sha == state.git_expected_head == head
    inventory = {entry["bundle_id"]: entry for entry in list_pr_lease_recovery(root)}
    assert inventory[selected.stem]["status"] == "consumed"
    notices = state.checkout_recovery_notices
    assert len(notices) == 2
    assert {n["bundle_id"] for n in notices} == {b.stem for b in bundles if b != selected}
    for notice in notices:
        other_id = notice["bundle_id"]
        assert notice["reason"] == "recovery_bundle_superseded"
        assert notice["head"] == records[other_id]["head"]
        assert notice["superseded_by"] == selected.stem
        assert f"mimir cultivate pr-lease recovery restore {other_id}" in notice["recovery"]
        assert inventory[other_id]["status"] == "superseded"
        assert inventory[other_id]["superseded_by"] == selected.stem
        assert not json.loads((root / ".recovery" / f"{other_id}.json").read_text())["consumed"]
    assert [fields for kind, fields in events if kind == "recovery_bundle_superseded"] == [
        {"repository": scope.canonical_repo, "pull_request": scope.pr_number,
         "scope_id": scope.scope_id, "candidates": [], **notice} for notice in notices
    ]
    assert sum(kind == "pr_checkout_lease_recovery_restored" for kind, _ in events) == 1
    assert all(bundle.is_file() for bundle in bundles)


@pytest.mark.parametrize("ordering", ["newer", "older", "tie_wins", "tie_loses"])
def test_recovery_bundle_legacy_created_at_uses_mtime(
    tmp_path: Path, ordering: str,
) -> None:
    import os
    from mimir_cultivate.repository import list_pr_lease_recovery

    scope, root, bundles = _reclaimed_candidates(tmp_path, "divergent", count=2)
    # Exercise both tie outcomes independently of the randomly generated IDs.
    bundles.sort(key=lambda bundle: bundle.stem)
    legacy = bundles[1] if ordering == "tie_wins" else bundles[0]
    modern, = [bundle for bundle in bundles if bundle != legacy]
    timestamp = datetime(2026, 12, 7, 11, tzinfo=UTC)
    offset = {"newer": 60, "older": -60, "tie_wins": 0, "tie_loses": 0}[ordering]
    legacy_time = timestamp + timedelta(seconds=offset)
    records = {}
    for bundle in bundles:
        manifest = bundle.with_suffix(".json")
        record = json.loads(manifest.read_text())
        if bundle == legacy:
            record.pop("created_at")
            mtime = legacy_time.timestamp()
        else:
            record["created_at"] = timestamp.isoformat()
            # Modern metadata must win over a conflicting artifact mtime.
            mtime = (timestamp + timedelta(days=1)).timestamp()
        manifest.write_text(json.dumps(record))
        os.utime(bundle, (mtime, mtime))
        records[bundle] = record

    inventory = {entry["bundle_id"]: entry for entry in list_pr_lease_recovery(root)}
    assert inventory[legacy.stem]["created_at"] == legacy_time.isoformat()
    assert inventory[modern.stem]["created_at"] == timestamp.isoformat()
    selected = legacy if ordering in {"newer", "tie_wins"} else modern
    other = modern if selected == legacy else legacy
    state = RepoReviewState(scope)
    fresh, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=state,
    )
    assert candidates == (records[selected]["head"],)
    assert _git(fresh.path, "rev-parse", "HEAD") == records[selected]["head"]
    assert fresh.head_sha == state.git_expected_head == records[selected]["head"]
    notice, = state.checkout_recovery_notices
    assert notice["reason"] == "recovery_bundle_superseded"
    assert notice["bundle_id"] == other.stem
    assert notice["superseded_by"] == selected.stem
    assert json.loads(selected.with_suffix(".json").read_text())["consumed"]
    assert json.loads(other.with_suffix(".json").read_text())["superseded_by"] == selected.stem


@pytest.mark.usefixtures("selected_tracked_file_policy")
def test_recovery_bundle_superseded_skipped_but_operator_can_restore(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture,
) -> None:
    import argparse
    from mimir_cultivate.repository import _metadata
    from mimir_cultivate.setup import add_argparse, dispatch

    scope, root, bundles = _reclaimed_candidates(tmp_path, "divergent")
    lease, _ = acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    # Discard the selected work so ancestry cannot itself hide the alternatives.
    _git(lease.path, "reset", "--hard", scope.observed_head_sha)
    lease = replace(lease, head_sha=scope.observed_head_sha, lineage={})
    (lease.path / ".git/mimir-pr-checkout-lease.json").write_text(json.dumps(_metadata(lease)))
    state = RepoReviewState(scope)
    resumed, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=state,
    )
    assert candidates == () and not state.checkout_recovery_notices
    assert _git(resumed.path, "rev-parse", "HEAD") == scope.observed_head_sha
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(root))
    monkeypatch.setattr("mimir_cultivate.forge._client", lambda *_: object())
    monkeypatch.setattr("mimir_cultivate.forge.pr_trust_verdict", lambda *_: True)
    parser = argparse.ArgumentParser()
    add_argparse(parser.add_subparsers())

    def command(*args):
        return dispatch(parser.parse_args(["cultivate", "pr-lease", "recovery", *args]))

    assert command("list") == 0
    inventory = {entry["bundle_id"]: entry for entry in json.loads(capsys.readouterr().out)}
    alternative = bundles[0]
    assert inventory[alternative.stem]["status"] == "superseded"
    assert command("restore", alternative.stem) == 0
    restored = json.loads(capsys.readouterr().out)
    assert restored["status"] == "restored"
    assert restored["candidate_commits"] == [inventory[alternative.stem]["head"]]
    assert _git(lease.path, "rev-parse", "HEAD") == inventory[alternative.stem]["head"]
    assert json.loads(alternative.with_suffix(".json").read_text())["consumed"]
    # Explicit selection does not supersede or rewrite other alternatives.
    assert inventory[bundles[2].stem]["status"] == "superseded"
    assert json.loads(bundles[2].with_suffix(".json").read_text())["superseded_by"] == bundles[1].stem


@pytest.mark.usefixtures("selected_tracked_file_policy")
@pytest.mark.parametrize("target", ["bundle", "lease"])
def test_recovery_discard_stays_superseded_until_explicit_restore(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture, target: str,
) -> None:
    import argparse
    from mimir_cultivate import repository
    from mimir_cultivate.setup import add_argparse, dispatch

    _repo, scope, root, retained, head = _reclaimed_repair(tmp_path, reclaim=target == "bundle")
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(root))
    monkeypatch.setattr("mimir_cultivate.forge._client", lambda *_: object())
    monkeypatch.setattr("mimir_cultivate.forge.pr_trust_verdict", lambda *_: True)
    parser = argparse.ArgumentParser()
    add_argparse(parser.add_subparsers())

    def command(*args):
        return dispatch(parser.parse_args(["cultivate", "pr-lease", "recovery", *args]))

    if target == "bundle":
        target_id = retained.stem
        bundle_bytes = retained.read_bytes()
    else:
        target_id = retained.path.name
        (retained.path / "draft.txt").write_text("uncommitted work remains available\n")
    assert command("discard", target_id) == 0
    discarded = json.loads(capsys.readouterr().out)
    assert discarded["status"] == "superseded" and discarded["head"] == head
    if target == "bundle":
        assert retained.read_bytes() == bundle_bytes
    else:
        assert not retained.path.exists()
        archive = Path(discarded["archive"])
        assert _git(archive, "rev-parse", "HEAD") == head
        assert (archive / "draft.txt").read_text() == "uncommitted work remains available\n"

    entry, = repository.list_pr_lease_recovery(root)
    assert entry["status"] == "superseded"
    assert entry["bundle_id"] == discarded["bundle_id"]
    assert not repository.pending_pr_checkout_lease_wakes(root)
    fresh, candidates = acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    assert candidates == ()
    assert _git(fresh.path, "rev-parse", "HEAD") == scope.observed_head_sha
    assert command("restore", discarded["bundle_id"]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "restored"
    assert _git(fresh.path, "rev-parse", "HEAD") == head


@pytest.mark.usefixtures("selected_tracked_file_policy")
@pytest.mark.parametrize(("case", "refusal"), [
    ("remediation", None),
    ("review_only", "abandonment requires a remediation scope"),
    ("other_pr", "outside this turn's scope"),
    ("other_repo", "outside this turn's scope"),
    ("no_scope", "live scope discovery requires an authenticated operator user turn"),
    ("active_lease", "cannot discard a lease attached to a live turn"),
])
def test_repo_checkout_abandonment_uses_bound_poller_remediation_scope(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str, refusal: str | None,
) -> None:
    from langchain_core.tools import ToolException

    from mimir import access_control
    from mimir.models import AgentEvent
    from mimir_cultivate import forge, repository, scheduler

    source, prior, root, retained, candidate = _reclaimed_repair(
        tmp_path, base_merge=True, reclaim=False, event_type="pr_mergeability_conflicting",
    )
    _git(source, "commit", "--allow-empty", "-qm", "advance base again")
    _git(source, "push", "origin", "main")
    origin = Path(prior.canonical_origin)
    base = _git(origin, "rev-parse", "refs/heads/main")
    assert base != retained.base_sha
    # A review scope can check out this PR and sees the same retained work.
    _git(origin, "update-ref", f"refs/pull/{prior.pr_number}/head", prior.observed_head_sha)
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(root))
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", prior.principal)
    monkeypatch.setenv("GITHUB_REPOS", f"{prior.canonical_repo},owner/other")
    monkeypatch.setattr(
        access_control, "_canonical_repo_binding_resolution",
        lambda _repo: access_control.RepoBindingResolution(
            (prior.canonical_root, prior.canonical_origin), (prior.canonical_root,), 1,
        ),
    )
    monkeypatch.setattr(forge, "_client", lambda _scope: object())
    if case == "active_lease":
        monkeypatch.setattr(scheduler, "active_pr_checkout_lease_paths", lambda: {retained.path})

    # Use actual poller ingress and scope issuance, with no standing discovery capability.
    # Since #2379 the github-activity poller only triages: it has no route to
    # legacy write scopes. During the soak, a legacy remediation scope is still
    # issued through another poller's ingress, so the abandonment checks use it.
    def ingress(name: str, items: list[dict]):
        service = build_trigger_service_principal(
            canonical=f"poller:{name}", trigger="poller", profile="github",
            tier=CapabilityTier.CODE_EXECUTION, capabilities=("repo_checkout",),
            creation_path="mimir.pollers.run_poller", poller_owner="cultivate",
        )
        return access_control.create_auth_context(
            AgentEvent(
                trigger="poller", source="poller", channel_id=service.canonical,
                service_principal=service.canonical, service_authority=service,
                extra={"poller_name": name, "items": items},
            ),
            enforce=True,
        )

    item = dict(
        event_type="pr_opened" if case == "review_only" else prior.event_type,
        repo=prior.canonical_repo, number=prior.pr_number, author=prior.principal,
        head_repo=prior.head_repo, head_remote=prior.head_remote, head_ref=prior.head_ref,
        head_sha=prior.observed_head_sha, base_ref=prior.base_ref, base_sha=base,
    )
    poller = "github-activity" if case in {"review_only", "no_scope"} else "legacy-pr-remediation"
    if poller != "github-activity":
        assert ingress("github-activity", [item]).repo_pr_action_scope is None
    context = ingress(poller, [] if case == "no_scope" else [item])
    scope = context.repo_pr_action_scope
    assert context.is_service and context.canonical_principal == f"poller:{poller}"
    assert (scope is None) == (case == "no_scope")
    if scope is not None:
        assert scope.principal == "mimir-bot"
        assert scope.scope_id != prior.scope_id

    def abandon():
        return repository.repo_checkout.func(
            repository="owner/other" if case == "other_repo" else prior.canonical_repo,
            pull_request=prior.pr_number + 1 if case == "other_pr" else prior.pr_number,
            runtime=SimpleNamespace(context=context), from_published_head=True,
        )

    if refusal is not None:
        with pytest.raises(ToolException, match=refusal):
            abandon()
        assert _git(retained.path, "rev-parse", "HEAD") == candidate
        assert list(root.iterdir()) == [retained.path]
        return

    result = abandon()
    assert result["status"] == "checked_out"
    assert result["scope_id"] == scope.scope_id
    assert result["candidate_commits"] == ()
    assert _git(Path(result["path"]), "rev-parse", "HEAD") == prior.observed_head_sha
    assert not retained.path.exists()
    notice, = result["preserved_prior_work"]
    assert notice["status"] == "superseded" and notice["head"] == candidate
    assert _git(Path(notice["archive"]), "rev-parse", "HEAD") == candidate


@pytest.mark.parametrize("field", [
    "canonical_repo", "canonical_origin", "source_root", "owner", "pr_number", "destination_ref",
])
def test_abandon_does_not_supersede_foreign_leases_or_bundles(tmp_path: Path, field: str) -> None:
    from mimir_cultivate import repository

    _repo, scope, root, bundle, _head = _reclaimed_repair(tmp_path)
    current = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    manifest = bundle.with_suffix(".json")
    lease_metadata = current.path / repository._METADATA
    foreign = {"pr_number": 99, "destination_ref": "refs/heads/foreign"}.get(field, "foreign")
    record = json.loads(manifest.read_text())
    record["lease"][field] = foreign
    manifest.write_text(json.dumps(record))
    raw = json.loads(lease_metadata.read_text())
    lease_metadata.write_text(json.dumps({**raw, field: foreign}))
    if field == "canonical_origin":
        _git(current.path, "remote", "set-url", "origin", foreign)
    elif field == "destination_ref":
        _git(current.path, "checkout", "-qb", "foreign")
    before_bundle = manifest.read_bytes()
    before_lease = lease_metadata.read_bytes()

    fresh, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, from_published_head=True,
    )
    assert candidates == ()
    assert _git(fresh.path, "rev-parse", "HEAD") == scope.observed_head_sha
    assert lease_metadata.exists() and lease_metadata.read_bytes() == before_lease
    assert manifest.read_bytes() == before_bundle


@pytest.mark.parametrize("stale", [False, True])
def test_abandon_supersedes_older_bundles_only_after_verified_checkout(tmp_path: Path, stale: bool) -> None:
    from mimir_cultivate import repository

    prior, root, bundles = _reclaimed_candidates(tmp_path, "divergent")
    scope = replace(prior, event_type="pr_ci_failure")
    candidate = create_pr_checkout_lease(prior, owner=prior.principal, lease_root=root)
    _git(candidate.path, "commit", "--allow-empty", "-qm", "unpublished work")
    if stale:
        _git(candidate.path, "push", "origin", f"HEAD:{scope.destination_ref}")
        with pytest.raises(RuntimeError, match="scoped head .* is stale"):
            acquire_pr_checkout_lease(
                scope, owner=scope.principal, lease_root=root, from_published_head=True,
            )
        assert candidate.path.is_dir()
        assert {entry["status"] for entry in repository.list_pr_lease_recovery(root)} == {"available"}
        return
    fresh, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, from_published_head=True,
    )
    assert candidates == ()
    assert _git(fresh.path, "rev-parse", "HEAD") == scope.observed_head_sha
    assert not candidate.path.exists()
    inventory = {entry["bundle_id"]: entry["status"] for entry in repository.list_pr_lease_recovery(root)}
    assert len(inventory) == len(bundles) + 1
    assert all(inventory[bundle.stem] == "superseded" for bundle in bundles)
    resumed, candidates = acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    assert resumed.path == fresh.path and candidates == ()
    assert _git(resumed.path, "rev-parse", "HEAD") == scope.observed_head_sha


def test_abandon_archive_failure_removes_fresh_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mimir_cultivate import repository

    _repo, scope, root, bundle, _head = _reclaimed_repair(tmp_path)
    retained = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    _git(retained.path, "commit", "--allow-empty", "-qm", "retained unpublished work")
    retained_head = _git(retained.path, "rev-parse", "HEAD")
    retained = replace(retained, head_sha=retained_head, lineage={retained_head: True})
    metadata = retained.path / repository._METADATA
    repository._write_recovery_record(metadata, repository._metadata(retained))
    draft = retained.path / "draft.txt"
    draft.write_text("keep this draft\n")
    before_metadata = metadata.read_bytes()
    before_leases = set(root.iterdir())
    before_archive = {path: path.read_bytes() for path in bundle.parent.iterdir()}
    failure = OSError("cannot archive retained lease")
    fresh_paths = []

    def fail_archive(lease, **_kwargs):
        assert lease.path == retained.path
        fresh, = set(root.iterdir()) - before_leases
        assert fresh.is_dir()
        assert _git(fresh, "rev-parse", "HEAD") == scope.observed_head_sha
        fresh_paths.append(fresh)
        raise failure

    monkeypatch.setattr(repository, "_archive_superseded_lease", fail_archive)
    with pytest.raises(OSError) as caught:
        acquire_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=root, from_published_head=True,
        )
    assert caught.value is failure
    fresh, = fresh_paths
    assert not fresh.exists()
    assert _git(retained.path, "rev-parse", "HEAD") == retained_head
    assert draft.read_text() == "keep this draft\n"
    assert metadata.read_bytes() == before_metadata
    assert set(bundle.parent.iterdir()) == before_archive.keys()
    assert all(path.read_bytes() == content for path, content in before_archive.items())


def test_abandon_cannot_replace_another_scopes_attached_lease(tmp_path: Path) -> None:
    _repo, scope, root, attached, head = _reclaimed_repair(tmp_path, reclaim=False)
    other_scope = replace(scope, event_type="pr_ci_failure")
    with pytest.raises(RuntimeError, match="attached PR checkout does not match abandonment scope"):
        acquire_pr_checkout_lease(
            other_scope, owner=scope.principal, lease_root=root,
            from_published_head=True, attached=attached,
        )
    assert _git(attached.path, "rev-parse", "HEAD") == head


@pytest.mark.parametrize("boundary", ["uid", "euid", "turn", "active", "reserved", "metadata_symlink",
                                      "git_symlink", "metadata_path", "metadata_root", "lease_root_symlink",
                                      "recovery_dir", "lease_symlink", "branch", "origin", "traversal"])
def test_recovery_discard_refuses_unsafe_targets(tmp_path: Path, monkeypatch, boundary: str) -> None:
    from mimir_cultivate import repository

    _repo, scope, root, lease, head = _reclaimed_repair(tmp_path, reclaim=False)
    target = lease.path.name
    own_uid = root.stat().st_uid
    metadata = lease.path / repository._METADATA
    token = None
    if boundary == "uid":
        monkeypatch.setattr(repository.os, "getuid", lambda: own_uid + 1)
    elif boundary == "euid":
        monkeypatch.setattr(repository.os, "geteuid", lambda: own_uid + 1)
    elif boundary == "turn":
        token = set_current_turn(SimpleNamespace(turn_id="agent-turn", auth_context=None))
    elif boundary == "active":
        monkeypatch.setattr("mimir_cultivate.scheduler.active_pr_checkout_lease_paths", lambda: {lease.path})
    elif boundary == "reserved":
        monkeypatch.setattr("mimir.repo_test_jobs.get_registry", lambda: SimpleNamespace(
            pending_for_scope=lambda *_a: SimpleNamespace(job_id="rt_pending", grant_binding=object()),
        ))
    elif boundary in {"metadata_symlink", "git_symlink"}:
        link = metadata if boundary == "metadata_symlink" else metadata.parent
        saved = link.with_suffix(".saved")
        link.rename(saved)
        link.symlink_to(saved)
    elif boundary in {"metadata_path", "metadata_root"}:
        raw = json.loads(metadata.read_text())
        raw["path" if boundary == "metadata_path" else "lease_root"] = str(tmp_path / "foreign")
        metadata.write_text(json.dumps(raw))
    elif boundary == "recovery_dir":
        (root / ".recovery").symlink_to(tmp_path, target_is_directory=True)
    elif boundary == "lease_root_symlink":
        alias = tmp_path / "redirected-root"
        alias.symlink_to(root, target_is_directory=True)
        root = alias
    elif boundary == "lease_symlink":
        target = "redirected"
        alias = root / target
        alias.symlink_to(lease.path, target_is_directory=True)
        raw = json.loads(metadata.read_text())
        metadata.write_text(json.dumps({**raw, "path": str(alias)}))
    elif boundary == "branch":
        _git(lease.path, "checkout", "-qb", "foreign-branch")
    elif boundary == "origin":
        _git(lease.path, "remote", "set-url", "origin", str(tmp_path / "foreign.git"))
    else:
        # Without the id guard, a traversal that normalizes inside the
        # recovery directory can select and mutate a verified bundle.
        expired = _expire_lease(lease)
        reclaimed, = reclaim_expired_pr_checkout_leases(
            root, now=expired + timedelta(seconds=1), event_logger=lambda *_a, **_k: None,
        )
        bundle = reclaimed.recovery_bundle
        with pytest.raises(ValueError, match="invalid recovery bundle or lease id"):
            repository.discard_pr_lease_recovery(f"../.recovery/{bundle.stem}", root)
        assert repository.list_pr_lease_recovery(root)[0]["status"] == "available"
        return
    try:
        try:
            repository.discard_pr_lease_recovery(target, root)
        except (RuntimeError, ValueError, repository.ToolPolicyRefusal):
            pass
        else:
            pytest.fail(f"discard accepted {boundary}")
    finally:
        if token is not None:
            reset_current_turn(token)
    assert _git(lease.path, "rev-parse", "HEAD") == head
    assert not list(root.glob(".recovery/*.bundle"))


def test_recovery_discard_rechecks_lease_liveness_before_archival(tmp_path: Path, monkeypatch) -> None:
    from mimir_cultivate import repository, scheduler

    _repo, _scope, root, lease, head = _reclaimed_repair(tmp_path, reclaim=False)
    live_paths = iter((set(), {lease.path}))
    monkeypatch.setattr(scheduler, "active_pr_checkout_lease_paths", lambda: next(live_paths))
    with pytest.raises(RuntimeError, match="live turn"):
        repository.discard_pr_lease_recovery(lease.path.name, root)
    assert _git(lease.path, "rev-parse", "HEAD") == head


@pytest.mark.usefixtures("selected_tracked_file_policy")
@pytest.mark.parametrize("failure", ["attestation", "restore"])
def test_recovery_bundle_chosen_failure_preserves_alternatives(
    tmp_path: Path, failure: str,
) -> None:
    from mimir.access_control import pr_checkout_lease_attestation
    from mimir_cultivate.repository import (
        LeaseAttestationRefusal, _default_runner, _restore_reclaimed_bundles, list_pr_lease_recovery,
    )

    scope, root, bundles = _reclaimed_candidates(tmp_path, "divergent")
    selected = bundles[1]
    manifest = selected.with_suffix(".json")
    record = json.loads(manifest.read_text())
    if failure == "attestation":
        record["lease"]["lineage"][record["head"]] = False
        manifest.write_text(json.dumps(record))
    before = {b: b.with_suffix(".json").read_text() for b in bundles}
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    metadata = lease.path / ".git/mimir-pr-checkout-lease.json"
    original_metadata = metadata.read_text()
    state = RepoReviewState(scope)
    state.attach_checkout_lease(lease)
    state.record_git_head(scope.scope_id, scope.observed_head_sha)
    auth = _recovery_auth(scope, state)
    auth.ifc_state.pr_checkout_author_trust[scope.scope_id] = True
    attempts = []

    def runner(args):
        if "merge" in args:
            attempts.append(args[-1])
            if failure == "restore":
                return subprocess.CompletedProcess(args, 1, "", "restore failed")
        return _default_runner(args)

    def attest(candidate):
        verdict = pr_checkout_lease_attestation(auth, scope, candidate)
        if not verdict.ok:
            raise LeaseAttestationRefusal(verdict.reason)

    def restore():
        return _restore_reclaimed_bundles(
            lease, scope, review_state=state, runner=runner, attest_resume=attest,
        )

    if failure == "restore":
        with pytest.raises(RuntimeError, match="restore failed"):
            restore()
        assert not state.checkout_recovery_notices
    else:
        unchanged, candidates = restore()
        assert unchanged is lease and candidates == ()
        notice, = state.checkout_recovery_notices
        assert notice["detail"] == "lineage_attestation_failed"
        assert notice["bundle_id"] == selected.stem
    assert attempts == [record["head"]]
    assert _git(lease.path, "rev-parse", "HEAD") == scope.observed_head_sha
    assert metadata.read_text() == original_metadata
    assert state.checkout_lease is lease and state.git_expected_head == scope.observed_head_sha
    assert {b: b.with_suffix(".json").read_text() for b in bundles} == before
    assert all(entry["status"] == "available" for entry in list_pr_lease_recovery(root))


def test_recovery_bundle_no_unpublished_commits_remains_unconsumed(tmp_path: Path) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    (lease.path / "draft.txt").write_text("uncommitted draft\n")
    expired = _expire_lease(lease)
    result, = reclaim_expired_pr_checkout_leases(
        root, now=expired + timedelta(seconds=1), event_logger=lambda *_a, **_k: None,
    )
    assert result.recovery_bundle.with_suffix(".worktree.tar.gz").is_file()
    state = RepoReviewState(scope)
    fresh, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=state,
    )
    assert candidates == ()
    assert not (fresh.path / "draft.txt").exists()
    assert state.checkout_recovery_notices[0]["detail"] == "no_unpublished_commits"
    assert not json.loads(result.recovery_bundle.with_suffix(".json").read_text())["consumed"]


@pytest.mark.parametrize("boundary", ["recovery_dir", "home_id", "home_id_format", "root"])
def test_recovery_bundle_redirected_roots_refused(tmp_path: Path, boundary: str) -> None:
    from mimir_cultivate.repository import list_pr_lease_recovery, restore_pr_lease_recovery

    _repo, scope, root, bundle, head = _reclaimed_repair(tmp_path)
    if boundary == "recovery_dir":
        saved = root / ".kept-recovery"
        (root / ".recovery").rename(saved)
        (root / ".recovery").symlink_to(saved, target_is_directory=True)
        with pytest.raises(RuntimeError, match="symlink"):
            acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
        with pytest.raises(RuntimeError, match="symlink"):
            list_pr_lease_recovery(root)
    elif boundary in {"home_id", "home_id_format"}:
        from mimir_cultivate.repository import _recovery_home

        marker = Path(_recovery_home(root)) / ".pr-lease-recovery-home-id"
        if boundary == "home_id":
            saved = marker.with_suffix(".saved")
            marker.rename(saved)
            marker.symlink_to(saved)
        else:
            marker.write_text("invalid-id\n")
            manifest = bundle.with_suffix(".json")
            record = json.loads(manifest.read_text())
            record["home_id"] = "invalid-id"
            manifest.write_text(json.dumps(record))
        lease, candidates = acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
        assert candidates == ()
        assert _git(lease.path, "rev-parse", "HEAD") == scope.observed_head_sha
    else:
        alias = tmp_path / "alias"
        alias.symlink_to(root, target_is_directory=True)
        with pytest.raises(RuntimeError, match="symlink"):
            list_pr_lease_recovery(alias)
        with pytest.raises(RuntimeError, match="symlink"):
            restore_pr_lease_recovery(bundle.stem, alias)


@pytest.mark.parametrize("ref", ["HEAD", "refs/heads/worklink/7"])
def test_recovery_bundle_reclaim_checks_advertised_branch_before_deletion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ref: str,
) -> None:
    from mimir_cultivate import repository

    _repo, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    (lease.path / "repair.txt").write_text("only local copy\n")
    _git(lease.path, "add", "repair.txt")
    _git(lease.path, "commit", "-qm", "only local copy")
    expired = _expire_lease(lease)
    preserve = repository._preserve_checkout_head

    def wrong_bundle(lease, head, runner, **kwargs):
        bundle = preserve(lease, head, runner, **kwargs)
        # Simulate a bundler returning an archive with one stale advertised ref.
        before = f"{head} {ref}\n".encode()
        after = f"{scope.observed_head_sha} {ref}\n".encode()
        data = bundle.read_bytes()
        assert before in data
        bundle.write_bytes(data.replace(before, after, 1))
        return bundle

    monkeypatch.setattr(repository, "_preserve_checkout_head", wrong_bundle)
    result, = reclaim_expired_pr_checkout_leases(
        root, now=expired + timedelta(seconds=1), event_logger=lambda *_a, **_k: None,
    )
    assert not result.reclaimed
    assert "bundle branch differs from HEAD" in result.error
    assert lease.path.is_dir()


def test_recovery_bundle_reclaim_retry_refuses_changed_manifest_head(tmp_path: Path) -> None:
    from mimir_cultivate import repository

    _repo, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    (lease.path / "repair.txt").write_text("only local copy\n")
    _git(lease.path, "add", "repair.txt")
    _git(lease.path, "commit", "-qm", "only local copy")
    head = _git(lease.path, "rev-parse", "HEAD")
    bundle = repository._preserve_checkout_head(lease, head, repository._default_runner)
    repository._record_reclaimed_bundle(lease, bundle, repository._default_runner)
    manifest = bundle.with_suffix(".json")
    record = json.loads(manifest.read_text())
    record["head"] = scope.observed_base_sha
    manifest.write_text(json.dumps(record))
    expired = _expire_lease(lease)
    result, = reclaim_expired_pr_checkout_leases(
        root, now=expired + timedelta(seconds=1), event_logger=lambda *_a, **_k: None,
    )
    assert not result.reclaimed and lease.path.is_dir()
    assert "bundle identity changed" in result.error


def test_reaper_skips_unexpired_lease_without_publication_proof(tmp_path: Path) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=lease_root)
    _git(lease.path, "update-ref", "-d", "refs/mimir/pr-checkout-lease/published")
    events: list[tuple[str, dict[str, object]]] = []

    results = reclaim_expired_pr_checkout_leases(
        lease_root,
        now=datetime.now(UTC),
        event_logger=lambda kind, **fields: events.append((kind, fields)),
    )

    assert results == []
    assert lease.path.is_dir()
    assert not (lease_root / ".recovery").exists()
    assert not (
        lease.path / ".git" / "mimir-pr-checkout-lease-reclamation.json"
    ).exists()
    assert events == [(
        "pr_checkout_lease_reaper_sweep",
        {"expired_count": 0, "reclaimed_count": 0, "retained_count": 0},
    )]


def test_reaper_marks_preservation_failure_once(tmp_path: Path) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=lease_root)
    (lease.path / "fix.txt").write_text("only local copy\n", encoding="utf-8")
    _git(lease.path, "add", "fix.txt")
    _git(lease.path, "commit", "-q", "-m", "only local copy")
    expired_at = _expire_lease(lease)
    events: list[tuple[str, dict[str, object]]] = []

    def runner(args):
        if "bundle" in args and "create" in args:
            return subprocess.CompletedProcess(args, 1, "", "disk full\n")
        return subprocess.run(args, capture_output=True, text=True, check=False)

    first = reclaim_expired_pr_checkout_leases(
        lease_root,
        now=expired_at + timedelta(minutes=5),
        runner=runner,
        event_logger=lambda kind, **fields: events.append((kind, fields)),
    )
    second = reclaim_expired_pr_checkout_leases(
        lease_root,
        now=expired_at + timedelta(minutes=15),
        runner=runner,
        event_logger=lambda kind, **fields: events.append((kind, fields)),
    )

    assert len(first) == 1 and first[0].reclaimed is False
    assert "recovery failed" in (first[0].error or "")
    assert "disk full" in (first[0].error or "")
    assert second == []
    assert lease.path.is_dir()
    marker = lease.path / ".git" / "mimir-pr-checkout-lease-reclamation.json"
    assert json.loads(marker.read_text(encoding="utf-8"))["classification"] == "unreclaimable"
    assert [kind for kind, _fields in events].count("pr_checkout_lease_unreclaimable") == 1


def test_reaper_never_reclaims_expired_lease_attached_to_live_turn(tmp_path: Path) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=lease_root)
    expired_at = _expire_lease(lease)
    events: list[tuple[str, dict[str, object]]] = []

    results = reclaim_expired_pr_checkout_leases(
        lease_root,
        active_paths={lease.path},
        now=expired_at + timedelta(hours=3),
        event_logger=lambda kind, **fields: events.append((kind, fields)),
    )

    assert results == []
    assert lease.path.is_dir()
    assert events == [(
        "pr_checkout_lease_reaper_sweep",
        {"expired_count": 0, "reclaimed_count": 0, "retained_count": 0},
    )]


def test_expired_lease_refuses_resume_after_pr_head_moves(tmp_path: Path) -> None:
    repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=lease_root)
    (lease.path / "fix.txt").write_text("stale fix\n", encoding="utf-8")
    _git(lease.path, "add", "fix.txt")
    _git(lease.path, "commit", "-q", "-m", "stale fix")
    metadata_path = lease.path / ".git" / "mimir-pr-checkout-lease.json"
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    expired_at = (datetime.now(UTC) - timedelta(minutes=1)).isoformat()
    metadata["expires_at"] = expired_at
    metadata_path.write_text(json.dumps(metadata, sort_keys=True) + "\n", encoding="utf-8")
    (repo / "new-head.txt").write_text("new head\n", encoding="utf-8")
    _git(repo, "add", "new-head.txt")
    _git(repo, "commit", "-q", "-m", "move PR head")
    _git(repo, "push", "-q", "origin", "HEAD:worklink/7")

    with pytest.raises(RuntimeError, match="PR head advanced"):
        acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=lease_root)

    retained = json.loads(metadata_path.read_text(encoding="utf-8"))
    assert retained["expires_at"] == expired_at
    assert lease.path.is_dir()


def test_acquire_refuses_scope_without_current_checkout_authority(tmp_path: Path) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    create_pr_checkout_lease(scope, owner=scope.principal, lease_root=lease_root)
    unauthorized = replace(
        scope,
        allowed_operations=scope.allowed_operations - {RepoPRAction.CHECKOUT.value},
    )

    with pytest.raises(RuntimeError, match="does not grant PR checkout"):
        acquire_pr_checkout_lease(
            unauthorized, owner=unauthorized.principal, lease_root=lease_root,
        )


@pytest.mark.parametrize("field,value", [
    ("canonical_repo", "other/repo"), ("pr_number", 8), ("owner", "other-bot"),
])
def test_acquire_refuses_scope_mismatch_in_matching_lease_slot(
    tmp_path: Path, field: str, value: object,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=lease_root)
    metadata_path = lease.path / ".git" / "mimir-pr-checkout-lease.json"
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    metadata["scope_id"] = "f" * 64
    metadata[field] = value
    metadata_path.write_text(json.dumps(metadata, sort_keys=True) + "\n", encoding="utf-8")

    with pytest.raises(RuntimeError, match="scope mismatch"):
        acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=lease_root)

    assert len([path for path in lease_root.iterdir() if path.is_dir()]) == 1


@pytest.mark.parametrize("earlier_scopes", [False, True])
def test_acquire_reports_all_divergent_unpublished_candidates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, earlier_scopes: bool,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    candidates = []
    for name in ("first", "second"):
        candidate_scope = replace(scope, event_type=name) if earlier_scopes else scope
        lease = create_pr_checkout_lease(
            candidate_scope, owner=scope.principal, lease_root=lease_root,
        )
        (lease.path / f"{name}.txt").write_text(f"{name} fix\n", encoding="utf-8")
        _git(lease.path, "add", f"{name}.txt")
        _git(lease.path, "commit", "-q", "-m", f"{name} fix")
        candidates.append(_git(lease.path, "rev-parse", "HEAD"))

    monkeypatch.setattr(
        "mimir_cultivate.scheduler.active_pr_checkout_lease_paths",
        lambda: set(lease_root.iterdir()) if earlier_scopes else set(),
    )
    monkeypatch.setattr(
        "mimir_cultivate.repository._observe_current_pr_head",
        lambda _scope: scope.observed_head_sha,
    )
    events = []
    monkeypatch.setattr(
        "mimir.event_logger.log_event_sync",
        lambda kind, **fields: events.append((kind, fields)),
    )
    with pytest.raises(RuntimeError, match="refusing implicit selection") as refusal:
        acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=lease_root)

    assert all(candidate in str(refusal.value) for candidate in candidates)
    assert [kind for kind, _fields in events] == ["pr_checkout_lease_candidates_diverged"]


@pytest.mark.parametrize("blocker", ["active", "observation_unavailable"])
@pytest.mark.parametrize("record_head", [False, True])
def test_acquire_refuses_own_unpublished_commits_not_foreign_scope(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, blocker: str, record_head: bool,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    earlier = create_pr_checkout_lease(
        replace(scope, event_type="pr_review_requested"),
        owner=scope.principal, lease_root=root,
    )
    (earlier.path / "fix.txt").write_text("unpushed fix\n", encoding="utf-8")
    _git(earlier.path, "add", "fix.txt")
    _git(earlier.path, "commit", "-qm", "unpushed fix")
    head = _git(earlier.path, "rev-parse", "HEAD")
    metadata_path = earlier.path / ".git/mimir-pr-checkout-lease.json"
    if record_head:
        # repo_commit records the new HEAD, not just the original checkout head.
        metadata = json.loads(metadata_path.read_text())
        metadata["head_sha"] = head
        metadata_path.write_text(json.dumps(metadata))
    before = metadata_path.read_bytes()
    monkeypatch.setattr(
        "mimir_cultivate.scheduler.active_pr_checkout_lease_paths",
        lambda: {earlier.path} if blocker == "active" else set(),
    )

    def observe(_scope):
        if blocker == "observation_unavailable":
            raise RuntimeError("forge unavailable")
        return scope.observed_head_sha

    monkeypatch.setattr("mimir_cultivate.repository._observe_current_pr_head", observe)
    events = []
    monkeypatch.setattr(
        "mimir.event_logger.log_event_sync",
        lambda kind, **fields: events.append((kind, fields)),
    )
    state = RepoReviewState(scope)
    with pytest.raises(RuntimeError, match="^unpublished_own_commits:") as refusal:
        acquire_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=root, review_state=state,
        )
    reason = str(refusal.value)
    assert head in reason and scope.observed_head_sha in reason
    assert "repo_push" in reason and "repo_cleanup" in reason and "re-scope" in reason
    assert "scope mismatch" not in reason and "another scope" not in reason
    assert len(reason) < 512
    assert [kind for kind, _fields in events] == ["pr_checkout_lease_unpublished_own_commits"]
    assert events[0][1]["reason"] == "unpublished_own_commits"
    assert events[0][1]["published_head"] == scope.observed_head_sha
    assert events[0][1]["candidates"] == [{"commit": head, "path": str(earlier.path)}]
    assert state.checkout_lease is None
    assert metadata_path.read_bytes() == before
    assert _git(earlier.path, "rev-parse", "HEAD") == head
    if record_head and blocker == "observation_unavailable":
        from mimir_cultivate.repository import list_pr_lease_recovery

        bundle, = list_pr_lease_recovery(root)
        assert bundle["head"] == head and bundle["status"] == "available"
        assert bundle["bundle_id"] == state.checkout_recovery_notices[-1]["bundle_id"]
    else:
        assert list(root.iterdir()) == [earlier.path]


@pytest.mark.parametrize("mismatch", [
    "owner", "canonical_repo", "canonical_origin", "pr_number", "destination_ref",
    "source_root", "published_head", "unrelated_head", "ancestry_error",
])
def test_own_unpublished_reason_requires_identity_and_ancestry(
    tmp_path: Path, mismatch: str,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    root = tmp_path / "leases"
    root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=root)
    (lease.path / "fix.txt").write_text("fix\n", encoding="utf-8")
    _git(lease.path, "add", "fix.txt")
    _git(lease.path, "commit", "-qm", "fix")
    head = _git(lease.path, "rev-parse", "HEAD")

    def runner(args):
        return subprocess.run(args, capture_output=True, text=True, check=False)

    assert _is_own_unpublished_candidate(lease, scope, head, runner=runner)
    if mismatch == "published_head":
        head = scope.observed_head_sha
    elif mismatch == "unrelated_head":
        head = scope.observed_base_sha
    elif mismatch == "ancestry_error":
        def runner(args):
            return subprocess.CompletedProcess(args, 128, "", "inspection failed")
    else:
        values = {
            "owner": "other-agent", "canonical_repo": "other/repo",
            "canonical_origin": "https://example.com/other.git", "pr_number": 8,
            "destination_ref": "refs/heads/other", "source_root": root,
        }
        lease = replace(lease, **{mismatch: values[mismatch]})
    assert not _is_own_unpublished_candidate(lease, scope, head, runner=runner)


def test_acquire_refuses_and_reports_foreign_scope_candidate(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    current = create_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=lease_root,
    )
    foreign_scope = replace(scope, event_type="pr_review_requested")
    assert foreign_scope.scope_id != scope.scope_id
    foreign = create_pr_checkout_lease(
        foreign_scope, owner=foreign_scope.principal, lease_root=lease_root,
    )
    assert not foreign.path.name.startswith(scope.scope_id[:16])

    candidates = []
    for lease, name in ((current, "current"),):
        (lease.path / f"{name}.txt").write_text(f"{name} fix\n", encoding="utf-8")
        _git(lease.path, "add", f"{name}.txt")
        _git(lease.path, "commit", "-q", "-m", f"{name} fix")
        candidates.append(_git(lease.path, "rev-parse", "HEAD"))
    _git(foreign.path, "checkout", "-q", "--orphan", "foreign-history")
    _git(foreign.path, "rm", "-q", "-rf", ".")
    (foreign.path / "foreign.txt").write_text("foreign fix\n", encoding="utf-8")
    _git(foreign.path, "add", "foreign.txt")
    _git(foreign.path, "commit", "-q", "-m", "foreign fix")
    candidates.append(_git(foreign.path, "rev-parse", "HEAD"))

    events: list[tuple[str, dict[str, object]]] = []
    monkeypatch.setattr(
        "mimir.event_logger.log_event_sync",
        lambda kind, **fields: events.append((kind, fields)),
    )
    monkeypatch.setattr(
        "mimir_cultivate.repository._observe_current_pr_head",
        lambda _scope: scope.observed_head_sha,
    )

    with pytest.raises(RuntimeError, match="include another scope") as refusal:
        acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=lease_root)

    assert all(candidate in str(refusal.value) for candidate in candidates)
    assert events == [
        (
            "pr_checkout_lease_scope_conflict",
            {
                "repository": scope.canonical_repo,
                "pull_request": scope.pr_number,
                "scope_id": scope.scope_id,
                "candidates": [
                    {"commit": candidates[0], "path": str(current.path)},
                    {"commit": candidates[1], "path": str(foreign.path)},
                ],
            },
        ),
    ]


def _advance_pr_head(repo: Path, scope: RepoPRActionScope) -> RepoPRActionScope:
    (repo / "next-head.txt").write_text("next head\n", encoding="utf-8")
    _git(repo, "add", "next-head.txt")
    _git(repo, "commit", "-q", "-m", "advance PR head")
    head = _git(repo, "rev-parse", "HEAD")
    _git(repo, "push", "-q", "origin", "HEAD:worklink/7")
    return replace(scope, observed_head_sha=head, provenance="server_discovered")


def _rebased_superseded_lease(
    tmp_path: Path,
    *,
    dangling_source_commit: bool = False,
) -> tuple[Path, PRCheckoutLease, RepoPRActionScope, str | None]:
    repo, old_scope = _repo_and_scope(tmp_path)
    dangling = None
    if dangling_source_commit:
        _git(repo, "checkout", "-q", "-b", "discarded", "main")
        (repo / "discarded.txt").write_text("source-only object\n", encoding="utf-8")
        _git(repo, "add", "discarded.txt")
        _git(repo, "commit", "-q", "-m", "discarded source commit")
        dangling = _git(repo, "rev-parse", "HEAD")
        _git(repo, "checkout", "-q", "worklink/7")
        _git(repo, "branch", "-D", "discarded")

    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(
        old_scope, owner=old_scope.principal, lease_root=lease_root,
    )
    (lease.path / "authored.txt").write_text("published fix\n", encoding="utf-8")
    _git(lease.path, "add", "authored.txt")
    _git(lease.path, "commit", "-q", "-m", "published fix")
    published = _git(lease.path, "rev-parse", "HEAD")
    _git(lease.path, "update-ref", "refs/mimir/pr-checkout-lease/published", published)
    _git(lease.path, "push", "-q", "origin", f"HEAD:{old_scope.destination_ref}")

    _git(repo, "checkout", "-q", "main")
    (repo / ".gitattributes").write_text("*.bin -diff\n", encoding="utf-8")
    (repo / "base.bin").write_bytes(b"\x00\xffbase branch\n")
    _git(repo, "add", ".gitattributes", "base.bin")
    _git(repo, "commit", "-q", "-m", "advance base with binary content")
    advanced_base = _git(repo, "rev-parse", "HEAD")
    _git(repo, "push", "-q", "origin", "HEAD:main")
    _git(lease.path, "fetch", "-q", "origin", "main")
    _git(lease.path, "rebase", "origin/main")
    assert _git(lease.path, "rev-parse", "HEAD") != published
    assert _git(lease.path, "rev-parse", "HEAD:base.bin") == _git(
        lease.path, "rev-parse", "origin/main:base.bin",
    )
    fresh_scope = replace(
        old_scope,
        observed_head_sha=published,
        observed_base_sha=advanced_base,
        provenance="server_discovered",
    )
    return lease_root, lease, fresh_scope, dangling


def test_acquire_releases_clean_superseded_scope_and_records_observed_heads(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo, old_scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    old_lease = create_pr_checkout_lease(
        old_scope, owner=old_scope.principal, lease_root=lease_root,
    )
    fresh_scope = _advance_pr_head(repo, old_scope)
    events: list[tuple[str, dict[str, object]]] = []
    monkeypatch.setattr(
        "mimir_cultivate.repository._observe_current_pr_head",
        lambda _scope: fresh_scope.observed_head_sha,
    )
    monkeypatch.setattr(
        "mimir.event_logger.log_event_sync",
        lambda kind, **fields: events.append((kind, fields)),
    )

    fresh_lease, candidates = acquire_pr_checkout_lease(
        fresh_scope, owner=fresh_scope.principal, lease_root=lease_root,
    )

    assert candidates == ()
    assert not old_lease.path.exists()
    assert fresh_lease.path.is_dir()
    assert [path for path in lease_root.iterdir() if path.is_dir()] == [fresh_lease.path]
    assert events == [(
        "pr_checkout_lease_superseded",
        {
            "repository": fresh_scope.canonical_repo,
            "pull_request": fresh_scope.pr_number,
            "scope_id": old_scope.scope_id,
            "superseded_head": old_scope.observed_head_sha,
            "observed_head": fresh_scope.observed_head_sha,
            "path": str(old_lease.path),
        },
    ), (
        "pr_checkout_lease_acquired",
        {
            "repository": fresh_scope.canonical_repo,
            "pull_request": fresh_scope.pr_number,
            "scope_id": fresh_scope.scope_id,
            "head_sha": _git(fresh_lease.path, "rev-parse", "HEAD"),
            "path": str(fresh_lease.path),
            "owner": fresh_scope.principal,
            "acquisition": "fresh",
        },
    )]


@pytest.mark.parametrize("unpublished", [False, True])
def test_acquire_reuses_published_head_after_stale_metadata_head(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    unpublished: bool,
) -> None:
    _repo, old_scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    old_lease = create_pr_checkout_lease(
        old_scope, owner=old_scope.principal, lease_root=lease_root,
    )
    (old_lease.path / "published.txt").write_text("published\n", encoding="utf-8")
    _git(old_lease.path, "add", "published.txt")
    _git(old_lease.path, "commit", "-q", "-m", "published commit")
    published = _git(old_lease.path, "rev-parse", "HEAD")
    _git(old_lease.path, "push", "-q", "origin", f"HEAD:{old_scope.destination_ref}")
    _git(old_lease.path, "update-ref", "refs/mimir/pr-checkout-lease/published", published)
    if unpublished:
        (old_lease.path / "unpublished.txt").write_text("unpublished B\n", encoding="utf-8")
        _git(old_lease.path, "add", "unpublished.txt")
        _git(old_lease.path, "commit", "-q", "-m", "unpublished B")
    retained_head = _git(old_lease.path, "rev-parse", "HEAD")
    fresh_scope = replace(
        old_scope, observed_head_sha=published, provenance="server_discovered",
    )
    monkeypatch.setattr(
        "mimir_cultivate.repository._observe_current_pr_head",
        lambda _scope: fresh_scope.observed_head_sha,
    )

    def runner(args):
        assert "clone" not in args
        assert "bundle" not in args
        return subprocess.run(args, capture_output=True, text=True, check=False)

    state = RepoReviewState(fresh_scope)
    fresh_lease, candidates = acquire_pr_checkout_lease(
        fresh_scope, owner=fresh_scope.principal, lease_root=lease_root,
        review_state=state, runner=runner,
    )

    assert candidates == ((retained_head,) if unpublished else ())
    assert fresh_lease.path == old_lease.path
    assert fresh_lease.head_sha == published
    assert fresh_lease.scope_id == fresh_scope.scope_id
    assert state.git_expected_head == retained_head
    metadata = json.loads((fresh_lease.path / ".git/mimir-pr-checkout-lease.json").read_text())
    assert metadata["head_sha"] == published
    assert metadata["scope_id"] == fresh_scope.scope_id
    assert _git(fresh_lease.path, "rev-parse", "HEAD") == retained_head
    assert not (lease_root / ".recovery").exists()


@pytest.mark.parametrize("failure", [None, "fetch", "moved", "ancestry"])
def test_acquire_fetches_missing_live_head_before_ancestry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str | None,
) -> None:
    repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=lease_root)
    fresh_scope = _advance_pr_head(repo, scope)
    live_head = fresh_scope.observed_head_sha
    assert subprocess.run(
        ["git", "-C", str(lease.path), "cat-file", "-e", live_head],
        capture_output=True, check=False,
    ).returncode != 0
    metadata_path = lease.path / ".git/mimir-pr-checkout-lease.json"
    original_metadata = metadata_path.read_bytes()
    monkeypatch.setattr(
        "mimir_cultivate.repository._observe_current_pr_head", lambda _scope: live_head,
    )
    fetched = False
    checked_ancestry = False

    def runner(args):
        nonlocal fetched, checked_ancestry
        if str(lease.path) in args:
            if "fetch" in args:
                fetched = True
                if failure == "fetch":
                    return subprocess.CompletedProcess(args, 1, "", "fetch unavailable")
            if "FETCH_HEAD^{commit}" in args and failure == "moved":
                return subprocess.CompletedProcess(args, 0, "f" * 40, "")
            if "--is-ancestor" in args and live_head in args:
                assert fetched
                checked_ancestry = True
                if failure == "ancestry":
                    return subprocess.CompletedProcess(args, 128, "", "ancestry unavailable")
        if failure:
            assert "clone" not in args
            assert "bundle" not in args
        return subprocess.run(args, capture_output=True, text=True, check=False)

    if failure:
        with pytest.raises(RuntimeError, match="unavailable|PR head advanced"):
            acquire_pr_checkout_lease(
                fresh_scope, owner=scope.principal, lease_root=lease_root, runner=runner,
            )
        assert lease.path.is_dir()
        assert metadata_path.read_bytes() == original_metadata
        assert not (lease_root / ".recovery").exists()
    else:
        fresh, candidates = acquire_pr_checkout_lease(
            fresh_scope, owner=scope.principal, lease_root=lease_root, runner=runner,
        )
        assert checked_ancestry
        assert fresh.path != lease.path
        assert not lease.path.exists()
        assert candidates == ()
    assert fetched


def test_acquire_releases_rebased_published_work_by_blob_identity(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lease_root, old_lease, fresh_scope, dangling = _rebased_superseded_lease(
        tmp_path, dangling_source_commit=True,
    )
    assert dangling is not None
    source_object = old_lease.source_root / ".git" / "objects" / dangling[:2] / dangling[2:]
    lease_object = old_lease.path / ".git" / "objects" / dangling[:2] / dangling[2:]
    assert source_object.stat().st_ino == lease_object.stat().st_ino
    monkeypatch.setattr(
        "mimir_cultivate.repository._observe_current_pr_head",
        lambda _scope: fresh_scope.observed_head_sha,
    )

    fresh_lease, candidates = acquire_pr_checkout_lease(
        fresh_scope, owner=fresh_scope.principal, lease_root=lease_root,
    )

    assert candidates == ()
    assert not old_lease.path.exists()
    assert fresh_lease.path.is_dir()


def test_acquire_bundles_unpublished_superseded_work_and_releases_lease(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lease_root, old_lease, fresh_scope, _dangling = _rebased_superseded_lease(tmp_path)
    (old_lease.path / "unpublished.bin").write_bytes(b"\x00unpublished\xff")
    _git(old_lease.path, "add", "unpublished.bin")
    _git(old_lease.path, "commit", "-q", "-m", "unpublished binary")
    monkeypatch.setattr(
        "mimir_cultivate.repository._observe_current_pr_head",
        lambda _scope: fresh_scope.observed_head_sha,
    )

    unpublished = _git(old_lease.path, "rev-parse", "HEAD")

    fresh_lease, candidates = acquire_pr_checkout_lease(
        fresh_scope, owner=fresh_scope.principal, lease_root=lease_root,
    )

    bundle = next((lease_root / ".recovery").glob("*.bundle"))
    assert bundle.name == f"{old_lease.path.name}-{old_lease.recovery_id}.bundle"
    assert unpublished in _git(bundle.parent, "bundle", "list-heads", str(bundle))
    assert not old_lease.path.exists()
    assert fresh_lease.path.is_dir()
    assert candidates == ()


def test_acquire_replaces_equivalent_rebase_even_with_unrelated_local_tracking_ref(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lease_root, old_lease, fresh_scope, _dangling = _rebased_superseded_lease(tmp_path)
    branch = fresh_scope.head_ref
    _git(old_lease.path, "checkout", "-q", "--orphan", "unrelated-base")
    _git(old_lease.path, "rm", "-q", "-rf", ".")
    (old_lease.path / "unrelated.txt").write_text("unrelated\n", encoding="utf-8")
    _git(old_lease.path, "add", "unrelated.txt")
    _git(old_lease.path, "commit", "-q", "-m", "unrelated base")
    unrelated = _git(old_lease.path, "rev-parse", "HEAD")
    _git(old_lease.path, "checkout", "-q", branch)
    _git(old_lease.path, "update-ref", "refs/remotes/origin/main", unrelated)
    monkeypatch.setattr(
        "mimir_cultivate.repository._observe_current_pr_head",
        lambda _scope: fresh_scope.observed_head_sha,
    )

    fresh, candidates = acquire_pr_checkout_lease(
        fresh_scope, owner=fresh_scope.principal, lease_root=lease_root,
    )
    assert fresh.path != old_lease.path and candidates == ()
    assert not old_lease.path.exists()
    assert _git(fresh.path, "rev-parse", "HEAD") == fresh_scope.observed_head_sha


def test_acquire_refuses_second_live_scope_for_same_target(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    first_scope = replace(scope, event_type="pr_review_requested")
    first = create_pr_checkout_lease(
        first_scope, owner=first_scope.principal, lease_root=lease_root,
    )
    metadata_path = first.path / ".git" / "mimir-pr-checkout-lease.json"
    original_metadata = metadata_path.read_bytes()
    monkeypatch.setattr(
        "mimir_cultivate.scheduler.active_pr_checkout_lease_paths",
        lambda: {first.path},
    )
    monkeypatch.setattr(
        "mimir_cultivate.repository._observe_current_pr_head",
        lambda _scope: scope.observed_head_sha,
    )

    with pytest.raises(RuntimeError, match="include another scope"):
        acquire_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=lease_root,
        )

    assert first.path.is_dir()
    assert metadata_path.read_bytes() == original_metadata
    assert len([path for path in lease_root.iterdir() if path.is_dir()]) == 1


def test_acquire_reclaims_clean_ended_scope_for_same_target(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    first_scope = replace(scope, event_type="pr_review_requested")
    first = create_pr_checkout_lease(
        first_scope, owner=first_scope.principal, lease_root=lease_root,
    )
    monkeypatch.setattr(
        "mimir_cultivate.scheduler.active_pr_checkout_lease_paths",
        lambda: set(),
    )
    monkeypatch.setattr(
        "mimir_cultivate.repository._observe_current_pr_head",
        lambda _scope: scope.observed_head_sha,
    )

    resumed, candidates = acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=lease_root,
    )

    assert resumed.path != first.path and not first.path.exists()
    assert candidates == ()
    assert resumed.scope_id == scope.scope_id
    assert len([
        path for path in lease_root.iterdir() if path.is_dir() and not path.name.startswith(".")
    ]) == 1


@pytest.mark.parametrize("failure", ["network failure", "unknown pull request", "ambiguous response"])
def test_acquire_keeps_unpublished_foreign_lease_when_live_head_cannot_be_observed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    first_scope = replace(scope, event_type="pr_review_requested")
    first = create_pr_checkout_lease(
        first_scope, owner=first_scope.principal, lease_root=lease_root,
    )
    _git(first.path, "commit", "--allow-empty", "-qm", "unpublished repair")

    class UnobservableForge:
        def get_pull_request_snapshot(self, _repository: str, _number: int):
            if failure == "ambiguous response":
                return SimpleNamespace(
                    state="open",
                    number=scope.pr_number + 1,
                    head_ref=scope.head_ref,
                    head_sha=scope.observed_head_sha,
                )
            raise RuntimeError(failure)

    monkeypatch.setattr(
        "mimir_cultivate.forge._client_for_repository",
        lambda _repository: UnobservableForge(),
    )

    with pytest.raises(RuntimeError, match="unpublished_own_commits"):
        acquire_pr_checkout_lease(scope, owner=scope.principal, lease_root=lease_root)

    assert first.path.is_dir()


def test_acquire_does_not_trust_new_scope_sha_to_release_matching_live_head(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _repo, old_scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    old_lease = create_pr_checkout_lease(
        old_scope, owner=old_scope.principal, lease_root=lease_root,
    )
    caller_scope = replace(old_scope, observed_head_sha="f" * 40)
    monkeypatch.setattr(
        "mimir_cultivate.repository._observe_current_pr_head",
        lambda _scope: old_scope.observed_head_sha,
    )

    with pytest.raises(RuntimeError, match="include another scope"):
        acquire_pr_checkout_lease(
            caller_scope, owner=caller_scope.principal, lease_root=lease_root,
        )

    assert old_lease.path.is_dir()


@pytest.mark.parametrize("dirty_kind", ["tracked", "untracked"])
def test_acquire_archives_dirty_superseded_lease_before_releasing_it(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    dirty_kind: str,
) -> None:
    # Same-turn recovery remains supported; cross-turn dirt is refused (#2193).
    monkeypatch.setattr("mimir_cultivate.repository._lease_turn_id", lambda: "active-turn")
    repo, old_scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    old_lease = create_pr_checkout_lease(
        old_scope, owner=old_scope.principal, lease_root=lease_root,
    )
    retained = old_lease.path / ("file.txt" if dirty_kind == "tracked" else "retained.txt")
    retained.write_text("unfinished fix\n", encoding="utf-8")
    fresh_scope = _advance_pr_head(repo, old_scope)
    events: list[tuple[str, dict[str, object]]] = []
    monkeypatch.setattr(
        "mimir_cultivate.repository._observe_current_pr_head",
        lambda _scope: fresh_scope.observed_head_sha,
    )
    monkeypatch.setattr(
        "mimir.event_logger.log_event_sync",
        lambda kind, **fields: events.append((kind, fields)),
    )

    fresh_lease, candidates = acquire_pr_checkout_lease(
        fresh_scope, owner=fresh_scope.principal, lease_root=lease_root,
    )

    bundle = next((lease_root / ".recovery").glob("*.bundle"))
    archive = bundle.with_suffix(".worktree.tar.gz")
    with tarfile.open(archive, "r:gz") as recovered:
        restored = recovered.extractfile(
            f"worktree/{'file.txt' if dirty_kind == 'tracked' else 'retained.txt'}"
        )
        assert restored is not None
        assert restored.read() == b"unfinished fix\n"
    assert not old_lease.path.exists()
    assert fresh_lease.path.is_dir()
    assert candidates == ()
    assert events[0] == (
        "pr_checkout_lease_retained",
        {
            "repository": fresh_scope.canonical_repo,
            "pull_request": fresh_scope.pr_number,
            "scope_id": fresh_scope.scope_id,
            "candidates": [{
                "commit": old_scope.observed_head_sha,
                "path": str(old_lease.path),
            }],
        },
    )


def test_dirty_worktree_recovery_reuses_existing_archive_on_retry(
    tmp_path: Path,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner=scope.principal, lease_root=lease_root)
    retained = lease.path / "retained.txt"
    retained.write_text("unfinished fix\n", encoding="utf-8")
    head = _git(lease.path, "rev-parse", "HEAD")

    def runner(args):
        return subprocess.run(args, capture_output=True, text=True, check=False)

    bundle = _preserve_checkout_head(lease, head, runner)
    archive = _preserve_dirty_worktree(lease, bundle)

    assert _preserve_dirty_worktree(lease, bundle) == archive
    assert _recover_retained_checkout(
        lease, head=head, dirty=True, runner=runner,
    ) == bundle
    with tarfile.open(archive, "r:gz") as recovered:
        restored = recovered.extractfile("worktree/retained.txt")
        assert restored is not None
        assert restored.read() == b"unfinished fix\n"


def test_acquire_leaves_superseded_lease_when_recovery_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo, old_scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    old_lease = create_pr_checkout_lease(
        old_scope, owner=old_scope.principal, lease_root=lease_root,
    )
    (old_lease.path / "fix.txt").write_text("unpublished\n", encoding="utf-8")
    _git(old_lease.path, "add", "fix.txt")
    _git(old_lease.path, "commit", "-q", "-m", "unpublished")
    head = _git(old_lease.path, "rev-parse", "HEAD")
    fresh_scope = _advance_pr_head(repo, old_scope)
    monkeypatch.setattr(
        "mimir_cultivate.repository._observe_current_pr_head",
        lambda _scope: fresh_scope.observed_head_sha,
    )

    def runner(args):
        if "bundle" in args and "create" in args:
            return subprocess.CompletedProcess(args, 1, "", "disk full\n")
        return subprocess.run(args, capture_output=True, text=True, check=False)

    with pytest.raises(RuntimeError) as failure:
        acquire_pr_checkout_lease(
            fresh_scope,
            owner=fresh_scope.principal,
            lease_root=lease_root,
            runner=runner,
        )

    message = str(failure.value)
    assert str(old_lease.path) in message
    assert head in message
    assert "Operator must preserve the checkout and recover or publish" in message
    assert old_lease.path.is_dir()
    assert old_lease.revoked is False
    assert not list((lease_root / ".recovery").glob("*.bundle"))


def test_pr_checkout_lease_cleanup_bundles_unpublished_commit_on_lease_branch(
    tmp_path: Path,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner="mimir-bot", lease_root=lease_root)
    (lease.path / "fix.txt").write_text("authorized fix\n", encoding="utf-8")
    _git(lease.path, "add", "fix.txt")
    _git(lease.path, "commit", "-q", "-m", "fix")

    assert _git(lease.path, "rev-parse", "HEAD") != lease.head_sha
    fix_head = _git(lease.path, "rev-parse", "HEAD")
    assert cleanup_pr_checkout_lease(lease) is True

    bundle = next((lease_root / ".recovery").glob("*.bundle"))
    assert fix_head in _git(bundle.parent, "bundle", "list-heads", str(bundle))
    assert not lease.path.exists()


def test_pr_checkout_lease_cleanup_rechecks_remote_without_publication_proof(
    tmp_path: Path,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner="mimir-bot", lease_root=lease_root)
    _git(lease.path, "update-ref", "-d", "refs/mimir/pr-checkout-lease/published")
    _git(lease.path, "reset", "--hard", lease.base_sha)
    _git(lease.path, "push", "--force", "origin", f"HEAD:{scope.destination_ref}")
    _git(lease.path, "fetch", "origin", scope.destination_ref)

    assert cleanup_pr_checkout_lease(lease) is True

    assert not lease.path.exists()
    assert not (lease_root / ".recovery").exists()


def test_pr_checkout_lease_cleanup_refuses_mismatched_origin(tmp_path: Path) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner="mimir-bot", lease_root=lease_root)
    _git(lease.path, "remote", "set-url", "origin", "https://example.com/other.git")

    with pytest.raises(RuntimeError) as refusal:
        cleanup_pr_checkout_lease(lease)

    assert str(refusal.value) == (
        "PR checkout lease cleanup origin mismatch: "
        f"expected {scope.canonical_origin!r}; actual 'https://example.com/other.git'"
    )
    assert lease.path.is_dir()


def test_pr_checkout_lease_cleanup_accepts_metadata_before_additive_field(
    tmp_path: Path,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner="mimir-bot", lease_root=lease_root)
    metadata_path = lease.path / ".git" / "mimir-pr-checkout-lease.json"
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    metadata["version"] = 1
    del metadata["scope_base_sha"]
    metadata_path.write_text(json.dumps(metadata, sort_keys=True) + "\n", encoding="utf-8")

    assert cleanup_pr_checkout_lease(lease) is True


def test_pr_checkout_lease_cleanup_refuses_directory_from_another_lease(
    tmp_path: Path,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner="mimir-bot", lease_root=lease_root)
    other = create_pr_checkout_lease(scope, owner="mimir-bot", lease_root=lease_root)

    with pytest.raises(RuntimeError) as refusal:
        cleanup_pr_checkout_lease(replace(lease, path=other.path))

    message = str(refusal.value)
    assert "PR checkout lease cleanup metadata" in message
    assert "mismatch: expected" in message
    assert "; actual " in message
    assert lease.path.is_dir()
    assert other.path.is_dir()


def test_pr_checkout_lease_cleanup_refuses_wrong_branch(tmp_path: Path) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner="mimir-bot", lease_root=lease_root)
    _git(lease.path, "branch", "other", lease.head_sha)
    _git(lease.path, "checkout", "-q", "other")

    with pytest.raises(RuntimeError) as refusal:
        cleanup_pr_checkout_lease(lease)

    assert str(refusal.value) == (
        "PR checkout lease cleanup branch mismatch: "
        f"expected {scope.head_ref!r}; actual 'other'"
    )
    assert lease.path.is_dir()


def test_pr_checkout_lease_cleanup_bundles_unrelated_head_on_expected_branch(
    tmp_path: Path,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner="mimir-bot", lease_root=lease_root)
    _git(lease.path, "checkout", "-q", "--orphan", "unrelated")
    _git(lease.path, "rm", "-q", "-rf", ".")
    (lease.path / "replacement.txt").write_text("unrelated\n", encoding="utf-8")
    _git(lease.path, "add", "replacement.txt")
    _git(lease.path, "commit", "-q", "-m", "unrelated history")
    unrelated_head = _git(lease.path, "rev-parse", "HEAD")
    _git(lease.path, "branch", "-M", scope.head_ref)

    assert cleanup_pr_checkout_lease(lease) is True

    bundle = next((lease_root / ".recovery").glob("*.bundle"))
    assert unrelated_head in _git(bundle.parent, "bundle", "list-heads", str(bundle))
    assert not lease.path.exists()


def test_pr_checkout_lease_cleanup_refuses_missing_required_identity_field(
    tmp_path: Path,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner="mimir-bot", lease_root=lease_root)
    metadata_path = lease.path / ".git" / "mimir-pr-checkout-lease.json"
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    del metadata["recovery_id"]
    metadata_path.write_text(json.dumps(metadata, sort_keys=True) + "\n", encoding="utf-8")

    with pytest.raises(RuntimeError) as refusal:
        cleanup_pr_checkout_lease(lease)

    assert str(refusal.value) == (
        "PR checkout lease cleanup metadata recovery_id mismatch: "
        f"expected {lease.recovery_id!r}; actual <missing>"
    )
    assert lease.path.is_dir()


def test_pr_checkout_lease_fails_closed_on_moved_head(tmp_path: Path) -> None:
    repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    (repo / "head-moved.txt").write_text("new head\n", encoding="utf-8")
    _git(repo, "add", "head-moved.txt")
    _git(repo, "commit", "-q", "-m", "move head")
    moved_head = _git(repo, "rev-parse", "HEAD")
    _git(repo, "push", "-q", "origin", "HEAD:worklink/7")

    with pytest.raises(RuntimeError) as refusal:
        create_pr_checkout_lease(
            scope,
            owner="mimir-bot",
            lease_root=lease_root,
        )

    assert "PR head advanced" in str(refusal.value)
    assert scope.observed_head_sha in str(refusal.value)
    assert moved_head in str(refusal.value)
    assert list(lease_root.iterdir()) == []


def test_pr_checkout_lease_accepts_base_advanced_by_unrelated_merge(tmp_path: Path) -> None:
    repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    _git(repo, "checkout", "-q", "main")
    (repo / "before-scope.txt").write_text("earlier merged work\n", encoding="utf-8")
    _git(repo, "add", "before-scope.txt")
    _git(repo, "commit", "-q", "-m", "advance before scope is minted")
    scoped_base = _git(repo, "rev-parse", "HEAD")
    _git(repo, "push", "-q", "origin", "HEAD:main")
    scope = replace(scope, observed_base_sha=scoped_base)
    (repo / "unrelated.txt").write_text("merged work\n", encoding="utf-8")
    _git(repo, "add", "unrelated.txt")
    _git(repo, "commit", "-q", "-m", "unrelated merge")
    advanced_base = _git(repo, "rev-parse", "HEAD")
    _git(repo, "push", "-q", "origin", "HEAD:main")

    lease = create_pr_checkout_lease(scope, owner="mimir-bot", lease_root=lease_root)

    assert lease.scope_base_sha == scope.observed_base_sha
    assert lease.base_sha == advanced_base
    assert _git(lease.path, "merge-base", lease.head_sha, lease.base_sha) != scope.observed_base_sha
    assert _git(lease.path, "merge-base", "--is-ancestor", lease.scope_base_sha, lease.base_sha) == ""


def test_pr_checkout_lease_refuses_rewritten_base_with_both_identities(tmp_path: Path) -> None:
    repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    _git(repo, "checkout", "-q", "--orphan", "rewritten-main")
    _git(repo, "rm", "-q", "-rf", ".")
    (repo / "replacement.txt").write_text("replacement history\n", encoding="utf-8")
    _git(repo, "add", "replacement.txt")
    _git(repo, "commit", "-q", "-m", "replace main history")
    rewritten_base = _git(repo, "rev-parse", "HEAD")
    _git(repo, "push", "-q", "--force", "origin", "HEAD:main")

    with pytest.raises(RuntimeError) as refusal:
        create_pr_checkout_lease(scope, owner="mimir-bot", lease_root=lease_root)

    message = str(refusal.value)
    assert "PR base history rewritten" in message
    assert (
        f"scoped base {scope.observed_base_sha} is unreachable from fetched base {rewritten_base}"
        in message
    )
    assert list(lease_root.iterdir()) == []


def test_pr_checkout_lease_does_not_report_git_failure_as_base_rewrite(tmp_path: Path) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()

    def runner(args):
        if list(args[-4:-2]) == ["merge-base", "--is-ancestor"]:
            return subprocess.CompletedProcess(args, 128, "", "ancestry inspection failed\n")
        return subprocess.run(args, capture_output=True, text=True, check=False)

    with pytest.raises(RuntimeError) as refusal:
        create_pr_checkout_lease(
            scope, owner="mimir-bot", lease_root=lease_root, runner=runner,
        )

    assert str(refusal.value) == "ancestry inspection failed"
    assert "history rewritten" not in str(refusal.value)
    assert list(lease_root.iterdir()) == []


def test_pr_checkout_lease_refuses_base_that_already_contains_head(tmp_path: Path) -> None:
    repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    _git(repo, "push", "-q", "origin", f"{scope.observed_head_sha}:main")

    with pytest.raises(RuntimeError) as refusal:
        create_pr_checkout_lease(scope, owner="mimir-bot", lease_root=lease_root)

    message = str(refusal.value)
    assert "PR base already contains the authorized head" in message
    assert f"fetched base {scope.observed_head_sha}" in message
    assert f"authorized head {scope.observed_head_sha} is stale as an open PR" in message
    assert list(lease_root.iterdir()) == []


def test_pr_checkout_recovery_refuses_scope_mismatch_and_symlink(tmp_path: Path) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner="mimir-bot", lease_root=lease_root)

    with pytest.raises(RuntimeError, match="scope mismatch"):
        recover_pr_checkout_lease(
            lease.path,
            replace(scope, canonical_repo="other/repo"),
            owner="mimir-bot",
            lease_root=lease_root,
        )
    alias = lease_root / "alias"
    alias.symlink_to(lease.path, target_is_directory=True)
    with pytest.raises(RuntimeError, match="escapes"):
        recover_pr_checkout_lease(alias, scope, owner="mimir-bot", lease_root=lease_root)


def test_review_state_refuses_mismatched_or_inactive_checkout_lease(
    tmp_path: Path,
) -> None:
    _repo, scope = _repo_and_scope(tmp_path)
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    lease = create_pr_checkout_lease(scope, owner="mimir-bot", lease_root=lease_root)

    refused = (
        replace(lease, scope_id="other-scope"),
        replace(lease, owner="other-owner"),
        replace(lease, revoked=True),
    )
    for candidate in refused:
        state = RepoReviewState(scope)
        with pytest.raises(ValueError, match="does not match review scope"):
            state.attach_checkout_lease(candidate)
        assert state.checkout_lease is None
        assert state.checked_out is False


@pytest.fixture
def selected_tracked_file_policy():
    from importlib.metadata import PackageNotFoundError, version

    try:
        version("mimir-cultivate")
    except PackageNotFoundError:
        pytest.skip("requires installed Cultivate")
    pytest.importorskip("mimir_cultivate")
    from mimir.plugins.core import policy_scope
    from mimir.plugins.manager import load_plugins

    with policy_scope(load_plugins(enable="cultivate").policy):
        yield


@pytest.mark.usefixtures("selected_tracked_file_policy")
@pytest.mark.asyncio
async def test_protected_reads_allow_only_tracked_files_in_exact_authorized_pr_lease(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo, initial_scope = _repo_and_scope(tmp_path)
    credential = "-----BEGIN " + "OPENSSH PRIVATE KEY-----"
    published = repo / "tests" / "test_access_control.py"
    published.parent.mkdir()
    published.write_text(credential + "\n" + "fixture padding\n" * 5020, encoding="utf-8")
    tracked_protected_source = repo / ".env"
    tracked_protected_source.write_text("TOKEN=placeholder\n", encoding="utf-8")
    _git(repo, "add", "tests/test_access_control.py", ".env")
    _git(repo, "commit", "-q", "-m", "add authorization tests")
    head = _git(repo, "rev-parse", "HEAD")
    _git(repo, "push", "-q", "origin", "HEAD:worklink/7")
    scope = replace(initial_scope, observed_head_sha=head)

    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    state = RepoReviewState(scope)
    lease = create_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=lease_root, review_state=state,
    )
    other_lease = create_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=lease_root,
    )
    tracked = lease.path / "tests" / "test_access_control.py"
    tracked_protected = lease.path / ".env"
    other_tracked = other_lease.path / "tests" / "test_access_control.py"
    assert credential in tracked.read_text(encoding="utf-8")

    untracked = lease.path / "notes.txt"
    untracked.write_text(
        credential + "\nnot published\n", encoding="utf-8",
    )
    untracked_env = lease.path / "scratch" / ".env"
    untracked_env.parent.mkdir()
    untracked_env.write_text("TOKEN=ghp_" + "a" * 30 + "\n", encoding="utf-8")
    escape = lease.path / "escaped-tests.py"
    escape.symlink_to(repo / "tests" / "test_access_control.py")

    read_roots = (str(lease.path), str(other_lease.path), str(repo))
    auth = AuthContext(
        principal="service:poller:github-activity",
        canonical_principal="poller:github-activity",
        roles=("service",),
        event_ingress=None,
        trigger="poller",
        channel_id="poller:github-activity",
        interactivity=TurnInteractivity.NON_INTERACTIVE,
        is_service=True,
        service_authority=SimpleNamespace(filesystem_read_roots=read_roots),
        enforcement_enabled=True,
        repo_review_state=state,
        repo_pr_action_scope=scope,
    )
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path / "home"))
    events = []
    monkeypatch.setattr(
        "mimir.tools.budget_gate._emit_event_sync",
        lambda kind, **fields: events.append((kind, fields)),
    )

    token = set_current_turn(SimpleNamespace(turn_id="tracked-pr-read", auth_context=auth))
    try:
        lease_backend = WriteGuardBackend(lease.path, [])
        sync_result = lease_backend.read(str(tracked))
        async_result = await lease_backend.aread(str(tracked), offset=5000, limit=20)
        grep_result = lease_backend.grep("BEGIN OPENSSH", str(tracked))
        glob_result = lease_backend.glob("test_access_control.py", str(tracked.parent))
        untracked_result = lease_backend.read(str(untracked))
        untracked_grep = lease_backend.grep("BEGIN OPENSSH", str(untracked))
        tracked_protected_result = lease_backend.read(str(tracked_protected))
        env_result = lease_backend.read(str(untracked_env))
        escape_result = lease_backend.read(str(escape))
        other_result = WriteGuardBackend(other_lease.path, []).read(str(other_tracked))
        live_result = WriteGuardBackend(repo, []).read(str(published))
    finally:
        reset_current_turn(token)

    assert sync_result.error is None
    assert credential in sync_result.file_data["content"]
    assert async_result.error is None
    assert any(match["path"].endswith("tests/test_access_control.py") for match in grep_result.matches)
    assert any(match["path"].endswith("tests/test_access_control.py") for match in glob_result.matches)
    assert untracked_grep.matches == []
    result_refusal = (
        "Read denied: protected_read_result. For published PR content, "
        "use pr_files or pr_diff."
    )
    name_refusal = (
        "Read denied: protected_name_match. "
        "Use a non-secret source or an authorized secret interface."
    )
    assert untracked_result.error == result_refusal
    assert tracked_protected_result.error == name_refusal
    assert env_result.error == name_refusal
    assert escape_result.error is not None
    assert other_result.error == result_refusal
    assert live_result.error == result_refusal
    denied_targets = {
        fields["target"]
        for kind, fields in events
        if kind == "hard_boundary_denied"
        and fields["reason"] in {"protected_name_match", "protected_read_result"}
    }
    assert str(untracked) in denied_targets
    assert str(tracked_protected) in denied_targets
    assert str(untracked_env) in denied_targets
    assert str(other_tracked) in denied_targets
    assert str(published) in denied_targets

    for denied_auth in (
        replace(auth, is_service=False),
        replace(auth, repo_review_state=None, repo_pr_action_scope=None),
        replace(auth, repo_pr_action_scope=initial_scope),
    ):
        token = set_current_turn(SimpleNamespace(turn_id="unauthorized-pr-read", auth_context=denied_auth))
        try:
            denied = WriteGuardBackend(lease.path, []).read(str(tracked))
        finally:
            reset_current_turn(token)
        assert denied.error == result_refusal

    lease.revoke()
    token = set_current_turn(SimpleNamespace(turn_id="revoked-pr-read", auth_context=auth))
    try:
        revoked = WriteGuardBackend(lease.path, []).read(str(tracked))
    finally:
        reset_current_turn(token)
    assert revoked.error == result_refusal


@pytest.mark.usefixtures("selected_tracked_file_policy")
@pytest.mark.parametrize(
    "case",
    ["own", "no_active_lease", "different_pr", "outside", "untracked", "same_pr_other_state"],
)
def test_discovered_pr_protected_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str,
) -> None:
    from mimir.access_control import (
        _target_within_active_pr_checkout_lease,
        resolve_repository_review_state,
    )
    from mimir.read_policy import (
        file_contains_secret, non_admin_read_filter_enabled, protected_read_denial_reason,
    )
    from mimir_cultivate.repository import RepoGitTools

    repo, initial_scope = _repo_and_scope(tmp_path)
    credential = "ghp_" + "Synthetic9" * 4
    (repo / "fixture.txt").write_text(credential + "\n", encoding="utf-8")
    _git(repo, "add", "fixture.txt")
    _git(repo, "commit", "-qm", "credential-shaped fixture")
    _git(repo, "push", "-q", "origin", "HEAD:worklink/7")
    scope = replace(
        initial_scope, observed_head_sha=_git(repo, "rev-parse", "HEAD"),
        provenance="server_discovered",
    )
    root = tmp_path / "leases"
    root.mkdir()
    state = RepoReviewState(scope)
    lease = create_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=state,
    )
    discovered = ServerDiscoveredPRStates()
    discovered.remember(state)
    target = lease.path / "fixture.txt"
    fallback = None
    if case == "no_active_lease":
        lease.revoke()
    elif case == "different_pr":
        other_scope = replace(scope, pr_number=8)
        other_lease = create_pr_checkout_lease(
            other_scope, owner=scope.principal, lease_root=root,
        )
        target = other_lease.path / "fixture.txt"
    elif case == "outside":
        target = repo / "fixture.txt"
        fallback = state
    elif case == "untracked":
        target = lease.path / "untracked.txt"
        target.write_text(credential + "\n", encoding="utf-8")
    elif case == "same_pr_other_state":
        # The same repo/PR key is not proof of ownership of this state object.
        discovered = ServerDiscoveredPRStates()
        discovered.remember(RepoReviewState(scope))
        fallback = state

    auth = replace(
        _service_auth(SimpleNamespace(filesystem_read_roots=(str(tmp_path),))),
        server_discovered_pr_states=discovered, repo_review_state=fallback,
    )
    assert auth.is_service and auth.roles == ()
    assert auth.repo_pr_scope_registry is None
    assert auth.repo_pr_action_scope is None
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path / "home"))
    assert protected_read_denial_reason(target) is None
    assert file_contains_secret(target)
    resolved, refusal = resolve_repository_review_state(auth, path=str(target))
    if case in {"no_active_lease", "different_pr"}:
        assert resolved is None
    else:
        assert resolved is state and refusal is None
        assert (discovered.resolve(state.repo, state.pr_number) is state) == (
            case != "same_pr_other_state"
        )
        assert _target_within_active_pr_checkout_lease(str(target), state) == (case != "outside")
        if case != "outside":
            assert RepoGitTools(state).is_tracked_file(target) == (case != "untracked")

    token = set_current_turn(SimpleNamespace(turn_id="discovered-pr-read", auth_context=auth))
    try:
        assert non_admin_read_filter_enabled()
        result = WriteGuardBackend(target.parent, []).read(str(target))
    finally:
        reset_current_turn(token)
    if case == "own":
        assert result.error is None
        assert credential in result.file_data["content"]
    else:
        assert result.error == (
            "Read denied: protected_read_result. For published PR content, "
            "use pr_files or pr_diff."
        )


def _service_auth(service) -> AuthContext:
    labels = InformationFlowLabels()
    return AuthContext(
        principal="service:poller:github-activity",
        canonical_principal="poller:github-activity",
        roles=(),
        event_ingress=None,
        trigger="poller",
        channel_id="poller:github-activity",
        interactivity=TurnInteractivity.NON_INTERACTIVE,
        is_service=True,
        service_authority=service,
        enforcement_enabled=True,
        ifc_labels=labels,
    )


@pytest.mark.usefixtures("selected_tracked_file_policy")
def test_github_activity_write_grant_is_exactly_active_lease_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home = tmp_path / "home"
    source = tmp_path / "source"
    lease_root = tmp_path / "leases"
    lease_path = lease_root / "scope-lease"
    sibling = lease_root / "other-lease"
    for path in (home, source, lease_path, sibling):
        path.mkdir(parents=True)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_FILE_TOOL_ROOTS", f"{source}:rw")
    scope = RepoPRActionScope(
        provenance="poller_payload", canonical_repo="o/r",
        canonical_root=str(source.resolve()), canonical_origin="https://github.com/o/r.git",
        principal="mimir-bot", event_type="pr_changes_requested_stale",
        allowed_operations=frozenset(action.value for action in RepoPRAction),
        pr_number=7, head_repo="o/r", head_remote="origin",
        destination_ref="refs/heads/worklink/7", observed_head_sha="a" * 40,
        base_ref="main", observed_base_sha="b" * 40,
    )
    now = datetime.now(UTC)
    lease = PRCheckoutLease(
        canonical_repo="o/r", canonical_origin=scope.canonical_origin,
        source_root=source.resolve(), scope_base_sha="b" * 40,
        base_sha="b" * 40, head_sha="a" * 40,
        destination_ref=scope.destination_ref, owner="mimir-bot", scope_id=scope.scope_id,
        path=lease_path, lease_root=lease_root, created_at=now,
        expires_at=now + timedelta(hours=1), recovery_id="recovery",
    )
    state = RepoReviewState(scope)
    state.attach_checkout_lease(lease)
    service = build_trigger_service_principal(
        canonical="poller:github-activity", trigger="poller", profile="github",
        tier=CapabilityTier.CODE_EXECUTION, capabilities=("write_file", "edit_file"),
        creation_path="test",
    )
    auth = replace(_service_auth(service), repo_review_state=state)
    registry = ToolRegistry()

    def allowed(path: Path) -> bool:
        return registry.authorize_tool(
            "write_file", auth, enforce=True, target_channel=str(path),
        ).allowed

    assert allowed(lease_path / "change.py") is True
    assert allowed(source / "change.py") is False
    assert allowed(sibling / "change.py") is False
    lease.revoke()
    assert allowed(lease_path / "change.py") is False


# -- pr-retirement: the legacy PR write path behind MIMIR_PR_WRITE_RETIREMENT -----------------------------


@pytest.fixture
def retirement_env(tmp_path, monkeypatch):
    from mimir_cultivate import pr_write_retirement as retirement

    home = tmp_path / "home"
    home.mkdir()
    leases = tmp_path / "leases"
    leases.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(leases))
    monkeypatch.delenv(retirement.FLAG, raising=False)

    def flag(value):
        if value is None:
            monkeypatch.delenv(retirement.FLAG, raising=False)
        else:
            monkeypatch.setenv(retirement.FLAG, value)

    return SimpleNamespace(home=home, leases=leases, flag=flag, module=retirement, tmp=tmp_path)


def _legacy_lease(root, name, *, pr, kind):
    lease = root / name
    subprocess.run(["git", "init", "-q", str(lease)], check=True)
    _git(lease, "config", "user.email", "test@example.com")
    _git(lease, "config", "user.name", "test")
    (lease / "file.txt").write_text("work\n", encoding="utf-8")
    _git(lease, "add", "file.txt")
    _git(lease, "commit", "-qm", "legacy work")
    head = _git(lease, "rev-parse", "HEAD")
    (lease / ".git/mimir-pr-checkout-lease.json").write_text(json.dumps({
        "canonical_repo": "owner/repo", "pr_number": pr, "destination_ref": f"refs/heads/pr-{pr}",
        "head_sha": "0" * 40 if kind == "clean_unpublished" else head,
    }))
    if kind == "dirty":
        (lease / "file.txt").write_text("unsaved\n", encoding="utf-8")
    elif kind == "interrupted":
        (lease / ".git/MERGE_HEAD").write_text(head + "\n")
    return lease


def _seed_legacy_inventory(env):
    for pr, kind in ((7, "dirty"), (8, "interrupted"), (9, "clean_unpublished")):
        _legacy_lease(env.leases, f"lease-{pr}", pr=pr, kind=kind)
    recovery = env.leases / ".recovery"
    recovery.mkdir()
    (recovery / "old.bundle").write_bytes(b"bundle")
    (recovery / "old.json").write_text(json.dumps({"wake_pending": True, "lease": {
        "canonical_repo": "owner/repo", "pr_number": 10}}))
    drafts = env.home / "state" / "pr-lease-drafts"
    (drafts / "draft-1").mkdir(parents=True)
    (drafts / "draft-1" / "archive.tar").write_bytes(b"draft")


def _tree(*roots):
    return sorted(str(path) for root in roots if root.exists() for path in root.rglob("*"))


def _token_paths(env):
    """Each inventory root's identity token: (lease root, draft root)."""
    token = env.module.ROOT_TOKEN
    return env.leases / token, env.home / "state" / "pr-lease-drafts" / token


def _untokened_marker(env, key, *, keep_token):
    """Record one root without its identity token (by path, device and inode); never a valid shape."""
    retirement = env.module
    marker = retirement.read_marker(env.home)
    token = dict(zip(("lease_root", "draft_root"), _token_paths(env)))[key]
    if not keep_token:
        token.unlink()
    value = token.parent.stat()
    marker[key] = {"path": str(token.parent), "device": value.st_dev, "inode": value.st_ino}
    retirement._write_marker(env.home, marker)
    return marker


def _remove_marker(env):
    from mimir_cultivate.worklink.pr_ownership import pr_control_directory

    (pr_control_directory(env.home) / env.module.MARKER).unlink()


def test_pr_write_retirement_flag_soak_and_fail_closed(retirement_env):
    env = retirement_env
    retirement = env.module
    assert not retirement.flag_enabled() and not retirement.write_retirement_active()
    retirement.startup_check(env.home)  # Soak: nothing is provisioned.
    assert retirement.read_marker(env.home) is None
    env.flag("0")
    assert not retirement.write_retirement_active()
    env.flag("yes")
    assert retirement.write_retirement_active()  # An invalid flag fails closed.
    with pytest.raises(retirement.PRWriteRetirementError, match="must be unset") as exc:
        retirement.startup_check(env.home)
    assert exc.value.code == "invalid_flag"
    env.flag("1")
    assert retirement.write_retirement_active()
    # An unreadable protected marker also fails closed.
    env.flag(None)
    retirement._write_marker(env.home, {"version": 2})
    assert retirement.write_retirement_active()
    with pytest.raises(retirement.PRWriteRetirementError) as exc:
        retirement.startup_check(env.home)
    assert exc.value.code == "marker_invalid"


@pytest.mark.parametrize("case", [
    "flag_without_marker", "marker_without_flag", "rolled_back_with_flag", "unset_root", "missing_root",
    "different_root", "recreated_root", "retired", "rolled_back", "untokened_root",
])
def test_pr_write_retirement_startup_refuses_before_producers(retirement_env, monkeypatch, case):
    import asyncio
    import shutil

    from mimir.plugins.manager import load_plugins

    env = retirement_env
    retirement = env.module
    if case != "flag_without_marker":
        env.flag("1")
        retirement.migrate(env.home)
    if case in {"rolled_back_with_flag", "rolled_back"}:
        env.flag(None)
        retirement.rollback(env.home)
    env.flag(None if case in {"marker_without_flag", "rolled_back"} else "1")
    if case == "unset_root":
        monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", "")
    elif case == "missing_root":
        shutil.rmtree(env.leases)
    elif case == "different_root":
        other = env.tmp / "other-leases"
        other.mkdir()
        monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(other))
    elif case == "recreated_root":
        # The fresh directory has no identity token, whichever inode it reuses.
        shutil.rmtree(env.leases)
        env.leases.mkdir()
    elif case == "untokened_root":
        _untokened_marker(env, "lease_root", keep_token=True)
    expected = {
        "flag_without_marker": "migration_required", "marker_without_flag": "rollback_required",
        "rolled_back_with_flag": "migration_required", "unset_root": "root_unset", "missing_root": "root_missing",
        "different_root": "root_different", "recreated_root": "root_recreated",
        "untokened_root": "marker_invalid",
    }.get(case)
    bundle = SimpleNamespace(config=SimpleNamespace(home=env.home))
    manager = load_plugins(enable="cultivate")
    if expected is None:
        asyncio.run(manager.startup_preflight(bundle))
        return
    # The real plugin preflight, which the server runs before any producer.
    with pytest.raises(RuntimeError, match="startup preflight failed") as failure:
        asyncio.run(manager.startup_preflight(bundle))
    assert failure.value.__cause__.code == expected


def test_pr_write_retirement_list_is_read_only_and_migrate_preserves(retirement_env):
    import fcntl
    import os

    env = retirement_env
    retirement = env.module
    _seed_legacy_inventory(env)
    before = _tree(env.leases, env.home)
    listed = retirement.inventory(env.home)
    assert listed["marker"] is None
    assert sorted(entry["kind"] for entry in listed["entries"]) == [
        "clean_unpublished", "dirty", "draft_archive", "interrupted", "pending_wake",
    ]
    assert _tree(env.leases, env.home) == before
    with pytest.raises(retirement.PRWriteRetirementError) as exc:
        retirement.migrate(env.home)
    assert exc.value.code == "flag_required"
    env.flag("1")
    fd = os.open(env.leases, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)  # A live legacy writer holds the root.
        with pytest.raises(retirement.PRWriteRetirementError) as exc:
            retirement.migrate(env.home)
        assert exc.value.code == "live_writer"
    finally:
        os.close(fd)
    assert retirement.read_marker(env.home) is None and _tree(env.leases, env.home) == before
    from mimir_cultivate import scheduler

    original = scheduler.active_pr_checkout_lease_paths
    scheduler.active_pr_checkout_lease_paths = lambda: {env.leases / "lease-7"}  # A live turn's lease.
    try:
        with pytest.raises(retirement.PRWriteRetirementError) as exc:
            retirement.migrate(env.home)
        assert exc.value.code == "live_writer"
    finally:
        scheduler.active_pr_checkout_lease_paths = original
    assert retirement.read_marker(env.home) is None and _tree(env.leases, env.home) == before

    result = retirement.migrate(env.home)
    marker = retirement.read_marker(env.home)
    assert result["status"] == marker["state"] == "retired" and result["epoch"] == marker["epoch"]
    assert not [path for path in env.leases.iterdir() if not path.name.startswith(".")]
    assert not list((env.leases / ".recovery").glob("*"))
    # Every draft archive moved; only the root's own identity token stays.
    assert [path.name for path in (env.home / "state" / "pr-lease-drafts").iterdir()] == [retirement.ROOT_TOKEN]
    retired = env.leases / ".retired" / marker["epoch"]
    for pr in (7, 8, 9):
        bundle = retired / "leases" / f"lease-{pr}.bundle"
        heads = subprocess.run(["git", "bundle", "list-heads", str(bundle)], capture_output=True, text=True)
        assert heads.returncode == 0 and "refs/heads/" in heads.stdout
        with tarfile.open(retired / "leases" / f"lease-{pr}.tar") as archive:
            assert f"lease-{pr}/file.txt" in archive.getnames()
    assert (retired / "recovery" / "old.json").exists() and (retired / "drafts" / "draft-1").is_dir()
    # Idempotent once retired: the recorded inventory is not rewritten.
    assert retirement.migrate(env.home)["preserved"] == []
    assert retirement.read_marker(env.home) == marker


def test_pr_write_retirement_fences_legacy_writes_and_keeps_review(tmp_path, retirement_env, monkeypatch):
    import asyncio
    from dataclasses import fields as dataclass_fields

    from mimir_cultivate import policy, repository, scheduler
    from mimir_cultivate.worklink.pr_ownership import PRControlError

    env = retirement_env
    _, write_scope = _repo_and_scope(tmp_path)
    review_scope = replace(write_scope, allowed_operations=policy._REVIEW_ACTIONS)
    values = {field.name: getattr(write_scope, field.name) for field in dataclass_fields(write_scope)
              if field.init and field.name != "allowed_operations"}

    def fenced(state):
        if state == "retired":
            env.flag("1")
        else:
            env.flag(None)
        scope = policy.issue_repo_scope(is_remediation=True, **values)
        outcomes = {"scope": scope.allowed_operations}
        try:
            with repository._legacy_pr_admission(write_scope):
                outcomes["write_admission"] = "allowed"
        except PRControlError:
            outcomes["write_admission"] = "refused"
        with repository._legacy_pr_admission(review_scope):
            outcomes["review_admission"] = "allowed"
        for name, scope_value in (("write_tool", write_scope), ("review_tool", review_scope)):
            # Exercise the action fence itself, without the lease a real call needs.
            tools = object.__new__(repository.RepoGitTools)
            tools._retained, tools._scope = False, scope_value
            try:
                tools._require("repo_commit" if name == "write_tool" else "repo_test",
                               *((RepoPRAction.WRITE, RepoPRAction.COMMIT) if name == "write_tool"
                                 else (RepoPRAction.TEST,)))
                outcomes[name] = "allowed"
            except repository.GitRefusal as exc:
                outcomes[name] = exc.code
            except Exception as exc:  # Later, unrelated checks may refuse a fixture scope.
                outcomes[name] = type(exc).__name__
        lease = SimpleNamespace(lease_root=env.leases, path=env.leases / "x", recovery_id="r")
        for sink in ("bundle", "draft"):
            try:
                if sink == "bundle":
                    repository._preserve_checkout_head(lease, "a" * 40, lambda *a, **k: None)
                else:
                    repository._archive_prior_turn_draft(lease, lambda *a, **k: None)
                outcomes[sink] = "allowed"
            except RuntimeError as exc:
                outcomes[sink] = "retired" if "retired" in str(exc) else "other"
            except Exception:
                outcomes[sink] = "other"
        woken = []
        monkeypatch.setattr(repository, "pending_pr_checkout_lease_wakes", lambda root: woken.append(root) or [])
        asyncio.run(scheduler._wake_reclaimed_pr_checkouts(SimpleNamespace(), env.leases))
        outcomes["wake"] = "drained" if woken else "skipped"
        return outcomes

    soak = fenced("soak")
    # Flag-off soak keeps the authorized legacy grants.
    assert {RepoPRAction.WRITE.value, RepoPRAction.COMMIT.value, RepoPRAction.PUSH.value} <= soak["scope"]
    assert soak["write_admission"] == soak["review_admission"] == "allowed"
    assert soak["write_tool"] != "pr_write_retired" and soak["review_tool"] != "pr_write_retired"
    assert soak["bundle"] != "retired" and soak["draft"] != "retired" and soak["wake"] == "drained"

    env.flag("1")
    env.module.migrate(env.home)
    retired = fenced("retired")
    assert retired["scope"] == policy._REVIEW_ACTIONS
    assert retired["write_admission"] == "refused" and retired["review_admission"] == "allowed"
    assert retired["write_tool"] == "pr_write_retired" and retired["review_tool"] != "pr_write_retired"
    assert retired["bundle"] == retired["draft"] == "retired" and retired["wake"] == "skipped"
    # A soak-mode process still sees the protected marker and stays fenced.
    env.flag(None)
    assert env.module.write_retirement_active()


def test_pr_write_retirement_rollback_remint_and_resume(retirement_env):
    from datetime import UTC, datetime

    from mimir_cultivate import repository
    from mimir_cultivate.repository import LeaseAttestationRefusal

    env = retirement_env
    retirement = env.module
    _seed_legacy_inventory(env)
    env.flag("1")
    first = retirement.migrate(env.home)["epoch"]
    with pytest.raises(retirement.PRWriteRetirementError) as exc:
        retirement.rollback(env.home)
    assert exc.value.code == "flag_set"
    env.flag(None)
    old_lease = SimpleNamespace(created_at=datetime.now(UTC))
    rolled = retirement.rollback(env.home)
    marker = retirement.read_marker(env.home)
    assert marker["state"] == "rolled_back" and rolled["epoch"] != first and marker["previous_epochs"] == [first]
    assert not retirement.write_retirement_active()
    retirement.startup_check(env.home)
    # A legacy lease from before the fresh epoch is never revived.
    scope = SimpleNamespace(allowed_operations=frozenset({RepoPRAction.WRITE.value}))
    with pytest.raises(LeaseAttestationRefusal):
        with repository._hold_cached_pr_admission(scope, old_lease):
            pass
    assert (env.leases / ".retired" / first / "leases" / "lease-7.tar").exists()
    assert not (env.leases / "lease-7").exists()

    env.flag("1")
    second = retirement.migrate(env.home)["epoch"]
    marker = retirement.read_marker(env.home)
    assert second not in {first, rolled["epoch"]}
    assert marker["previous_epochs"] == [first, rolled["epoch"]] and marker["state"] == "retired"
    assert (env.leases / ".retired" / first).is_dir()

    # An interrupted migration resumes in its own epoch.
    env.flag(None)
    retirement.rollback(env.home)
    env.flag("1")
    interrupted = {**retirement.read_marker(env.home), "state": "migrating", "epoch": "resumed-epoch"}
    retirement._write_marker(env.home, interrupted)
    with pytest.raises(retirement.PRWriteRetirementError):
        retirement.startup_check(env.home)
    env.flag(None)
    assert retirement.write_retirement_active()  # A migrating marker fences a flag-off process too.
    env.flag("1")
    _legacy_lease(env.leases, "lease-11", pr=11, kind="dirty")
    assert retirement.migrate(env.home)["epoch"] == "resumed-epoch"
    assert retirement.read_marker(env.home)["state"] == "retired"
    assert (env.leases / ".retired" / "resumed-epoch" / "leases" / "lease-11.tar").exists()


def test_pr_write_retirement_unverified_bundle_keeps_the_lease(retirement_env, monkeypatch):
    import os
    import shutil

    env = retirement_env
    retirement = env.module
    lease = _legacy_lease(env.leases, "lease-7", pr=7, kind="dirty")
    real = shutil.which("git")
    fake = env.tmp / "fake-bin"
    fake.mkdir()
    (fake / "git").write_text(
        "#!/bin/sh\nfor arg in \"$@\"; do [ \"$arg\" = verify ] && exit 1; done\n"
        f"exec {real} \"$@\"\n"
    )
    (fake / "git").chmod(0o755)
    monkeypatch.setenv("PATH", f"{fake}{os.pathsep}{os.environ['PATH']}")
    env.flag("1")
    with pytest.raises(retirement.PRWriteRetirementError) as exc:
        retirement.migrate(env.home)
    assert exc.value.code == "preservation_failed"
    # An unverified bundle never retires the work it was meant to preserve.
    assert (lease / "file.txt").read_text() == "unsaved\n"
    assert retirement.read_marker(env.home)["state"] == "migrating"
    monkeypatch.setenv("PATH", os.environ["PATH"].split(os.pathsep, 1)[1])
    assert retirement.migrate(env.home)["status"] == "retired" and not lease.exists()


def test_pr_write_retirement_cli_list_is_independent_of_mutation(retirement_env, capsys):
    import argparse

    from mimir_cultivate import setup

    env = retirement_env
    _seed_legacy_inventory(env)
    before = _tree(env.leases, env.home)
    assert setup.dispatch(argparse.Namespace(cultivate_action="pr-retirement", pr_retirement_action="list")) == 0
    assert len(json.loads(capsys.readouterr().out)["entries"]) == 5
    assert _tree(env.leases, env.home) == before
    assert setup.dispatch(argparse.Namespace(cultivate_action="pr-retirement", pr_retirement_action="migrate")) == 1
    assert "flag_required" in capsys.readouterr().err
    env.flag("1")
    import os

    root = os.environ.pop("MIMIR_PR_CHECKOUT_LEASE_ROOT")
    try:
        assert setup.dispatch(argparse.Namespace(cultivate_action="pr-retirement", pr_retirement_action="migrate")) == 1
        assert "root_unset" in capsys.readouterr().err
    finally:
        os.environ["MIMIR_PR_CHECKOUT_LEASE_ROOT"] = root
    assert setup.dispatch(argparse.Namespace(cultivate_action="pr-retirement", pr_retirement_action="migrate")) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "retired"


def test_pr_write_retirement_roots_bound_by_private_token(retirement_env, capsys):
    """Migrate mints each root's private token; startup compares tokens, not inodes."""
    import argparse
    import os
    import shutil
    import stat

    from mimir_cultivate import setup

    env = retirement_env
    retirement = env.module
    env.flag("1")
    retirement.migrate(env.home)
    marker = retirement.read_marker(env.home)
    for key, token in zip(("lease_root", "draft_root"), _token_paths(env)):
        value = token.lstat()
        assert stat.S_ISREG(value.st_mode) and stat.S_IMODE(value.st_mode) == 0o600
        assert value.st_uid == os.geteuid()
        assert marker[key] == {"path": str(token.parent), "token": token.read_text()}
        assert len(bytes.fromhex(marker[key]["token"])) == 32
    assert marker["lease_root"]["token"] != marker["draft_root"]["token"]
    # Host-mount renumbering keeps each root's contents and modes, not its inode.
    for token in _token_paths(env):
        root = token.parent
        before = root.stat()
        retained = root.with_name(root.name + "-old")
        root.rename(retained)
        shutil.copytree(retained, root)
        assert (before.st_dev, before.st_ino) != (root.stat().st_dev, root.stat().st_ino)
    retirement.startup_check(env.home)
    # The tokens stay private: the listing shows only that each root has one.
    assert setup.dispatch(argparse.Namespace(cultivate_action="pr-retirement", pr_retirement_action="list")) == 0
    listed = capsys.readouterr().out
    assert json.loads(listed)["marker"]["lease_root"] == {"path": str(env.leases), "token": "<private>"}
    assert marker["lease_root"]["token"] not in listed and marker["draft_root"]["token"] not in listed


@pytest.mark.parametrize("root", ["lease_root", "draft_root"])
@pytest.mark.parametrize("fault", [
    "token_changed", "token_trailing", "token_missing", "token_symlink", "token_owner", "token_mode",
    "token_directory", "token_fifo", "marker_token_invalid", "marker_root_invalid",
])
def test_pr_write_retirement_refuses_untrusted_root_token(retirement_env, monkeypatch, root, fault):
    import os

    env = retirement_env
    retirement = env.module
    env.flag("1")
    retirement.migrate(env.home)
    token = dict(zip(("lease_root", "draft_root"), _token_paths(env)))[root]
    recorded = token.read_text()
    fifo_fd = -1
    if fault == "token_changed":
        token.write_text(("0" if recorded[0] != "0" else "1") + recorded[1:])
    elif fault == "token_trailing":
        with token.open("a") as output:
            output.write("x")
    elif fault == "token_mode":
        token.chmod(0o666)  # World-writable.
    elif fault == "token_owner":
        identity = token.stat()
        original = os.fstat

        def foreign(fd):
            value = original(fd)
            if (value.st_dev, value.st_ino) == (identity.st_dev, identity.st_ino):
                fields = list(value)
                fields[4] = os.geteuid() + 1
                return os.stat_result(fields)
            return value

        monkeypatch.setattr(os, "fstat", foreign)
    elif fault == "marker_token_invalid":
        marker = retirement.read_marker(env.home)
        retirement._write_marker(env.home, {**marker, root: {**marker[root], "token": "invalid"}})
    elif fault == "marker_root_invalid":
        marker = retirement.read_marker(env.home)
        retirement._write_marker(env.home, {**marker, root: {"token": recorded}})
    else:
        # The recorded token, kept private but outside the root.
        retained = env.tmp / "retained-token"
        token.rename(retained)
        if fault == "token_symlink":
            token.symlink_to(retained)
        elif fault == "token_directory":
            token.mkdir(mode=0o600)
        elif fault == "token_fifo":
            os.mkfifo(token, 0o600)
            # A special file can supply the right bytes; it is still not a private token file.
            fifo_fd = os.open(token, os.O_RDWR | os.O_NONBLOCK)
            os.write(fifo_fd, recorded.encode())
    expected = {
        "token_changed": "root_recreated", "token_trailing": "root_recreated", "token_missing": "root_recreated",
        "marker_token_invalid": "marker_invalid", "marker_root_invalid": "marker_invalid",
    }.get(fault, "root_untrusted")
    marker = retirement.read_marker(env.home)
    before = os.lstat(token) if os.path.lexists(token) else None
    try:
        # Startup refuses; neither rollback nor migrate adopts the root or rewrites its token.
        for flag, action in (("1", retirement.startup_check), (None, retirement.rollback),
                             ("1", retirement.migrate)):
            env.flag(flag)
            with pytest.raises(retirement.PRWriteRetirementError) as exc:
                action(env.home)
            assert exc.value.code == expected, action.__name__
    finally:
        if fifo_fd >= 0:
            os.close(fifo_fd)
    assert retirement.read_marker(env.home) == marker
    after = os.lstat(token) if os.path.lexists(token) else None
    assert (before is None) == (after is None)
    if before is not None:
        assert (before.st_ino, before.st_mode, before.st_size, before.st_mtime_ns) == (
            after.st_ino, after.st_mode, after.st_size, after.st_mtime_ns)


@pytest.mark.parametrize("keep_token", [False, True])
@pytest.mark.parametrize("root", ["lease_root", "draft_root"])
def test_pr_write_retirement_untokened_root_record_fails_closed(retirement_env, root, keep_token):
    """A root recorded without a token is invalid: never adopted, bound or migrated."""
    env = retirement_env
    retirement = env.module
    tokens = _token_paths(env)
    env.flag("1")
    first = retirement.migrate(env.home)["epoch"]
    marker = _untokened_marker(env, root, keep_token=keep_token)
    before = [path.read_bytes() if path.exists() else None for path in tokens]
    _legacy_lease(env.leases, "lease-7", pr=7, kind="dirty")
    for flag, action in (("1", retirement.startup_check), (None, retirement.rollback), ("1", retirement.migrate)):
        env.flag(flag)
        with pytest.raises(retirement.PRWriteRetirementError) as exc:
            action(env.home)
        assert exc.value.code == "marker_invalid", action.__name__
        # Nothing is rewritten, minted or preserved.
        assert retirement.read_marker(env.home) == marker and marker["epoch"] == first
        assert [path.read_bytes() if path.exists() else None for path in tokens] == before
        assert (env.leases / "lease-7").is_dir() and not (env.leases / ".retired" / first / "leases").exists()


def test_pr_write_retirement_migrate_reuses_only_a_private_existing_token(retirement_env, monkeypatch):
    env = retirement_env
    retirement = env.module
    lease_token = _token_paths(env)[0]
    env.flag("1")
    retirement.migrate(env.home)
    # An interrupted first migrate can leave a minted token before any marker records it.
    _remove_marker(env)
    lease_token.write_text("a" * 64)
    lease_token.chmod(0o600)
    retirement.migrate(env.home)
    assert retirement.read_marker(env.home)["lease_root"] == {"path": str(env.leases), "token": "a" * 64}
    _remove_marker(env)
    lease_token.write_text("not a token")
    lease_token.chmod(0o600)
    with pytest.raises(retirement.PRWriteRetirementError) as exc:
        retirement.migrate(env.home)
    assert exc.value.code == "root_untrusted"
    assert retirement.read_marker(env.home) is None and lease_token.read_text() == "not a token"
    # A token that appears after migrate looked for one is never overwritten.
    lease_token.write_text("b" * 64)
    monkeypatch.setattr(retirement, "_read_root_token", lambda fd, root: None)
    with pytest.raises(FileExistsError):
        retirement.migrate(env.home)
    assert retirement.read_marker(env.home) is None and lease_token.read_text() == "b" * 64


def test_pr_write_retirement_minted_token_is_0600_under_a_restrictive_umask(retirement_env):
    import os
    import stat

    retirement = retirement_env.module
    root = retirement_env.tmp / "inventory-root"
    root.mkdir()
    # A umask that strips the owner's write bit would leave 0400, which the
    # token check itself refuses as untrusted; the mint sets 0600 explicitly.
    previous = os.umask(0o277)
    try:
        record = retirement._bind_root(root)
    finally:
        os.umask(previous)
    token = root / retirement.ROOT_TOKEN
    assert stat.S_IMODE(token.lstat().st_mode) == 0o600
    assert record == {"path": str(root), "token": token.read_text()}
    retirement._check_root(root, record)


def test_pr_write_retirement_startup_never_mints_a_token(retirement_env, monkeypatch):
    env = retirement_env
    retirement = env.module
    lease_token = _token_paths(env)[0]
    env.flag("1")
    retirement.migrate(env.home)
    marker = retirement.read_marker(env.home)
    original = retirement._check_roots

    def checked_then_recreated(home, recorded):
        original(home, recorded)
        lease_token.unlink()  # The root is recreated after startup checked it.

    monkeypatch.setattr(retirement, "_check_roots", checked_then_recreated)
    retirement.startup_check(env.home)
    # Startup is read-only: it never mints a token, even for a root that has lost its own.
    assert retirement.read_marker(env.home) == marker and not lease_token.exists()
    monkeypatch.setattr(retirement, "_check_roots", original)
    with pytest.raises(retirement.PRWriteRetirementError) as exc:
        retirement.startup_check(env.home)
    assert exc.value.code == "root_recreated"


@pytest.mark.parametrize("state", ["retired", "rolled_back"])
def test_pr_write_retirement_migrate_never_rebinds_a_tokened_root(retirement_env, monkeypatch, state):
    env = retirement_env
    retirement = env.module
    lease_token = _token_paths(env)[0]
    env.flag("1")
    retirement.migrate(env.home)
    if state == "rolled_back":
        env.flag(None)
        retirement.rollback(env.home)
        env.flag("1")
    marker = retirement.read_marker(env.home)
    original = retirement._check_roots

    def checked_then_recreated(home, recorded):
        original(home, recorded)
        lease_token.unlink()  # The root is recreated after migrate checked it.

    monkeypatch.setattr(retirement, "_check_roots", checked_then_recreated)
    assert retirement.migrate(env.home)["status"] == "retired"
    after = retirement.read_marker(env.home)
    if state == "retired":
        assert after == marker
    else:
        # A fresh epoch keeps each checked root's record; it never binds the recreated root anew.
        assert after["epoch"] != marker["epoch"]
        assert after["previous_epochs"] == [*marker["previous_epochs"], marker["epoch"]]
        assert (after["lease_root"], after["draft_root"]) == (marker["lease_root"], marker["draft_root"])
    assert not lease_token.exists()
    monkeypatch.setattr(retirement, "_check_roots", original)
    with pytest.raises(retirement.PRWriteRetirementError) as exc:
        retirement.startup_check(env.home)
    assert exc.value.code == "root_recreated"
