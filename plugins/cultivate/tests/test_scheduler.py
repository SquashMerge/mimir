"""Cultivate maintenance registration and selected poller recovery hooks."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from mimir.plugins.manager import load_plugins
from mimir.poller_hooks import PollerHooks, resolve_poller_hooks
from mimir.pollers import _validate_poller_identity
from mimir.scheduler import Scheduler
from mimir_cultivate import scheduler as jobs
from mimir_cultivate import server


async def _enqueue(_event: object) -> bool:
    return True


def test_park_alert_is_provider_owned_and_fires_every_five_minutes(tmp_path: Path) -> None:
    sched = Scheduler(tmp_path / "scheduler.yaml", _enqueue)
    assert not hasattr(sched, "add_worklink_factory_park_alert_job")
    assert jobs.add_factory_park_alert_job(sched, tmp_path, "operator", object())
    job = sched._scheduler.get_job("worklink-factory-park-alert")
    assert job is not None
    assert "minute='*/5'" in str(job.trigger)


@pytest.mark.asyncio
async def test_fresh_worklink_home_registers_reaper_and_lease(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    sched = Scheduler(tmp_path / "scheduler.yaml", _enqueue)
    events: list[tuple[str, dict]] = []

    async def record(kind: str, **fields: object) -> None:
        events.append((kind, fields))

    # Cultivate setup provisions worklink.yaml, but does not write the cron env.
    (tmp_path / "worklink.yaml").write_text("repository: org/repo\n")
    monkeypatch.delenv("MIMIR_WORKLINK_REAPER_CRON", raising=False)
    monkeypatch.delenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", raising=False)
    await server.configure_worklink(sched, tmp_path, "operator", object(), record)
    assert sched._scheduler.get_job("worklink-factory-park-alert") is not None
    reports = sched._scheduler.get_job("worklink-builder-report-alert")
    assert reports is not None
    assert str(next(field for field in reports.trigger.fields if field.name == "minute")) == "*"
    reaper = sched._scheduler.get_job("worklink-reaper")
    assert reaper is not None
    assert "minute='*/30'" in str(reaper.trigger)
    assert "worklink-reaper" in sched.registered_callables()
    assert sched._scheduler.get_job("pr-checkout-lease-reaper") is None
    assert events == []

    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    monkeypatch.setenv("MIMIR_WORKLINK_REAPER_CRON", "0 * * * *")
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(lease_root))
    await server.configure_worklink(sched, tmp_path, "operator", object(), record)
    reaper = sched._scheduler.get_job("worklink-reaper")
    assert reaper is not None
    assert "minute='0'" in str(reaper.trigger)
    assert sched._scheduler.get_job("pr-checkout-lease-reaper") is not None
    assert events == []


@pytest.mark.asyncio
async def test_explicit_empty_reaper_cron_disables_job(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "worklink.yaml").write_text("repository: org/repo\n")
    monkeypatch.setenv("MIMIR_WORKLINK_REAPER_CRON", "")
    sched = Scheduler(tmp_path / "scheduler.yaml", _enqueue)

    async def record(kind: str, **fields: object) -> None:
        pytest.fail(f"unexpected event: {kind} {fields}")

    await server.configure_worklink(sched, tmp_path, None, object(), record)
    assert sched._scheduler.get_job("worklink-reaper") is None


@pytest.mark.asyncio
async def test_reaper_adopts_before_pruning_and_resumes_ci(tmp_path, monkeypatch):
    from mimir_cultivate.worklink import autonomy, ci_recovery
    calls = []
    monkeypatch.delenv("WORKLINK_REPO", raising=False)
    monkeypatch.delenv("MIMIR_WORKLINK_REPO", raising=False)
    monkeypatch.setattr(ci_recovery, "adopt_legacy_starved", lambda home: calls.append("adopt"))
    monkeypatch.setattr(autonomy, "reap_stale_claims_for_home",
        lambda home: SimpleNamespace(reaped=[], examined=0, skipped=0, skipped_issue_ids=[]))
    monkeypatch.setattr(autonomy, "prune_stale_attempt_checkouts_for_home", lambda home: calls.append("prune") or [])
    monkeypatch.setattr(autonomy, "close_merged_chainlinks_for_home", lambda home: [])
    async def resume(home):
        calls.append("resume")
    async def logged(*args, **kwargs):
        pass
    monkeypatch.setattr(jobs, "log_event", logged)
    monkeypatch.setattr(ci_recovery, "resume_for_home", resume)
    scheduler = SimpleNamespace(register_callable=lambda **kw: kw["fn"])
    fire = jobs.add_reaper_job(scheduler, tmp_path)
    await fire()
    assert calls == ["adopt", "prune", "resume"]


@pytest.mark.asyncio
@pytest.mark.parametrize("invalid", [
    None, "repo", "number", "author", "login", "login_unset", "closed", "base_unavailable",
    "unconfigured", "tampered_bundle", "lease_still_present", "lease_path", "missing_pending",
    "lookup_failure", "manifest_number_type", "manifest_number_zero",
])
async def test_reclaimed_lease_wake_revalidates_live_scope_and_retries(tmp_path, monkeypatch, invalid):
    from mimir import access_control
    from mimir import event_logger
    from mimir.models import NormalizedPullRequestSnapshot
    from mimir_cultivate import forge, repository
    from tests.test_pr_checkout_lease import _git, _reclaimed_repair

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setattr(event_logger, "_logger", event_logger.EventLogger(
        tmp_path / "events.jsonl", session_id="lease-wake",
    ))
    repo, prior, root, bundle, head = _reclaimed_repair(tmp_path)
    live_base = prior.observed_base_sha
    if invalid is None:
        _git(repo, "checkout", "main")
        (repo / "main.txt").write_text("new live base\n")
        _git(repo, "add", ".")
        _git(repo, "commit", "-qm", "advance live base")
        _git(repo, "push", "origin", "main")
        live_base = _git(repo, "rev-parse", "HEAD")
    monkeypatch.setenv("GITHUB_REPOS", prior.canonical_repo)
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", prior.principal)
    monkeypatch.setattr(access_control, "_github_repo_from_remote", lambda _: prior.canonical_repo)
    monkeypatch.setattr(access_control, "_canonical_repo_binding_resolution", lambda _: (
        access_control.RepoBindingResolution(
            (str(repo.resolve()), prior.canonical_origin), (str(repo.resolve()),), 1,
        )
    ))
    snapshot = NormalizedPullRequestSnapshot(
        repo=prior.canonical_repo, number=7, state="open", author=prior.principal,
        head_repo=prior.head_repo, head_remote="origin", head_ref=prior.head_ref,
        head_sha=prior.observed_head_sha, base_ref="main", base_sha=prior.observed_base_sha,
    )
    if invalid in {"repo", "number", "author", "closed"}:
        key, value = {
            "repo": ("repo", "other/repo"), "number": ("number", 8),
            "author": ("author", "someone-else"), "closed": ("state", "closed"),
        }[invalid]
        snapshot = replace(snapshot, **{key: value})
    if invalid == "login":
        monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", "")
    if invalid == "login_unset":
        monkeypatch.delenv("MIMIR_GITHUB_SELF_LOGIN", raising=False)
    if invalid == "unconfigured":
        monkeypatch.setenv("GITHUB_REPOS", "other/repo")
    if invalid == "tampered_bundle":
        bundle.write_bytes(bundle.read_bytes() + b"tampering")
    if invalid == "lease_still_present":
        record = repository._read_recovery_record(bundle, root)
        Path(record["lease"]["path"]).mkdir()
    if invalid in {"lease_path", "missing_pending", "manifest_number_type", "manifest_number_zero"}:
        record = repository._read_recovery_record(bundle, root)
        if invalid == "lease_path":
            record["lease"]["path"] = str(tmp_path / "outside")
        elif invalid == "missing_pending":
            record.pop("wake_pending")
        else:
            record["lease"]["pr_number"] = True if invalid == "manifest_number_type" else 0
        repository._write_recovery_record(bundle.with_suffix(".json"), record)
    monkeypatch.setattr("mimir_cultivate.policy._live_base_sha",
                        lambda *_: None if invalid == "base_unavailable" else live_base)
    api_calls = []
    def read_snapshot(*args):
        api_calls.append(args)
        if invalid == "lookup_failure":
            raise forge.ForgeError("provider unavailable")
        return snapshot
    monkeypatch.setattr(forge, "_client_for_repository", lambda _: SimpleNamespace(
        get_pull_request_snapshot=read_snapshot,
    ))
    events = []
    accepted = False

    async def enqueue(event):
        events.append(event)
        if accepted:
            # A consumer may update the manifest while enqueue is in flight.
            record = repository._read_recovery_record(bundle, root)
            repository._write_recovery_record(
                bundle.with_suffix(".json"), {**record, "consumed": True},
            )
        return accepted

    policy = load_plugins(enable="cultivate").policy
    sched = Scheduler(tmp_path / "scheduler.yaml", enqueue, home=tmp_path, policy=policy)
    # Exercise the actual registered reaper, even after a restart with no new
    # expirations. An enqueue refusal leaves the durable outbox pending.
    jobs.add_pr_checkout_lease_reaper_job(sched, root)
    fire = sched._scheduler.get_job("pr-checkout-lease-reaper").func
    await fire()
    if invalid:
        assert events == []
        if invalid in {"unconfigured", "manifest_number_type", "manifest_number_zero"}:
            assert api_calls == []  # Refuse before making a privileged forge read.
        assert repository.pending_pr_checkout_lease_wakes(root) or invalid in {
            "tampered_bundle", "lease_still_present", "lease_path", "missing_pending",
        }
        return
    assert len(events) == 1
    assert repository.pending_pr_checkout_lease_wakes(root)
    accepted = True
    await fire()
    assert len(events) == 2
    event = events[-1]
    assert event.repo_pr_action_scope.observed_head_sha == prior.observed_head_sha != head
    assert event.repo_pr_action_scope.observed_base_sha == live_base != prior.observed_base_sha
    auth = access_control.create_auth_context(event, enforce=True, policy=policy)
    scope = auth.repo_review_state.action_scope
    assert auth.scoped_pr_grants.get(scope.owner, scope, "repo.checkout") is not None
    assert not repository.pending_pr_checkout_lease_wakes(root)
    assert repository._read_recovery_record(bundle, root)["consumed"] is True
    await fire()
    assert len(events) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("already_present", [False, True])
async def test_operator_restored_lease_wake_resumes_same_checkout(tmp_path, monkeypatch, already_present):
    from mimir import access_control, event_logger
    from mimir.models import NormalizedPullRequestSnapshot
    from mimir.plugins.core import policy_scope
    from mimir_cultivate import forge, repository
    from tests.test_pr_checkout_lease import _git, _reclaimed_repair

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setattr(event_logger, "_logger", event_logger.EventLogger(
        tmp_path / "events.jsonl", session_id="restore-wake",
    ))
    repo, prior, root, retained, head = _reclaimed_repair(
        tmp_path, base_merge=True, reclaim=not already_present,
    )
    if already_present:
        checkout = retained
        bundle = repository._snapshot_refused_repair(checkout, runner=repository._default_runner)
    else:
        bundle = retained
        checkout = repository.create_pr_checkout_lease(prior, owner=prior.principal, lease_root=root)
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(root))
    monkeypatch.setenv("GITHUB_REPOS", prior.canonical_repo)
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", prior.principal)
    monkeypatch.setattr(access_control, "_github_repo_from_remote", lambda _: prior.canonical_repo)
    monkeypatch.setattr(access_control, "_canonical_repo_binding_resolution", lambda _: (
        access_control.RepoBindingResolution(
            (str(repo.resolve()), prior.canonical_origin), (str(repo.resolve()),), 1,
        )
    ))
    monkeypatch.setattr(forge, "pr_trust_verdict", lambda *_: True)
    snapshot = NormalizedPullRequestSnapshot(
        repo=prior.canonical_repo, number=prior.pr_number, state="open", author=prior.principal,
        head_repo=prior.head_repo, head_remote="origin", head_ref=prior.head_ref,
        head_sha=prior.observed_head_sha, base_ref="main", base_sha=prior.observed_base_sha,
    )
    monkeypatch.setattr(forge, "_client_for_repository", lambda _: SimpleNamespace(
        get_pull_request_snapshot=lambda *_: snapshot,
    ))

    # Drain the original reclaim wake first; restore must create a new one.
    repository.acknowledge_pr_checkout_lease_wake(bundle, root)
    assert repository.pending_pr_checkout_lease_wakes(root) == []
    restored = repository.restore_pr_lease_recovery(bundle.stem, root)
    assert restored["status"] == "restored" and restored["candidate_commits"] == (head,)
    assert restored["wake_pending"] is True
    assert repository._read_recovery_record(bundle, root)["wake_pending"] is True

    # The recovery turn receives a fresh scope from Git and the live PR, under
    # a base newer than the one that was previously merged into the repair.
    (repo / "base.txt").write_text("second live base advance\n")
    _git(repo, "commit", "-qam", "advance live base again")
    _git(repo, "push", "origin", "main")
    live_base = _git(repo, "rev-parse", "HEAD")
    monkeypatch.setattr("mimir_cultivate.policy._live_base_sha", lambda *_: live_base)
    events = []

    async def enqueue(event):
        events.append(event)
        return len(events) > 1

    policy = load_plugins(enable="cultivate").policy
    sched = Scheduler(tmp_path / "scheduler.yaml", enqueue, home=tmp_path, policy=policy)
    jobs.add_pr_checkout_lease_reaper_job(sched, root)
    fire = sched._scheduler.get_job("pr-checkout-lease-reaper").func
    with monkeypatch.context() as live_turn:
        live_turn.setattr(jobs, "active_pr_checkout_lease_paths", lambda: {checkout.path})
        await fire()
    assert events == []
    assert repository.pending_pr_checkout_lease_wakes(root)
    await fire()
    assert len(events) == 1
    assert repository.pending_pr_checkout_lease_wakes(root)
    await fire()
    assert len(events) == 2
    event = events[-1]
    auth = access_control.create_auth_context(event, enforce=True, policy=policy)
    scope = auth.repo_review_state.action_scope
    assert scope.scope_id != prior.scope_id
    assert scope.observed_head_sha == prior.observed_head_sha
    assert scope.observed_base_sha == live_base
    assert auth.scoped_pr_grants.get(scope.owner, scope, "repo.checkout") is not None
    runtime = SimpleNamespace(context=auth, pre_turn_checkout=True)
    with policy_scope(policy):
        result = repository.checkout_scoped_pr(scope.canonical_repo, scope.pr_number, runtime)
        assert result["status"] == "resumed"
        assert result["path"] == str(checkout.path) and result["candidate_commits"] == (head,)
        lease = auth.repo_review_state.checkout_lease
        with repository.hold_pr_checkout_lease(lease):
            assert repository.repo_status.func(scope.canonical_repo, scope.pr_number, runtime=runtime)["ok"]
    assert _git(checkout.path, "rev-parse", "HEAD") == head
    assert repository.pending_pr_checkout_lease_wakes(root) == []
    await fire()
    assert len(events) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("identity", ["own", "other_author", "unset_login", "blank_login"])
async def test_reclaimed_lease_wake_checks_self_identity_before_scope_issuance(
    tmp_path, monkeypatch, identity,
):
    from mimir import access_control, event_logger
    from mimir.models import NormalizedPullRequestSnapshot
    from mimir_cultivate import forge, repository
    from tests.test_pr_checkout_lease import _reclaimed_repair

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setattr(event_logger, "_logger", event_logger.EventLogger(
        tmp_path / "events.jsonl", session_id="lease-wake-identity",
    ))
    _, prior, root, bundle, _ = _reclaimed_repair(tmp_path)
    monkeypatch.setenv("GITHUB_REPOS", prior.canonical_repo)
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", prior.principal)
    if identity == "unset_login":
        monkeypatch.delenv("MIMIR_GITHUB_SELF_LOGIN", raising=False)
    elif identity == "blank_login":
        monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", "   ")
    snapshot = NormalizedPullRequestSnapshot(
        repo=prior.canonical_repo, number=prior.pr_number, state="open",
        author="someone-else" if identity == "other_author" else prior.principal,
        head_repo=prior.head_repo, head_remote="origin", head_ref=prior.head_ref,
        head_sha=prior.observed_head_sha, base_ref="main", base_sha=prior.observed_base_sha,
    )
    lookups, scope_calls, events, acknowledgements = [], [], [], []

    def read_snapshot(*args):
        lookups.append(args)
        return snapshot

    def issue_scope(*args, **kwargs):
        scope_calls.append((args, kwargs))
        return prior

    original_acknowledge = repository.acknowledge_pr_checkout_lease_wake

    def acknowledge(*args):
        acknowledgements.append(args)
        original_acknowledge(*args)

    async def enqueue(event):
        events.append(event)
        return True

    monkeypatch.setattr(forge, "_client_for_repository", lambda _: SimpleNamespace(
        get_pull_request_snapshot=read_snapshot,
    ))
    # The integration test above also exercises the issuer's own identity guard.
    # Make it permissive here so that guard cannot mask a missing scheduler check.
    monkeypatch.setattr(access_control, "create_server_discovered_heartbeat_scope", issue_scope)
    monkeypatch.setattr(repository, "acknowledge_pr_checkout_lease_wake", acknowledge)
    policy = load_plugins(enable="cultivate").policy
    sched = Scheduler(tmp_path / "scheduler.yaml", enqueue, home=tmp_path, policy=policy)
    jobs.add_pr_checkout_lease_reaper_job(sched, root)
    before = repository._read_recovery_record(bundle, root)
    assert before["wake_pending"] is True
    await sched._scheduler.get_job("pr-checkout-lease-reaper").func()

    assert lookups == [(prior.canonical_repo, prior.pr_number)]
    after = repository._read_recovery_record(bundle, root)
    if identity == "own":
        assert scope_calls == [((prior.canonical_repo, snapshot), {
            "event_type": "heartbeat_pr_maintenance",
        })]
        assert len(events) == 1
        assert events[0].repo_pr_action_scope == prior
        assert acknowledgements == [(bundle, root)]
        assert after == {**before, "wake_pending": False}
    else:
        assert scope_calls == []
        assert events == []
        assert acknowledgements == []
        assert after == before
        assert repository.pending_pr_checkout_lease_wakes(root)


@pytest.mark.asyncio
@pytest.mark.parametrize("cron", [None, "*/7 * * * *"])
async def test_non_worklink_home_has_no_reaper(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cron: str | None,
) -> None:
    if cron is None:
        monkeypatch.delenv("MIMIR_WORKLINK_REAPER_CRON", raising=False)
    else:
        monkeypatch.setenv("MIMIR_WORKLINK_REAPER_CRON", cron)
    sched = Scheduler(tmp_path / "scheduler.yaml", _enqueue)

    async def record(kind: str, **fields: object) -> None:
        pytest.fail(f"unexpected event: {kind} {fields}")

    await server.configure_worklink(sched, tmp_path, None, object(), record)
    assert sched._scheduler.get_job("worklink-reaper") is None
    assert "worklink-reaper" not in sched.registered_callables()


def test_selected_worklink_hooks_are_provider_hooks(tmp_path: Path) -> None:
    policy = load_plugins(enable="cultivate").policy
    assert policy.poller_hooks["worklink"][0] == "cultivate"
    manifest = tmp_path / "chainlink-orchestrator" / "pollers.json"
    hooks = resolve_poller_hooks(
        "worklink", manifest, policy=policy, plugin_owner="cultivate",
    )
    assert isinstance(hooks, PollerHooks)
    assert hooks.recovery_relevance is not None
    assert hooks.receipt_liveness is not None
    poller = SimpleNamespace(resolved_persist_dir=lambda: tmp_path / "state")
    assert callable(hooks.recovery_relevance(poller))
    _validate_poller_identity("worklink-ready-queue", manifest, plugin_owner="cultivate")

    with pytest.raises(ValueError, match="reserved"):
        _validate_poller_identity("worklink-ready-queue", manifest, plugin_owner="foreign")
    with pytest.raises(ValueError, match="foreign"):
        resolve_poller_hooks("worklink", manifest, policy=policy, plugin_owner="foreign")
    with pytest.raises(ValueError, match="foreign"):
        resolve_poller_hooks(
            "worklink", tmp_path / "other-skill" / "pollers.json",
            policy=policy, plugin_owner="cultivate",
        )


def test_core_only_policy_exposes_no_provider_poller_hook() -> None:
    assert "worklink" not in load_plugins(enable="").policy.poller_hooks
