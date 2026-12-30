"""Repository test continuations outlive turns but never resurrect authority."""
from __future__ import annotations

import asyncio
from dataclasses import replace
import errno
import json
from pathlib import Path
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from mimir import agent as agent_module, mid_turn_injection as mti
from mimir.agent import Agent, _shell_continuation_auth_context
from mimir.models import AgentEvent, AuthContext, InformationFlowLabels, SourceLabel
from mimir.repo_test_jobs import RepoTestJobRegistry
from tests.timing import HANG_GUARD_SECONDS


def _live_logs(home, *, owner=None, worker=None):
    import uuid
    from mimir.repo_test_jobs import LIVE_OUTPUT_ROOT

    worker = worker or str(uuid.uuid4())
    root = home / LIVE_OUTPUT_ROOT
    root.mkdir(parents=True, exist_ok=True)
    paths = tuple(
        root / f"repo-test-{owner + '-' if owner else ''}{worker}.{stream}.log"
        for stream in ("stdout", "stderr")
    )
    for path in paths:
        path.write_text("retained output")
    return worker, paths


def test_repo_test_output_sweep_removes_old_logs_only(tmp_path, monkeypatch):
    import os
    from mimir import repo_test_jobs

    now = 2_000_000_000
    monkeypatch.setattr(repo_test_jobs.time, "time", lambda: now)
    _, old = _live_logs(tmp_path)
    _, recent = _live_logs(tmp_path, owner="a" * 32)
    unrelated = old[0].parent / "other-transcript.log"
    malformed = old[0].parent / "repo-test-not-a-worker.stdout.log"
    for path in (*old, unrelated, malformed):
        if path in (unrelated, malformed):
            path.write_text("unrelated")
        os.utime(path, (now - 86401, now - 86401))
    for path in recent:
        os.utime(path, (now - 86399, now - 86399))
    # Registry startup sweeps orphaned logs even with no job records.
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    RepoTestJobRegistry(tmp_path / "jobs", AsyncMock())
    assert all(not path.exists() for path in old)
    assert all(path.exists() for path in (*recent, unrelated, malformed))
    monkeypatch.setattr(repo_test_jobs.time, "time", lambda: now + 2)
    repo_test_jobs.sweep_repo_test_outputs(tmp_path)
    assert all(not path.exists() for path in recent)


@pytest.mark.asyncio
async def test_repo_test_job_prune_removes_exact_worker_logs(tmp_path, monkeypatch):
    import os
    import time

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    registry = RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    worker, logs = _live_logs(tmp_path, owner="a" * 32)
    _, other = _live_logs(tmp_path, owner="a" * 32)

    async def run(job):
        registry.save(job, workers=[worker])
        return {"ok": False}

    queued = await enqueue(registry, run)
    job = registry.jobs[queued["job_id"]]
    await job.task
    record_path = registry.directory / f"{job.job_id}.json"
    old = time.time() - 8 * 86400
    os.utime(record_path, (old, old))
    registry.prune()
    assert job.job_id not in registry.jobs
    assert not record_path.exists()
    # Fresh logs are reclaimed by job pruning, not by the age sweep.
    assert all(not path.exists() for path in logs)
    assert all(path.exists() for path in other)


@pytest.mark.parametrize("component", ["state", "repo-test-logs"])
def test_repo_test_output_cleanup_refuses_linked_root(tmp_path, component):
    from mimir.repo_test_jobs import LIVE_OUTPUT_ROOT, sweep_repo_test_outputs
    import os

    outside = tmp_path / "outside"
    _, logs = _live_logs(outside)
    for path in logs:
        os.utime(path, (1, 1))
    home = tmp_path / "home"
    parts = LIVE_OUTPUT_ROOT.parts
    index = parts.index(component)
    parent = home.joinpath(*parts[:index])
    parent.mkdir(parents=True, exist_ok=True)
    (parent / component).symlink_to(outside.joinpath(*parts[:index + 1]), target_is_directory=True)
    sweep_repo_test_outputs(home)
    assert all(path.exists() for path in logs)


def test_repo_test_output_cleanup_selects_exact_owner_or_worker(tmp_path):
    from mimir.repo_test_jobs import remove_repo_test_outputs

    _, first = _live_logs(tmp_path, owner="a" * 32)
    worker, second = _live_logs(tmp_path, owner="b" * 32)
    _, legacy = _live_logs(tmp_path)
    remove_repo_test_outputs(tmp_path, owner="c" * 32)
    remove_repo_test_outputs(tmp_path)
    assert all(path.exists() for path in (*first, *second, *legacy))
    remove_repo_test_outputs(tmp_path, owner="a" * 32)
    assert all(not path.exists() for path in first)
    assert all(path.exists() for path in (*second, *legacy))
    remove_repo_test_outputs(tmp_path, workers=(worker,))
    assert all(not path.exists() for path in second)
    assert all(path.exists() for path in legacy)


@pytest.mark.parametrize("guard", ["owner", "missing_owner", "worker", "filename", "linked_root"])
def test_repo_test_output_cleanup_guard_mutations_are_killed(tmp_path, monkeypatch, guard):
    import inspect
    from mimir import repo_test_jobs

    function = (
        "remove_repo_test_outputs" if guard in {"owner", "missing_owner", "worker"}
        else "_remove_live_outputs"
    )
    before, after = {
        "owner": ('match["owner"] == owner', "True"),
        "missing_owner": ("owner is not None and ", ""),
        "worker": ('match["worker"] in workers', "True"),
        "filename": ("if match is not None:", "if True:"),
        "linked_root": (" | os.O_NOFOLLOW", ""),
    }[guard]
    source = inspect.getsource(getattr(repo_test_jobs, function))
    assert before in source
    namespace = dict(vars(repo_test_jobs))
    exec(source.replace(before, after), namespace)
    monkeypatch.setattr(repo_test_jobs, function, namespace[function])
    # Each permissive mutant must fail an ordinary behavioral assertion.
    with pytest.raises(AssertionError):
        if guard == "filename":
            test_repo_test_output_sweep_removes_old_logs_only(tmp_path, monkeypatch)
        elif guard == "linked_root":
            test_repo_test_output_cleanup_refuses_linked_root(tmp_path, "repo-test-logs")
        else:
            test_repo_test_output_cleanup_selects_exact_owner_or_worker(tmp_path)


def auth_context(channel_id="repo-test-channel"):
    return AuthContext(
        channel_id=channel_id, principal="alice", canonical_principal="alice",
        roles=("admin",), event_ingress=None, trigger="user_message", interactivity=None,
    )


@pytest.mark.parametrize("case", ["http", "scope", "missing_lease"])
def test_repo_test_remint_isolates_fail_closed_boundaries(case):
    """Other admission checks must not mask HTTP, scope or missing-lease guards."""
    from mimir import access_control as ac
    from mimir.repo_test_jobs import RepoTestCompletion

    scope = SimpleNamespace(
        owner="cultivate", scope_id="scope", canonical_repo="o/r", pr_number=9,
        observed_head_sha="a" * 40,
    )
    grants = ac.ScopedPRGrants(
        "alice", (), _issuer=ac._SCOPED_PR_ISSUER,
    )
    lease = SimpleNamespace(path="checkout", recovery_id="identity")
    state = SimpleNamespace(
        action_scope=scope, git_expected_head="a" * 40, checkout_lease=lease,
    )
    auth = replace(
        auth_context(), scoped_pr_grants=grants,
        ifc_labels=InformationFlowLabels(),
        repo_pr_scope_registry=SimpleNamespace(resolve=lambda *_: state),
    )
    binding = ac.RepoTestGrantBinding(
        scope, frozenset(), ("checkout", "identity"), "a" * 40, "a" * 40, "turn-1", grants,
    )
    event = AgentEvent(
        trigger="repo_test_complete", channel_id=auth.channel_id, content="{}",
        continuation_auth_context=auth,
        extra={"_repo_test_completion": RepoTestCompletion(
            binding, "o/r", 9, "a" * 40, "completed", True,
        )},
    )
    assert not auth.ifc_labels.has_untrusted_active_ingest
    # Positive control: a single changed boundary is the only refusal below.
    assert ac.remint_repo_test_grants(event, auth) is not None
    if case == "http":
        auth = replace(auth, event_ingress="http")
        event.continuation_auth_context = auth
    elif case == "scope":
        state.action_scope = SimpleNamespace(**vars(scope))
    else:
        state.checkout_lease = None
    assert ac.remint_repo_test_grants(event, auth) is None


async def enqueue(registry, run, **overrides):
    values = dict(
        repository="o/r", pull_request=9, head_sha="a" * 40, suite="unit",
        selectors=(), channel_id="repo-test-channel", starting_turn_id="turn-1",
        auth=auth_context(),
        labels=InformationFlowLabels().with_source(SourceLabel(
            principal="alice", domain="repository", resource_id="o/r#pull/9",
            bridge_instance="forge", sensitivity="internal", integrity="untrusted",
        )),
        run=run,
    )
    values.update(overrides)
    return await registry.enqueue(**values)


@pytest.mark.asyncio
@pytest.mark.parametrize("case", [
    "queued", "delivered", "resumed", "identity", "scope", "turn", "missing", "untyped", "restart",
])
async def test_pending_checkout_requires_exact_in_process_binding(tmp_path, case):
    from mimir.access_control import RepoTestGrantBinding

    lease = SimpleNamespace(
        path=tmp_path / "checkout", recovery_id="recovery", scope_id="scope", last_turn_id="turn-1",
    )
    binding = RepoTestGrantBinding(
        SimpleNamespace(scope_id="scope"), frozenset(), (str(lease.path), "recovery"),
        "a" * 40, "a" * 40, "turn-1", None,
    )
    if case == "identity":
        binding = replace(binding, lease_identity=(str(lease.path), "other"))
    elif case == "scope":
        binding = replace(binding, scope=SimpleNamespace(scope_id="other"))
    elif case == "turn":
        binding = replace(binding, starting_turn_id="other")
    elif case == "missing":
        binding = None
    elif case == "untyped":
        binding = SimpleNamespace(**vars(binding))
    registry = RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    queued = await enqueue(registry, AsyncMock(return_value={"ok": True}), grant_binding=binding)
    job = registry.jobs[queued["job_id"]]
    try:
        if case != "queued":
            await job.task
        if case == "resumed":
            lease.last_turn_id = "completion-turn"
        if case == "restart":
            registry = RepoTestJobRegistry(registry.directory, AsyncMock())
        assert registry.has_pending_checkout(lease) is (case in {"queued", "delivered"})
    finally:
        await job.task


@pytest.mark.asyncio
@pytest.mark.parametrize("recovered", [False, True])
async def test_repo_test_completion_content_names_pr_without_snapshot_path(tmp_path, recovered):
    delivered = AsyncMock(return_value=False)
    registry = RepoTestJobRegistry(tmp_path / "jobs", delivered)

    async def run(job):
        registry.save(job, snapshot={"path": "/private/snapshot", "head_sha": "a" * 40})
        return {"ok": True, "evidence": True}

    queued = await enqueue(registry, run)
    await registry.jobs[queued["job_id"]].task
    if recovered:
        registry = RepoTestJobRegistry(registry.directory, delivered)
        await registry.recover(AsyncMock())
    event = delivered.call_args.args[0]
    content = json.loads(event.content)
    assert content["repository"] == "o/r"
    assert content["pull_request"] == 9
    assert content["snapshot"] == {"head_sha": "a" * 40}
    assert "/private/snapshot" not in event.content
    if recovered:
        assert event.continuation_auth_context is None
        assert event.extra["_repo_test_completion"].binding is None
        assert not event.extra["_repo_test_completion"].evidence


@pytest.mark.asyncio
@pytest.mark.parametrize("detail, expected", [
    (None, "other:RuntimeError"),
    ("checkout_missing", "checkout_missing"),
    ("head_moved", "head_moved"),
    ("tree_changed_during_copy", "tree_changed_during_copy"),
    ("lease_expired", "lease_expired"),
    ("other:PermissionError", "other:PermissionError"),
    ("/private/checkout", "other:RuntimeError"),
    ("other:" + "A" * 65, "other:RuntimeError"),
])
async def test_repo_test_failure_detail_is_bounded_and_path_free(tmp_path, detail, expected):
    delivered = AsyncMock(return_value=True)
    registry = RepoTestJobRegistry(tmp_path / "jobs", delivered)

    async def run(job):
        error = RuntimeError("/private/checkout: raw repository output")
        error.detail = detail
        raise error

    queued = await enqueue(registry, run)
    job = registry.jobs[queued["job_id"]]
    await job.task
    assert job.record["status"] == "failed"
    assert job.record["result"]["detail"] == expected
    persisted = (registry.directory / f"{job.job_id}.json").read_text()
    assert json.loads(persisted)["result"]["detail"] == expected
    assert "/private" not in persisted
    assert "raw repository output" not in delivered.call_args.args[0].content
    assert json.loads(delivered.call_args.args[0].content)["result"]["detail"] == expected


@pytest.mark.asyncio
async def test_repo_test_job_deduplication_and_durable_private_result(tmp_path):
    delivered = AsyncMock(return_value=True)
    registry = RepoTestJobRegistry(tmp_path / "jobs", delivered)
    started, release = asyncio.Event(), asyncio.Event()
    calls = []

    async def run(job):
        calls.append(job.job_id)
        started.set()
        await release.wait()
        return {"ok": True, "legs": [{"returncode": 0, "pytest_summary": "1 passed"}]}

    queued = await enqueue(registry, run)
    assert queued == dict(status="queued", job_id=queued["job_id"], suite="unit", head_sha="a" * 40)
    await started.wait()
    assert await enqueue(registry, run) == queued
    assert len(registry.jobs) == 1
    release.set()
    job = registry.jobs[queued["job_id"]]
    await job.task
    [event] = [call.args[0] for call in delivered.await_args_list]
    assert event.trigger == "repo_test_complete"
    assert event.channel_id == "repo-test-channel"
    assert event.continuation_auth_context is job.auth
    assert event.ifc_labels == job.labels
    assert json.loads(event.content)["result"]["legs"][0]["returncode"] == 0
    assert calls == [queued["job_id"]]
    assert registry.directory.stat().st_mode & 0o777 == 0o700
    path = registry.directory / f"{job.job_id}.json"
    assert path.stat().st_mode & 0o777 == 0o600
    assert "auth" not in json.loads(path.read_text())


@pytest.mark.asyncio
async def test_repo_test_single_phase_receipt_is_durable_before_launch_or_deduplication(tmp_path, monkeypatch):
    import threading

    from mimir.tools.refusals import ToolPolicyRefusal
    from tests.timing import HANG_GUARD_SECONDS

    registry = RepoTestJobRegistry(tmp_path, AsyncMock(return_value=True))
    writing = asyncio.Event()
    release = threading.Event()
    loop = asyncio.get_running_loop()
    loop_thread = threading.get_ident()
    write = registry._write_record

    def blocked_write(record):
        if record["status"] == "queued":
            assert threading.get_ident() != loop_thread
            loop.call_soon_threadsafe(writing.set)
            assert release.wait(HANG_GUARD_SECONDS)
        write(record)

    async def execute(job):
        assert json.loads((tmp_path / f"{job.job_id}.json").read_text())["status"] == "queued"
        return {"ok": True}

    run = AsyncMock(side_effect=execute)
    monkeypatch.setattr(registry, "_write_record", blocked_write)
    call = asyncio.create_task(enqueue(registry, run))
    try:
        await asyncio.wait_for(writing.wait(), HANG_GUARD_SECONDS)
        assert not call.done()
        run.assert_not_awaited()
        with pytest.raises(ToolPolicyRefusal, match="has not published its queue receipt"):
            await enqueue(registry, run)
    finally:
        release.set()
        queued = await call
        await registry.jobs[queued["job_id"]].task
    run.assert_awaited_once()
    assert registry.jobs[queued["job_id"]].record["status"] == "completed"


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["success", "test_failure", "exception", "cancel"])
async def test_repo_test_reserves_bound_scope_until_takeover(tmp_path, outcome):
    registry = RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=False))
    started, release = asyncio.Event(), asyncio.Event()
    binding = SimpleNamespace(lease_identity=("checkout", "identity"))

    async def run(job):
        started.set()
        await release.wait()
        if outcome == "exception":
            raise RuntimeError("execution refused")
        return {"ok": outcome == "success"}

    queued = await enqueue(registry, run, grant_binding=binding)
    job = registry.jobs[queued["job_id"]]
    await started.wait()
    assert registry.pending_for_scope("O/R", 9) is job
    assert registry.pending_for_scope("o/r", 10) is None
    assert registry.pending_for_scope("other/repo", 9) is None
    if outcome == "cancel":
        await registry.cancel(job.job_id)
    else:
        release.set()
        await job.task
    assert not job.record["delivered"]
    assert registry.pending_for_scope("o/r", 9) is job
    assert registry.on_complete.call_args.args[0].extra["_repo_test_completion"].binding is binding

    recovered = RepoTestJobRegistry(registry.directory, AsyncMock(return_value=True))
    assert recovered.pending_for_scope("o/r", 9) is None
    await recovered.recover(AsyncMock())
    assert recovered.on_complete.call_args.args[0].extra["_repo_test_completion"].binding is None

    registry.on_complete = AsyncMock(return_value=True)
    await registry.deliver(job)
    assert job.record["delivered"] and job.grant_binding is binding
    assert registry.pending_for_scope("o/r", 9) is job
    registry.release_binding(SimpleNamespace(**vars(binding)))
    assert registry.pending_for_scope("o/r", 9) is job
    registry.release_binding(binding)
    assert job.grant_binding is None
    assert registry.pending_for_scope("o/r", 9) is None


@pytest.mark.asyncio
async def test_repo_test_prune_preserves_delivered_reservation(tmp_path, monkeypatch):
    from mimir import repo_test_jobs

    monkeypatch.setattr(repo_test_jobs, "_MAX_DELIVERED_RECORDS", 0)
    registry = RepoTestJobRegistry(tmp_path, AsyncMock(return_value=True))
    binding = SimpleNamespace(lease_identity=("checkout", "identity"))
    queued = await enqueue(registry, AsyncMock(return_value={"ok": True}), grant_binding=binding)
    job = registry.jobs[queued["job_id"]]
    await job.task
    registry.prune()
    assert job.record["delivered"]
    assert registry.pending_for_scope("o/r", 9) is job
    assert (tmp_path / f"{job.job_id}.json").exists()
    registry.release_completion(job.job_id)
    registry.prune()
    assert job.job_id not in registry.jobs


@pytest.mark.asyncio
async def test_repo_test_shutdown_and_reclamation_release_only_bound_identity(tmp_path):
    registry = RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=False))
    started = asyncio.Event()

    async def run(job):
        started.set()
        await asyncio.Event().wait()

    binding = SimpleNamespace(lease_identity=("checkout", "identity"))
    queued = await enqueue(registry, run, grant_binding=binding)
    job = registry.jobs[queued["job_id"]]
    await started.wait()
    registry.release_lease(("checkout", "other-identity"))
    assert registry.pending_for_scope("o/r", 9) is job
    registry.release_lease(binding.lease_identity)
    assert registry.pending_for_scope("o/r", 9) is None
    assert job.grant_binding is None
    job.grant_binding = binding
    await registry.close()
    assert job.record["status"] == "interrupted"
    assert registry.pending_for_scope("o/r", 9) is None
    assert job.grant_binding is None


@pytest.mark.asyncio
async def test_repo_test_without_grant_binding_does_not_reserve_scope(tmp_path):
    registry = RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=False))
    queued = await enqueue(registry, AsyncMock(return_value={"ok": True}))
    assert registry.pending_for_scope("o/r", 9) is None
    await registry.jobs[queued["job_id"]].task
    assert registry.pending_for_scope("o/r", 9) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", ["{partial", "[]", '{"job_id":"rt_broken"}', "invalid_types", "invalid_utf8"])
async def test_repo_test_registry_quarantines_corruption_and_recovers_healthy(tmp_path, monkeypatch, bad):
    from mimir import repo_test_jobs
    warnings = []
    monkeypatch.setattr(repo_test_jobs, "log_durable_event_sync",
                        lambda kind, **fields: warnings.append((kind, fields)))
    registry = RepoTestJobRegistry(tmp_path, AsyncMock())
    queued = await enqueue(registry, AsyncMock())
    job = registry.jobs[queued["job_id"]]
    job.task.cancel()
    await asyncio.gather(job.task, return_exceptions=True)
    path = tmp_path / "rt_broken.json"
    if bad == "invalid_types":
        path.write_text(json.dumps({**job.record, "job_id": "rt_broken", "status": []}))
    elif bad == "invalid_utf8":
        path.write_bytes(b"\xff")
    else:
        path.write_text(bad)
    recovered = RepoTestJobRegistry(tmp_path, AsyncMock(return_value=True))
    assert set(recovered.jobs) == {job.job_id}
    assert not path.exists()
    [quarantined] = (tmp_path / "quarantine").iterdir()
    assert quarantined.stat().st_mode & 0o777 == 0o600
    assert quarantined.parent.stat().st_mode & 0o777 == 0o700
    assert warnings[0][0] == "repo_test_record_quarantined"
    assert bad not in str(warnings)
    await recovered.recover(AsyncMock())
    recovered.on_complete.assert_awaited_once()
    assert recovered.on_complete.call_args.args[0].continuation_auth_context is None
    # Quarantine is not re-discovered or repeatedly warned about on next boot.
    RepoTestJobRegistry(tmp_path, AsyncMock())
    assert len(warnings) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [2, 4])
async def test_repo_test_registry_retention_preserves_pending_records(tmp_path, monkeypatch, limit):
    import os
    from mimir import repo_test_jobs
    monkeypatch.setattr(repo_test_jobs.time, "time", lambda: 2_000_000_000)
    monkeypatch.setattr(repo_test_jobs, "_MAX_DELIVERED_RECORDS", limit)
    registry = RepoTestJobRegistry(tmp_path, AsyncMock(return_value=False))
    jobs = []
    for index in range(7):
        queued = await enqueue(registry, AsyncMock(return_value={"ok": True}), head_sha=str(index) * 40)
        job = registry.jobs[queued["job_id"]]
        await job.task
        jobs.append(job)
    for index, job in enumerate(jobs):
        # Three recent delivered, one expired delivered, one recent and one
        # expired undelivered, and one old queued job all share the directory.
        registry.save(job, delivered=index < 4, status="queued" if index == 6 else "completed")
        modified = 2_000_000_000 - (8 * 86400 if index >= 3 else index)
        os.utime(tmp_path / f"{job.job_id}.json", (modified, modified))
    recovered = RepoTestJobRegistry(tmp_path, AsyncMock())
    # The larger cap isolates age expiry: without the age guard, index 3
    # would survive. The smaller cap independently isolates count retention.
    survivors = (0, 1, 4, 5, 6) if limit == 2 else (0, 1, 2, 4, 5, 6)
    expected = {jobs[index].job_id for index in survivors}
    assert set(recovered.jobs) == expected
    assert {path.stem for path in tmp_path.glob("rt_*.json")} == expected
    # Enforce retention during a long-lived runtime too, not only at startup.
    monkeypatch.setattr(repo_test_jobs, "_MAX_DELIVERED_RECORDS", 1)
    await recovered.deliver(recovered.jobs[jobs[4].job_id])
    # AsyncMock's default is accepted, so newly delivered history is bounded.
    assert sum(job.record["delivered"] for job in recovered.jobs.values()) == 1
    assert jobs[5].job_id in recovered.jobs and jobs[6].job_id in recovered.jobs


@pytest.mark.asyncio
async def test_repo_test_turn_cancel_does_not_cancel_job_but_operator_does(tmp_path):
    complete = AsyncMock(return_value=True)
    registry = RepoTestJobRegistry(tmp_path, complete)
    started, reaped, cancel_turn = asyncio.Event(), asyncio.Event(), asyncio.Event()
    result = {}

    async def run(job):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            reaped.set()

    async def turn():
        result.update(await enqueue(registry, run))
        await cancel_turn.wait()

    task = asyncio.create_task(turn())
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    job = registry.jobs[result["job_id"]]
    assert not job.task.done()
    assert not reaped.is_set()
    await registry.cancel(job.job_id)
    assert reaped.is_set()
    assert job.record["status"] == "cancelled"
    assert "No result exists" in complete.call_args.args[0].content


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["cancel", "close"])
async def test_repo_test_prestart_cleanup_failure_is_recorded_without_paths(tmp_path, operation):
    registry = RepoTestJobRegistry(tmp_path, AsyncMock(return_value=True))
    cleanup = AsyncMock(side_effect=RuntimeError("/private/snapshot: cleanup failed"))
    run = AsyncMock()
    queued = await enqueue(registry, run, cleanup=cleanup)
    job = registry.jobs[queued["job_id"]]
    if operation == "cancel":
        await registry.cancel(job.job_id)
    else:
        await registry.close()
    run.assert_not_called()
    cleanup.assert_awaited_once()
    assert job.record["status"] == "failed"
    assert job.record["result"]["detail"] == "other:RuntimeError"
    assert "/private" not in (tmp_path / f"{job.job_id}.json").read_text()


@pytest.mark.asyncio
async def test_repo_test_cancel_before_worker_start(tmp_path):
    complete = AsyncMock(return_value=True)
    registry = RepoTestJobRegistry(tmp_path, complete)
    run = AsyncMock()
    queued = await enqueue(registry, run)
    await registry.cancel(queued["job_id"])
    run.assert_not_called()
    assert registry.jobs[queued["job_id"]].record["status"] == "cancelled"
    assert complete.await_count == 1


@pytest.mark.asyncio
async def test_repo_test_receipt_disk_failure_keeps_job_unpublished(tmp_path, monkeypatch):
    complete, run, cleanup = AsyncMock(), AsyncMock(), AsyncMock()
    wake = Mock()
    registry = RepoTestJobRegistry(tmp_path, complete, wake_deferred_reviews=wake)
    publication = asyncio.get_running_loop().create_future()
    queued = await enqueue(registry, run, cleanup=cleanup, grant_binding=object(), publication_complete=publication)
    job = registry.jobs[queued["job_id"]]
    job.deferred_reviews = True
    record_path = tmp_path / f"{job.job_id}.json"
    replace_path = Path.replace

    def disk_full(path, target):
        if target == record_path:
            raise OSError(errno.ENOSPC, "No space left on device")
        return replace_path(path, target)

    try:
        with monkeypatch.context() as disk_error:
            disk_error.setattr(Path, "replace", disk_full)
            with pytest.raises(OSError) as failure:
                await registry.publish_receipt(job.job_id, publication)
        assert failure.value.errno == errno.ENOSPC
        assert not publication.done()
        assert job.record["publication_pending"] is True
        assert json.loads(record_path.read_text())["publication_pending"] is True
    finally:
        # This is the originating tool's handoff when it cannot return a receipt.
        if not publication.done():
            publication.set_result(False)
        await asyncio.wait_for(job.task, timeout=5)
    assert job.record["status"] == "cancelled"
    assert job.publication is None and job.grant_binding is None
    run.assert_not_awaited()
    cleanup.assert_awaited_once()
    complete.assert_not_awaited()
    wake.assert_called_once_with()


@pytest.mark.asyncio
async def test_repo_test_retires_unpublished_job_without_waking_reviews(tmp_path):
    complete, run = AsyncMock(), AsyncMock()
    wake = Mock()
    registry = RepoTestJobRegistry(tmp_path, complete, wake_deferred_reviews=wake)
    publication = asyncio.get_running_loop().create_future()
    queued = await enqueue(registry, run, grant_binding=object(), publication_complete=publication)
    job = registry.jobs[queued["job_id"]]
    assert registry.pending_for_scope("o/r", 9, include_completions=True) is job

    publication.set_result(False)
    await asyncio.wait_for(job.task, timeout=5)

    assert job.record["status"] == "cancelled"
    assert job.publication is None
    assert registry.pending_for_scope("o/r", 9, include_completions=True) is None
    run.assert_not_awaited()
    complete.assert_not_awaited()
    wake.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(("operation", "status"), [("cancel", "cancelled"), ("close", "interrupted")])
async def test_repo_test_stops_before_first_step_with_open_receipt(tmp_path, operation, status):
    from mimir.tools.refusals import ToolPolicyRefusal

    complete, run, cleanup = AsyncMock(), AsyncMock(), AsyncMock()
    wake = Mock()
    registry = RepoTestJobRegistry(tmp_path, complete, wake_deferred_reviews=wake)
    publication = asyncio.get_running_loop().create_future()
    queued = await enqueue(registry, run, cleanup=cleanup, grant_binding=object(), publication_complete=publication)
    job = registry.jobs[queued["job_id"]]
    job.deferred_reviews = True
    # No yield since enqueue: even the worker's publication wait hasn't started.
    assert not publication.done()
    if operation == "cancel":
        await registry.cancel(job.job_id)
    else:
        await registry.close()

    assert publication.cancelled()
    assert job.publication is None
    assert registry.pending_for_scope("o/r", 9, include_completions=True) is None
    with pytest.raises(ToolPolicyRefusal, match="cancelled before its queue receipt"):
        await registry.publish_receipt(job.job_id, publication)
    record = json.loads((tmp_path / f"{job.job_id}.json").read_text())
    assert record["status"] == status and record["publication_pending"] is True and not record["delivered"]
    run.assert_not_awaited()
    cleanup.assert_awaited_once()
    complete.assert_not_awaited()
    wake.assert_called_once_with()


@pytest.mark.asyncio
async def test_repo_test_boot_interruption_retires_workers_and_has_no_authority(tmp_path):
    registry = RepoTestJobRegistry(tmp_path, AsyncMock())
    queued = await enqueue(registry, AsyncMock())
    job = registry.jobs[queued["job_id"]]
    # Model abrupt process death without cancelling the durable record.
    job.task.cancel()
    await asyncio.gather(job.task, return_exceptions=True)
    registry.save(job, workers=["worker-identity"])
    recovered = RepoTestJobRegistry(tmp_path, AsyncMock(return_value=True))
    cleanup = AsyncMock()
    await recovered.recover(cleanup)
    cleanup.assert_awaited_once()
    assert cleanup.call_args.args[0]["workers"] == ["worker-identity"]
    event = recovered.on_complete.call_args.args[0]
    assert event.trigger == "repo_test_complete"
    assert event.continuation_auth_context is None
    assert event.ifc_labels.labels >= {"unknown", "internal"}
    assert json.loads(event.content)["status"] == "interrupted"
    assert "No result exists" in event.content
    await recovered.recover(cleanup)
    assert recovered.on_complete.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(("stored", "expected"), [("high", "high"), (None, None), ("absent", "normal")])
async def test_repo_test_recovered_job_keeps_the_priority_of_its_starter(tmp_path, stored, expected):
    registry = RepoTestJobRegistry(tmp_path, AsyncMock())
    queued = await enqueue(registry, AsyncMock(), autonomous_priority=None if stored == "absent" else stored)
    job = registry.jobs[queued["job_id"]]
    job.task.cancel()
    await asyncio.gather(job.task, return_exceptions=True)
    if stored == "absent":  # The record of a version that gated every turn as normal.
        del job.record["autonomous_priority"]
        registry.save(job)
    recovered = RepoTestJobRegistry(tmp_path, AsyncMock(return_value=True))
    await recovered.recover(AsyncMock())
    assert recovered.on_complete.call_args.args[0].autonomous_priority == expected


@pytest.mark.asyncio
async def test_repo_test_runtime_shutdown_reaps_before_boot_interruption(tmp_path):
    registry = RepoTestJobRegistry(tmp_path, AsyncMock(return_value=True))
    started, reaped = asyncio.Event(), asyncio.Event()

    async def run(job):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            reaped.set()

    queued = await enqueue(registry, run)
    await started.wait()
    await registry.close()
    assert reaped.is_set()
    assert registry.jobs[queued["job_id"]].record["status"] == "interrupted"
    registry.on_complete.assert_not_called()
    recovered = RepoTestJobRegistry(tmp_path, AsyncMock(return_value=True))
    await recovered.recover(AsyncMock())
    assert "No result exists" in recovered.on_complete.call_args.args[0].content


@pytest.mark.asyncio
@pytest.mark.parametrize("inflight", [False, True])
async def test_repo_test_completion_routes_or_folds_with_scope_and_labels(monkeypatch, inflight):
    auth = auth_context()
    labels = InformationFlowLabels(labels=frozenset({"internal"}))
    event = AgentEvent(
        trigger="repo_test_complete", channel_id=auth.channel_id, content='{"ok":true}',
        extra={"job_id": "rt_one", "starting_turn_id": "turn-1", "status": "completed"},
        continuation_auth_context=auth, ifc_labels=labels,
    )
    owner = SimpleNamespace(
        _shell_jobs=SimpleNamespace(get=lambda _: None),
        _dispatcher=SimpleNamespace(enqueue=AsyncMock(return_value=True)),
        _shell_completion_batch_seconds=0,
    )
    monkeypatch.setattr(agent_module, "log_event", AsyncMock())
    if inflight:
        mti.register_inflight(auth.channel_id, turn_id="turn-1")
    try:
        await Agent._on_repo_test_complete(owner, event)
        if inflight:
            [folded] = mti.deactivate(auth.channel_id)[0]
            assert folded is event
            owner._dispatcher.enqueue.assert_not_called()
        else:
            queued = owner._dispatcher.enqueue.call_args.args[0]
            assert queued.trigger == "repo_test_complete"
            assert queued.continuation_auth_context is auth
            assert queued.ifc_labels == labels
            assert event.content in queued.content
        assert _shell_continuation_auth_context(event) is auth
        assert _shell_continuation_auth_context(replace(event, channel_id="other")) is None
    finally:
        mti.deactivate(auth.channel_id)


@pytest.mark.parametrize("case", ["trusted", "tainted_start", "no_continuation", "shell", "http"])
def test_repo_test_completion_inherits_queueing_turn_integrity(case):
    """A completion turn is as trusted as the turn that queued its tests.

    Without this, the completion's channel source was always untrusted active
    ingest, so the repo_test_complete turn could never check out, comment or
    push, however clean the queueing turn and the attested lease were.
    """
    from mimir.access_control import HTTP_EVENT_INGRESS_EXTRA_KEY
    from mimir.agent import _initialize_ifc_labels

    auth = auth_context()
    labels = InformationFlowLabels().with_source(SourceLabel(
        principal="alice", domain="repository", resource_id="o/r#pull/9@" + "a" * 40,
        bridge_instance="forge", sensitivity="internal", integrity="trusted",
        integrity_effect="active_ingest",
    ))
    if case == "tainted_start":
        labels = labels.with_source(SourceLabel(
            principal="outside", domain="web", resource_id="untrusted-instruction",
            bridge_instance="web", sensitivity="public", integrity="untrusted",
            integrity_effect="active_ingest",
        ))
    extra = {"job_id": "rt_one", "starting_turn_id": "turn-1", "status": "completed"}
    if case == "http":
        extra[HTTP_EVENT_INGRESS_EXTRA_KEY] = {"route": "/events"}
    event = AgentEvent(
        trigger="shell_job_complete" if case == "shell" else "repo_test_complete",
        channel_id=auth.channel_id, source="system", content='{"ok": true}', extra=extra,
        continuation_auth_context=None if case == "no_continuation" else auth,
        ifc_labels=labels,
    )
    result = _initialize_ifc_labels(event)
    tainted = any(source.has_untrusted_active_ingest for source in result.sources)
    assert tainted is (case != "trusted"), [
        (s.domain, s.resource_id, s.integrity, s.integrity_effect) for s in result.sources
    ]
    # The completion's own ingress source, separate from the inherited labels:
    # it is vouched for only when nothing the queueing turn carried was tainted.
    [ingress] = [source for source in result.sources if source not in labels.sources]
    assert ingress.integrity == ("trusted" if case == "trusted" else "untrusted")


@pytest.mark.asyncio
@pytest.mark.parametrize("ending", ["cancel_twice", "close"])
@pytest.mark.parametrize("stage", ["enqueue", "publication"])
async def test_repo_test_receipt_io_is_serial_when_call_ends(tmp_path, monkeypatch, stage, ending):
    registry = RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    publication = asyncio.get_running_loop().create_future()
    entered, resume = threading.Event(), threading.Event()
    guard, active, peak, writes = threading.Lock(), 0, 0, 0

    def slow(operation, write):
        def run(*args):
            nonlocal active, peak, writes
            with guard:
                active, writes = active + 1, writes + write
                peak = max(peak, active)
                hold = write and writes == (1 if stage == "enqueue" else 2)
            try:
                if hold:
                    entered.set()
                    assert resume.wait(HANG_GUARD_SECONDS)
                operation(*args)
            finally:
                with guard:
                    active -= 1
        return run

    monkeypatch.setattr(registry, "_write_record", slow(registry._write_record, 1))
    monkeypatch.setattr(registry, "_remove_receipt", slow(registry._remove_receipt, 0))
    run, cleanup = AsyncMock(return_value={"ok": True}), AsyncMock()

    async def call():
        queued = None
        try:
            queued = await enqueue(registry, run, cleanup=cleanup, grant_binding=object(),
                                   publication_complete=publication)
            await registry.publish_receipt(queued["job_id"], publication)
        finally:
            if not publication.done():
                await registry.abandon_receipt(queued["job_id"] if queued else None, publication)

    task = asyncio.create_task(call())
    assert await asyncio.to_thread(entered.wait, HANG_GUARD_SECONDS)
    closing = asyncio.create_task(registry.close()) if ending == "close" else None
    # The write is still held: an unserialised rollback or save overlaps it here.
    for _ in range(3):
        if closing is None:
            task.cancel()
        await asyncio.sleep(0.03)
    resume.set()
    if closing is not None:
        await closing
    [error] = await asyncio.gather(task, return_exceptions=True)
    assert isinstance(error, asyncio.CancelledError if ending == "cancel_twice" else Exception)
    assert peak == 1 and active == 0
    run.assert_not_awaited()
    assert registry.pending_for_scope("o/r", 9, include_completions=True) is None
    if stage == "enqueue":
        assert not registry.jobs and not list(registry.directory.iterdir())
    else:
        [job] = registry.jobs.values()
        assert job.task.done()
        cleanup.assert_awaited_once()
        assert json.loads((registry.directory / f"{job.job_id}.json").read_text())["publication_pending"] is True


@pytest.mark.asyncio
async def test_repo_test_abandon_reports_cancellation_during_cleanup(tmp_path):
    registry = RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    publication = asyncio.get_running_loop().create_future()
    cleaning, release = asyncio.Event(), asyncio.Event()

    async def cleanup():
        cleaning.set()
        await release.wait()

    queued = await enqueue(registry, AsyncMock(), cleanup=cleanup, grant_binding=object(),
                           publication_complete=publication)
    task = asyncio.create_task(registry.abandon_receipt(queued["job_id"], publication))
    await cleaning.wait()
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert registry.jobs[queued["job_id"]].task.done()


@pytest.mark.asyncio
async def test_repo_test_failed_publication_restores_the_unpublished_receipt(tmp_path, monkeypatch):
    registry = RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    publication = asyncio.get_running_loop().create_future()
    run = AsyncMock()
    queued = await enqueue(registry, run, publication_complete=publication)
    receipt = registry.directory / f"{queued['job_id']}.json"
    sync, written = registry._sync_receipt_directory, []

    def fail_once():
        written.append(json.loads(receipt.read_text())["publication_pending"])
        if len(written) == 1:
            raise OSError("directory sync failed")
        sync()

    monkeypatch.setattr(registry, "_sync_receipt_directory", fail_once)
    with pytest.raises(OSError, match="directory sync failed"):
        await registry.publish_receipt(queued["job_id"], publication)
    # The process may die here: the file must already say it was never published.
    assert written == [False, True]
    assert not publication.done()
    await registry.abandon_receipt(queued["job_id"], publication)
    run.assert_not_awaited()
