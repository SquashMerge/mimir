"""Live remediation execution reuses the credential-free Worklink boundary."""
from __future__ import annotations

import asyncio
import ctypes
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
import fcntl
import json
import hashlib
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

from langchain_core.tools import ToolException
import pytest
import yaml

from mimir import access_control
from mimir._context import get_current_turn, reset_current_turn, set_current_turn
from mimir.plugins.core import policy_scope
from mimir.plugins.manager import load_plugins
from mimir.tools.refusals import ToolPolicyRefusal
from mimir_cultivate import contained_checkout, contained_execution, repository
from mimir_cultivate import policy as repository_policy
from mimir_cultivate.policy import RepoPRAction, RepoReviewState
from mimir_cultivate.worklink import checkout as worker_checkout
from mimir_cultivate.worklink import format_worker, jobs, pr_ownership, worker_client, worker_exec
from tests.lease_attestation_helper import assert_lease_attested
from tests.test_budget_gate_and_alias import _ifc_turn
from tests.test_repo_tools import _git, _history_runtime, _repo_scope_and_state
from tests.timing import HANG_GUARD_SECONDS


@pytest.fixture
def real_landlock():
    if sys.platform != "linux":
        pytest.skip("project sandbox regression requires Linux Landlock")
    abi = ctypes.CDLL(None, use_errno=True).syscall(444, 0, 0, 1)
    if abi < 3:
        pytest.skip(f"project sandbox regression requires Landlock ABI 3+ (reported {abi})")


@pytest.fixture(autouse=True)
def isolate_inherited_admission(monkeypatch):
    # Each admission test owns its lease signals, including when mutation runs
    # themselves execute inside a Worklink heavy job.
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_HELD", raising=False)


@pytest.fixture
def live_exec(tmp_path, monkeypatch, request):
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE", raising=False)
    policy = load_plugins(enable="cultivate").policy
    with policy_scope(policy):
        _, source, scope, state = _repo_scope_and_state(tmp_path, base_files={
            "untouched.txt": b"untouched\n", "merged.txt": b"original base\n",
            ".gitignore": b"/target/\n",
        })
        if getattr(request, "param", None) == "poller":
            scope = replace(scope, principal="poller:github-activity")
            leases = state.checkout_lease.lease_root
            state = RepoReviewState(scope)
            repository.create_pr_checkout_lease(scope, owner=scope.principal, lease_root=leases, review_state=state)
        if getattr(request, "param", None) == "merge":
            _git(source, "checkout", "-q", "main")
            (source / "tracked.txt").write_text("advanced base\n")
            (source / "merged.txt").write_text("merged from main\n")
            _git(source, "commit", "-qam", "advance base")
            _git(source, "push", "-q", "origin", "HEAD:main")
            scope = replace(scope, observed_base_sha=_git(source, "rev-parse", "HEAD"))
            # Do not leave a competing old-scope lease in the handoff fixture.
            leases = tmp_path / "merge-leases"
            leases.mkdir()
            state = RepoReviewState(scope)
            repository.create_pr_checkout_lease(scope, owner=scope.principal, lease_root=leases, review_state=state)
        (Path(state.root) / ".git").chmod(0o755)
        (Path(state.root) / repository._METADATA).chmod(0o600)
        monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(state.checkout_lease.lease_root))
        home = tmp_path / "controller"
        home.mkdir()
        (home / "repositories.yaml").write_text(yaml.safe_dump({"repositories": [{
            "slug": scope.canonical_repo, "root": scope.canonical_root, "mode": "rw",
            "origin": "https://github.com/owner/repo.git", "base_branch": "main",
            "test_suites": [{"name": "unit", "command": "true", "default": True, "timeout_s": 60}],
        }]}))
        (home / "worklink.yaml").write_text(yaml.safe_dump({
            "backends": {"opencode": {"test_env": {"PYTEST_ADDOPTS": ""}}},
        }))
        monkeypatch.setenv("MIMIR_HOME", str(home))
        runtime = _history_runtime(scope, state)
        grants = access_control.ScopedPRGrants(
            scope.principal, (scope,), protocols=policy.scoped_actions,
            _issuer=access_control._SCOPED_PR_ISSUER,
        )
        token = grants.consume_checkout("cultivate", scope)
        assert grants.observe_checkout("cultivate", scope, state.checkout_lease, token)
        runtime.context = replace(runtime.context, scoped_pr_grants=grants, _plugin_slot_policy=policy)

        @asynccontextmanager
        async def admission(env):
            env["MIMIR_HEAVY_LOCK_HELD"] = "1"
            yield

        monkeypatch.setattr(jobs, "repository_job_admission", admission)
        yield SimpleNamespace(scope=scope, state=state, runtime=runtime, source=source, home=home)


async def invoke(live, argv=("true",), timeout_s=300, heavy=False):
    return await repository.repo_exec.coroutine(
        "owner/repo", 7, argv, timeout_s, heavy, runtime=live.runtime,
    )


@pytest.fixture
def writable_job_call(live_exec, monkeypatch, tmp_path):
    from mimir import repo_test_jobs

    live = live_exec
    config_path = live.home / "repositories.yaml"
    config = yaml.safe_load(config_path.read_text())
    config["repositories"][0]["format_command"] = "true"
    config_path.write_text(yaml.safe_dump(config))
    monkeypatch.setenv("MIMIR_HEAVY_LOCK_FILE", str(tmp_path / "heavy.lock"))
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock())
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    runtime = SimpleNamespace(context=replace(live.runtime.context, channel_id="writable-repo-tool"))

    async def call(name):
        tool = getattr(repository, name)
        kwargs = {"argv": ("true",), "heavy": True} if name == "repo_exec" else {}
        return await tool.coroutine("owner/repo", 7, runtime=runtime, **kwargs)

    return call, registry


@pytest.mark.asyncio
@pytest.mark.parametrize(("tool", "stage"), [
    ("repo_exec", "preflight"), ("repo_format", "preflight"), ("repo_test", "preflight"),
    ("repo_exec", "renewal"), ("repo_format", "renewal"),
    ("repo_format", "renewal_changed"),
])
async def test_writable_repo_tool_ownership_wait_keeps_event_loop_running(
    live_exec, writable_job_call, monkeypatch, tool, stage,
):
    call, registry = writable_job_call
    live = live_exec
    lease = live.state.checkout_lease
    metadata = (lease.path / repository._METADATA).read_bytes()
    worker = AsyncMock(side_effect=AssertionError("execution reached a contended ownership fence"))
    monkeypatch.setattr(repository, "execute_contained", worker)
    entered_admission, allow_renewal = asyncio.Event(), asyncio.Event()

    @asynccontextmanager
    async def admission(_env):
        entered_admission.set()
        await allow_renewal.wait()
        yield

    if stage != "preflight":
        monkeypatch.setattr(jobs, "repository_job_admission", admission)

    # Initialize the trusted lock before starting an independent lock holder.
    with pr_ownership.protected_pr_lock(live.home):
        pass
    lock_path = pr_ownership.pr_control_directory(live.home) / "pr-control.lock"
    identity = lock_path.stat()
    loop = asyncio.get_running_loop()
    loop_thread = threading.get_ident()
    waiting = asyncio.Event()
    flock = fcntl.flock

    def observe_flock(fd, operation):
        if operation & fcntl.LOCK_EX and os.path.samestat(os.fstat(fd), identity):
            assert threading.get_ident() != loop_thread, "ownership lock wait moved onto the event loop"
            try:
                return flock(fd, operation)
            except BlockingIOError:
                loop.call_soon_threadsafe(waiting.set)
                raise
        return flock(fd, operation)

    task = None
    if stage != "preflight":
        task = asyncio.create_task(call(tool))
    try:
        if task is not None:
            await asyncio.wait_for(entered_admission.wait(), HANG_GUARD_SECONDS)
        with subprocess.Popen(
            [sys.executable, "-c", """
import fcntl
import sys

with open(sys.argv[1], "rb+") as lock:
    fcntl.flock(lock, fcntl.LOCK_EX)
    print("locked", flush=True)
    sys.stdin.read()
""", str(lock_path)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        ) as holder:
            try:
                assert await asyncio.wait_for(
                    asyncio.to_thread(holder.stdout.readline), HANG_GUARD_SECONDS,
                ) == b"locked\n"
                monkeypatch.setattr(fcntl, "flock", observe_flock)
                if task is None:
                    task = asyncio.create_task(call(tool))
                allow_renewal.set()
                lock_wait = asyncio.create_task(waiting.wait())
                try:
                    done, _ = await asyncio.wait(
                        (task, lock_wait), timeout=HANG_GUARD_SECONDS, return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    lock_wait.cancel()
                    await asyncio.gather(lock_wait, return_exceptions=True)
                assert waiting.is_set(), task.exception() if task in done else "no lock wait observed"
                ticks = []

                async def ticker():
                    for _ in range(3):
                        await asyncio.sleep(0)
                        ticks.append(not task.done())

                await ticker()
                assert ticks == [True] * 3
                if stage == "renewal_changed":
                    # Change the binding after initial admission but before
                    # the ownership lock allows the actual renewal.
                    metadata += b"\n"
                    (lease.path / repository._METADATA).write_bytes(metadata)
                    holder.stdin.close()
                    with pytest.raises(ToolPolicyRefusal, match="checkout lease changed while queued"):
                        await asyncio.wait_for(task, HANG_GUARD_SECONDS)
                else:
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await asyncio.wait_for(asyncio.shield(task), HANG_GUARD_SECONDS)
                    # Unwind while the other process still holds the lock.
                    assert holder.poll() is None
                worker.assert_not_awaited()
                assert not registry.jobs and not list(registry.directory.iterdir())
                assert (lease.path / repository._METADATA).read_bytes() == metadata
                for directory in (lease.lease_root, lease.path):
                    fd = os.open(directory, os.O_RDONLY)
                    try:
                        flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    finally:
                        os.close(fd)
            finally:
                holder.stdin.close()
            assert await asyncio.to_thread(holder.wait, timeout=HANG_GUARD_SECONDS) == 0
    finally:
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    monkeypatch.setattr(fcntl, "flock", flock)
    with pr_ownership.protected_pr_lock(live.home, blocking=False):
        pass


@pytest.mark.asyncio
@pytest.mark.parametrize("taint_during_git", [False, True])
async def test_repo_exec_prelaunch_git_uses_worker_with_current_turn(live_exec, monkeypatch, taint_during_git):
    loop = asyncio.get_running_loop()
    loop_thread = threading.get_ident()
    turn = _ifc_turn(live_exec.runtime.context)
    calls = []
    final_check = asyncio.Event()
    advance_git = threading.Event()
    raw = repository.RepoGitTools._raw

    def observe(git, args, **kwargs):
        calls.append((args, threading.get_ident(), get_current_turn()))
        if taint_during_git and "--show-toplevel" in args and sum("--show-toplevel" in call[0] for call in calls) == 2:
            loop.call_soon_threadsafe(final_check.set)
            assert advance_git.wait(HANG_GUARD_SECONDS)
        return raw(git, args, **kwargs)

    async def execute(*args, **kwargs):
        assert any("--absolute-git-dir" in command for command, _, _ in calls)
        assert any("--show-toplevel" in command for command, _, _ in calls)
        assert all(thread != loop_thread and ctx is turn for _, thread, ctx in calls)
        return contained_execution.CollectedExecutionResult(0, b"", b"", False, False, 0, 0)

    monkeypatch.setattr(repository.RepoGitTools, "_raw", observe)
    launch = AsyncMock(side_effect=execute)
    monkeypatch.setattr(repository, "execute_contained", launch)
    token = set_current_turn(turn)
    try:
        if not taint_during_git:
            assert (await invoke(live_exec))["ok"]
            return
        task = asyncio.create_task(invoke(live_exec))
        try:
            await asyncio.wait_for(final_check.wait(), HANG_GUARD_SECONDS)
            monkeypatch.setattr(type(live_exec.runtime.context.ifc_state),
                                "has_untrusted_active_ingest", lambda _: True)
        finally:
            advance_git.set()
            await asyncio.gather(task, return_exceptions=True)
        with pytest.raises(ToolPolicyRefusal, match="blocked by untrusted active ingest"):
            task.result()
        launch.assert_not_awaited()
    finally:
        reset_current_turn(token)


@pytest.mark.asyncio
@pytest.mark.parametrize("tool", ["repo_exec", "repo_format"])
@pytest.mark.parametrize("lost", ["grant", "lease"])
async def test_writable_repo_tool_refuses_authority_lost_during_the_last_check(
    live_exec, writable_job_call, monkeypatch, tool, lost,
):
    call, _ = writable_job_call
    context, lease = live_exec.runtime.context, live_exec.state.checkout_lease
    admitted = threading.Event()
    renew = repository._renew_pr_checkout_handoff_locked
    validate = repository.RepoGitTools.validated_checkout_root
    launch = AsyncMock(side_effect=AssertionError("launched without authority"))

    def renewed(*args, **kwargs):
        renew(*args, **kwargs)
        admitted.set()

    def lose_authority(git):
        root = validate(git)
        if admitted.is_set():
            if lost == "grant":
                monkeypatch.setattr(type(context.scoped_pr_grants), "get", lambda *_args, **_kwargs: None)
            else:
                object.__setattr__(lease, "revoked", True)
        return root

    monkeypatch.setattr(repository, "_renew_pr_checkout_handoff_locked", renewed)
    monkeypatch.setattr(repository.RepoGitTools, "validated_checkout_root", lose_authority)
    monkeypatch.setattr(repository, "execute_contained", launch)
    with pytest.raises(ToolPolicyRefusal, match="lease grant expired while queued"):
        await call(tool)
    assert admitted.is_set()
    launch.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("tool", ["repo_exec", "repo_format"])
async def test_writable_repo_tool_cancelled_after_renewal_restores_the_lease(
    live_exec, writable_job_call, monkeypatch, tool,
):
    call, _ = writable_job_call
    lease = live_exec.state.checkout_lease
    metadata = lease.path / repository._METADATA
    before, expiry = metadata.read_bytes(), lease.expires_at
    loop, written, resume = asyncio.get_running_loop(), asyncio.Event(), threading.Event()
    renew = repository._renew_pr_checkout_handoff_locked
    launch = AsyncMock(side_effect=AssertionError("launched after cancellation"))

    def hold(*args, **kwargs):
        renew(*args, **kwargs)
        assert metadata.read_bytes() != before
        loop.call_soon_threadsafe(written.set)
        assert resume.wait(HANG_GUARD_SECONDS)

    monkeypatch.setattr(repository, "_renew_pr_checkout_handoff_locked", hold)
    monkeypatch.setattr(repository, "execute_contained", launch)
    task = asyncio.create_task(call(tool))
    try:
        await asyncio.wait_for(written.wait(), HANG_GUARD_SECONDS)
        task.cancel()
        await asyncio.sleep(0)
    finally:
        resume.set()
        await asyncio.gather(task, return_exceptions=True)
    assert task.cancelled()
    launch.assert_not_awaited()
    assert metadata.read_bytes() == before and lease.expires_at == expiry


@pytest.mark.asyncio
@pytest.mark.parametrize("tool", ["repo_exec", "repo_format"])
@pytest.mark.parametrize("cancel_while", ["running", "retiring"])
async def test_writable_repo_tool_retirement_wait_ends_on_cancellation(
    live_exec, writable_job_call, monkeypatch, tool, cancel_while,
):
    call, _ = writable_job_call
    lease = live_exec.state.checkout_lease
    with pr_ownership.protected_pr_lock(live_exec.home):
        pass
    holder = os.open(pr_ownership.pr_control_directory(live_exec.home) / "pr-control.lock", os.O_RDWR)
    identity, flock = os.fstat(holder), fcntl.flock
    loop, waiting = asyncio.get_running_loop(), asyncio.Event()
    held = False
    if cancel_while == "running":
        monkeypatch.setattr(repository, "_CANCELLED_RETIREMENT_SECONDS", 0.05)

    async def transport(*_args, **_kwargs):
        nonlocal held
        flock(holder, fcntl.LOCK_EX | fcntl.LOCK_NB)
        held = True
        if cancel_while == "running":
            waiting.set()
            await asyncio.Event().wait()
        return contained_execution.CollectedExecutionResult(0, b"", b"", False, False, 0, 0)

    def observe(fd, operation):
        if held and operation & fcntl.LOCK_EX and os.path.samestat(os.fstat(fd), identity):
            loop.call_soon_threadsafe(waiting.set)
        return flock(fd, operation)

    monkeypatch.setattr(repository, "execute_contained", transport)
    monkeypatch.setattr(fcntl, "flock", observe)
    task = asyncio.create_task(call(tool))
    try:
        await asyncio.wait_for(waiting.wait(), HANG_GUARD_SECONDS)
        task.cancel()
        # The other owner still holds the lock while the tool unwinds.
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(asyncio.shield(task), HANG_GUARD_SECONDS)
        for directory in (lease.lease_root, lease.path):
            fd = os.open(directory, os.O_RDONLY)
            try:
                flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            finally:
                os.close(fd)
    finally:
        os.close(holder)
        await asyncio.gather(task, return_exceptions=True)
    assert lease.is_active


@pytest.mark.asyncio
@pytest.mark.parametrize("tool", ["repo_exec", "repo_format"])
@pytest.mark.parametrize("error", [pr_ownership.PRControlError, OSError])
async def test_writable_repo_tool_retirement_error_keeps_the_cancellation(
    live_exec, writable_job_call, monkeypatch, tool, error,
):
    call, _ = writable_job_call
    running = asyncio.Event()
    refused = Mock(side_effect=error("renewal refused"))

    async def transport(*_args, **_kwargs):
        monkeypatch.setattr(repository, "_renew_pr_checkout_handoff", refused)
        running.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(repository, "execute_contained", transport)
    task = asyncio.create_task(call(tool))
    await asyncio.wait_for(running.wait(), HANG_GUARD_SECONDS)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(asyncio.shield(task), HANG_GUARD_SECONDS)
    refused.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(("running", "cancels"), [(True, 1), (True, 2), (False, 1)])
async def test_repo_exec_cancellation_never_skips_the_index_refresh(live_exec, monkeypatch, running, cancels):
    loop = asyncio.get_running_loop()
    launched, unwinding, resume = asyncio.Event(), asyncio.Event(), threading.Event()
    raw = repository.RepoGitTools._raw
    refreshed = []

    async def execute(*_args, **_kwargs):
        launched.set()
        if running:
            await asyncio.Event().wait()
        return contained_execution.CollectedExecutionResult(0, b"", b"", False, False, 0, 0)

    def observe(git, args, **kwargs):
        if launched.is_set() and "--show-toplevel" in args:
            loop.call_soon_threadsafe(unwinding.set)
            assert resume.wait(HANG_GUARD_SECONDS)
        if "update-index" in args:
            refreshed.append(args)
        return raw(git, args, **kwargs)

    monkeypatch.setattr(repository, "execute_contained", execute)
    monkeypatch.setattr(repository.RepoGitTools, "_raw", observe)
    task = asyncio.create_task(invoke(live_exec))
    try:
        await asyncio.wait_for(launched.wait(), HANG_GUARD_SECONDS)
        if running:
            task.cancel()
        await asyncio.wait_for(unwinding.wait(), HANG_GUARD_SECONDS)
        if cancels == 2 or not running:
            task.cancel()
            await asyncio.sleep(0)
    finally:
        resume.set()
        await asyncio.gather(task, return_exceptions=True)
    assert task.cancelled()
    assert len(refreshed) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("tool", ["repo_exec", "repo_format", "repo_test"])
@pytest.mark.parametrize("owner", ["legacy", "pending_publication", "retired"])
async def test_writable_repo_tool_preserves_ownership_refusals(
    live_exec, writable_job_call, monkeypatch, tool, owner,
):
    call, registry = writable_job_call
    if owner == "legacy":
        from test_remediation_worklink_ownership import _own_pr

        _own_pr(live_exec.home, head=live_exec.scope.observed_head_sha)
        code = "worklink_pr_owned"
    elif owner == "pending_publication":
        scope = live_exec.scope
        pr_ownership.begin_leaf_publication(
            live_exec.home, scope.canonical_repo, scope.head_ref, 999, 1, head_repo=scope.head_repo,
        )
        code = "worklink_pr_owned"
    else:
        from mimir_cultivate import pr_write_retirement

        monkeypatch.setattr(pr_write_retirement, "write_retirement_active", lambda: True)
        code = "pr_write_retired"
    worker = AsyncMock(side_effect=AssertionError("execution bypassed the ownership fence"))
    snapshot = Mock(side_effect=AssertionError("snapshot bypassed the ownership fence"))
    monkeypatch.setattr(repository, "execute_contained", worker)
    monkeypatch.setattr(repository, "pytest_node_inventory", snapshot)
    with pytest.raises(ToolPolicyRefusal, match=code):
        await call(tool)
    assert not registry.jobs
    worker.assert_not_awaited()
    snapshot.assert_not_called()


@pytest.mark.asyncio
async def test_repo_format_refuses_taint_acquired_during_renewal(live_exec, writable_job_call, monkeypatch):
    call, _ = writable_job_call
    tainted = threading.Event()
    renew = repository._renew_pr_checkout_handoff_locked

    def renew_then_taint(*args, **kwargs):
        renew(*args, **kwargs)
        tainted.set()

    monkeypatch.setattr(repository, "_renew_pr_checkout_handoff_locked", renew_then_taint)
    monkeypatch.setattr(type(live_exec.runtime.context.ifc_state),
                        "has_untrusted_active_ingest", lambda _: tainted.is_set())
    worker = AsyncMock(side_effect=AssertionError("formatter launched after new ingest"))
    monkeypatch.setattr(repository, "execute_contained", worker)
    with pytest.raises(ToolPolicyRefusal, match="blocked by untrusted active ingest"):
        await call("repo_format")
    assert tainted.is_set()
    worker.assert_not_awaited()


@pytest.mark.parametrize("delta", [0, 2])
@pytest.mark.parametrize("exit_code", [0, 101])
async def test_repo_exec_oom(live_exec, monkeypatch, memory_events, delta, exit_code):
    from mimir_cultivate import oom

    async def transport(*args, **kwargs):
        memory_events.write_text(f"oom_kill {3 + delta}\n")
        return contained_execution.CollectedExecutionResult(
            exit_code, b"", b"exit status: 254", False, False, 0, 0,
        )

    monkeypatch.setattr(repository, "execute_contained", transport)
    result = await invoke(live_exec)
    assert result["ok"] is (exit_code == 0)
    assert result["returncode"] == exit_code
    if delta:
        assert result["oom_killed"] == delta
        assert result["diagnostics"] == result["summary"] == oom.OOM_DIAGNOSTIC
        assert result["remediation_guidance"] == oom.OOM_REMEDIATION
    else:
        assert "oom_killed" not in result


@pytest.fixture
def review_exec(live_exec, tmp_path, monkeypatch):
    live = live_exec
    policy = live.runtime.context._plugin_slot_policy
    scope = replace(live.scope, allowed_operations=repository_policy._REVIEW_ACTIONS)
    state = RepoReviewState(scope)
    repository.create_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=live.state.checkout_lease.lease_root, review_state=state,
    )
    live.scope, live.state = scope, state
    live.runtime = _history_runtime(scope, state)
    grants = access_control.ScopedPRGrants(
        scope.principal, (scope,), protocols=policy.scoped_actions, _issuer=access_control._SCOPED_PR_ISSUER,
    )
    token = grants.consume_checkout("cultivate", scope)
    assert grants.observe_checkout("cultivate", scope, state.checkout_lease, token)
    live.runtime.context = replace(live.runtime.context, scoped_pr_grants=grants, _plugin_slot_policy=policy)
    snapshots = tmp_path / "review-copies"
    snapshots.mkdir()
    monkeypatch.setattr(contained_checkout, "REPO_TEST_CHECKOUT_ROOT", snapshots)
    monkeypatch.setattr(worker_checkout, "_REPO_TEST_CHECKOUT_ROOT", snapshots)
    monkeypatch.setattr(worker_exec, "REPO_TEST_CHECKOUT_ROOT", snapshots)
    identities = SimpleNamespace(mimir_uid=os.getuid(), worklink_uid=os.getuid(), worklink_gid=os.getgid())
    for module in (contained_checkout, worker_checkout, worker_exec, format_worker):
        monkeypatch.setattr(module, "get_identities", lambda: identities)
    live.snapshots = snapshots
    return live


def tree_bytes(root):
    """Include Git/index/lease metadata, not just tracked source."""
    return {str(path.relative_to(root)): path.read_bytes()
            for path in root.rglob("*") if path.is_file() and not path.is_symlink()}


@pytest.mark.parametrize("heavy", [False, True])
@pytest.mark.parametrize("outcome", ["success", "failure", "timeout", "error", "cancelled"])
@pytest.mark.asyncio
async def test_repo_review_exec_disposes_copy_without_mutating_snapshot(review_exec, monkeypatch, outcome, heavy):
    live = review_exec
    root = Path(live.state.root)
    (root / "draft.txt").write_text("reviewed untracked data\n")
    (root / "alias").symlink_to("tracked.txt")
    # A read-only review must not refresh a stale-but-content-clean Git index.
    tracked = root / "tracked.txt"
    observed = tracked.stat()
    os.utime(tracked, ns=(observed.st_atime_ns, observed.st_mtime_ns + 1_000_000_000))
    before = tree_bytes(root)
    lease = live.state.checkout_lease
    expiry = lease.expires_at
    seen = []
    events = []

    async def event(name, **fields):
        events.append((name, fields))

    async def transport(argv, capability, env, projections, **options):
        copy = capability.path
        seen.append(copy)
        capability.verify(copy)
        assert copy != root
        assert copy.parent.parent.name != contained_checkout._scope_hash(live.scope.scope_id)
        assert worker_client.WorkerClient(capability)._launch_op == "launch_review_exec"
        assert tree_bytes(copy)["draft.txt"] == b"reviewed untracked data\n"
        assert (copy / "alias").is_symlink()
        assert not {"HOME", "MIMIR_HOME", "GH_TOKEN", "GITHUB_TOKEN", "OPENCODE_CONFIG"} & env.keys()
        assert not projections
        assert env["GIT_CONFIG_VALUE_0"] == str(copy)
        assert ("MIMIR_HEAVY_LOCK_HELD" in env) is heavy
        assert options["timeout_s"] == 60
        assert options["retirement"] == "contained_process_tree"
        completed = subprocess.run(
            ("sh", "-c", "printf changed > tracked.txt; printf generated > generated; printf copied > alias"),
            cwd=copy, env=env, capture_output=True,
        )
        assert completed.returncode == 0, completed.stderr
        assert (copy / "tracked.txt").read_text() == "copied"
        assert (copy / "generated").read_text() == "generated"
        assert tree_bytes(root) == before
        if outcome == "error":
            raise RuntimeError("fixture executor failure")
        if outcome == "cancelled":
            raise asyncio.CancelledError
        return contained_execution.CollectedExecutionResult(
            0 if outcome == "success" else 1, b"review output", b"", outcome == "timeout", False, 0, 0, True,
        )

    monkeypatch.setattr(repository, "execute_contained", transport)
    monkeypatch.setattr(repository, "safe_log_event", event)
    if outcome in {"error", "cancelled"}:
        with pytest.raises(asyncio.CancelledError if outcome == "cancelled" else ToolPolicyRefusal):
            await invoke(live, timeout_s=10000, heavy=heavy)
    else:
        result = await invoke(live, timeout_s=10000, heavy=heavy)
        assert result["ok"] is (outcome == "success")
    assert len(seen) == 1 and not seen[0].parent.exists()
    assert list(live.snapshots.iterdir()) == []
    assert tree_bytes(root) == before
    assert (root / "alias").readlink() == Path("tracked.txt")
    assert lease.expires_at == expiry
    assert live.state.checkout_lease is lease
    assert events[-1][0] == "repo_exec"
    assert "review output" not in json.dumps(events)
    if outcome not in {"error", "cancelled"}:
        assert events[-1][1]["stdout_sha256"] == hashlib.sha256(b"review output").hexdigest()


@pytest.mark.parametrize("guard", ["taint", "missing_ifc", "synthesis", "service_synthesis", "grant", "queued_taint", "snapshot_taint", "snapshot_grant"])
@pytest.mark.asyncio
async def test_repo_review_exec_refuses_untrusted_or_expired_authority(review_exec, monkeypatch, guard):
    from mimir.models import SourceLabel
    live = review_exec
    context = live.runtime.context

    def taint():
        context.ifc_state.labels = context.ifc_labels.with_source(SourceLabel(
            principal="outsider", domain="web", resource_id="untrusted", bridge_instance="web",
            sensitivity="public", integrity="untrusted", integrity_effect="active_ingest",
        ))

    def remove_grant():
        context.scoped_pr_grants._follow[("cultivate", live.scope.scope_id)].pop(RepoPRAction.TEST.value)

    if guard == "taint":
        taint()
    elif guard == "missing_ifc":
        live.runtime.context = replace(context, ifc_state=None)
    elif guard == "synthesis":
        live.runtime.context = replace(context, trigger="saga_session_end")
    elif guard == "service_synthesis":
        live.runtime.context = replace(context, service_authority=SimpleNamespace(canonical="synthesis"))
    elif guard == "grant":
        remove_grant()
    elif guard == "queued_taint":
        @asynccontextmanager
        async def admission(env):
            taint()
            yield
        monkeypatch.setattr(jobs, "repository_job_admission", admission)
    else:
        create = repository.create_repo_test_checkout

        def changed(*args, **kwargs):
            copy = create(*args, **kwargs)
            taint() if guard == "snapshot_taint" else remove_grant()
            return copy
        monkeypatch.setattr(repository, "create_repo_test_checkout", changed)

    if guard in {"taint", "missing_ifc", "synthesis", "service_synthesis", "grant"}:
        @asynccontextmanager
        async def forbidden_admission(env):
            pytest.fail("refused turn reached heavy admission")
            yield
        monkeypatch.setattr(jobs, "repository_job_admission", forbidden_admission)

    async def forbidden(*args, **kwargs):
        pytest.fail("refused review execution reached worker")

    monkeypatch.setattr(repository, "execute_contained", forbidden)
    with pytest.raises(ToolPolicyRefusal):
        await invoke(live, heavy=True)
    assert list(live.snapshots.iterdir()) == []


@pytest.mark.parametrize("configured_timeout", [None, 60, 5400])
@pytest.mark.asyncio
async def test_repo_review_exec_policy_and_readonly_repository(review_exec, monkeypatch, configured_timeout):
    live = review_exec
    config = live.home / "repositories.yaml"
    inventory = yaml.safe_load(config.read_text())
    record = inventory["repositories"][0]
    record.update(mode="ro", test_command="true", test_suites=[])
    if configured_timeout is not None:
        record["test_timeout_s"] = configured_timeout
    config.write_text(yaml.safe_dump(inventory))
    expected_timeout = 1800 if configured_timeout is None else configured_timeout
    decision = access_control.ToolRegistry().authorize_tool(
        "repo_exec", live.runtime.context, enforce=True,
        arguments={"repository": "owner/repo", "pull_request": 7, "argv": ["true"]},
    )
    assert decision.allowed, decision
    for tool in ("repo_stage", "repo_commit", "repo_push"):
        denied = access_control.ToolRegistry().authorize_tool(
            tool, live.runtime.context, enforce=True,
            arguments={"repository": "owner/repo", "pull_request": 7},
        )
        assert not denied.allowed, (tool, denied)

    async def transport(*args, **kwargs):
        assert kwargs["timeout_s"] == expected_timeout
        return contained_execution.CollectedExecutionResult(0, b"", b"", False, False, 0, 0, True)

    monkeypatch.setattr(repository, "execute_contained", transport)
    result = await invoke(live, timeout_s=10000)
    assert result["ok"] and result["timeout_s"] == expected_timeout


@pytest.mark.parametrize("bad", ["live_lease", "other_root", "inode"])
def test_repo_review_exec_executor_rejects_non_snapshot_fd(review_exec, monkeypatch, tmp_path, bad):
    live = review_exec
    copy = repository.create_repo_test_checkout(
        live.state.root, scope_id=live.scope.scope_id, pr_number=7,
    )
    capability = repository._PRReviewExecCheckout(copy)
    request = dict.fromkeys(worker_exec._LAUNCH_FIELDS)
    request.update(
        op="launch_review_exec", id=str(uuid4()), executor_identity=worker_exec.EXECUTOR_PROTOCOL_IDENTITY,
        home_projection_profile="none", projections=[], retirement="contained_process_tree",
        issue=7, attempt=capability.attempt, device=capability.device, inode=capability.inode,
        argv=["true"], env={}, timeout_s=30, stdout_limit=1024, stderr_limit=1024,
    )
    fd = capability.duplicate_fd()
    if bad == "live_lease":
        os.close(fd)
        fd = os.open(live.state.root, os.O_RDONLY | os.O_DIRECTORY)
        request.update(device=os.fstat(fd).st_dev, inode=os.fstat(fd).st_ino)
    elif bad == "other_root":
        monkeypatch.setattr(worker_exec, "ENABLED_CHECKOUT_ROOT", live.snapshots)
        monkeypatch.setattr(worker_exec, "REPO_TEST_CHECKOUT_ROOT", tmp_path / "not-repo-tests")
    else:
        request["inode"] += 1
    monkeypatch.setattr(worker_exec, "_validate_executor_identity", lambda _: None)
    prepare = Mock(side_effect=AssertionError("invalid FD reached ownership transfer"))
    monkeypatch.setattr(format_worker, "prepare_review_exec_checkout", prepare)
    output_fds = [os.open(tmp_path / name, os.O_RDWR | os.O_CREAT, 0o600) for name in ("stdout", "stderr")]
    try:
        with pytest.raises(RuntimeError, match="snapshot|issued checkout|identity"):
            worker_exec._handle_launch(Mock(), request, [fd, *output_fds])
        prepare.assert_not_called()
    finally:
        os.close(fd)
        for output in output_fds:
            os.close(output)
        copy.close()


def test_repo_review_exec_prepares_only_copy_and_reclaims_owner(review_exec, monkeypatch):
    live = review_exec
    root = Path(live.state.root)
    before = tree_bytes(root)
    copy = repository.create_repo_test_checkout(root, scope_id=live.scope.scope_id, pr_number=7)
    fd = copy.capability.duplicate_fd()
    original_mode = copy.path.stat().st_mode
    calls = []
    real_fchown = os.fchown
    worker_uid = os.getuid() + 12345
    identities = SimpleNamespace(mimir_uid=os.getuid(), worklink_uid=worker_uid, worklink_gid=os.getgid())
    monkeypatch.setattr(format_worker, "get_identities", lambda: identities)

    def fchown(target, uid, gid):
        calls.append((os.fstat(target).st_ino, uid))
        # Exercise real filesystem normalization without requiring root/accounts.
        real_fchown(target, os.getuid(), os.getgid())

    monkeypatch.setattr(format_worker.os, "fchown", fchown)
    try:
        format_worker.prepare_review_exec_checkout(fd)
        assert (copy.path.stat().st_ino, worker_uid) in calls
        assert ((copy.path / "tracked.txt").stat().st_ino, worker_uid) in calls
        assert ((copy.path / ".git").stat().st_ino, worker_uid) not in calls
        for path in (copy.path / ".git").rglob("*"):
            assert path.stat().st_uid == os.getuid()
            assert path.stat().st_mode & 0o022 == 0
        assert (copy.path / ".git").stat().st_mode & 0o777 == 0o755
        assert copy.path.parent.stat().st_mode & 0o777 == 0o710
        assert copy.path.parent.parent.stat().st_mode & 0o777 == 0o710
        assert copy.path.parent.stat().st_uid == os.getuid()
        assert (copy.path.parent.parent.stat().st_ino, os.getuid()) in calls
        format_worker.reclaim_format_checkout(fd, original_mode)
        assert calls[-1] == (copy.path.stat().st_ino, os.getuid())
        assert tree_bytes(root) == before
    finally:
        os.close(fd)
        copy.close()


@pytest.mark.asyncio
async def test_repo_review_exec_cancellation_during_snapshot_creation_removes_copy(review_exec, monkeypatch):
    import threading
    live = review_exec
    entered, release = threading.Event(), threading.Event()
    created = []
    create = repository.create_repo_test_checkout

    def factory(*args, **kwargs):
        copy = create(*args, **kwargs)
        created.append(copy.path)
        entered.set()
        assert release.wait(10)
        return copy

    monkeypatch.setattr(repository, "create_repo_test_checkout", factory)
    task = asyncio.create_task(invoke(live))
    try:
        assert await asyncio.to_thread(entered.wait, 10)
        task.cancel()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert len(created) == 1 and not created[0].parent.exists()
    assert list(live.snapshots.iterdir()) == []


@pytest.fixture(params=["repo_exec", "repo_exec_light", "repo_format"])
def lease_job(live_exec, monkeypatch, request):
    live = live_exec
    path = live.home / "repositories.yaml"
    config = yaml.safe_load(path.read_text())
    config["repositories"][0]["format_command"] = "true"
    path.write_text(yaml.safe_dump(config))
    now = [datetime.now(UTC)]

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            assert tz is UTC
            return now[0]

    for module in (repository, repository_policy, format_worker):
        monkeypatch.setattr(module, "datetime", Clock)
    monkeypatch.setattr(format_worker, "get_identities", lambda: SimpleNamespace(
        mimir_uid=os.getuid(), worklink_gid=os.getgid(),
    ))

    async def call(timeout_s=300):
        if request.param.startswith("repo_exec"):
            return await invoke(live, timeout_s=timeout_s, heavy=request.param == "repo_exec")
        return await repository.repo_format.coroutine("owner/repo", 7, runtime=live.runtime)

    def patch_admission(admission):
        if request.param == "repo_exec_light":
            serialize = repository._serialize_exec_lease

            @asynccontextmanager
            async def queued_serialization(capability):
                async with serialize(capability), admission({}):
                    yield

            monkeypatch.setattr(repository, "_serialize_exec_lease", queued_serialization)
        else:
            monkeypatch.setattr(jobs, "repository_job_admission", admission)

    return SimpleNamespace(
        live=live, call=call, now=now, tool=request.param,
        patch_admission=patch_admission,
        action=RepoPRAction.WRITE if request.param.startswith("repo_exec") else RepoPRAction.COMMIT,
    )


@pytest.mark.parametrize("configured_timeout", [None, 60, 5400])
@pytest.mark.parametrize("declared_suite", [False, True])
@pytest.mark.parametrize("requested_timeout", [300, 100000])
@pytest.mark.asyncio
async def test_repo_exec_and_repo_format_default_test_timeout(
    lease_job, monkeypatch, configured_timeout, declared_suite, requested_timeout,
):
    job = lease_job
    path = job.live.home / "repositories.yaml"
    config = yaml.safe_load(path.read_text())
    record = config["repositories"][0]
    record["test_command"] = "true"
    record["test_suites"] = (
        [{"name": "lint", "command": "true", "timeout_s": 120}] if declared_suite else []
    )
    if configured_timeout is not None:
        record["test_timeout_s"] = configured_timeout
    path.write_text(yaml.safe_dump(config))
    if job.tool.startswith("repo_exec"):
        limits = ([120] if declared_suite else []) + (
            [configured_timeout] if configured_timeout is not None else []
        )
        expected = min(requested_timeout, max(limits, default=1800))
    else:
        expected = 1800 if configured_timeout is None else configured_timeout
    budgets = []

    async def transport(argv, capability, env, projections, **options):
        capability.verify(capability.path)
        budgets.append(options["timeout_s"])
        return contained_execution.CollectedExecutionResult(0, b"", b"", False, False, 0, 0)

    monkeypatch.setattr(repository, "execute_contained", transport)
    result = await job.call(timeout_s=requested_timeout)
    assert result["ok"]
    assert budgets == [expected]
    if job.tool.startswith("repo_exec"):
        assert result["timeout_s"] == expected


@pytest.mark.asyncio
async def test_repo_exec_and_repo_format_renew_after_admission_outlasts_lease_ttl(lease_job, monkeypatch):
    job = lease_job
    lease = job.live.state.checkout_lease
    original_expiry = lease.expires_at
    identity = (lease.path, lease.recovery_id, lease.scope_id)
    launched = []
    execution_bound = 3 * 60 * 60
    config_path = job.live.home / "repositories.yaml"
    config = yaml.safe_load(config_path.read_text())
    config["repositories"][0]["test_suites"][0]["timeout_s"] = execution_bound
    config_path.write_text(yaml.safe_dump(config))
    monkeypatch.setattr(repository, "_TIMEOUT_SECONDS", execution_bound)

    @asynccontextmanager
    async def admission(env):
        # Only the wall clock advances: the turn's monotonic grant remains valid.
        job.now[0] = original_expiry + timedelta(hours=1)
        assert not lease.is_active
        env["MIMIR_HEAVY_LOCK_HELD"] = "1"
        yield

    async def transport(argv, capability, env, projections, **options):
        assert ("MIMIR_HEAVY_LOCK_HELD" in env) is (job.tool != "repo_exec_light")
        assert job.now[0] > original_expiry
        assert (lease.path, lease.recovery_id, lease.scope_id) == identity
        capability.verify(lease.path)
        assert format_worker.validate_format_checkout(capability._fd, {
            "device": capability.device, "inode": capability.inode, "issue": 7, "attempt": 1,
        }) == lease.lease_root
        # Admission renewal also covers the full bounded execution duration.
        assert options["timeout_s"] == execution_bound
        job.now[0] += timedelta(seconds=options["timeout_s"])
        assert lease.is_active
        completed = await asyncio.to_thread(
            subprocess.run, argv, cwd=lease.path, env=env, capture_output=True, check=False,
        )
        launched.append(capability.path)
        return contained_execution.CollectedExecutionResult(
            completed.returncode, completed.stdout, completed.stderr, False, False, 0, 0, True,
        )

    job.patch_admission(admission)
    monkeypatch.setattr(repository, "execute_contained", transport)
    assert (await job.call(timeout_s=execution_bound))["ok"]
    assert launched == [identity[0]]
    assert (lease.path, lease.recovery_id, lease.scope_id) == identity
    assert lease.expires_at == job.now[0] + timedelta(hours=2)
    record = json.loads((lease.path / repository._METADATA).read_text())
    assert datetime.fromisoformat(record["expires_at"]) == lease.expires_at
    # No background renewal/pending reservation survives the call.
    job.now[0] = lease.expires_at
    assert not lease.is_active
    reclaimed = repository.reclaim_expired_pr_checkout_leases(
        lease.lease_root, now=job.now[0], event_logger=lambda *args, **kwargs: None,
    )
    assert len(reclaimed) == 1 and reclaimed[0].reclaimed
    assert not lease.path.exists()


@pytest.mark.asyncio
async def test_repo_exec_and_repo_format_cancelled_queue_does_not_renew(lease_job, monkeypatch):
    job = lease_job
    lease = job.live.state.checkout_lease
    before = (lease.path / repository._METADATA).read_bytes()

    @asynccontextmanager
    async def admission(env):
        job.now[0] = lease.expires_at + timedelta(seconds=1)
        raise asyncio.CancelledError
        yield

    async def forbidden(*args, **kwargs):
        pytest.fail("cancelled queue reached worker")

    job.patch_admission(admission)
    monkeypatch.setattr(repository, "execute_contained", forbidden)
    with pytest.raises(asyncio.CancelledError):
        await job.call()
    assert (lease.path / repository._METADATA).read_bytes() == before
    assert not lease.is_active
    reclaimed = repository.reclaim_expired_pr_checkout_leases(
        lease.lease_root, now=job.now[0], event_logger=lambda *args, **kwargs: None,
    )
    assert len(reclaimed) == 1 and reclaimed[0].reclaimed


@pytest.mark.parametrize("change", [
    "removed", "replaced", "expired", "nonce", "context_grants", "scope", "lease",
    "revoked", "metadata", "metadata_symlink", "git_symlink", "expiry", "taint", "superseded",
])
@pytest.mark.asyncio
async def test_repo_exec_and_repo_format_admission_renewal_requires_live_authority(
    lease_job, monkeypatch, change,
):
    job = lease_job
    live = job.live
    lease = live.state.checkout_lease
    original_expiry = lease.expires_at
    grants = live.runtime.context.scoped_pr_grants
    follow = grants._follow[("cultivate", live.scope.scope_id)]
    grant = follow[job.action.value]
    renewals = []
    renew = repository._renew_pr_checkout_handoff_locked

    def observe_renewal(*args, **kwargs):
        renewals.append(True)
        return renew(*args, **kwargs)

    @asynccontextmanager
    async def admission(env):
        job.now[0] = original_expiry + timedelta(seconds=1)
        if change == "removed":
            follow.pop(job.action.value)
        elif change == "replaced":
            follow[job.action.value] = replace(grant)
        elif change == "expired":
            object.__setattr__(grant, "expires_at", repository.time.monotonic() - 1)
        elif change == "nonce":
            grants.nonce = "other-turn"
        elif change == "context_grants":
            object.__setattr__(live.runtime.context, "scoped_pr_grants", None)
        elif change == "scope":
            object.__setattr__(live.state, "action_scope", replace(live.scope))
        elif change == "lease":
            object.__setattr__(live.state, "checkout_lease", replace(lease))
        elif change == "revoked":
            lease.revoke()
        elif change == "metadata":
            path = lease.path / repository._METADATA
            record = json.loads(path.read_text())
            record["recovery_id"] = "0" * 32
            path.write_text(json.dumps(record))
        elif change == "metadata_symlink":
            path = lease.path / repository._METADATA
            saved = path.with_name("saved-lease.json")
            path.rename(saved)
            path.symlink_to(saved)
        elif change == "git_symlink":
            path = lease.path / ".git"
            saved = lease.path.with_name(lease.path.name + "-git-saved")
            path.rename(saved)
            path.symlink_to(saved, target_is_directory=True)
        elif change == "expiry":
            object.__setattr__(lease, "expires_at", original_expiry + timedelta(hours=1))
        elif change == "taint":
            monkeypatch.setattr(type(live.runtime.context.ifc_state),
                                "has_untrusted_active_ingest", lambda _: True)
        else:
            registry = live.runtime.context.repo_pr_scope_registry
            monkeypatch.setattr(type(registry), "resolve", lambda *args: object())
        yield

    async def forbidden(*args, **kwargs):
        pytest.fail("invalid admission authority reached worker")

    monkeypatch.setattr(repository, "_renew_pr_checkout_handoff_locked", observe_renewal)
    job.patch_admission(admission)
    monkeypatch.setattr(repository, "execute_contained", forbidden)
    with pytest.raises(ToolPolicyRefusal):
        await job.call()
    # A full scope recheck can fail only after tentative renewal; it must roll
    # back. All other invalidations must be caught before writing any renewal.
    assert renewals == ([True] if change == "superseded" else [])
    assert lease.expires_at == (
        original_expiry + timedelta(hours=1) if change == "expiry" else original_expiry
    )
    assert datetime.fromisoformat(json.loads(
        (lease.path / repository._METADATA).read_text(),
    )["expires_at"]) == original_expiry


@pytest.mark.asyncio
async def test_repo_exec_and_repo_format_require_grant_before_admission(lease_job, monkeypatch):
    lease_job.live.runtime.context.scoped_pr_grants._follow.clear()

    @asynccontextmanager
    async def forbidden_admission(env):
        pytest.fail("missing grant reached job admission")
        yield

    lease_job.patch_admission(forbidden_admission)
    with pytest.raises(ToolPolicyRefusal, match="scope_action_denied"):
        await lease_job.call()


@pytest.mark.parametrize("outcome", ["failure", "error", "cancelled"])
@pytest.mark.asyncio
async def test_repo_exec_and_repo_format_retirement_restores_normal_ttl(lease_job, monkeypatch, outcome):
    job = lease_job
    lease = job.live.state.checkout_lease
    original_expiry = lease.expires_at

    @asynccontextmanager
    async def admission(env):
        job.now[0] = original_expiry + timedelta(seconds=1)
        yield

    async def transport(*args, **kwargs):
        assert lease.is_active
        job.now[0] += timedelta(seconds=10)
        if outcome == "cancelled":
            raise asyncio.CancelledError
        if outcome == "error":
            raise RuntimeError("executor unavailable")
        return contained_execution.CollectedExecutionResult(1, b"", b"", False, False, 0, 0, True)

    job.patch_admission(admission)
    monkeypatch.setattr(repository, "execute_contained", transport)
    if outcome == "failure":
        assert not (await job.call())["ok"]
    else:
        with pytest.raises(asyncio.CancelledError if outcome == "cancelled" else ToolPolicyRefusal):
            await job.call()
    assert lease.expires_at == job.now[0] + timedelta(hours=2)
    job.now[0] = lease.expires_at
    assert not lease.is_active


@pytest.fixture
def reclaiming_exec(live_exec, monkeypatch):
    """Run real argv and reclaim; replace only the privileged worker transport."""
    root = Path(live_exec.state.root)
    monkeypatch.setattr(format_worker, "get_identities", lambda: SimpleNamespace(
        mimir_uid=os.getuid(), worklink_gid=os.getgid(),
    ))
    reclaims = []

    async def transport(argv, capability, env, projections, **options):
        capability.verify(root)
        mode = root.stat().st_mode
        format_worker.validate_format_checkout(capability._fd, {
            "device": capability.device, "inode": capability.inode, "issue": 7, "attempt": 1,
            "op": "launch_repo_exec",
        })
        timed_out = False
        try:
            completed = await asyncio.to_thread(
                subprocess.run, argv, cwd=root, env=env, capture_output=True,
                check=False, timeout=options["timeout_s"],
            )
            code, stdout, stderr = completed.returncode, completed.stdout, completed.stderr
        except subprocess.TimeoutExpired as exc:
            timed_out = True
            code, stdout, stderr = -9, exc.stdout or b"", exc.stderr or b""
        finally:
            format_worker.reclaim_format_checkout(capability._fd, mode)
            reclaims.append(True)
        return contained_execution.CollectedExecutionResult(
            code, stdout, stderr, timed_out, False, 0, 0, True,
        )

    monkeypatch.setattr(repository, "execute_contained", transport)
    return reclaims


@pytest.mark.parametrize("live_exec", ["merge"], indirect=True)
@pytest.mark.parametrize("outcome", ["success", "failure", "timeout", "executor_error", "cancelled"])
@pytest.mark.asyncio
async def test_repo_exec_reclaim_refresh_allows_merge_abort(live_exec, reclaiming_exec, monkeypatch, outcome):
    live = live_exec
    root = Path(live.state.root)
    head = _git(root, "rev-parse", "HEAD")
    with pytest.raises(ToolException, match="merge_conflict"):
        repository.repo_merge.func("owner/repo", 7, runtime=live.runtime)
    assert (root / "merged.txt").read_text() == "merged from main\n"
    before = (root / "merged.txt").stat()
    # Cross Git/filesystems' coarse ctime granularity so even a fast successful
    # command reliably invalidates the index stats, not just the timeout case.
    await asyncio.sleep(1.1)
    code = (
        "from pathlib import Path; import sys, time; "
        "Path('tracked.txt').write_text('resolved\\n'); "
        "Path('tracked.txt').chmod(0o666); "
        + ("time.sleep(60)" if outcome == "timeout" else
           f"sys.exit({101 if outcome == 'failure' else 0})")
    )
    if outcome in {"executor_error", "cancelled"}:
        class ExecutorError(Exception):
            pass

        error = asyncio.CancelledError() if outcome == "cancelled" else ExecutorError("executor protocol error")
        transport = repository.execute_contained

        async def raising_transport(*args, **kwargs):
            await transport(*args, **kwargs)
            assert reclaiming_exec == [True]
            raise error

        monkeypatch.setattr(repository, "execute_contained", raising_transport)
        with pytest.raises(type(error)) as caught:
            await invoke(live, ("python3", "-c", code), 60)
        assert caught.value is error
    else:
        result = await invoke(live, ("python3", "-c", code), 1 if outcome == "timeout" else 60)
        assert result["ok"] is (outcome == "success")
        assert result["timed_out"] is (outcome == "timeout")
        if outcome == "failure":
            assert result["returncode"] == 101
    assert reclaiming_exec == [True]
    assert (root / "tracked.txt").read_text() == "resolved\n"
    assert (root / "merged.txt").stat().st_ctime_ns != before.st_ctime_ns
    for name in ("tracked.txt", "merged.txt", "untouched.txt"):
        observed = (root / name).stat()
        assert (observed.st_uid, observed.st_gid) == (os.getuid(), os.getgid())
        assert observed.st_mode & 0o7777 == 0o660
    # Do not run status/diff here: their own refresh could mask the regression.
    assert repository.repo_merge_abort.func("owner/repo", 7, runtime=live.runtime)["ok"]
    assert _git(root, "rev-parse", "HEAD") == head
    assert _git(root, "status", "--porcelain") == ""
    assert (root / "tracked.txt").read_text() == "pull request\n"
    assert (root / "merged.txt").read_text() == "original base\n"
    assert not (root / ".git/MERGE_HEAD").exists()


@pytest.mark.parametrize("live_exec", ["merge"], indirect=True)
def test_merge_abort_refresh_after_worker_identical_rewrite(live_exec, monkeypatch):
    live = live_exec
    root = Path(live.state.root)
    with pytest.raises(ToolException, match="merge_conflict"):
        repository.repo_merge.func("owner/repo", 7, runtime=live.runtime)
    original_head = _git(root, "rev-parse", "ORIG_HEAD")
    (root / "tracked.txt").write_text("preliminary resolution\n")
    merged = root / "merged.txt"
    content = merged.read_bytes()
    before = merged.stat()
    fd = os.open(merged, os.O_RDWR)
    # Use a distinct worker uid where privileged tests permit it. Unprivileged
    # hosts still exercise a real child write and deterministic stat invalidation.
    worker_uid = 65534 if os.geteuid() == 0 else os.getuid()
    try:
        worker = subprocess.run(
            (str(Path(sys.executable).resolve()), "-c",
             "import os, sys; fd = int(sys.argv[1]); "
             "data = os.read(fd, 4096); os.lseek(fd, 0, 0); "
             "os.write(fd, data); os.ftruncate(fd, len(data)); print(os.getuid())",
             str(fd)),
            pass_fds=(fd,), cwd="/", user=worker_uid, capture_output=True, text=True,
        )
    finally:
        os.close(fd)
    assert worker.returncode == 0, worker.stderr
    assert int(worker.stdout) == worker_uid
    # Ownership normalization can invalidate stats after the exec-side refresh.
    # Force an mtime difference without sleeps/coarse filesystem timestamp races.
    os.utime(merged, ns=(before.st_atime_ns, before.st_mtime_ns + 2_000_000_000))
    assert merged.read_bytes() == content
    # No status/diff or repo_exec refresh between the rewrite and the abort.
    assert repository.repo_merge_abort.func("owner/repo", 7, runtime=live.runtime)["ok"]
    assert _git(root, "rev-parse", "HEAD") == original_head
    assert _git(root, "status", "--porcelain") == ""
    assert (root / "tracked.txt").read_text() == "pull request\n"
    assert merged.read_text() == "original base\n"
    assert not (root / ".git/MERGE_HEAD").exists()
    assert live.state.interrupted_operation is None
    assert live.state.conflict_merge is None
    assert_lease_attested(live.runtime.context, live.scope, live.state.checkout_lease)
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "next-turn")
    resumed, notices = repository.acquire_pr_checkout_lease(
        live.scope, owner=live.scope.principal,
        lease_root=live.state.checkout_lease.lease_root, review_state=RepoReviewState(live.scope),
    )
    assert resumed.path == root
    assert resumed.interrupted_operation is None
    assert not notices


@pytest.mark.parametrize("live_exec", ["merge"], indirect=True)
@pytest.mark.parametrize("edited_path", ["merged.txt", "untouched.txt"])
def test_merge_abort_refresh_preserves_real_edits(live_exec, edited_path):
    live = live_exec
    root = Path(live.state.root)
    with pytest.raises(ToolException, match="merge_conflict"):
        repository.repo_merge.func("owner/repo", 7, runtime=live.runtime)
    receipt = live.state.interrupted_operation
    (root / "tracked.txt").write_text("preliminary resolution\n")
    (root / edited_path).write_text("real uncommitted work\n")
    (root / "untracked.txt").write_text("unrelated untracked work\n")
    staged = _git(root, "ls-files", "--stage", "-z")
    if edited_path == "merged.txt":
        with pytest.raises(ToolException, match="not uptodate"):
            repository.repo_merge_abort.func("owner/repo", 7, runtime=live.runtime)
        assert live.state.interrupted_operation is receipt
        assert (root / ".git/MERGE_HEAD").exists()
        assert (root / "tracked.txt").read_text() == "preliminary resolution\n"
        # A failed refresh/abort must not stage the content edit.
        assert _git(root, "ls-files", "--stage", "-z") == staged
    else:
        assert repository.repo_merge_abort.func("owner/repo", 7, runtime=live.runtime)["ok"]
        assert not (root / ".git/MERGE_HEAD").exists()
        assert (root / "tracked.txt").read_text() == "pull request\n"
    assert (root / edited_path).read_text() == "real uncommitted work\n"
    assert (root / "untracked.txt").read_text() == "unrelated untracked work\n"
    assert _git(root, "rev-parse", "HEAD") == live.scope.observed_head_sha


@pytest.mark.parametrize("operation", ["repo_merge", "repo_restore_file", "repo_delete_paths"])
def test_controller_index_refresh_after_writes(live_exec, monkeypatch, operation):
    live = live_exec
    root = Path(live.state.root)
    original = repository.RepoGitTools._raw
    calls = []

    def raw(self, arguments, **kwargs):
        calls.append(arguments)
        return original(self, arguments, **kwargs)

    monkeypatch.setattr(repository.RepoGitTools, "_raw", raw)
    if operation == "repo_restore_file":
        result = repository.repo_restore_file.func(
            "owner/repo", 7, live.scope.observed_head_sha, "tracked.txt", "tracked.txt",
            runtime=live.runtime,
        )
        assert result["bytes"] == len(b"pull request\n")
        # diff-files does not implicitly refresh, unlike porcelain status.
        assert _git(root, "diff-files", "--name-only") == ""
    elif operation == "repo_delete_paths":
        assert repository.repo_delete_paths.func(
            "owner/repo", 7, ("tracked.txt",), runtime=live.runtime,
        )["ok"]
        assert calls.index(("update-index", "-q", "--refresh")) < next(
            i for i, args in enumerate(calls) if args[0] == "rm"
        )
    else:
        assert repository.repo_merge.func("owner/repo", 7, runtime=live.runtime)["ok"]
        assert calls.index(("update-index", "-q", "--refresh")) < next(
            i for i, args in enumerate(calls) if "merge" in args
        )
    assert calls.count(("update-index", "-q", "--refresh")) == 1


@pytest.mark.parametrize("live_exec", ["merge"], indirect=True)
@pytest.mark.parametrize("operation", ["repo_merge_abort", "repo_merge", "repo_restore_file", "repo_delete_paths"])
@pytest.mark.parametrize("failure", ["exit", "timeout", "output_limit"])
def test_controller_index_refresh_fails_closed(live_exec, monkeypatch, operation, failure):
    live = live_exec
    root = Path(live.state.root)
    if operation == "repo_merge_abort":
        with pytest.raises(ToolException, match="merge_conflict"):
            repository.repo_merge.func("owner/repo", 7, runtime=live.runtime)
    original = repository.RepoGitTools._raw
    mutations = []

    def raw(self, arguments, **kwargs):
        if arguments == ("update-index", "-q", "--refresh"):
            return repository.GitProcessResult(
                128 if failure == "exit" else 0, "", "",
                timed_out=failure == "timeout", output_limited=failure == "output_limit",
            )
        if "merge" in arguments or arguments[0] == "rm":
            mutations.append(arguments)
        return original(self, arguments, **kwargs)

    monkeypatch.setattr(repository.RepoGitTools, "_raw", raw)
    args = {
        "repo_merge_abort": (), "repo_merge": (),
        "repo_restore_file": (live.scope.observed_head_sha, "tracked.txt", "tracked.txt"),
        "repo_delete_paths": (("tracked.txt",),),
    }[operation]
    with pytest.raises(ToolException, match="index_refresh_failed"):
        getattr(repository, operation).func("owner/repo", 7, *args, runtime=live.runtime)
    assert not mutations
    if operation == "repo_merge_abort":
        assert (root / ".git/MERGE_HEAD").exists()
        assert live.state.interrupted_operation is not None


@pytest.mark.asyncio
async def test_repo_exec_reclaim_reports_only_content_changes(live_exec, reclaiming_exec):
    live = live_exec
    root = Path(live.state.root)
    index = _git(root, "write-tree")
    code = "from pathlib import Path; Path('tracked.txt').write_text('regenerated\\n')"
    assert (await invoke(live, ("python3", "-c", code)))["ok"]
    assert reclaiming_exec == [True]
    assert _git(root, "write-tree") == index  # Refresh must not stage edits.
    status = repository.repo_status.func("owner/repo", 7, runtime=live.runtime)
    records = status["stdout"].split("\0")
    assert [record.rsplit(" ", 1)[-1] for record in records if record] == ["tracked.txt"]
    diff = repository.repo_diff.func("owner/repo", 7, runtime=live.runtime)
    assert [line for line in diff["stdout"].splitlines() if line.startswith("diff --git ")] == [
        "diff --git a/tracked.txt b/tracked.txt",
    ]
    assert "+regenerated" in diff["stdout"]
    assert (root / "untouched.txt").read_text() == "untouched\n"


@pytest.mark.parametrize("exit_code", [0, 101])
@pytest.mark.asyncio
async def test_repo_exec_prepares_lease_root_and_preserves_ignored_target(live_exec, monkeypatch, exit_code):
    live = live_exec
    root = Path(live.state.root)
    root.chmod(0o755)  # The deployed lease layout, not an already writable build checkout.
    controller_uid, worker_gid = os.getuid(), os.getgid()
    monkeypatch.setattr(format_worker, "get_identities", lambda: SimpleNamespace(
        mimir_uid=controller_uid, worklink_gid=worker_gid,
    ))
    index = _git(root, "write-tree")
    home_before = {
        path: (path.stat().st_uid, path.stat().st_gid, path.stat().st_mode, path.read_bytes())
        for path in live.home.iterdir()
    }
    reclaimed = []

    async def transport(argv, capability, env, projections, **options):
        capability.verify(root)
        assert worker_client.WorkerClient(capability)._launch_op == "launch_repo_exec"
        mode = root.stat().st_mode
        assert mode & 0o7777 == 0o755
        format_worker.validate_format_checkout(capability._fd, {
            "device": capability.device, "inode": capability.inode, "issue": 7, "attempt": 1,
            "op": "launch_repo_exec",
        })
        assert root.stat().st_uid == controller_uid
        assert (root / ".git").stat().st_mode & 0o7777 == 0o755
        try:
            completed = await asyncio.to_thread(
                subprocess.run, argv, cwd=root, env=env, capture_output=True,
                check=False, timeout=options["timeout_s"],
            )
        finally:
            format_worker.reclaim_format_checkout(capability._fd, mode)
            reclaimed.append(True)
        return contained_execution.CollectedExecutionResult(
            completed.returncode, completed.stdout, completed.stderr, False, False, 0, 0, True,
        )

    monkeypatch.setattr(repository, "execute_contained", transport)
    code = f"""
import os
from pathlib import Path
root = Path('.')
# The transport uses synthetic identities on unprivileged test hosts. Assert the
# worker's group access explicitly so owner access cannot mask missing root prep.
assert root.stat().st_gid == {worker_gid}
assert root.stat().st_mode & 0o7777 == 0o2770
os.umask(0o077)
Path('.probe').write_text('probe')
Path('.probe').unlink()
Path('.probe-dir').mkdir()
Path('.probe-dir').rmdir()
Path('target').mkdir()
Path('target/x').write_text('compiled')
for path in (Path('target'), Path('target/x')):
    assert path.stat().st_gid == {worker_gid}
    assert not path.stat().st_mode & 0o002
Path('tracked.txt').write_text('regenerated\\n')
raise SystemExit({exit_code})
"""
    result = await invoke(live, ("python3", "-c", code))
    assert result["returncode"] == exit_code, result["stderr"]
    assert result["ok"] is (exit_code == 0)
    assert reclaimed == [True]
    assert root.stat().st_mode & 0o7777 == 0o755
    assert (root.stat().st_uid, root.stat().st_gid) == (controller_uid, worker_gid)
    assert (root / "target/x").read_text() == "compiled"
    for path, mode in ((root / "target", 0o2770), (root / "target/x", 0o600)):
        observed = path.stat()
        assert (observed.st_uid, observed.st_gid) == (controller_uid, worker_gid)
        assert observed.st_mode & 0o7777 == mode
    assert not (root / ".probe").exists() and not (root / ".probe-dir").exists()
    assert _git(root, "write-tree") == index  # Reclaim/refresh must never stage outputs.
    assert _git(root, "check-ignore", "target/x") == "target/x"
    status = repository.repo_status.func("owner/repo", 7, runtime=live.runtime)
    assert [record.rsplit(" ", 1)[-1] for record in status["stdout"].split("\0") if record] == [
        "tracked.txt",
    ]
    assert repository.repo_commit.func(
        "owner/repo", 7, ("tracked.txt",), "regenerate fixtures", runtime=live.runtime,
    )["ok"]
    assert _git(root, "ls-files", "--", "target") == ""
    assert _git(root, "status", "--porcelain") == ""
    assert (root / "target/x").read_text() == "compiled"
    # The legacy write-admission fence keeps the protected PR-control ledger
    # under the controller home (#2379); nothing else in the home changes.
    control = pr_ownership.pr_control_directory(live.home)
    assert {
        path: (path.stat().st_uid, path.stat().st_gid, path.stat().st_mode, path.read_bytes())
        for path in live.home.iterdir() if path != control.parent.parent
    } == home_before
    assert control.parent.parent not in home_before
    assert all(path in control.parents or path == control or control in path.parents
               for path in control.parent.parent.rglob("*"))


@pytest.mark.parametrize("anchor", format_worker._PROJECT_BUILD_DIRECTORIES)
def test_repo_exec_consecutive_sandboxed_copies_preserve_build_ownership(
    live_exec, tmp_path, monkeypatch, real_landlock, anchor,
):
    root = Path(live_exec.state.root)
    identities = SimpleNamespace(mimir_uid=os.getuid(), worklink_gid=os.getgid())
    monkeypatch.setattr(format_worker, "get_identities", lambda: identities)
    # Exercise real normalization and Landlock on unprivileged hosts too. Record
    # ownership transfers so equal synthetic controller/worker uids cannot hide
    # an accidental reclaim of the outputs.
    transferred = []
    fchown = os.fchown

    def record_chown(fd, uid, gid):
        transferred.append((os.fstat(fd).st_ino, uid, gid))
        fchown(fd, uid, gid)

    monkeypatch.setattr(format_worker.os, "fchown", record_chown)
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    observed = os.fstat(fd)
    request = dict(device=observed.st_dev, inode=observed.st_ino, issue=7, attempt=1, op="launch_repo_exec")
    code = """
import ctypes, os, shutil, sys
from pathlib import Path
from mimir_cultivate.worklink.format_worker import restrict_pr_execution
root, home = map(Path, sys.argv[1:3])
anchor, run = sys.argv[3:5]
assert ctypes.CDLL(None).prctl(38, 1, 0, 0, 0) == 0
fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
restrict_pr_execution(fd, home, {})
os.close(fd)
os.chdir(root)
os.umask(0o007)
output = Path(anchor) / 'out/include/header.h'
output.parent.mkdir(parents=True, exist_ok=True)
assert output.exists() is (run == '2')
Path('tracked.txt').write_text('run ' + run)
Path('tracked.txt').chmod(0o644)
shutil.copy('tracked.txt', output)
assert output.read_text() == 'run ' + run
"""
    try:
        for run in (1, 2):
            transferred.clear()
            format_worker.validate_format_checkout(fd, request)
            home = tmp_path / f"copy-home-{run}"
            home.mkdir()
            result = subprocess.run(
                [sys.executable, "-c", code, str(root), str(home), anchor, str(run)],
                capture_output=True, text=True,
            )
            assert result.returncode == 0, result.stderr
            output = root / anchor / "out/include/header.h"
            inode = output.stat().st_ino
            format_worker.reclaim_format_checkout(fd, observed.st_mode)
            # Includes the pre-launch normalization on run 2, not just reclaim.
            output_inodes = {path.stat().st_ino for path in (root / anchor).rglob("*")}
            output_inodes.add((root / anchor).stat().st_ino)
            assert not output_inodes.intersection(item[0] for item in transferred)
            assert output.stat().st_ino == inode
            assert stat.S_IMODE(output.stat().st_mode) == 0o644
            assert output.read_text() == f"run {run}"
            source = (root / "tracked.txt").stat()
            assert (source.st_ino, identities.mimir_uid, identities.worklink_gid) in transferred
            assert source.st_uid == identities.mimir_uid
            assert stat.S_IMODE(source.st_mode) == 0o660
            assert stat.S_IMODE((root / ".git").stat().st_mode) == 0o700
    finally:
        os.close(fd)


@pytest.mark.parametrize("anchor", format_worker._PROJECT_BUILD_DIRECTORIES)
def test_repo_exec_validate_heals_private_anchor_without_touching_contents(live_exec, monkeypatch, anchor):
    root = Path(live_exec.state.root)
    identities = SimpleNamespace(mimir_uid=os.getuid(), worklink_gid=os.getgid())
    monkeypatch.setattr(format_worker, "get_identities", lambda: identities)
    output = root / anchor
    output.mkdir()
    output.chmod(0o2700)
    child = output / "worker-owned"
    child.write_text("compiled\n")
    child.chmod(0o600)
    before = child.stat()
    owner = output.stat().st_uid
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        observed = os.fstat(fd)
        format_worker.validate_format_checkout(fd, dict(
            device=observed.st_dev, inode=observed.st_ino, issue=7, attempt=1, op="launch_repo_exec",
        ))
    finally:
        os.close(fd)
    assert stat.S_IMODE(output.stat().st_mode) == 0o2770
    assert (output.stat().st_uid, output.stat().st_gid) == (owner, identities.worklink_gid)
    assert child.stat() == before


@pytest.mark.parametrize("anchor", format_worker._PROJECT_BUILD_DIRECTORIES)
@pytest.mark.parametrize("group_matches", [False, True], ids=["repair-group", "keep-group"])
def test_repo_exec_private_anchor_group_repair_preserves_owner_and_contents(
    tmp_path, monkeypatch, anchor, group_matches,
):
    output = tmp_path / anchor
    output.mkdir()
    output.chmod(0o2700)
    child = output / "worker-owned"
    child.write_bytes(b"compiled\n")
    child.chmod(0o600)
    child_before = child.stat()
    anchor_before = output.stat()
    worklink_gid = anchor_before.st_gid if group_matches else anchor_before.st_gid + 1
    identities = SimpleNamespace(mimir_uid=os.getuid(), worklink_gid=worklink_gid)
    monkeypatch.setattr(format_worker, "get_identities", lambda: identities)
    anchor_fds = []

    def record_fchown(fd, uid, gid):
        observed = os.fstat(fd)
        assert (observed.st_dev, observed.st_ino) == (
            anchor_before.st_dev, anchor_before.st_ino,
        )
        anchor_fds.append(fd)

    # Record rather than perform the ownership change: a synthetic mismatching
    # group exercises the repair branch without requiring privileged chown.
    fchown = Mock(side_effect=record_fchown)
    monkeypatch.setattr(format_worker.os, "fchown", fchown)
    fd = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        format_worker._live_checkout_exclusions(fd)
    finally:
        os.close(fd)

    if group_matches:
        fchown.assert_not_called()
    else:
        assert len(anchor_fds) == 1
        fchown.assert_called_once_with(anchor_fds[0], -1, worklink_gid)
    assert output.stat().st_uid == anchor_before.st_uid
    assert stat.S_IMODE(output.stat().st_mode) == 0o2770
    assert child.stat() == child_before
    assert child.read_bytes() == b"compiled\n"
    assert list(output.iterdir()) == [child]


@pytest.mark.parametrize("anchor", format_worker._PROJECT_BUILD_DIRECTORIES)
@pytest.mark.asyncio
async def test_repo_test_snapshot_after_sandboxed_in_lease_build(
    live_exec, tmp_path, monkeypatch, real_landlock, anchor,
):
    live = live_exec
    root = Path(live.state.root)
    (root / ".gitignore").write_text("/target/\n/node_modules/\n")
    identities = SimpleNamespace(mimir_uid=os.getuid(), worklink_gid=os.getgid())
    monkeypatch.setattr(format_worker, "get_identities", lambda: identities)
    home = tmp_path / "build-home"
    home.mkdir()
    code = """
import ctypes, os, sys
from pathlib import Path
from mimir_cultivate.worklink.format_worker import restrict_pr_execution
root, home = map(Path, sys.argv[1:3])
assert ctypes.CDLL(None).prctl(38, 1, 0, 0, 0) == 0
fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
os.umask(0o002)
restrict_pr_execution(fd, home, {})
os.close(fd)
os.chdir(root)
anchor = Path(sys.argv[3])
assert anchor.stat().st_mode & 0o7777 == 0o2770
(anchor / 'x').write_text('SERVICE_TOKEN=cargo-build-artifact\\n')
"""
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        observed = os.fstat(fd)
        format_worker.validate_format_checkout(fd, dict(
            device=observed.st_dev, inode=observed.st_ino, issue=7, attempt=1, op="launch_repo_exec",
        ))
        completed = subprocess.run(
            [sys.executable, "-c", code, str(root), str(home), anchor],
            capture_output=True, text=True,
        )
        assert completed.returncode == 0, completed.stderr
        format_worker.reclaim_format_checkout(fd, observed.st_mode)
    finally:
        os.close(fd)
    assert stat.S_IMODE((root / anchor).stat().st_mode) == 0o2770
    assert (root / anchor / "x").read_text().startswith("SERVICE_TOKEN=")

    # Run the real snapshot through RepoProjectTests; only the privileged
    # capability issuance/transport is replaced on unprivileged test hosts.
    from mimir.contained_snapshot import create_git_snapshot
    destination = tmp_path / "test-snapshot"

    def checkout(source, **kwargs):
        kwargs.pop("scope_id")
        kwargs.pop("pr_number")
        assert kwargs.pop("shared_execution") is True
        create_git_snapshot(source, destination, scan_tracked_credentials=False, **kwargs)
        return SimpleNamespace(path=destination, close=lambda: None)

    prepared = await repository.RepoProjectTests(live.state, checkout_factory=checkout).prepare()
    try:
        assert (prepared.checkout.path / "tracked.txt").exists()
        assert not (prepared.checkout.path / anchor).exists()
    finally:
        prepared.checkout.close()


@pytest.mark.parametrize("stage", ["validate", "reclaim"])
@pytest.mark.parametrize("anchor", format_worker._PROJECT_BUILD_DIRECTORIES)
@pytest.mark.parametrize("unsafe", ["git_symlink", "outside_symlink", "dangling_symlink", "file", "fifo"])
def test_repo_exec_normalization_refuses_unsafe_build_anchor(
    live_exec, tmp_path, monkeypatch, stage, anchor, unsafe,
):
    root = Path(live_exec.state.root)
    monkeypatch.setattr(format_worker, "get_identities", lambda: SimpleNamespace(
        mimir_uid=os.getuid(), worklink_gid=os.getgid(),
    ))
    outside = tmp_path / "outside"
    outside.mkdir()
    sentinel = outside / "sentinel"
    sentinel.write_text("unchanged")
    sentinel.chmod(0o644)
    before = sentinel.stat()
    path = root / anchor
    if unsafe.endswith("symlink"):
        target = {
            "git_symlink": root / ".git",
            "outside_symlink": outside,
            "dangling_symlink": outside / "missing",
        }[unsafe]
        path.symlink_to(target, target_is_directory=True)
    elif unsafe == "fifo":
        os.mkfifo(path)
    else:
        path.write_text("not a directory")
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        observed = os.fstat(fd)
        with pytest.raises((OSError, RuntimeError)):
            if stage == "validate":
                format_worker.validate_format_checkout(fd, dict(
                    device=observed.st_dev, inode=observed.st_ino, issue=7, attempt=1,
                ))
            else:
                format_worker.reclaim_format_checkout(fd, observed.st_mode)
        assert sentinel.read_text() == "unchanged"
        after = sentinel.stat()
        assert (after.st_ino, after.st_uid, after.st_gid, after.st_mode) == (
            before.st_ino, before.st_uid, before.st_gid, before.st_mode,
        )
    finally:
        os.close(fd)


def test_repo_exec_normalization_exempts_only_top_level_anchors(live_exec, monkeypatch):
    root = Path(live_exec.state.root)
    monkeypatch.setattr(format_worker, "get_identities", lambda: SimpleNamespace(
        mimir_uid=os.getuid(), worklink_gid=os.getgid(),
    ))
    nested = root / "src/target"
    nested.mkdir(parents=True)
    (nested / "source").write_text("not a build output")
    (nested / "source").chmod(0o600)
    target = root / "target"
    target.mkdir()
    (target / "outside-link").symlink_to(nested / "source")
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        format_worker.reclaim_format_checkout(fd, os.fstat(fd).st_mode)
        assert stat.S_IMODE((nested / "source").stat().st_mode) == 0o660
        assert (target / "outside-link").is_symlink()
    finally:
        os.close(fd)


@pytest.mark.parametrize("failure", ["exit", "timeout", "output_limit"])
@pytest.mark.asyncio
async def test_repo_exec_index_refresh_fails_closed(live_exec, reclaiming_exec, monkeypatch, failure):
    original = repository.RepoGitTools._raw
    refreshes = []

    def raw(self, arguments, **kwargs):
        if arguments == ("update-index", "-q", "--refresh"):
            refreshes.append(True)
            assert reclaiming_exec == [True]  # Refresh only after reclaim.
            return repository.GitProcessResult(
                128 if failure == "exit" else 0, "", "",
                timed_out=failure == "timeout", output_limited=failure == "output_limit",
            )
        return original(self, arguments, **kwargs)

    monkeypatch.setattr(repository.RepoGitTools, "_raw", raw)
    with pytest.raises(ToolPolicyRefusal, match="exec_index_refresh_failed"):
        await invoke(live_exec)
    assert refreshes == [True]


@pytest.mark.parametrize("cancelled", [False, True])
@pytest.mark.asyncio
async def test_repo_exec_refresh_failure_preserves_execution_exception(
    live_exec, reclaiming_exec, monkeypatch, cancelled,
):
    class ExecutorError(Exception):
        pass

    error = asyncio.CancelledError() if cancelled else ExecutorError("executor protocol error")
    transport = repository.execute_contained

    async def raising_transport(*args, **kwargs):
        await transport(*args, **kwargs)
        raise error

    original = repository.RepoGitTools._raw
    refreshes = []

    def raw(self, arguments, **kwargs):
        if arguments == ("update-index", "-q", "--refresh"):
            assert reclaiming_exec == [True]
            refreshes.append(True)
            return repository.GitProcessResult(128, "", "")
        return original(self, arguments, **kwargs)

    monkeypatch.setattr(repository, "execute_contained", raising_transport)
    monkeypatch.setattr(repository.RepoGitTools, "_raw", raw)
    with pytest.raises(type(error)) as caught:
        await invoke(live_exec)
    assert caught.value is error
    assert isinstance(caught.value.__cause__, repository.GitRefusal)
    assert caught.value.__cause__.code == "exec_index_refresh_failed"
    assert refreshes == [True]


@pytest.mark.asyncio
async def test_repo_exec_generator_rewrites_and_creates_then_status_diff_commit(live_exec, monkeypatch):
    live = live_exec
    root = Path(live.state.root)
    monkeypatch.setenv("GH_TOKEN", "ghp_" + "a" * 36)
    monkeypatch.setenv("GITHUB_TOKEN", "github_pat_" + "b" * 40)
    monkeypatch.setenv("OPENCODE_CONFIG", str(live.home / "opencode.json"))
    monkeypatch.setattr(format_worker, "get_identities", lambda: SimpleNamespace(
        mimir_uid=os.getuid(), worklink_gid=os.getgid(),
    ))
    events = []

    async def event(name, **fields):
        events.append((name, fields))

    monkeypatch.setattr(repository, "safe_log_event", event)

    async def transport(argv, capability, env, projections, **options):
        capability.verify(root)
        assert worker_client.WorkerClient(capability)._launch_op == "launch_repo_exec"
        assert projections == () and options["retirement"] == "contained_process_tree"
        assert options["timeout_s"] == 60
        assert env["PYTEST_ADDOPTS"] == "" and env["MIMIR_HEAVY_LOCK_HELD"] == "1"
        assert not {"GH_TOKEN", "GITHUB_TOKEN", "MIMIR_HOME", "HOME", "OPENCODE_CONFIG"} & env.keys()
        mode = root.stat().st_mode
        format_worker.validate_format_checkout(capability._fd, {
            "device": capability.device, "inode": capability.inode, "issue": 7, "attempt": 1,
        })
        assert (root / "tracked.txt").stat().st_mode & 0o020
        assert root.stat().st_mode & 0o2000
        home = root.parent / "worker-home"
        home.mkdir()
        try:
            completed = await asyncio.to_thread(
                subprocess.run, argv, cwd=root, env={**env, "HOME": str(home)},
                capture_output=True, check=False,
            )
        finally:
            format_worker.reclaim_format_checkout(capability._fd, mode)
        return contained_execution.CollectedExecutionResult(
            completed.returncode, completed.stdout, completed.stderr, False, False, 0, 0, True,
        )

    monkeypatch.setattr(repository, "execute_contained", transport)
    code = (
        "import os; from pathlib import Path; "
        "assert not any(k in os.environ for k in "
        "['GH_TOKEN','GITHUB_TOKEN','MIMIR_HOME','OPENCODE_CONFIG']); "
        "Path('tracked.txt').write_text('regenerated\\n'); "
        "Path('generated').mkdir(mode=0o700); "
        "Path('generated/new.json').write_text('{}\\n'); "
        "Path('generated/new.json').chmod(0o600)"
    )
    result = await invoke(live, ("python3", "-c", code), heavy=True)
    assert result["ok"]
    assert (live.source / "tracked.txt").read_text() == "pull request\n"
    status = repository.repo_status.func("owner/repo", 7, runtime=live.runtime)
    assert all(name in status["stdout"] for name in ("tracked.txt", "generated/new.json"))
    diff = repository.repo_diff.func("owner/repo", 7, runtime=live.runtime)
    assert "regenerated" in diff["stdout"]
    for path in (root / "tracked.txt", root / "generated/new.json"):
        assert path.stat().st_uid == os.getuid()
        assert os.access(path, os.R_OK | os.W_OK)
    assert (root / "generated/new.json").stat().st_mode & 0o060 == 0o060
    assert (root / "generated").stat().st_mode & 0o070 == 0o070
    paths = ("tracked.txt", "generated/new.json")
    assert repository.repo_commit.func("owner/repo", 7, paths, "regenerate fixtures", runtime=live.runtime)["ok"]
    assert _git(root, "status", "--porcelain") == ""
    assert events[0][0] == "repo_exec"
    assert events[0][1]["argv"] == ["python3", "-c", code]
    assert events[0][1]["exit_code"] == 0 and events[0][1]["duration_s"] >= 0


@pytest.mark.parametrize("guard", [
    "tainted", "synthesis", "service_synthesis", "write", "heartbeat", "nonce", "lease", "scope",
    "no_grants", "author", "pending", "readonly", "controller_path",
])
@pytest.mark.asyncio
async def test_repo_exec_refuses_before_launch(live_exec, monkeypatch, guard):
    live = live_exec
    context = live.runtime.context
    grants = context.scoped_pr_grants
    key = ("cultivate", live.scope.scope_id)
    expected = "scope_action_denied"
    argv = ("true",)
    if guard == "tainted":
        from mimir.models import InformationFlowState, SourceLabel
        labels = context.ifc_labels.with_source(SourceLabel(
            principal="outsider", domain="web", resource_id="untrusted", bridge_instance="web",
            sensitivity="public", integrity="untrusted", integrity_effect="active_ingest",
        ))
        ifc = InformationFlowState(labels=labels)
        ifc.pr_checkout_author_trust[live.scope.scope_id] = True
        context = replace(context, ifc_labels=labels, ifc_state=ifc, enforcement_enabled=False)
        expected = "untrusted active ingest"
    elif guard == "synthesis":
        context = replace(context, trigger="saga_session_end")
        expected = "synthesis"
    elif guard == "service_synthesis":
        context = replace(context, service_authority=SimpleNamespace(canonical="synthesis"))
        expected = "synthesis"
    elif guard in {"write", "heartbeat"}:
        grants._follow[key].pop(RepoPRAction.WRITE.value)
        if guard == "heartbeat":
            context = replace(context, trigger="scheduled_tick", is_service=True)
    elif guard in {"nonce", "lease", "scope"}:
        grant = grants._follow[key][RepoPRAction.WRITE.value]
        changes = {"turn_nonce": "other"} if guard == "nonce" else (
            {"lease_identity": ("other", "other")} if guard == "lease" else {"scope_id": "other"})
        grants._follow[key][RepoPRAction.WRITE.value] = replace(grant, **changes)
    elif guard == "no_grants":
        context = replace(context, scoped_pr_grants=None)
    elif guard == "author":
        context.ifc_state.pr_checkout_author_trust.clear()
        expected = "no_author_trust"
    elif guard == "pending":
        monkeypatch.setattr(repository.RepoGitTools, "_has_in_progress_merge_or_rebase", lambda _: True)
        expected = "exec_git_operation_pending"
    elif guard == "readonly":
        path = live.home / "repositories.yaml"
        path.write_text(path.read_text().replace("mode: rw", "mode: ro"))
        expected = "exec_not_configured"
    else:
        argv = ("true", str(live.home))
        expected = "exec_config_invalid"
    live.runtime.context = context

    async def forbidden(*args, **kwargs):
        pytest.fail("denied execution reached worker")

    @asynccontextmanager
    async def forbidden_admission(env):
        pytest.fail("denied turn reached job admission")
        yield

    monkeypatch.setattr(jobs, "repository_job_admission", forbidden_admission)
    monkeypatch.setattr(repository, "execute_contained", forbidden)
    with pytest.raises(ToolPolicyRefusal, match=expected):
        await invoke(live, argv, heavy=True)


@pytest.mark.parametrize("argv,timeout", [
    ("echo bad", 1), ((), 1), (("",), 1), (("echo", "\0"), 1),
    (("true",) * 1025, 1),
    (("echo", "x" * 32768), 1), (("true",), 0), (("true",), float("nan")),
    (("true",), float("inf")), (("true",), True),
])
@pytest.mark.asyncio
async def test_repo_exec_invalid_input(live_exec, argv, timeout):
    with pytest.raises(ToolPolicyRefusal, match="exec_invalid"):
        await invoke(live_exec, argv, timeout)


@pytest.mark.parametrize("kind", ["timeout", "overflow"])
@pytest.mark.asyncio
async def test_repo_exec_timeout_capture_and_redaction(live_exec, monkeypatch, kind):
    from tests.test_contained_execution import Client, install_client
    token = "opaque-bot-credential-abcdef0123456789"
    monkeypatch.setenv("GH_TOKEN", token)
    monkeypatch.setattr(repository, "_CAPTURE_BYTES", 20000)
    client = Client((token + "\n" + "x" * (100 if kind == "timeout" else 30000)).encode(),
                    b"partial" if kind == "timeout" else (token + "e" * 30000).encode(),
                    immediate=kind != "timeout")
    install_client(monkeypatch, client)
    result = await invoke(live_exec, ("true",), .01 if kind == "timeout" else 100000)
    assert not result["ok"]
    assert result["timed_out"] is (kind == "timeout")
    assert result["output_overflow"] is (kind == "overflow")
    assert token not in result["stdout"] and "<redacted>" in result["stdout"]
    assert token not in result["stderr"]
    assert len(result["stdout"]) <= repository._RETURN_STDOUT_CHARS
    assert len(result["stderr"]) <= repository._RETURN_STDERR_CHARS
    assert client.cancelled
    assert client.launched[0]["timeout_s"] == (.01 if kind == "timeout" else 60)
    assert client.launched[0]["stdout_sink"].limit == 20000


def test_repo_exec_policy_registration():
    policy = load_plugins(enable="cultivate").policy
    declaration = policy.tools["repo_exec"]
    assert declaration.typed_action == RepoPRAction.TEST
    assert {"repo_actions", "tainted_writes", "standing_review"} <= declaration.memberships
    assert "retained_repo_tools" not in declaration.memberships
    assert declaration.writes_code_or_state and declaration.tier == "code-execution"
    assert "repo_exec" in {tool.name for tool in repository.REPO_TOOLS}
    assert repository.repo_exec.args["heavy"]["default"] is False
    for guidance in ('["bash", "-lc", "<script>"]', "heavy=True", "repo_commit/repo_push", "merge"):
        assert guidance in repository.repo_exec.description
    for skill in ("github-poller", "github-ci-watch"):
        path = Path(repository.__file__).parent / "defaults/skills" / skill / "pollers.json"
        assert "repo_exec" in json.loads(path.read_text())["pollers"][0]["authority"]["capabilities"]


@pytest.mark.parametrize("live_exec", ["merge"], indirect=True)
@pytest.mark.parametrize("proof", ["own", "foreign", "nonce", "lease", "base", "rebase"])
@pytest.mark.asyncio
async def test_repo_exec_interrupted_merge_requires_exact_turn_evidence(live_exec, monkeypatch, proof):
    live = live_exec
    git = repository.RepoGitTools(live.state, auth_context=live.runtime.context)
    with pytest.raises(repository.GitRefusal, match="conflict"):
        git.execute(repository.GitMerge())
    evidence = live.state.interrupted_operation
    assert evidence is not None
    if proof == "foreign":
        object.__setattr__(live.state, "interrupted_operation", None)
    elif proof != "own":
        changes = {
            "nonce": {"turn_nonce": "other"},
            "lease": {"lease_identity": ("other", "other")},
            "base": {"observed_base": "f" * 40},
            "rebase": {"kind": "rebase"},
        }[proof]
        object.__setattr__(live.state, "interrupted_operation", replace(evidence, **changes))

    async def run(argv, capability, env, projections, **kwargs):
        (capability.path / "tracked.txt").write_text("resolved\n")
        return contained_execution.CollectedExecutionResult(0, b"", b"", False, False, 0, 0, True)

    monkeypatch.setattr(repository, "execute_contained", run)
    if proof == "own":
        assert (await invoke(live))["ok"]
        assert repository.repo_commit.func(
            "owner/repo", 7, ("tracked.txt",), "resolve merge", runtime=live.runtime,
        )["ok"]
    else:
        with pytest.raises(ToolPolicyRefusal):
            await invoke(live)


@pytest.mark.parametrize("change", ["grant", "taint"])
@pytest.mark.asyncio
async def test_repo_exec_rechecks_authority_after_queue(live_exec, monkeypatch, change):
    live = live_exec

    @asynccontextmanager
    async def admission(env):
        if change == "grant":
            live.runtime.context.scoped_pr_grants._follow.clear()
        else:
            monkeypatch.setattr(type(live.runtime.context.ifc_state),
                                "has_untrusted_active_ingest", lambda _: True)
        yield

    async def forbidden(*args, **kwargs):
        pytest.fail("authority changed during queue but execution proceeded")

    monkeypatch.setattr(jobs, "repository_job_admission", admission)
    monkeypatch.setattr(repository, "execute_contained", forbidden)
    with pytest.raises(ToolPolicyRefusal, match="scope_action_denied"):
        await invoke(live, heavy=True)


@pytest.mark.asyncio
async def test_repo_exec_toolchain_and_sccache_environment(live_exec, monkeypatch):
    live = live_exec
    (live.home / "worklink.yaml").write_text(yaml.safe_dump({
        "backends": {"opencode": {"test_env": {
            "CARGO_HOME": "/opt/rust/cargo", "RUSTUP_HOME": "/opt/rust/rustup",
            "SCCACHE_CACHE_SIZE": "30G",
        }}},
    }))
    monkeypatch.setattr(repository, "_deployment_sccache_env", lambda: {
        "RUSTC_WRAPPER": "/usr/local/bin/sccache", "SCCACHE_DIR": "/shared/sccache",
        "SCCACHE_CACHE_SIZE": "20G",
    })

    async def run(argv, capability, env, projections, **kwargs):
        assert env["CARGO_HOME"] == "/opt/rust/cargo" and env["RUSTUP_HOME"] == "/opt/rust/rustup"
        assert env["SCCACHE_DIR"] == "/shared/sccache"
        assert env["RUSTC_WRAPPER"] == "/usr/local/bin/sccache"
        assert env["SCCACHE_CACHE_SIZE"] == "30G"
        return contained_execution.CollectedExecutionResult(1, b"", b"generator failed", False, False, 0, 0, True)

    monkeypatch.setattr(repository, "execute_contained", run)
    result = await invoke(live, ("tools/generator",))
    assert not result["ok"] and result["returncode"] == 1


@pytest.mark.asyncio
async def test_repo_exec_temp_environment_is_private_per_call(attested_exec, monkeypatch):
    live_exec = attested_exec
    monkeypatch.setenv("TMPDIR", "/controller/tmp")
    monkeypatch.setenv("TMP", "/controller/tmp")
    monkeypatch.setenv("TEMP", "/controller/tmp")
    homes = []

    async def run(argv, capability, env, projections, **kwargs):
        home = Path(env["XDG_CONFIG_HOME"]).parent
        assert env["TMPDIR"] == env["TMP"] == env["TEMP"] == str(home / "tmp")
        assert home == contained_execution._RUNTIME_HOME_ROOT / kwargs["identifier"]
        homes.append(home)
        return contained_execution.CollectedExecutionResult(0, b"", b"", False, False, 0, 0, True)

    monkeypatch.setattr(repository, "execute_contained", run)
    assert (await invoke(live_exec))["ok"]
    assert (await invoke(live_exec))["ok"]
    assert len(set(homes)) == 2


@pytest.mark.parametrize("name", ["target", "node_modules"])
@pytest.mark.parametrize("unsafe", ["git_symlink", "outside_symlink", "file", "world_writable"])
def test_repo_exec_build_anchors_refuse_unsafe_existing_entries(tmp_path, name, unsafe):
    root, home, outside = (tmp_path / part for part in ("lease", "home", "outside"))
    for path in (root, home, outside, root / ".git"):
        path.mkdir()
    anchor = root / name
    if unsafe.endswith("symlink"):
        anchor.symlink_to(root / ".git" if unsafe == "git_symlink" else outside, target_is_directory=True)
    elif unsafe == "file":
        anchor.write_text("not a directory")
    else:
        anchor.mkdir()
        anchor.chmod(0o777)
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        with pytest.raises((OSError, RuntimeError)):
            format_worker._prepare_project_directories(fd, home)
    finally:
        os.close(fd)
    assert list(outside.iterdir()) == []
    assert list((root / ".git").iterdir()) == []


@pytest.mark.skipif(sys.platform != "linux", reason="null device pinning requires Linux O_PATH")
@pytest.mark.parametrize("replacement", ["file", "symlink", "not_character", "major", "minor"])
def test_repo_exec_null_device_refuses_substitutes(tmp_path, monkeypatch, replacement):
    substitute = tmp_path / "null"
    if replacement == "symlink":
        substitute.symlink_to("/dev/null")
    else:
        substitute.touch()
    real_open, real_fstat = os.open, os.fstat
    opened = []

    def open_substitute(path, flags):
        assert path == "/dev/null"
        assert flags == os.O_PATH | os.O_NOFOLLOW
        fd = real_open(substitute, flags)
        opened.append(fd)
        return fd

    def substituted_stat(fd):
        if replacement in {"file", "symlink"}:
            return real_fstat(fd)
        # Keep every other boundary condition valid so each check discriminates.
        return SimpleNamespace(
            st_mode=stat.S_IFREG if replacement == "not_character" else stat.S_IFCHR,
            st_rdev=os.makedev(2 if replacement == "major" else 1, 5 if replacement == "minor" else 3),
        )

    monkeypatch.setattr(format_worker, "os", SimpleNamespace(
        open=open_substitute, fstat=substituted_stat, close=os.close,
        O_PATH=os.O_PATH, O_NOFOLLOW=os.O_NOFOLLOW, major=os.major, minor=os.minor,
    ))
    with pytest.raises(RuntimeError, match="/dev/null character device 1:3"):
        format_worker._open_null_device()
    assert len(opened) == 1
    with pytest.raises(OSError):
        real_fstat(opened[0])


@pytest.mark.parametrize("action", [
    "null_read", "null_write", "null_readwrite", "git_status", "shell", "dev_shm", "external",
])
def test_repo_exec_real_landlock_null_device_is_file_scoped(tmp_path, real_landlock, action):
    root, home = tmp_path / "lease", tmp_path / "home"
    root.mkdir()
    home.mkdir()
    subprocess.run(["git", "init", "-q", str(root)], check=True, capture_output=True)
    outside = tmp_path / "outside"
    outside.write_text("unchanged")
    # Own a DAC-writable location under /dev, without needing mknod or root.
    shared = None
    if action == "dev_shm":
        try:
            shared = tempfile.TemporaryDirectory(prefix="repo-exec-null-", dir="/dev/shm")
        except OSError as exc:
            pytest.skip(f"requires writable /dev/shm for negative control: {exc}")
        denied = Path(shared.name) / "forbidden"
        (denied.parent / "existing").write_text("unchanged")
    else:
        denied = outside
    code = """
import ctypes, os, subprocess, sys
from pathlib import Path
from mimir_cultivate.worklink.format_worker import restrict_pr_execution
root, home, denied = map(Path, sys.argv[1:4])
action = sys.argv[4]
assert ctypes.CDLL(None).prctl(38, 1, 0, 0, 0) == 0
fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
restrict_pr_execution(fd, home, {})
os.close(fd)
os.chdir(root)
if action.startswith('null_'):
    flags = {'null_read': os.O_RDONLY, 'null_write': os.O_WRONLY, 'null_readwrite': os.O_RDWR}[action]
    fd = os.open('/dev/null', flags)
    try:
        if action != 'null_write':
            assert os.read(fd, 1) == b''
        if action != 'null_read':
            assert os.write(fd, b'x') == 1
    finally:
        os.close(fd)
elif action == 'git_status':
    subprocess.run(['git', 'status', '--short'], check=True)
elif action == 'shell':
    subprocess.run(['sh', '-c', 'echo x >/dev/null'], check=True)
else:
    paths = [denied, denied.parent / 'existing'] if action == 'dev_shm' else [denied]
    for path in paths:
        try:
            path.write_text('escaped')
        except PermissionError:
            pass
        else:
            raise AssertionError('project sandbox allowed external write: ' + str(path))
"""
    try:
        result = subprocess.run(
            [sys.executable, "-c", code, str(root), str(home), str(denied), action],
            env=dict(os.environ, HOME=str(home)), capture_output=True, text=True,
        )
        assert result.returncode == 0, result.stderr
        assert outside.read_text() == "unchanged"
        if action == "dev_shm":
            assert not denied.exists()
            assert (denied.parent / "existing").read_text() == "unchanged"
    finally:
        if shared is not None:
            shared.cleanup()


def test_repo_exec_real_landlock_rustup_is_read_only(tmp_path, real_landlock):
    root, home, rustup_home, cargo_home = (
        tmp_path / name for name in ("lease", "home", "rustup", "cargo")
    )
    for directory in (root, home, rustup_home, cargo_home):
        directory.mkdir()
    (root / ".git").mkdir()
    settings = rustup_home / "settings.toml"
    settings.write_text('default_toolchain = "1.99.1"\n')
    toolchain = rustup_home / "toolchains/1.99.1"
    toolchain.mkdir(parents=True)
    analyzer = toolchain / "rust-analyzer"
    analyzer.write_text("#!/bin/sh\nprintf 'provisioned analyzer\\n'\n")
    analyzer.chmod(0o755)

    code = """
import ctypes, os, subprocess, sys
from pathlib import Path
from mimir_cultivate.worklink.format_worker import restrict_pr_execution
from mimir_cultivate.worklink.worker_exec import _validate_environment

root, home, rustup_home, cargo_home = map(Path, sys.argv[1:5])
settings = rustup_home / "settings.toml"
assert os.access(rustup_home, os.W_OK) and os.access(settings, os.W_OK)
env = _validate_environment({
    "RUSTUP_HOME": str(rustup_home), "CARGO_HOME": str(cargo_home), "RUSTUP_AUTO_INSTALL": "1",
})
assert env["RUSTUP_AUTO_INSTALL"] == "0"
assert ctypes.CDLL(None).prctl(38, 1, 0, 0, 0) == 0
fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
restrict_pr_execution(fd, home, env)
os.close(fd)

assert '1.99.1' in settings.read_text()
analyzer = rustup_home / 'toolchains/1.99.1/rust-analyzer'
assert subprocess.check_output([analyzer], text=True) == 'provisioned analyzer\\n'
for path in (settings, rustup_home / 'download'):
    try:
        path.write_text('unexpected write')
    except PermissionError:
        pass
    else:
        raise AssertionError('Rustup home is writable: ' + str(path))
(cargo_home / 'registry-cache').write_text('cached')
(home / 'private').write_text('private')
"""
    result = subprocess.run(
        [sys.executable, "-c", code, str(root), str(home), str(rustup_home), str(cargo_home)],
        capture_output=True, text=True, timeout=30,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("action", [
    "target", "node_modules", "temp", "git_rename", "git_replace", "git_remove",
    "git_write", "git_unlink", "git_rmdir", "system_tmp",
])
def test_repo_exec_real_landlock_build_outputs_and_temp(tmp_path, real_landlock, action):
    if action in {"git_write", "git_unlink"} and os.getuid() == 0:
        pytest.skip("controller-only Git DAC protection requires a non-root worker identity")
    root, home = tmp_path / "lease", tmp_path / "home"
    root.mkdir()
    home.mkdir(mode=0o700)
    git = root / ".git"
    # Directory removal/rename must be denied by Landlock even with writable
    # DAC permissions. Git file writes/unlinks additionally rely on production's
    # controller-owned, worker-non-writable modes; mode 000 models that write
    # denial for a same-uid test worker.
    git.mkdir(mode=0o700)
    if action in {"git_write", "git_unlink"}:
        (git / "HEAD").write_text("protected")
        git.chmod(0o000)
    if action == "git_rmdir":
        (git / "empty").mkdir()
    (root / "tracked.txt").write_text("original")
    assert not (root / "target").exists()
    assert not (root / "node_modules").exists()
    code = """
import ctypes, os, subprocess, sys, tempfile
from pathlib import Path
from mimir_cultivate.worklink.format_worker import restrict_pr_execution
root, home = map(Path, sys.argv[1:3])
action = sys.argv[3]
assert ctypes.CDLL(None).prctl(38, 1, 0, 0, 0) == 0
os.umask(0)
fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
if action == 'target':
    # Model the stale FD-addressed listing seen on shared/FUSE leases.
    listdir = os.listdir
    os.listdir = lambda path: [] if path == fd else listdir(path)
restrict_pr_execution(fd, home, {})
os.close(fd)
os.umask(0o007)
os.chdir(root)
Path('tracked.txt').write_text('edited')
Path('replacement.txt').write_text('atomic edit')
os.replace('replacement.txt', 'tracked.txt')
if action in ('target', 'node_modules'):
    anchor = Path(action)
    subprocess.run(['mkdir', '-p', str(anchor / 'a/b')], check=True)
    (anchor / 'a/b/object').write_text('object')
    subprocess.run(['rm', '-rf', str(anchor / 'a')], check=True)
    assert not (anchor / 'a').exists()
    (anchor / 'source').mkdir()
    (anchor / 'source/object').write_text('object')
    (anchor / 'source').rename(anchor / 'renamed')
    (anchor / 'renamed/object').rename(anchor / 'renamed/archive')
    (anchor / 'renamed/archive').unlink()
    (anchor / 'renamed').rmdir()
elif action == 'temp':
    assert os.environ['TMPDIR'] == os.environ['TMP'] == os.environ['TEMP'] == str(home / 'tmp')
    with tempfile.NamedTemporaryFile(dir=os.environ['TMPDIR']) as output:
        output.write(b'linker scratch')
        output.flush()
        assert Path(output.name).read_bytes() == b'linker scratch'
    assert tempfile.gettempdir() == str(home / 'tmp')
else:
    def system_tmp():
        fd, path = tempfile.mkstemp(prefix='repo-exec-landlock-', dir='/tmp')
        os.close(fd)
        os.unlink(path)
    Path('git-replacement').mkdir(mode=0o700)
    actions = {
        'git_rename': lambda: Path('.git').rename('.git-x'),
        'git_replace': lambda: os.replace('git-replacement', '.git'),
        'git_remove': lambda: Path('.git').rmdir(),
        'git_write': lambda: Path('.git/HEAD').write_text('escaped'),
        'git_unlink': lambda: Path('.git/HEAD').unlink(),
        'git_rmdir': lambda: Path('.git/empty').rmdir(),
        'system_tmp': system_tmp,
    }
    try:
        actions[action]()
    except PermissionError:
        pass
    else:
        raise AssertionError('project sandbox allowed forbidden operation: ' + action)
"""
    environment = dict(os.environ, TMPDIR=str(home / "tmp"), TMP=str(home / "tmp"), TEMP=str(home / "tmp"))
    try:
        result = subprocess.run(
            [sys.executable, "-c", code, str(root), str(home), action],
            env=environment, capture_output=True, text=True,
        )
    finally:
        if action in {"git_write", "git_unlink"}:
            git.chmod(0o700)
    assert result.returncode == 0, result.stderr
    assert (root / "tracked.txt").read_text() == "atomic edit"
    assert git.is_dir()
    assert not (root / ".git-x").exists()
    for path in (root / "target", root / "node_modules", home / "tmp"):
        assert not path.stat().st_mode & 0o002


@pytest.mark.parametrize("heavy", [False, True])
@pytest.mark.asyncio
async def test_repo_exec_light_and_heavy_admission(live_exec, monkeypatch, heavy):
    import fcntl

    admitted = []

    @asynccontextmanager
    async def admission(env):
        admitted.append("enter")
        env["MIMIR_HEAVY_LOCK_HELD"] = "1"
        yield
        admitted.append("exit")

    async def run(argv, capability, env, projections, **kwargs):
        assert ("MIMIR_HEAVY_LOCK_HELD" in env) is heavy
        assert admitted == (["enter"] if heavy else [])
        assert kwargs["timeout_s"] == 60
        competing = repository._PRExecCheckout(live_exec.state)
        try:
            with pytest.raises(BlockingIOError):
                fcntl.flock(competing._fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        finally:
            competing.close()
        return contained_execution.CollectedExecutionResult(0, b"", b"", False, False, 0, 0, True)

    monkeypatch.setattr(jobs, "repository_job_admission", admission)
    monkeypatch.setattr(repository, "execute_contained", run)
    assert (await invoke(live_exec, heavy=heavy))["ok"]
    assert admitted == (["enter", "exit"] if heavy else [])


@pytest.mark.asyncio
async def test_repo_exec_serializes_only_matching_lease(live_exec, tmp_path):
    import fcntl

    first = repository._PRExecCheckout(live_exec.state)
    same = repository._PRExecCheckout(live_exec.state)
    other_root = tmp_path / "other"
    other_root.mkdir()
    other = repository._PRExecCheckout(SimpleNamespace(checkout_lease=SimpleNamespace(path=other_root), pr_number=8))
    try:
        async with repository._serialize_exec_lease(first):
            with pytest.raises(BlockingIOError):
                fcntl.flock(same._fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            with pytest.raises(BlockingIOError):
                fcntl.flock(same._fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            async with repository._serialize_exec_lease(other):
                pass
        async with repository._serialize_exec_lease(same):
            pass
    finally:
        for capability in (first, same, other):
            capability.close()


@pytest.mark.parametrize("exit_code,timed_out", [(0, False), (101, False), (-9, True)])
@pytest.mark.asyncio
async def test_repo_exec_audit_digests_not_output(live_exec, monkeypatch, exit_code, timed_out):
    stdout, stderr = b"private stdout\xff\n", b"private stderr\x00\n"
    events = []

    async def event(name, **fields):
        events.append((name, fields))

    async def run(*args, **kwargs):
        return contained_execution.CollectedExecutionResult(
            exit_code, stdout, stderr, timed_out, False, 0, 0, True,
        )

    monkeypatch.setattr(repository, "safe_log_event", event)
    monkeypatch.setattr(repository, "execute_contained", run)
    await invoke(live_exec, heavy=True)
    name, fields = events.pop()
    assert name == "repo_exec"
    assert fields["argv"] == ["true"] and fields["exit_code"] == exit_code
    assert fields["duration_s"] >= 0 and fields["heavy"] is True
    for stream, data in (("stdout", stdout), ("stderr", stderr)):
        assert fields[f"{stream}_sha256"] == hashlib.sha256(data).hexdigest()
        assert fields[f"{stream}_bytes"] == len(data)
        assert stream not in fields
        assert data.decode(errors="replace") not in json.dumps(fields)


@pytest.mark.asyncio
async def test_repo_exec_refusal_is_audited(live_exec, monkeypatch):
    events = []

    async def event(name, **fields):
        events.append((name, fields))

    monkeypatch.setattr(repository, "safe_log_event", event)
    live_exec.runtime.context = replace(live_exec.runtime.context, trigger="saga_session_end")
    with pytest.raises(ToolPolicyRefusal, match="synthesis"):
        await invoke(live_exec)
    assert len(events) == 1 and events[0][0] == "repo_exec"
    assert events[0][1]["exit_code"] is None and events[0][1]["heavy"] is False
    assert events[0][1]["stdout_bytes"] == events[0][1]["stderr_bytes"] == 0


@pytest.mark.parametrize("live_exec", ["merge"], indirect=True)
@pytest.mark.asyncio
async def test_repo_exec_shell_reads_merge_stages_and_bulk_edits(live_exec, reclaiming_exec):
    with pytest.raises(ToolException, match="merge_conflict"):
        repository.repo_merge.func("owner/repo", 7, runtime=live_exec.runtime)
    script = (
        "set -e; git show :1:tracked.txt; git show :2:tracked.txt; git show :3:tracked.txt; "
        "grep -n '<<<<<<<' tracked.txt; "
        "printf 'resolved\\n' > tracked.txt; printf 'bulk edit\\n' > generated.txt"
    )
    result = await invoke(live_exec, ("bash", "-lc", script))
    assert result["ok"], result
    assert all(text in result["stdout"] for text in ("base", "pull request", "advanced base", "<<<<<<<"))
    root = Path(live_exec.state.root)
    assert (root / "tracked.txt").read_text() == "resolved\n"
    assert (root / "generated.txt").read_text() == "bulk edit\n"
    assert (root / ".git").stat().st_mode & 0o777 == 0o700
    assert repository.repo_commit.func(
        "owner/repo", 7, ("tracked.txt",), "resolve merge", runtime=live_exec.runtime,
    )["ok"]


@pytest.mark.parametrize("unsafe", ["symlink", "special", "owner"])
def test_repo_exec_readonly_git_fails_closed(tmp_path, monkeypatch, unsafe):
    root = tmp_path / "git"
    root.mkdir()
    entry = root / "entry"
    monkeypatch.setattr(format_worker, "get_identities", lambda: SimpleNamespace(mimir_uid=os.getuid()))
    if unsafe == "symlink":
        target = tmp_path / "target"
        target.write_text("not Git")
        entry.symlink_to(target)
    elif unsafe == "special":
        os.mkfifo(entry)
    else:
        entry.write_text("metadata")
        entry.chmod(0o644)
        if unsafe == "owner":
            monkeypatch.setattr(format_worker, "get_identities", lambda: SimpleNamespace(mimir_uid=os.getuid() + 1))
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        with pytest.raises((RuntimeError, OSError)):
            format_worker._prepare_readonly_git(fd)
    finally:
        os.close(fd)


def test_repo_exec_git_is_readable_but_never_worker_writable(tmp_path, monkeypatch):
    root = tmp_path / "git"
    root.mkdir()
    (root / "refs").mkdir()
    (root / "refs").chmod(0o775)
    (root / "refs/head").write_text("head")
    (root / "refs/head").chmod(0o664)
    (root / "index").write_text("index")
    (root / "index").chmod(0o600)
    (root / "mimir-pr-checkout-lease.json").write_text("private")
    (root / "mimir-pr-checkout-lease.json").chmod(0o600)
    monkeypatch.setattr(format_worker, "get_identities", lambda: SimpleNamespace(mimir_uid=os.getuid()))
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        format_worker._prepare_readonly_git(fd)
    finally:
        os.close(fd)
    for path in (root / "refs", root / "refs/head", root / "index"):
        mode = path.stat().st_mode
        assert not mode & 0o022
        assert mode & 0o444 == 0o444
        if path.is_dir():
            assert mode & 0o111 == 0o111
    assert (root / "mimir-pr-checkout-lease.json").stat().st_mode & 0o777 == 0o600


@pytest.mark.parametrize("operation", ["commit", "reset"])
@pytest.mark.parametrize("publish", ["repo_commit", "repo_push"])
@pytest.mark.asyncio
async def test_repo_exec_local_head_move_refuses_typed_publish(live_exec, reclaiming_exec, operation, publish):
    # The test transport deliberately runs as the controller, bypassing the
    # worker's read-only Git DAC boundary to exercise attestation independently.
    command = (
        "git -c user.name=test -c user.email=test@example.com -c commit.gpgsign=false "
        "commit --allow-empty -qm unauthorized"
        if operation == "commit" else "git reset --hard HEAD~1"
    )
    with pytest.raises(ToolPolicyRefusal, match="cross_pr_checkout"):
        await invoke(live_exec, ("bash", "-lc", command))
    assert _git(Path(live_exec.state.root), "rev-parse", "HEAD") != live_exec.state.git_expected_head
    attestation = access_control.pr_checkout_lease_attestation(
        live_exec.runtime.context, live_exec.scope, live_exec.state.checkout_lease,
    )
    assert not attestation.ok
    arguments = (("tracked.txt",), "typed publish") if publish == "repo_commit" else ()
    with pytest.raises(ToolException, match="cross_pr_checkout"):
        getattr(repository, publish).func("owner/repo", 7, *arguments, runtime=live_exec.runtime)


@pytest.fixture(params=["live_exec", "review_exec"])
def attested_exec(request, live_exec):
    return request.getfixturevalue(request.param)


@pytest.mark.parametrize("live_exec", ["poller"], indirect=True)
@pytest.mark.parametrize("trusted", [True, False, None])
@pytest.mark.asyncio
async def test_repo_exec_attested_forge_enforcement(attested_exec, monkeypatch, trusted):
    from mimir.models import InformationFlowLabels, InformationFlowState, SourceLabel
    from mimir.access_control import CapabilityTier, build_trigger_service_principal
    from tests.test_access_control import _service_auth

    live_exec = attested_exec
    service = build_trigger_service_principal(
        canonical="poller:github-activity", trigger="poller", profile="github",
        tier=CapabilityTier.CODE_EXECUTION, capabilities=("repo_exec",), creation_path="test",
    )
    principal = "service:poller:github-activity"
    labels = InformationFlowLabels().with_channel("poller:github-activity").with_source(SourceLabel(
        principal=principal, domain="channel", resource_id="poller:github-activity",
        bridge_instance="poller", sensitivity="internal", authorized_principals=frozenset({principal}),
        source_kind="service", integrity="trusted", integrity_effect="active_ingest",
    )).with_source(SourceLabel(
        principal=principal, domain="repository",
        resource_id=f"owner/repo#pull/7@{live_exec.scope.observed_head_sha}",
        bridge_instance="forge", sensitivity="internal", authorized_principals=frozenset({principal}),
        source_kind="protected_tool", integrity="trusted" if trusted is True else "untrusted",
        integrity_effect="active_ingest",
    ))
    old = live_exec.runtime.context
    ifc = InformationFlowState(labels=labels)
    ifc.pr_checkout_author_trust[live_exec.scope.scope_id] = True
    context = replace(
        _service_auth(service, labels), ifc_state=ifc, repo_review_state=live_exec.state,
        repo_pr_scope_registry=old.repo_pr_scope_registry, scoped_pr_grants=old.scoped_pr_grants,
        _plugin_slot_policy=old._plugin_slot_policy, enforcement_enabled=True,
        channel_id="poller:github-activity",
    )
    live_exec.runtime.context = context
    tier_allowed, _ = access_control.SinkGate._service_tier_allows(
        "repo_exec", labels, context, service, repo_pr_action_scope=live_exec.scope,
    )
    assert tier_allowed is (trusted is True)
    decision = access_control.ToolRegistry().authorize_tool(
        "repo_exec", context, enforce=True,
        arguments={"repository": "owner/repo", "pull_request": 7, "argv": ["true"]},
    )
    assert decision.allowed is (trusted is True), decision
    assert decision.would_block is (trusted is not True), decision

    async def run(*args, **kwargs):
        assert trusted is True
        return contained_execution.CollectedExecutionResult(0, b"", b"", False, False, 0, 0, True)

    monkeypatch.setattr(repository, "execute_contained", run)
    if trusted is True:
        assert (await invoke(live_exec))["ok"]
    else:
        with pytest.raises(ToolPolicyRefusal):
            await invoke(live_exec)


@pytest.mark.parametrize("operation", ["launch_repo_exec", "launch_review_exec"])
def test_repo_exec_executor_drops_uid_before_restriction(tmp_path, monkeypatch, operation):
    from mimir_cultivate.worklink import worker_exec
    calls = []
    monkeypatch.setattr(worker_exec, "_drop_worker", lambda fd: calls.append(("drop", fd)))
    monkeypatch.setattr(format_worker, "restrict_pr_execution", lambda *args: calls.append(("restrict", *args)))
    worker_exec._drop_launch_worker(42, tmp_path, operation, {})
    assert calls == [("drop", 42), ("restrict", 42, tmp_path, {})]


@pytest.mark.asyncio
async def test_repo_exec_admission_holds_shared_and_local_leases_until_retired(monkeypatch):
    calls = []

    class Slot:
        def __init__(self, key, tier):
            assert tier == "medium"
            calls.append("slot")

        async def acquire(self):
            calls.append("acquired")

        def close(self):
            calls.append("release")

    class Holder:
        returncode = None
        stdout = asyncio.StreamReader()
        stdout.feed_data(b"queued\nacquired\n")
        stdout.feed_eof()

        def terminate(self):
            calls.append("retire")

        async def wait(self):
            return 0

    async def launch(*argv, **kwargs):
        assert "MIMIR_HEAVY_REPORT_FD" in kwargs["env"]
        assert "GH_TOKEN" not in kwargs["env"]
        calls.append("heavy")
        return Holder()

    monkeypatch.setattr(jobs, "LocalJobSlot", Slot)
    monkeypatch.setattr(jobs.asyncio, "create_subprocess_exec", launch)
    environment = {"MIMIR_HEAVY_LOCK_FILE": "/shared/heavy", "GH_TOKEN": "not-forwarded"}
    async with jobs.repository_job_admission(environment):
        assert calls == ["heavy", "slot", "acquired"]
        assert environment["MIMIR_HEAVY_LOCK_HELD"] == "1"
        calls.append("worker-retired")
    assert calls == ["heavy", "slot", "acquired", "worker-retired", "retire", "release"]
    assert "MIMIR_HEAVY_LOCK_HELD" not in environment
    calls.clear()
    async with jobs.repository_job_admission({"MIMIR_HEAVY_LOCK_HELD": "1"}):
        assert calls == []
    monkeypatch.setenv("MIMIR_HEAVY_LOCK_HELD", "1")
    nested = {}
    async with jobs.repository_job_admission(nested):
        assert calls == [] and nested["MIMIR_HEAVY_LOCK_HELD"] == "1"


@pytest.mark.asyncio
async def test_repo_exec_admission_keeps_loop_responsive_during_scheduler_startup(monkeypatch):
    loop = asyncio.get_running_loop()
    loop_thread = threading.get_ident()
    started = asyncio.Event()
    release = threading.Event()
    retired = Mock()

    class SlowSlot:
        def __init__(self, _key, _tier):
            loop.call_soon_threadsafe(started.set)
            assert threading.get_ident() != loop_thread, "scheduler startup blocked the event loop"
            assert release.wait(HANG_GUARD_SECONDS)

        async def acquire(self):
            pass

        def close(self):
            retired()

    monkeypatch.setattr(jobs, "LocalJobSlot", SlowSlot)
    environment = {}

    async def admit():
        async with jobs.repository_job_admission(environment):
            assert environment["MIMIR_HEAVY_LOCK_HELD"] == "1"

    task = asyncio.create_task(admit())
    try:
        await asyncio.wait_for(started.wait(), HANG_GUARD_SECONDS)
        assert not task.done()
        assert "MIMIR_HEAVY_LOCK_HELD" not in environment
    finally:
        release.set()
        await asyncio.wait_for(task, HANG_GUARD_SECONDS)
    retired.assert_called_once_with()


@pytest.mark.parametrize("receipt", [b"", b"queued\nrefused\n"])
@pytest.mark.asyncio
async def test_repo_exec_admission_refuses_without_shared_lease_receipt(monkeypatch, receipt):
    calls = []
    holder = SimpleNamespace(returncode=None, stdout=asyncio.StreamReader())
    holder.stdout.feed_data(receipt)
    holder.stdout.feed_eof()
    holder.terminate = lambda: calls.append("retired")

    async def wait():
        return 0

    holder.wait = wait

    async def launch(*args, **kwargs):
        return holder

    monkeypatch.setattr(jobs.asyncio, "create_subprocess_exec", launch)
    monkeypatch.setattr(jobs, "LocalJobSlot", lambda *args: pytest.fail("invalid lease reached local admission"))
    with pytest.raises(RuntimeError, match="heavy lease unavailable"):
        async with jobs.repository_job_admission({"MIMIR_HEAVY_LOCK_FILE": "/shared/lock"}):
            pytest.fail("invalid lease reached command")
    assert calls == ["retired"]


@pytest.mark.parametrize("denied", ["outside", "git_directory"])
@pytest.mark.parametrize("cache_env", ["SCCACHE_DIR", "PLAYWRIGHT_BROWSERS_PATH"])
def test_repo_exec_sandbox_allows_network_and_cache_but_not_git_or_external_writes(
    tmp_path, real_landlock, denied, cache_env,
):
    import sys
    root, home, cache = (tmp_path / name for name in ("lease", "home", "cache"))
    for path in (root, home, cache):
        path.mkdir()
    (root / ".git").mkdir(mode=0o700)
    outside = tmp_path / "outside"
    outside.write_text("unchanged")
    (cache / "preexisting").write_text("cached")
    code = """
import ctypes, os, socket, sys
from pathlib import Path
from mimir_cultivate.worklink.backends import opencode
from mimir_cultivate.worklink.format_worker import restrict_pr_execution
root, home, cache, outside = map(Path, sys.argv[1:5])
# Relocate the deployment mount for this unprivileged fixture.
opencode.PLAYWRIGHT_CACHE_DIR = str(cache)
assert ctypes.CDLL(None).prctl(38, 1, 0, 0, 0) == 0
fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
restrict_pr_execution(fd, home, {sys.argv[6]: str(cache)})
(root / 'generated').write_text('generated')
(home / 'cache').write_text('cache')
assert (cache / 'preexisting').read_text() == 'cached'
(cache / 'object').write_text('object')
socket.socket(socket.AF_INET).close()
socket.socket(socket.AF_UNIX).close()
try:
    if sys.argv[5] == 'outside':
        outside.write_text('escaped')
    else:
        (root / '.git').rename(root / 'git-moved')
except PermissionError:
    pass
else:
    raise AssertionError('project execution escaped write confinement')
"""
    result = subprocess.run(
        [sys.executable, "-c", code, str(root), str(home), str(cache), str(outside), denied, cache_env],
        capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stderr
    assert (root / "generated").read_text() == "generated"
    assert (cache / "object").read_text() == "object"
    assert outside.read_text() == "unchanged"
