"""Tests for ``mimir.git_tracking`` (PR 4a of MIMIR_HOME_GIT_TRACKING).

Covers the post-turn commit + debounced push contract:
- Empty-porcelain fast path: no commit, no push scheduled.
- Disabled flag: full no-op.
- Un-init'd home (no .git): silent skip.
- Commits when changes present and schedules a debounced push.
- Push failures swallowed → ``git_push_failed`` event emitted.
- Debounce coalescing: 5 commits within the window produce 5 commits
  and exactly 1 push.
- Debounce reset: a new commit cancels the prior pending push.
- ``commit_turn_changes`` swallows commit-stage errors → emits
  ``git_commit_failed`` and skips push scheduling.
- ``health.git_status_summary`` returns (count, top_paths) with
  truncation suffix.

Tests use real ``git`` against ``tmp_path`` repos so the
subprocess-wrapper code path is exercised. A monkeypatched
``DEBOUNCE_SECONDS`` keeps wall-clock dependence small (the spec uses
60s; tests dial it to ~50ms).
"""

from __future__ import annotations

import asyncio
import errno
import json
import logging
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest

from mimir import git_bootstrap, git_tracking, health
from mimir.event_logger import init_logger
from mimir.git_bootstrap import bootstrap_git_repo


# ─── fixtures ────────────────────────────────────────────────────────


@pytest.fixture
def fake_git_process(monkeypatch):
    proc = Mock(pid=12345, returncode=None)
    proc.communicate = AsyncMock(return_value=(b"", b""))
    proc.wait = AsyncMock(return_value=-9)
    monkeypatch.setattr(git_tracking, "os", SimpleNamespace(name="nt"))
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=proc))
    return proc


@pytest.mark.asyncio
@pytest.mark.skipif(sys.platform != "linux", reason="Linux process-group and pipe regression")
@pytest.mark.parametrize("cancel", [False, True], ids=["timeout", "cancel"])
@pytest.mark.parametrize("parent_exited", [False, True], ids=["live-parent", "exited-parent"])
async def test_git_group_drained_before_rebase_abort(
    tmp_path, monkeypatch, cancel, parent_exited,
):
    import fcntl

    processes, aborted, signals = [], [], []
    pid_file = tmp_path / "child.pid"
    terminating = asyncio.Event()

    def writer_released():
        # The acknowledgement is written only after the child acquires this
        # lock, which it never explicitly releases. Unlock proves it can no
        # longer mutate the repository, not that it has reached zombie state.
        with (tmp_path / "writer.lock").open("a") as guard:
            try:
                fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return False
            return True

    child_source = (
        "import fcntl, os, signal, time; from pathlib import Path; "
        "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        "guard = open('writer.lock', 'w'); "
        "fcntl.flock(guard, fcntl.LOCK_EX); "
        "Path('child.pid.tmp').write_text(str(os.getpid())); "
        "os.replace('child.pid.tmp', 'child.pid'); "
        "os.write(1, b'x' * 1048576); time.sleep(300)"
    )
    parent_setup = "" if parent_exited else "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
    parent_end = "os._exit(0)" if parent_exited else "time.sleep(300)"
    parent_source = (
        f"import os, signal, subprocess, sys, time; {parent_setup}"
        f"subprocess.Popen([sys.executable, '-c', {child_source!r}]); {parent_end}"
    )

    def git_process(cmd, **kwargs):
        proc = subprocess.Popen([sys.executable, "-c", parent_source], **kwargs)
        processes.append(proc)
        return proc

    signal_group = git_tracking._signal_git_group

    def record_signal(proc, sig):
        signals.append((sig, time.monotonic()))
        if sig == signal.SIGTERM:
            terminating.set()
        return signal_group(proc, sig)

    async def git(*args, **kwargs):
        if args[0] == "pull":
            return await git_tracking._git_once(
                *args, cwd=tmp_path, timeout=60 if cancel else 3,
            )
        if args[:2] == ("rebase", "--abort"):
            # Recovery must not start while the descendant can still write.
            assert writer_released(), "rebase abort raced the child writer"
            assert processes[0].returncode == (0 if parent_exited else -signal.SIGKILL)
            assert processes[0].stdout.closed
            assert processes[0].stderr.closed
            aborted.append(True)
        return git_tracking.GitResult("", "")

    monkeypatch.setattr(git_tracking, "subprocess", SimpleNamespace(
        Popen=git_process, PIPE=subprocess.PIPE,
    ))
    monkeypatch.setattr(git_tracking, "_signal_git_group", record_signal)
    monkeypatch.setattr(git_tracking, "CLEANUP_JOIN_TIMEOUT", 1.0)
    monkeypatch.setattr(git_tracking, "_git", git)
    monkeypatch.setattr(
        git_tracking, "_reconcile_redundant_remote_changes", AsyncMock(return_value=False),
    )
    task = asyncio.create_task(git_tracking._sync_remote_before_push(
        home=tmp_path, turn_id="group-cleanup", branch="main",
    ))
    try:
        async with asyncio.timeout(5):
            while not pid_file.exists():
                await asyncio.sleep(0.005)
            if parent_exited:
                # Observe the exited leader without reaping it. The child
                # keeps the group's captured pipes open.
                while os.waitid(
                    os.P_PID, processes[0].pid, os.WEXITED | os.WNOHANG | os.WNOWAIT,
                ) is None:
                    await asyncio.sleep(0.005)
        assert not writer_released(), "test helper failed to acquire its lock"
        if cancel:
            task.cancel()
            await asyncio.wait_for(terminating.wait(), timeout=1)
            task.cancel()  # A second cancel must still wait for escalation.
        # A hang guard, not a process-startup or performance assertion. Do not
        # use wait_for(task): cancellation-resistant cleanup could hang that too.
        done, _ = await asyncio.wait([task], timeout=5)
        assert task in done, "Git cleanup hung on inherited or paused pipes"
        if cancel:
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            assert await task is False
        assert aborted == [True]
        assert [sig for sig, _ in signals] == [signal.SIGTERM, signal.SIGKILL]
        elapsed = signals[1][1] - signals[0][1]
        assert 0 < git_tracking.GIT_TERM_GRACE_SECONDS <= elapsed
        assert git_tracking.GIT_TERM_GRACE_SECONDS <= 2
    finally:
        # Also clean up the deliberately broken implementation in the red run.
        if pid_file.exists() and not writer_released():
            try:
                os.kill(int(pid_file.read_text()), signal.SIGKILL)
            except ProcessLookupError:
                pass
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        for proc in processes:
            if proc.returncode is None:
                proc.kill()
                proc.wait(timeout=1)


@pytest.mark.asyncio
@pytest.mark.parametrize("success", [False, True], ids=["superseded", "push-success"])
async def test_git_worker_join_releases_home_lock(tmp_path, monkeypatch, success):
    ready = asyncio.Event()
    finished = []

    async def worker():
        ready.set()
        try:
            await asyncio.Event().wait()
        finally:
            async with git_tracking._get_lock(tmp_path):
                finished.append(True)

    old = asyncio.create_task(worker())
    key = git_tracking._home_key(tmp_path)
    git_tracking._push_retry_tasks[key] = old
    await ready.wait()
    monkeypatch.setattr(git_tracking, "DEBOUNCE_SECONDS", 0 if success else 60)
    monkeypatch.setattr(git_tracking, "_has_origin_remote", AsyncMock(return_value=True))
    monkeypatch.setattr(git_tracking, "_current_branch", AsyncMock(return_value="main"))
    monkeypatch.setattr(git_tracking, "_sync_remote_before_push", AsyncMock(return_value=True))
    monkeypatch.setattr(git_tracking, "_git", AsyncMock())
    operation = git_tracking._debounced_push if success else git_tracking._schedule_debounced_push
    task = asyncio.create_task(operation(home=tmp_path, turn_id="join"))
    try:
        done, _ = await asyncio.wait([task], timeout=5)
        assert task in done, "worker cleanup is waiting on the joiner's home lock"
        await task
        assert finished == [True]
    finally:
        old.cancel()
        await asyncio.gather(old, task, return_exceptions=True)
        await git_tracking.cancel_pending_pushes()


@pytest.mark.parametrize("registry_name", ["_pending_push_tasks", "_push_retry_tasks"])
def test_cancel_pending_pushes_drops_closed_loop_tasks(monkeypatch, registry_name):
    # Own the registries, not the surrounding pytest worker's ambient state.
    monkeypatch.setattr(git_tracking, "_pending_push_tasks", {})
    monkeypatch.setattr(git_tracking, "_push_retry_tasks", {})
    registry = getattr(git_tracking, registry_name)

    async def loop_a():
        registry["stale-repo"] = asyncio.create_task(asyncio.Event().wait())

    asyncio.run(loop_a())
    assert registry["stale-repo"].get_loop().is_closed()

    async def loop_b():
        current = asyncio.create_task(asyncio.Event().wait())
        registry["current-repo"] = current
        await git_tracking.cancel_pending_pushes()
        assert current.cancelled()

    asyncio.run(loop_b())
    assert git_tracking._pending_push_tasks == {}
    assert git_tracking._push_retry_tasks == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("registry_name", ["_pending_push_tasks", "_push_retry_tasks"])
async def test_cancel_pending_pushes_propagates_worker_errors(monkeypatch, registry_name):
    monkeypatch.setattr(git_tracking, "_pending_push_tasks", {})
    monkeypatch.setattr(git_tracking, "_push_retry_tasks", {})
    started = asyncio.Event()
    failure = RuntimeError("worker cleanup failed")

    async def worker():
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            raise failure

    task = asyncio.create_task(worker())
    getattr(git_tracking, registry_name)["repo"] = task
    await started.wait()
    with pytest.raises(ExceptionGroup, match="git push cleanup failed") as caught:
        await git_tracking.cancel_pending_pushes()
    assert caught.value.exceptions == (failure,)
    assert task.done()
    assert git_tracking._pending_push_tasks == {}
    assert git_tracking._push_retry_tasks == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("blob", [False, True])
@pytest.mark.parametrize("failure", [asyncio.CancelledError, OSError, asyncio.TimeoutError])
async def test_subprocess_failure_kills_and_reaps(tmp_path, fake_git_process, blob, failure):
    proc = fake_git_process
    proc.communicate.side_effect = [failure, (b"", b"")]
    if blob and failure is not asyncio.CancelledError:
        assert not await git_tracking._blob_equal(
            home=tmp_path, left="HEAD", right="origin/main", path="a",
        )
    else:
        with pytest.raises(failure):
            if blob:
                await git_tracking._blob_equal(
                    home=tmp_path, left="HEAD", right="origin/main", path="a",
                )
            else:
                await git_tracking._git_once("status", cwd=tmp_path, timeout=1)
    proc.terminate.assert_called_once_with()
    assert proc.communicate.await_count == 2
    proc.wait.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("returncode", [0, 1])
async def test_completed_git_never_signals_or_communicates_twice(
    tmp_path, fake_git_process, returncode,
):
    proc = fake_git_process
    proc.returncode = returncode
    assert await git_tracking._git_bytes("status", cwd=tmp_path, timeout=1) == (
        returncode, b"", b"",
    )
    proc.terminate.assert_not_called()
    proc.communicate.assert_awaited_once()
    proc.wait.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.skipif(os.name != "posix", reason="requires POSIX process groups")
async def test_reaper_does_not_signal_reaped_pid(monkeypatch):
    killpg = Mock()
    monkeypatch.setattr(git_bootstrap.os, "killpg", killpg)
    proc = Mock(pid=12345, returncode=0)
    proc.poll.return_value = 0
    output = asyncio.get_running_loop().create_future()
    output.set_result((b"", b""))
    await git_tracking._reap_git_process(proc, output)
    killpg.assert_not_called()


@pytest.mark.asyncio
async def test_reaper_refuses_to_report_cleanup_after_signal_denial(monkeypatch):
    proc = Mock(pid=12345, returncode=None)
    proc.poll.return_value = None
    deny = Mock(side_effect=PermissionError)
    monkeypatch.setattr(git_bootstrap.os, "killpg", deny)
    monkeypatch.setattr(git_tracking, "CLEANUP_JOIN_TIMEOUT", 0.05)
    output = asyncio.get_running_loop().create_future()
    output.set_result((b"", b""))
    with pytest.raises(git_tracking.GitCleanupTimeout):
        await git_tracking._finish_cleanup(git_tracking._reap_git_process(proc, output))
    deny.assert_called_once_with(12345, signal.SIGTERM)


async def _run_git(runner, cwd, timeout):
    """Run one Git command and return its output, or the name of its failure."""
    try:
        if runner == "async":
            return (await git_tracking._git_bytes("version", cwd=cwd, timeout=timeout))[1]
        return (await asyncio.to_thread(
            git_bootstrap._run_git_command, ["git", "version"], cwd=str(cwd), check=False,
            capture_output=True, text=False, timeout=timeout, env=None,
        )).stdout
    except (TimeoutError, subprocess.TimeoutExpired):
        return "timeout"
    except git_tracking.GitCleanupTimeout:
        return "cleanup timeout"


def _replace_git(monkeypatch, source, ready):
    """Run Python source instead of Git. Return only once it has created ``ready``."""
    spawn = subprocess.Popen

    class Process(spawn):
        def __init__(self, cmd, **kwargs):
            super().__init__([sys.executable, "-c", source], **kwargs)
            deadline = time.monotonic() + 30
            while not ready.exists():
                assert time.monotonic() < deadline, "the replacement for Git did not start"
                time.sleep(0.005)

    monkeypatch.setattr(subprocess, "Popen", Process)


@pytest.mark.asyncio
@pytest.mark.skipif(os.name != "posix", reason="requires POSIX process groups")
@pytest.mark.parametrize("runner", ["async", "sync"])
async def test_completed_git_group_is_not_signalled(tmp_path, monkeypatch, runner):
    killpg = Mock()
    monkeypatch.setattr(git_bootstrap.os, "killpg", killpg)
    assert (await _run_git(runner, tmp_path, 30)).startswith(b"git version")
    killpg.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.skipif(os.name != "posix", reason="requires POSIX process groups")
@pytest.mark.parametrize("runner", ["async", "sync"])
async def test_timeout_survives_a_refused_second_signal(tmp_path, monkeypatch, runner):
    ready = tmp_path / "ready"
    _replace_git(
        monkeypatch, f"import time; open({str(ready)!r}, 'w').close(); time.sleep(40)", ready,
    )
    killpg, signals = os.killpg, []

    def refuse_kill(pid, sig):
        signals.append(sig)
        killpg(pid, sig)
        if sig == signal.SIGKILL:
            raise PermissionError  # macOS, if only the exited leader is left.

    monkeypatch.setattr(git_bootstrap.os, "killpg", refuse_kill)
    assert await _run_git(runner, tmp_path, 0.01) == "timeout"
    assert signals == [signal.SIGTERM, signal.SIGKILL]


@pytest.mark.asyncio
@pytest.mark.skipif(os.name != "posix", reason="requires POSIX process groups")
@pytest.mark.parametrize("runner", ["async", "sync"])
@pytest.mark.parametrize("leader_exits", [False, True])
async def test_git_group_that_ignores_sigterm_is_killed(
    tmp_path, monkeypatch, runner, leader_exits,
):
    import fcntl

    ready, lock = tmp_path / "ready", tmp_path / "helper.lock"
    helper = (
        "import fcntl, signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        f"lock = open({str(lock)!r}, 'w'); fcntl.flock(lock, fcntl.LOCK_EX); "
        f"open({str(ready)!r}, 'w').close(); time.sleep(40)"
    )
    ignore = "" if leader_exits else "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
    _replace_git(monkeypatch, (
        f"import signal, subprocess, sys, time; {ignore}"
        f"subprocess.Popen([sys.executable, '-c', {helper!r}]); time.sleep(40)"
    ), ready)

    started = time.monotonic()
    assert await _run_git(runner, tmp_path, 0.01) == "timeout"
    with lock.open("a") as guard:
        while True:
            # The helper never gives the lock back, so getting it proves that it is gone.
            assert time.monotonic() - started < 30, "a part of the Git group is still running"
            try:
                fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                await asyncio.sleep(0.01)


@pytest.mark.asyncio
@pytest.mark.skipif(os.name != "posix", reason="requires POSIX process groups")
async def test_writer_outside_the_git_group_is_not_reported_as_cleaned_up(tmp_path, monkeypatch):
    """Otherwise a rebase recovery could start while that process still writes."""
    ready = tmp_path / "ready"
    helper = (
        "import os, time; "
        f"open({str(ready)!r} + '.tmp', 'w').write(str(os.getpid())); "
        f"os.replace({str(ready)!r} + '.tmp', {str(ready)!r}); time.sleep(40)"
    )
    _replace_git(monkeypatch, (
        "import subprocess, sys, time; "
        f"subprocess.Popen([sys.executable, '-c', {helper!r}], start_new_session=True); "
        "time.sleep(40)"
    ), ready)
    monkeypatch.setattr(git_tracking, "CLEANUP_JOIN_TIMEOUT", 1.0)
    try:
        assert await _run_git("async", tmp_path, 0.01) == "cleanup timeout"
    finally:
        if ready.exists():
            os.kill(int(ready.read_text()), signal.SIGKILL)


@pytest.mark.asyncio
async def test_cleanup_deadline_survives_repeated_cancellation(monkeypatch, caplog):
    monkeypatch.setattr(git_tracking, "CLEANUP_JOIN_TIMEOUT", 0.05)
    release = asyncio.Event()
    started = asyncio.Event()

    async def resistant():
        started.set()
        while not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                pass

    owned = asyncio.create_task(resistant())
    joiner = asyncio.create_task(git_tracking._finish_cleanup(owned))
    await started.wait()

    async def cancel_repeatedly():
        while not joiner.done():
            joiner.cancel()
            await asyncio.sleep(0.005)

    canceller = asyncio.create_task(cancel_repeatedly())
    try:
        done, _ = await asyncio.wait([joiner], timeout=1)
        assert joiner in done, "cancellation reset or escaped the cleanup deadline"
        with pytest.raises(git_tracking.GitCleanupTimeout):
            await joiner
        assert "Git cleanup did not join" in caplog.text
        assert not owned.done()  # Bounded join does not pretend the work stopped.
    finally:
        release.set()
        canceller.cancel()
        await asyncio.gather(owned, canceller, return_exceptions=True)


@pytest.mark.asyncio
async def test_cleanup_timeout_is_not_hidden_by_outer_cancellation():
    started, release = asyncio.Event(), asyncio.Event()

    async def cleanup():
        started.set()
        await release.wait()
        raise git_tracking.GitCleanupTimeout("nested failure")

    task = asyncio.create_task(git_tracking._finish_cleanup(cleanup()))
    await started.wait()
    task.cancel()
    await asyncio.sleep(0)
    release.set()
    with pytest.raises(git_tracking.GitCleanupTimeout, match="nested failure"):
        await task


@pytest.mark.asyncio
async def test_cleanup_propagates_cancellation_after_success(monkeypatch):
    started, release = asyncio.Event(), asyncio.Event()

    async def cleanup():
        started.set()
        await release.wait()
        return 42

    task = asyncio.create_task(git_tracking._finish_cleanup(cleanup()))
    await started.wait()
    task.cancel()
    await asyncio.sleep(0)
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
async def test_cancelled_pull_aborts_without_reconciling(tmp_path, monkeypatch):
    async def git(*args, **kwargs):
        if args[0] == "pull":
            raise asyncio.CancelledError
        return git_tracking.GitResult("", "")

    command = AsyncMock(side_effect=git)
    reconcile = AsyncMock()
    monkeypatch.setattr(git_tracking, "_git", command)
    monkeypatch.setattr(git_tracking, "_reconcile_redundant_remote_changes", reconcile)
    with pytest.raises(asyncio.CancelledError):
        await git_tracking._sync_remote_before_push(
            home=tmp_path, turn_id="cancel", branch="main",
        )
    assert ("rebase", "--abort") in [call.args for call in command.await_args_list]
    reconcile.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("retry", [False, True])
@pytest.mark.parametrize("stage", ["sleep", "push"])
async def test_push_worker_propagates_cancellation(tmp_path, monkeypatch, retry, stage):
    monkeypatch.setattr(git_tracking, "DEBOUNCE_SECONDS", 0)
    monkeypatch.setattr(git_tracking, "_has_origin_remote", AsyncMock(return_value=True))
    monkeypatch.setattr(git_tracking, "_current_branch", AsyncMock(return_value="main"))
    monkeypatch.setattr(git_tracking, "_sync_remote_before_push", AsyncMock(return_value=True))
    monkeypatch.setattr(git_tracking, "_git", AsyncMock(side_effect=asyncio.CancelledError))
    if stage == "sleep":
        monkeypatch.setattr(asyncio, "sleep", AsyncMock(side_effect=asyncio.CancelledError))
    with pytest.raises(asyncio.CancelledError):
        if retry:
            await git_tracking._retry_push(home=tmp_path, delay=0, attempt=0, turn_id="cancel")
        else:
            await git_tracking._debounced_push(home=tmp_path, turn_id="cancel")
    assert not git_tracking._push_retry_tasks


@pytest.mark.asyncio
@pytest.mark.parametrize("blob", [False, True])
async def test_cancel_reaps_real_child(tmp_path, monkeypatch, blob):
    spawn = asyncio.create_subprocess_exec
    ready = asyncio.Event()
    processes = []

    async def child(*args, **kwargs):
        proc = await spawn(
            sys.executable, "-c",
            "import time; print('ready', flush=True); time.sleep(300)",
            **kwargs,
        )
        processes.append(proc)
        assert await proc.stdout.readline() == b"ready\n"
        ready.set()
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", child)
    monkeypatch.setattr(git_tracking, "os", SimpleNamespace(name="nt"))
    operation = (
        git_tracking._blob_equal(home=tmp_path, left="a", right="b", path="x")
        if blob else git_tracking._git_once("status", cwd=tmp_path, timeout=60)
    )
    task = asyncio.create_task(operation)
    try:
        await ready.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert processes[0].returncode is not None
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        for proc in processes:
            if proc.returncode is None:
                proc.kill()
            await proc.wait()


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["drain", "wait"])
async def test_repeated_cancel_waits_for_reaping(tmp_path, fake_git_process, stage):
    reaping, release = asyncio.Event(), asyncio.Event()
    proc = fake_git_process
    proc.communicate.side_effect = [asyncio.CancelledError, (b"", b"")]

    async def wait():
        reaping.set()
        await release.wait()
        proc.returncode = -9

    if stage == "drain":
        async def communicate():
            if not proc.terminate.called:
                raise asyncio.CancelledError
            await wait()
            return b"", b""

        proc.communicate.side_effect = communicate
    else:
        proc.wait = AsyncMock(side_effect=wait)
    task = asyncio.create_task(git_tracking._git_once("status", cwd=tmp_path, timeout=1))
    try:
        # On the broken implementation the task exits without ever entering wait().
        entered = asyncio.create_task(reaping.wait())
        await asyncio.wait([task, entered], return_when=asyncio.FIRST_COMPLETED)
        assert reaping.is_set()
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert proc.returncode == -9
    finally:
        release.set()
        entered.cancel()
        await asyncio.gather(task, entered, return_exceptions=True)


@pytest.mark.asyncio
async def test_cancel_during_spawn_reaps_result(tmp_path, monkeypatch, fake_git_process):
    spawning, release = asyncio.Event(), asyncio.Event()
    proc = fake_git_process

    async def spawn(*args, **kwargs):
        spawning.set()
        await release.wait()
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    task = asyncio.create_task(git_tracking._git_once("status", cwd=tmp_path, timeout=1))
    try:
        await spawning.wait()
        task.cancel()
        await asyncio.sleep(0)
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        proc.terminate.assert_called_once()
        proc.communicate.assert_awaited_once()
        proc.wait.assert_awaited_once()
    finally:
        release.set()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
async def test_blob_show_timeout_is_bounded(tmp_path, monkeypatch, fake_git_process):
    proc = fake_git_process
    monkeypatch.setattr(git_tracking, "COMMAND_TIMEOUT_SECONDS", 0)
    assert not await git_tracking._blob_equal(
        home=tmp_path, left="a", right="b", path="x",
    )
    proc.terminate.assert_called_once()
    proc.communicate.assert_awaited_once()
    proc.wait.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [asyncio.CancelledError, git_tracking.GitError])
async def test_cancellation_during_abort_finishes_recovery(tmp_path, monkeypatch, failure):
    aborting, release = asyncio.Event(), asyncio.Event()
    recovered = []

    async def git(*args, **kwargs):
        if args[0] == "pull":
            if failure is asyncio.CancelledError:
                raise failure()
            raise failure(1, "conflict", args)
        if args[:2] == ("rebase", "--abort"):
            aborting.set()
            await release.wait()
            recovered.append(True)
        return git_tracking.GitResult("", "")

    monkeypatch.setattr(git_tracking, "_git", git)
    task = asyncio.create_task(git_tracking._sync_remote_before_push(
        home=tmp_path, turn_id="cancel", branch="main",
    ))
    entered = asyncio.create_task(aborting.wait())
    try:
        await asyncio.wait([task, entered], return_when=asyncio.FIRST_COMPLETED)
        assert aborting.is_set()
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert recovered == [True]
    finally:
        release.set()
        entered.cancel()
        await asyncio.gather(task, entered, return_exceptions=True)


@pytest.fixture(autouse=True)
def _logger(tmp_path: Path) -> None:
    """events.jsonl is a module-level singleton; init it per-test."""
    (tmp_path / "logs").mkdir()
    init_logger(tmp_path / "logs" / "events.jsonl", session_id="test-git")


@pytest.fixture(autouse=True)
def _reset_module() -> None:
    """git_tracking has module-level debounce coordination — reset."""
    git_tracking.reset_module_state()
    yield
    git_tracking.reset_module_state()


@pytest.fixture
def home_repo(tmp_path: Path) -> Path:
    """A bare-bones git repo standing in for /mimir-home. Configured
    so commits land cleanly in CI (no signing, identity in env)."""
    home = tmp_path / "mimir-home"
    home.mkdir()
    subprocess.run(
        ["git", "init", "-q", "-b", "main"], cwd=home, check=True,
    )
    subprocess.run(
        ["git", "config", "user.email", "test@example.com"],
        cwd=home, check=True,
    )
    subprocess.run(
        ["git", "config", "user.name", "test"], cwd=home, check=True,
    )
    subprocess.run(
        ["git", "config", "commit.gpgsign", "false"], cwd=home, check=True,
    )
    subprocess.run(
        ["git", "config", "pull.rebase", "false"], cwd=home, check=True,
    )
    # Land an initial commit so HEAD exists.
    (home / "README.md").write_text("seed\n")
    subprocess.run(["git", "add", "README.md"], cwd=home, check=True)
    subprocess.run(
        ["git", "commit", "-q", "-m", "seed"], cwd=home, check=True,
    )
    return home


@pytest.mark.asyncio
@pytest.mark.parametrize("pre_staged", [False, True])
async def test_auto_commit_excludes_new_and_tracked_social_outboxes(home_repo, pre_staged):
    def git(*args):
        return subprocess.run(["git", *args], cwd=home_repo, check=True,
                              capture_output=True, text=True).stdout.strip()

    root = home_repo / "state/social-outbox/feed"
    root.mkdir(parents=True)
    approved = root / "outbox-approved.yaml"
    approved.write_text("approved\n")
    git("add", "-A")
    git("commit", "-qm", "operator merged outbox")
    approved.write_text("unreviewed edit\n")
    new = root / "outbox-new.yaml"
    new.write_text("unreviewed new file\n")
    if pre_staged:
        git("add", "-A")
    (home_repo / "README.md").write_text("ordinary turn change\n")
    assert await git_tracking._stage_and_commit(turn_id="outbox", trigger="test", home=home_repo)
    assert git("show", "HEAD:state/social-outbox/feed/outbox-approved.yaml") == "approved"
    assert git("show", "HEAD:README.md") == "ordinary turn change"
    assert "outbox-new.yaml" not in git("ls-tree", "-r", "--name-only", "HEAD")
    assert approved.read_text() == "unreviewed edit\n" and new.read_text() == "unreviewed new file\n"
    assert git("diff", "--cached", "--name-only") == ""


def _events_log(tmp_path: Path) -> Path:
    return tmp_path / "logs" / "events.jsonl"


def _read_events(tmp_path: Path) -> list[dict[str, Any]]:
    log = _events_log(tmp_path)
    if not log.exists():
        return []
    return [
        json.loads(line)
        for line in log.read_text().splitlines()
        if line.strip()
    ]


def _repo_git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=repo, check=True, capture_output=True, text=True,
    ).stdout.strip()


@pytest.mark.asyncio
@pytest.mark.skipif(os.name != "posix", reason="requires a POSIX shell and process group")
@pytest.mark.parametrize("cancel", [False, True], ids=["timeout", "cancel"])
async def test_interrupted_add_releases_index_lock_for_next_turn(
    home_repo, tmp_path, monkeypatch, cancel,
):
    attributes = home_repo / ".git" / "info" / "attributes"
    ready = tmp_path / "ready"
    lock = home_repo / ".git" / "index.lock"
    git_once, spawn = git_tracking._git_once, subprocess.Popen
    blocked_add = asyncio.Event()

    class WaitingGit(spawn):
        """Return from the stalled add only when Git waits for the filter."""

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            if attributes.exists() and not blocked_add.is_set():
                deadline = time.monotonic() + 30
                while not ready.exists():
                    assert time.monotonic() < deadline, "Git add did not run the filter"
                    time.sleep(0.005)
                assert lock.exists()
                blocked_add.set()

    async def stall_first_add(*args, cwd, timeout):
        if args[:2] == ("add", "-A") and not blocked_add.is_set():
            # Git runs this filter while it holds index.lock. Don't go by the
            # lock file alone: Git creates it shortly before it registers it for
            # removal, and a signal between the two leaves it behind.
            _repo_git(home_repo, "config", "filter.stall.clean",
                      f"trap '' TERM; : > '{ready}'; exec sleep 40")
            attributes.parent.mkdir(exist_ok=True)
            attributes.write_text("* filter=stall\n")
            timeout = 60 if cancel else 0.01
        return await git_once(*args, cwd=cwd, timeout=timeout)

    monkeypatch.setattr(git_tracking, "_git_once", stall_first_add)
    monkeypatch.setattr(subprocess, "Popen", WaitingGit)
    (home_repo / "README.md").write_text("turn change\n")
    turn = asyncio.create_task(git_tracking.commit_turn_changes(
        home=home_repo, turn_id="interrupted", trigger="test",
    ))
    try:
        async with asyncio.timeout(60):
            await blocked_add.wait()
        if cancel:
            turn.cancel()
            with pytest.raises(asyncio.CancelledError):
                await turn
        else:
            await turn
            failures = [event for event in _read_events(tmp_path)
                        if event["type"] == "git_commit_failed"]
            assert [event["stage"] for event in failures] == ["add"]
        assert _repo_git(home_repo, "log", "-1", "--format=%s") == "seed"
    finally:
        turn.cancel()
        await asyncio.gather(turn, return_exceptions=True)
        attributes.unlink(missing_ok=True)

    lock_left_behind = lock.exists()
    await git_tracking.commit_turn_changes(home=home_repo, turn_id="next", trigger="test")
    assert _repo_git(home_repo, "log", "-1", "--format=%s") == "turn next (test)"
    assert _repo_git(home_repo, "show", "HEAD:README.md") == "turn change"
    assert not lock_left_behind
    await git_tracking.cancel_pending_pushes()


@pytest.mark.asyncio
@pytest.mark.parametrize("has_commit", [False, True], ids=["unborn", "checked-out"])
async def test_auto_commit_excludes_pr_repair_clone(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, has_commit: bool,
) -> None:
    source = home_repo
    if not has_commit:
        source = tmp_path / "empty-source"
        _repo_git(tmp_path, "init", "-q", "-b", "main", str(source))

    clone = ".mimir/cultivate/pr-publication/tmp-test/merge"
    _repo_git(home_repo, "clone", "-q", str(source), clone)
    (home_repo / ".gitignore").write_text("*\n!*/\n!.gitignore\n!README.md\n")
    (home_repo / "README.md").write_text("saved turn\n")

    # The home's ignore rules leave the clone itself eligible for staging.
    assert f"{clone}/" in _repo_git(
        home_repo, "ls-files", "--others", "--exclude-standard",
    ).splitlines()

    # Check the real index after each add so even a transient gitlink fails.
    home_commit_git = git_tracking._home_commit_git

    async def check_staging(*args: str, **kwargs: Any) -> git_tracking.GitResult:
        result = await home_commit_git(*args, **kwargs)
        if args[0] == "add":
            entries = _repo_git(home_repo, "ls-files", "--stage").splitlines()
            assert not any(entry.startswith("160000 ") for entry in entries), entries
        return result

    monkeypatch.setattr(git_tracking, "_home_commit_git", check_staging)
    try:
        await git_tracking.commit_turn_changes(
            turn_id="repair", trigger="test", home=home_repo,
        )
    finally:
        await git_tracking.cancel_pending_pushes()

    assert _repo_git(home_repo, "show", "HEAD:README.md") == "saved turn"
    entries = _repo_git(home_repo, "ls-tree", "-r", "HEAD").splitlines()
    assert not any(entry.startswith("160000 ") for entry in entries)
    assert ".mimir/" not in _repo_git(home_repo, "log", "-1", "--format=%B")
    assert _read_events(tmp_path) == []


@pytest.mark.asyncio
async def test_auto_commit_succeeds_with_ignored_controller_directory(
    home_repo: Path, tmp_path: Path,
) -> None:
    (home_repo / ".gitignore").write_text(".mimir/\n")
    _repo_git(home_repo, "add", ".gitignore")
    _repo_git(home_repo, "commit", "-qm", "ignore controller directory")
    runtime = home_repo / ".mimir" / "runtime.json"
    runtime.parent.mkdir()
    runtime.write_text("{}\n")
    (home_repo / "README.md").write_text("ordinary turn change\n")

    try:
        await git_tracking.commit_turn_changes(
            turn_id="ignored-controller", trigger="test", home=home_repo,
        )
    finally:
        await git_tracking.cancel_pending_pushes()

    assert _repo_git(home_repo, "show", "HEAD:README.md") == "ordinary turn change"
    assert _repo_git(home_repo, "ls-files", "--", ".mimir") == ""
    assert runtime.read_text() == "{}\n"
    assert _read_events(tmp_path) == []


@pytest.mark.asyncio
async def test_auto_commit_excludes_untracked_controller_symlink(
    home_repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    (home_repo / ".mimir").symlink_to("README.md")
    assert _repo_git(home_repo, "ls-files", "--others", "--exclude-standard", "--", ".mimir") == ".mimir"
    (home_repo / "README.md").write_text("ordinary turn change\n")

    home_commit_git = git_tracking._home_commit_git

    async def check_staging(*args: str, **kwargs: Any) -> git_tracking.GitResult:
        result = await home_commit_git(*args, **kwargs)
        if args[:2] == ("add", "-A"):
            assert _repo_git(home_repo, "ls-files", "--", ".mimir") == ""
        return result

    monkeypatch.setattr(git_tracking, "_home_commit_git", check_staging)
    try:
        await git_tracking.commit_turn_changes(turn_id="controller-symlink", trigger="test", home=home_repo)
    finally:
        await git_tracking.cancel_pending_pushes()

    assert _repo_git(home_repo, "show", "HEAD:README.md") == "ordinary turn change"
    assert _repo_git(home_repo, "ls-files", "--", ".mimir") == ""
    assert _repo_git(home_repo, "ls-tree", "HEAD", "--", ".mimir") == ""


@pytest.mark.asyncio
@pytest.mark.parametrize("pre_staged", [False, True])
async def test_auto_commit_stages_tracked_controller_deletions_but_not_new_files(
    home_repo: Path, tmp_path: Path, pre_staged: bool,
) -> None:
    tracked = home_repo / ".mimir" / "intentionally-tracked.txt"
    tracked.parent.mkdir()
    tracked.write_text("operator commit\n")
    relative = str(tracked.relative_to(home_repo))
    old_gitlink = ".mimir/old-clone"
    seed = _repo_git(home_repo, "rev-parse", "HEAD")
    _repo_git(home_repo, "add", "--", relative)
    _repo_git(home_repo, "update-index", "--add", "--cacheinfo", f"160000,{seed},{old_gitlink}")
    _repo_git(home_repo, "commit", "-qm", "seed tracked controller paths")
    previous = _repo_git(home_repo, "rev-parse", "HEAD")
    tracked.unlink()
    runtime = tracked.parent / "runtime.json"
    runtime.write_text("{}\n")
    if pre_staged:
        _repo_git(home_repo, "add", "-A", "--", ".mimir")
        assert ".mimir/runtime.json" in _repo_git(home_repo, "diff", "--cached", "--name-only")

    await git_tracking.commit_turn_changes(turn_id="controller-only", trigger="test", home=home_repo)
    assert _repo_git(home_repo, "rev-parse", "HEAD") == previous

    (home_repo / "README.md").write_text("other change\n")
    (home_repo / ".mimir-not-controller").write_text("also eligible\n")
    nested = home_repo / "sub" / ".mimir" / "file"
    nested.parent.mkdir(parents=True)
    nested.write_text("nested file\n")
    try:
        await git_tracking.commit_turn_changes(turn_id="mixed", trigger="test", home=home_repo)
    finally:
        await git_tracking.cancel_pending_pushes()

    assert _repo_git(home_repo, "show", "HEAD:README.md") == "other change"
    assert _repo_git(home_repo, "show", "HEAD:.mimir-not-controller") == "also eligible"
    assert _repo_git(home_repo, "show", "HEAD:sub/.mimir/file") == "nested file"
    deleted = _repo_git(home_repo, "diff", "--name-only", "--diff-filter=D", previous, "HEAD")
    assert set(deleted.splitlines()) == {relative, old_gitlink}
    expected = ".mimir/runtime.json" if pre_staged else ""
    assert _repo_git(home_repo, "ls-tree", "-r", "--name-only", "HEAD", "--", ".mimir") == expected
    assert _repo_git(home_repo, "ls-files", "--", ".mimir") == expected
    assert runtime.read_text() == "{}\n"
    assert _read_events(tmp_path) == []


@pytest.mark.asyncio
async def test_auto_commit_skips_and_reports_unignored_embedded_repositories(
    home_repo: Path, tmp_path: Path,
) -> None:
    unborn = "scratch/repair [old]\nworktree"
    clone = "sandbox/clone"
    _repo_git(home_repo, "init", "-q", unborn)
    _repo_git(home_repo, "clone", "-q", str(home_repo), clone)
    _repo_git(home_repo, "init", "-q", "sandbox/ignored")
    (home_repo / ".gitignore").write_text("/sandbox/ignored/\n")
    sibling = "scratch/repair o\nworktree"
    (home_repo / sibling).write_text("literal match only\n")
    (home_repo / "README.md").write_text("ordinary change\n")

    try:
        await git_tracking.commit_turn_changes(turn_id="embedded", trigger="test", home=home_repo)
    finally:
        await git_tracking.cancel_pending_pushes()

    assert _repo_git(home_repo, "show", "HEAD:README.md") == "ordinary change"
    assert _repo_git(home_repo, "show", f"HEAD:{sibling}") == "literal match only"
    entries = _repo_git(home_repo, "ls-tree", "-r", "HEAD").splitlines()
    assert not any(entry.startswith("160000 ") for entry in entries)
    events = _read_events(tmp_path)
    assert [event["type"] for event in events] == ["git_embedded_repo_skipped"]
    assert events[0]["turn_id"] == "embedded"
    assert events[0]["count"] == 2
    assert sorted(events[0]["paths"]) == [clone, unborn]

    previous = _repo_git(home_repo, "rev-parse", "HEAD")
    await git_tracking.commit_turn_changes(turn_id="only-embedded", trigger="test", home=home_repo)
    assert _repo_git(home_repo, "rev-parse", "HEAD") == previous
    assert _read_events(tmp_path) == events

    for repo in (unborn, clone):
        (home_repo / repo).rename(tmp_path / Path(repo).name)
    await git_tracking.commit_turn_changes(turn_id="clear", trigger="test", home=home_repo)
    assert _read_events(tmp_path) == events

    for repo in (unborn, clone):
        (tmp_path / Path(repo).name).rename(home_repo / repo)
    await git_tracking.commit_turn_changes(turn_id="restored", trigger="test", home=home_repo)
    new_event, = _read_events(tmp_path)[len(events):]
    assert new_event["type"] == "git_embedded_repo_skipped"
    assert new_event["turn_id"] == "restored"
    assert sorted(new_event["paths"]) == [clone, unborn]


@pytest.mark.asyncio
async def test_embedded_repo_event_caps_paths_and_deduplicates_the_full_set_per_home(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = [f"scratch/repo-{index:02d}" for index in range(11)]
    changed = [*paths[:10], "scratch/repo-11"]
    smaller = paths[:10]

    def scan_result(repos: list[str]) -> tuple[int, bytes, bytes]:
        return 0, b"".join(f"{path}/\0".encode() for path in repos), b""

    monkeypatch.setattr(git_tracking, "_git_bytes", AsyncMock(side_effect=[
        scan_result(paths),
        scan_result(paths[::-1]),
        scan_result(paths),
        scan_result(changed),
        scan_result(smaller),
        scan_result([]),
        scan_result(changed),
    ]))

    for home, turn_id in (
        (home_repo, "initial"),
        (home_repo, "reordered"),
        (tmp_path / "other-home", "other-home"),
        (home_repo, "changed-outside-sample"),
        (home_repo, "smaller-set"),
        (home_repo, "empty-scan"),
        (home_repo, "restored"),
    ):
        await git_tracking._embedded_repo_exclusions(".", home=home, turn_id=turn_id, for_turn=True)

    events = _read_events(tmp_path)
    assert [(event["turn_id"], event["count"]) for event in events] == [
        ("initial", 11),
        ("other-home", 11),
        ("changed-outside-sample", 11),
        ("smaller-set", 10),
        ("restored", 11),
    ]
    for event in events:
        assert event["type"] == "git_embedded_repo_skipped"
        assert event["paths"] == paths[:10]


@pytest.mark.asyncio
async def test_embedded_repo_scan_failure_reports_add_failure_without_committing(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    head = _repo_git(home_repo, "rev-parse", "HEAD")
    (home_repo / "README.md").write_text("ordinary turn change\n")
    git_bytes = git_tracking._git_bytes

    async def fail_scan(*args: str, **kwargs: Any) -> tuple[int | None, bytes, bytes]:
        if args[0] == "ls-files":
            return 128, b"", b"simulated embedded repository scan failure"
        return await git_bytes(*args, **kwargs)

    monkeypatch.setattr(git_tracking, "_git_bytes", fail_scan)
    await git_tracking.commit_turn_changes(turn_id="failed-scan", trigger="test", home=home_repo)

    assert _repo_git(home_repo, "rev-parse", "HEAD") == head
    assert git_tracking._pending_push_task is None
    failure, = [event for event in _read_events(tmp_path) if event["type"] == "git_commit_failed"]
    assert failure["stage"] == "add"
    assert "simulated embedded repository scan failure" in failure["error"]


def _short_debounce(
    monkeypatch: pytest.MonkeyPatch, seconds: float = 0.05,
) -> None:
    """Compress the 60s spec window to something test-friendly."""
    monkeypatch.setattr(git_tracking, "DEBOUNCE_SECONDS", seconds)


@pytest.fixture
def retry_gate(monkeypatch: pytest.MonkeyPatch):
    """Hold each real retry until its owner explicitly releases it."""
    entered = asyncio.Queue()
    real_retry = git_tracking._retry_push

    async def gated_retry(**kwargs: Any) -> None:
        release = asyncio.Event()
        entered.put_nowait(release)
        await release.wait()
        await real_retry(**{**kwargs, "delay": 0.0})

    monkeypatch.setattr(git_tracking, "_retry_push", gated_retry)
    return entered


# Task/event joins below share pytest's 300s whole-test hang ceiling. Real Git
# startup is not a per-stage timing assertion.


# ─── disabled-flag and missing-repo paths ───────────────────────────


@pytest.mark.asyncio
async def test_disabled_flag_is_full_noop(home_repo: Path, tmp_path: Path) -> None:
    # Make a tracked-eligible change; we should still NOT see a commit.
    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "x.md").write_text("dirty\n")
    await git_tracking.commit_turn_changes(
        turn_id="t1", trigger="user_message", home=home_repo, enabled=False,
    )
    log = subprocess.run(
        ["git", "log", "--oneline"],
        cwd=home_repo, capture_output=True, text=True, check=True,
    )
    assert log.stdout.strip().count("\n") == 0  # only the seed commit
    assert _read_events(tmp_path) == []


@pytest.mark.asyncio
async def test_uninit_home_silent_skip(tmp_path: Path) -> None:
    # No .git directory — PR 4a may run before mimir setup landed.
    home = tmp_path / "fresh-home"
    home.mkdir()
    await git_tracking.commit_turn_changes(
        turn_id="t1", trigger="user_message", home=home, enabled=True,
    )
    # Silent: no events, no .git created.
    assert _read_events(tmp_path) == []
    assert not (home / ".git").exists()


# ─── empty-porcelain fast path ──────────────────────────────────────


@pytest.mark.asyncio
async def test_empty_porcelain_no_commit_no_push(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _short_debounce(monkeypatch)
    pre = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=home_repo, capture_output=True, text=True, check=True,
    ).stdout.strip()

    await git_tracking.commit_turn_changes(
        turn_id="t1", trigger="user_message", home=home_repo, enabled=True,
    )
    post = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=home_repo, capture_output=True, text=True, check=True,
    ).stdout.strip()

    assert pre == post  # no new commit
    # And critically: no push was scheduled (tracked via module state).
    assert git_tracking._pending_push_task is None
    # Wait past debounce just to make sure nothing fires asynchronously.
    await asyncio.sleep(0.1)
    assert _read_events(tmp_path) == []


# ─── commit + push happy path ───────────────────────────────────────


@pytest.mark.asyncio
async def test_auto_commit_syncs_tracked_controller_update_with_remote_advance(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _short_debounce(monkeypatch, 0)
    controller_path = ".mimir/operator.txt"
    controller = home_repo / controller_path
    controller.parent.mkdir()
    controller.write_text("initial controller value\n")
    _repo_git(home_repo, "add", "--", controller_path)
    _repo_git(home_repo, "commit", "-qm", "track controller file")

    upstream = tmp_path / "upstream.git"
    remote_work = tmp_path / "remote-work"
    _repo_git(tmp_path, "init", "--bare", "-q", "-b", "main", str(upstream))
    _repo_git(home_repo, "remote", "add", "origin", str(upstream))
    _repo_git(home_repo, "push", "-qu", "origin", "main")
    _repo_git(tmp_path, "clone", "-q", str(upstream), str(remote_work))
    (remote_work / "remote.txt").write_text("remote advance\n")
    _repo_git(remote_work, "add", "remote.txt")
    _repo_git(
        remote_work, "-c", "user.name=remote", "-c", "user.email=remote@example.com",
        "-c", "commit.gpgsign=false", "commit", "-qm", "remote advance",
    )
    _repo_git(remote_work, "push", "-q", "origin", "main")
    remote_advance = _repo_git(remote_work, "rev-parse", "HEAD")

    controller.write_text("updated controller value\n")
    (home_repo / "README.md").write_text("ordinary turn change\n")
    try:
        await git_tracking.commit_turn_changes(turn_id="mixed", trigger="test", home=home_repo)
        push = git_tracking._pending_push_task
        assert push is not None
        await push
    finally:
        await git_tracking.cancel_pending_pushes()

    assert _repo_git(home_repo, "rev-parse", "HEAD^") == remote_advance
    assert _repo_git(home_repo, "rev-parse", "HEAD") == _repo_git(upstream, "rev-parse", "main")
    assert _repo_git(upstream, "show", f"main:{controller_path}") == "updated controller value"
    assert _repo_git(upstream, "show", "main:README.md") == "ordinary turn change"
    assert _repo_git(home_repo, "status", "--porcelain") == ""


@pytest.mark.asyncio
async def test_commit_and_schedule_push(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _short_debounce(monkeypatch, 0.05)
    # PR 4b: ``_debounced_push`` skips silently when no remote is
    # configured. We want to see the push *attempt* fail here, so add
    # a remote pointing to a nonexistent path — push will then attempt
    # the dial and surface a GitError → git_push_failed event.
    subprocess.run(
        ["git", "remote", "add", "origin", str(tmp_path / "nonexistent.git")],
        cwd=home_repo, check=True,
    )
    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "x.md").write_text("hello\n")

    await git_tracking.commit_turn_changes(
        turn_id="t1", trigger="user_message", home=home_repo, enabled=True,
    )

    # Commit landed.
    log = subprocess.run(
        ["git", "log", "--oneline"],
        cwd=home_repo, capture_output=True, text=True, check=True,
    ).stdout
    assert log.count("\n") == 2  # seed + new commit
    assert "turn t1 (user_message)" in subprocess.run(
        ["git", "log", "-1", "--format=%B"],
        cwd=home_repo, capture_output=True, text=True, check=True,
    ).stdout

    # Wait for the debounced push to fire and fail (no remote set).
    assert git_tracking._pending_push_task is not None
    await git_tracking._pending_push_task
    events = _read_events(tmp_path)
    push_failures = [e for e in events if e["type"] == "git_push_failed"]
    assert len(push_failures) == 1
    assert push_failures[0]["turn_id"] == "t1"


@pytest.mark.asyncio
async def test_commit_holds_per_home_lock_during_stage_and_commit(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#482: the ``git add -A`` / ``commit`` critical section runs under the
    per-home lock, so concurrent turns sharing the repo can't race the index."""
    _short_debounce(monkeypatch, 0.01)
    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "x.md").write_text("hello\n")

    lock = git_tracking._get_lock(home_repo)
    orig_git = git_tracking._git
    locked_during: dict[tuple[str, ...], bool] = {}

    async def spy_git(*args: str, **kwargs: Any) -> Any:
        if args[0] in ("add", "reset", "commit"):
            locked_during[args[:2]] = lock.locked()
        return await orig_git(*args, **kwargs)

    monkeypatch.setattr(git_tracking, "_git", spy_git)
    await git_tracking.commit_turn_changes(
        turn_id="t-lock", trigger="user_message", home=home_repo, enabled=True,
    )
    # The stage + commit ran while the per-home lock was held...
    assert locked_during == {
        ("add", "-A"): True,
        ("reset", "-q"): True,
        ("add", "-u"): True,
        ("commit", "-m"): True,
    }
    # ...and the lock is released afterward (no leak; the push runs unlocked).
    assert lock.locked() is False
    if git_tracking._pending_push_task is not None:
        git_tracking._pending_push_task.cancel()


@pytest.mark.asyncio
async def test_retry_push_holds_per_home_lock_during_remote_sync(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#692 review: the retry push path runs ``_sync_remote_before_push`` (pull
    --rebase + reset/add/commit reconcile) under the per-home lock too, so a
    retry waking mid-turn can't race a live-turn commit's index/HEAD writes."""
    lock = git_tracking._get_lock(home_repo)
    locked_during_sync: dict[str, bool] = {}

    async def spy_sync(*, home: Path, turn_id: str, branch: str | None) -> bool:
        locked_during_sync["held"] = lock.locked()
        return True

    async def fake_has_origin(home: Path) -> bool:
        return True

    orig_git = git_tracking._git

    async def spy_git(*args: str, **kwargs: Any) -> Any:
        if args and args[0] == "push":
            return ""  # no-op the network push (no real remote in this test)
        return await orig_git(*args, **kwargs)

    monkeypatch.setattr(git_tracking, "_sync_remote_before_push", spy_sync)
    monkeypatch.setattr(git_tracking, "_has_origin_remote", fake_has_origin)
    monkeypatch.setattr(git_tracking, "_git", spy_git)

    await git_tracking._retry_push(
        home=home_repo, delay=0.0, attempt=0, turn_id="t-retry",
    )

    # The remote sync ran while the per-home lock was held...
    assert locked_during_sync.get("held") is True
    # ...and the lock is released afterward.
    assert lock.locked() is False


# ─── pull --rebase before push (#340) ───────────────────────────────


@pytest.mark.asyncio
async def test_debounced_push_pulls_rebase_before_push(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#340: the debounced push pulls --rebase first, so a merged PR (e.g. an
    approved core-memory change) flows into the live home before we push."""
    _short_debounce(monkeypatch, 0.05)
    upstream = tmp_path / "up.git"
    subprocess.run(
        ["git", "init", "--bare", "-q", "-b", "main", str(upstream)],
        check=True,
    )
    subprocess.run(
        ["git", "remote", "add", "origin", str(upstream)],
        cwd=home_repo, check=True,
    )
    subprocess.run(
        ["git", "push", "-q", "-u", "origin", "main"],
        cwd=home_repo, check=True,
    )

    calls: list[tuple[str, ...]] = []
    real_git = git_tracking._git

    async def recording_git(*args: str, **kwargs: Any) -> Any:
        calls.append(args)
        return await real_git(*args, **kwargs)

    monkeypatch.setattr(git_tracking, "_git", recording_git)

    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "x.md").write_text("hello\n")
    await git_tracking.commit_turn_changes(
        turn_id="t1", trigger="user_message", home=home_repo, enabled=True,
    )
    assert git_tracking._pending_push_task is not None
    await git_tracking._pending_push_task

    seq = [" ".join(a) for a in calls]
    pull_idx = next(i for i, s in enumerate(seq) if s.startswith("pull --rebase"))
    push_idx = next(
        i for i, s in enumerate(seq)
        if s == "push" or s.startswith("push origin HEAD:")
    )
    assert pull_idx < push_idx
    events = _read_events(tmp_path)
    failures = [
        e for e in events
        if e["type"] in ("git_push_failed", "git_pull_blocked")
    ]
    assert not failures
    assert [e for e in events if e["type"] == "git_push_ok"]


@pytest.mark.asyncio
async def test_debounced_push_aborts_rebase_and_skips_push_on_pull_failure(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If pull --rebase fails (e.g. a conflict), abort to leave the tree clean,
    log git_pull_blocked, and skip the push this cycle (a later one catches up)."""
    _short_debounce(monkeypatch, 0.05)
    upstream = tmp_path / "up.git"
    subprocess.run(
        ["git", "init", "--bare", "-q", "-b", "main", str(upstream)],
        check=True,
    )
    subprocess.run(
        ["git", "remote", "add", "origin", str(upstream)],
        cwd=home_repo, check=True,
    )
    subprocess.run(
        ["git", "push", "-q", "-u", "origin", "main"],
        cwd=home_repo, check=True,
    )

    calls: list[tuple[str, ...]] = []
    real_git = git_tracking._git

    async def flaky_git(*args: str, **kwargs: Any) -> Any:
        calls.append(args)
        if args[:2] == ("pull", "--rebase"):
            raise git_tracking.GitError(1, "simulated rebase conflict", args, stdout="")
        if args[:2] == ("rebase", "--abort"):
            # Pretend a rebase was in progress and got aborted → conflict path
            # (rebase --abort succeeding is how the code detects a real conflict).
            return git_tracking.GitResult(stdout="", stderr="")
        if len(args) >= 3 and args[0] == "diff" and args[1] == "--name-only":
            # Non-proposal-surface remote change: not safe for the #368
            # redundant/superseded-proposal reconciliation path.
            return git_tracking.GitResult(stdout="memory/conflict.md\n", stderr="")
        if args[:2] == ("reset", "--soft"):
            raise git_tracking.GitError(
                1, "simulated unsafe reconcile", args, stdout=""
            )
        return await real_git(*args, **kwargs)

    monkeypatch.setattr(git_tracking, "_git", flaky_git)

    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "y.md").write_text("hi\n")
    await git_tracking.commit_turn_changes(
        turn_id="t2", trigger="user_message", home=home_repo, enabled=True,
    )
    assert git_tracking._pending_push_task is not None
    await git_tracking._pending_push_task

    # Let the retry task that was scheduled for the blocked pull shut down before
    # inspecting the call log; this test is about the debounced push cycle, not
    # the later retry path.
    for task in list(git_tracking._push_retry_tasks.values()):
        if task is not None and not task.done():
            task.cancel()
    await asyncio.sleep(0)

    seq = [" ".join(a) for a in calls]
    first_abort_idx = seq.index("rebase --abort")
    before_retry = seq[: first_abort_idx + 1]
    assert any(s.startswith("pull --rebase") for s in before_retry)
    # cleaned up the half-applied rebase, then skipped push for this cycle.
    assert "rebase --abort" in before_retry
    pushed = any(
        s == "push" or s.startswith("push origin HEAD:")
        for s in before_retry
    )
    assert not pushed
    blocked = [e for e in _read_events(tmp_path) if e["type"] == "git_pull_blocked"]
    assert blocked and blocked[0]["turn_id"] == "t2"


# ─── debounce coalescing ────────────────────────────────────────────


@pytest.mark.asyncio
async def test_debounce_coalesces_burst_to_single_push(
    home_repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Five rapid commits produce five commits but one completed push task.

    A controlled worker owns its release event, so the assertion measures the
    component's cancellation behavior rather than scheduler or Git subprocess
    timing.  Separate push-path tests cover the real worker.
    """
    release_push = asyncio.Event()
    completed_pushes: list[tuple[str, Path]] = []

    async def controlled_push(*, turn_id: str, home: Path) -> None:
        try:
            await release_push.wait()
        except asyncio.CancelledError:
            return
        completed_pushes.append((turn_id, home))

    monkeypatch.setattr(git_tracking, "_debounced_push", controlled_push)

    (home_repo / "memory").mkdir()

    for i in range(5):
        (home_repo / "memory" / f"file{i}.md").write_text(f"v{i}\n")
        await git_tracking.commit_turn_changes(
            turn_id=f"t{i}", trigger="user_message", home=home_repo, enabled=True,
        )
        # Let each worker reach its component-owned event before the next
        # commit cancels it.  No wall-clock timer participates.
        await asyncio.sleep(0)

    # 5 commits landed on the branch.
    log = subprocess.run(
        ["git", "log", "--oneline"],
        cwd=home_repo, capture_output=True, text=True, check=True,
    ).stdout
    assert log.count("\n") == 6  # seed + 5

    # Release all non-cancelled workers.  Only the final scheduled task may
    # complete; the prior four were cancelled by the component under test.
    assert git_tracking._pending_push_task is not None
    release_push.set()
    try:
        await git_tracking._pending_push_task
    except asyncio.CancelledError:
        pass

    assert completed_pushes == [("t4", home_repo)]


@pytest.mark.asyncio
async def test_debounce_reset_cancels_prior_task(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A second commit before the debounce expires must cancel the
    prior pending push task and schedule a new one."""
    entered = asyncio.Queue()
    release = asyncio.Event()

    async def controlled_push(**kwargs: Any) -> None:
        entered.put_nowait(kwargs["turn_id"])
        await release.wait()

    monkeypatch.setattr(git_tracking, "_debounced_push", controlled_push)

    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "a.md").write_text("a\n")
    await git_tracking.commit_turn_changes(
        turn_id="t1", trigger="user_message", home=home_repo, enabled=True,
    )
    first_task = git_tracking._pending_push_task
    assert first_task is not None
    assert await entered.get() == "t1"
    assert not first_task.done()

    (home_repo / "memory" / "b.md").write_text("b\n")
    await git_tracking.commit_turn_changes(
        turn_id="t2", trigger="user_message", home=home_repo, enabled=True,
    )
    second_task = git_tracking._pending_push_task
    assert second_task is not None
    assert second_task is not first_task
    assert await entered.get() == "t2"
    assert first_task.cancelling()
    with pytest.raises(asyncio.CancelledError):
        await first_task
    assert first_task.cancelled()

    # No push event should have fired during the debounce window.
    events = _read_events(tmp_path)
    assert [e for e in events if e["type"] == "git_push_failed"] == []

    # Cancel the new one to keep the test fast.
    second_task.cancel()
    try:
        await second_task
    except asyncio.CancelledError:
        pass


# ─── error paths ────────────────────────────────────────────────────


_INDEX_LOCK_ERROR = (
    "fatal: Unable to create '/tmp/home/.git/index.lock': File exists.\n"
    "Another git process seems to be running in this repository."
)


@pytest.mark.asyncio
async def test_git_retries_transient_index_lock_collision(
    home_repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#880: a cross-process lock collision can clear during bounded backoff."""
    real_git_once = git_tracking._git_once
    real_sleep = asyncio.sleep
    attempts = 0
    sleeps: list[float] = []

    async def transient_once(*args: str, **kwargs: Any) -> Any:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise git_tracking.GitError(128, _INDEX_LOCK_ERROR, args)
        return await real_git_once(*args, **kwargs)

    async def no_wait(delay: float) -> None:
        if attempts == 1:
            sleeps.append(delay)
        else:
            await real_sleep(delay)

    monkeypatch.setattr(git_tracking, "_git_once", transient_once)
    monkeypatch.setattr(git_tracking.asyncio, "sleep", no_wait)
    monkeypatch.setattr(git_tracking, "INDEX_LOCK_RETRY_JITTER_SECONDS", 0.0)

    result = await git_tracking._git("add", "-A", cwd=home_repo)

    assert isinstance(result, git_tracking.GitResult)
    assert attempts == 2
    assert sleeps == [git_tracking.INDEX_LOCK_RETRY_DELAYS[0]]


@pytest.mark.asyncio
async def test_commit_succeeds_after_real_index_lock_is_released(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The real Git collision clears during backoff and the turn commit lands."""
    lock_path = home_repo / ".git" / "index.lock"
    lock_path.write_bytes(b"")
    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "eventual.md").write_text("eventual\n")
    monkeypatch.setattr(git_tracking, "INDEX_LOCK_RETRY_DELAYS", (0.05, 0.05))
    monkeypatch.setattr(git_tracking, "INDEX_LOCK_RETRY_JITTER_SECONDS", 0.0)
    real_git_once = git_tracking._git_once
    first_add_collision = asyncio.Event()
    add_attempts = 0

    async def observe_real_git(*args: str, **kwargs: Any) -> Any:
        nonlocal add_attempts
        if args[:2] == ("add", "-A"):
            add_attempts += 1
        try:
            return await real_git_once(*args, **kwargs)
        except git_tracking.GitError:
            if args[:2] == ("add", "-A"):
                first_add_collision.set()
            raise

    async def release_lock() -> None:
        await first_add_collision.wait()
        lock_path.unlink()

    monkeypatch.setattr(git_tracking, "_git_once", observe_real_git)
    releaser = asyncio.create_task(release_lock())
    await git_tracking.commit_turn_changes(
        turn_id="t-eventual",
        trigger="user_message",
        home=home_repo,
        enabled=True,
    )
    await releaser

    assert add_attempts >= 2
    message = subprocess.run(
        ["git", "log", "-1", "--format=%B"],
        cwd=home_repo,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert "turn t-eventual (user_message)" in message
    assert not [
        event for event in _read_events(tmp_path)
        if event["type"] == "git_commit_failed"
    ]
    if git_tracking._pending_push_task is not None:
        git_tracking._pending_push_task.cancel()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("args", "stderr"),
    [
        (("fetch", "origin", "main"), "fatal: Authentication failed"),
        (("add", "-A"), "fatal: Unable to create '.git/index.lock': Permission denied"),
        (("add", "-A"), "fatal: Unable to create '.git/index.lock': No space left on device"),
        (("status", "--porcelain"), _INDEX_LOCK_ERROR),
    ],
)
async def test_git_does_not_retry_non_collision_failure(
    home_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    args: tuple[str, ...],
    stderr: str,
) -> None:
    """Auth, permissions, disk, and read-only-command failures remain immediate."""
    attempts = 0

    async def failure(*call_args: str, **kwargs: Any) -> Any:
        nonlocal attempts
        attempts += 1
        raise git_tracking.GitError(128, stderr, call_args)

    monkeypatch.setattr(git_tracking, "_git_once", failure)

    with pytest.raises(git_tracking.GitError) as exc_info:
        await git_tracking._git(*args, cwd=home_repo)

    assert attempts == 1
    assert exc_info.value.attempts == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("subcommand", ["add", "commit", "fetch", "pull", "reset"])
async def test_git_retry_scope_covers_index_touching_commands(
    home_repo: Path, monkeypatch: pytest.MonkeyPatch, subcommand: str,
) -> None:
    attempts = 0

    async def collision_then_success(*args: str, **kwargs: Any) -> Any:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise git_tracking.GitError(128, _INDEX_LOCK_ERROR, args)
        return git_tracking.GitResult(stdout="", stderr="")

    monkeypatch.setattr(git_tracking, "_git_once", collision_then_success)
    monkeypatch.setattr(git_tracking, "INDEX_LOCK_RETRY_DELAYS", (0.0,))
    monkeypatch.setattr(git_tracking, "INDEX_LOCK_RETRY_JITTER_SECONDS", 0.0)

    await git_tracking._git(subcommand, cwd=home_repo)

    assert attempts == 2


@pytest.mark.asyncio
async def test_exhausted_index_lock_retries_report_attempts_without_deleting_lock(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A persistent lock fails closed and leaves the lock untouched."""
    lock_path = home_repo / ".git" / "index.lock"
    lock_path.write_bytes(b"owner marker")
    monkeypatch.setattr(git_tracking, "INDEX_LOCK_RETRY_DELAYS", (0.0, 0.0))
    monkeypatch.setattr(git_tracking, "INDEX_LOCK_RETRY_JITTER_SECONDS", 0.0)

    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "blocked.md").write_text("blocked\n")
    await git_tracking.commit_turn_changes(
        turn_id="t-index-lock",
        trigger="user_message",
        home=home_repo,
        enabled=True,
    )

    failures = [
        event for event in _read_events(tmp_path)
        if event["type"] == "git_commit_failed"
    ]
    assert len(failures) == 1
    assert failures[0]["stage"] == "add"
    assert failures[0]["attempts"] == 3
    assert "after 3 attempts" in failures[0]["error"]
    assert lock_path.exists()
    assert lock_path.read_bytes() == b"owner marker"
    assert not [
        event for event in _read_events(tmp_path)
        if event["type"] == "git_index_lock_stale"
    ]
    assert git_tracking._pending_push_task is None


@pytest.mark.asyncio
async def test_stale_index_lock_episode_emits_once_recovers_and_can_recur(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock_path = home_repo / ".git" / "index.lock"
    lock_path.write_bytes(b"owner marker")
    # This episode remains blocked: a live user forbids automatic recovery.
    monkeypatch.setattr(git_tracking, "_home_repo_has_live_users", lambda *a: True)
    monkeypatch.setattr(git_tracking, "INDEX_LOCK_RETRY_DELAYS", (0.0,))
    monkeypatch.setattr(git_tracking, "INDEX_LOCK_RETRY_JITTER_SECONDS", 0.0)

    (home_repo / "memory").mkdir()
    note = home_repo / "memory" / "blocked.md"
    note.write_text("blocked\n")

    # A live-looking lock retains the existing retry/failure behavior but does
    # not begin an operator-visible stale episode.
    await git_tracking.commit_turn_changes(
        turn_id="young", trigger="user_message", home=home_repo, enabled=True,
    )
    assert not [
        event for event in _read_events(tmp_path)
        if event["type"] == "git_index_lock_stale"
    ]

    old_mtime = time.time() - git_tracking.INDEX_LOCK_STALE_SECONDS - 1
    os.utime(lock_path, (old_mtime, old_mtime))
    await git_tracking.commit_turn_changes(
        turn_id="stale", trigger="user_message", home=home_repo, enabled=True,
    )
    await git_tracking.commit_turn_changes(
        turn_id="same-episode", trigger="user_message", home=home_repo, enabled=True,
    )

    stale = [
        event for event in _read_events(tmp_path)
        if event["type"] == "git_index_lock_stale"
    ]
    assert len(stale) == 1
    assert stale[0]["path"] == str(lock_path)
    assert stale[0]["age_seconds"] >= git_tracking.INDEX_LOCK_STALE_SECONDS
    assert stale[0]["failure_count"] == 2
    assert stale[0]["blocked_commits"] == 2
    assert stale[0]["blocked_pulls"] == 0
    assert lock_path.read_bytes() == b"owner marker"

    lock_path.unlink()
    await git_tracking.commit_turn_changes(
        turn_id="recovered", trigger="user_message", home=home_repo, enabled=True,
    )
    recovered = [
        event for event in _read_events(tmp_path)
        if event["type"] == "git_index_lock_recovered"
    ]
    assert len(recovered) == 1
    assert recovered[0]["failure_count"] == 3

    note.write_text("blocked again\n")
    lock_path.write_bytes(b"new owner")
    os.utime(lock_path, (old_mtime, old_mtime))
    await git_tracking.commit_turn_changes(
        turn_id="new-episode", trigger="user_message", home=home_repo, enabled=True,
    )
    stale = [
        event for event in _read_events(tmp_path)
        if event["type"] == "git_index_lock_stale"
    ]
    assert len(stale) == 2
    assert stale[1]["failure_count"] == 1
    assert lock_path.read_bytes() == b"new owner"


@pytest.mark.asyncio
async def test_stale_index_lock_counts_blocked_pulls_and_commits(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock_path = home_repo / ".git" / "index.lock"
    lock_path.write_bytes(b"owner")
    monkeypatch.setattr(git_tracking, "_home_repo_has_live_users", lambda *a: True)
    monkeypatch.setattr(git_tracking, "INDEX_LOCK_RETRY_DELAYS", (0.0,))
    monkeypatch.setattr(git_tracking, "INDEX_LOCK_RETRY_JITTER_SECONDS", 0.0)

    await git_tracking._record_index_lock_block(
        home=home_repo,
        turn_id="pull",
        operation="pull",
        exc=git_tracking.GitError(128, _INDEX_LOCK_ERROR, ("pull", "--rebase"), attempts=2),
    )

    old_mtime = time.time() - git_tracking.INDEX_LOCK_STALE_SECONDS - 1
    os.utime(lock_path, (old_mtime, old_mtime))
    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "blocked.md").write_text("blocked\n")
    await git_tracking.commit_turn_changes(
        turn_id="commit", trigger="user_message", home=home_repo, enabled=True,
    )

    stale = [
        event for event in _read_events(tmp_path)
        if event["type"] == "git_index_lock_stale"
    ]
    assert len(stale) == 1
    assert stale[0]["failure_count"] == 2
    assert stale[0]["blocked_commits"] == 1
    assert stale[0]["blocked_pulls"] == 1
    assert lock_path.read_bytes() == b"owner"


@pytest.fixture
def home_lock_probe(home_repo, tmp_path, monkeypatch):
    """Own the complete process view; never depend on the test runner's cwd."""
    from functools import partial

    proc = tmp_path / "proc"
    pid = proc / "123"
    pid.mkdir(parents=True)
    (pid / "cwd").symlink_to(tmp_path, target_is_directory=True)
    (pid / "fd").mkdir()
    monkeypatch.setattr(
        git_tracking, "_home_repo_has_live_users",
        partial(git_tracking._home_repo_has_live_users, proc_root=proc),
    )
    monkeypatch.setattr(git_tracking, "INDEX_LOCK_RETRY_DELAYS", (0.0, 0.0, 0.0))
    monkeypatch.setattr(git_tracking, "INDEX_LOCK_RETRY_JITTER_SECONDS", 0.0)
    monkeypatch.setattr(git_tracking, "INDEX_LOCK_OBSERVATION_SECONDS", 0.0)
    return pid


def _old_home_lock(home, content=b""):
    lock = home / ".git" / "index.lock"
    lock.write_bytes(content)
    old = time.time() - git_tracking.INDEX_LOCK_STALE_SECONDS - 10
    os.utime(lock, (old, old))
    return lock


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["add", "commit"])
@pytest.mark.parametrize("content", [b"", b"unchanged abandoned index"])
async def test_stale_home_lock_recovery_commits(
    home_repo, tmp_path, home_lock_probe, monkeypatch, stage, content,
):
    real_once = git_tracking._git_once
    attempts = 0
    command = ("add", "-A") if stage == "add" else ("commit", "-m")
    lock = home_repo / ".git" / "index.lock"
    outbox = home_repo / "state/social-outbox"
    outbox.mkdir(parents=True)
    (outbox / "unreviewed.md").write_text("must not commit\n")
    (home_repo / "README.md").write_text("durable turn\n")

    async def observe(*args, **kwargs):
        nonlocal attempts
        assert kwargs["cwd"] == home_repo
        if args[:2] == command:
            if attempts == 0:
                _old_home_lock(home_repo, content)
            attempts += 1
        return await real_once(*args, **kwargs)

    monkeypatch.setattr(git_tracking, "_git_once", observe)
    await git_tracking.commit_turn_changes(
        home=home_repo, turn_id="stale-recovery", trigger="test",
    )
    assert attempts == 5  # four existing attempts plus exactly one recovery retry
    assert not lock.exists()
    events = _read_events(tmp_path)
    recovered = [e for e in events if e["type"] == "git_stale_lock_recovered"]
    assert len(recovered) == 1
    assert recovered[0]["age_seconds"] >= git_tracking.INDEX_LOCK_STALE_SECONDS
    assert recovered[0]["size"] == len(content)
    assert not [e for e in events if e["type"] == "git_commit_failed"]
    info = subprocess.run(
        ["git", "log", "-1", "--format=%an <%ae>%n%B"],
        cwd=home_repo, check=True, capture_output=True, text=True,
    ).stdout
    assert "test <test@example.com>" in info
    assert "turn stale-recovery (test)" in info
    paths = subprocess.run(
        ["git", "ls-tree", "-r", "--name-only", "HEAD"],
        cwd=home_repo, check=True, capture_output=True, text=True,
    ).stdout
    assert "social-outbox" not in paths


@pytest.mark.asyncio
@pytest.mark.parametrize("owner", ["cwd", "subdirectory", "fd", "cwd-missing-fd"])
async def test_live_process_prevents_home_lock_recovery(
    home_repo, tmp_path, home_lock_probe, owner,
):
    lock = _old_home_lock(home_repo)
    pid = home_lock_probe
    if owner in {"cwd", "subdirectory"}:
        cwd = home_repo
        if owner == "subdirectory":
            cwd = home_repo / "memory"
            cwd.mkdir()
        (pid / "cwd").unlink()
        (pid / "cwd").symlink_to(cwd, target_is_directory=True)
    else:
        (pid / "fd/7").symlink_to(lock)
        if owner == "cwd-missing-fd":
            (pid / "cwd").unlink()
    (home_repo / "README.md").write_text("blocked\n")
    await git_tracking.commit_turn_changes(home=home_repo, turn_id="live", trigger="test")
    assert lock.exists()
    events = _read_events(tmp_path)
    assert len([e for e in events if e["type"] == "git_commit_failed"]) == 1
    assert not [e for e in events if e["type"] == "git_stale_lock_recovered"]


@pytest.mark.asyncio
async def test_fresh_home_lock_is_not_recovered(home_repo, tmp_path, home_lock_probe):
    lock = home_repo / ".git" / "index.lock"
    lock.write_bytes(b"")
    (home_repo / "README.md").write_text("blocked\n")
    await git_tracking.commit_turn_changes(home=home_repo, turn_id="fresh", trigger="test")
    assert lock.exists()
    assert any(e["type"] == "git_commit_failed" for e in _read_events(tmp_path))


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["write", "replace", "new-owner", "final-replace"])
async def test_changing_home_lock_is_not_recovered(
    home_repo, home_lock_probe, monkeypatch, change,
):
    lock = _old_home_lock(home_repo, b"old")
    probe = git_tracking._home_repo_has_live_users
    scans = 0

    def racing_probe(home, snapshot):
        nonlocal scans
        scans += 1
        if scans == (2 if change in {"final-replace", "new-owner"} else 1):
            if change == "new-owner":
                (home_lock_probe / "fd/8").symlink_to(lock)
            elif change == "write":
                lock.write_bytes(b"changed")
                old = time.time() - git_tracking.INDEX_LOCK_STALE_SECONDS - 10
                os.utime(lock, (old, old))
            else:
                # Keep the original inode allocated, so replacement cannot reuse it.
                lock.rename(lock.with_suffix(".old"))
                _old_home_lock(home, b"old")
        return probe(home, snapshot)

    monkeypatch.setattr(git_tracking, "_home_repo_has_live_users", racing_probe)
    assert not await git_tracking._recover_stale_home_lock(home=home_repo, turn_id="race")
    assert lock.exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("unsafe", ["lock-symlink", "git-symlink", "git-file"])
async def test_home_lock_recovery_rejects_indirection(
    home_repo, tmp_path, home_lock_probe, unsafe,
):
    lock = _old_home_lock(home_repo)
    if unsafe == "lock-symlink":
        target = tmp_path / "other-lock"
        lock.rename(target)
        lock.symlink_to(target)
        old = time.time() - git_tracking.INDEX_LOCK_STALE_SECONDS - 10
        os.utime(lock, (old, old), follow_symlinks=False)
    else:
        metadata = tmp_path / "other-git"
        (home_repo / ".git").rename(metadata)
        if unsafe == "git-symlink":
            (home_repo / ".git").symlink_to(metadata, target_is_directory=True)
        else:
            (home_repo / ".git").write_text(f"gitdir: {metadata}\n")
    assert not await git_tracking._recover_stale_home_lock(home=home_repo, turn_id="unsafe")
    assert (target if unsafe == "lock-symlink" else metadata / "index.lock").exists()


@pytest.mark.parametrize("unavailable", ["proc-missing", "proc-empty", "permission"])
def test_home_lock_probe_fails_closed(home_repo, tmp_path, unavailable, monkeypatch):
    lock = _old_home_lock(home_repo)
    proc = tmp_path / "unavailable-proc"
    if unavailable != "proc-missing":
        proc.mkdir()
    if unavailable == "permission":
        pid = proc / "123"
        pid.mkdir()
        (pid / "cwd").symlink_to(tmp_path, target_is_directory=True)
        real_iterdir = Path.iterdir

        def denied(path):
            if path == pid / "fd":
                raise PermissionError("cannot inspect process descriptors")
            return real_iterdir(path)

        monkeypatch.setattr(Path, "iterdir", denied)
    assert git_tracking._home_repo_has_live_users(
        home_repo, lock.stat(), proc_root=proc,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("owner", [None, "cwd", "fd"])
@pytest.mark.parametrize("denied_entry", ["both", "cwd", "fd", "descriptor"])
async def test_foreign_uid_permission_denied_does_not_hide_same_uid_owner(
    home_repo, tmp_path, home_lock_probe, monkeypatch, owner, denied_entry,
):
    lock = _old_home_lock(home_repo)
    foreign = home_lock_probe.parent / "456"
    foreign.mkdir()
    (foreign / "cwd").symlink_to(tmp_path, target_is_directory=True)
    (foreign / "fd").mkdir()
    (foreign / "fd/9").symlink_to(tmp_path)
    if owner == "cwd":
        (home_lock_probe / "cwd").unlink()
        (home_lock_probe / "cwd").symlink_to(home_repo, target_is_directory=True)
    elif owner == "fd":
        (home_lock_probe / "fd/7").symlink_to(lock)

    real_stat, real_resolve, real_iterdir = Path.stat, Path.resolve, Path.iterdir
    denied = set()

    def process_stat(path, *args, **kwargs):
        if path == foreign:
            return SimpleNamespace(st_uid=lock.stat().st_uid + 1)
        if path == foreign / "fd/9" and denied_entry == "descriptor":
            denied.add("descriptor")
            raise PermissionError("foreign descriptor denied")
        return real_stat(path, *args, **kwargs)

    def cwd_resolve(path, *args, **kwargs):
        if path == foreign / "cwd" and denied_entry in {"both", "cwd"}:
            denied.add("cwd")
            raise PermissionError("foreign cwd denied")
        return real_resolve(path, *args, **kwargs)

    def fd_iterdir(path):
        if path == foreign / "fd" and denied_entry in {"both", "fd"}:
            denied.add("fd")
            raise PermissionError("foreign fd directory denied")
        return real_iterdir(path)

    monkeypatch.setattr(Path, "stat", process_stat)
    monkeypatch.setattr(Path, "resolve", cwd_resolve)
    monkeypatch.setattr(Path, "iterdir", fd_iterdir)
    # Put the denied foreign process first to prove it doesn't hide the later
    # same-uid writer. Other tests cover owners without the permission exception.
    def ordered_iterdir(path):
        if path == foreign.parent:
            return iter([foreign, home_lock_probe])
        return fd_iterdir(path)

    monkeypatch.setattr(Path, "iterdir", ordered_iterdir)
    assert await git_tracking._recover_stale_home_lock(
        home=home_repo, turn_id="foreign-uid",
    ) is (owner is None)
    assert lock.exists() is (owner is not None)
    assert denied == ({"cwd", "fd"} if denied_entry == "both" else {denied_entry})


@pytest.mark.asyncio
@pytest.mark.parametrize("denied_entry", ["both", "cwd", "fd", "descriptor"])
@pytest.mark.parametrize("identity", [
    b"mimir\n", b"python3\n", b"git\n", b"git-upload-pack\n",
    b"", b"\n", b"missing-newline", b"x" * 16 + b"\n", b"bad\x00name\n",
    "unreadable", "missing", "exited", "io-error",
])
async def test_same_uid_denied_process_requires_readable_non_git_identity(
    home_repo, home_lock_probe, monkeypatch, denied_entry, identity, caplog,
):
    caplog.set_level("DEBUG", logger="mimir.git_tracking")
    lock = _old_home_lock(home_repo)
    pid = home_lock_probe
    comm = pid / "comm"
    if isinstance(identity, bytes):
        comm.write_bytes(identity)
    (pid / "fd/7").symlink_to(lock)
    real_resolve, real_iterdir, real_stat, real_open = (
        Path.resolve, Path.iterdir, Path.stat, Path.open,
    )
    denied = set()
    comm_reads = []

    def resolve(path, *args, **kwargs):
        if path == pid / "cwd" and denied_entry in {"both", "cwd"}:
            denied.add("cwd")
            raise PermissionError(errno.EACCES, "private cwd")
        return real_resolve(path, *args, **kwargs)

    def iterdir(path):
        if path == pid / "fd" and denied_entry in {"both", "fd"}:
            denied.add("fd")
            raise PermissionError(errno.EACCES, "private fd")
        return real_iterdir(path)

    def stat(path, *args, **kwargs):
        if path == pid / "fd/7" and denied_entry == "descriptor":
            denied.add("descriptor")
            raise PermissionError(errno.EACCES, "private descriptor")
        return real_stat(path, *args, **kwargs)

    def open_comm(path, *args, **kwargs):
        if path == comm:
            assert denied  # comm is only consulted after a denied cwd/fd probe
            comm_reads.append(path)
            if identity == "unreadable":
                raise PermissionError(errno.EACCES, "private identity")
            if identity == "exited":
                raise ProcessLookupError(errno.ESRCH, "process exited")
            if identity == "io-error":
                raise OSError(errno.EIO, "identity read failed")
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", resolve)
    monkeypatch.setattr(Path, "iterdir", iterdir)
    monkeypatch.setattr(Path, "stat", stat)
    monkeypatch.setattr(Path, "open", open_comm)
    # With cwd denied only, the readable lock fd must still block recovery.
    # A non-git identity or vanished process excuses only denied evidence, not
    # readable ownership. "missing" exercises a real FileNotFoundError on comm.
    recovered = (
        identity in (b"mimir\n", b"python3\n", "missing", "exited")
        and denied_entry != "cwd"
    )
    assert await git_tracking._recover_stale_home_lock(
        home=home_repo, turn_id="same-uid-denied",
    ) is recovered
    assert lock.exists() is not recovered
    assert comm_reads and denied  # prove the fallback actually ran
    if recovered:
        assert denied == ({"cwd", "fd"} if denied_entry == "both" else {denied_entry})
    refusal_logs = [
        record.getMessage() for record in caplog.records
        if "Home lock recovery refused:" in record.getMessage()
        and "permission denied" in record.getMessage()
    ]
    if identity in (b"git\n", b"git-upload-pack\n"):
        expected_comm = identity[:-1].decode("ascii")
    elif identity not in (b"mimir\n", b"python3\n", "missing", "exited"):
        expected_comm = "unreadable"
    else:
        expected_comm = None
    if expected_comm is not None:
        expected_operation = {
            "both": "resolve-cwd", "cwd": "resolve-cwd",
            "fd": "list-fds", "descriptor": "stat-fd",
        }[denied_entry]
        assert refusal_logs == [
            f"Home lock recovery refused: pid={pid.name} uid={os.geteuid()} "
            f"operation={expected_operation} comm={expected_comm} permission denied"
        ]
    else:
        # Exempt identities, including exited processes, never log a refusal.
        assert refusal_logs == []
    assert "private identity" not in caplog.text
    assert "python3" not in caplog.text and "mimir\n" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("owner", [None, "cwd", "fd"])
@pytest.mark.parametrize("identity", [b"mimir\n", "missing"])
async def test_same_uid_denied_non_git_or_exited_process_does_not_hide_later_owner(
    home_repo, tmp_path, home_lock_probe, monkeypatch, owner, identity,
):
    lock = _old_home_lock(home_repo)
    denied_pid = home_lock_probe
    if isinstance(identity, bytes):
        (denied_pid / "comm").write_bytes(identity)
    writer = denied_pid.parent / "456"
    writer.mkdir()
    (writer / "comm").write_text("git\n")
    (writer / "cwd").symlink_to(home_repo if owner == "cwd" else tmp_path)
    (writer / "fd").mkdir()
    if owner == "fd":
        (writer / "fd/7").symlink_to(lock)
    real_resolve, real_iterdir = Path.resolve, Path.iterdir
    inspected = set()

    def resolve(path, *args, **kwargs):
        if path == denied_pid / "cwd":
            inspected.add("denied-cwd")
            raise PermissionError(errno.EACCES, "private cwd")
        if path == writer / "cwd":
            inspected.add("writer-cwd")
        return real_resolve(path, *args, **kwargs)

    def iterdir(path):
        if path == denied_pid.parent:
            return iter([denied_pid, writer])
        if path == denied_pid / "fd":
            inspected.add("denied-fd")
            raise PermissionError(errno.EACCES, "private fd")
        return real_iterdir(path)

    monkeypatch.setattr(Path, "resolve", resolve)
    monkeypatch.setattr(Path, "iterdir", iterdir)
    assert await git_tracking._recover_stale_home_lock(
        home=home_repo, turn_id="later-owner",
    ) is (owner is None)
    assert lock.exists() is (owner is not None)
    assert inspected == {"denied-cwd", "denied-fd", "writer-cwd"}


@pytest.mark.parametrize("failure", ["unknown-owner", "other-lock-owner", "io", "eperm"])
def test_non_git_identity_does_not_excuse_other_uncertainty(
    home_repo, home_lock_probe, monkeypatch, failure,
):
    lock = _old_home_lock(home_repo)
    (home_lock_probe / "comm").write_text("mimir\n")
    real_stat, real_resolve = Path.stat, Path.resolve

    def stat(path, *args, **kwargs):
        if path == home_lock_probe and failure == "unknown-owner":
            raise PermissionError(errno.EACCES, "unknown owner")
        return real_stat(path, *args, **kwargs)

    def resolve(path, *args, **kwargs):
        if path == home_lock_probe / "cwd":
            if failure == "io":
                raise OSError(errno.EIO, "inspection failed")
            code = errno.EPERM if failure == "eperm" else errno.EACCES
            raise PermissionError(code, "private cwd")
        return real_resolve(path, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", stat)
    monkeypatch.setattr(Path, "resolve", resolve)
    snapshot = lock.stat()
    if failure == "other-lock-owner":
        snapshot = SimpleNamespace(st_uid=os.geteuid() + 1)
    assert git_tracking._home_repo_has_live_users(home_repo, snapshot)


@pytest.mark.parametrize("owner", ["cwd", "fd"])
def test_readable_foreign_uid_owner_blocks_recovery(
    home_repo, home_lock_probe, monkeypatch, owner,
):
    lock = _old_home_lock(home_repo)
    if owner == "cwd":
        (home_lock_probe / "cwd").unlink()
        (home_lock_probe / "cwd").symlink_to(home_repo, target_is_directory=True)
    else:
        (home_lock_probe / "fd/7").symlink_to(lock)
    real_stat = Path.stat

    def foreign_stat(path, *args, **kwargs):
        if path == home_lock_probe:
            return SimpleNamespace(st_uid=lock.stat().st_uid + 1)
        return real_stat(path, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", foreign_stat)
    assert git_tracking._home_repo_has_live_users(home_repo, lock.stat())


@pytest.mark.parametrize("failure", ["unknown-uid", "same-uid-cwd", "same-uid-descriptor", "foreign-io"])
def test_process_inspection_uncertainty_still_fails_closed(
    home_repo, home_lock_probe, monkeypatch, failure, caplog,
):
    caplog.set_level("DEBUG", logger="mimir.git_tracking")
    lock = _old_home_lock(home_repo)
    (home_lock_probe / "fd/7").symlink_to(lock)
    real_stat, real_resolve = Path.stat, Path.resolve

    def uncertain_stat(path, *args, **kwargs):
        if path == home_lock_probe:
            if failure == "unknown-uid":
                raise PermissionError("unknown process uid")
            if failure == "foreign-io":
                return SimpleNamespace(st_uid=lock.stat().st_uid + 1)
        if path == home_lock_probe / "fd/7":
            raise PermissionError("same uid descriptor unreadable")
        return real_stat(path, *args, **kwargs)

    def uncertain_cwd(path, *args, **kwargs):
        if path == home_lock_probe / "cwd":
            if failure == "same-uid-cwd":
                raise PermissionError("same uid cwd unreadable")
            if failure == "foreign-io":
                raise OSError("not a permission error")
        return real_resolve(path, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", uncertain_stat)
    monkeypatch.setattr(Path, "resolve", uncertain_cwd)
    assert git_tracking._home_repo_has_live_users(home_repo, lock.stat())
    operation = {
        "unknown-uid": "stat-process-owner",
        "same-uid-cwd": "resolve-cwd",
        "same-uid-descriptor": "stat-fd",
        "foreign-io": "resolve-cwd",
    }[failure]
    assert "pid=123" in caplog.text
    assert f"operation={operation}" in caplog.text
    assert "unknown process uid" not in caplog.text
    assert "same uid cwd unreadable" not in caplog.text
    assert "same uid descriptor unreadable" not in caplog.text
    assert "not a permission error" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.skipif(sys.platform != "linux", reason="requires real Linux /proc")
async def test_stale_unheld_home_lock_recovers_with_real_proc_nonroot(
    home_repo, tmp_path, monkeypatch, caplog,
):
    from functools import partial

    if os.geteuid() == 0:
        pytest.skip("must exercise the unprivileged /proc permission boundary")
    caplog.set_level("DEBUG", logger="mimir.git_tracking")
    lock = _old_home_lock(home_repo)
    child = subprocess.Popen(
        [
            sys.executable, "-c",
            "import ctypes, sys\n"
            "libc = ctypes.CDLL(None, use_errno=True)\n"
            "assert libc.prctl(15, b'mimir-probe', 0, 0, 0) == 0\n"
            "assert libc.prctl(4, 0, 0, 0, 0) == 0\n"  # PR_SET_DUMPABLE
            "print('ready', flush=True)\n"
            "sys.stdin.read(1)\n",
        ],
        cwd=tmp_path, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    )
    try:
        assert child.stdout.readline() == "ready\n"
        child_proc = Path("/proc") / str(child.pid)
        assert child_proc.stat().st_uid == os.geteuid()
        assert (child_proc / "comm").read_bytes() == b"mimir-probe\n"
        # Exercise actual kernel EACCES, not a mocked permission boundary.
        with pytest.raises(PermissionError):
            list((child_proc / "fd").iterdir())

        # Own the process enumeration, not the proc data: every entry points to
        # a live kernel /proc directory. Unrelated runner processes (including
        # git/git-* identities that must fail closed) cannot determine success.
        proc = tmp_path / "owned-proc"
        proc.mkdir()
        for pid in (child.pid, os.getpid()):
            (proc / str(pid)).symlink_to(Path("/proc") / str(pid), target_is_directory=True)
        monkeypatch.setattr(
            git_tracking, "_home_repo_has_live_users",
            partial(git_tracking._home_repo_has_live_users, proc_root=proc),
        )

        # Prove this real process view still detects a readable lock holder,
        # even beside the inaccessible non-git child.
        with lock.open("rb"):
            assert not await git_tracking._recover_stale_home_lock(
                home=home_repo, turn_id="real-proc-held",
            ), caplog.text
            assert lock.exists()
        caplog.clear()
        # Both observations and the unlink use real proc cwd/fd/comm data.
        assert not git_tracking._home_repo_has_live_users(home_repo, lock.stat()), caplog.text
        assert await git_tracking._recover_stale_home_lock(
            home=home_repo, turn_id="real-proc",
        ), caplog.text
        assert not lock.exists()
    finally:
        child.kill()
        child.wait(timeout=5)
        child.stdin.close()
        child.stdout.close()


@pytest.mark.asyncio
async def test_home_lock_recovery_retries_only_once(
    home_repo, home_lock_probe, monkeypatch,
):
    lock = _old_home_lock(home_repo)
    attempts = 0

    async def still_blocked(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        raise git_tracking.GitError(128, _INDEX_LOCK_ERROR, args)

    monkeypatch.setattr(git_tracking, "_git_once", still_blocked)
    with pytest.raises(git_tracking.GitError) as caught:
        await git_tracking._home_commit_git("add", "-A", home=home_repo, turn_id="once")
    assert caught.value.attempts == attempts == 5
    assert not lock.exists()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("command", "stderr"),
    [("add", "permission denied"), ("pull", _INDEX_LOCK_ERROR), ("status", _INDEX_LOCK_ERROR)],
)
async def test_home_lock_recovery_is_scoped_to_add_commit_collisions(
    home_repo, home_lock_probe, monkeypatch, command, stderr,
):
    lock = _old_home_lock(home_repo)
    monkeypatch.setattr(
        git_tracking, "_git",
        AsyncMock(side_effect=git_tracking.GitError(128, stderr, (command,))),
    )
    with pytest.raises(git_tracking.GitError):
        await git_tracking._home_commit_git(command, home=home_repo, turn_id="scope")
    assert lock.exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["missing", "unlink-denied"])
async def test_home_lock_recovery_filesystem_errors_fail_closed(
    home_repo, home_lock_probe, monkeypatch, failure,
):
    lock = home_repo / ".git" / "index.lock"
    if failure == "unlink-denied":
        _old_home_lock(home_repo)
        unlink = Path.unlink

        def deny(path, *args, **kwargs):
            if path == lock:
                raise PermissionError("lock removal denied")
            return unlink(path, *args, **kwargs)

        monkeypatch.setattr(Path, "unlink", deny)
    assert not await git_tracking._recover_stale_home_lock(home=home_repo, turn_id="io")


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["status", "add", "commit"])
async def test_persistent_home_commit_failure_alert_is_deduplicated(
    home_repo, monkeypatch, stage,
):
    import importlib

    alerts = importlib.import_module("mimir.tools.operator_alert")
    notice = AsyncMock(return_value=True)
    monkeypatch.setattr(alerts, "send_operator_notice", notice)
    real_git = git_tracking._git
    clock = SimpleNamespace(time=Mock(return_value=time.time()))
    monkeypatch.setattr(git_tracking, "time", clock)

    async def fail(*args, **kwargs):
        if args[0] == stage or args[:2] == ("--no-optional-locks", stage):
            raise git_tracking.GitError(1, "hook/disk failure", args)
        return await real_git(*args, **kwargs)

    monkeypatch.setattr(git_tracking, "_git", fail)
    (home_repo / "README.md").write_text("blocked\n")
    for turn in range(2):
        await git_tracking.commit_turn_changes(home=home_repo, turn_id=str(turn), trigger="test")
    notice.assert_not_awaited()
    for turn in range(2, 5):
        await git_tracking.commit_turn_changes(home=home_repo, turn_id=str(turn), trigger="test")
    notice.assert_awaited_once()
    text = notice.await_args.args[0]
    assert "hook/disk failure" in text
    assert "Recovery:" in text and str(home_repo) in text
    # State survives a module restart and even a later successful episode.
    git_tracking.reset_module_state()
    clock.time.return_value += git_tracking.COMMIT_FAILURE_REALERT_SECONDS - 1
    await git_tracking.commit_turn_changes(home=home_repo, turn_id="later", trigger="test")
    notice.assert_awaited_once()
    clock.time.return_value += 2
    await git_tracking.commit_turn_changes(home=home_repo, turn_id="daily", trigger="test")
    assert notice.await_count == 2
    monkeypatch.setattr(git_tracking, "_git", real_git)
    await git_tracking.commit_turn_changes(home=home_repo, turn_id="ok", trigger="test")
    assert git_tracking._commit_health_state(home_repo)[1].get("count", 0) == 0
    monkeypatch.setattr(git_tracking, "_git", fail)
    (home_repo / "README.md").write_text("new failure\n")
    for turn in range(3):
        await git_tracking.commit_turn_changes(
            home=home_repo, turn_id=f"new-{turn}", trigger="test",
        )
    assert notice.await_count == 2  # daily limit spans episodes


@pytest.mark.asyncio
async def test_home_commit_alert_elapsed_threshold_and_delivery_retry(home_repo, monkeypatch):
    import importlib

    alerts = importlib.import_module("mimir.tools.operator_alert")
    notice = AsyncMock(side_effect=[False, RuntimeError("offline"), True])
    monkeypatch.setattr(alerts, "send_operator_notice", notice)
    now = time.time()
    monkeypatch.setattr(git_tracking, "time", SimpleNamespace(time=lambda: now))
    error = git_tracking.GitError(128, "disk full", ("add",))
    await git_tracking._report_commit_failure(
        home=home_repo, turn_id="first", stage="add", exc=error,
    )
    notice.assert_not_awaited()
    now += git_tracking.COMMIT_FAILURE_ALERT_SECONDS
    for turn in ["elapsed", "retry-1", "retry-2", "dedup"]:
        await git_tracking._report_commit_failure(
            home=home_repo, turn_id=turn, stage="add", exc=error,
        )
    assert notice.await_count == 3  # only delivered alerts suppress future attempts


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["read", "write"])
async def test_home_commit_alert_survives_health_state_io_failure(home_repo, monkeypatch, failure):
    import importlib
    from mimir import _atomic

    alerts = importlib.import_module("mimir.tools.operator_alert")
    notice = AsyncMock(return_value=True)
    monkeypatch.setattr(alerts, "send_operator_notice", notice)
    if failure == "read":
        read_text = Path.read_text

        def deny(path, *args, **kwargs):
            if path.name == "mimir-commit-health.json":
                raise PermissionError("unreadable health state")
            return read_text(path, *args, **kwargs)

        monkeypatch.setattr(Path, "read_text", deny)
    else:
        monkeypatch.setattr(
            _atomic, "atomic_write_json", Mock(side_effect=OSError("disk full")),
        )
    for turn in range(5):
        await git_tracking._report_commit_failure(
            home=home_repo, turn_id=str(turn), stage="add", exc=OSError("disk full"),
        )
    notice.assert_awaited_once()
    assert "disk full" in notice.await_args.args[0]


@pytest.mark.asyncio
async def test_home_commit_alert_timeout_does_not_wedge_commits(home_repo, tmp_path, monkeypatch):
    import importlib

    alerts = importlib.import_module("mimir.tools.operator_alert")

    async def never_delivers(text):
        await asyncio.Event().wait()

    monkeypatch.setattr(alerts, "send_operator_notice", never_delivers)
    monkeypatch.setattr(git_tracking, "COMMAND_TIMEOUT_SECONDS", 0.01)
    for turn in range(3):
        await asyncio.wait_for(git_tracking._report_commit_failure(
            home=home_repo, turn_id=str(turn), stage="add", exc=OSError("disk full"),
        ), timeout=1)
    assert any(
        e["type"] == "git_commit_failure_alert_failed" for e in _read_events(tmp_path)
    )
    assert "last_alert" not in git_tracking._commit_health_state(home_repo)[1]
    # A clean turn ends the failure streak, too (without creating a commit).
    monkeypatch.setattr(git_tracking, "COMMAND_TIMEOUT_SECONDS", 10)
    await git_tracking.commit_turn_changes(home=home_repo, turn_id="clean", trigger="test")
    assert git_tracking._commit_health_state(home_repo)[1].get("count", 0) == 0


@pytest.mark.asyncio
async def test_commit_failure_emits_event_skips_push(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If ``git commit`` fails (e.g. pre-commit hook refused), we
    log ``git_commit_failed`` and do NOT schedule a push."""
    _short_debounce(monkeypatch, 0.05)

    from mimir import git_bootstrap

    hook = home_repo / ".git" / "hooks" / "pre-commit"
    hook.write_bytes((git_bootstrap._TEMPLATES_DIR / "pre-commit").read_bytes())
    hook.chmod(0o755)
    _repo_git(home_repo, "init", "-q", ".mimir/cultivate/pr-publication/tmp-test/merge")
    previous = _repo_git(home_repo, "rev-parse", "HEAD")

    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "secret.md").write_text("Authorization: Bearer " + "a" * 30 + "\n")
    await git_tracking.commit_turn_changes(
        turn_id="t1", trigger="user_message", home=home_repo, enabled=True,
    )

    events = _read_events(tmp_path)
    commit_failures = [e for e in events if e["type"] == "git_commit_failed"]
    assert len(commit_failures) == 1
    assert commit_failures[0]["stage"] == "commit"
    assert commit_failures[0]["turn_id"] == "t1"
    assert "refusing to commit content" in commit_failures[0]["error"]
    assert _repo_git(home_repo, "rev-parse", "HEAD") == previous

    # No push should have been scheduled.
    assert git_tracking._pending_push_task is None
    push_failures = [e for e in events if e["type"] == "git_push_failed"]
    assert push_failures == []


@pytest.mark.asyncio
async def test_push_timeout_logs_git_push_failed(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Stub ``_git`` so the push branch raises ``asyncio.TimeoutError``
    — verify we surface ``git_push_failed`` with reason='timeout'."""
    _short_debounce(monkeypatch, 0.02)

    subprocess.run(
        ["git", "remote", "add", "origin", str(tmp_path / "nonexistent.git")],
        cwd=home_repo, check=True,
    )
    real_git = git_tracking._git

    async def flaky_git(*args: str, **kwargs: Any) -> Any:
        if args and args[0] == "push":
            raise asyncio.TimeoutError()
        return await real_git(*args, **kwargs)

    monkeypatch.setattr(git_tracking, "_git", flaky_git)

    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "z.md").write_text("z\n")
    await git_tracking.commit_turn_changes(
        turn_id="t-timeout",
        trigger="user_message",
        home=home_repo,
        enabled=True,
    )
    assert git_tracking._pending_push_task is not None
    await git_tracking._pending_push_task

    events = _read_events(tmp_path)
    push_failures = [e for e in events if e["type"] == "git_push_failed"]
    assert len(push_failures) == 1
    assert push_failures[0]["reason"] == "timeout"
    assert push_failures[0]["turn_id"] == "t-timeout"


@pytest.mark.asyncio
async def test_status_failure_emits_git_commit_failed(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If the initial status probe blows up, we surface
    ``git_commit_failed`` at stage=status and short-circuit."""

    async def boom(*args: str, **kwargs: Any) -> Any:
        raise OSError("git binary missing")

    monkeypatch.setattr(git_tracking, "_git", boom)

    await git_tracking.commit_turn_changes(
        turn_id="t-status",
        trigger="user_message",
        home=home_repo,
        enabled=True,
    )

    events = _read_events(tmp_path)
    failures = [e for e in events if e["type"] == "git_commit_failed"]
    assert len(failures) == 1
    assert failures[0]["stage"] == "status"
    assert "git binary missing" in failures[0]["error"]


# ─── chainlink #65: paired-positive emit on successful push ──────────


@pytest.mark.asyncio
async def test_push_success_emits_git_push_ok(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """chainlink #65 (sub B): a successful push emits ``git_push_ok``
    so the algedonic block can surface recovery alongside the sticky
    ``git_push_failed`` failure line."""
    _short_debounce(monkeypatch, 0.02)

    # Stub `_git` so the push invocation succeeds without needing a
    # real remote. ``_has_origin_remote`` only checks that
    # ``git remote get-url origin`` succeeds; we add a dummy origin
    # so that probe returns True, then short-circuit the push itself.
    subprocess.run(
        ["git", "remote", "add", "origin", str(tmp_path / "nonexistent.git")],
        cwd=home_repo, check=True,
    )
    real_git = git_tracking._git

    async def quiet_push(*args: str, **kwargs: Any) -> Any:
        if args and args[0] == "push":
            return git_tracking.GitResult(stdout="", stderr="")
        return await real_git(*args, **kwargs)

    monkeypatch.setattr(git_tracking, "_git", quiet_push)

    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "ok.md").write_text("ok\n")
    await git_tracking.commit_turn_changes(
        turn_id="t-ok", trigger="user_message",
        home=home_repo, enabled=True,
    )
    assert git_tracking._pending_push_task is not None
    await git_tracking._pending_push_task

    events = _read_events(tmp_path)
    push_oks = [e for e in events if e["type"] == "git_push_ok"]
    assert len(push_oks) == 1
    assert push_oks[0]["turn_id"] == "t-ok"
    # No failure was emitted for this turn.
    push_failures = [e for e in events if e["type"] == "git_push_failed"]
    assert push_failures == []


# ─── PR 4b: no-remote skips push silently ───────────────────────────


@pytest.mark.asyncio
async def test_no_remote_skips_push_silently(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR 4b: when no ``origin`` remote is configured, the debounced
    push must skip silently — no ``git push`` invocation, no
    ``git_push_failed`` event spam every turn for what is actually a
    deliberate "init-only, no push target" configuration."""
    _short_debounce(monkeypatch, 0.05)
    push_calls = []
    real_git = git_tracking._git

    async def counting_git(*args: str, **kwargs: Any) -> Any:
        if args and args[0] == "push":
            push_calls.append(args)
        return await real_git(*args, **kwargs)

    monkeypatch.setattr(git_tracking, "_git", counting_git)

    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "x.md").write_text("hello\n")
    await git_tracking.commit_turn_changes(
        turn_id="t1", trigger="user_message", home=home_repo, enabled=True,
    )

    # The commit landed even without a remote.
    log = subprocess.run(
        ["git", "log", "--oneline"],
        cwd=home_repo, capture_output=True, text=True, check=True,
    ).stdout
    assert log.count("\n") == 2

    # Wait past debounce.
    assert git_tracking._pending_push_task is not None
    await git_tracking._pending_push_task

    # Push was NOT invoked, and no failure event surfaced.
    assert push_calls == []
    events = _read_events(tmp_path)
    push_failures = [e for e in events if e["type"] == "git_push_failed"]
    assert push_failures == []


@pytest.mark.asyncio
async def test_reconcile_skips_unborn_repo_and_includes_outbox(
    home_repo: Path, tmp_path: Path,
) -> None:
    _repo_git(home_repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    _repo_git(home_repo, "init", "-q", "scratch/repair")
    (home_repo / "scratch" / "sibling.txt").write_text("ordinary sibling\n")
    (home_repo / "README.md").write_text("ordinary change\n")
    outbox = home_repo / "state/social-outbox/entry.yaml"
    outbox.parent.mkdir(parents=True)
    outbox.write_text("outbox entry\n")

    assert await git_tracking._reconcile_redundant_remote_changes(
        home=home_repo, remote_ref="origin/main", turn_id="reconcile-embedded", branch="main",
    )

    assert _repo_git(home_repo, "show", "HEAD:README.md") == "ordinary change"
    assert _repo_git(home_repo, "show", "HEAD:scratch/sibling.txt") == "ordinary sibling"
    assert _repo_git(home_repo, "show", "HEAD:state/social-outbox/entry.yaml") == "outbox entry"
    assert _repo_git(home_repo, "ls-tree", "HEAD", "--", "scratch/repair") == ""
    skipped, reconciled = _read_events(tmp_path)
    assert skipped["type"] == "git_embedded_repo_skipped"
    assert skipped["paths"] == ["scratch/repair"]
    assert reconciled["type"] == "git_pull_reconciled"


@pytest.mark.asyncio
async def test_embedded_repo_events_are_deduplicated_per_scan_mode(
    home_repo: Path, tmp_path: Path,
) -> None:
    scratch = "scratch/repair"
    outbox = "state/social-outbox/feed"
    _repo_git(home_repo, "init", "-q", scratch)
    _repo_git(home_repo, "init", "-q", outbox)
    _repo_git(home_repo, "update-ref", "refs/remotes/origin/main", "HEAD")

    async def turn(turn_id: str) -> None:
        await git_tracking.commit_turn_changes(turn_id=turn_id, trigger="test", home=home_repo)

    async def reconcile(turn_id: str) -> None:
        assert await git_tracking._reconcile_redundant_remote_changes(
            home=home_repo, remote_ref="origin/main", turn_id=turn_id, branch="main",
        )

    await turn("turn")
    (home_repo / "README.md").write_text("ordinary local change\n")
    await reconcile("reconcile")
    await turn("turn-again")
    await reconcile("reconcile-again")

    # Empty porcelain clears the turn observation only. Reconcile never saw
    # the repos disappear, so it should still suppress the same set.
    for repo in (scratch, outbox):
        (home_repo / repo).rename(tmp_path / Path(repo).name)
    await turn("clean-turn")
    for repo in (scratch, outbox):
        (tmp_path / Path(repo).name).rename(home_repo / repo)
    await reconcile("reconcile-restored")
    await turn("turn-restored")

    events = [
        event for event in _read_events(tmp_path) if event["type"] == "git_embedded_repo_skipped"
    ]
    assert [(event["turn_id"], event["paths"]) for event in events] == [
        ("turn", [scratch]),
        ("reconcile", [scratch, outbox]),
        ("turn-restored", [scratch]),
    ]


@pytest.mark.asyncio
async def test_reconcile_succeeds_with_ignored_controller_directory(home_repo: Path) -> None:
    (home_repo / ".gitignore").write_text(".mimir/\n")
    _repo_git(home_repo, "add", ".gitignore")
    _repo_git(home_repo, "commit", "-qm", "ignore controller directory")
    _repo_git(home_repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    runtime = home_repo / ".mimir" / "runtime.json"
    runtime.parent.mkdir()
    runtime.write_text("{}\n")
    (home_repo / "README.md").write_text("ordinary local change\n")

    assert await git_tracking._reconcile_redundant_remote_changes(
        home=home_repo, remote_ref="origin/main", turn_id="ignored-controller", branch="main",
    )

    assert _repo_git(home_repo, "show", "HEAD:README.md") == "ordinary local change"
    assert _repo_git(home_repo, "ls-files", "--", ".mimir") == ""
    assert runtime.read_text() == "{}\n"


@pytest.mark.asyncio
async def test_reconcile_commits_tracked_controller_only_change(home_repo: Path) -> None:
    controller_path = ".mimir/operator.txt"
    controller = home_repo / controller_path
    controller.parent.mkdir()
    controller.write_text("initial controller value\n")
    _repo_git(home_repo, "add", "--", controller_path)
    _repo_git(home_repo, "commit", "-qm", "track controller file")
    _repo_git(home_repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    controller.write_text("updated controller value\n")

    assert await git_tracking._reconcile_redundant_remote_changes(
        home=home_repo, remote_ref="origin/main", turn_id="reconcile-controller", branch="main",
    )
    assert _repo_git(home_repo, "show", f"HEAD:{controller_path}") == "updated controller value"
    assert _repo_git(home_repo, "status", "--porcelain") == ""


@pytest.fixture
def locally_committed_controller_path(home_repo: Path) -> str:
    _repo_git(home_repo, "branch", "upstream-squash")
    for content in ("first change", "final change"):
        (home_repo / "README.md").write_text(f"{content}\n")
        _repo_git(home_repo, "commit", "-qam", content)
    _repo_git(home_repo, "switch", "-q", "upstream-squash")
    _repo_git(home_repo, "merge", "--squash", "main")
    _repo_git(home_repo, "commit", "-qm", "squashed ordinary changes")
    _repo_git(home_repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    _repo_git(home_repo, "switch", "-q", "main")

    controller_path = ".mimir/operator.txt"
    controller = home_repo / controller_path
    controller.parent.mkdir()
    controller.write_text("local controller value\n")
    _repo_git(home_repo, "add", "--", controller_path)
    _repo_git(home_repo, "commit", "-qm", "track controller file locally")
    return controller_path


@pytest.fixture
def refusing_reconcile_hook(home_repo: Path) -> Path:
    hook = home_repo / ".git" / "hooks" / "pre-commit"
    hook.parent.mkdir(exist_ok=True)
    _repo_git(home_repo, "config", "core.hooksPath", ".git/hooks")
    hook.write_text("#!/bin/sh\nexit 1\n")
    hook.chmod(0o755)
    return hook


def _clone_home_upstream(home: Path, tmp_path: Path, *, branch: str) -> Path:
    upstream = tmp_path / "upstream.git"
    clone = tmp_path / "remote-work"
    _repo_git(tmp_path, "init", "--bare", "-q", "-b", "main", str(upstream))
    _repo_git(home, "remote", "add", "origin", str(upstream))
    _repo_git(home, "push", "-q", "origin", f"{branch}:main")
    _repo_git(tmp_path, "clone", "-q", str(upstream), str(clone))
    _repo_git(clone, "config", "user.name", "remote")
    _repo_git(clone, "config", "user.email", "remote@example.com")
    _repo_git(clone, "config", "commit.gpgsign", "false")
    return clone


@pytest.mark.asyncio
@pytest.mark.parametrize("other_change", [False, True], ids=["controller-only", "with-other-change"])
async def test_reconcile_preserves_locally_committed_controller_file(
    home_repo: Path, locally_committed_controller_path: str, other_change: bool,
) -> None:
    expected_paths = {locally_committed_controller_path}
    if other_change:
        (home_repo / "local.txt").write_text("other local change\n")
        _repo_git(home_repo, "add", "local.txt")
        _repo_git(home_repo, "commit", "-qm", "other local change")
        expected_paths.add("local.txt")

    assert await git_tracking._reconcile_redundant_remote_changes(
        home=home_repo, remote_ref="origin/main", turn_id="reconcile-squash", branch="main",
    )

    assert _repo_git(home_repo, "rev-parse", "HEAD^") == _repo_git(home_repo, "rev-parse", "origin/main")
    assert _repo_git(home_repo, "show", f"HEAD:{locally_committed_controller_path}") == "local controller value"
    committed_paths = _repo_git(home_repo, "diff", "--name-only", "HEAD^", "HEAD").splitlines()
    assert set(committed_paths) == expected_paths
    assert _repo_git(home_repo, "status", "--porcelain") == ""


@pytest.mark.asyncio
async def test_turn_recovers_controller_file_after_reconcile_hook_failure(
    home_repo: Path, locally_committed_controller_path: str, refusing_reconcile_hook: Path,
) -> None:
    remote_head = _repo_git(home_repo, "rev-parse", "origin/main")

    # Even a failed retry must leave the local controller file staged.
    for turn_id in ("reconcile-refused", "reconcile-retry-refused"):
        assert not await git_tracking._reconcile_redundant_remote_changes(
            home=home_repo, remote_ref="origin/main", turn_id=turn_id, branch="main",
        )
        assert _repo_git(home_repo, "rev-parse", "HEAD") == remote_head
        assert _repo_git(home_repo, "show", f":{locally_committed_controller_path}") == "local controller value"

    refusing_reconcile_hook.unlink()
    (home_repo / "README.md").write_text("ordinary turn change\n")
    try:
        await git_tracking.commit_turn_changes(turn_id="after-refusal", trigger="test", home=home_repo)
    finally:
        await git_tracking.cancel_pending_pushes()

    assert _repo_git(home_repo, "show", "HEAD:README.md") == "ordinary turn change"
    assert _repo_git(home_repo, "show", f"HEAD:{locally_committed_controller_path}") == "local controller value"


@pytest.mark.asyncio
async def test_turn_keeps_controller_file_after_refused_reconcile_and_bootstrap_pull(
    home_repo: Path, tmp_path: Path, locally_committed_controller_path: str, refusing_reconcile_hook: Path,
) -> None:
    remote = _clone_home_upstream(home_repo, tmp_path, branch="upstream-squash")
    target = _repo_git(home_repo, "rev-parse", "origin/main")
    assert not await git_tracking._reconcile_redundant_remote_changes(
        home=home_repo, remote_ref="origin/main", turn_id="refused", branch="main",
    )
    assert _repo_git(home_repo, "rev-parse", "HEAD") == target

    (remote / "remote.txt").write_text("non-overlapping remote change\n")
    _repo_git(remote, "add", "remote.txt")
    _repo_git(remote, "commit", "-qm", "advance remote")
    _repo_git(remote, "push", "-q")
    remote_head = _repo_git(remote, "rev-parse", "HEAD")

    git_tracking.reset_module_state()
    state_repo = _repo_git(home_repo, "remote", "get-url", "origin")
    refusal_hook = refusing_reconcile_hook.read_bytes()
    result = await asyncio.to_thread(
        bootstrap_git_repo, home_repo, state_repo=state_repo,
        github_token="unused-for-local-remote",
    )
    assert result.pulled
    assert refusing_reconcile_hook.read_bytes() != refusal_hook
    assert _repo_git(home_repo, "rev-parse", "HEAD") == remote_head

    (home_repo / "README.md").write_text("ordinary turn change\n")
    try:
        await git_tracking.commit_turn_changes(turn_id="after-restart", trigger="test", home=home_repo)
    finally:
        await git_tracking.cancel_pending_pushes()

    assert _repo_git(home_repo, "rev-parse", "HEAD^") == remote_head
    assert _repo_git(home_repo, "show", "HEAD:README.md") == "ordinary turn change"
    assert _repo_git(home_repo, "show", f"HEAD:{locally_committed_controller_path}") == "local controller value"


@pytest.mark.asyncio
async def test_turn_leaves_discarded_controller_file_untracked_after_refused_reconcile(
    home_repo: Path, locally_committed_controller_path: str, refusing_reconcile_hook: Path,
) -> None:
    target = _repo_git(home_repo, "rev-parse", "origin/main")
    assert not await git_tracking._reconcile_redundant_remote_changes(
        home=home_repo, remote_ref="origin/main", turn_id="refused", branch="main",
    )
    assert _repo_git(home_repo, "rev-parse", "HEAD") == target
    assert _repo_git(home_repo, "show", f":{locally_committed_controller_path}") == "local controller value"

    refusing_reconcile_hook.unlink()
    _repo_git(home_repo, "reset", "--hard", "origin/main")
    controller = home_repo / locally_committed_controller_path
    assert not controller.exists()
    controller.parent.mkdir(exist_ok=True)
    controller.write_text("recreated local file\n")
    (home_repo / "README.md").write_text("ordinary turn change\n")
    try:
        await git_tracking.commit_turn_changes(turn_id="after-hard-reset", trigger="test", home=home_repo)
    finally:
        await git_tracking.cancel_pending_pushes()

    assert _repo_git(home_repo, "show", "HEAD:README.md") == "ordinary turn change"
    assert _repo_git(home_repo, "ls-tree", "HEAD", "--", locally_committed_controller_path) == ""
    assert controller.read_text() == "recreated local file\n"


@pytest.mark.asyncio
async def test_turn_recovers_controller_file_after_reconcile_cancellation(
    home_repo: Path, locally_committed_controller_path: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    remote_head = _repo_git(home_repo, "rev-parse", "origin/main")
    real_git = git_tracking._git

    async def cancel_after_reset(*args: str, **kwargs: Any) -> git_tracking.GitResult:
        result = await real_git(*args, **kwargs)
        if args[:2] == ("reset", "--soft"):
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
            await asyncio.sleep(0)
        return result

    with monkeypatch.context() as patch:
        patch.setattr(git_tracking, "_git", cancel_after_reset)
        task = asyncio.create_task(git_tracking._reconcile_redundant_remote_changes(
            home=home_repo, remote_ref="origin/main", turn_id="reconcile-cancelled", branch="main",
        ))
        with pytest.raises(asyncio.CancelledError):
            await task

    assert _repo_git(home_repo, "rev-parse", "HEAD") == remote_head
    git_tracking.reset_module_state()
    (home_repo / "README.md").write_text("ordinary turn change\n")
    try:
        await git_tracking.commit_turn_changes(turn_id="after-cancellation", trigger="test", home=home_repo)
    finally:
        await git_tracking.cancel_pending_pushes()

    assert _repo_git(home_repo, "show", "HEAD:README.md") == "ordinary turn change"
    assert _repo_git(home_repo, "show", f"HEAD:{locally_committed_controller_path}") == "local controller value"


@pytest.mark.asyncio
async def test_turn_keeps_pulled_controller_file_after_reconcile_result_is_lost(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    deleted_path = ".mimir/deleted.txt"
    (home_repo / ".mimir").mkdir()
    (home_repo / deleted_path).write_text("shared controller file\n")
    _repo_git(home_repo, "add", deleted_path)
    _repo_git(home_repo, "commit", "-qm", "track shared controller file")
    remote = _clone_home_upstream(home_repo, tmp_path, branch="main")
    _repo_git(remote, "rm", deleted_path)
    _repo_git(remote, "commit", "-qm", "delete on remote")
    _repo_git(remote, "push", "-q")
    target = _repo_git(remote, "rev-parse", "HEAD")

    _repo_git(home_repo, "rm", deleted_path)
    (home_repo / "README.md").write_text("local change to reconcile\n")
    _repo_git(home_repo, "commit", "-qam", "delete locally and edit README")
    _repo_git(home_repo, "fetch", "-q", "origin")

    real_git = git_tracking._git

    async def lose_commit_result(*args: str, **kwargs: Any) -> git_tracking.GitResult:
        result = await real_git(*args, **kwargs)
        if args[0] == "commit":
            raise asyncio.TimeoutError
        return result

    with monkeypatch.context() as patch:
        patch.setattr(git_tracking, "_git", lose_commit_result)
        assert not await git_tracking._reconcile_redundant_remote_changes(
            home=home_repo, remote_ref="origin/main", turn_id="lost-result", branch="main",
        )

    assert _repo_git(home_repo, "rev-parse", "HEAD^") == target
    assert _repo_git(home_repo, "show", "HEAD:README.md") == "local change to reconcile"
    _repo_git(home_repo, "push", "-qu", "origin", "main")
    _repo_git(remote, "pull", "-q", "--ff-only")
    new_path = ".mimir/new.txt"
    (remote / ".mimir").mkdir()
    (remote / new_path).write_text("new remote controller file\n")
    _repo_git(remote, "add", new_path)
    _repo_git(remote, "commit", "-qm", "track a new controller file")
    _repo_git(remote, "push", "-q")
    _repo_git(home_repo, "pull", "-q", "--ff-only")

    (home_repo / "README.md").write_text("next turn change\n")
    try:
        await git_tracking.commit_turn_changes(turn_id="after-lost-result", trigger="test", home=home_repo)
    finally:
        await git_tracking.cancel_pending_pushes()

    assert _repo_git(home_repo, "show", "HEAD:README.md") == "next turn change"
    assert _repo_git(home_repo, "show", f"HEAD:{new_path}") == "new remote controller file"
    assert _repo_git(home_repo, "ls-tree", "HEAD", "--", deleted_path) == ""


@pytest.mark.asyncio
@pytest.mark.parametrize("commit_untracking", [False, True], ids=["staged", "committed"])
async def test_turn_respects_manual_controller_untracking_after_refused_reconcile(
    home_repo: Path, locally_committed_controller_path: str, refusing_reconcile_hook: Path,
    commit_untracking: bool,
) -> None:
    target = _repo_git(home_repo, "rev-parse", "origin/main")
    assert not await git_tracking._reconcile_redundant_remote_changes(
        home=home_repo, remote_ref="origin/main", turn_id="refused", branch="main",
    )
    assert _repo_git(home_repo, "rev-parse", "HEAD") == target

    refusing_reconcile_hook.unlink()
    _repo_git(home_repo, "rm", "--cached", locally_committed_controller_path)
    (home_repo / ".gitignore").write_text(".mimir/\n")
    _repo_git(home_repo, "add", ".gitignore")
    if commit_untracking:
        _repo_git(home_repo, "commit", "-qm", "stop tracking controller files")

    (home_repo / "README.md").write_text("next turn change\n")
    try:
        await git_tracking.commit_turn_changes(turn_id="after-untracking", trigger="test", home=home_repo)
    finally:
        await git_tracking.cancel_pending_pushes()

    assert _repo_git(home_repo, "show", "HEAD:README.md") == "next turn change"
    assert _repo_git(home_repo, "ls-files", "--", ".mimir") == ""
    assert _repo_git(home_repo, "ls-tree", "HEAD", "--", ".mimir") == ""
    assert (home_repo / locally_committed_controller_path).read_text() == "local controller value\n"


@pytest.mark.asyncio
async def test_reconcile_retry_preserves_controller_file_on_advanced_target(
    home_repo: Path, tmp_path: Path, locally_committed_controller_path: str, refusing_reconcile_hook: Path,
) -> None:
    remote = _clone_home_upstream(home_repo, tmp_path, branch="upstream-squash")
    old_target = _repo_git(home_repo, "rev-parse", "origin/main")
    assert not await git_tracking._reconcile_redundant_remote_changes(
        home=home_repo, remote_ref="origin/main", turn_id="refused", branch="main",
    )
    assert _repo_git(home_repo, "rev-parse", "HEAD") == old_target

    # Advance the target while keeping the remote changes eligible for reconcile.
    _repo_git(remote, "commit", "-qm", "advance remote", "--allow-empty")
    _repo_git(remote, "push", "-q")
    _repo_git(home_repo, "fetch", "-q", "origin")
    target = _repo_git(remote, "rev-parse", "HEAD")
    assert target != old_target
    refusing_reconcile_hook.unlink()

    assert await git_tracking._reconcile_redundant_remote_changes(
        home=home_repo, remote_ref="origin/main", turn_id="retry-advanced-target", branch="main",
    )
    assert _repo_git(home_repo, "rev-parse", "HEAD^") == target
    assert _repo_git(home_repo, "show", f"HEAD:{locally_committed_controller_path}") == "local controller value"


@pytest.mark.asyncio
async def test_reconcile_retry_preserves_controller_files_after_failed_soft_reset(
    home_repo: Path, locally_committed_controller_path: str,
) -> None:
    local_head = _repo_git(home_repo, "rev-parse", "HEAD")
    target = _repo_git(home_repo, "rev-parse", "origin/main")
    branch_lock = home_repo / ".git/refs/heads/main.lock"
    branch_lock.touch()
    try:
        assert not await git_tracking._reconcile_redundant_remote_changes(
            home=home_repo, remote_ref="origin/main", turn_id="failed-reset", branch="main",
        )
    finally:
        branch_lock.unlink()
    assert _repo_git(home_repo, "rev-parse", "HEAD") == local_head

    # The operator starts tracking the file; the next turn commits an update to it.
    new_path = ".mimir/new.txt"
    new_file = home_repo / new_path
    new_file.write_text("operator controller file\n")
    _repo_git(home_repo, "add", new_path)
    _repo_git(home_repo, "commit", "-qm", "track new controller file")
    new_file.write_text("controller update from turn\n")
    (home_repo / "turn.txt").write_text("ordinary turn change\n")

    try:
        await git_tracking.commit_turn_changes(turn_id="after-failed-reset", trigger="test", home=home_repo)
    finally:
        await git_tracking.cancel_pending_pushes()
    assert _repo_git(home_repo, "show", "HEAD:turn.txt") == "ordinary turn change"
    assert _repo_git(home_repo, "show", f"HEAD:{new_path}") == "controller update from turn"

    assert await git_tracking._reconcile_redundant_remote_changes(
        home=home_repo, remote_ref="origin/main", turn_id="retry-same-target", branch="main",
    )
    assert _repo_git(home_repo, "rev-parse", "HEAD^") == target
    assert _repo_git(home_repo, "show", f"HEAD:{new_path}") == "controller update from turn"
    assert _repo_git(home_repo, "show", f"HEAD:{locally_committed_controller_path}") == "local controller value"


@pytest.mark.asyncio
async def test_turn_keeps_remote_controller_file_after_failed_soft_reset_and_hard_reset(
    home_repo: Path,
) -> None:
    controller_path = ".mimir/shared.txt"
    controller = home_repo / controller_path
    controller.parent.mkdir()
    controller.write_text("remote controller value\n")
    _repo_git(home_repo, "add", controller_path)
    _repo_git(home_repo, "commit", "-qm", "track shared controller file")
    _repo_git(home_repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    _repo_git(home_repo, "rm", controller_path)
    _repo_git(home_repo, "commit", "-qm", "remove controller file locally")
    local_head = _repo_git(home_repo, "rev-parse", "HEAD")

    branch_lock = home_repo / ".git/refs/heads/main.lock"
    branch_lock.touch()
    try:
        assert not await git_tracking._reconcile_redundant_remote_changes(
            home=home_repo, remote_ref="origin/main", turn_id="failed-reset", branch="main",
        )
    finally:
        branch_lock.unlink()
    assert _repo_git(home_repo, "rev-parse", "HEAD") == local_head

    _repo_git(home_repo, "reset", "--hard", "origin/main")
    (home_repo / "README.md").write_text("ordinary turn change\n")
    try:
        await git_tracking.commit_turn_changes(turn_id="after-hard-reset", trigger="test", home=home_repo)
    finally:
        await git_tracking.cancel_pending_pushes()

    assert _repo_git(home_repo, "show", "HEAD:README.md") == "ordinary turn change"
    assert _repo_git(home_repo, "show", f"HEAD:{controller_path}") == "remote controller value"


@pytest.mark.asyncio
async def test_reconcile_aborts_without_unstaging_on_unexpected_diff_failure(
    home_repo: Path, locally_committed_controller_path: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = _repo_git(home_repo, "rev-parse", "origin/main")
    real_git = git_tracking._git

    async def fail_diff(*args: str, **kwargs: Any) -> git_tracking.GitResult:
        if args == ("diff", "--quiet", "--cached"):
            raise git_tracking.GitError(128, "could not read index", args)
        return await real_git(*args, **kwargs)

    monkeypatch.setattr(git_tracking, "_git", fail_diff)
    assert not await git_tracking._reconcile_redundant_remote_changes(
        home=home_repo, remote_ref="origin/main", turn_id="failed-diff", branch="main",
    )
    assert _repo_git(home_repo, "rev-parse", "HEAD") == target
    assert _repo_git(home_repo, "show", f":{locally_committed_controller_path}") == "local controller value"


@pytest.mark.asyncio
async def test_debounced_push_reconciles_squash_merged_proposal_surface(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """chainlink #368: a squash-merged proposal commit can conflict with local
    commits that already contain a tightened/superseding version of the same
    protected file. The push sync should reset onto origin and preserve the live
    local protected-surface content as a fresh commit instead of wedging forever.
    """
    _short_debounce(monkeypatch, 0.0)
    upstream = tmp_path / "upstream.git"
    subprocess.run(
        ["git", "init", "--bare", "-q", "-b", "main", str(upstream)],
        check=True,
    )
    subprocess.run(
        ["git", "remote", "add", "origin", str(upstream)],
        cwd=home_repo, check=True,
    )
    subprocess.run(
        ["git", "push", "-q", "-u", "origin", "main"],
        cwd=home_repo, check=True,
    )

    core = home_repo / "memory" / "core"
    core.mkdir(parents=True)
    rule = core / "40-learned-behaviors.md"
    rule.write_text("local tightened rule\n")
    subprocess.run(
        ["git", "add", str(rule.relative_to(home_repo))],
        cwd=home_repo, check=True,
    )
    subprocess.run(
        ["git", "commit", "-q", "-m", "local tightened proposal"],
        cwd=home_repo, check=True,
    )

    remote_work = tmp_path / "remote-work"
    subprocess.run(["git", "clone", "-q", str(upstream), str(remote_work)], check=True)
    subprocess.run(
        ["git", "config", "user.email", "remote@example.com"],
        cwd=remote_work, check=True,
    )
    subprocess.run(
        ["git", "config", "user.name", "remote"],
        cwd=remote_work, check=True,
    )
    (remote_work / "memory" / "core").mkdir(parents=True, exist_ok=True)
    (remote_work / "memory" / "core" / "40-learned-behaviors.md").write_text(
        "remote squash version\n"
    )
    subprocess.run(
        ["git", "add", "memory/core/40-learned-behaviors.md"],
        cwd=remote_work, check=True,
    )
    subprocess.run(
        ["git", "commit", "-q", "-m", "squash merged proposal"],
        cwd=remote_work, check=True,
    )
    subprocess.run(["git", "push", "-q", "origin", "main"], cwd=remote_work, check=True)

    _repo_git(home_repo, "init", "-q", ".mimir/cultivate/pr-publication/tmp-test/merge")
    await git_tracking._debounced_push(turn_id="t-squash", home=home_repo)

    assert rule.read_text() == "local tightened rule\n"
    remote_show = subprocess.run(
        ["git", "show", "origin/main:memory/core/40-learned-behaviors.md"],
        cwd=home_repo, capture_output=True, text=True, check=True,
    )
    assert remote_show.stdout == "local tightened rule\n"
    events = _read_events(tmp_path)
    reconciled = [e for e in events if e["type"] == "git_pull_reconciled"]
    assert reconciled[-1]["mode"] == "remote_changes_superseded_locally"
    assert [e for e in events if e["type"] == "git_pull_blocked"] == []
    assert [e for e in events if e["type"] == "git_push_failed"] == []


@pytest.mark.asyncio
async def test_debounced_push_restores_stale_main_upstream_and_pushes_explicit_branch(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """chainlink #368: if main's upstream is stale (e.g. points at a proposal
    branch), sync should restore origin/main and push HEAD:main explicitly.
    """
    _short_debounce(monkeypatch, 0.0)
    upstream = tmp_path / "upstream.git"
    subprocess.run(
        ["git", "init", "--bare", "-q", "-b", "main", str(upstream)],
        check=True,
    )
    subprocess.run(
        ["git", "remote", "add", "origin", str(upstream)],
        cwd=home_repo, check=True,
    )
    subprocess.run(
        ["git", "push", "-q", "-u", "origin", "main"],
        cwd=home_repo, check=True,
    )
    subprocess.run(
        ["git", "push", "-q", "origin", "main:proposal/stale"],
        cwd=home_repo, check=True,
    )
    subprocess.run(
        ["git", "branch", "--set-upstream-to", "origin/proposal/stale", "main"],
        cwd=home_repo, check=True,
    )

    (home_repo / "memory").mkdir(exist_ok=True)
    (home_repo / "memory" / "x.md").write_text("x\n")
    subprocess.run(["git", "add", "memory/x.md"], cwd=home_repo, check=True)
    subprocess.run(
        ["git", "commit", "-q", "-m", "local state"],
        cwd=home_repo, check=True,
    )

    await git_tracking._debounced_push(turn_id="t-upstream", home=home_repo)

    upstream_ref = subprocess.run(
        ["git", "rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{upstream}"],
        cwd=home_repo, capture_output=True, text=True, check=True,
    )
    assert upstream_ref.stdout.strip() == "origin/main"
    remote_file = subprocess.run(
        ["git", "show", "origin/main:memory/x.md"],
        cwd=home_repo, capture_output=True, text=True, check=True,
    )
    assert remote_file.stdout == "x\n"
    events = _read_events(tmp_path)
    assert [e for e in events if e["type"] == "git_push_failed"] == []


# ─── proposal cleanup hook ───────────────────────────────────────


@pytest.mark.asyncio
async def test_commit_turn_changes_runs_proposal_cleanup_before_status(
    home_repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    called: list[Path] = []

    def fake_cleanup(
        home: Path, *, previous_skip_reasons: dict[str, str]
    ) -> list[object]:
        called.append(home)
        return []

    monkeypatch.setattr("mimir.proposals.cleanup_resolved_proposal_branches", fake_cleanup)

    await git_tracking.commit_turn_changes(
        turn_id="t-cleanup", trigger="scheduled_tick", home=home_repo, enabled=True,
    )

    assert called == [home_repo]


@pytest.mark.asyncio
async def test_proposal_cleanup_tracks_skip_reasons_for_edge_triggering(
    home_repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mimir.proposals import ProposalCleanupRecord

    previous_states: list[dict[str, str]] = []
    reasons = iter(("open_pr", "open_pr", "content_not_on_main", None))

    def fake_cleanup(
        home: Path, *, previous_skip_reasons: dict[str, str]
    ) -> list[ProposalCleanupRecord]:
        previous_states.append(dict(previous_skip_reasons))
        reason = next(reasons)
        if reason is None:
            return [
                ProposalCleanupRecord(
                    "proposal/pending", "abc", "deleted", "resolved_content_on_main"
                )
            ]
        return [ProposalCleanupRecord("proposal/pending", "abc", "skipped", reason)]

    monkeypatch.setattr(
        "mimir.proposals.cleanup_resolved_proposal_branches", fake_cleanup
    )

    for turn_id in ("t1", "t2", "t3", "t4"):
        await git_tracking._cleanup_resolved_proposal_branches(
            home=home_repo, turn_id=turn_id
        )

    assert previous_states == [
        {},
        {"proposal/pending": "open_pr"},
        {"proposal/pending": "open_pr"},
        {"proposal/pending": "content_not_on_main"},
    ]


@pytest.mark.asyncio
async def test_proposal_cleanup_restart_reannounces_active_skip(
    home_repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mimir.proposals import ProposalCleanupRecord

    previous_states: list[dict[str, str]] = []

    def fake_cleanup(
        home: Path, *, previous_skip_reasons: dict[str, str]
    ) -> list[ProposalCleanupRecord]:
        previous_states.append(dict(previous_skip_reasons))
        return [ProposalCleanupRecord("proposal/pending", "abc", "skipped", "open_pr")]

    monkeypatch.setattr(
        "mimir.proposals.cleanup_resolved_proposal_branches", fake_cleanup
    )

    await git_tracking._cleanup_resolved_proposal_branches(
        home=home_repo, turn_id="before-restart"
    )
    await git_tracking._cleanup_resolved_proposal_branches(
        home=home_repo, turn_id="same-process"
    )
    git_tracking.reset_module_state()
    await git_tracking._cleanup_resolved_proposal_branches(
        home=home_repo, turn_id="after-restart"
    )

    assert previous_states == [
        {},
        {"proposal/pending": "open_pr"},
        {},
    ]

# ─── porcelain summary helper ───────────────────────────────────────


def test_porcelain_summary_truncates() -> None:
    porcelain = (
        " M memory/a.md\n"
        " M memory/b.md\n"
        " M memory/c.md\n"
        " M memory/d.md\n"
        " M memory/e.md\n"
        " M memory/f.md\n"
        " M memory/g.md\n"
    )
    summary = git_tracking._porcelain_summary(porcelain, max_paths=3)
    assert summary.startswith("7 file(s):")
    assert "memory/a.md" in summary
    assert "memory/c.md" in summary
    assert "…+4" in summary
    # The truncated paths should not appear.
    assert "memory/g.md" not in summary


def test_porcelain_summary_handles_rename() -> None:
    porcelain = "R  old/path.md -> new/path.md\n"
    summary = git_tracking._porcelain_summary(porcelain)
    assert "new/path.md" in summary
    assert "old/path.md" not in summary


# ─── health.git_status_summary ──────────────────────────────────────


def test_git_status_summary_uninit_returns_zero(tmp_path: Path) -> None:
    home = tmp_path / "no-git"
    home.mkdir()
    assert health.git_status_summary(home) == (0, [])


def test_git_status_summary_clean_repo(home_repo: Path) -> None:
    # No uncommitted changes — count 0, paths empty.
    assert health.git_status_summary(home_repo) == (0, [])


def test_git_status_summary_git_not_found_returns_zero(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PATH", str(tmp_path / "empty-bin"))
    assert health.git_status_summary(home_repo) == (0, [])


def test_git_status_summary_dirty_truncates(home_repo: Path) -> None:
    (home_repo / "memory").mkdir()
    for c in "abcdef":
        (home_repo / "memory" / f"{c}.md").write_text(f"{c}\n")
    count, paths = health.git_status_summary(home_repo, top_n=3)
    assert count == 6
    # First 3 paths in lex order, then the truncation marker.
    assert len(paths) == 4
    assert paths[-1] == "…+3"
    assert paths[:3] == sorted(paths[:3])


def test_git_status_summary_dirty_under_topn(home_repo: Path) -> None:
    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "a.md").write_text("a\n")
    (home_repo / "memory" / "b.md").write_text("b\n")
    count, paths = health.git_status_summary(home_repo, top_n=3)
    assert count == 2
    assert paths == ["memory/a.md", "memory/b.md"]


@pytest.mark.asyncio
@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="FIFOs are unavailable")
async def test_git_status_summary_timeout_leaves_no_index_lock(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    directory = home_repo / "memory"
    directory.mkdir()
    (directory / "note.md").write_text("next turn\n")
    ignore = directory / ".gitignore"
    # With no writer, Git blocks opening this FIFO during its untracked scan.
    os.mkfifo(ignore)
    try:
        trace = tmp_path / "git-trace.jsonl"
        with monkeypatch.context() as probe:
            probe.setattr(health, "_next_timeout_warning_at", float("-inf"))
            probe.setenv("GIT_OPTIONAL_LOCKS", "1")
            probe.setenv("GIT_TRACE2_EVENT", str(trace))
            assert health.git_status_summary(home_repo) == (0, [])

        events = [json.loads(line) for line in trace.read_text().splitlines()]
        scan = [
            event["event"] for event in events
            if event.get("category") == "status" and event.get("label") == "untracked"
        ]
        assert scan == ["region_enter"], "Git must time out during the untracked scan"
        assert not (home_repo / ".git" / "index.lock").exists()
    finally:
        ignore.unlink()  # Unblock subsequent scans; don't touch any Git lock.

    try:
        await git_tracking.commit_turn_changes(
            turn_id="after-timeout", trigger="user_message", home=home_repo,
        )
        committed = subprocess.run(
            ["git", "show", "HEAD:memory/note.md"],
            cwd=home_repo, capture_output=True, text=True, check=True,
        )
        assert committed.stdout == "next turn\n"
    finally:
        await git_tracking.cancel_pending_pushes()


def test_git_status_summary_timeout_warning_is_rate_limited(
    home_repo: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    def timed_out(cmd, *, timeout, **kwargs):
        raise subprocess.TimeoutExpired(cmd, timeout)

    now = 0.0
    monkeypatch.setattr(health, "monotonic", lambda: now)
    monkeypatch.setattr(health, "_next_timeout_warning_at", float("-inf"))
    monkeypatch.setattr(health, "subprocess", SimpleNamespace(
        run=timed_out, TimeoutExpired=subprocess.TimeoutExpired,
    ))
    caplog.set_level(logging.WARNING, logger=health.__name__)

    assert health.render_git_status_line(home_repo) is None
    assert health.render_git_status_line(home_repo) is None

    warnings = [record for record in caplog.records if record.name == health.__name__]
    assert len(warnings) == 1
    assert warnings[0].levelno == logging.WARNING
    assert "'status', '--porcelain', '--untracked-files=all'" in warnings[0].getMessage()
    assert "timed out after 5 seconds" in warnings[0].getMessage()

    now += health._TIMEOUT_WARNING_INTERVAL_SECONDS
    assert health.render_git_status_line(home_repo) is None
    assert sum(record.name == health.__name__ for record in caplog.records) == 2


# ─── PR 4b: render_git_status_line ──────────────────────────────────


def test_render_git_status_line_clean_returns_none(home_repo: Path) -> None:
    assert health.render_git_status_line(home_repo) is None


def test_render_git_status_line_uninit_returns_none(tmp_path: Path) -> None:
    home = tmp_path / "no-git"
    home.mkdir()
    assert health.render_git_status_line(home) is None


def test_render_git_status_line_singular_file(home_repo: Path) -> None:
    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "x.md").write_text("x\n")
    line = health.render_git_status_line(home_repo)
    assert line is not None
    # Singular noun, count 1, the path, and the home prefix all present.
    assert ": 1 file —" in line
    assert "memory/x.md" in line
    assert str(home_repo) in line


def test_render_git_status_line_plural_with_truncation(home_repo: Path) -> None:
    (home_repo / "memory").mkdir()
    for c in "abcdef":
        (home_repo / "memory" / f"{c}.md").write_text(f"{c}\n")
    line = health.render_git_status_line(home_repo, top_n=3)
    assert line is not None
    assert ": 6 files —" in line
    assert "memory/a.md" in line
    assert "memory/c.md" in line
    assert "…+3" in line
    # Truncated paths should NOT appear in the rendered text.
    assert "memory/f.md" not in line


# ─── push retry + stale escalation ──────────────────────────────────


@pytest.mark.asyncio
async def test_push_failure_schedules_retry(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    retry_gate,
) -> None:
    """A push failure should schedule a retry task in _push_retry_tasks."""
    _short_debounce(monkeypatch, 0.02)

    subprocess.run(
        ["git", "remote", "add", "origin", str(tmp_path / "nonexistent.git")],
        cwd=home_repo, check=True,
    )
    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "x.md").write_text("hello\n")

    await git_tracking.commit_turn_changes(
        turn_id="t1", trigger="user_message", home=home_repo, enabled=True,
    )
    # Wait for the debounce push to fail.
    assert git_tracking._pending_push_task is not None
    await git_tracking._pending_push_task

    # A retry task should have been created.
    key = git_tracking._home_key(home_repo)
    retry_task = git_tracking._push_retry_tasks.get(key)
    assert retry_task is not None
    await retry_gate.get()
    assert not retry_task.done()

    # Clean up.
    retry_task.cancel()
    try:
        await retry_task
    except asyncio.CancelledError:
        pass


@pytest.mark.asyncio
async def test_debounced_push_schedules_retry_under_home_lock(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """chainlink #322: retry-task state is mutated while holding the per-home lock."""
    _short_debounce(monkeypatch, 0.01)
    subprocess.run(
        ["git", "remote", "add", "origin", str(tmp_path / "nonexistent.git")],
        cwd=home_repo, check=True,
    )
    key = git_tracking._home_key(home_repo)
    observed: list[bool] = []
    release_retry = asyncio.Event()

    async def fake_has_origin(_home: Path) -> bool:
        return True

    async def fake_git(*args: str, **kwargs: Any) -> Any:
        if args and args[0] == "pull":
            return git_tracking.GitResult(stdout="", stderr="")
        if args and args[0] == "push":
            raise git_tracking.GitError(1, "network error", args)
        return git_tracking.GitResult(stdout="", stderr="")

    def fake_schedule_retry_locked(**kwargs: Any) -> None:
        observed.append(git_tracking._get_lock(home_repo).locked())
        git_tracking._push_retry_tasks[key] = asyncio.create_task(release_retry.wait())

    monkeypatch.setattr(git_tracking, "_has_origin_remote", fake_has_origin)
    monkeypatch.setattr(git_tracking, "_git", fake_git)
    monkeypatch.setattr(
        git_tracking, "_schedule_push_retry_locked", fake_schedule_retry_locked
    )

    task = asyncio.create_task(
        git_tracking._debounced_push(turn_id="t-lock", home=home_repo)
    )
    await task

    assert observed == [True]
    retry = git_tracking._push_retry_tasks.get(key)
    assert retry is not None
    retry.cancel()
    await asyncio.gather(retry, return_exceptions=True)


@pytest.mark.asyncio
async def test_retry_success_emits_git_push_ok(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    retry_gate,
) -> None:
    """A retry that succeeds emits git_push_ok with via='retry'."""
    _short_debounce(monkeypatch, 0.02)

    subprocess.run(
        ["git", "remote", "add", "origin", str(tmp_path / "nonexistent.git")],
        cwd=home_repo, check=True,
    )
    real_git = git_tracking._git
    push_count = [0]

    async def conditional_git(*args: str, **kwargs: Any) -> Any:
        if args and args[0] == "fetch":
            # The retry path treats a transient fetch failure as a reason to
            # continue to push. Do not make this unit test's timing depend on a
            # real subprocess against the deliberately nonexistent remote.
            raise git_tracking.GitError(1, "network error", args)
        if args and args[0] == "push":
            push_count[0] += 1
            if push_count[0] == 1:
                raise git_tracking.GitError(1, "network error", args)
            # Second call (retry) succeeds.
            return git_tracking.GitResult(stdout="", stderr="")
        return await real_git(*args, **kwargs)

    monkeypatch.setattr(git_tracking, "_git", conditional_git)

    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "x.md").write_text("hello\n")
    await git_tracking.commit_turn_changes(
        turn_id="t-retry", trigger="user_message", home=home_repo, enabled=True,
    )
    # Wait for debounce push (fails) and then the retry (succeeds).
    assert git_tracking._pending_push_task is not None
    await git_tracking._pending_push_task

    key = git_tracking._home_key(home_repo)
    retry_task = git_tracking._push_retry_tasks.get(key)
    assert retry_task is not None
    (await retry_gate.get()).set()
    await retry_task

    events = _read_events(tmp_path)
    ok_events = [e for e in events if e["type"] == "git_push_ok"]
    assert len(ok_events) == 1
    assert ok_events[0]["via"] == "retry"
    assert ok_events[0]["attempt"] == 1


@pytest.mark.asyncio
async def test_retry_exhaustion_emits_git_push_stale(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    retry_gate,
) -> None:
    """After all retries fail, git_push_stale is emitted with unpushed commit count."""
    _short_debounce(monkeypatch, 0.02)

    subprocess.run(
        ["git", "remote", "add", "origin", str(tmp_path / "nonexistent.git")],
        cwd=home_repo, check=True,
    )
    # All push attempts fail (nonexistent remote is already set up).
    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "x.md").write_text("hello\n")
    await git_tracking.commit_turn_changes(
        turn_id="t-stale", trigger="user_message", home=home_repo, enabled=True,
    )

    # Drive the debounce push.
    assert git_tracking._pending_push_task is not None
    await git_tracking._pending_push_task

    # Chain through all retries. Each retry creates a new task ref.
    # Drive until no retry task remains.
    key = git_tracking._home_key(home_repo)
    for _ in range(5):  # upper bound to avoid infinite loop in test
        retry = git_tracking._push_retry_tasks.get(key)
        if retry is None or retry.done():
            break
        (await retry_gate.get()).set()
        try:
            await retry
        except asyncio.CancelledError:
            break

    events = _read_events(tmp_path)
    stale_events = [e for e in events if e["type"] == "git_push_stale"]
    assert len(stale_events) == 1
    # unpushed_commits should be ≥ 1 (we committed but never pushed).
    assert stale_events[0]["unpushed_commits"] >= 1
    assert stale_events[0]["attempts"] == 3


@pytest.mark.asyncio
async def test_new_commit_cancels_retry(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    retry_gate,
) -> None:
    """A new commit (triggering a debounce push) should cancel any pending
    retry task."""
    _short_debounce(monkeypatch, 0.02)

    subprocess.run(
        ["git", "remote", "add", "origin", str(tmp_path / "nonexistent.git")],
        cwd=home_repo, check=True,
    )
    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "x.md").write_text("v1\n")
    await git_tracking.commit_turn_changes(
        turn_id="t1", trigger="user_message", home=home_repo, enabled=True,
    )
    # First debounce fails, schedules retry.
    assert git_tracking._pending_push_task is not None
    await git_tracking._pending_push_task

    key = git_tracking._home_key(home_repo)
    retry_task = git_tracking._push_retry_tasks.get(key)
    assert retry_task is not None and not retry_task.done()
    await retry_gate.get()

    # New commit — should cancel the retry.
    (home_repo / "memory" / "y.md").write_text("v2\n")
    await git_tracking.commit_turn_changes(
        turn_id="t2", trigger="user_message", home=home_repo, enabled=True,
    )
    # The retry task should be cancelled.
    assert retry_task.cancelling()
    try:
        await retry_task
    except asyncio.CancelledError:
        pass
    assert retry_task.done()

    # New retry task ref is None or a fresh task (from the new debounce failure).
    # Cancel the second debounce to keep test clean.
    second_debounce = git_tracking._pending_push_task
    if second_debounce and not second_debounce.done():
        second_debounce.cancel()
        try:
            await second_debounce
        except asyncio.CancelledError:
            pass


def test_short_err_redacts_secrets():
    """chainlink #259: _short_err routes through git_bootstrap._redact so a
    credential in a git error message (token-in-URL, etc.) is stripped
    before it lands in the auto-committed events.jsonl."""
    from mimir.git_tracking import _short_err
    exc = Exception(
        "fatal: unable to access "
        "https://x:ghp_0123456789abcdefghijklmnopqrstuvwxyz@github.com/o/r.git"
    )
    out = _short_err(exc)
    assert "ghp_0123456789abcdefghijklmnopqrstuvwxyz" not in out
    assert "[REDACTED]" in out
    # Still single-lined + bounded.
    assert "\n" not in out and len(out) <= 500


def test_short_err_plain_message_unchanged():
    """A secret-free error is passed through (minus whitespace collapse)."""
    from mimir.git_tracking import _short_err
    assert _short_err(Exception("fatal: not a git repository")) == (
        "fatal: not a git repository"
    )


# ─── "nothing to commit" soft no-op via stdout (chainlink #299 follow-up) ──


async def test_commit_nothing_to_commit_on_stdout_is_soft_noop(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """git reports "nothing to commit, working tree clean" on STDOUT (not
    stderr) with rc=1 — e.g. when the only ``git status`` changes are
    embedded-repo gitlinks that ``git add -A`` won't stage (the mimirbot
    ``.review-scratch`` nested-repo case). The hook must treat that as a
    no-op, NOT emit git_commit_failed. Pre-fix the guard only checked
    stderr (empty here), so it fired every turn."""
    _short_debounce(monkeypatch)

    async def fake_git(*args: str, cwd=None, timeout: float = 0.0):
        head = args[:1]
        if args[:2] == ("--no-optional-locks", "status"):
            return git_tracking.GitResult(
                stdout=" M .review-scratch/nested\n", stderr="",
            )
        if head == ("add",):
            return git_tracking.GitResult(stdout="", stderr="")
        if head == ("commit",):
            raise git_tracking.GitError(
                1, "", args,
                stdout="On branch main\nnothing to commit, working tree clean\n",
            )
        return git_tracking.GitResult(stdout="", stderr="")

    monkeypatch.setattr(git_tracking, "_git", fake_git)
    await git_tracking.commit_turn_changes(
        turn_id="t1", trigger="poller", home=home_repo, enabled=True,
    )
    failures = [
        e for e in _read_events(tmp_path)
        if e.get("type") == "git_commit_failed"
    ]
    assert not failures, f"'nothing to commit' must be a soft no-op; got {failures}"


async def test_commit_real_error_still_emits_git_commit_failed(
    home_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The widened soft-no-op guard must NOT swallow genuine commit
    failures — a non-benign error still surfaces as git_commit_failed."""
    _short_debounce(monkeypatch)

    async def fake_git(*args: str, cwd=None, timeout: float = 0.0):
        head = args[:1]
        if args[:2] == ("--no-optional-locks", "status"):
            return git_tracking.GitResult(stdout=" M file.txt\n", stderr="")
        if head == ("add",):
            return git_tracking.GitResult(stdout="", stderr="")
        if head == ("commit",):
            raise git_tracking.GitError(
                128, "fatal: unable to write commit object", args, stdout="",
            )
        return git_tracking.GitResult(stdout="", stderr="")

    monkeypatch.setattr(git_tracking, "_git", fake_git)
    await git_tracking.commit_turn_changes(
        turn_id="t2", trigger="poller", home=home_repo, enabled=True,
    )
    failures = [
        e for e in _read_events(tmp_path)
        if e.get("type") == "git_commit_failed"
    ]
    assert len(failures) == 1, (
        f"real commit error must emit git_commit_failed; got {failures}"
    )
    assert failures[0].get("stage") == "commit"


# ─── chainlink #353: surface silently-ignored notes ──────────────────


@pytest.mark.asyncio
async def test_surfaces_ignored_note_under_tracked_root(
    home_repo: Path, tmp_path: Path,
) -> None:
    """A prose note under a tracked root that git is ignoring is surfaced as
    ``git_ignored_note_skipped`` — not silently dropped by ``git add -A`` (the
    failure muninn hit with state/voice-drafts.md)."""
    home = home_repo
    # home_repo has no .gitignore; ignore one specific note under state/.
    (home / ".gitignore").write_text("state/lost-note.md\n")
    (home / "state").mkdir(exist_ok=True)
    (home / "state" / "lost-note.md").write_text("a dropped note\n")
    # A tracked change so commit_turn_changes proceeds past the no-op fast path.
    (home / "memory").mkdir(exist_ok=True)
    (home / "memory" / "real.md").write_text("real\n")

    await git_tracking.commit_turn_changes(
        turn_id="t1", trigger="user_message", home=home, enabled=True,
    )

    skipped = [
        e for e in _read_events(tmp_path)
        if e.get("type") == "git_ignored_note_skipped"
    ]
    assert skipped, "expected a git_ignored_note_skipped event"
    assert any("state/lost-note.md" in p for p in skipped[0].get("paths", []))



@pytest.mark.asyncio
async def test_ignored_note_marker_suppresses_intentional_artifact_subtree(
    home_repo: Path, tmp_path: Path,
) -> None:
    """Ignored package/vendor trees under state/ can contain thousands of README
    files. A local marker lets intentionally ignored artifact subtrees stay quiet
    while plain lost notes under state/ still surface."""
    home = home_repo
    (home / ".gitignore").write_text("state/vendor-artifacts/\n")
    artifact_dir = home / "state" / "vendor-artifacts"
    artifact_dir.mkdir(parents=True)
    (artifact_dir / ".mimir-ignore-notes-ok").write_text(
        "runtime package install; intentionally ignored\n"
    )
    (artifact_dir / "README.md").write_text("package readme, not mimir state\n")
    # A tracked change so commit_turn_changes proceeds past the no-op fast path.
    (home / "memory").mkdir(exist_ok=True)
    (home / "memory" / "real.md").write_text("real\n")

    await git_tracking.commit_turn_changes(
        turn_id="t1", trigger="user_message", home=home, enabled=True,
    )

    skipped = [
        e for e in _read_events(tmp_path)
        if e.get("type") == "git_ignored_note_skipped"
    ]
    assert not skipped


@pytest.mark.asyncio
async def test_ignored_note_file_marker_suppresses_intentional_single_file(
    home_repo: Path, tmp_path: Path,
) -> None:
    """A single intentionally local note can be suppressed without muting its
    whole parent directory."""
    home = home_repo
    (home / ".gitignore").write_text("memory/issues/local-only.md*\n")
    issue_dir = home / "memory" / "issues"
    issue_dir.mkdir(parents=True)
    (issue_dir / "local-only.md").write_text("local experiment note\n")
    (issue_dir / "local-only.md.mimir-ignore-notes-ok").write_text(
        "intentionally local\n"
    )
    # A tracked change so commit_turn_changes proceeds past the no-op fast path.
    (home / "memory" / "real.md").write_text("real\n")

    await git_tracking.commit_turn_changes(
        turn_id="t1", trigger="user_message", home=home, enabled=True,
    )

    skipped = [
        e for e in _read_events(tmp_path)
        if e.get("type") == "git_ignored_note_skipped"
    ]
    assert not skipped


@pytest.mark.asyncio
async def test_no_ignored_note_event_for_attachments_root(
    home_repo: Path, tmp_path: Path,
) -> None:
    """attachments/ is intentionally NOT a tracked root (the home .gitignore is an
    allowlist that excludes it; it holds transient inbound/generated artifacts).
    An ignored prose note there is *expected*, so it must NOT surface a
    git_ignored_note_skipped signal — relocating to memory/state is the way to
    persist (chainlink #356 reverted)."""
    home = home_repo
    (home / ".gitignore").write_text("attachments/transient-note.md\n")
    (home / "attachments").mkdir(exist_ok=True)
    (home / "attachments" / "transient-note.md").write_text("a transient note\n")
    # A tracked change so commit_turn_changes proceeds past the no-op fast path.
    (home / "memory").mkdir(exist_ok=True)
    (home / "memory" / "real.md").write_text("real\n")

    await git_tracking.commit_turn_changes(
        turn_id="t1", trigger="user_message", home=home, enabled=True,
    )

    skipped = [
        e for e in _read_events(tmp_path)
        if e.get("type") == "git_ignored_note_skipped"
    ]
    assert not any(
        "attachments/" in p
        for e in skipped for p in e.get("paths", [])
    ), "attachments/ prose must NOT surface a skipped-note signal"


@pytest.mark.asyncio
async def test_no_ignored_note_event_for_clean_tracked_write(
    home_repo: Path, tmp_path: Path,
) -> None:
    """A normal tracked write emits no ignored-note signal (no false positive)."""
    home = home_repo
    (home / "memory").mkdir(exist_ok=True)
    (home / "memory" / "note.md").write_text("real\n")

    await git_tracking.commit_turn_changes(
        turn_id="t1", trigger="user_message", home=home, enabled=True,
    )

    assert not [
        e for e in _read_events(tmp_path)
        if e.get("type") == "git_ignored_note_skipped"
    ]


def test_git_ignored_note_skipped_classifies_negative() -> None:
    from mimir.feedback.rules import classify

    assert classify("git_ignored_note_skipped") == ("negative", "ignored_write")


@pytest.mark.asyncio
async def test_commit_refuses_when_live_home_is_on_feature_branch(
    home_repo: Path, tmp_path: Path,
) -> None:
    """chainlink #368 update: the live home repo must not silently commit
    turn state to a feature/proposal branch. Refuse the commit and surface an
    invariant violation instead.
    """
    subprocess.run(["git", "checkout", "-q", "-b", "proposal/edit"], cwd=home_repo, check=True)
    before = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=home_repo, capture_output=True, text=True, check=True,
    ).stdout.strip()

    (home_repo / "memory").mkdir()
    (home_repo / "memory" / "off-main.md").write_text("should not commit\n")

    await git_tracking.commit_turn_changes(
        turn_id="t-off-main", trigger="user_message", home=home_repo, enabled=True,
    )

    after = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=home_repo, capture_output=True, text=True, check=True,
    ).stdout.strip()
    assert after == before
    status = subprocess.run(
        ["git", "status", "--porcelain"], cwd=home_repo, capture_output=True, text=True, check=True,
    ).stdout
    assert "memory/" in status
    events = _read_events(tmp_path)
    violations = [e for e in events if e["type"] == "git_home_invariant_violation"]
    assert violations[-1]["invariant"] == "live_branch"
    assert violations[-1]["observed"] == "proposal/edit"
    assert violations[-1]["action"] == "commit_refused"
