"""Post-turn git commit + debounced push for /mimir-home.

Implements PR 4a of the MIMIR_HOME_GIT_TRACKING.md spec: a small module
the agent calls in the post-message phase of every turn. The common case
(no memory writes this turn) is a single ``git status --porcelain`` call
and an early return — most turns don't touch tracked state.

Design contract (see spec §"Post-turn commit hook contract"):

- **Empty-porcelain turns are free.** No commit, no push, no debounce
  scheduling. Return after the porcelain check (~5ms).
- **Per-turn commit, debounced push.** Each turn that touches tracked
  state gets its own commit (audit-trail granularity) but pushes
  coalesce on a 60s window.
- **Debounce semantics.** Each new commit cancels the prior pending
  push task and reschedules. A burst of N commits within <60s
  produces N commits and 1 push.
- **Push failures never block the next turn.** They surface as
  ``git_push_failed`` algedonic events.
- **Behavior gated on ``MIMIR_GIT_TRACKING_ENABLED=true``.** Default
  off so PR 4a lands inert ahead of the gitignore + secret hook in
  PR 4b. When disabled, ``commit_turn_changes`` is a no-op.
- **Proposal cleanup status is event-log state.** Read the most recent
  ``proposal_branch_cleanup_skipped`` event per branch from
  ``<MIMIR_HOME>/logs/events.jsonl``. Skip-state changes re-emit, and process
  restart clears the in-memory de-duplication map so every active skip is
  announced again on the next successful sweep.

The module is a singleton-by-coordination: ``_pending_push_task`` and
``_push_debounce_lock`` live at module scope so concurrent turns share
the same debounce window. Tests reset module state via
``reset_module_state()``.
"""

from __future__ import annotations

import asyncio
import errno
import json
import logging
import os
import random
import signal
import stat
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO

from .event_logger import log_event
from .git_bootstrap import GIT_TERM_GRACE_SECONDS, _signal_git_group

log = logging.getLogger(__name__)


# ─── module-level coordination ────────────────────────────────────────

# CR2 (external I/O) fix: keyed by home path, not singleton. Pre-fix
# ``_push_debounce_lock`` and ``_pending_push_task`` were single
# module globals — a turn that committed in one repo path would
# cancel a pending push in a *different* repo path if the agent ever
# served more than one home. Today only one home is served per
# process so this was dormant, but the singleton coupled
# theoretically-independent agents (multi-home dev, integration
# tests running the agent twice) and made the function untestable
# in parallel. Per-home dicts keep state isolated; existing API
# (``commit_turn_changes(home=...)``) flows the discriminator
# through naturally.
_push_debounce_locks: dict[str, asyncio.Lock] = {}
_pending_push_tasks: dict[str, asyncio.Task] = {}
_push_retry_tasks: dict[str, asyncio.Task | None] = {}
# Latest successful proposal cleanup observation, kept in memory so a restart
# announces the current state again rather than inheriting stale suppression.
_proposal_cleanup_skip_reasons: dict[str, dict[str, str]] = {}
# Keyed by (home, for_turn): only reconcile scans include the social outbox.
_skipped_embedded_repos: dict[tuple[str, bool], set[str]] = {}


@dataclass
class _IndexLockEpisode:
    blocked_commits: int = 0
    blocked_pulls: int = 0
    stale_emitted: bool = False


_index_lock_episodes: dict[str, _IndexLockEpisode] = {}
_commit_failure_states: dict[str, dict[str, Any]] = {}

# Retry schedule after a push failure. Tests monkeypatch this.
PUSH_RETRY_DELAYS: tuple[float, ...] = (300.0, 900.0, 2700.0)  # 5m, 15m, 45m


def __getattr__(name: str):
    """Backwards-compat shim for the old singleton API. Tests (and any
    operator script that introspects module state) can still read
    ``git_tracking._pending_push_task`` and get the live task for the
    one-home case. Raises AttributeError when more than one home is
    active so multi-home callers see a clear signal that they need
    to use the per-home dict directly."""
    if name == "_pending_push_task":
        active = [t for t in _pending_push_tasks.values() if t is not None]
        if not active:
            return None
        if len(active) == 1:
            return active[0]
        # Multi-home is the case the per-home shape was added to support;
        # the singleton accessor can't disambiguate.
        raise AttributeError(
            f"_pending_push_task is per-home now ({len(active)} active "
            f"tasks); use _pending_push_tasks dict keyed by resolved "
            f"home path."
        )
    if name == "_push_debounce_lock":
        active = list(_push_debounce_locks.values())
        if not active:
            return None
        if len(active) == 1:
            return active[0]
        raise AttributeError(
            f"_push_debounce_lock is per-home now ({len(active)} locks); "
            f"use _push_debounce_locks dict keyed by resolved home path."
        )
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

# Tunables — callers can override for tests. Spec says 60s debounce,
# 30s push timeout, 10s per-call timeout for non-push commands.
DEBOUNCE_SECONDS = 60.0
PUSH_TIMEOUT_SECONDS = 30.0
COMMAND_TIMEOUT_SECONDS = 10.0
# Short, bounded retries for cross-process Git index contention (#880). The
# process-local per-home lock remains the primary serialization mechanism; this
# only covers writers that cannot participate in that lock. Tests monkeypatch
# both the schedule and jitter.
INDEX_LOCK_RETRY_DELAYS: tuple[float, ...] = (0.05, 0.15, 0.35)
INDEX_LOCK_RETRY_JITTER_SECONDS = 0.025
INDEX_LOCK_STALE_SECONDS = 10 * 60
INDEX_LOCK_OBSERVATION_SECONDS = 0.1
COMMIT_FAILURE_ALERT_COUNT = 3
COMMIT_FAILURE_ALERT_SECONDS = 30 * 60
COMMIT_FAILURE_REALERT_SECONDS = 24 * 60 * 60
_INDEX_TOUCHING_SUBCOMMANDS = frozenset({"add", "commit", "fetch", "pull", "reset"})
_INDEX_LOCK_COLLISION_MARKERS = (
    "file exists",
    "another git process",
)


def _home_key(home: Path) -> str:
    """Resolve home to a canonical key for the per-home state dicts.
    Use the resolved absolute path so symlinks / relative paths
    don't produce two keys for the same physical home."""
    try:
        return str(home.resolve())
    except OSError:
        return str(home)


def _get_lock(home: Path) -> asyncio.Lock:
    """Lazy lock creation — asyncio.Lock binds to the running loop, so
    we can't create it at import time (no loop yet)."""
    key = _home_key(home)
    lock = _push_debounce_locks.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _push_debounce_locks[key] = lock
    return lock


def reset_module_state() -> None:
    """Test helper — drop debounce state so each test starts clean."""
    for task in list(_pending_push_tasks.values()):
        if task is not None and not task.done():
            task.cancel()
    _pending_push_tasks.clear()
    for task in list(_push_retry_tasks.values()):
        if task is not None and not task.done():
            task.cancel()
    _push_retry_tasks.clear()
    _push_debounce_locks.clear()
    _proposal_cleanup_skip_reasons.clear()
    _skipped_embedded_repos.clear()
    _index_lock_episodes.clear()
    _commit_failure_states.clear()


# ─── git error type + subprocess wrapper ─────────────────────────────


class GitError(RuntimeError):
    """A git invocation returned non-zero. ``returncode``/``stderr``
    are exposed for callers that want to discriminate (e.g. "nothing
    to commit" is a soft path)."""

    def __init__(
        self,
        returncode: int,
        stderr: str,
        cmd: tuple[str, ...],
        stdout: str = "",
        attempts: int = 1,
    ) -> None:
        attempt_suffix = f" after {attempts} attempts" if attempts > 1 else ""
        super().__init__(
            f"git {' '.join(cmd)} failed (rc={returncode}){attempt_suffix}: "
            f"{stderr.strip()}"
        )
        self.returncode = returncode
        self.stderr = stderr
        self.attempts = attempts
        # git writes "nothing to commit, working tree clean" (and the
        # "no changes added to commit" hint) to STDOUT, not stderr — so
        # callers discriminating the soft "nothing to commit" path must
        # inspect stdout too (chainlink #299 follow-up: the post-turn
        # commit hook emitted a spurious git_commit_failed every turn
        # because it only checked stderr, which is empty for that case).
        self.stdout = stdout
        self.cmd = cmd


@dataclass
class GitResult:
    stdout: str
    stderr: str


def _is_index_lock_collision(
    *, returncode: int, stderr: str, args: tuple[str, ...]
) -> bool:
    """Return whether this is the narrow retryable Git index-lock shape.

    Require rc=128, an index-touching subcommand, and lock-specific stderr so
    auth, network, hook, and merge/rebase failures retain their existing paths.
    """
    if returncode != 128 or not args or args[0] not in _INDEX_TOUCHING_SUBCOMMANDS:
        return False
    error = stderr.casefold()
    return "index.lock" in error and any(
        marker in error for marker in _INDEX_LOCK_COLLISION_MARKERS
    )


async def _git_once(
    *args: str,
    cwd: Path,
    timeout: float,
) -> GitResult:
    """Run one bounded ``git`` attempt."""
    returncode, stdout_b, stderr_b = await _git_bytes(*args, cwd=cwd, timeout=timeout)
    stdout = stdout_b.decode("utf-8", errors="replace")
    stderr = stderr_b.decode("utf-8", errors="replace")
    if returncode != 0:
        raise GitError(returncode or -1, stderr, args, stdout=stdout)
    return GitResult(stdout=stdout, stderr=stderr)


CLEANUP_JOIN_TIMEOUT = 15.0


class GitCleanupTimeout(RuntimeError):
    """Owned Git cleanup did not finish; repository recovery is not safe."""


def _consume_cleanup_result(task: asyncio.Future) -> None:
    if not task.cancelled():
        task.exception()


async def _finish_cleanup(awaitable: Any) -> Any:
    """Join cleanup against one deadline, even if the caller is cancelled again.

    asyncio.wait bounds the join without waiting for the owned task to accept
    cancellation (unlike wait_for(task)). Timeout is a hard failure, not proof
    that cleanup completed: callers must not start recovery on that basis.
    """
    task = asyncio.ensure_future(awaitable)
    loop = asyncio.get_running_loop()
    deadline = loop.time() + CLEANUP_JOIN_TIMEOUT
    cancelled = None
    while not task.done():
        remaining = deadline - loop.time()
        if remaining <= 0:
            task.cancel()
            task.add_done_callback(_consume_cleanup_result)
            log.error("Git cleanup did not join within %ss", CLEANUP_JOIN_TIMEOUT)
            raise GitCleanupTimeout("Git cleanup deadline exceeded")
        try:
            await asyncio.wait([task], timeout=remaining)
        except asyncio.CancelledError as exc:
            cancelled = exc
    # Nested cleanup failure must not become an ordinary cancellation, which
    # would let a caller attempt rebase recovery over an outstanding writer.
    if not task.cancelled() and isinstance(task.exception(), GitCleanupTimeout):
        raise task.exception()
    if cancelled is not None:
        _consume_cleanup_result(task)
        raise cancelled
    return task.result()


async def _read_git_pipe(pipe: BinaryIO) -> bytes:
    with pipe:
        reader = asyncio.StreamReader()
        transport, _ = await asyncio.get_running_loop().connect_read_pipe(
            lambda: asyncio.StreamReaderProtocol(reader), pipe,
        )
        try:
            return await reader.read()
        finally:
            transport.close()


async def _wait_git_process(proc: subprocess.Popen) -> int:
    # Usually the child has already exited by the time both pipes reach EOF.
    while (returncode := proc.poll()) is None:
        await asyncio.sleep(0.01)
    return returncode


async def _reap_git_process(
    proc: subprocess.Popen, output: asyncio.Future,
) -> None:
    # Keep the leader unreaped until escalation. Otherwise its PID can be
    # reused, and a Git helper can also outlive it after closing its pipes.
    try:
        if _signal_git_group(proc, signal.SIGTERM):
            try:
                await asyncio.sleep(GIT_TERM_GRACE_SECONDS)
            finally:
                _signal_git_group(proc, signal.SIGKILL)
    except PermissionError:
        # Still require the process and pipes to finish before recovery.
        # A denied signal is not proof that the group stopped.
        pass
    await _wait_git_process(proc)
    await output


async def _git_bytes(
    *args: str, cwd: Path, timeout: float,
) -> tuple[int | None, bytes, bytes]:
    if os.name != "posix":
        return await _git_bytes_without_group(*args, cwd=cwd, timeout=timeout)

    # asyncio's subprocess watcher reaps a leader as soon as it exits, even
    # while a descendant still holds its pipes. Use Popen so we keep ownership
    # of the group until we finish normally or signal it on timeout/cancellation.
    proc = subprocess.Popen(
        ["git", *args], cwd=str(cwd), stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, start_new_session=True,
    )
    readers = [
        asyncio.create_task(_read_git_pipe(pipe)) for pipe in (proc.stdout, proc.stderr)
    ]
    output = asyncio.gather(*readers)
    try:
        async with asyncio.timeout(timeout):
            stdout, stderr = await asyncio.shield(output)
            return await _wait_git_process(proc), stdout, stderr
    except BaseException:
        # Keep draining during the TERM grace period; closing the pipes or
        # waiting for the leader alone could interrupt Git's own cleanup.
        await _finish_cleanup(_reap_git_process(proc, output))
        raise
    finally:
        for reader in readers:
            if not reader.done():
                reader.cancel()
        output.add_done_callback(_consume_cleanup_result)


async def _reap_git_process_without_group(proc: asyncio.subprocess.Process) -> None:
    try:
        if proc.returncode is None:
            # On Windows terminate() is TerminateProcess, the same as kill().
            proc.terminate()
    except (ProcessLookupError, PermissionError):
        pass
    # wait() alone can hang on paused pipe transports after communicate was
    # cancelled. Restart readers first. Do not await again in a finally: when
    # the join deadline cancels this drain, that would strand the cleanup task.
    await proc.communicate()
    await proc.wait()


async def _git_bytes_without_group(
    *args: str, cwd: Path, timeout: float,
) -> tuple[int | None, bytes, bytes]:
    spawning = asyncio.create_task(asyncio.create_subprocess_exec(
        "git",
        *args,
        cwd=str(cwd),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    ))
    try:
        proc = await asyncio.shield(spawning)
    except asyncio.CancelledError:
        # Cancellation can race subprocess creation before we receive its handle.
        async def reap_spawn() -> None:
            proc = await spawning
            await _reap_git_process_without_group(proc)

        await _finish_cleanup(reap_spawn())
        raise
    try:
        stdout_b, stderr_b = await asyncio.wait_for(
            proc.communicate(), timeout=timeout
        )
    except BaseException:
        await _finish_cleanup(_reap_git_process_without_group(proc))
        raise
    # communicate() already drained the pipes and reaped the successful child.
    # Its PID is no longer ours; neither signal it nor communicate a second time.
    return proc.returncode, stdout_b, stderr_b


async def cancel_pending_pushes() -> None:
    """Join this loop's workers after producers quiesce; discard foreign entries.

    Tasks cannot be cancelled or joined safely from another loop. Dropping those
    references also keeps closed-loop generations from accumulating here.
    """
    loop = asyncio.get_running_loop()
    snapshots = [
        (registry, list(registry.items()))
        for registry in (_pending_push_tasks, _push_retry_tasks)
    ]
    tasks = {
        task for _, items in snapshots for _, task in items
        if task is not None and task.get_loop() is loop
    }
    for task in tasks:
        if not task.done():
            task.cancel()
    try:
        results = await _finish_cleanup(asyncio.gather(*tasks, return_exceptions=True))
    finally:
        # Workers can remove themselves while being joined. Never erase a replacement.
        for registry, items in snapshots:
            for key, task in items:
                if registry.get(key) is task and (
                    task is None or task.get_loop() is not loop or task.done()
                ):
                    registry.pop(key, None)
    errors = [result for result in results if isinstance(result, Exception)]
    if errors:
        raise ExceptionGroup("git push cleanup failed", errors)


async def _git(
    *args: str,
    cwd: Path,
    timeout: float = COMMAND_TIMEOUT_SECONDS,
) -> GitResult:
    """Run ``git <args>`` with bounded index-lock collision retries.

    Raises ``GitError`` on non-zero exit or ``asyncio.TimeoutError`` on
    timeout. Only rc=128 index-lock collisions on index-touching commands are
    retried; every other failure is raised immediately. This generic helper
    never deletes locks; only the per-turn home add/commit path may recover one.
    """
    attempts = 0
    while True:
        attempts += 1
        try:
            return await _git_once(*args, cwd=cwd, timeout=timeout)
        except GitError as exc:
            retryable = _is_index_lock_collision(
                returncode=exc.returncode,
                stderr=exc.stderr,
                args=args,
            )
            if not retryable or attempts > len(INDEX_LOCK_RETRY_DELAYS):
                if retryable and attempts > 1:
                    raise GitError(
                        exc.returncode,
                        exc.stderr,
                        exc.cmd,
                        stdout=exc.stdout,
                        attempts=attempts,
                    ) from exc
                raise
            delay = INDEX_LOCK_RETRY_DELAYS[attempts - 1]
            if INDEX_LOCK_RETRY_JITTER_SECONDS > 0:
                delay += random.uniform(0.0, INDEX_LOCK_RETRY_JITTER_SECONDS)
            await asyncio.sleep(delay)


def _same_uid_non_git_process(
    process: Path, process_uid: int, lock_uid: int,
) -> tuple[bool, str]:
    """Return the denied-probe exemption and a bounded, sanitized comm outcome."""
    if process_uid != lock_uid or lock_uid != os.geteuid():
        return False, "unreadable"
    try:
        # Linux comm is at most 15 bytes plus newline. Bound the read and fail
        # closed on unreadable, empty, truncated or malformed live identity.
        with (process / "comm").open("rb") as stream:
            raw = stream.read(17)
    except (FileNotFoundError, ProcessLookupError):
        # The process exited after the denied probe; it cannot hold the lock.
        return True, "exited"
    except OSError:
        return False, "unreadable"
    if not (2 <= len(raw) <= 16 and raw.endswith(b"\n")):
        return False, "unreadable"
    name = raw[:-1]
    if not all(33 <= char <= 126 for char in name):
        return False, "unreadable"
    # Only validated printable ASCII (at most 15 bytes) reaches the debug log.
    # Include dashed Git helper executables, not arbitrary substring matches.
    return name != b"git" and not name.startswith(b"git-"), name.decode("ascii")


def _home_repo_has_live_users(
    home: Path, lock_stat: os.stat_result, *, proc_root: Path = Path("/proc"),
) -> bool:
    """Conservative Linux cwd/fd probe with a narrow denied-access name heuristic.

    Unknown-owner inspection failures refuse recovery. For a lock owned by our
    effective uid, PermissionError on a verified foreign-uid process is tolerated
    per cwd/fd entry; all readable evidence is still checked. This permits
    unprivileged recovery beside container init/root processes, but is NOT proof
    of quiescence: an unreadable foreign-uid process could hold the lock
    (including via privilege changes or fd passing).

    Same-uid EACCES is tolerated if the process has exited, or with a readable,
    nonempty comm identifying a non-git process. This admits hardened,
    non-dumpable agent processes: ordinary exec of git resets dumpability,
    making the writer inspectable. Git/git-* or unavailable identities still
    refuse recovery.
    Names are not ownership proof: a renamed/non-dumpable writer, non-git writer,
    inherited/passed fd or exec race can defeat this heuristic. We accept these
    residual risks only on the home recovery path after the stale age bound and
    two unchanged observations, never for fresh locks. Readable cwd/fd ownership
    always blocks, including for non-git processes; other IO failures still
    refuse recovery. Disappearing processes/fds are normal; a process without
    a cwd can still hold the lock. Include this process and home subdirectories.
    """
    process_id = "unknown"
    operation = "resolve-home"
    try:
        home = home.resolve(strict=True)
        operation = "list-processes"
        processes = list(proc_root.iterdir())
        if not any(process.name.isdecimal() for process in processes):
            log.debug("Home lock recovery refused: no numeric process entries")
            return True  # unavailable/non-proc mount: cannot prove quiescence
        for process in processes:
            if not process.name.isdecimal():
                continue
            process_id = process.name
            operation = "stat-process-owner"
            try:
                process_uid = process.stat().st_uid
            except FileNotFoundError:
                continue
            # Unknown ownership fails closed via the outer handler. Only our
            # own locks admit the foreign-uid PermissionError exception.
            foreign_uid = (
                lock_stat.st_uid == os.geteuid() and process_uid != lock_stat.st_uid
            )
            operation = "resolve-cwd"
            try:
                cwd = (process / "cwd").resolve(strict=True)
            except FileNotFoundError:
                pass
            except PermissionError as exc:
                exempt, comm = False, "unreadable"
                if not foreign_uid and exc.errno == errno.EACCES:
                    exempt, comm = _same_uid_non_git_process(
                        process, process_uid, lock_stat.st_uid,
                    )
                if not foreign_uid and not exempt:
                    log.debug("Home lock recovery refused: pid=%s uid=%s operation=%s comm=%s permission denied",
                              process_id, process_uid, operation, comm)
                    return True
            else:
                if cwd == home or home in cwd.parents:
                    log.debug("Home lock recovery refused: pid=%s uid=%s cwd uses home",
                              process_id, process_uid)
                    return True
            operation = "list-fds"
            try:
                descriptors = list((process / "fd").iterdir())
            except FileNotFoundError:
                continue
            except PermissionError as exc:
                exempt, comm = False, "unreadable"
                if not foreign_uid and exc.errno == errno.EACCES:
                    exempt, comm = _same_uid_non_git_process(
                        process, process_uid, lock_stat.st_uid,
                    )
                if not foreign_uid and not exempt:
                    log.debug("Home lock recovery refused: pid=%s uid=%s operation=%s comm=%s permission denied",
                              process_id, process_uid, operation, comm)
                    return True
                continue
            for descriptor in descriptors:
                operation = "stat-fd"
                try:
                    opened = descriptor.stat()
                except FileNotFoundError:
                    continue
                except PermissionError as exc:
                    exempt, comm = False, "unreadable"
                    if not foreign_uid and exc.errno == errno.EACCES:
                        exempt, comm = _same_uid_non_git_process(
                            process, process_uid, lock_stat.st_uid,
                        )
                    if not foreign_uid and not exempt:
                        log.debug("Home lock recovery refused: pid=%s uid=%s operation=%s comm=%s permission denied",
                                  process_id, process_uid, operation, comm)
                        return True
                    continue
                if (opened.st_dev, opened.st_ino) == (lock_stat.st_dev, lock_stat.st_ino):
                    log.debug("Home lock recovery refused: pid=%s uid=%s fd holds lock",
                              process_id, process_uid)
                    return True
    except (OSError, RuntimeError) as exc:
        # Deliberately omit exception text and discovered paths: diagnostics
        # need the refusal category, not arbitrary process-controlled strings.
        log.debug("Home lock recovery refused: pid=%s operation=%s error=%s errno=%s",
                  process_id, operation, type(exc).__name__, getattr(exc, "errno", None))
        return True
    return False


def _lock_snapshot(home: Path) -> os.stat_result:
    # Do not follow a .git indirection into another checkout or a lock symlink.
    if not stat.S_ISDIR((home / ".git").lstat().st_mode):
        raise OSError("home .git is not a directory")
    snapshot = (home / ".git" / "index.lock").lstat()
    if not stat.S_ISREG(snapshot.st_mode):
        raise OSError("home index.lock is not a regular file")
    return snapshot


def _same_lock(left: os.stat_result, right: os.stat_result) -> bool:
    return (
        left.st_dev, left.st_ino, left.st_size, left.st_mtime_ns, left.st_ctime_ns,
    ) == (
        right.st_dev, right.st_ino, right.st_size, right.st_mtime_ns, right.st_ctime_ns,
    )


async def _recover_stale_home_lock(*, home: Path, turn_id: str) -> bool:
    """Recover an old, stable home lock with no observed users, under the home lock.

    See _home_repo_has_live_users for unreadable-process residual risks.
    """
    def observe() -> os.stat_result | None:
        try:
            snapshot = _lock_snapshot(home)
            if time.time() - snapshot.st_mtime < INDEX_LOCK_STALE_SECONDS:
                return None
            if _home_repo_has_live_users(home, snapshot):
                return None
            return snapshot
        except OSError:
            return None

    first = await asyncio.to_thread(observe)
    if first is None:
        return False
    await asyncio.sleep(INDEX_LOCK_OBSERVATION_SECONDS)

    def remove_if_unchanged() -> bool:
        second = observe()
        if second is None or not _same_lock(first, second):
            return False
        try:
            # Recheck identity after the process scan. Do not yield between
            # this check and unlink; a replaced/rewritten lock is not ours.
            if not _same_lock(second, _lock_snapshot(home)):
                return False
            (home / ".git" / "index.lock").unlink()
        except OSError:
            return False
        return True

    if not await asyncio.to_thread(remove_if_unchanged):
        return False
    await log_event(
        "git_stale_lock_recovered", turn_id=turn_id,
        path=str(home / ".git" / "index.lock"),
        age_seconds=round(time.time() - first.st_mtime, 1), size=first.st_size,
    )
    return True


async def _home_commit_git(*args: str, home: Path, turn_id: str) -> GitResult:
    """Preserve normal retries, then allow just one post-recovery attempt."""
    try:
        return await _git(*args, cwd=home)
    except GitError as exc:
        if (
            args[0] not in {"add", "commit"}
            or not _is_index_lock_collision(
                returncode=exc.returncode, stderr=exc.stderr, args=args,
            )
            or not await _recover_stale_home_lock(home=home, turn_id=turn_id)
        ):
            raise
        try:
            return await _git_once(*args, cwd=home, timeout=COMMAND_TIMEOUT_SECONDS)
        except GitError as retry_exc:
            raise GitError(
                retry_exc.returncode, retry_exc.stderr, retry_exc.cmd,
                stdout=retry_exc.stdout, attempts=exc.attempts + 1,
            ) from retry_exc


def _commit_health_state(home: Path) -> tuple[Path, dict[str, Any]]:
    # Git metadata is neither staged nor subject to the home's allowlist.
    path = home / ".git" / "mimir-commit-health.json"
    key = _home_key(home)
    if key in _commit_failure_states:
        return path, _commit_failure_states[key]
    try:
        state = json.loads(path.read_text())
        if not isinstance(state, dict):
            raise ValueError("invalid home commit health state")
    except FileNotFoundError:
        state = {}
    except (OSError, ValueError):
        log.warning("Could not read home git commit health state", exc_info=True)
        state = {}
    _commit_failure_states[key] = state
    return path, state


def _update_commit_health(
    home: Path, *, failed: bool, turn_id: str = "", notified: bool = False,
) -> dict[str, Any]:
    from ._atomic import atomic_write_json

    path, state = _commit_health_state(home)
    previous = state.copy()
    now = time.time()
    if notified:
        state["last_alert"] = now
    elif failed:
        if state.get("last_turn") != turn_id:
            state["count"] = state.get("count", 0) + 1
            state.setdefault("first_failure", now)
            state["last_turn"] = turn_id
    else:
        # Retain the daily limit even across successful turns and restarts.
        state = {"last_alert": state["last_alert"]} if "last_alert" in state else {}
    _commit_failure_states[_home_key(home)] = state
    if state != previous:
        try:
            atomic_write_json(path, state)
        except OSError:
            # Disk-full/permission errors can be the cause of the Git failure.
            # Still alert and deduplicate in memory while persistence is broken.
            log.warning("Could not persist home git commit health state", exc_info=True)
    return state


async def _clear_commit_failures(home: Path) -> None:
    try:
        await asyncio.to_thread(_update_commit_health, home, failed=False)
    except (OSError, ValueError, TypeError):
        log.warning("Could not reset home git commit failure state", exc_info=True)


async def _report_commit_failure(
    *, home: Path, turn_id: str, stage: str, exc: BaseException,
) -> None:
    error = _short_err(exc)
    await log_event(
        "git_commit_failed", stage=stage, turn_id=turn_id, error=error,
        attempts=getattr(exc, "attempts", 1),
    )
    await _record_index_lock_block(
        home=home, turn_id=turn_id, operation="commit", exc=exc,
    )
    try:
        state = await asyncio.to_thread(
            _update_commit_health, home, failed=True, turn_id=turn_id,
        )
        now = time.time()
        if (
            state["count"] < COMMIT_FAILURE_ALERT_COUNT
            and now - state["first_failure"] < COMMIT_FAILURE_ALERT_SECONDS
        ):
            return
        if now - state.get("last_alert", float("-inf")) < COMMIT_FAILURE_REALERT_SECONDS:
            return
        from .tools.operator_alert import send_operator_notice

        recovery = (
            "Automatic recovery only removes old, unchanged index locks with no "
            "observed home/lock users; foreign-uid permission denials and same-uid "
            "EACCES with a readable non-git comm may be excluded for our own locks "
            "(residual unreadable-writer risk). Inspect live writers "
            "and permissions before manually clearing a lock; otherwise fix the "
            "reported git/hook/identity/disk error. The next turn retries the commit."
        )
        delivered = await asyncio.wait_for(
            send_operator_notice(
                f"Home git versioning is failing in {home} "
                f"({state['count']} consecutive failed turns, stage={stage}). "
                f"Cause: {error}\nRecovery: {recovery}"
            ),
            timeout=COMMAND_TIMEOUT_SECONDS,
        )
        if not delivered:
            raise RuntimeError("operator alert destination unavailable")
        await asyncio.to_thread(_update_commit_health, home, failed=True, notified=True)
        await log_event("git_commit_failure_alert", turn_id=turn_id, error=error)
    except Exception as alert_exc:
        # A missing destination/failed send must not masquerade as delivery.
        # Leave it eligible for another attempt on the next failed turn.
        log.warning("Home git failure alert unavailable: %s", _short_err(alert_exc))
        await log_event(
            "git_commit_failure_alert_failed", turn_id=turn_id, error=_short_err(alert_exc),
        )


async def _record_index_lock_block(
    *, home: Path, turn_id: str, operation: str, exc: BaseException,
) -> None:
    """Track an exhausted home-repo index-lock collision and surface staleness."""
    if not isinstance(exc, GitError) or not _is_index_lock_collision(
        returncode=exc.returncode,
        stderr=exc.stderr,
        args=exc.cmd,
    ):
        return

    key = _home_key(home)
    episode = _index_lock_episodes.setdefault(key, _IndexLockEpisode())
    if operation == "commit":
        episode.blocked_commits += 1
    else:
        episode.blocked_pulls += 1

    lock_path = home / ".git" / "index.lock"
    try:
        age_seconds = max(0.0, time.time() - lock_path.stat().st_mtime)
    except OSError:
        return
    if episode.stale_emitted or age_seconds < INDEX_LOCK_STALE_SECONDS:
        return

    episode.stale_emitted = True
    await log_event(
        "git_index_lock_stale",
        turn_id=turn_id,
        path=str(lock_path),
        age_seconds=round(age_seconds, 1),
        failure_count=episode.blocked_commits + episode.blocked_pulls,
        blocked_commits=episode.blocked_commits,
        blocked_pulls=episode.blocked_pulls,
    )


async def _recover_index_lock_episode(*, home: Path, turn_id: str) -> None:
    """End an index-lock episode after a commit proves the index is writable."""
    episode = _index_lock_episodes.pop(_home_key(home), None)
    if episode is None or not episode.stale_emitted:
        return
    await log_event(
        "git_index_lock_recovered",
        turn_id=turn_id,
        path=str(home / ".git" / "index.lock"),
        failure_count=episode.blocked_commits + episode.blocked_pulls,
        blocked_commits=episode.blocked_commits,
        blocked_pulls=episode.blocked_pulls,
    )


def _schedule_push_retry_locked(
    *,
    key: str,
    home: Path,
    turn_id: str,
    attempt: int = 0,
) -> None:
    """Schedule a retry task while the caller holds the per-home lock."""
    existing = _push_retry_tasks.get(key)
    if existing is None or existing.done():
        _push_retry_tasks[key] = asyncio.create_task(
            _retry_push(
                home=home,
                delay=PUSH_RETRY_DELAYS[attempt],
                attempt=attempt,
                turn_id=turn_id,
            )
        )



async def _cleanup_resolved_proposal_branches(*, home: Path, turn_id: str) -> None:
    """Best-effort sweep for resolved protected-file proposal branches (#374)."""
    try:
        from .proposals import cleanup_resolved_proposal_branches

        key = _home_key(home)
        async with _get_lock(home):
            records = await asyncio.to_thread(
                cleanup_resolved_proposal_branches,
                home,
                previous_skip_reasons=_proposal_cleanup_skip_reasons.get(key, {}),
            )
            _proposal_cleanup_skip_reasons[key] = {
                record.branch: record.reason
                for record in records
                if record.action == "skipped"
            }
    except Exception as exc:  # pragma: no cover - defensive; must not block commits
        await log_event(
            "proposal_cleanup_failed",
            turn_id=turn_id,
            error=_short_err(exc),
        )


# ─── public API: commit_turn_changes ──────────────────────────────────


# A literal exclusion makes git add reject an ignored .mimir directory as if
# it were explicitly named for staging. Wildcards cover the entry and its contents.
_NON_CONTROLLER_PATHS = (".", ":(top,exclude)[.]mimir", ":(top,exclude)[.]mimir/*")


async def _embedded_repo_exclusions(
    *pathspecs: str, home: Path, turn_id: str, for_turn: bool,
) -> list[str]:
    # Without --directory, ls-files lists individual files except for embedded
    # repositories, which Git reports with a trailing slash even on unborn HEAD.
    args = ("ls-files", "--others", "--exclude-standard", "-z", "--", *pathspecs)
    returncode, stdout, stderr = await _git_bytes(
        *args, cwd=home, timeout=COMMAND_TIMEOUT_SECONDS,
    )
    if returncode != 0:
        raise GitError(returncode or -1, stderr.decode("utf-8", errors="replace"), args)
    paths = {os.fsdecode(path[:-1]) for path in stdout.split(b"\0") if path.endswith(b"/")}
    key = (_home_key(home), for_turn)
    if not paths:
        _skipped_embedded_repos.pop(key, None)
        return []
    ordered_paths = sorted(paths)
    if paths != _skipped_embedded_repos.get(key):
        await log_event(
            "git_embedded_repo_skipped", turn_id=turn_id, count=len(paths),
            paths=ordered_paths[:10],
        )
        _skipped_embedded_repos[key] = paths
    return [f":(top,exclude,literal){path}" for path in ordered_paths]


async def _stage_home_changes(*, home: Path, turn_id: str, for_turn: bool) -> None:
    """Stage home changes under the caller's per-home lock."""
    # Social outboxes require a reviewed forge merge instead of a turn commit.
    outbox = ("state/social-outbox",) if for_turn else ()
    outbox_exclusions = tuple(f":(top,exclude){path}" for path in outbox)
    broad_paths = (*_NON_CONTROLLER_PATHS, *outbox_exclusions)
    embedded = await _embedded_repo_exclusions(
        *broad_paths, home=home, turn_id=turn_id, for_turn=for_turn,
    )

    async def add(*args: str) -> None:
        if for_turn:
            await _home_commit_git("add", *args, home=home, turn_id=turn_id)
        else:
            await _git("add", *args, cwd=home, timeout=COMMAND_TIMEOUT_SECONDS)

    await add("-A", "--", *broad_paths, *embedded)
    if for_turn:
        await _git("reset", "-q", "HEAD", "--", *outbox, cwd=home)
    # Refresh .mimir entries from the working tree only if they are in the
    # index, which preserves deliberate staging and untracking.
    await add("-u", "--", ".", *outbox_exclusions)


def _porcelain_summary(porcelain: str, max_paths: int = 5) -> str:
    """Build a compact "X file(s): a, b, c…+N" summary for the commit
    message body. Each line of porcelain output is "<XY> <path>"."""
    paths: list[str] = []
    for line in porcelain.splitlines():
        if not line.strip():
            continue
        # Porcelain: 2 status chars + space + path. Tolerate rename
        # entries like "R  old -> new" by taking the post-arrow side.
        path = line[3:].strip() if len(line) >= 3 else line.strip()
        if " -> " in path:
            path = path.split(" -> ", 1)[1]
        paths.append(path)
    if not paths:
        return ""
    head = paths[: max_paths]
    suffix = f"…+{len(paths) - max_paths}" if len(paths) > max_paths else ""
    return f"{len(paths)} file(s): {', '.join(head)}{suffix}"


async def commit_turn_changes(
    *,
    turn_id: str,
    trigger: str,
    home: Path,
    enabled: bool = True,
) -> None:
    """Commit any human-readable state changes from this turn, then
    schedule a debounced push.

    Called from ``Agent._post_message_hook`` (or the post-message phase
    of ``run_turn``) after the message buffer flushes. Behavior gated
    on ``MIMIR_GIT_TRACKING_ENABLED=true`` — when disabled the function
    is a no-op so PR 4a can land inert.

    The common case (no memory writes this turn) is a single
    ``git status --porcelain`` call returning empty and we return
    early — no commit, no push, ~5ms overhead.
    """
    if not enabled:
        return
    if not (home / ".git").exists():
        # PR 4a lands ahead of ``mimir setup`` (PR 4b), so the volume
        # may not be a git repo yet. Silently skip; the hook becomes
        # active once .git is in place. Not a failure.
        return

    if not await _live_home_branch_invariant_ok(home=home, turn_id=turn_id):
        return
    await _ensure_main_upstream_invariant(home=home, turn_id=turn_id)
    await _cleanup_resolved_proposal_branches(home=home, turn_id=turn_id)

    # Stage + commit under the per-home lock: up to ``max_concurrent_turns``
    # turns share this one repo, so an unlocked ``git add -A`` / ``commit`` lets
    # them race the git index — mis-attributing or dropping commits and tripping
    # ``.git/index.lock`` (#482). The push is scheduled OUTSIDE the lock
    # (``_get_lock`` is non-reentrant and ``_schedule_debounced_push`` takes it).
    async with _get_lock(home):
        committed = await _stage_and_commit(
            turn_id=turn_id, trigger=trigger, home=home,
        )
    if not committed:
        return

    # 4. Schedule a debounced push. Subsequent calls within the
    #    debounce window cancel the pending task and reschedule, so
    #    a burst of N commits in <60s becomes 1 push.
    await _schedule_debounced_push(turn_id=turn_id, home=home)


async def _stage_and_commit(*, turn_id: str, trigger: str, home: Path) -> bool:
    """Stage and commit this turn's changes; return True when a commit
    landed (caller schedules the push), False on no-op/failure.

    MUST run under ``_get_lock(home)`` — concurrent turns sharing the home repo
    otherwise race the git index (#482)."""
    # 1. Fast check — anything to commit? Most turns hit this branch.
    try:
        result = await _git(
            "--no-optional-locks", "status", "--porcelain", "--",
            *_NON_CONTROLLER_PATHS, cwd=home,
        )
    except (GitError, asyncio.TimeoutError, OSError) as exc:
        await _report_commit_failure(
            home=home, stage="status", turn_id=turn_id, exc=exc,
        )
        return False
    if not result.stdout.strip():
        _skipped_embedded_repos.pop((_home_key(home), True), None)
        await _clear_commit_failures(home)
        return False  # no-op fast path; do NOT schedule a push.

    porcelain = result.stdout

    # 2. Stage eligible new paths and tracked changes.
    try:
        await _stage_home_changes(home=home, turn_id=turn_id, for_turn=True)
    except (GitError, asyncio.TimeoutError, OSError) as exc:
        await _report_commit_failure(
            home=home, stage="add", turn_id=turn_id, exc=exc,
        )
        return False

    # chainlink #353: before committing, surface any prose note under a tracked
    # root that git is silently ignoring — ``git add -A`` drops it with no
    # signal (the failure muninn hit with state/voice-drafts.md). Runs before
    # the commit so it fires even when everything staged got ignored (the case
    # where a dropped note IS the only change).
    await _surface_ignored_notes(home=home, turn_id=turn_id)

    # 3. Commit. Auto message references turn_id + trigger.
    summary = _porcelain_summary(porcelain)
    msg = f"turn {turn_id} ({trigger})"
    if summary:
        msg = f"{msg}\n\n{summary}"
    try:
        # Untracked paths were already considered during staging. Don't scan
        # them again for the commit status, including when only skipped repos remain.
        await _home_commit_git(
            "commit", "-m", msg, "--untracked-files=no", home=home, turn_id=turn_id,
        )
    except GitError as exc:
        # "nothing to commit" / "no changes added" / "working tree clean" is a
        # soft no-op (everything staged got gitignored, or only embedded-repo
        # gitlinks changed). git prints it to STDOUT, so check both streams —
        # stderr alone is empty for this case (chainlink #299 follow-up).
        combined = f"{exc.stdout or ''}\n{exc.stderr or ''}"
        if any(
            phrase in combined
            for phrase in (
                "nothing to commit",
                "no changes added to commit",
                "working tree clean",
            )
        ):
            await _clear_commit_failures(home)
            return False
        await _report_commit_failure(
            home=home, stage="commit", turn_id=turn_id, exc=exc,
        )
        return False
    except (asyncio.TimeoutError, OSError) as exc:
        await _report_commit_failure(
            home=home, stage="commit", turn_id=turn_id, exc=exc,
        )
        return False
    await _recover_index_lock_episode(home=home, turn_id=turn_id)
    await _clear_commit_failures(home)
    return True


# chainlink #353: prose-note extensions whose presence under a TRACKED root
# (memory/, state/) while git-ignored signals a silently-dropped write —
# ``git add -A`` skips it, the commit "succeeds", but the note never persists.
# Surfaced as an algedonic event so the agent allowlists or relocates it instead
# of losing it. Scoped to prose extensions to avoid flagging the
# legitimately-ignored binary/log artifacts (*.db, *.jsonl, *.log) and secret
# files (*.key/.env) that SHOULD stay ignored.
#
# chainlink #356 reverted (2026-06-06): attachments/ is intentionally NOT a
# tracked root. The home .gitignore is an allowlist (memory/prompts/skills/
# scripts/state); attachments/ is excluded by design — inbound downloads +
# transient artifacts (~18 MB of binaries/json/pdf), not durable state. A prose
# note there is *expected* to be ignored, so scanning it produced false-positive
# "dropped write" signals. If a note under attachments/ needs to persist, the
# right move is to relocate it to memory/state — not to warn on every transient
# note. So only the tracked roots are scanned. (prompts/ stays out too: it's ro
# + force-tracked via ``!prompts/**``, so the scan can never fire there.)
_IGNORED_NOTE_EXTS = (".md", ".markdown", ".txt", ".rst")
_IGNORED_NOTE_ROOTS = ("memory", "state")
# Explicit escape hatch for intentionally ignored bulk/vendor trees under a
# tracked root. ``git ls-files --others --ignored`` only tells us the file is
# ignored, not whether that is a lost note or a deliberately local runtime
# artifact. A marker in the ignored subtree makes the intent local and auditable
# without hard-coding deployment-specific paths.
_IGNORED_NOTE_OK_MARKER = ".mimir-ignore-notes-ok"


def _has_ignored_note_ok_marker(home: Path, rel_path: str) -> bool:
    path = Path(rel_path)
    try:
        if (home / f"{rel_path}{_IGNORED_NOTE_OK_MARKER}").exists():
            return True
    except OSError:
        pass
    # Check the file's parent and each ancestor down to the home-relative root.
    for ancestor in path.parents:
        if ancestor == Path("."):
            break
        try:
            marker = home / ancestor / _IGNORED_NOTE_OK_MARKER
        except OSError:
            continue
        if marker.exists():
            return True
    return False


async def _surface_ignored_notes(*, home: Path, turn_id: str) -> None:
    """Emit ``git_ignored_note_skipped`` if a prose note under a tracked root is
    git-ignored (untracked + ignored = silently dropped). Best-effort: any
    failure here must never break the commit path."""
    try:
        res = await _git(
            "ls-files", "--others", "--ignored", "--exclude-standard",
            "--", *_IGNORED_NOTE_ROOTS, cwd=home,
        )
    except (GitError, asyncio.TimeoutError, OSError):
        return
    paths = [
        p for p in (res.stdout or "").splitlines()
        if (
            p.strip()
            and p.lower().endswith(_IGNORED_NOTE_EXTS)
            and not _has_ignored_note_ok_marker(home, p.strip())
        )
    ]
    if not paths:
        return
    await log_event(
        "git_ignored_note_skipped",
        turn_id=turn_id,
        count=len(paths),
        paths=paths[:10],
    )


# ─── debounced push coordination ─────────────────────────────────────


async def _schedule_debounced_push(*, turn_id: str, home: Path) -> None:
    """Cancel any pending debounced push for this home and schedule a
    fresh one.

    Holds the per-home lock briefly so two concurrent turns on the
    SAME home can't both create push tasks. CR2 fix: state is keyed
    by home so two concurrent turns on DIFFERENT homes (multi-home
    dev / parallel tests) no longer collide.
    """
    key = _home_key(home)
    while True:
        async with _get_lock(home):
            # Retain registry ownership until cleanup finishes, but never join
            # under the home lock: a worker's recovery may need that same lock.
            existing_retry = _push_retry_tasks.get(key)
            existing = _pending_push_tasks.get(key)
            for task in (existing_retry, existing):
                if task is not None and not task.done():
                    task.cancel()
        await _finish_cleanup(asyncio.gather(
            *(task for task in (existing_retry, existing) if task is not None),
            return_exceptions=True,
        ))
        async with _get_lock(home):
            # Another scheduler may have replaced either task while we joined.
            if any(
                current is not None and current is not previous
                for current, previous in (
                    (_push_retry_tasks.get(key), existing_retry),
                    (_pending_push_tasks.get(key), existing),
                )
            ):
                continue
            _push_retry_tasks.pop(key, None)
            _pending_push_tasks[key] = asyncio.create_task(
                _debounced_push(turn_id=turn_id, home=home)
            )
            return


async def _debounced_push(*, turn_id: str, home: Path) -> None:
    """Sleep ``DEBOUNCE_SECONDS`` then push. If cancelled (a later
    commit superseded us), propagate cancellation — that turn's task owns the
    push instead. On push failure log ``git_push_failed`` and let the
    next successful debounce catch up.

    PR 4b: skip the push silently when no ``origin`` remote is
    configured. The bootstrap path can leave the repo with no remote
    (operator hasn't set ``MIMIR_STATE_REPO`` + ``GITHUB_TOKEN``); we
    still commit-per-turn (audit trail value), but don't churn
    ``git_push_failed`` events on every turn for a missing remote
    that's a configuration choice, not a failure.
    """
    await asyncio.sleep(DEBOUNCE_SECONDS)
    if not await _has_origin_remote(home):
        return
    key = _home_key(home)
    branch = await _current_branch(home)
    # The remote sync does pull --rebase + a reset/add/commit reconcile — index
    # and HEAD mutations that must not interleave with a live-turn commit (#482).
    # Serialize under the per-home lock; this is the debounced background path
    # (off the interactive hot path), so briefly holding it across the rebase is
    # acceptable. The network push below stays unlocked (it doesn't touch the index).
    async with _get_lock(home):
        synced = await _sync_remote_before_push(home=home, turn_id=turn_id, branch=branch)
    if not synced:
        async with _get_lock(home):
            _schedule_push_retry_locked(key=key, home=home, turn_id=turn_id)
        return
    try:
        if branch:
            await _git(
                "push", "origin", f"HEAD:{branch}",
                cwd=home, timeout=PUSH_TIMEOUT_SECONDS,
            )
        else:
            await _git("push", cwd=home, timeout=PUSH_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        await log_event(
            "git_push_failed",
            reason="timeout",
            timeout_s=PUSH_TIMEOUT_SECONDS,
            turn_id=turn_id,
        )
        async with _get_lock(home):
            _schedule_push_retry_locked(key=key, home=home, turn_id=turn_id)
        return
    except GitError as exc:
        await log_event(
            "git_push_failed",
            reason=_short_err(exc),
            returncode=exc.returncode,
            turn_id=turn_id,
        )
        async with _get_lock(home):
            _schedule_push_retry_locked(key=key, home=home, turn_id=turn_id)
        return
    except OSError as exc:
        await log_event(
            "git_push_failed",
            reason=_short_err(exc),
            turn_id=turn_id,
        )
        async with _get_lock(home):
            _schedule_push_retry_locked(key=key, home=home, turn_id=turn_id)
        return
    # Success — cancel any pending retry (e.g. from a prior failure in
    # this session) before emitting the ok event.
    async with _get_lock(home):
        existing_retry = _push_retry_tasks.pop(key, None)
        if existing_retry is not None and not existing_retry.done():
            existing_retry.cancel()
    if existing_retry is not None:
        await _finish_cleanup(asyncio.gather(existing_retry, return_exceptions=True))
    # chainlink #65 (sub B): paired-positive emit. The push succeeded;
    # surface it so the algedonic block can show "old git_push_failed
    # + recent git_push_ok = transient, recovered" against the sticky
    # 24h failure line. First-occurrence-only at the feedback layer
    # keeps the latest success the live state.
    await log_event(
        "git_push_ok",
        turn_id=turn_id,
    )


# ─── helpers ─────────────────────────────────────────────────────────


async def _current_branch(home: Path) -> str | None:
    """Return the checked-out branch name, or None for detached/unknown HEAD."""
    try:
        result = await _git(
            "rev-parse", "--abbrev-ref", "HEAD",
            cwd=home, timeout=COMMAND_TIMEOUT_SECONDS,
        )
    except (GitError, asyncio.TimeoutError, OSError):
        return None
    branch = result.stdout.strip()
    return branch if branch and branch != "HEAD" else None


async def _live_home_branch_invariant_ok(*, home: Path, turn_id: str) -> bool:
    """Per-turn guard: never commit live home state to a feature branch.

    The state repository's live working tree is expected to be ``main``.
    Proposal/revision work happens in separate worktrees under scratch/. If
    ``/mimir-home`` is accidentally left on a feature branch, committing turn
    artifacts there silently wedges sync and can leave core memory stale in the
    prompt. Refuse to commit and emit an algedonic event instead.
    """
    branch = await _current_branch(home)
    if branch == "main":
        return True
    if branch is None:
        # If git itself failed or returned an unexpected empty branch, don't
        # let the invariant guard mask the underlying status/commit/push error.
        return True
    await log_event(
        "git_home_invariant_violation",
        turn_id=turn_id,
        path=str(home),
        invariant="live_branch",
        observed=branch,
        expected="main",
        action="commit_refused",
    )
    return False


async def _ensure_main_upstream_invariant(*, home: Path, turn_id: str) -> None:
    """Best-effort per-turn repair for stale ``main`` upstream tracking."""
    if not await _has_origin_remote(home):
        return
    try:
        upstream = (
            await _git(
                "rev-parse", "--abbrev-ref", "--symbolic-full-name",
                "main@{upstream}", cwd=home, timeout=COMMAND_TIMEOUT_SECONDS,
            )
        ).stdout.strip()
    except (GitError, asyncio.TimeoutError, OSError):
        upstream = ""
    if upstream == "origin/main":
        return
    if upstream:
        await log_event(
            "git_home_invariant_violation",
            turn_id=turn_id,
            path=str(home),
            invariant="main_upstream",
            observed=upstream,
            expected="origin/main",
            action="repairing",
        )
    try:
        await _git(
            "branch", "--set-upstream-to", "origin/main", "main",
            cwd=home, timeout=COMMAND_TIMEOUT_SECONDS,
        )
    except (GitError, asyncio.TimeoutError, OSError):
        if not upstream:
            await log_event(
                "git_home_invariant_violation",
                turn_id=turn_id,
                path=str(home),
                invariant="main_upstream",
                observed="unset",
                expected="origin/main",
                action="repair_failed",
            )


async def _sync_remote_before_push(
    *, home: Path, turn_id: str, branch: str | None,
) -> bool:
    """Fetch/rebase the current branch before pushing.

    The normal state-repo path is ``main`` tracking ``origin/main``. Proposal
    work and squash merges can leave two sharp edges (chainlink #368): the
    branch upstream can point at a stale proposal ref, and a squash-merged
    proposal can make ``pull --rebase`` conflict even when the remote-edited
    paths already match local content. This helper makes the push path explicit
    about the remote branch, restores tracking best-effort, and reconciles the
    redundant-squash case by resetting onto origin while preserving any
    local-only diff as a fresh commit.
    """
    if branch is None:
        # Detached or otherwise unusual; keep the pre-#368 behavior and let the
        # eventual push surface any problem.
        return True
    if branch != "main":
        await log_event(
            "git_home_invariant_violation",
            turn_id=turn_id,
            path=str(home),
            invariant="live_branch",
            observed=branch,
            expected="main",
            action="push_refused",
        )
        return False

    remote_ref = f"origin/{branch}"
    try:
        await _git("fetch", "origin", branch, cwd=home, timeout=PUSH_TIMEOUT_SECONDS)
    except (GitError, asyncio.TimeoutError, OSError):
        return True  # transient/auth failures are handled by the push retry path.

    # Best-effort self-heal for a stale upstream (e.g. main tracking a proposal
    # branch after a proposal worktree cycle). Subsequent ``git push`` calls from
    # humans/scripts then work too, but the agent push below is explicit anyway.
    try:
        await _git(
            "branch", "--set-upstream-to", remote_ref, branch,
            cwd=home, timeout=COMMAND_TIMEOUT_SECONDS,
        )
    except (GitError, asyncio.TimeoutError, OSError):
        pass

    try:
        await _git(
            "pull", "--rebase", "origin", branch,
            cwd=home, timeout=PUSH_TIMEOUT_SECONDS,
        )
        return True
    except (GitError, asyncio.TimeoutError, OSError, asyncio.CancelledError) as exc:
        await _record_index_lock_block(
            home=home, turn_id=turn_id, operation="pull", exc=exc,
        )
        # Distinguish a rebase CONFLICT from a transient/remote failure: if
        # ``rebase --abort`` succeeds there WAS a rebase in progress.
        aborted = False
        try:
            await _finish_cleanup(
                _git("rebase", "--abort", cwd=home, timeout=COMMAND_TIMEOUT_SECONDS)
            )
            aborted = True
        except (GitError, asyncio.TimeoutError, OSError):
            pass
        if isinstance(exc, asyncio.CancelledError):
            raise
        if not aborted:
            return True  # unreachable remote/auth/etc.; let push retry handle it.

        if await _reconcile_redundant_remote_changes(
            home=home, remote_ref=remote_ref, turn_id=turn_id, branch=branch,
        ):
            return True

        await log_event("git_pull_blocked", reason=_short_err(exc), turn_id=turn_id)
        return False


async def _reconcile_redundant_remote_changes(
    *, home: Path, remote_ref: str, turn_id: str, branch: str,
) -> bool:
    """Self-heal a squash-merge rebase conflict when remote changes are already local.

    If every path changed by ``remote_ref`` since the merge-base has the same
    blob at local HEAD, then the remote merge is content-redundant with local
    history. Reset to the remote commit and recommit any remaining local-only
    diff as one reconciliation commit. If a remote-touched path differs locally
    (e.g. the local version is a substantive revision the operator has not
    merged), refuse to guess.
    """
    try:
        merge_base = (
            await _git(
                "merge-base", "HEAD", remote_ref,
                cwd=home, timeout=COMMAND_TIMEOUT_SECONDS,
            )
        ).stdout.strip()
        changed = await _git(
            "diff", "--name-only", merge_base, remote_ref,
            cwd=home, timeout=COMMAND_TIMEOUT_SECONDS,
        )
        local_changed = await _git(
            "diff", "--name-only", merge_base, "HEAD",
            cwd=home, timeout=COMMAND_TIMEOUT_SECONDS,
        )
    except (GitError, asyncio.TimeoutError, OSError):
        return False

    paths = [p for p in changed.stdout.splitlines() if p.strip()]
    local_paths = {p for p in local_changed.stdout.splitlines() if p.strip()}
    mode = "remote_changes_already_local"
    for path in paths:
        if await _blob_equal(home=home, left="HEAD", right=remote_ref, path=path):
            continue
        if not _is_proposal_surface_path(path) or path not in local_paths:
            return False
        # Protected-surface proposal merges can be superseded by the live local
        # version (e.g. operator asked for a tightening after the PR branch was
        # already opened). In that narrow surface, preserve local HEAD over the
        # squash-merged remote and recommit the delta after resetting to origin.
        mode = "remote_changes_superseded_locally"

    try:
        await _git(
            "reset", "--soft", remote_ref,
            cwd=home, timeout=COMMAND_TIMEOUT_SECONDS,
        )
        if await _has_diff(home, "--cached") or await _has_diff(home):
            await _stage_home_changes(home=home, turn_id=turn_id, for_turn=False)
            await _git(
                "commit", "-m",
                (
                    f"Reconcile local state after {remote_ref} merge\n\n"
                    f"turn {turn_id}; branch {branch}"
                ),
                cwd=home, timeout=COMMAND_TIMEOUT_SECONDS,
            )
    except (GitError, asyncio.TimeoutError, OSError):
        return False

    await log_event(
        "git_pull_reconciled",
        mode=mode,
        remote_ref=remote_ref,
        turn_id=turn_id,
    )
    return True


def _is_proposal_surface_path(path: str) -> bool:
    return (
        path == "prompts"
        or path.startswith("prompts/")
        or path.startswith("memory/core/")
    )


async def _blob_equal(*, home: Path, left: str, right: str, path: str) -> bool:
    async def show(ref: str) -> bytes | None:
        returncode, stdout_b, _ = await _git_bytes(
            "show", f"{ref}:{path}", cwd=home, timeout=COMMAND_TIMEOUT_SECONDS,
        )
        if returncode != 0:
            return None
        return stdout_b

    try:
        return await show(left) == await show(right)
    except (asyncio.TimeoutError, OSError):
        return False


async def _has_diff(home: Path, *args: str) -> bool:
    try:
        await _git("diff", "--quiet", *args, cwd=home, timeout=COMMAND_TIMEOUT_SECONDS)
        return False
    except GitError as exc:
        if exc.returncode == 1:
            return True
        raise


async def _has_origin_remote(home: Path) -> bool:
    """Return True iff ``git remote get-url origin`` succeeds.

    Used by ``_debounced_push`` to skip pushes when the operator hasn't
    configured a remote — keeps the offline / init-only path quiet
    (no ``git_push_failed`` per turn for an absent-by-design remote).
    """
    try:
        await _git("remote", "get-url", "origin", cwd=home)
        return True
    except (GitError, asyncio.TimeoutError, OSError):
        return False


async def _retry_push(*, home: Path, delay: float, attempt: int, turn_id: str) -> None:
    """Retry push after backoff. Self-chains: on failure, schedules the next retry
    (or emits git_push_stale when retries exhausted). Cancellable: debounce push
    or reset_module_state cancel this task to stop the chain."""
    await asyncio.sleep(delay)

    if not await _has_origin_remote(home):
        return

    key = _home_key(home)
    branch = await _current_branch(home)
    # Try the pull/reconcile + push.
    error_reason = None
    error_returncode = None
    # Same index/HEAD race as the debounced path (#482): _sync_remote_before_push
    # runs pull --rebase + a reset/add/commit reconcile that must not interleave
    # with a live-turn commit's staging. The retry fires off a background timer, so
    # it can wake mid-turn — serialize it under the per-home lock too. The network
    # push below stays unlocked (it doesn't touch the index).
    async with _get_lock(home):
        synced = await _sync_remote_before_push(home=home, turn_id=turn_id, branch=branch)
    if not synced:
        error_reason = "pull_blocked"
    else:
        try:
            if branch:
                await _git(
                    "push", "origin", f"HEAD:{branch}",
                    cwd=home, timeout=PUSH_TIMEOUT_SECONDS,
                )
            else:
                await _git("push", cwd=home, timeout=PUSH_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            error_reason = "timeout"
        except GitError as exc:
            error_reason = _short_err(exc)
            error_returncode = exc.returncode
        except OSError as exc:
            error_reason = _short_err(exc)

    if error_reason is None:
        # Success.
        async with _get_lock(home):
            current = _push_retry_tasks.get(key)
            if current is asyncio.current_task():
                _push_retry_tasks.pop(key, None)
        extra: dict[str, Any] = {"via": "retry", "attempt": attempt + 1}
        await log_event("git_push_ok", turn_id=turn_id, **extra)
        return

    # Failure — log it.
    fail_extra: dict[str, Any] = {
        "reason": error_reason,
        "attempt": attempt + 1,
        "turn_id": turn_id,
    }
    if error_returncode is not None:
        fail_extra["returncode"] = error_returncode
    await log_event("git_push_failed", **fail_extra)

    # Chain to next retry or escalate.
    next_attempt = attempt + 1
    if next_attempt >= len(PUSH_RETRY_DELAYS):
        # Retries exhausted — emit algedonic escalation.
        unpushed = await _count_unpushed_commits(home)
        await log_event(
            "git_push_stale",
            unpushed_commits=unpushed,
            attempts=next_attempt,
            turn_id=turn_id,
        )
        async with _get_lock(home):
            current = _push_retry_tasks.get(key)
            if current is asyncio.current_task():
                _push_retry_tasks.pop(key, None)
        return

    # Schedule next retry. This overwrites our own ref in the dict (we're done
    # after this return; the new task is the live retry).
    async with _get_lock(home):
        current = _push_retry_tasks.get(key)
        if current is asyncio.current_task():
            _push_retry_tasks[key] = asyncio.create_task(
                _retry_push(
                    home=home,
                    delay=PUSH_RETRY_DELAYS[next_attempt],
                    attempt=next_attempt,
                    turn_id=turn_id,
                )
            )


async def _count_unpushed_commits(home: Path) -> int:
    """Count commits on HEAD not yet pushed to the upstream.

    First tries the tracking-branch refspec ``@{upstream}..HEAD``. If no
    upstream is configured (fresh branch, never pushed), falls back to
    ``origin/HEAD..HEAD``. If that also fails (remote HEAD not set), falls
    back to counting all local commits on HEAD — a safe over-count that is
    better than returning 0 when we know a push is failing. Returns 0 on
    any other error.
    """
    for refspec in ("@{upstream}..HEAD", "origin/HEAD..HEAD"):
        try:
            result = await _git(
                "rev-list", "--count", refspec,
                cwd=home, timeout=COMMAND_TIMEOUT_SECONDS,
            )
            return int(result.stdout.strip())
        except (GitError, asyncio.TimeoutError, OSError, ValueError):
            continue
    # Final fallback: count all commits on HEAD. Over-counts if some have
    # been pushed (e.g. by a previous session) but is directionally correct.
    try:
        result = await _git(
            "rev-list", "--count", "HEAD",
            cwd=home, timeout=COMMAND_TIMEOUT_SECONDS,
        )
        return int(result.stdout.strip())
    except (GitError, asyncio.TimeoutError, OSError, ValueError):
        return 0


def _short_err(exc: BaseException) -> str:
    """Single-line, safely-truncated, redacted error description for
    events.jsonl. Long stderr (e.g. multi-line git error blocks) gets
    squashed to a single line so the algedonic block stays readable.

    chainlink #259: routes through git_bootstrap._redact so a credential
    that slipped into a git error message (a token in a remote URL, a
    credential path) is stripped before it lands in events.jsonl — which
    git_tracking then auto-commits. Matches git_bootstrap, which already
    redacts every comparable stderr. Redact BEFORE truncating so a token
    straddling the 500-char boundary can't survive."""
    from .git_bootstrap import _redact
    text = str(exc) or exc.__class__.__name__
    return _redact(" ".join(text.split()))[:500]


__all__: tuple[str, ...] = (
    "GitError",
    "GitResult",
    "commit_turn_changes",
    "reset_module_state",
    "DEBOUNCE_SECONDS",
    "PUSH_TIMEOUT_SECONDS",
    "PUSH_RETRY_DELAYS",
)
