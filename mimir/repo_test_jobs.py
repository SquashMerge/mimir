"""Durable, turn-independent repository test jobs.

Only metadata and already bounded/scrubbed results are persisted. Authority stays
in memory: recovery never resurrects a grant from disk.
"""
from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import re
import stat
import time
from typing import Any, Awaitable, Callable
import uuid

from .event_logger import log_durable_event_sync
from .models import AgentEvent, AuthContext, InformationFlowLabels

_TERMINAL = frozenset({"completed", "failed", "cancelled", "interrupted"})
_RETENTION_SECONDS = 7 * 24 * 60 * 60
_MAX_DELIVERED_RECORDS = 1000
LIVE_OUTPUT_ROOT = Path("state/repo-test-logs")
_LIVE_OUTPUT_TTL_SECONDS = 24 * 60 * 60
_LIVE_OUTPUT_NAME = re.compile(
    r"repo-test-(?:(?P<owner>[0-9a-f]{32})-)?"
    r"(?P<worker>[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})"
    r"\.(?:stdout|stderr)\.log"
)
_REQUIRED_FIELDS = {
    "job_id", "key", "status", "repository", "pull_request", "head_sha", "suite",
    "selectors", "channel_id", "starting_turn_id", "workers", "snapshot", "delivered",
}



# Only controller-published files are readable; names alone are not authority.
# This process-local receipt deliberately fails closed across service restarts.
_output_receipts: dict[Path, tuple[str, str, tuple[int, ...]]] = {}


def _output_identity(path: Path) -> tuple[int, ...]:
    metadata = path.lstat()
    if not stat.S_ISREG(metadata.st_mode) or path.resolve(strict=True) != path:
        raise ValueError("repo-test log is not a direct regular file")
    return (metadata.st_dev, metadata.st_ino, metadata.st_size,
             metadata.st_mtime_ns, metadata.st_ctime_ns)


def _log_receipt_path(
    path: Path, auth: Any, relative_root: Path, receipts: Mapping[Path, object], *, home: Path | None,
) -> Path:
    """Find an existing receipt key through a direct case alias of its file."""
    from .read_policy import _relative_to_same_target, is_github_service

    if path in receipts or not is_github_service(auth):
        return path
    folders = path.parent.parts[-len(relative_root.parts):]
    if tuple(folder.casefold() for folder in folders) != relative_root.parts:
        return path
    try:
        if home is None:
            home_raw = os.environ.get("MIMIR_HOME", "").strip()
            if not home_raw:
                return path
            home = Path(home_raw).resolve()
        canonical = home / relative_root / path.name.casefold()
        if canonical not in receipts or _relative_to_same_target(
            path.parent, canonical.parent, lexical_route=True,
        ) != Path("."):
            return path
        requested = path.lstat()
        if stat.S_ISREG(requested.st_mode) and os.path.samestat(requested, canonical.lstat()):
            return canonical
    except (OSError, RuntimeError):
        pass
    return path


def register_repo_test_output(path: Path, scope_id: str, lease_path: Path) -> None:
    """Record an atomic, scrubbed publication, never a worker-supplied filename."""
    _output_receipts[path] = (scope_id, str(lease_path), _output_identity(path))


def repo_test_output_lease(path: Path, auth: Any, *, home: Path | None = None) -> Any:
    """Resolve one unchanged publication to this turn's live scoped PR lease."""
    from .access_control import (
        _target_within_active_pr_checkout_lease, _valid_scoped_pr_grant,
        pr_checkout_lease_attestation,
    )
    from .plugins.core import selected_policy_registry

    path = _log_receipt_path(path, auth, LIVE_OUTPUT_ROOT, _output_receipts, home=home)
    receipt = _output_receipts.get(path)
    if receipt is None:
        return None
    try:
        if _output_identity(path) != receipt[2]:
            return None
    except (OSError, ValueError, RuntimeError):
        return None
    registry = getattr(auth, "repo_pr_scope_registry", None)
    states = list(registry.review_states) if registry is not None else [
        getattr(auth, "repo_review_state", None)
    ]
    discovered = getattr(auth, "server_discovered_pr_states", None)
    if discovered is not None:
        states = [*discovered.review_states, *states]
    policy = selected_policy_registry()
    for state in states:
        scope = getattr(state, "action_scope", None)
        lease = getattr(state, "checkout_lease", None)
        if (scope is None or lease is None or scope.scope_id != receipt[0]
                or str(lease.path) != receipt[1]):
            continue
        protocol = policy.scoped_actions.get(scope.owner)
        if (protocol is not None
                and _target_within_active_pr_checkout_lease(str(lease.path), state)
                and _valid_scoped_pr_grant(auth, scope.owner, protocol.action_type("repo.inspect"), protocol,
                                          scope, state, tool_name="read_file")
                and pr_checkout_lease_attestation(auth, scope, lease).ok):
            return lease
    return None


def _remove_live_outputs(home: Path, select: Callable[[re.Match[str], os.stat_result], bool]) -> None:
    """Unlink only repo-test artifacts, without traversing transcript symlinks."""
    directory_fd = os.open(home.resolve(), os.O_RDONLY | os.O_DIRECTORY)
    try:
        for component in LIVE_OUTPUT_ROOT.parts:
            child_fd = os.open(
                component, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory_fd,
            )
            os.close(directory_fd)
            directory_fd = child_fd
        for name in os.listdir(directory_fd):
            match = _LIVE_OUTPUT_NAME.fullmatch(name)
            if match is not None:
                try:
                    metadata = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
                    if select(match, metadata):
                        os.unlink(name, dir_fd=directory_fd)
                        _output_receipts.pop(home.resolve() / LIVE_OUTPUT_ROOT / name, None)
                except OSError:
                    pass
    finally:
        os.close(directory_fd)


def remove_repo_test_outputs(
    home: Path, *, owner: str | None = None, workers: tuple[str, ...] = (),
) -> None:
    """Reclaim an exact lease's or job's logs, never paths supplied by a result."""
    try:
        _remove_live_outputs(home, lambda match, _metadata: (
            (owner is not None and match["owner"] == owner) or match["worker"] in workers
        ))
    except OSError:
        # Cleanup must not change a completed test verdict.
        pass


def sweep_repo_test_outputs(home: Path) -> None:
    """Expire logs after 24h, including orphaned/interrupted runs."""
    cutoff = time.time() - _LIVE_OUTPUT_TTL_SECONDS
    try:
        _remove_live_outputs(home, lambda _match, metadata: metadata.st_mtime < cutoff)
    except OSError:
        pass


@dataclass
class RepoTestJob:
    record: dict[str, Any]
    auth: AuthContext | None = None
    labels: InformationFlowLabels = field(default_factory=InformationFlowLabels)
    task: asyncio.Task | None = None
    grant_binding: Any = None
    cleanup: Callable[[], Awaitable[None]] | None = None
    publication: asyncio.Future[bool] | None = None
    receipt_lock: asyncio.Lock = field(default_factory=asyncio.Lock, repr=False)
    stop_requested: bool = False
    # Review delivery state only; neither field can reserve a checkout.
    completion_pending: bool = False
    deferred_reviews: bool = False

    @property
    def job_id(self) -> str:
        return self.record["job_id"]


@dataclass(frozen=True)
class RepoTestCompletion:
    """Host-owned result metadata; never reconstructed from persisted authority."""

    binding: Any
    repository: str
    pull_request: int
    head: str
    status: str
    evidence: bool


class RepoTestJobRegistry:
    def __init__(
        self, directory: Path, on_complete: Callable[[AgentEvent], Awaitable[Any]],
        *, wake_deferred_reviews: Callable[[], None] | None = None,
    ) -> None:
        self.directory = directory
        directory.mkdir(parents=True, mode=0o700, exist_ok=True)
        directory.chmod(0o700)
        self.on_complete = on_complete
        self._wake_deferred_reviews = wake_deferred_reviews
        self.jobs: dict[str, RepoTestJob] = {}
        for path in directory.glob("rt_*.json"):
            try:
                record = json.loads(path.read_text())
                self._validate_record(record, path)
            except (OSError, UnicodeError, ValueError, TypeError) as exc:
                self._quarantine(path, type(exc).__name__)
                continue
            self.jobs[record["job_id"]] = RepoTestJob(record)
        self.prune()

    @staticmethod
    def _validate_record(record: Any, path: Path) -> None:
        if not isinstance(record, dict) or not _REQUIRED_FIELDS <= record.keys():
            raise ValueError("incomplete repository test record")
        if (
            record["job_id"] != path.stem
            or record["status"] not in _TERMINAL | {"queued"}
            or not isinstance(record["delivered"], bool)
            or not isinstance(record.get("publication_pending", False), bool)
            or not isinstance(record["key"], list)
            or not isinstance(record["workers"], list)
            or not all(isinstance(worker, str) for worker in record["workers"])
            or not isinstance(record["selectors"], list)
            or not all(isinstance(record[name], str) for name in (
                "repository", "head_sha", "suite", "channel_id",
            ))
            or not isinstance(record["pull_request"], int)
            or (record["starting_turn_id"] is not None
                and not isinstance(record["starting_turn_id"], str))
            or (record["snapshot"] is not None and not isinstance(record["snapshot"], dict))
            or (record["status"] in _TERMINAL and not isinstance(record.get("result"), dict))
        ):
            raise ValueError("invalid repository test record")

    def _quarantine(self, path: Path, error_type: str) -> None:
        quarantine = self.directory / "quarantine"
        destination = quarantine / (uuid.uuid4().hex + ".json")
        try:
            quarantine.mkdir(mode=0o700, exist_ok=True)
            quarantine.chmod(0o700)
            path.replace(destination)
            destination.chmod(0o600)
        except OSError:
            # A read-only or disappearing record must not prevent healthy job
            # recovery. Keep a durable warning without rendering file contents.
            log_durable_event_sync("repo_test_record_quarantine_failed", error_type=error_type)
        else:
            log_durable_event_sync("repo_test_record_quarantined", error_type=error_type)

    def prune(self) -> None:
        """Bound delivered terminal history; never discard pending recovery."""
        home = os.environ.get("MIMIR_HOME")
        if home:
            sweep_repo_test_outputs(Path(home))
        now = time.time()
        delivered = []
        for job in self.jobs.values():
            if (job.grant_binding is not None or job.completion_pending or job.record["status"] not in _TERMINAL
                    or not (job.record["delivered"] or job.record.get("publication_pending"))):
                continue
            path = self.directory / f"{job.job_id}.json"
            try:
                # mtime also supports records written before retention existed.
                delivered.append((path.stat().st_mtime, job.job_id, path))
            except OSError:
                continue
        for index, (modified, job_id, path) in enumerate(sorted(delivered, reverse=True)):
            if now - modified <= _RETENTION_SECONDS and index < _MAX_DELIVERED_RECORDS:
                continue
            try:
                path.unlink()
            except OSError:
                log_durable_event_sync("repo_test_record_prune_failed")
            else:
                job = self.jobs.pop(job_id)
                if home:
                    remove_repo_test_outputs(Path(home), workers=tuple(job.record["workers"]))

    def save(self, job: RepoTestJob, **updates: Any) -> None:
        job.record.update(updates)
        self._write_record(job.record)

    def _write_record(self, record: dict[str, Any]) -> None:
        path = self.directory / f"{record['job_id']}.json"
        temporary = path.with_suffix(".tmp")
        try:
            fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w") as stream:
                os.fchmod(stream.fileno(), 0o600)
                json.dump(record, stream)
                stream.flush()
                os.fsync(stream.fileno())
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)

    async def _write_receipt(self, record: dict[str, Any]) -> None:
        def write() -> None:
            self._write_record(record)
            self._sync_receipt_directory()

        await self._receipt_io(write)

    def _remove_receipt(self, job_id: str) -> None:
        (self.directory / f"{job_id}.json").unlink(missing_ok=True)
        self._sync_receipt_directory()

    def _sync_receipt_directory(self) -> None:
        # The rename (or its rollback) needs to survive a restart too.
        fd = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    @staticmethod
    async def _receipt_io(operation: Callable[..., None], *args: Any) -> None:
        write = asyncio.create_task(asyncio.to_thread(operation, *args))
        try:
            await asyncio.shield(write)
        except asyncio.CancelledError:
            # Rollback and terminal writes must not race a cancelled writer.
            await RepoTestJobRegistry._settle_receipt_task(write)
            raise

    @staticmethod
    async def _settle_receipt_task(task: asyncio.Task) -> bool:
        cancelled = False
        while not task.done():
            try:
                await asyncio.wait((task,))
            except asyncio.CancelledError:
                cancelled = True
        if not task.cancelled():
            task.exception()
        return cancelled

    def has_pending_checkout(self, lease: Any) -> bool:
        """Protect only an in-process binding until its checkout handoff.

        Delivery means queued to the agent, not resumed. Persisted records have
        no binding and cannot keep a checkout alive after a restart.
        """
        from .access_control import RepoTestGrantBinding

        for job in tuple(self.jobs.values()):
            binding = job.grant_binding
            if (
                isinstance(binding, RepoTestGrantBinding)
                and binding.lease_identity == (str(lease.path), lease.recovery_id)
                and binding.scope.scope_id == lease.scope_id
                and binding.starting_turn_id == lease.last_turn_id
            ):
                return True
        return False

    async def enqueue(
        self, *, repository: str, pull_request: int, head_sha: str, suite: str,
        selectors: tuple[str, ...], channel_id: str, starting_turn_id: str | None,
        auth: AuthContext, labels: InformationFlowLabels,
        run: Callable[[RepoTestJob], Awaitable[dict[str, Any]]],
        grant_binding: Any = None,
        snapshot: dict[str, Any] | None = None,
        cleanup: Callable[[], Awaitable[None]] | None = None,
        autonomous_priority: str | None = None,
        publication_complete: asyncio.Future[bool] | None = None,
        queue_position: int | None = None,
        tier: str | None = None,
        before_start: Callable[[], None] | None = None,
    ) -> dict[str, Any]:
        key = [repository.casefold(), pull_request, head_sha, suite, list(selectors)]
        # Reserve the key on the loop before yielding to the receipt writer.
        for job in self.jobs.values():
            if job.record["key"] == key and job.record["status"] == "queued":
                return self.queued(job)
        job = RepoTestJob({
            "job_id": "rt_" + uuid.uuid4().hex, "key": key, "status": "queued",
            "repository": repository, "pull_request": pull_request,
            "head_sha": head_sha, "suite": suite, "selectors": list(selectors),
            "channel_id": channel_id, "starting_turn_id": starting_turn_id,
            "workers": [], "snapshot": snapshot, "delivered": False,
            "autonomous_priority": autonomous_priority,
            "publication_pending": publication_complete is not None,
        }, auth, labels, grant_binding=grant_binding, cleanup=cleanup, publication=publication_complete)
        if tier is not None:
            job.record.update(queue_position=queue_position, tier=tier)
        self.jobs[job.job_id] = job
        async with job.receipt_lock:
            try:
                await self._write_receipt(job.record.copy())
                if job.stop_requested:
                    from .tools.refusals import ToolPolicyRefusal

                    raise ToolPolicyRefusal("repository test cancelled before its queue receipt was published")
                if before_start is not None:
                    before_start()
            except BaseException as error:
                try:
                    await self._receipt_io(self._remove_receipt, job.job_id)
                except OSError as rollback_error:
                    raise error from rollback_error
                finally:
                    self._retire_unpublished(job)
                    self.jobs.pop(job.job_id)
                raise
            job.task = asyncio.create_task(self._run(job, run), name=job.job_id)
        return self.queued(job)

    @staticmethod
    def queued(job: RepoTestJob) -> dict[str, Any]:
        if job.task is None and job.receipt_lock.locked():
            from .tools.refusals import ToolPolicyRefusal

            raise ToolPolicyRefusal("a matching background test has not published its queue receipt")
        return {name: job.record[name] for name in ("status", "job_id", "suite", "head_sha")}

    async def publish_receipt(self, job_id: str, publication: asyncio.Future[bool]) -> None:
        """Release a new job only once its originating call can return its receipt."""
        job = self.jobs[job_id]
        from .tools.refusals import ToolPolicyRefusal

        async with job.receipt_lock:
            if publication.cancelled() or job.stop_requested:
                raise ToolPolicyRefusal("repository test cancelled before its queue receipt was published")
            if job.publication is publication:
                try:
                    await self._write_receipt({**job.record, "publication_pending": False})
                    if publication.cancelled() or job.stop_requested:
                        raise ToolPolicyRefusal("repository test cancelled before its queue receipt was published")
                except (asyncio.CancelledError, ToolPolicyRefusal, OSError) as error:
                    # A write that has already renamed the receipt must not
                    # leave a cancelled/unpublished job eligible for delivery.
                    try:
                        await self._write_receipt(job.record.copy())
                    except OSError as rollback_error:
                        raise error from rollback_error
                    raise
                job.record["publication_pending"] = False
            publication.set_result(True)

    async def abandon_receipt(self, job_id: str | None, publication: asyncio.Future[bool]) -> None:
        if not publication.done():
            publication.set_result(False)
        job = self.jobs.get(job_id)
        if job is not None and job.task is not None and job.publication is publication:
            # Let the unpublished worker retire the snapshot and binding before
            # the cancelled tool invocation returns, even on repeated cancels.
            if await self._settle_receipt_task(job.task):
                raise asyncio.CancelledError

    def pending_for_scope(
        self, repository: str, pull_request: int, *, include_completions: bool = False,
    ) -> RepoTestJob | None:
        """Find an in-process lease reservation, including undelivered results.

        Repository/PR, not scope_id or head, is the exclusion key: a later
        poller event can mint a different scope for the very same checkout.
        Recovered records have no binding and therefore reserve nothing.
        Review delivery can also wait for a completion turn after lease takeover.
        """
        return next((
            job for job in tuple(self.jobs.values())
            if (job.grant_binding is not None or include_completions and job.completion_pending)
            and job.record["repository"].casefold() == repository.casefold()
            and job.record["pull_request"] == pull_request
        ), None)

    def release_binding(self, binding: Any) -> None:
        """Successful takeover retires only the identical host binding."""
        if binding is not None:
            for job in tuple(self.jobs.values()):
                if job.grant_binding is binding:
                    job.grant_binding = None

    def release_completion(self, job_id: str | None) -> bool:
        """Retire this completion and report whether deferred reviews need a wake."""
        job = self.jobs.get(job_id)
        if job is None:
            return False
        job.grant_binding = None
        job.completion_pending = False
        wake, job.deferred_reviews = job.deferred_reviews, False
        return wake

    def release_lease(self, identity: tuple[str, str]) -> None:
        """Retire only the binding belonging to a reclaimed checkout identity."""
        for job in tuple(self.jobs.values()):
            if job.grant_binding is not None and job.grant_binding.lease_identity == identity:
                job.grant_binding = None

    async def _run(self, job: RepoTestJob, run: Callable) -> None:
        try:
            try:
                if job.publication is not None:
                    if not await asyncio.shield(job.publication):
                        raise asyncio.CancelledError
                result = await run(job)
            finally:
                await self._cleanup(job)
            status = "completed"
        except asyncio.CancelledError:
            status = "interrupted" if job.record.get("interrupting") else "cancelled"
            result = {"ok": False, "code": status, "message": f"No result exists: job {status}."}
        except Exception as exc:
            # Exceptions may include raw repository output or controller paths.
            result = self._failure_result(exc)
            status = "failed"
        finally:
            self._retire_unpublished(job)
        self.save(job, status=status, result=result)
        if not job.record.get("interrupting"):
            await self.deliver(job)

    def _retire_unpublished(self, job: RepoTestJob) -> None:
        if job.record.get("publication_pending"):
            if job.publication is not None and not job.publication.done():
                job.publication.cancel()
            if self.release_completion(job.job_id) and self._wake_deferred_reviews is not None:
                self._wake_deferred_reviews()
        job.publication = None

    @staticmethod
    def _failure_detail(exc: Exception) -> str:
        detail = getattr(exc, "detail", None)
        if isinstance(detail, str) and (
            detail in {"checkout_missing", "head_moved", "tree_changed_during_copy", "lease_expired"}
            or re.fullmatch(r"other:[A-Za-z0-9_]{1,64}", detail)
        ):
            return detail
        return "other:" + re.sub(r"[^A-Za-z0-9_]", "_", type(exc).__name__)[:64]

    @classmethod
    def _failure_result(cls, exc: Exception) -> dict[str, Any]:
        return {
            "ok": False, "code": getattr(exc, "code", "project_test_failed"),
            "detail": cls._failure_detail(exc),
            "message": "No result exists: project test execution was refused.",
        }

    @staticmethod
    async def _cleanup(job: RepoTestJob) -> None:
        if job.cleanup is not None:
            cleanup, job.cleanup = job.cleanup, None
            await cleanup()

    async def deliver(self, job: RepoTestJob) -> None:
        record = job.record
        if record.get("publication_pending"):
            return
        event = AgentEvent(
            trigger="repo_test_complete", channel_id=record["channel_id"],
            source="system", source_id=f"repo_test:{job.job_id}",
            content=json.dumps({
                "job_id": job.job_id, "status": record["status"],
                # Routing context for the model, not authority: only the
                # host-owned completion binding can renew checkout grants.
                "repository": record["repository"], "pull_request": record["pull_request"],
                "head_sha": record["head_sha"], "suite": record["suite"],
                "snapshot": ({key: value for key, value in record["snapshot"].items()
                              if key != "path"} if record["snapshot"] else None),
                "result": record["result"],
            }),
            extra={"job_id": job.job_id, "status": record["status"],
                   "starting_turn_id": record["starting_turn_id"],
                   "_repo_test_completion": RepoTestCompletion(
                       job.grant_binding, record["repository"], record["pull_request"],
                       record["head_sha"], record["status"],
                       record["result"].get("evidence") is True
                       and not record["result"].get("stale", False),
                   )},
            ifc_labels=job.labels, continuation_auth_context=job.auth,
            # An older record does not say who started the job. That version
            # gated every turn, so its turn counts as normal.
            autonomous_priority=record.get("autonomous_priority", "normal"),
        )
        # Checkout takeover may release the lease early in the completion turn.
        # Give that turn a chance to publish before offering a deferred review.
        job.completion_pending = job.grant_binding is not None
        accepted = False
        try:
            accepted = await self.on_complete(event)
        finally:
            if accepted is False:
                job.completion_pending = False
        if accepted is not False:
            self.save(job, delivered=True)
            # Enqueue acceptance is not completion-turn takeover. The binding
            # stays reserved until successful resume or explicit abandonment.
            self.prune()

    async def recover(self, cleanup: Callable[[dict], Awaitable[None]]) -> None:
        for job in tuple(self.jobs.values()):
            if job.task is not None:
                continue
            unpublished = job.record.get("publication_pending", False)
            if job.record["status"] == "queued" or not job.record["delivered"]:
                # Confirm retirement before reporting interruption. Cleanup
                # failure leaves the durable record pending for the next boot.
                await cleanup(job.record)
            if job.record["status"] == "queued":
                self.save(job, status="interrupted", result={
                    "ok": False, "code": "interrupted",
                    "message": "No result exists: the repository test worker was interrupted.",
                })
            if not unpublished and not job.record["delivered"]:
                # No persisted credentials, grants, or successful results are
                # replayed under fresh authority after restart.
                job.labels = InformationFlowLabels(labels=frozenset({"internal", "unknown"}))
                self.save(job, result={
                    "ok": False, "code": "interrupted",
                    "message": "No result exists after restart; rerun tests for evidence.",
                })
                await self.deliver(job)

    async def cancel(self, job_id: str) -> None:
        """Trusted operator API, not a model-callable cross-channel tool."""
        job = self.jobs[job_id]
        job.stop_requested = True
        async with job.receipt_lock:
            if job.task is None:
                return
        if not job.task.done():
            job.task.cancel()
            try:
                await job.task
            except asyncio.CancelledError:
                # Cancellation before the coroutine's first instruction.
                self._retire_unpublished(job)
                try:
                    await self._cleanup(job)
                except Exception as exc:
                    self.save(job, status="failed", result=self._failure_result(exc))
                else:
                    self.save(job, status="cancelled", result={
                        "ok": False, "code": "cancelled", "message": "No result exists: job cancelled.",
                    })
                await self.deliver(job)

    async def close(self) -> None:
        """Runtime shutdown interrupts workers, not the originating turn cancel."""
        for job in tuple(self.jobs.values()):
            job.stop_requested = True
        for job in tuple(self.jobs.values()):
            async with job.receipt_lock:
                if job.task is None:
                    continue
            if not job.task.done():
                self.save(job, interrupting=True)
                job.task.cancel()
                await asyncio.gather(job.task, return_exceptions=True)
                # Also covers cancellation before the task's first instruction.
                if job.record["status"] == "queued":
                    self._retire_unpublished(job)
                    try:
                        await self._cleanup(job)
                    except Exception as exc:
                        self.save(job, status="failed", result=self._failure_result(exc))
                    else:
                        self.save(job, status="interrupted", result={
                            "ok": False, "code": "interrupted", "message": "No result exists after shutdown.",
                        })
            job.grant_binding = None


_REGISTRY: RepoTestJobRegistry | None = None


def set_registry(registry: RepoTestJobRegistry | None) -> None:
    global _REGISTRY
    _REGISTRY = registry


def get_registry() -> RepoTestJobRegistry | None:
    return _REGISTRY
