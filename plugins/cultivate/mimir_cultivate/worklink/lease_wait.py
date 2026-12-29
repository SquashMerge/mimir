"""Controller-owned lease relay and bounded builder deadline credit.

The worker may request a main tier and class, never report a duration or a state
transition. The controller passes small-lane authority only to configured steps.
Only our installed helper, spawned with fixed argv and private pipes, can enter
and leave the credited queue interval. Neither checkout code nor lease owner
files (which are writable by participants) are trusted as timing evidence.
"""
from __future__ import annotations

import asyncio
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import dataclass, replace
import hmac
import json
import logging
import math
import os
from pathlib import Path
import secrets
import sys
import tempfile
import time
from typing import Literal, TYPE_CHECKING

from mimir.heavy_run import helper_path
from mimir.heavy_run.heavy_run import (
    EXCLUSIVE_CLASS_ENV, small_memory_minimum, small_run_limit, small_slots, validate_exclusive_class,
)

SOCKET_ENV = "WORKLINK_LEASE_SOCKET"
AUTH_ENV = "WORKLINK_LEASE_AUTH"
_SMALL_LEASE_SETTINGS = ("MIMIR_HEAVY_SMALL_SLOTS", "MIMIR_HEAVY_SMALL_MIN_FREE_GIB", "MIMIR_HEAVY_SMALL_MAX_S")
# JobService normally takes up to one second to TERM/KILL descendants, then
# allows two seconds for the output pump. Leave time for reaping and socket I/O.
SMALL_LEASE_CLEANUP_S = 5
logger = logging.getLogger(__name__)


async def credit_status(environment: Mapping[str, str]) -> dict:
    """Read a session credit snapshot without joining the lease queue."""
    if SOCKET_ENV not in environment:
        return {"lease_extension_status": "unavailable", "lease_extension_s": 0,
                "queue_notice": "No controller lease credit is available for this session."}
    try:
        async with asyncio.timeout(1):
            reader, writer = await asyncio.open_unix_connection(environment[SOCKET_ENV], limit=1024)
            try:
                request = {"auth": environment[AUTH_ENV], "op": "credit"}
                writer.write(json.dumps(request).encode() + b"\n")
                await writer.drain()
                waited, credited, cap = json.loads(await reader.readline())
            finally:
                writer.close()
                await writer.wait_closed()
        if any(type(seconds) not in {int, float} or not math.isfinite(seconds) or seconds < 0
               for seconds in (waited, credited, cap)) or credited > min(waited, cap):
            raise ValueError("invalid lease credit snapshot")
    except (KeyError, OSError, TypeError, ValueError, OverflowError, TimeoutError):
        return {"lease_extension_status": "unavailable",
                "queue_notice": "The controller refused or could not report lease credit; "
                                "do not assume this queue time extends the builder window."}

    capped = credited == cap
    notice = (
        f"The builder window has been extended by {credited:.1f}s of {waited:.1f}s "
        "in the controller's heavy-lease queue across this session."
    )
    if capped:
        notice += f" The extension is capped at {cap:.1f}s; further queue time is not credited."
    else:
        notice += " Only time in the controller's heavy-lease queue is added to the builder window."
    return {"lease_extension_status": "capped" if capped else "available",
            "lease_wait_s": round(waited, 3), "lease_extension_s": round(credited, 3),
            "lease_extension_cap_s": cap, "queue_notice": notice}


if TYPE_CHECKING:
    from .compute import WorkSpec, ComputeResult
    from .backends.base import LaunchHandle


@dataclass(frozen=True)
class BuilderTimeout:
    timeout_cause: Literal["base_budget", "credited_extension", "daemon_ceiling"]
    elapsed_s: float
    lease_wait_credited_s: float = 0.0
    lease_wait_uncredited_s: float = 0.0

    @property
    def lease_driven(self) -> bool:
        # At least half the elapsed session must be controller-witnessed queue
        # time, unless the ceiling actually prevented more queue time being credited.
        waited = self.lease_wait_credited_s + self.lease_wait_uncredited_s
        return (self.elapsed_s > 0 and waited >= self.elapsed_s / 2
                or self.timeout_cause == "daemon_ceiling" and self.lease_wait_uncredited_s > 0)

    def __str__(self) -> str:
        return (
            f"Worklink builder deadline exceeded: {self.timeout_cause}; elapsed_s={self.elapsed_s:.3f}; "
            f"lease_wait_credited_s={self.lease_wait_credited_s:.3f}; "
            f"lease_wait_uncredited_s={self.lease_wait_uncredited_s:.3f}"
        )


class BuilderDeadlineExceeded(TimeoutError):
    def __init__(self, timeout: BuilderTimeout) -> None:
        super().__init__(str(timeout))
        self.timeout = timeout
        self.handle: LaunchHandle | None = None
        self.quiescent = False


def with_small_lease_auth(spec: WorkSpec, token: str) -> WorkSpec:
    """Send the small credential only in private configured-step data, never in the shell environment."""
    request = spec.session_request
    if request is None:
        return spec
    steps = {
        name: {**step, "small_lease_auth": token}
        if step["tier"] == "small" and step.get("selector_routing") is not None else step
        for name, step in request.configured_job_steps.items()
    }
    return replace(spec, session_request=replace(request, configured_job_steps=steps))


class LeaseRelay:
    def __init__(self, environment: dict[str, str]) -> None:
        self.environment = environment
        self.cap = min(float(environment.get("MIMIR_HEAVY_LOCK_TIMEOUT", "7200")), 14400)
        self.token = secrets.token_hex(32)
        self.small_token = secrets.token_hex(32)
        self.started = time.monotonic()
        self.total = 0.0
        self.queued_since: float | None = None
        self.closing = False
        self.tasks: set[asyncio.Task] = set()
        self.lock = asyncio.Lock()

    async def start(self) -> None:
        # A controller-owned directory: workers can traverse/connect, not replace
        # the socket. The random per-run credential fences other worker sessions.
        # Ignore inherited TMPDIR: session-private roots are not traversable by
        # other uids and routinely exceed sockaddr_un's 108-byte path bound.
        # /tmp's sticky bit protects this controller-owned random directory.
        self.directory = tempfile.TemporaryDirectory(prefix="wl-lease-", dir="/tmp")
        try:
            os.chmod(self.directory.name, 0o711)
            self.path = str(Path(self.directory.name) / "relay.sock")
            self.server = await asyncio.start_unix_server(self._accept, self.path, limit=1024)
            os.chmod(self.path, 0o666)
        except BaseException:
            if hasattr(self, "server"):
                await self.close()
            else:
                self.directory.cleanup()
            raise

    @property
    def env(self) -> dict[str, str]:
        return {SOCKET_ENV: self.path, AUTH_ENV: self.token}

    @property
    def wait_s(self) -> float:
        return self._wait_at(time.monotonic())

    def _wait_at(self, now: float) -> float:
        return self.total + (max(0, now - self.queued_since) if self.queued_since is not None else 0)

    @property
    def credit_s(self) -> float:
        return min(self.wait_s, self.cap)

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        self.tasks.add(task)
        try:
            if self.closing:
                return  # The server accepted this connection before shutdown stopped it.
            request = json.loads(await asyncio.wait_for(reader.readline(), 5))
            if not isinstance(request, dict) or not isinstance(request.get("auth"), str):
                return
            if request.keys() == {"auth", "op"} and request["op"] == "credit":
                if not hmac.compare_digest(request["auth"], self.token):
                    return
                waited = self.wait_s
                writer.write(json.dumps([waited, min(waited, self.cap), self.cap]).encode() + b"\n")
                await writer.drain()
                return
            if (request.keys() - {"auth", "tier", "exclusive_class"}
                    or not isinstance(request.get("tier"), str)
                    or request["tier"] not in {"small", "medium", "large"}):
                return
            # Validate the requested tier before selecting its credential.
            tier = request["tier"]
            token = self.small_token if tier == "small" else self.token
            if not hmac.compare_digest(request["auth"], token):
                return
            exclusive_class = (validate_exclusive_class(request["exclusive_class"])
                               if "exclusive_class" in request else None)
            # Serialize this run's requests; do not double-credit overlapping waits.
            async with self.lock:
                disconnected = asyncio.create_task(reader.read(1))
                try:
                    await self._hold(tier, exclusive_class, writer, disconnected)
                finally:
                    disconnected.cancel()
                    await asyncio.gather(disconnected, return_exceptions=True)
        except (OSError, TypeError, ValueError, TimeoutError):
            pass  # Malformed/forged reports fail closed, granting no time.
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            finally:
                self.tasks.discard(task)

    async def _hold(
        self, tier: str, exclusive_class: str | None,
        writer: asyncio.StreamWriter, disconnected: asyncio.Task,
    ) -> None:
        env = {**self.environment, "MIMIR_HEAVY_TIER": tier, "MIMIR_HEAVY_REPORT_FD": "1"}
        if exclusive_class is not None:
            env[EXCLUSIVE_CLASS_ENV] = exclusive_class
        cap = None
        if tier == "small":
            try:
                cap = small_run_limit(env)
                small_slots(env)
                small_memory_minimum(env)
            except ValueError as exc:
                # These validators report the setting and rule, never its value.
                logger.warning("Worklink small lease refused: %s", exc)
                return
            holder_argv = ["--hold-small-lease"]
            acquired = f"acquired {cap}\n".encode()
        else:
            holder_argv = [sys.executable, "-I", "-c", "import sys; sys.stdin.buffer.read()"]
            acquired = b"acquired\n"
        process = None
        missing_report = None
        stage = "helper launch"
        try:
            # Not worker argv, PATH, Python settings, or checkout helper code.
            launch = asyncio.create_task(asyncio.create_subprocess_exec(
                sys.executable, "-I", str(helper_path()), *holder_argv,
                env=env, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
            ))
            try:
                process = await asyncio.shield(launch)
            except asyncio.CancelledError:
                process = await launch
                raise
            async with asyncio.timeout(float(self.environment.get("MIMIR_HEAVY_LOCK_TIMEOUT", "7200"))) as deadline:
                for stage in ("queued", "acquired"):
                    event = asyncio.create_task(process.stdout.readline())
                    try:
                        done, _ = await asyncio.wait((event, disconnected), return_when=asyncio.FIRST_COMPLETED)
                        if disconnected in done:
                            return
                        if await event != (stage + "\n").encode():
                            missing_report = stage
                            return
                    finally:
                        event.cancel()
                        await asyncio.gather(event, return_exceptions=True)
                    if stage == "queued":
                        self.queued_since = time.monotonic()
                    else:
                        self._stop_wait()
                stage = "lease hold"
                if cap is not None:
                    # Queue time is over. The relay enforces its own deadline
                    # even if the client stays connected beyond payload cleanup.
                    deadline.reschedule(asyncio.get_running_loop().time() + cap + SMALL_LEASE_CLEANUP_S)
                writer.write(acquired)
                await writer.drain()
                await disconnected
        except TimeoutError:
            logger.warning("Worklink %s lease timed out during %s", tier, stage)
        except OSError as exc:
            logger.warning("Worklink %s lease failed during %s: %s (errno=%s)",
                           tier, stage, type(exc).__name__, exc.errno)
        finally:
            self._stop_wait()
            if process is not None:
                async def retire() -> None:
                    if process.returncode is None:
                        with suppress(ProcessLookupError):
                            process.terminate()
                    try:
                        await asyncio.wait_for(process.wait(), 5)
                    except TimeoutError:
                        with suppress(ProcessLookupError):
                            process.kill()
                        await process.wait()

                # close() can cancel a handler already retiring after disconnect.
                # Never let that second cancellation detach the holder's cleanup.
                retirement = asyncio.create_task(retire())
                while True:
                    try:
                        await asyncio.shield(retirement)
                        break
                    except asyncio.CancelledError:
                        continue
                if missing_report is not None:
                    logger.warning("Worklink %s lease helper failed to report %s (exit status %s)",
                                   tier, missing_report, process.returncode)

    def _stop_wait(self) -> None:
        if self.queued_since is not None:
            self.total += time.monotonic() - self.queued_since
            self.queued_since = None

    async def close(self) -> None:
        self.closing = True
        self.server.close()
        pending = tuple(self.tasks)
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        # On Python 3.12+, this also waits for open client connections.
        await self.server.wait_closed()
        self.directory.cleanup()

    def timeout_at(self, now: float, *, ceiling: bool = False) -> BuilderTimeout:
        waited = self._wait_at(now)
        credited = min(waited, int(self.cap) if ceiling else self.cap)
        cause = ("daemon_ceiling" if ceiling or (waited > 0 and credited == self.cap)
                 else "credited_extension" if credited > 0 else "base_budget")
        return BuilderTimeout(cause, now - self.started, credited, waited - credited)

    async def wait(self, task: asyncio.Task, timeout_s: float) -> object:
        """Only actual queue time moves the deadline, and never beyond the cap."""
        while True:
            now = time.monotonic()
            remaining = self.started + timeout_s + min(self._wait_at(now), self.cap) - now
            if remaining <= 0:
                raise BuilderDeadlineExceeded(self.timeout_at(now))
            done, _ = await asyncio.wait((task,), timeout=min(remaining, 0.05))
            if done:
                return task.result()


class BuilderLeaseCompute:
    """Shared deadline boundary; gates and non-builder work remain unchanged."""

    def _builder_deadline(self, handle: LaunchHandle, *, daemon_ceiling: bool = False) -> BuilderTimeout | None:
        now = time.monotonic()
        entry = getattr(self, "_lease_relays", {}).get(handle.identifier)
        if entry is not None:
            # The inner executor was given the maximum budget.
            return entry[0].timeout_at(now, ceiling=True)
        started = getattr(self, "_builder_starts", {}).get(handle.identifier)
        if started is None:
            return None
        return BuilderTimeout("daemon_ceiling" if daemon_ceiling else "base_budget", now - started)

    async def launch(self, spec: WorkSpec) -> LaunchHandle:
        from .backends.base import SessionAdmissionError
        from .compute import ComputeLaunchError, _heavy_lock_environment, with_worker_environment
        relay = None
        started = time.monotonic()
        original_timeout = spec.timeout_s
        admission_started = False
        try:
            if spec.builder_lease_credit:
                environment = _heavy_lock_environment()
                if environment:
                    environment.update({name: os.environ[name] for name in _SMALL_LEASE_SETTINGS if name in os.environ})
                    candidate = LeaseRelay(environment)
                    # A continued PR repair has already spent part of its queue credit.
                    candidate.cap = max(0, candidate.cap - getattr(self, "_prior_lease_credit_s", 0))
                    await candidate.start()
                    relay = candidate
                    # Inner executors get the maximum budget, not authority to grant
                    # it. This controller enforces the dynamic, credited deadline.
                    spec = with_worker_environment(spec, relay.env)
                    spec = with_small_lease_auth(spec, relay.small_token)
                    spec = replace(spec, timeout_s=spec.timeout_s + int(relay.cap))
            admission_started = True
            if relay is None:
                handle = await self._launch(spec)
            else:
                launch = asyncio.create_task(self._launch(spec))
                try:
                    handle = await relay.wait(launch, original_timeout)
                except BuilderDeadlineExceeded as exc:
                    if spec.pr_remediation_checkout is not None:
                        # Let the bounded admission finish so the controller can
                        # release any session that was created before the deadline.
                        # A typed admission failure carries its own recovery proof.
                        exc.handle = await launch
                    raise
                finally:
                    if not launch.done():
                        launch.cancel()
                        await asyncio.gather(launch, return_exceptions=True)
        except BaseException as exc:
            if relay is not None:
                try:
                    await relay.close()
                except (OSError, RuntimeError) as close_error:
                    if spec.pr_remediation_checkout is None:
                        raise
                    # The admission failure may carry the only identity with
                    # which the drain can recover a still-running session.
                    logger.warning("PR repair lease relay failed to close after launch failure (%s)",
                                   type(close_error).__name__)
            if (not admission_started and spec.pr_remediation_checkout is not None
                    and isinstance(exc, (ComputeLaunchError, OSError, ValueError))):
                refusal = SessionAdmissionError(uncertain=False, reason="PR repair lease setup failed before admission")
                refusal.quiescent = True
                raise refusal from exc
            raise
        if spec.builder_lease_credit:
            if not hasattr(self, "_lease_relays"):
                self._lease_relays = {}
                self._builder_starts = {}
            self._builder_starts[handle.identifier] = started
            if relay is not None:
                self._lease_relays[handle.identifier] = (relay, original_timeout)
        return handle

    async def wait(self, handle: LaunchHandle, timeout_s: float) -> ComputeResult:
        from .compute import ComputeCleanupError, ComputeResult

        entry = getattr(self, "_lease_relays", {}).get(handle.identifier)
        if entry is None:
            result = await self._wait(handle, timeout_s)
            if result.timed_out:
                timeout = result.builder_timeout or self._builder_deadline(
                    handle, daemon_ceiling=result.daemon_deadline_fired,
                )
                if timeout is not None:
                    result = replace(result, builder_timeout=timeout, run_duration_s=timeout.elapsed_s)
            return result
        relay, original_timeout = entry
        task = asyncio.create_task(self._wait(handle, original_timeout + relay.cap))
        try:
            try:
                result = await relay.wait(task, min(timeout_s, original_timeout))
            except BuilderDeadlineExceeded as exc:
                timeout = exc.timeout
                try:
                    await self.cancel(handle)
                except ComputeCleanupError as cleanup:
                    cleanup.builder_timeout = timeout
                    raise
                # Preserve the worker's terminal/quiescence witness and bounded
                # transcript. A deadline is still authoritative over a zero exit.
                try:
                    result = await asyncio.wait_for(asyncio.shield(task), 10)
                except TimeoutError:
                    if handle.substrate != "opencode_daemon":
                        raise exc
                    # A verified cancel can leave an incomplete daemon session
                    # with no terminal turn to observe. Cleanup still owns release.
                    result = ComputeResult(124, "", "", handle=handle)
                result = replace(result, timed_out=True, builder_timeout=timeout)
            else:
                timeout = (result.builder_timeout or self._builder_deadline(handle)) if result.timed_out else None
                result = replace(result, builder_timeout=timeout)
            if timeout is not None:
                credit_s = timeout.lease_wait_credited_s
                wait_s = credit_s + timeout.lease_wait_uncredited_s
                elapsed_s = timeout.elapsed_s
            else:
                wait_s, credit_s = relay.wait_s, relay.credit_s
                elapsed_s = time.monotonic() - relay.started
            return replace(result, lease_wait_s=wait_s,
                           lease_extension_s=credit_s, run_duration_s=elapsed_s)
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def cleanup(self, handle: LaunchHandle) -> None:
        # Keep the relay/lease alive until worker quiescence is verified.
        await self._cleanup(handle)
        getattr(self, "_builder_starts", {}).pop(handle.identifier, None)
        entry = getattr(self, "_lease_relays", {}).pop(handle.identifier, None)
        if entry is not None:
            await entry[0].close()
