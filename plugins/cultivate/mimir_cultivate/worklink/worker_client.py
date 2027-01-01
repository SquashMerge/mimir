from __future__ import annotations

import array
import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import json
import logging
import math
import os
import re
from pathlib import Path, PurePosixPath
import socket
import struct
import subprocess
import sys
from typing import Any, Mapping, Protocol, Sequence
import uuid

from mimir.output_capture import OutputSink, open_output_pair
from mimir.otel_credentials import filter_otlp_env
from mimir_cultivate import install_identity
from . import identities
from .compute import LaunchHandle
from .backends.base import SessionHelperTimeoutError, SessionOutcome, SessionRequest, SessionTransportLostError
from .factory_ownership import FactorySandboxOwnershipError

DEFAULT_EXECUTOR_SOCKET = Path("/run/mimir-worklink/socket/worklink-execd.sock")
ENABLED_CHECKOUT_ROOT = Path("/var/lib/mimir-worklink/checkouts")
WORKLINK_CHECKOUT_ROOT = Path("/workspace/.worklink")

MAX_REQUEST_BYTES = 256 * 1024
MAX_PROJECTION_BYTES = 1024 * 1024
CANCEL_SOCKET_TIMEOUT_S = 20.0
# A base sync can include repository bootstrap/verify under slice scope.
SESSION_BASE_SYNC_TIMEOUT_S = 3600
# Keep this literal independent from worker_exec. The executor runs its image-owned
# copy, so changing either side of the launch contract requires an image rebuild.
EXECUTOR_PROTOCOL_IDENTITY = "worklink-executor-v36-pr-checkout-prune"
STALE_EXECUTOR_DIAGNOSTIC = (
    "stale root executor image: controller and mimir_cultivate.worklink.worker_exec protocol "
    "or install identities do not match; rebuild the image and restart the container"
)
_PROJECTION_PATHS = frozenset({".claude/.claude.json", ".claude/settings.json"})


def worklink_checkout_root() -> Path:
    """The controller and image-owned executor read their own service environment."""
    return Path(os.environ.get("WORKLINK_CHECKOUT_ROOT", str(WORKLINK_CHECKOUT_ROOT))).resolve()


class CheckoutRootMismatchError(RuntimeError):
    """The controller and executor have different checkout-root configuration."""


class CheckoutCapability(Protocol):
    path: Path
    issue_id: int
    attempt: int
    device: int
    inode: int

    def verify(self, local_checkout: Path | None) -> None: ...

    def duplicate_fd(self) -> int: ...


class StaleWorkerExecutorError(RuntimeError):
    """The root-owned executor image does not implement this controller contract."""


def factory_checkout_for_path(path: Path) -> tuple[Path, int, int] | None:
    """Locate the factory boundary lexically; the executor verifies it by FD."""
    root = worklink_checkout_root()
    try:
        parts = path.relative_to(root).parts
    except ValueError:
        return None
    if len(parts) < 3 or parts[2] != "checkout":
        return None
    match = re.fullmatch(r"([1-9][0-9]*)-([1-9][0-9]*)", parts[1])
    if match is None or ".." in parts:
        raise ValueError("invalid factory checkout path")
    return root.joinpath(*parts[:3]), int(match[1]), int(match[2])


class FactoryControlResult(subprocess.CompletedProcess[bytes]):
    output_truncated: bool = False
    stdout_bytes: int = 0
    stderr_bytes: int = 0


def run_factory_control(
    checkout: Path, argv: Sequence[str], *, env: Mapping[str, str],
    timeout: float = 30, output_limit: int = 1024 * 1024,
    initialize: bool = False,
    allow_output_truncation: bool = False,
    host: str = "opencode",
    identifier: str | None = None,
    resolve_source: bool = False,
) -> FactoryControlResult:
    """Run retained-tree operations as its owner, without refreshing runtime auth.

    Capture is always bounded by the executor. Gates may accept head/tail output;
    structured control responses must remain complete and fail on truncation.
    """
    binding = factory_checkout_for_path(checkout)
    if binding is None:
        raise ValueError("factory control requires an inner checkout")
    root, issue, attempt = binding
    if resolve_source:
        from ..contained_execution import worker_python_argv
        prefix = worker_python_argv("mimir_cultivate.worklink.factory_intake", "--resolve-source")
        if (initialize or checkout != root or list(argv[:-1]) != prefix
                or not argv or re.fullmatch(r"https://\S+", argv[-1]) is None):
            raise ValueError("factory source intake requires the trusted worker resolver")
    if initialize:
        from ..contained_execution import worker_python_argv
        from .backends.feature_factory import resolve_factory_entrypoint
        try:
            node = list(argv).index("node")
            entrypoint = argv[node + 1]
            operation, run_id = argv[node + 2:node + 4]
            repo = argv[list(argv).index("--repo") + 1]
        except (ValueError, IndexError):
            raise ValueError("initial factory control requires a bound init command") from None
        if operation != "init" or run_id != f"chainlink-{issue}" or repo != str(root):
            raise ValueError("initial factory control is outside its issued attempt")
        flags = list(argv[node + 4:])
        allowed = {"--repo", "--pr-base", "--mode", "--max-retries", "--publishing-identity"}
        if (len(flags) % 2 or len(set(flags[::2])) != len(flags[::2])
                or any(flag not in allowed for flag in flags[::2])):
            raise ValueError("initial factory control flags are invalid")
        if node != 0 and list(argv[:node]) != worker_python_argv(
                "mimir_cultivate.worklink.factory_control_output", "other"):
            raise ValueError("initial factory control requires the trusted output projector")
        resolve_factory_entrypoint(entrypoint, host=host)

    async def run() -> FactoryControlResult:
        client = WorkerClient.for_factory_checkout(root, issue_id=issue, attempt=attempt)
        client._launch_op = "launch_factory" if initialize or resolve_source else "launch_factory_control"
        client._bounded_control_output = initialize or resolve_source
        client._socket_timeout_s = timeout + CANCEL_SOCKET_TIMEOUT_S
        stdout, stderr = open_output_pair(None, output_limit, None, output_limit)
        try:
            process = await client.launch(
                local_checkout=root, argv=argv,
                env=filter_otlp_env({key: value for key, value in env.items() if key != "HOME"}),
                identifier=identifier or str(uuid.uuid4()), timeout_s=timeout,
                stdout_sink=stdout, stderr_sink=stderr,
            )
            code = await process.wait()
            if process.timed_out:
                error = subprocess.TimeoutExpired(argv, timeout)
                error.quiescent = True
                raise error
            if process.output_overflow and not allow_output_truncation:
                command = _factory_control_name(argv)
                observed = max(process.stdout_bytes, process.stderr_bytes)
                stream = "stdout" if process.stdout_bytes > output_limit else "stderr"
                reason = f"factory control {command} {stream} exceeded {output_limit} bytes (observed {observed} bytes)"
                from mimir.event_logger import log_event_sync

                try:
                    log_event_sync("worklink_factory_control_overflow", command=command,
                                   stream=stream, observed_bytes=observed, limit_bytes=output_limit)
                except RuntimeError:
                    pass  # An unavailable event sink must not replace the diagnosis.
                error = RuntimeError(reason)
                error.quiescent = True
                raise error
            result = FactoryControlResult(
                argv, code, stdout.read_bounded()[0], stderr.read_bounded()[0],
            )
            result.output_truncated = process.output_overflow
            result.stdout_bytes = process.stdout_bytes
            result.stderr_bytes = process.stderr_bytes
            return result
        finally:
            stdout.close()
            stderr.close()

    # Factory control has a synchronous API, also called by the async controller.
    # Own the loop in a thread rather than nesting it in the controller's loop.
    with ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(lambda: asyncio.run(run())).result()


def _factory_control_name(argv: Sequence[str]) -> str:
    if ("mimir_cultivate.worklink.factory_control_output" in argv
            or "factory_control_output.py" in (Path(arg).name for arg in argv)):
        return next((arg for arg in argv if arg in {
            "status", "snapshot", "resume", "heartbeat", "terminal", "lock",
        }), "factory")
    if "factory.js" in (Path(arg).name for arg in argv):
        return next((arg for arg in argv if arg in {
            "status", "snapshot", "resume", "heartbeat", "terminal", "lock",
        }), "factory")
    if argv and Path(argv[0]).name == "git":
        return "git " + next((arg for arg in argv[3:] if not arg.startswith("-")), "control")
    if argv and Path(argv[0]).name == "sh":
        return "gate"
    return Path(argv[0]).name if argv else "unknown"


@dataclass(frozen=True)
class WorkerProjection:
    path: str
    document: bytes

    def __post_init__(self) -> None:
        relative = PurePosixPath(self.path)
        if self.path not in _PROJECTION_PATHS or relative.is_absolute() or ".." in relative.parts:
            raise ValueError("worker projection destination is not permitted")
        if len(self.document) > MAX_PROJECTION_BYTES:
            raise ValueError("worker projection exceeds size limit")
        parsed = json.loads(self.document)
        if not isinstance(parsed, dict):
            raise ValueError("worker projection must be a JSON object")


def _validate_projection_profile(profile: str, projections: Sequence[WorkerProjection]) -> None:
    profiles = {
        "none": {},
        "claude_leaf": {".claude/.claude.json": {"hasCompletedOnboarding": True},
                        ".claude/settings.json": {"disableAllHooks": True}},
        "claude_factory": {".claude/.claude.json": {"hasCompletedOnboarding": True}},
    }
    if not isinstance(profile, str) or profile not in profiles:
        raise ValueError("unknown worker projection profile")
    expected = profiles[profile]
    if (len(projections) > 2 or len({p.path for p in projections}) != len(projections)
            or {p.path for p in projections} != set(expected)):
        raise ValueError("worker projections do not match selected profile")
    for item in projections:
        checked = WorkerProjection(item.path, item.document)
        parsed = json.loads(checked.document)
        if parsed != expected[checked.path] or any(type(v) is not bool for v in parsed.values()):
            raise ValueError("worker projection must use generated configuration")


@dataclass
class WorkerProcess:
    identifier: str
    pid: int
    _socket: socket.socket
    returncode: int | None = None
    timed_out: bool = False
    output_overflow: bool = False
    stdout_bytes: int = 0
    stderr_bytes: int = 0
    process_start_ticks: int | None = None
    children_reaped: bool = False
    _requires_children_reaped: bool = False
    executor_instance_id: str | None = None
    executor_process_epoch: str | None = None

    async def wait(self) -> int:
        if self.returncode is None:
            loop = asyncio.get_running_loop()
            while True:
                payload = await loop.run_in_executor(None, self._socket.recv, 4096)
                if not payload:
                    raise RuntimeError("worker executor closed before terminal result")
                response = json.loads(payload)
                if response.get("id") != self.identifier:
                    raise RuntimeError("worker executor returned an invalid terminal/event identity")
                if response.get("status") != "event":
                    break
                from mimir.event_logger import safe_log_event

                event = response.get("event")
                if event not in {
                    "worklink_factory_orphan_adopted", "worklink_factory_reap_refused",
                    "worklink_factory_supervisor_lost",
                }:
                    raise RuntimeError("worker executor returned an invalid event")
                await safe_log_event(event, **{
                    key: value for key, value in response.items()
                    if key in {"run_id", "issue_id", "attempt", "pid", "error", "adopted_count", "final"}
                })
            if "error" in response:
                raise RuntimeError(str(response["error"]))
            if response.get("id") != self.identifier or response.get("status") != "terminal":
                raise RuntimeError("worker executor returned an invalid terminal result")
            if self._requires_children_reaped and response.get("children_reaped") is not True:
                raise RuntimeError("worker executor did not verify descendant retirement")
            self.children_reaped = response.get("children_reaped") is True
            self.returncode = int(response["exit_code"])
            self.timed_out = response.get("timed_out") is True
            self.output_overflow = response.get("output_overflow") is True
            for name in ("stdout_bytes", "stderr_bytes"):
                value = response.get(name)
                if type(value) is not int or value < 0:
                    raise RuntimeError("worker executor returned an invalid output byte count")
                setattr(self, name, value)
            self._socket.close()
        return self.returncode


class WorkerClient:
    async def _session_rpc(self, operation: str, payload: Mapping[str, object]) -> dict[str, Any]:
        if operation not in {"session_create", "session_observe", "session_cancel", "session_release", "session_tree_activity",
                             "session_rearm", "session_release_quiescent", "session_resume"}:
            raise ValueError("invalid session operation")
        if self.checkout is None and self.path_checkout is None:
            raise ValueError("session operation requires an issued checkout capability")
        if self.checkout is not None:
            self.checkout.verify(self.checkout.path)
            path = self.checkout.path
            issue, attempt = self.checkout.issue_id, self.checkout.attempt
            device, inode = self.checkout.device, self.checkout.inode
        else:
            path = self.path_checkout
            issue, attempt = self.issue_id, self.attempt
            info = path.stat()
            device, inode = info.st_dev, info.st_ino
        request = {
            "version": 1, "op": operation, "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
            "issue": issue, "attempt": attempt, "device": device, "inode": inode,
            "path": str(path), **payload,
        }
        output = None
        if operation == "session_observe":
            from mimir.output_capture import open_output_sink
            from .compute import _worklink_output_limits

            limit = payload.get("stdout_limit")
            if limit is None:
                limit, _ = _worklink_output_limits()
            if type(limit) is not int or not 0 < limit <= 64 * 1024 * 1024:
                raise ValueError("session stdout limit must be between 1 and 67108864 bytes")
            output = open_output_sink(None, limit)
            request["stdout_limit"] = limit
        try:
            raw = json.dumps(request, allow_nan=False).encode()
        except Exception:
            if output is not None:
                output.close()
            raise
        if len(raw) > MAX_REQUEST_BYTES:
            if output is not None:
                output.close()
            raise ValueError("session request exceeds size limit")
        fd = self.checkout.duplicate_fd() if self.checkout is not None else -1
        sock = None
        try:
            from .daemon_config import SESSION_RPC_TIMEOUT_S

            # The helper may legitimately run up to SESSION_HELPER_TIMEOUT_S; a
            # shorter response budget would abandon it and retain the checkout.
            timeout = SESSION_BASE_SYNC_TIMEOUT_S + 15 if payload.get("sync_base") is True else SESSION_RPC_TIMEOUT_S
            sock = await asyncio.to_thread(self._connect, timeout)
            rights = ([fd] if fd >= 0 else []) + ([output.fd] if output is not None else [])
            ancillary = [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", rights))] if rights else []
            sock.sendmsg([raw], ancillary)
            response = json.loads(await asyncio.to_thread(sock.recv, MAX_REQUEST_BYTES + 1))
            if response == {"session_timeout": "helper"} and operation in {"session_create", "session_observe"}:
                raise SessionHelperTimeoutError("OpenCode session helper timed out under load")
            if response == {"session_timeout": "create"} and operation == "session_create":
                raise SessionHelperTimeoutError("OpenCode session creation timed out inside the helper")
            if (operation == "session_create" and isinstance(response, dict)
                    and response.keys() == {"session_timeout", "detail"}
                    and response["session_timeout"] == "job_service_ready"
                    and isinstance(response["detail"], str) and 0 < len(response["detail"]) <= 1024):
                raise SessionHelperTimeoutError(response["detail"])
            if not isinstance(response, dict) or "error" in response:
                from mimir.redaction import redact_text

                detail = response.get("error") if isinstance(response, dict) else None
                detail = redact_text(detail)[:300] if isinstance(detail, str) else "invalid executor response"
                # Keep the executor's (bounded, redacted) reason: without it every
                # quiescence failure surfaced only as "quiescence unverified".
                logging.getLogger(__name__).warning("worklink session %s failed: %s", operation, detail)
                raise RuntimeError(f"session executor operation failed: {detail}")
            if set(response) == {"controller_busy"} and response["controller_busy"] is True:
                # No session outcome was observed. The durable-session wait loop
                # retries this just like a lost transport, without cancelling the
                # host or manufacturing a backend_error. Other failures stay fatal.
                raise SessionTransportLostError("controller_busy")
            if (operation == "session_observe" and response.keys() == {"transport_lost"}
                    and response["transport_lost"] is True):
                raise SessionTransportLostError("session observation transport lost")
            if output is not None and payload.get("opencode_session_id") is not None:
                captured, dropped = output.read_bounded()
                response["stdout"] = captured.decode("utf-8", "ignore")
                response["output_overflow"] = bool(response.get("output_overflow") or dropped or output.did_overflow)
            return response
        finally:
            if fd >= 0:
                os.close(fd)
            if sock is not None:
                sock.close()
            if output is not None:
                output.close()

    async def session_create(self, request: SessionRequest, *, timeout_s: int, pass_env: Mapping[str, str] | None = None,
                             git_settings: Sequence[tuple[str, str]] = ()) -> LaunchHandle:
        """Admit via the executor, not the CLI's shell timeout contract.

        Rechecked on OpenCode 2.5.1: IDs, environment replacement and queued
        admission are unchanged (opencode_2_5_1/PROVENANCE.md). Since 2.3.1 a
        shell tool timeout may background work; it is NOT session completion.
        Observation/cancellation must still prove history/inbox quiescence.
        """
        from dataclasses import asdict
        from .daemon_gate import prepare_daemon_health
        from .backends.base import SessionAdmissionError, SessionAdmissionTimeoutError, SessionNotAdmittedError

        health = await asyncio.to_thread(prepare_daemon_health, dict(os.environ))
        if health.get("ok") is not True:
            raise SessionAdmissionError(uncertain=False)
        generation = health["launch_generation"]
        try:
            response = await self._session_rpc("session_create", {
                "generation": generation, "request": asdict(request), "timeout_s": timeout_s,
                "pass_env": dict(pass_env or {}), "git_settings": list(git_settings),
            })
        except (OSError, RuntimeError, ValueError) as exc:
            timeout = isinstance(exc, (SessionHelperTimeoutError, TimeoutError))
            # Only a timeout reported by the helper proves it has stopped
            # attempting admission. A socket deadline can race a late helper;
            # keep its existing recovery rules.
            error_type = (
                SessionAdmissionTimeoutError
                if isinstance(exc, SessionHelperTimeoutError) and request.kind == "leaf"
                else SessionAdmissionError
            )
            timeout_reason = (str(exc) if isinstance(exc, SessionHelperTimeoutError)
                              else "OpenCode session create RPC timed out")
            try:
                recovered, retained_stage = await self._recover_session_admission(str(generation))
            except SessionAdmissionError as recovery_error:
                if timeout:
                    raise error_type(uncertain=True, generation=str(generation),
                                     reason=f"{timeout_reason}; admission recovery unverified") from None
                raise recovery_error from None
            if request.kind == "epic" and recovered is not None and retained_stage in {
                "dispatching", "uncertain", "admitted",
            }:
                # Recovery took the attempt lock after the sender exited.
                # Supervise this session: the command may still arrive, and
                # the first-send grace can outlast the create helper.
                return recovered
            # A checkpoint in `created` is an identity for cleanup, not a
            # successful create. Leaves reconcile a helper timeout separately.
            if request.kind in {"leaf", "epic"} and (retained_stage == "created" or (timeout and recovered is None)):
                reason = f"OpenCode {request.kind} session never admitted"
                if timeout:
                    reason += f": {timeout_reason}"
                raise SessionNotAdmittedError(uncertain=False, generation=str(generation),
                                              handle=recovered, reason=reason) from None
            if timeout or recovered is None:
                raise error_type(uncertain=recovered is not None, generation=str(generation),
                                 handle=recovered, reason=timeout_reason if timeout else None) from None
            if retained_stage == "created":
                raise SessionAdmissionError(uncertain=False, generation=str(generation), handle=recovered) from None
            return recovered
        if response.get("admission_state") == "refused":
            error = SessionAdmissionError(uncertain=True, generation=str(generation))
            error.args = ("retained session admission refused: " + str(response.get("reason", "unverified"))[:128],)
            raise error
        if response.get("admission_state") == "conflict":
            raise SessionAdmissionError(uncertain=True, generation=str(generation),
                                        handle=self._admission_handle(response, str(generation)))
        return self._admission_handle(response, str(generation))

    @staticmethod
    def _admission_handle(response: Mapping[str, Any], generation: str) -> LaunchHandle:
        from .backends.base import SessionAdmissionError
        sid = response.get("opencode_session_id")
        if not isinstance(sid, str) or not re.fullmatch(r"ses_[A-Za-z0-9_-]{1,128}", sid):
            raise SessionAdmissionError(uncertain=True, generation=generation)
        return LaunchHandle("opencode_daemon", sid, opencode_session_id=sid,
                            launch_generation=generation)

    async def session_recover_admission(self, generation: str) -> LaunchHandle | None:
        """Read the owned attempt record; never repeat create or input admission."""
        handle, _ = await self._recover_session_admission(generation)
        return handle

    async def _recover_session_admission(self, generation: str) -> tuple[LaunchHandle | None, str | None]:
        from .backends.base import SessionAdmissionError
        from .daemon_config import SESSION_RPC_TIMEOUT_S
        try:
            # One slow observe RPC must fit: the budget is at least one RPC's.
            async with asyncio.timeout(SESSION_RPC_TIMEOUT_S):
                while True:
                    try:
                        response = await self._session_rpc("session_observe", {
                            "generation": generation, "opencode_session_id": None})
                    except (OSError, RuntimeError, ValueError):
                        await asyncio.sleep(0.1)
                        continue
                    if response == {"admission_state": "absent"}:
                        return None, None
                    if response.get("admission_state") == "retained":
                        retained_stage = response.get("retained_admission_state")
                        if retained_stage not in ("created", "dispatching", "admitted", "uncertain"):
                            raise SessionAdmissionError(uncertain=True, generation=generation)
                        return self._admission_handle(response, generation), retained_stage
                    if response != {"admission_state": "busy"}:
                        raise SessionAdmissionError(uncertain=True, generation=generation)
                    await asyncio.sleep(0.1)
        except TimeoutError:
            raise SessionAdmissionError(uncertain=True, generation=generation) from None

    async def _session_handle_rpc(self, operation: str, handle: LaunchHandle, *,
                                   stdout_limit: int | None = None,
                                   reattach_timeout_s: float | None = None,
                                   confirm_quiescent: bool = False) -> dict[str, Any]:
        from .session_diagnostics import DIAGNOSTIC_OPERATIONS, SessionOperationError

        if (handle.substrate != "opencode_daemon" or handle.identifier != handle.opencode_session_id
                or not handle.launch_generation):
            raise ValueError("invalid daemon session handle")
        payload: dict[str, object] = {
            "generation": handle.launch_generation, "opencode_session_id": handle.opencode_session_id,
        }
        if stdout_limit is not None:
            if operation != "session_observe":
                raise ValueError("only session observation accepts an output limit")
            payload["stdout_limit"] = stdout_limit
        if reattach_timeout_s is not None:
            payload["reattach_timeout_s"] = reattach_timeout_s
        if confirm_quiescent:
            payload["confirm_quiescent"] = True
        try:
            response = await self._session_rpc(operation, payload)
            if operation in DIAGNOSTIC_OPERATIONS and "session_failure" in response:
                raise SessionOperationError.from_evidence(response["session_failure"])
            return response
        except SessionOperationError:
            raise
        except (OSError, RuntimeError, ValueError) as exc:
            if operation in DIAGNOSTIC_OPERATIONS:
                raise SessionOperationError.from_exception(operation, exc) from None
            raise

    async def session_observe(self, handle: LaunchHandle, *, stdout_limit: int | None = None) -> SessionOutcome:
        from .backends.base import SessionError, SessionOutcome
        from .jobs import MAX_JOBS

        response = await self._session_handle_rpc("session_observe", handle, stdout_limit=stdout_limit)
        if response.get("opencode_session_id") != handle.identifier:
            raise RuntimeError("session executor identity mismatch")
        if response.keys() - {"opencode_session_id", "execution_state", "cancellation_state", "error_detail",
                              "builder_reports", "stdout", "output_overflow", "small_cap_steps"}:
            raise ValueError("invalid session executor outcome fields")
        execution_state = response.get("execution_state")
        cancellation_state = response.get("cancellation_state")
        if (execution_state not in ("pending", "started", "succeeded", "failed", "interrupted", "incomplete", "not_admitted")
                or cancellation_state not in ("none", "requested", "verified", "unverified")):
            raise ValueError("invalid session executor outcome state")
        raw_error = response.get("error_detail")
        try:
            error = SessionError(**raw_error) if raw_error is not None else None
        except TypeError:
            raise ValueError("invalid session executor error detail") from None
        if error is not None and not all(isinstance(value, str) for value in (error.type, error.message, error.body)):
            raise ValueError("invalid session executor error detail")
        if execution_state == "not_admitted" and (error is None or error.type != "session_not_admitted"):
            raise ValueError("invalid session executor admission failure")
        caps = response.get("small_cap_steps", {})
        if (not isinstance(caps, dict) or len(caps) > MAX_JOBS
                or any(re.fullmatch(r"[1-9][0-9]?", step) is None
                       or type(seconds) not in (int, float) or not 0 < seconds <= sys.float_info.max
                       for step, seconds in caps.items())):
            raise ValueError("invalid session small-cap steps")
        if self.report_home is not None and response.get("builder_reports"):
            from .builder_reports import record_reports

            identity = self.checkout if self.checkout is not None else self
            try:
                await asyncio.to_thread(record_reports, self.report_home, identity.issue_id,
                                        identity.attempt, response["builder_reports"])
            except (OSError, ValueError, RecursionError):
                logging.getLogger(__name__).warning("Worklink builder report evidence could not be recorded")
        return SessionOutcome(response["opencode_session_id"], execution_state, cancellation_state, error,
                              response.get("stdout", ""), response.get("output_overflow", False),
                              small_cap_steps={step: float(seconds) for step, seconds in caps.items()})

    async def session_cancel(self, handle: LaunchHandle) -> None:
        response = await self._session_handle_rpc("session_cancel", handle)
        if response.get("cancellation_state") != "verified":
            from ..opencode import redact_daemon_output
            from .session_diagnostics import SessionOperationError

            detail = response.get("cleanup_error")
            raise SessionOperationError(
                "session_cancel", "CancellationUnverified",
                redact_daemon_output(detail)[:1024] if isinstance(detail, str) else "session cancellation unverified",
            )

    async def session_tree_activity(self, handle: LaunchHandle) -> dict[str, Any]:
        from .daemon_sessions import _identifier, _number

        response = await self._session_handle_rpc("session_tree_activity", handle)
        if (set(response) != {"opencode_session_id", "last_activity_at_ms", "last_activity_session_id",
                              "pending_form", "running_shell"}
                or response["opencode_session_id"] != handle.identifier
                or not _identifier(response["last_activity_session_id"], "ses")
                or not _number(response["last_activity_at_ms"])
                or not 0 <= response["last_activity_at_ms"] <= 253402300799999
                or type(response["pending_form"]) is not bool or type(response["running_shell"]) is not bool):
            raise RuntimeError("invalid session tree activity")
        return response

    async def session_release(self, handle: LaunchHandle, *, confirm_quiescent: bool = False) -> dict | None:
        from .session_diagnostics import SessionOperationError

        response = await self._session_handle_rpc("session_release", handle, confirm_quiescent=confirm_quiescent)
        if response == {"released": True}:
            return None
        if set(response) == {"released", "operator_attestation"} and response["released"] is True:
            return SessionOperationError.from_evidence(response["operator_attestation"]).evidence()
        raise SessionOperationError("session_release", "InvalidExecutorResponse",
                                    "session release unverified; retain checkout")

    async def session_rearm(self, handle: LaunchHandle, *, reattach_timeout_s: float | None = None) -> str:
        """With a timeout, consume any operator rearm during attempt dispatch."""
        response = await self._session_handle_rpc("session_rearm", handle, reattach_timeout_s=reattach_timeout_s)
        if response not in ({"recovery": "fresh"}, {"recovery": "reattach"}, {"recovery": "continued"}):
            raise RuntimeError("retained_recovery_unverified")
        return response["recovery"]

    async def session_rearm_sync_base(self, handle: LaunchHandle, *, run_id: str) -> dict[str, str]:
        from .factory_intake import valid_run_id

        if (handle.substrate != "opencode_daemon" or handle.identifier != handle.opencode_session_id
                or not handle.launch_generation or not valid_run_id(run_id)):
            raise ValueError("invalid daemon session handle or factory run")
        response = await self._session_rpc("session_rearm", {
            "generation": handle.launch_generation, "opencode_session_id": handle.opencode_session_id,
            "sync_base": True, "factory_run_id": run_id,
        })
        if (set(response) != {"recovery", "base_sync"} or response["recovery"] != "fresh"
                or not isinstance(response["base_sync"], dict)
                or set(response["base_sync"]) != {"merge_commit", "branch_point"}
                or any(not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{40}", value) is None
                       for value in response["base_sync"].values())):
            raise RuntimeError("retained_recovery_unverified")
        return response["base_sync"]

    async def session_rearm_after_restart(
        self, handle: LaunchHandle, *, sync_base_run_id: str | None = None,
    ) -> tuple[str | None, dict[str, str] | None]:
        """Require daemon-exit proof; never reattach to or act on a live session."""
        from .daemon_health import validate_generation
        from .factory_intake import valid_run_id

        if (handle.substrate != "opencode_daemon" or handle.identifier != handle.opencode_session_id
                or sync_base_run_id is not None and not valid_run_id(sync_base_run_id)):
            raise ValueError("invalid daemon session handle or factory run")
        payload: dict[str, object] = {
            "generation": handle.launch_generation, "opencode_session_id": handle.opencode_session_id,
            "require_daemon_exit": True,
        }
        if sync_base_run_id is not None:
            payload.update(sync_base=True, factory_run_id=sync_base_run_id)
        response = await self._session_rpc("session_rearm", payload)
        if response == {"daemon_generation": None}:
            return None, None
        generation = validate_generation(response.pop("daemon_generation", None))
        if response.pop("recovery", None) != "fresh":
            raise RuntimeError("retained_recovery_unverified")
        if sync_base_run_id is None and not response:
            return generation, None
        base_sync = response.get("base_sync")
        if (sync_base_run_id is None or response.keys() != {"base_sync"} or not isinstance(base_sync, dict)
                or base_sync.keys() != {"merge_commit", "branch_point"}
                or any(not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{40}", value) is None
                       for value in base_sync.values())):
            raise RuntimeError("retained_recovery_unverified")
        return generation, base_sync

    async def session_release_quiescent(self, handle: LaunchHandle) -> None:
        from .session_diagnostics import SessionOperationError

        if await self._session_handle_rpc("session_release_quiescent", handle) != {"released": True}:
            raise SessionOperationError("session_release_quiescent", "InvalidExecutorResponse",
                                        "retained release unverified")

    async def session_resume(self, handle: LaunchHandle, *, sync_base: bool = False) -> dict[str, str] | None:
        if not sync_base:
            if await self._session_handle_rpc("session_resume", handle) != {"resumed": True}:
                raise RuntimeError("retained_resume_unverified")
            return None
        if (handle.substrate != "opencode_daemon" or handle.identifier != handle.opencode_session_id
                or not handle.launch_generation):
            raise ValueError("invalid daemon session handle")
        response = await self._session_rpc("session_resume", {
            "generation": handle.launch_generation, "opencode_session_id": handle.opencode_session_id,
            "sync_base": True,
        })
        if (set(response) != {"resumed", "base_sync"} or response["resumed"] is not True
                or not isinstance(response["base_sync"], dict)
                or set(response["base_sync"]) != {"merge_commit", "branch_point"}
                or any(not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{40}", value) is None
                       for value in response["base_sync"].values())):
            raise RuntimeError("retained_resume_unverified")
        return response["base_sync"]

    def __init__(
        self,
        checkout: CheckoutCapability | None,
        *,
        socket_path: Path | None = None,
        path_checkout: Path | None = None,
        issue_id: int | None = None,
        attempt: int | None = None,
        run_uid: int | None = None,
        report_home: Path | None = None,
    ) -> None:
        self.checkout = checkout
        self.socket_path = socket_path or DEFAULT_EXECUTOR_SOCKET
        self.path_checkout = path_checkout
        self.issue_id = issue_id
        self.attempt = attempt
        self.run_uid = run_uid
        self.report_home = report_home
        self._socket_timeout_s: float | None = None
        self._launch_op = "launch_path" if path_checkout is not None else "launch"
        if getattr(checkout, "_pr_formatter", False):
            self._launch_op = "launch_format"
        if getattr(checkout, "_pr_exec", False):
            self._launch_op = "launch_repo_exec"
        if getattr(checkout, "_pr_review_exec", False):
            self._launch_op = "launch_review_exec"

    @classmethod
    def for_scratch(cls, identifier: str) -> WorkerClient:
        from .scratch_worker import scratch_path

        # Reuse the path-launch wire shape; these fixed coordinates are not a
        # PR identity or a grant. Only the UUID scratch path selects a workspace.
        client = cls.for_path_checkout(
            scratch_path(identifier), issue_id=1, attempt=1,
            run_uid=identities.get_identities().worklink_uid,
        )
        client._launch_op = "launch_scratch"
        return client

    def delete_scratch(self) -> None:
        if self._launch_op != "launch_scratch":
            raise ValueError("scratch deletion requires a scratch client")
        request = {
            "version": 1, "op": "delete_scratch", "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
            "path": str(self.path_checkout),
        }
        sock = self._connect(120)
        try:
            sock.send(json.dumps(request).encode())
            response = json.loads(sock.recv(4096))
        finally:
            sock.close()
        if response != {"status": "deleted", "path": str(self.path_checkout)}:
            raise RuntimeError("scratch deletion failed")

    @classmethod
    def for_path_checkout(
        cls,
        path: Path,
        *,
        issue_id: int,
        attempt: int,
        run_uid: int,
        socket_path: Path | None = None,
        report_home: Path | None = None,
    ) -> WorkerClient:
        if issue_id < 1 or attempt < 1 or run_uid < 0:
            raise ValueError("path-addressed worker launch identity is invalid")
        return cls(
            None,
            socket_path=socket_path,
            path_checkout=Path(os.path.abspath(path)),
            issue_id=issue_id,
            attempt=attempt,
            run_uid=run_uid,
            report_home=report_home,
        )

    @classmethod
    def for_factory_checkout(
        cls,
        path: Path,
        *,
        issue_id: int,
        attempt: int,
        socket_path: Path | None = None,
    ) -> WorkerClient:
        client = cls.for_path_checkout(
            path,
            issue_id=issue_id,
            attempt=attempt,
            run_uid=identities.get_identities().worklink_uid,
            socket_path=socket_path,
        )
        client._launch_op = "launch_factory"
        return client

    def _connect(self, timeout_s: float | None = None) -> socket.socket:
        # This local executor protocol requires Linux peer authentication; do not
        # connect (or send a request) when the controller cannot verify root.
        if not hasattr(socket, "SO_PEERCRED"):
            raise RuntimeError("worker executor requires Linux SO_PEERCRED peer authentication")
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        try:
            if timeout_s is None:
                timeout_s = getattr(self, "_socket_timeout_s", None)
            if timeout_s is not None:
                sock.settimeout(timeout_s)
            sock.connect(str(self.socket_path))
            _pid, uid, _gid = struct.unpack(
                "3i",
                sock.getsockopt(
                    socket.SOL_SOCKET,
                    socket.SO_PEERCRED,
                    struct.calcsize("3i"),
                ),
            )
            if uid != 0:
                raise RuntimeError("worker executor peer is not root")
            return sock
        except Exception:
            sock.close()
            raise

    def delete_attempt(self, *, exact_pr_fds: tuple[int, int] | None = None) -> None:
        """Remove a path-addressed leaf; PR retirement also pins parent and checkout."""
        operation = "retire_pr_checkout" if exact_pr_fds is not None else "delete_attempt"
        response = self._delete_attempt(operation, exact_pr_fds)
        if response != {"status": "deleted", "path": str(self.path_checkout)}:
            raise RuntimeError(f"worker executor attempt deletion failed: {response}")

    def prune_pr_checkout(self, parent: int, checkout: int, *, cutoff: float) -> int:
        """Retire an expired PR repair only if its executor session is absent."""
        response = self._delete_attempt("prune_pr_checkout", (parent, checkout), cutoff=cutoff)
        if (not isinstance(response, dict) or response.keys() != {"status", "path", "freed_bytes"}
                or response["status"] != "deleted" or response["path"] != str(self.path_checkout)
                or type(response["freed_bytes"]) is not int or response["freed_bytes"] < 0):
            raise RuntimeError("worker executor did not confirm PR checkout pruning")
        return response["freed_bytes"]

    def _delete_attempt(
        self, operation: str, exact_pr_fds: tuple[int, int] | None, **fields: object,
    ) -> Any:
        request = {
            "version": 1, "op": operation,
            "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
            "path": str(self.path_checkout), "issue": self.issue_id, "attempt": self.attempt,
            **fields,
        }
        sock = self._connect(120)
        try:
            payload = json.dumps(request, separators=(",", ":")).encode()
            if exact_pr_fds is None:
                sock.send(payload)
            else:
                sock.sendmsg([payload], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", exact_pr_fds))])
            return json.loads(sock.recv(4096))
        finally:
            sock.close()

    def close_repo_test(self, fd: int, *, issue: int, attempt: int) -> None:
        observed = os.fstat(fd)
        request = {
            "version": 1, "op": "close_repo_test",
            "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
            "issue": issue, "attempt": attempt,
            "device": observed.st_dev, "inode": observed.st_ino,
        }
        sock = self._connect(120)
        try:
            sock.sendmsg(
                [json.dumps(request, separators=(",", ":")).encode()],
                [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", [fd]))],
            )
            response = json.loads(sock.recv(4096))
        finally:
            sock.close()
        if response != {"status": "closed"}:
            raise RuntimeError(f"worker executor repo test cleanup failed: {response}")

    def reclaim_checkout(self, fd: int, *, issue: int, attempt: int) -> list[str]:
        observed = os.fstat(fd)
        request = {
            "version": 1, "op": "reclaim_checkout",
            "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
            "issue": issue, "attempt": attempt,
            "device": observed.st_dev, "inode": observed.st_ino,
        }
        sock = self._connect(120)
        try:
            sock.sendmsg(
                [json.dumps(request).encode()],
                [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", [fd]))],
            )
            response = json.loads(sock.recv(MAX_REQUEST_BYTES))
        finally:
            sock.close()
        if (not isinstance(response, dict) or response.get("status") != "reclaimed"
                or not isinstance(response.get("failed_paths"), list)
                or not all(isinstance(path, str) for path in response["failed_paths"])):
            raise RuntimeError(f"worker executor publication reclaim failed: {response}")
        return response["failed_paths"]

    def ensure_factory_sandbox_owner(self, sandbox: Path, *, repair: bool) -> None:
        """Check or repair one retained run, using the executor's private boundary."""
        try:
            info = sandbox.lstat()
            request = {
                "version": 1, "op": "factory_sandbox_ownership",
                "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
                "path": str(self.path_checkout), "issue": self.issue_id, "attempt": self.attempt,
                "run_id": sandbox.name, "device": info.st_dev, "inode": info.st_ino, "repair": repair,
            }
            with self._connect(120) as sock:
                sock.send(json.dumps(request, separators=(",", ":")).encode())
                response = json.loads(sock.recv(4096))
        except (OSError, ValueError, RuntimeError) as exc:
            raise FactorySandboxOwnershipError("ownership check could not complete") from exc
        if response != {"status": "factory_sandbox_owned"}:
            if isinstance(response, dict):
                if (response.get("status") == FactorySandboxOwnershipError.code
                        and isinstance(response.get("reason"), str)):
                    raise FactorySandboxOwnershipError(response["reason"])
                if response.get("error") == STALE_EXECUTOR_DIAGNOSTIC:
                    raise FactorySandboxOwnershipError(STALE_EXECUTOR_DIAGNOSTIC)
            raise FactorySandboxOwnershipError("executor did not confirm sandbox ownership")

    def build_outputs(
        self, fd: int, *, issue: int, attempt: int,
        directories: list[dict], remove: bool,
    ) -> dict:
        observed = os.fstat(fd)
        request = {
            "version": 1, "op": "build_outputs",
            "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
            "issue": issue, "attempt": attempt,
            "device": observed.st_dev, "inode": observed.st_ino,
            "directories": directories, "remove": remove,
        }
        sock = self._connect(600)
        try:
            sock.sendmsg(
                [json.dumps(request).encode()],
                [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", [fd]))],
            )
            response = json.loads(sock.recv(MAX_REQUEST_BYTES))
        finally:
            sock.close()
        if (not isinstance(response, dict) or response.get("status") != "build_outputs"
                or not isinstance(response.get("result"), dict)):
            raise RuntimeError(f"worker executor build outputs failed: {response}")
        result = response["result"]
        if (not isinstance(result.get("directories"), list)
                or any(name not in {item["name"] for item in directories} for name in result["directories"])
                or type(result.get("build_output_bytes")) is not int
                or result["build_output_bytes"] < 0
                or (result.get("retained_bytes") is not None
                    and (type(result["retained_bytes"]) is not int or result["retained_bytes"] < 0))):
            raise RuntimeError("invalid build output result")
        return result

    def factory_file_operation(
        self,
        operation: str,
        relative_path: str,
        *,
        run_id: str,
        content: str | None = None,
        old_string: str | None = None,
        new_string: str | None = None,
        replace_all: bool = False,
    ) -> dict[str, object]:
        """Perform one typed file mutation as the retained checkout owner."""
        if self.path_checkout is None or self._launch_op != "launch_factory":
            raise ValueError("factory file operation requires a factory checkout")
        relative = PurePosixPath(relative_path)
        if (
            operation not in {"write_file", "edit_file", "replace_file"}
            or relative.is_absolute()
            or not relative.parts
            or any(part in {"", ".", ".."} for part in relative.parts)
        ):
            raise ValueError("factory file operation path is invalid")
        request: dict[str, object] = {
            "version": 1,
            "op": operation,
            "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
            "path": str(self.path_checkout),
            "issue": self.issue_id,
            "attempt": self.attempt,
            "run_uid": self.run_uid,
            "run_id": run_id,
            "relative_path": relative.as_posix(),
        }
        if operation in {"write_file", "replace_file"}:
            if not isinstance(content, str):
                raise ValueError("factory write content is invalid")
            request["content"] = content
        else:
            if not isinstance(old_string, str) or not isinstance(new_string, str):
                raise ValueError("factory edit strings are invalid")
            request.update({
                "old_string": old_string,
                "new_string": new_string,
                "replace_all": replace_all,
            })
        payload = json.dumps(request, separators=(",", ":")).encode()
        if len(payload) > MAX_REQUEST_BYTES:
            raise ValueError("worker request exceeds size limit")
        sock = self._connect(30)
        try:
            sock.send(payload)
            response = json.loads(sock.recv(MAX_REQUEST_BYTES + 1))
        finally:
            sock.close()
        if not isinstance(response, dict):
            raise RuntimeError("worker executor returned an invalid file result")
        if "error" in response and any(
            marker in str(response["error"])
            for marker in ("exact contract", "stale root executor image", "unsupported worker operation")
        ):
            raise StaleWorkerExecutorError(STALE_EXECUTOR_DIAGNOSTIC)
        return response

    async def launch(
        self,
        *,
        local_checkout: Path | None,
        argv: Sequence[str],
        env: Mapping[str, str],
        projections: Sequence[WorkerProjection] = (),
        home_projection_profile: str = "none",
        retirement: str = "process",
        identifier: str,
        timeout_s: float,
        stdout_sink: OutputSink | None = None,
        stderr_sink: OutputSink | None = None,
    ) -> WorkerProcess:
        path_addressed = self.path_checkout is not None
        if path_addressed:
            if local_checkout is None or Path(os.path.abspath(local_checkout)) != self.path_checkout:
                raise ValueError("work spec checkout does not match path-addressed checkout")
        else:
            if self.checkout is None:
                raise ValueError("worker launch requires a checkout")
            self.checkout.verify(local_checkout)
        _validate_identifier(identifier)
        if (
            not isinstance(argv, (list, tuple))
            or not argv
            or not argv[0]
            or any(not isinstance(value, str) or "\x00" in value for value in argv)
        ):
            raise ValueError("worker command must contain non-empty strings")
        _validate_projection_profile(home_projection_profile, projections)
        if not isinstance(retirement, str) or retirement not in {"process", "contained_process_tree"}:
            raise ValueError("unknown worker retirement policy")
        if "HOME" in env:
            raise ValueError("worker HOME is assigned by the executor")
        if "CLAUDE_CONFIG_DIR" in env:
            raise ValueError("worker Claude config is assigned by the executor")
        if home_projection_profile == "claude_leaf" and {
            "GH_TOKEN", "GITHUB_TOKEN", "FACTORY_PUBLISHING_IDENTITY",
        }.intersection(env):
            raise ValueError("Claude leaf refuses epic credentials")
        if (
            isinstance(timeout_s, bool)
            or not isinstance(timeout_s, (int, float))
            or not math.isfinite(timeout_s)
            or timeout_s <= 0
        ):
            raise ValueError("worker timeout must be positive")
        if any(
            not isinstance(key, str)
            or not isinstance(value, str)
            or not key
            or "\x00" in key + value
            for key, value in env.items()
        ):
            raise ValueError("worker environment must contain string pairs")
        request: dict[str, object] = {
            "version": 1,
            "op": self._launch_op,
            "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
            "id": identifier,
            "home_projection_profile": home_projection_profile,
            "retirement": retirement,
            "argv": list(argv),
            "env": filter_otlp_env(env),
            "projections": [
                {"path": item.path, "document": item.document.decode("utf-8")}
                for item in projections
            ],
            "timeout_s": timeout_s,
            "stdout_limit": stdout_sink.limit if stdout_sink is not None else 1,
            "stderr_limit": stderr_sink.limit if stderr_sink is not None else 1,
        }
        if getattr(self, "_bounded_control_output", False):
            request["control_output"] = True
        if path_addressed:
            request.update({
                "path": str(self.path_checkout),
                "issue": self.issue_id,
                "attempt": self.attempt,
                "run_uid": self.run_uid,
            })
        else:
            assert self.checkout is not None
            request.update({
                "issue": self.checkout.issue_id,
                "attempt": self.checkout.attempt,
                "device": self.checkout.device,
                "inode": self.checkout.inode,
            })
        payload = json.dumps(request, separators=(",", ":")).encode()
        if len(payload) > MAX_REQUEST_BYTES:
            raise ValueError("worker request exceeds size limit")
        opened_here = stdout_sink is None and stderr_sink is None
        if (stdout_sink is None) != (stderr_sink is None):
            raise ValueError("worker output sinks must be supplied together")
        if stdout_sink is None or stderr_sink is None:
            stdout_sink, stderr_sink = open_output_pair(None, 1, None, 1)
        if path_addressed:
            checkout_fd = -1
        else:
            assert self.checkout is not None
            checkout_fd = self.checkout.duplicate_fd()
        sock = await asyncio.to_thread(self._connect)
        try:
            rights = array.array(
                "i",
                [stdout_sink.fd, stderr_sink.fd]
                if path_addressed
                else [checkout_fd, stdout_sink.fd, stderr_sink.fd],
            )
            sock.sendmsg([payload], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, rights)])
            response = json.loads(await asyncio.to_thread(sock.recv, 4096))
            if "error" in response:
                error = str(response["error"])
                # Executors predating the identity operation can only signal drift
                # through their exact-contract error; keep that legacy fallback.
                if any(
                    marker in error
                    for marker in (
                        "exact contract",
                        "stale root executor image",
                        "unsupported worker operation",
                    )
                ):
                    raise StaleWorkerExecutorError(STALE_EXECUTOR_DIAGNOSTIC)
                raise RuntimeError(error)
            if response.get("id") != identifier:
                raise RuntimeError("worker executor response identity mismatch")
            if response.get("status") != "started":
                raise RuntimeError("worker executor returned an invalid launch response")
            ticks = response.get("process_start_ticks")
            if ticks is not None and (type(ticks) is not int or ticks < 0):
                raise RuntimeError("worker executor returned an invalid process identity")
            instance = response.get("executor_instance_id")
            if instance is not None:
                _validate_identifier(instance)
            epoch = response.get("executor_process_epoch")
            from .run_state import valid_process_epoch

            if epoch is not None and (instance is None or not valid_process_epoch(epoch)):
                raise RuntimeError("worker executor returned an invalid process epoch")
            return WorkerProcess(
                identifier, int(response["pid"]), sock, process_start_ticks=ticks,
                executor_instance_id=instance,
                executor_process_epoch=epoch,
                _requires_children_reaped=(
                    retirement == "contained_process_tree"
                    or home_projection_profile != "none"
                    or self._launch_op in {"launch_factory", "launch_factory_control"}
                ),
            )
        except Exception:
            sock.close()
            raise
        finally:
            if checkout_fd >= 0:
                os.close(checkout_fd)
            if opened_here:
                stdout_sink.close()
                stderr_sink.close()

    async def cancel(self, identifier: str) -> None:
        _validate_identifier(identifier)
        payload = json.dumps(
            {
                "version": 1,
                "op": "cancel",
                "id": identifier,
                "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
            },
            separators=(",", ":"),
        ).encode()
        sock = await asyncio.to_thread(self._connect, CANCEL_SOCKET_TIMEOUT_S)
        try:
            sock.send(payload)
            response = json.loads(await asyncio.to_thread(sock.recv, 4096))
            if "error" in response:
                error = str(response["error"])
                if "invalid cancel request" in error or "stale root executor image" in error:
                    raise StaleWorkerExecutorError(STALE_EXECUTOR_DIAGNOSTIC)
                raise RuntimeError(error)
            if response.get("id") != identifier:
                raise RuntimeError("worker executor response identity mismatch")
            if response.get("status") != "cancelled":
                raise RuntimeError("worker executor returned an invalid cancel response")
        finally:
            sock.close()

    async def verify_leaf_retired(
        self, identifier: str, executor_instance_id: str, shim_pid: int, process_start_ticks: int,
        executor_process_epoch: str | None = None,
    ) -> None:
        """Read-only proof; never signal or trust an unknown worker by itself."""
        _validate_identifier(identifier)
        _validate_identifier(executor_instance_id)
        request = {
            "version": 1, "op": "verify_leaf_retired", "id": identifier,
            "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
            "executor_instance_id": executor_instance_id,
            "executor_process_epoch": executor_process_epoch,
            "shim_pid": shim_pid, "process_start_ticks": process_start_ticks,
        }
        sock = await asyncio.to_thread(self._connect, CANCEL_SOCKET_TIMEOUT_S)
        try:
            sock.send(json.dumps(request, separators=(",", ":")).encode())
            response = json.loads(await asyncio.to_thread(sock.recv, 4096))
            if response != {"id": identifier, "status": "retired"}:
                raise RuntimeError("contained leaf retirement is unverified")
        finally:
            sock.close()

    async def cancel_factory_handle(self, handle: LaunchHandle) -> None:
        """Cancel only a recorded factory identity; the executor checks its live job."""
        await self._factory_handle_operation(handle, "cancel_factory_handle")

    async def admit_factory_handle(self, handle: LaunchHandle) -> None:
        """Release a held host only after its caller has durably bound the handle."""
        await self._factory_handle_operation(handle, "admit_factory_handle")

    async def _factory_handle_operation(self, handle: LaunchHandle, operation: str) -> None:
        _validate_identifier(handle.identifier)
        if (
            handle.substrate != "local_subprocess"
            or type(handle.shim_pid) is not int or handle.shim_pid <= 0
            or type(handle.process_start_ticks) is not int or handle.process_start_ticks < 0
        ):
            raise ValueError("factory cancel requires a verified executor handle")
        request = {
            "version": 1, "op": operation,
            "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
            "handle": {
                "substrate": handle.substrate, "identifier": handle.identifier,
                "process_start_ticks": handle.process_start_ticks,
                "shim_pid": handle.shim_pid,
                "opencode_session_id": handle.opencode_session_id,
                "launch_generation": handle.launch_generation,
            },
        }
        sock = await asyncio.to_thread(self._connect, CANCEL_SOCKET_TIMEOUT_S)
        try:
            sock.send(json.dumps(request, separators=(",", ":")).encode())
            response = json.loads(await asyncio.to_thread(sock.recv, 4096))
            if "error" in response:
                error = str(response["error"])
                if "exact contract" in error or "stale root executor image" in error or "unsupported worker operation" in error:
                    raise StaleWorkerExecutorError(STALE_EXECUTOR_DIAGNOSTIC)
                raise RuntimeError(error)
            expected = "admitted" if operation == "admit_factory_handle" else "exited"
            if response != {"id": handle.identifier, "status": expected}:
                raise RuntimeError("worker executor returned an invalid factory cancel result")
        finally:
            sock.close()


async def verify_executor_identity(
    socket_path: Path | None = None,
) -> dict[str, object]:
    """Verify the image-owned executor before a launch contract is needed."""
    socket_path = socket_path or DEFAULT_EXECUTOR_SOCKET
    client = object.__new__(WorkerClient)
    client.socket_path = socket_path
    sock = await asyncio.to_thread(client._connect)
    try:
        payload = json.dumps(
            {
                "version": 1,
                "op": "identity",
                "executor_identity": EXECUTOR_PROTOCOL_IDENTITY,
            },
            separators=(",", ":"),
        ).encode()
        sock.send(payload)
        response = json.loads(await asyncio.to_thread(sock.recv, 4096))
        if not isinstance(response, dict) or (
            response.get("status") != "identity"
            or response.get("executor_identity") != EXECUTOR_PROTOCOL_IDENTITY
            or not isinstance(response.get("checkout_root"), str)
        ):
            raise StaleWorkerExecutorError(STALE_EXECUTOR_DIAGNOSTIC)
        mode = response.get("mode")
        if mode == "source":
            if (set(response) != {"status", "executor_identity", "checkout_root", "mode", "source_commit"}
                or not isinstance(response.get("source_commit"), str)
                or re.fullmatch(r"[0-9a-f]{40}", response["source_commit"]) is None):
                raise StaleWorkerExecutorError(STALE_EXECUTOR_DIAGNOSTIC)
            identity = {"mode": "source", "source_commit": response["source_commit"]}
        elif mode == "pypi":
            if set(response) != {"status", "executor_identity", "checkout_root", "mode", "distributions"}:
                raise StaleWorkerExecutorError(STALE_EXECUTOR_DIAGNOSTIC)
            identity = {"mode": "pypi", "distributions": response["distributions"]}
            if not install_identity.valid_pair(identity):
                raise StaleWorkerExecutorError(STALE_EXECUTOR_DIAGNOSTIC)
        else:
            raise StaleWorkerExecutorError(STALE_EXECUTOR_DIAGNOSTIC)
        controller_root = str(worklink_checkout_root())
        if response["checkout_root"] != controller_root:
            raise CheckoutRootMismatchError(
                f"Worklink checkout root mismatch: controller={controller_root!r}, "
                f"executor={response['checkout_root']!r}; align WORKLINK_CHECKOUT_ROOT "
                "in the controller and executor service environments"
            )
        return identity
    finally:
        sock.close()


def _validate_identifier(identifier: str) -> None:
    try:
        parsed = uuid.UUID(identifier)
    except (ValueError, AttributeError) as exc:
        raise ValueError("worker id must be canonical UUIDv4") from exc
    if parsed.version != 4 or str(parsed) != identifier:
        raise ValueError("worker id must be canonical UUIDv4")
