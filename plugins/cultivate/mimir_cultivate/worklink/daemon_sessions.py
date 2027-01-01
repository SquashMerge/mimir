"""Exclusive, durable single-input sessions owned by the Worklink executor."""
from __future__ import annotations

import asyncio
import fcntl
import hashlib
from dataclasses import asdict, dataclass, field, replace
import json
import logging
import math
import os
import posixpath
from pathlib import Path
import re
import sys
import time
import uuid

from .backends.base import SessionError, SessionOutcome, SessionRequest
from .daemon_client import DaemonClientError, MAX_HISTORY_BYTES, MessageMetadata, OpenCodeDaemonClient
from .factory_ownership import FactorySandboxOwnershipError
from .jobs import MAX_WAIT_S, SHELL_WAIT_MARGIN_S, JobServiceReadyTimeout
from .lease_wait import SOCKET_ENV
from .order_timing import render_session_deadline
from .session_diagnostics import DIAGNOSTIC_OPERATIONS, SessionOperationError

log = logging.getLogger(__name__)

# Leave ample time for the operation itself before the executor kills the helper.
CONTROLLER_LOCK_TIMEOUT_S = 10.0
CONTROLLER_LOCK_RETRY_S = 0.05
SESSION_ADMISSION_GRACE_MS = 180_000
_RETAINED_ACTIVITY = frozenset({
    "retained_running_shells", "retained_pending_resume", "retained_pending_input",
    "retained_pending_form", "retained_running_jobs", "retained_process_cleanup_unverified",
    "retained_activity_changed",
})

# Two passes (including job shutdown) and the controller lock wait must fit
# inside SESSION_HELPER_TIMEOUT_S, with time left to checkpoint and respond.
SESSION_CLEANUP_HANG_GUARD_S = 45.0
SESSION_CLEANUP_ATTEMPTS = 2
JOB_CLOSE_TIMEOUT_S = 5.0


class JobServiceIdle(RuntimeError):
    pass


def _number(value: object) -> bool:
    return type(value) in {int, float} and math.isfinite(value)


def _identifier(value: object, prefix: str) -> bool:
    return isinstance(value, str) and re.fullmatch(prefix + r"_[A-Za-z0-9_-]{1,128}", value) is not None


def _structured_error(value: object) -> dict:
    if (not isinstance(value, dict) or not {"type", "message"} <= value.keys()
            or value.keys() - {"type", "message", "status", "response", "retryAfterMs"}
            or not isinstance(value["type"], str) or not isinstance(value["message"], str)):
        raise DaemonClientError("invalid structured error")
    if "status" in value and (type(value["status"]) is not int or not 100 <= value["status"] <= 599):
        raise DaemonClientError("invalid structured error")
    if "response" in value and (not isinstance(value["response"], dict)
            or set(value["response"]) != {"body"} or not isinstance(value["response"]["body"], str)):
        raise DaemonClientError("invalid structured error")
    if "retryAfterMs" in value and (type(value["retryAfterMs"]) is not int or not 0 <= value["retryAfterMs"] <= 9007199254740991):
        raise DaemonClientError("invalid structured error")
    return value


# ``Session.Inbox.Info`` in the OpenCode 2.5.1 schema is still these four
# items, all with one envelope. Only ``user`` is input Worklink owns; the daemon
# enqueues the others itself (a finished background shell queues ``synthetic``
# to resume the session), and each means the session still has work to admit.
_INBOX_PAYLOAD_KEYS = {
    "user": ({"text"}, {"text", "files", "agents", "skills", "metadata"}),
    "synthetic": ({"text"}, {"text", "description", "metadata"}),
    "move": ({"projectID", "location"}, {"projectID", "location", "subpath"}),
}


def _inbox_payload(kind: object, payload: object) -> bool:
    if kind == "compaction":
        return payload is not None
    if kind not in _INBOX_PAYLOAD_KEYS or not isinstance(payload, dict):
        return False
    required, allowed = _INBOX_PAYLOAD_KEYS[kind]
    if not required <= payload.keys() or payload.keys() - allowed:
        return False
    return kind == "move" or isinstance(payload["text"], str)


def _message(value: object, *, session_id: str | None = None) -> dict:
    if isinstance(value, MessageMetadata) and session_id is None:
        # Only the local streaming reader can construct this projection. Validate
        # lifecycle metadata exactly as for full history, without requiring bodies.
        full = dict(value)
        if value.get("type") == "user":
            full["text"] = ""
        elif value.get("type") == "assistant":
            full["content"] = []
        _message(full)
        return value
    if (not isinstance(value, dict) or not _identifier(value.get("id"), "msg")
            or not isinstance(value.get("time"), dict) or not _number(value["time"].get("created"))
            or not isinstance(value.get("type"), str)):
        raise DaemonClientError("invalid session message")
    if session_id is not None:
        if (set(value) != {"id", "time", "type", "sessionID", "payload", "delivery"}
                or set(value["time"]) != {"created"}
                or value.get("sessionID") != session_id
                or value.get("delivery") not in {"queue", "steer"}
                or not _inbox_payload(value["type"], value.get("payload"))):
            raise DaemonClientError("invalid session inbox")
    elif value["type"] in {"user", "idle"}:
        allowed = {"id", "time", "type", "metadata"} | (
            {"text", "files", "agents", "skills"} if value["type"] == "user" else {"outcome", "error"})
        if value.keys() - allowed or set(value["time"]) != {"created"}:
            raise DaemonClientError("invalid outcome history")
    if value["type"] == "user" and session_id is None and not isinstance(value.get("text"), str):
        raise DaemonClientError("invalid user history")
    elif value["type"] == "idle" and value.get("outcome") not in {"succeeded", "failed", "interrupted"}:
        raise DaemonClientError("invalid idle history")
    elif value["type"] == "assistant":
        if not isinstance(value.get("content"), list):
            raise DaemonClientError("invalid assistant history")
        for part in value["content"]:
            if (not isinstance(part, dict) or not isinstance(part.get("type"), str)
                    or (part["type"] == "text" and not isinstance(part.get("text"), str))):
                raise DaemonClientError("invalid assistant content")
    if "error" in value:
        _structured_error(value["error"])
    return value


@dataclass(frozen=True)
class ControllerRecord:
    version: int
    operation_id: str
    issue_id: int
    attempt: int
    kind: str
    opencode_session_id: str
    launch_generation: str
    checkout_path: str
    checkout_device: int
    checkout_inode: int
    baseline_seq: int
    last_seq: int
    baseline_message_ids: list[str]
    input_id: str | None
    admission_state: str
    execution_state: str
    stop_requested: bool
    cancellation_state: str
    deadline_at_ms: int
    cleanup_error: str | None = None
    cleanup_processes: list[list[int]] = field(default_factory=list)
    operator_resume: str = "none"
    factory_run_id: str | None = None
    operator_base_sync: str = "none"
    job_down_since_ms: int = 0
    job_progress_at_ms: int = 0
    job_progress_signature: str = ""
    job_edit_signature: str = ""
    job_log_signature: str = ""
    job_service_failure: str | None = None
    operator_reattach_pending: bool = False
    release_attestation: dict | None = None
    created_at_ms: int | None = None
    initial_dispatch_at_ms: int | None = None
    resume_dispatch_at_ms: int | None = None
    resume_baseline_seq: int | None = None

    def validate(self) -> None:
        from .factory_intake import valid_run_id
        if self.factory_run_id is not None and (
            self.kind != "epic" or not valid_run_id(self.factory_run_id)
        ):
            raise ValueError("invalid factory run identity")
        if self.operator_resume not in {"none", "dispatching", "admitted"}:
            raise ValueError("invalid operator resume state")
        if type(self.operator_reattach_pending) is not bool:
            raise ValueError("invalid operator reattach state")
        if self.operator_base_sync not in {"none", "dispatching", "synced"}:
            raise ValueError("invalid operator base sync state")
        if (not isinstance(self.operation_id, str)
                or not re.fullmatch(r"[0-9a-f-]{36}", self.operation_id)
                or not isinstance(self.launch_generation, str)
                or not isinstance(self.checkout_path, str)
                or not isinstance(self.baseline_message_ids, list)):
            raise ValueError("invalid session controller binding")
        if (type(self.version) is not int or self.version != 1
                or self.kind not in {"leaf", "spawn", "epic"}
                or self.admission_state not in {"created", "dispatching", "admitted", "uncertain"}
                or self.execution_state not in {"pending", "started", "succeeded", "failed", "interrupted", "incomplete"}
                or self.cancellation_state not in {"none", "requested", "verified", "unverified"}):
            raise ValueError("invalid session controller state")
        if self.cleanup_error is not None and (not isinstance(self.cleanup_error, str)
                                                or len(self.cleanup_error.encode()) > 8192):
            raise ValueError("invalid session cleanup diagnostic")
        if self.release_attestation is not None:
            diagnostic = SessionOperationError.from_evidence(self.release_attestation)
            if (self.kind != "leaf" or self.cancellation_state != "verified"
                    or not diagnostic.operation.startswith("opencode.")):
                raise ValueError("invalid operator release attestation")
        if (not isinstance(self.cleanup_processes, list) or len(self.cleanup_processes) > 4096
                or any(not isinstance(w, list) or len(w) != 2
                       or any(type(v) is not int or v <= 0 for v in w) or w[0] <= 1
                       for w in self.cleanup_processes)):
            raise ValueError("invalid cleanup process witnesses")
        for value in (self.issue_id, self.attempt, self.checkout_inode, self.deadline_at_ms):
            if type(value) is not int or value <= 0:
                raise ValueError("invalid session controller binding")
        if self.created_at_ms is not None and (type(self.created_at_ms) is not int or self.created_at_ms <= 0):
            raise ValueError("invalid session creation time")
        if self.initial_dispatch_at_ms is not None and (
            type(self.initial_dispatch_at_ms) is not int or self.initial_dispatch_at_ms <= 0
        ):
            raise ValueError("invalid initial dispatch time")
        if self.resume_dispatch_at_ms is not None and (
            type(self.resume_dispatch_at_ms) is not int or self.resume_dispatch_at_ms <= 0
        ):
            raise ValueError("invalid resume dispatch time")
        if self.resume_baseline_seq is not None and (
            type(self.resume_baseline_seq) is not int or not 0 <= self.resume_baseline_seq <= self.last_seq
        ):
            raise ValueError("invalid resume dispatch sequence")
        for value in (self.checkout_device, self.baseline_seq, self.last_seq,
                      self.job_down_since_ms, self.job_progress_at_ms):
            if type(value) is not int or value < 0:
                raise ValueError("invalid session controller sequence")
        for signature in (self.job_progress_signature, self.job_edit_signature, self.job_log_signature):
            if (not isinstance(signature, str) or
                    (signature and re.fullmatch("[0-9a-f]{64}", signature) is None)):
                raise ValueError("invalid job progress signature")
        if self.job_service_failure is not None and (
                not isinstance(self.job_service_failure, str) or len(self.job_service_failure) > 2048):
            raise ValueError("invalid job service failure")
        if (self.last_seq < self.baseline_seq or type(self.stop_requested) is not bool
                or not Path(self.checkout_path).is_absolute()
                or not re.fullmatch(r"ses_[A-Za-z0-9_-]{1,128}", self.opencode_session_id)
                or not self.launch_generation or len(self.launch_generation) > 128
                or len(self.baseline_message_ids) > 16
                or len(set(self.baseline_message_ids)) != len(self.baseline_message_ids)):
            raise ValueError("invalid session controller identity")
        for value in [*self.baseline_message_ids, *([self.input_id] if self.input_id is not None else [])]:
            if not isinstance(value, str) or not re.fullmatch(r"msg_[A-Za-z0-9_-]{1,128}", value):
                raise ValueError("invalid session message identity")
        if ((self.admission_state == "admitted" and not self.input_id)
                 or (self.cancellation_state != "none" and not self.stop_requested)
                 or (self.stop_requested and self.cancellation_state == "none")
                 or (self.admission_state == "created" and self.input_id is not None)):
            raise ValueError("inconsistent session controller state")


def session_permissions(request: SessionRequest, *, jobs_enabled: bool = False) -> list[dict[str, str]]:
    # Native subagents inherit this ruleset (Session.create), after agent rules.
    # Headless sessions must report decisions to their caller, never open a form.
    rules = [{"action": "external_directory", "resource": "*", "effect": "deny"},
             {"action": "question", "resource": "*", "effect": "deny"}]
    if request.kind == "leaf":
        if not request.shell_allowlist or any(not rule.strip() or rule.strip() == "*" for rule in request.shell_allowlist):
            raise ValueError("leaf requires a bounded shell allowlist")
        rules.append({"action": "shell", "resource": "*", "effect": "deny"})
        rules.extend({"action": "shell", "resource": rule, "effect": "allow"} for rule in request.shell_allowlist)
        # Installed helper checks payloads against the original rules, not this
        # transport permission. Apply even to operator-managed configurations.
        if jobs_enabled:
            rules.append({"action": "shell", "resource": "worklink-job *", "effect": "allow"})
    elif request.kind == "spawn":
        rules.append({"action": "shell", "resource": "*", "effect": "allow"})
    elif request.kind == "epic":
        rules.extend({"action": "read", "resource": rule, "effect": "deny"}
                     for rule in (".env", "**/.env", "**/.env.*"))
    else:
        raise ValueError("invalid session kind")
    return rules


class SessionController:
    def __init__(self, client: OpenCodeDaemonClient, path: Path, record: ControllerRecord) -> None:
        record.validate()
        self.client = client
        self.path = path
        self._record_path = path
        self._retired = False
        self.record = record
        self._lock = asyncio.Lock()
        self.sensitive_values: tuple[str, ...] = ()
        self._cancelling = False
        self._cleanup_operation = "session_cancel"
        self.cancellation_error: SessionOperationError | None = None
        self._shells: list[dict] = []
        self._cleanup_shell_ids: set[str] | None = None
        self._cleanup_event_at_ms: int | float | None = None
        self._verified_empty_session = False

    async def _cleanup_call(self, operation: str, call):
        self._cleanup_operation = operation
        try:
            return await call
        except (DaemonClientError, TimeoutError):
            raise
        except (OSError, RuntimeError, ValueError) as exc:
            if self._cancelling and self._cleanup_operation == operation:
                raise self._cleanup_diagnostic(exc) from None
            raise

    def _cleanup_diagnostic(self, exc: Exception, *, message: str | None = None) -> SessionOperationError:
        return SessionOperationError.from_exception(
            self._cleanup_operation, exc, message=self._redacted(message or str(exc), 1024),
        )

    async def _bounded(self, operation):
        if self._cancelling:
            return await operation
        remaining = (self.record.deadline_at_ms - time.time() * 1000) / 1000
        if remaining <= 0:
            operation.close()
            raise TimeoutError("session deadline exceeded")
        async with asyncio.timeout(remaining):
            result = await operation
        if time.time() * 1000 >= self.record.deadline_at_ms:
            raise TimeoutError("session deadline exceeded")
        return result

    async def _publish_epic_deadline(self) -> None:
        note = render_session_deadline(self.record.deadline_at_ms, now_s=time.time())
        try:
            await self._bounded(self.client.set_worklink_deadline(self.record.opencode_session_id, note))
        except (DaemonClientError, TimeoutError):
            log.warning("Could not display Worklink factory deadline for issue %s", self.record.issue_id)

    def _error(self, raw: dict) -> SessionError:
        raw = _structured_error(raw)
        retry = raw.get("retryAfterMs")
        return SessionError(self._redacted(raw["type"], 128), self._redacted(raw["message"], 2048),
                            self._redacted(raw.get("response", {}).get("body", ""), 8192),
                            retry if type(retry) is int and 0 < retry <= 8 * 86400000 else None)

    async def _inbox(self) -> list[dict]:
        response = await self._bounded(self.client.inbox(self.record.opencode_session_id))
        if not isinstance(response, dict) or not isinstance(response.get("data"), list):
            raise DaemonClientError("invalid session inbox")
        items = [_message(item, session_id=self.record.opencode_session_id) for item in response["data"]]
        if len({item["id"] for item in items}) != len(items):
            raise DaemonClientError("duplicate inbox identity")
        return items

    def _redacted(self, value: str, bound: int) -> str:
        from mimir.redaction import redact_text

        for material in sorted(self.sensitive_values, key=len, reverse=True):
            if material:
                value = value.replace(material, "<redacted>")
        return redact_text(value).encode("utf-8")[:bound].decode("utf-8", "ignore")

    def _persist(self, **changes: object) -> None:
        from .daemon_service import atomic_json

        self._cleanup_operation = "controller_checkpoint"
        record = replace(self.record, **changes)
        record.validate()
        raw = json.dumps(asdict(record), allow_nan=False).encode()
        if len(raw) > 16384:
            raise ValueError("session controller exceeds size limit")
        atomic_json(self._record_path, asdict(record), uid=os.geteuid(), gid=os.getegid(), mode=0o600)
        self.record = record

    @classmethod
    def recover(cls, client: OpenCodeDaemonClient, path: Path, *, generation: str, checkout: Path) -> SessionController:
        from .daemon_service import read_json

        record = ControllerRecord(**read_json(path, uid=os.geteuid(), mode=0o600))
        controller = cls(client, path, record)
        controller.check_binding(generation, checkout)
        return controller

    def check_binding(self, generation: str, checkout: Path) -> None:
        info = checkout.stat()
        if (not checkout.is_absolute() or checkout.resolve() != checkout
                or generation != self.record.launch_generation
                or str(checkout) != self.record.checkout_path
                or (info.st_dev, info.st_ino) != (self.record.checkout_device, self.record.checkout_inode)):
            raise ValueError("session checkout or generation mismatch")

    @classmethod
    def recover_owned(cls, client: OpenCodeDaemonClient, path: Path, *, session_id: str,
                      generation: str, checkout: Path) -> SessionController:
        """Resolve the current controller or its durable verified retirement."""
        if not isinstance(session_id, str) or re.fullmatch(r"ses_[A-Za-z0-9_-]{1,128}", session_id) is None:
            raise ValueError("invalid session identity")
        retired_path = path.with_name(f"{path.stem}.{session_id}.retired.json")
        try:
            controller = cls.recover(client, retired_path, generation=generation, checkout=checkout)
        except FileNotFoundError:
            controller = cls.recover(client, path, generation=generation, checkout=checkout)
            if controller.record.opencode_session_id != session_id:
                raise ValueError("session ownership mismatch")
            return controller
        if controller.record.opencode_session_id != session_id or controller.record.cancellation_state != "verified":
            raise ValueError("invalid session retirement witness")
        controller._retired = True
        controller.path = path
        return controller

    @classmethod
    async def create(cls, client: OpenCodeDaemonClient, path: Path, *, request: SessionRequest,
                     issue_id: int, attempt: int, generation: str, checkout: Path,
                     environment: dict[str, str], timeout_s: int, tmpdir: Path | None = None) -> SessionController:
        if not checkout.is_absolute() or checkout.resolve() != checkout or not checkout.is_dir():
            raise ValueError("session requires a verified absolute checkout")
        if type(timeout_s) is not int or timeout_s <= 0 or path.exists():
            raise ValueError("invalid session operation")
        from .factory_intake import bound_source_item, feature_request_matches
        if request.kind == "epic" and not feature_request_matches(
            request.text, issue_id, environment.get("MIMIR_WORK_ITEM_JSON")
        ):
            raise ValueError("invalid feature command")
        environment = dict(environment)
        factory_run_id = None
        if request.kind == "epic":
            item = json.loads(environment.get("MIMIR_WORK_ITEM_JSON", "{}"))
            factory_run_id = item.get("run_id") or f"chainlink-{issue_id}"
            if bound_source_item(item, issue_id) and item.get("source_unresolved") is True:
                # No source payload exists. Do not let a passthrough-first
                # resolver mistake the triaged copy for successful resolution.
                environment.pop("MIMIR_WORK_ITEM_JSON", None)
        model_spec = f"{request.model['providerID']}/{request.model['id']}"
        if "variant" in request.model:
            model_spec += "#" + request.model["variant"]
        environment.update(MIMIR_MODEL_SPEC=model_spec, MIMIR_SPAWN_DEPTH=str(request.spawn_depth),
                           MIMIR_WORKLINK_GATE="1")
        info = checkout.stat()
        deadline = int(time.time() * 1000) + timeout_s * 1000
        async with asyncio.timeout(timeout_s):
            response = await client.create_session(directory=str(checkout), model=request.model,
                                                   permissions=session_permissions(
                                                       request, jobs_enabled="HOME" in environment),
                                                   **({"agent": request.agent} if request.agent is not None else {}))
        sid = response["data"]["id"]
        record = ControllerRecord(1, str(uuid.uuid4()), issue_id, attempt, request.kind, sid,
                                  generation, str(checkout), info.st_dev, info.st_ino, 0, 0, [],
                                  None, "created", "pending", False, "none",
                                   deadline)
        record = replace(record, factory_run_id=factory_run_id, created_at_ms=int(time.time() * 1000))
        controller = cls(client, path, record)
        controller.sensitive_values = tuple(environment[k] for k in ("GH_TOKEN", "GITHUB_TOKEN") if k in environment)
        controller._persist()
        if tmpdir is not None:
            tmpdir.mkdir(mode=0o700, exist_ok=True)
        try:
            await controller._read_log(baseline=True)
            messages = await controller._messages()
            inbox = await controller._inbox()
            if len(messages) > 16 or inbox or any(m.get("type") == "user" for m in messages) or controller.record.execution_state != "pending":
                raise DaemonClientError("session is not fresh")
            controller._persist(baseline_message_ids=[m["id"] for m in messages])
            # A job service requires the executor's private session home. Small
            # protocol-only clients without a home do not expose this facility.
            if request.kind == "leaf" and "HOME" in environment:
                from .jobs import start_service
                # start_service already enforces this deadline from before
                # spawn, and owns timeout diagnostics and child cleanup.
                environment.update(await start_service(
                    path, sid, policy=list(request.shell_allowlist), checkout=checkout,
                    environment=environment, deadline_ms=deadline, configured_steps=request.configured_job_steps,
                ))
            await controller._bounded(client.set_environment(sid, environment))
        except DaemonClientError as exc:
            if exc.transport_timeout:
                raise
            if controller.record.execution_state == "pending":
                controller._persist(execution_state="incomplete")
            return controller
        try:
            text = request.text
            if request.kind == "epic":
                await controller._publish_epic_deadline()
            elif request.kind == "leaf":
                note = render_session_deadline(deadline, now_s=time.time())
                if SOCKET_ENV in environment:
                    note += (
                        " This is the daemon ceiling. Plan around the base builder budget; "
                        "the controller only credits time actually spent waiting for a heavy-job lease."
                    )
                if "HOME" in environment:
                    shell_timeout_ms = int((MAX_WAIT_S + SHELL_WAIT_MARGIN_S) * 1000)
                    note += (
                        f"\nFor `worklink-job wait <id>`, use a foreground shell call with "
                        f"the shell tool's `timeout` set to {shell_timeout_ms} milliseconds "
                        "(not a command-line argument)."
                    )
                text = f"{note}\n\n{text}"
            controller._persist(admission_state="dispatching", initial_dispatch_at_ms=int(time.time() * 1000))
            if request.kind == "epic":
                await controller._bounded(client.command(sid, name="feature", text=text))
            else:
                admitted = await controller._bounded(client.prompt(sid, text, resume=True))
                _message(admitted["data"], session_id=sid)
                controller._persist(input_id=admitted["data"]["id"], admission_state="admitted")
        except TimeoutError:
            controller._persist(admission_state="uncertain")
            raise
        except DaemonClientError as exc:
            controller._persist(admission_state="uncertain", **(
                {"execution_state": "incomplete"} if exc.status == 401 and request.kind == "spawn" else {}
            ))
            if exc.transport_timeout:
                raise
        return controller

    async def _messages(self, session_id: str | None = None, *, metadata_only: bool = False) -> list[dict]:
        messages = []
        cursor = None
        cursors = set()
        size = 0
        pages = 0
        limit = 100
        while True:
            try:
                page = await self._bounded(self.client.messages(session_id or self.record.opencode_session_id, cursor=cursor,
                                                  order="asc" if cursor is None else None, limit=limit,
                                                  **({"metadata_only": True} if metadata_only else {})))
            except DaemonClientError as exc:
                # A real build's history exceeds the client's per-response bound
                # long before 100 messages (tool output is large). Cursors are
                # positions, not page offsets, so re-read the same position with a
                # narrower page. The transport projects an oversized single
                # message, retaining lifecycle fields and a truncation witness.
                if exc.reason != "item too large" or limit == 1:
                    raise
                limit = max(1, limit // 4)
                continue
            if (not isinstance(page, dict) or not isinstance(page.get("data"), list)
                    or not isinstance(page.get("cursor"), dict)
                    or set(page["cursor"]) != {"previous", "next"}
                    or any(v is not None and (not isinstance(v, str) or len(v.encode()) > 4096)
                           for v in page["cursor"].values())):
                raise DaemonClientError("invalid message page")
            items = [_message(item) for item in page["data"]]
            messages.extend(items)
            if self._cancelling and items:
                # The follow stream may supply only a watermark. Use the
                # timestamps from the durable history we've actually read.
                self._cleanup_event_at_ms = max(
                    self._cleanup_event_at_ms or 0, max(item["time"]["created"] for item in items),
                )
            if len({item["id"] for item in messages}) != len(messages):
                raise DaemonClientError("duplicate history identity")
            pages += 1
            size += getattr(page, "bytes_read", len(json.dumps(page).encode()))
            if len(messages) > 4096 or size > MAX_HISTORY_BYTES or pages > 4096:
                raise DaemonClientError("session history exceeds bound")
            next_cursor = page["cursor"].get("next")
            if next_cursor is None:
                return messages
            if next_cursor in cursors:
                raise DaemonClientError("repeated message cursor")
            cursors.add(next_cursor)
            cursor = next_cursor

    async def _read_log(self, *, baseline: bool = False) -> None:
        """Advance the durable sequence watermark; never a source of execution state.

        OpenCode 2.5.1's credential-free queued-input probe still returns only its ``log.synced``
        watermark. The historical 2.2.7 live-provider capture also omitted every
        ``session.execution.*`` event on follow and replay (see
        ``tests/fixtures/worklink/opencode_2_2_7/session-lifecycle.json``). Execution
        state therefore comes from the durable message history alone (see
        ``_execution_state``). Any event a daemon does deliver must still belong to
        this session, but it cannot change the observed outcome.
        """
        sid = self.record.opencode_session_id
        cursor = self.record.last_seq
        stream = self.client.log(sid, after=cursor, follow=True)
        try:
            while True:
                try:
                    frame = await self._bounded(anext(stream))
                except StopAsyncIteration:
                    break
                event = frame.data
                if not isinstance(event, dict):
                    raise DaemonClientError("invalid session log item")
                if event.get("type") == "log.synced":
                    if (set(event) != {"type", "aggregateID", "seq"}
                            or event.get("aggregateID") != sid or type(event.get("seq")) is not int
                            or not cursor <= event["seq"] <= 9007199254740991):
                        raise DaemonClientError("invalid log watermark")
                    if baseline:
                        self._persist(baseline_seq=event["seq"], last_seq=event["seq"])
                    elif event["seq"] > self.record.last_seq:
                        self._persist(last_seq=event["seq"])
                    return
                durable = event.get("durable")
                data = event.get("data")
                if (not isinstance(durable, dict) or not isinstance(data, dict)
                        or durable.get("aggregateID") != sid or data.get("sessionID") != sid):
                    raise DaemonClientError("foreign session event")
                created = event.get("created")
                if self._cancelling and type(created) in {int, float} and 0 <= created <= 253402300799999:
                    self._cleanup_event_at_ms = max(self._cleanup_event_at_ms or 0, created)
        finally:
            await stream.aclose()
        raise DaemonClientError("missing log watermark")

    async def _owned_shells(self) -> list[dict]:
        """This session's own background shells that are still running.

        OpenCode 2 ends a turn (``idle``) while a shell the agent started in the
        background keeps running; when it completes, a ``synthetic`` message
        resumes the session. Until every owned shell has finished, ``idle`` is not
        quiescence (2026-11-16: #2149 and #2151 were stopped mid-resume).
        """
        shells = await self.client.running_shells(self.record.checkout_path)
        return [shell for shell in shells
                if shell.get("metadata", {}).get("sessionID") == self.record.opencode_session_id]

    async def tree_activity(self) -> dict:
        """Read durable activity for the owned driver and its entire descendant tree.

        Do not use execution state, log delivery, or controller-file mtimes as a
        heartbeat. A pending human form (including the question tool) blocks the
        tree: its creation/update must not buy another idle window (#2164).
        This read neither answers forms nor changes session state.
        """
        root = self.record.opencode_session_id
        sessions = await self._bounded(self.client.session_tree(root))
        seen: set[str] = set()
        directories: set[str] = set()
        latest = -1
        source = root
        pending_form = False
        for session in sessions:
            sid = session.get("id")
            updated = session.get("time", {}).get("updated")
            directory = session.get("location", {}).get("directory")
            if (not _identifier(sid, "ses") or sid in seen
                    or not _number(updated) or not 0 <= updated <= 253402300799999
                    or not isinstance(directory, str) or not Path(directory).is_absolute()):
                raise DaemonClientError("invalid session activity")
            seen.add(sid)
            directories.add(directory)
            if updated > latest:
                latest, source = updated, sid
            pending_form = bool(await self._bounded(self.client.pending_forms(sid))) or pending_form
        # The driver owns a lifetime lock-refresh shell. It is not work and
        # must not disable the idle watchdog; only descendant specialists'
        # running shells are activity. Ownership is metadata, not command text.
        specialists = seen - {root}
        running_shell = False
        for directory in sorted(directories):
            shells = await self._bounded(self.client.running_shells(directory))
            running_shell |= any(shell.get("metadata", {}).get("sessionID") in specialists for shell in shells)
        return {"opencode_session_id": root, "last_activity_at_ms": latest,
                "last_activity_session_id": source, "pending_form": pending_form,
                "running_shell": running_shell}

    async def _tree_shells(self, tree: list[dict]) -> list[tuple[dict, str]]:
        """List at current and historical locations, but authorize by session ID only."""
        owners = {session["id"] for session in tree}
        locations = {self.record.checkout_path}

        def location(value: object) -> None:
            directory = value.get("directory") if isinstance(value, dict) else None
            if not isinstance(directory, str) or not directory.startswith("/") or "\x00" in directory:
                raise DaemonClientError("invalid session location")
            locations.add(directory)

        for session in tree:
            location(session.get("location"))
            for message in await self._cleanup_call(
                "opencode.messages", self._messages(session["id"], metadata_only=True),
            ):
                if message["type"] == "location-switched":
                    location(message.get("location"))
                    if message.get("previous") is not None:
                        previous = message["previous"]
                        location(previous.get("location") if isinstance(previous, dict) else None)
        shells = []
        for directory in sorted(locations):
            for shell in await self._cleanup_call("opencode.running_shells", self.client.running_shells(directory)):
                if shell.get("metadata", {}).get("sessionID") in owners:
                    shells.append((shell, directory))
        return shells

    async def _cancel_epic_shells(self) -> bool:
        """Stop producers before shells; a DELETE acknowledgment is not proof of exit."""
        from .daemon_processes import terminate_descendants

        sid = self.record.opencode_session_id
        tree = await self._cleanup_call("opencode.session_tree", self.client.session_tree(sid))
        # Interrupt can itself stop a shell. Capture lineage before either
        # interrupt or DELETE, then persist before any destructive operation.
        await self._snapshot_shell_processes(await self._tree_shells(tree))
        await self._interrupt_tree(tree)
        shells = await self._tree_shells(tree)
        await self._snapshot_shell_processes(shells)
        self._record_remaining_shells(shells)
        for shell, directory in shells:
            try:
                await self._cleanup_call("opencode.delete_shell", self.client.delete_shell(shell["id"], directory))
            except DaemonClientError:
                # Still try the other shells, then report the fresh witness below.
                pass
        fresh_tree = await self._cleanup_call("opencode.session_tree", self.client.session_tree(sid))
        # Killing a shell can itself queue a synthetic resume. Settle those
        # deliveries AFTER deletion too, before taking the final shell witness.
        await self._snapshot_shell_processes(await self._tree_shells(fresh_tree))
        await self._interrupt_tree(fresh_tree)
        self._cleanup_operation = "session_process_reap"
        survivors = await terminate_descendants(self.record.cleanup_processes)
        self._persist(cleanup_processes=survivors)
        final_tree = await self._cleanup_call("opencode.session_tree", self.client.session_tree(sid))
        remaining = await self._tree_shells(final_tree)
        self._record_remaining_shells(remaining)
        return not survivors and not remaining and {s["id"] for s in tree} == {s["id"] for s in fresh_tree} == {s["id"] for s in final_tree}

    async def _snapshot_shell_processes(self, shells: list[tuple[dict, str]]) -> None:
        from .daemon_processes import snapshot_descendants

        witnesses = {tuple(w) for w in self.record.cleanup_processes}
        for shell, _ in shells:
            witnesses.update(tuple(w) for w in snapshot_descendants(shell.get("pid")))
        self._persist(cleanup_processes=[list(w) for w in sorted(witnesses)])
        self._record_remaining_shells(shells)

    async def _interrupt_tree(self, tree: list[dict]) -> None:
        for session in tree:
            if session["id"] != self.record.opencode_session_id:
                # Child input and shell completion resumes must not restart writers.
                inbox = await self._cleanup_call("opencode.inbox", self.client.inbox(session["id"]))
                for item in inbox["data"]:
                    _message(item, session_id=session["id"])
                    await self._cleanup_call(
                        "opencode.delete_inbox", self.client.delete_inbox(session["id"], item["id"]),
                    )
            # A queued delivery can win the DELETE race; interrupt after draining.
            await self._cleanup_call("opencode.interrupt", self.client.interrupt(session["id"]))

    def _record_remaining_shells(self, shells: list[tuple[dict, str]]) -> None:
        self._cleanup_shell_ids = {shell["id"] for shell, _ in shells}
        detail = ", ".join([*(f"{shell['id']} ({shell['metadata']['sessionID']})" for shell, _ in shells),
                            *(f"PID {pid} (start {ticks})" for pid, ticks in self.record.cleanup_processes)])
        self._persist(cleanup_error=self._redacted("session tree cleanup incomplete: " + detail, 8192)
                      if detail else None)

    def _execution_state(self, messages: list[dict], inbox: list[dict], shells: list[dict] = (),
                         *, stable: bool = True) -> str:
        """Derive the owned input's state from durable history.

        The single admitted ``user`` message opens the execution; a trailing
        ``idle`` message closes it with its ``outcome``. Callers read the inbox
        before history, so an input absent from both was removed, not in flight.
        """
        input_id = self.record.input_id
        if input_id is None:
            return "incomplete" if self.record.execution_state == "incomplete" else "pending"
        history = [m for m in messages if m["id"] not in self.record.baseline_message_ids]
        admitted = next((i for i, m in enumerate(history)
                         if m["id"] == input_id and m.get("type") == "user"), None)
        if admitted is None:
            if any(item["id"] == input_id for item in inbox):
                return "pending"
            return "interrupted" if self.record.stop_requested else "incomplete"
        after = history[admitted + 1:]
        # A daemon-queued item (a finished shell's ``synthetic`` resume, a
        # compaction, a move) has not been admitted yet: the session will run again.
        daemon_pending = any(item["type"] != "user" for item in inbox)
        if after and after[-1].get("type") == "idle" and not shells and not daemon_pending and stable:
            return after[-1]["outcome"]
        return "started"

    async def _refresh(self, *, small_cap_steps: dict[str, float] | None = None) -> tuple[list[dict], list[dict]]:
        # Once a leaf's input is admitted, the log watermark is not used in
        # cancellation's proof. An unavailable follow stream must not prevent
        # interrupting it. Keep the watermark check for the fresh-session case.
        if not (self._cancelling and self.record.kind == "leaf" and self.record.input_id):
            await self._cleanup_call("opencode.log", self._read_log())
        inbox = await self._cleanup_call("opencode.inbox", self._inbox())
        messages = await self._cleanup_call("opencode.messages", self._messages(metadata_only=self._cancelling))
        self._shells = await self._cleanup_call("opencode.running_shells", self._bounded(self._owned_shells()))
        if self._cancelling:
            shell_ids = {shell["id"] for shell in self._shells}
            if self.record.kind == "epic":
                shell_ids.update(self._cleanup_shell_ids or ())
            self._cleanup_shell_ids = shell_ids
        stable = True
        if not self._shells and messages and messages[-1].get("type") == "idle":
            # The history was read before the shell listing. A shell can finish and
            # resume the session in between, so take a fresh history witness after
            # observing that no shell is left, and accept a terminal idle only if it
            # is the same idle on both sides of that observation. A resumed turn can
            # start another background shell and reach a *new* idle before the
            # re-read; the earlier empty listing says nothing about that shell.
            # The inbox snapshot above predates that listing too: a shell that finishes
            # between them queues its ``synthetic`` resume where only a fresh inbox
            # read sees it. Read inbox before history, so a resume admitted in
            # between still shows up after the idle.
            witnessed = messages[-1]["id"]
            inbox = await self._cleanup_call("opencode.inbox", self._inbox())
            messages = await self._cleanup_call("opencode.messages", self._messages(metadata_only=self._cancelling))
            stable = bool(messages) and messages[-1].get("id") == witnessed
        users = {m["id"] for m in [*messages, *inbox] if m.get("type") == "user"
                 and m["id"] not in self.record.baseline_message_ids}
        if len(users) > 1 or (self.record.input_id and users and users != {self.record.input_id}):
            raise DaemonClientError("ambiguous session admission")
        if users and self.record.admission_state == "created":
            raise DaemonClientError("unowned input in fresh session")
        if users and not self.record.input_id:
            self._persist(input_id=next(iter(users)), admission_state="admitted",
                          # Dispatch has already consumed this resume; a later one is a new request.
                          operator_resume="none" if self.record.operator_resume == "dispatching"
                          else self.record.operator_resume)
        jobs_active = False
        if not self._cancelling:
            from .jobs import session_jobs
            try:
                jobs_active = await session_jobs(self.path, self.record.opencode_session_id,
                                                  require_live=not self.record.stop_requested,
                                                  small_cap_steps=small_cap_steps)
            except (OSError, RuntimeError) as exc:
                await self._job_service_watchdog(messages, exc)
                jobs_active = True
            else:
                if self.record.job_down_since_ms:
                    self._persist(job_down_since_ms=0, job_progress_at_ms=0,
                                  job_progress_signature="", job_edit_signature="", job_log_signature="")
        state = self._execution_state(messages, inbox, self._shells, stable=stable and not jobs_active)
        if state != self.record.execution_state:
            self._persist(execution_state=state)
        return messages, inbox

    async def _job_service_watchdog(self, messages: list[dict], cause: Exception) -> None:
        from .job_watchdog import IDLE_WINDOW_MS, edit_fingerprint
        from .jobs import reference_path
        from .daemon_service import read_json

        now = int(time.time() * 1000)
        reference_file = reference_path(self.path, self.record.opencode_session_id)
        excluded = {self.path, self._record_path, reference_file}
        logs = ""
        try:
            reference = read_json(reference_file, uid=os.geteuid(), mode=0o600)
            excluded.add(Path(reference["finished"]).parent.parent)
            logs = await asyncio.to_thread(edit_fingerprint, Path(reference["finished"]).parent,
                                           {Path(reference["finished"])})
        except FileNotFoundError:
            pass
        edits = await asyncio.to_thread(edit_fingerprint, Path(self.record.checkout_path), excluded)
        tools = [part for message in messages if message.get("type") == "assistant"
                 for part in message.get("content", []) if part.get("type") == "tool"]
        tools.extend({"id": message["id"], "sha256": message.sha256}
                     for message in messages if isinstance(message, MessageMetadata))
        signature = hashlib.sha256(json.dumps(tools, sort_keys=True).encode()).hexdigest()
        if not self.record.job_down_since_ms:
            self._persist(job_down_since_ms=now, job_progress_at_ms=now,
                          job_progress_signature=signature, job_edit_signature=edits,
                          job_log_signature=logs)
        elif (signature != self.record.job_progress_signature or
              (edits and edits != self.record.job_edit_signature) or
              (logs and logs != self.record.job_log_signature)):
            self._persist(job_progress_at_ms=now, job_progress_signature=signature,
                          job_edit_signature=edits or self.record.job_edit_signature,
                          job_log_signature=logs or self.record.job_log_signature)
        elif now - self.record.job_progress_at_ms >= IDLE_WINDOW_MS:
            reason = (
                f"Job service down; {self._redacted(str(cause), 512)}; "
                f"no tool, job-log or checkout progress for {IDLE_WINDOW_MS // 1000}s; "
                "failing attempt; retain checkout and preserve unpublished work")
            self._persist(job_service_failure=reason)
            raise JobServiceIdle(reason)

    async def observe(self, *, stdout_limit: int = 64 * 1024 * 1024, tmpdir: Path | None = None) -> SessionOutcome:
        try:
            if self.record.job_service_failure is not None:
                raise JobServiceIdle(self.record.job_service_failure)
            outcome = await self._bounded(self._observe(stdout_limit=stdout_limit, tmpdir=tmpdir))
        except TimeoutError:
            await self.cancel()
            outcome = SessionOutcome(self.record.opencode_session_id, "incomplete", self.record.cancellation_state,
                                     SessionError("timeout", "Worklink daemon session deadline exceeded"))
        except JobServiceIdle as exc:
            await self.cancel()
            outcome = SessionOutcome(self.record.opencode_session_id, "incomplete", self.record.cancellation_state,
                                     SessionError("job_service_idle", str(exc)))
        if self.record.kind == "leaf":
            from .builder_reports import observe_reports

            outcome = replace(outcome, builder_reports=observe_reports(
                self.path.with_suffix(".home"), self._redacted))
        return outcome

    async def _pending_question(self) -> SessionError | None:
        """Read-only backstop for old sessions or a daemon permission regression.

        Forms belong to sessions, not just the observed driver. Walk every depth,
        including archived children; never grant, cancel, or answer a form here.
        """
        for session in await self._bounded(self.client.session_tree(self.record.opencode_session_id)):
            sid = session["id"]
            forms = await self._bounded(self.client.forms(sid))
            for form in forms:
                if form.get("metadata", {}).get("kind") == "question":
                    # Reserve space for both title and text in the operator-facing
                    # message (backend summaries omit error.body).
                    text = "\n".join(field.get("description", "") for field in form["fields"])
                    return SessionError(
                        "pending_question",
                        self._redacted(f"OpenCode session {sid} has a pending question ({form['id']}): "
                                       + self._redacted(form["title"], 512) + "\n"
                                       + self._redacted(text, 1024), 2048),
                        self._redacted(text, 8192),
                    )
        return None

    async def _observe(self, *, stdout_limit: int, tmpdir: Path | None) -> SessionOutcome:
        async with self._lock:
            try:
                retired = await self._retire_missing_initial_dispatch(tmpdir)
            except (OSError, RuntimeError, ValueError) as exc:
                # A failed call proves nothing about the input. Let the next poll
                # repeat the proof, but report a failure that outlasts another grace.
                if int(time.time() * 1000) - (self.record.initial_dispatch_at_ms or 0) >= 2 * SESSION_ADMISSION_GRACE_MS:
                    raise
                log.warning("OpenCode session admission check failed; retrying on the next poll: %s",
                            self._redacted(str(exc), 512))
                return SessionOutcome(self.record.opencode_session_id, "pending", self.record.cancellation_state)
            if retired:
                error = SessionError(
                    "session_not_admitted", f"OpenCode {self.record.kind} session never admitted its first input",
                )
                return SessionOutcome(self.record.opencode_session_id, "not_admitted", "verified", error)
            if (self.record.kind == "leaf" and self.record.admission_state == "created"
                    and self.record.execution_state == "pending" and not self.record.stop_requested):
                # The helper holds the attempt lock. A record still in `created`
                # has no owned input and no concurrent create can dispatch it. Check
                # before daemon reads; cleanup separately verifies quiescence.
                now = int(time.time() * 1000)
                created_at_ms = self.record.created_at_ms
                if created_at_ms is None:
                    # Legacy records start the grace period on first observation.
                    created_at_ms = now
                    self._persist(created_at_ms=created_at_ms)
                elapsed_ms = now - created_at_ms
                if elapsed_ms >= SESSION_ADMISSION_GRACE_MS:
                    error = SessionError(
                        "session_not_admitted",
                        f"OpenCode leaf session never admitted after {elapsed_ms / 1000:.3f}s "
                        f"(admission_state=created, execution_state=pending, "
                        f"last_seq={self.record.last_seq}, input_id=None)",
                    )
                    return SessionOutcome(self.record.opencode_session_id, "not_admitted",
                                          self.record.cancellation_state, error)
            question = await self._pending_question()
            if question is not None:
                # Incomplete is already operator-visible through the supervisor's
                # error path. Do not persist a terminal state: the tool is waiting,
                # not quiescent, and cleanup still needs its normal witnesses.
                return SessionOutcome(self.record.opencode_session_id, "incomplete",
                                      self.record.cancellation_state, question)
            small_cap_steps: dict[str, float] = {}
            messages, _ = await self._refresh(small_cap_steps=small_cap_steps)
            state = self.record.execution_state
            error = None
            if state == "failed":
                terminal = messages[-1]
                error = (self._error(terminal["error"]) if isinstance(terminal.get("error"), dict)
                         else SessionError("backend_error", "OpenCode reported a failed execution without detail"))
            elif state == "incomplete":
                error = SessionError("backend_error", "OpenCode session protocol witness incomplete")
            chunks = []
            size = 0
            overflow = False
            for message in messages:
                if isinstance(message, MessageMetadata):
                    marker = (f"[message {message['id']} truncated: size={message.size} "
                              f"sha256={message.sha256}]")
                    size += len(marker.encode()) + (1 if chunks else 0)
                    if size > stdout_limit:
                        overflow = True
                        break
                    chunks.append(marker)
                    continue
                if message.get("type") != "assistant":
                    continue
                for part in message.get("content", []):
                    if part.get("type") != "text" or not isinstance(part.get("text"), str):
                        continue
                    raw = self._redacted(part["text"], 1024 * 1024)
                    size += len(raw.encode()) + (1 if chunks else 0)
                    if size > stdout_limit:
                        overflow = True
                        break
                    chunks.append(raw)
                if overflow:
                    break
            if state != "succeeded" or self.record.kind != "leaf":
                small_cap_steps.clear()
            return SessionOutcome(self.record.opencode_session_id, state, self.record.cancellation_state,
                                  error, "\n".join(chunks), overflow, small_cap_steps=small_cap_steps)

    def _failed_cancellation(self, error: SessionOperationError) -> bool:
        self.cancellation_error = error
        context = self.record.cleanup_error or self.record.job_service_failure
        detail = f"session cleanup incomplete: {error}"
        if context:
            detail += f"; {context}"
        self._persist(cancellation_state="unverified", cleanup_error=self._redacted(detail, 8192))
        return False

    def _finish_cancellation(self, error: SessionOperationError | None) -> bool:
        if error is not None:
            return self._failed_cancellation(error)
        self._persist(cancellation_state="verified", cleanup_error=None)
        return True

    async def _close_session_jobs(self, timeout_s: float) -> SessionOperationError | None:
        from .jobs import require_jobs_closed, session_jobs

        sid = self.record.opencode_session_id
        # A job exit can queue another turn. Check the local witness before
        # taking the daemon snapshot, even if the close reply was lost.
        self._cleanup_operation = "jobs.close"
        try:
            async with asyncio.timeout(timeout_s):
                await session_jobs(self.path, sid, close=True)
        except (OSError, RuntimeError, ValueError):
            pass
        self._cleanup_operation = "jobs.verify_closed"
        try:
            require_jobs_closed(self.path, sid, require_reference=False)
        except (OSError, RuntimeError, ValueError) as exc:
            return self._cleanup_diagnostic(exc)
        return None

    def _is_unresolved_initial_dispatch(self) -> bool:
        # The attempt lock excludes the initial sender, so a retained
        # dispatching record is abandoned just like an uncertain send.
        return (
            self.record.kind in {"leaf", "epic"}
            and self.record.admission_state in {"uncertain", "dispatching"}
            and self.record.input_id is None and not self.record.baseline_message_ids
            and self.record.operator_resume == "none"
        )

    def _dispatch_grace_elapsed(self, field_name: str) -> bool:
        now = int(time.time() * 1000)
        dispatched_at_ms = getattr(self.record, field_name)
        if dispatched_at_ms is None:
            # Legacy checkpoints have no send time. Start the grace period
            # on first recovery, even if the daemon is currently unreachable.
            self._persist(**{field_name: now})
            return False
        return now - dispatched_at_ms >= SESSION_ADMISSION_GRACE_MS

    async def _retire_missing_initial_dispatch(self, tmpdir: Path | None) -> bool:
        from mimir._rmtree import rmtree_missing_ok

        def remove_home() -> None:
            # Retirement is already durable: a leftover directory must not turn
            # a proven missing admission into a failed attempt.
            try:
                rmtree_missing_ok(self.path.with_suffix(".home"), make_writable=True)
            except OSError as exc:
                log.warning("cannot remove the home of a retired OpenCode session: %s", self._redacted(str(exc), 512))

        if not (self._is_unresolved_initial_dispatch()
                and self.record.last_seq == self.record.baseline_seq
                and self.record.execution_state in {"pending", "incomplete"}):
            return False
        if self._retired:
            # Recover an observation reply lost after durable retirement, and
            # finish its cleanup unless a replacement already owns this HOME.
            if not self.path.exists():
                remove_home()
            return True
        if not self._dispatch_grace_elapsed("initial_dispatch_at_ms"):
            return False
        sid = self.record.opencode_session_id
        exists = await self._cleanup_call("opencode.session_exists", self.client.session_exists(sid))
        if exists:
            if not await self._dispatch_quiescent(initial=True):
                return False
            # Remove the destination of a delayed send. Until that succeeds the
            # send can still arrive, so leave the job relay open and the record
            # without a stop request: the session must remain usable.
            await self._delete_empty_session()
        elif (self.record.cleanup_processes
              or await self._cleanup_call("opencode.running_shells", self._owned_shells())):
            return False
        job_error = await self._close_session_jobs(JOB_CLOSE_TIMEOUT_S)
        if job_error is not None:
            raise job_error
        self._persist(stop_requested=True, cancellation_state="verified", cleanup_error=None)
        self._retire(tmpdir)
        # The job shutdown marker lives under HOME. Keep it through retirement
        # and remove the home while the attempt lock still excludes a replacement.
        remove_home()
        return True

    def _is_unresolved_resume(self) -> bool:
        return (self.record.kind == "epic" and self.record.operator_resume == "dispatching"
                and self.record.admission_state == "dispatching" and self.record.input_id is None)

    async def _dispatch_quiescent(self, *, initial: bool = False) -> bool:
        try:
            return await self.quiescence(initial_dispatch=initial, resume_dispatch=not initial) is None
        except DaemonClientError as exc:
            if exc.reason not in _RETAINED_ACTIVITY:
                raise
            return False

    async def _cancel_pass(self) -> bool:
        self._verified_empty_session = False
        sid = self.record.opencode_session_id
        epic = self.record.kind == "epic"
        if (self._is_unresolved_resume() and self._dispatch_grace_elapsed("resume_dispatch_at_ms")
                and await self._dispatch_quiescent()):
            return True
        dispatched_at_ms = self.record.initial_dispatch_at_ms
        # An interrupt cannot rule out delivery of an abandoned request. Wait
        # out the grace period before taking any reads used to prove emptiness.
        grace_elapsed = (
            dispatched_at_ms is not None
            and int(time.time() * 1000) - dispatched_at_ms >= SESSION_ADMISSION_GRACE_MS
        )
        check_empty = grace_elapsed and self._is_unresolved_initial_dispatch()
        if (check_empty and self.record.last_seq == self.record.baseline_seq
                and self.record.execution_state in {"pending", "incomplete"}
                and not await self._cleanup_call("opencode.session_exists", self.client.session_exists(sid))):
            # A previous release may have deleted the session before retiring
            # the record. The job witness and a fresh shell read still apply.
            shells = await self._cleanup_call("opencode.running_shells", self._owned_shells())
            self._cleanup_shell_ids = {shell["id"] for shell in shells}
            for shell in shells:
                await self._cleanup_call(
                    "opencode.delete_shell", self.client.delete_shell(shell["id"], self.record.checkout_path),
                )
            # A shell DELETE acknowledgement is not proof that it stopped.
            return not shells and not self.record.cleanup_processes

        # A baseline doesn't prevent ordinary uncertain cancellation, but
        # rules out deleting the session or accepting a 404.
        uncertain_grace_elapsed = (
            grace_elapsed and self.record.kind in {"leaf", "epic"}
            and self.record.admission_state == "uncertain" and self.record.operator_resume == "none"
        )
        tree_clean = await self._cancel_epic_shells() if epic else True
        if (check_empty or uncertain_grace_elapsed) and not epic and self.record.input_id is None:
            await self._cleanup_call("opencode.interrupt", self.client.interrupt(sid))
        # DELETE also removes descendants. Don't delete a parent session, even
        # if its own history is empty.
        has_children = check_empty and bool(
            await self._cleanup_call("opencode.children", self.client.children(sid)),
        )
        messages, inbox = await self._refresh()
        # Our input, and the resumes our own shells queued, would restart the
        # session after the interrupt below.
        pending = [m for m in inbox if m["id"] == self.record.input_id or m["type"] == "synthetic"]
        for item in pending:
            await self._cleanup_call("opencode.delete_inbox", self.client.delete_inbox(sid, item["id"]))
        # Epic shells discovered by this later refresh need the next tree
        # pass's pre-deletion process snapshot.
        if not epic:
            for shell in self._shells:
                await self._cleanup_call(
                    "opencode.delete_shell", self.client.delete_shell(shell["id"], self.record.checkout_path),
                )
        if tree_clean and not self._shells and not pending:
            if self.record.input_id:
                if self.record.execution_state in {"succeeded", "failed", "interrupted"}:
                    return True
            # _refresh adopts any user beyond the baseline (or rejects it for
            # a created session). Only the no-input case can take this branch.
            elif (not inbox and self.record.last_seq == self.record.baseline_seq
                  and self.record.execution_state in {"pending", "incomplete"}):
                if check_empty:
                    # The shell snapshot follows the first inbox/history read.
                    # If input landed during that snapshot, let the next pass
                    # reconcile it instead of deleting its session.
                    if (not messages and not has_children
                            and not await self._cleanup_call("opencode.inbox", self._inbox())
                            and not await self._cleanup_call(
                                "opencode.messages", self._messages(metadata_only=True),
                            )):
                        self._verified_empty_session = True
                        return True
                elif self.record.admission_state == "created" or uncertain_grace_elapsed:
                    return True
        if not epic:
            await self._cleanup_call("opencode.interrupt", self.client.interrupt(sid))
        return False

    async def _cancel_until_idle(self, deadline: float) -> None:
        last_transport_error = None
        loop = asyncio.get_running_loop()
        self._cleanup_operation = "session_quiescence"
        try:
            async with asyncio.timeout_at(deadline):
                while loop.time() < deadline:
                    try:
                        if await self._cancel_pass():
                            if loop.time() >= deadline:
                                raise TimeoutError
                            return
                    except DaemonClientError as exc:
                        if exc.reason not in {"transport failure", "missing log watermark"}:
                            raise
                        last_transport_error = self._cleanup_diagnostic(exc)
                    else:
                        last_transport_error = None
                    self._cleanup_operation = "session_quiescence"
                    await asyncio.sleep(0.05)
                raise TimeoutError
        except TimeoutError:
            if last_transport_error is not None and self._cleanup_operation in {
                last_transport_error.operation, "session_quiescence",
            }:
                self._cleanup_operation = last_transport_error.operation
                raise TimeoutError(f"last failure: {last_transport_error}") from None
            raise

    def _cancellation_timeout(self, exc: TimeoutError, *, elapsed: float, attempt: int) -> SessionOperationError:
        shells = self._cleanup_shell_ids
        shell_detail = "unknown" if shells is None else str(len(shells))
        if shells:
            shell_detail += " (" + ", ".join(sorted(shells)[:3]) + ")"
        event_age = "unknown"
        if self._cleanup_event_at_ms is not None:
            event_age = f"{max(0, time.time() - self._cleanup_event_at_ms / 1000):.3f}s"
        message = (
            f"cancellation deadline exceeded after {elapsed:.3f}s (attempt {attempt}); "
            f"last observed running shells: {shell_detail}; "
            f"recorded descendant processes: {len(self.record.cleanup_processes)}; "
            f"last observed event age: {event_age}"
        )
        if str(exc):
            message += f"; {exc}"
        return self._cleanup_diagnostic(exc, message=message)

    async def cancel(self, timeout_s: float = SESSION_CLEANUP_HANG_GUARD_S) -> bool:
        """Verify cleanup with up to two attempts, each with the caller's timeout."""
        if not _number(timeout_s) or timeout_s <= 0:
            raise ValueError("invalid session cancellation timeout")

        async with self._lock:
            if self._retired:
                return True
            loop = asyncio.get_running_loop()
            started = loop.time()
            remaining = self.record.deadline_at_ms / 1000 - time.time()
            # Both attempts share any unused execution budget. At expiry a
            # separate, bounded teardown is still needed to stop the session;
            # this never extends the deadline for admitting or observing work.
            job_close_timeout = min(JOB_CLOSE_TIMEOUT_S, timeout_s)
            if remaining <= 0:
                remaining = SESSION_CLEANUP_ATTEMPTS * (timeout_s + job_close_timeout)
            session_deadline = started + remaining
            self._cancelling = True
            self.cancellation_error = None
            self._cleanup_shell_ids = None
            self._cleanup_event_at_ms = None
            try:
                dispatched_at_ms = self.record.initial_dispatch_at_ms
                if dispatched_at_ms is None and (
                    self.record.admission_state == "uncertain" or self._is_unresolved_initial_dispatch()
                ):
                    # Legacy records have no send time. Start their grace
                    # period on first cancellation, even if a daemon read fails.
                    dispatched_at_ms = int(time.time() * 1000)
                self._persist(stop_requested=True, cancellation_state="requested", release_attestation=None,
                              initial_dispatch_at_ms=dispatched_at_ms)
                for attempt in range(1, SESSION_CLEANUP_ATTEMPTS + 1):
                    try:
                        job_error = await self._close_session_jobs(
                            min(job_close_timeout, session_deadline - loop.time()),
                        )
                        await self._cancel_until_idle(min(loop.time() + timeout_s, session_deadline))
                    except TimeoutError as exc:
                        error = self._cancellation_timeout(exc, elapsed=loop.time() - started, attempt=attempt)
                    else:
                        error = job_error
                    if error is None or loop.time() >= session_deadline:
                        break
                return self._finish_cancellation(error)
            except (DaemonClientError, SessionOperationError) as exc:
                return self._failed_cancellation(self._cleanup_diagnostic(exc))
            finally:
                self._cancelling = False

    async def release(self, *, confirm_quiescent: bool = False, tmpdir: Path | None = None) -> None:
        """Free the admission slot without discarding verified retirement proof."""
        from .jobs import reference_path, require_jobs_closed

        if self._retired:
            reference_path(self.path, self.record.opencode_session_id).unlink(missing_ok=True)
            return
        if confirm_quiescent and self.record.kind != "leaf":
            raise SessionOperationError("session_release", "InvalidSessionKind",
                                        "operator attestation requires a retained leaf")
        if not await self.cancel():
            error = self.cancellation_error or SessionOperationError(
                "session_cancel", "CancellationUnverified", "session cleanup unverified",
            )
            if (not confirm_quiescent or self._is_unresolved_initial_dispatch()
                    or not error.operation.startswith("opencode.")):
                raise error
            self._cleanup_operation = "jobs.verify_closed"
            try:
                require_jobs_closed(self.path, self.record.opencode_session_id)
            except (OSError, RuntimeError, ValueError) as exc:
                raise self._cleanup_diagnostic(exc, message=f"{exc}; daemon failure: {error}") from None
            self._persist(cancellation_state="verified", release_attestation=error.evidence())
        elif self._verified_empty_session:
            try:
                await self._delete_empty_session()
            except SessionOperationError as exc:
                self._failed_cancellation(exc)
                raise
        self._retire(tmpdir)

    async def _delete_empty_session(self) -> None:
        # Interrupt does not prevent a delayed prompt from arriving.
        # Remove its destination before freeing the admission slot.
        sid = self.record.opencode_session_id
        try:
            await self._cleanup_call("opencode.delete_session", self.client.delete_session(sid))
            if await self._cleanup_call("opencode.running_shells", self._owned_shells()):
                raise DaemonClientError("retained_running_shells")
        except (OSError, RuntimeError, ValueError) as exc:
            raise self._cleanup_diagnostic(exc) from None

    def _retire(self, tmpdir: Path | None) -> None:
        from mimir._rmtree import rmtree_missing_ok
        from .jobs import reference_path

        # Clean scratch before retiring the record. If cleanup fails, the same
        # release can retry, and a fresh session cannot claim the attempt yet.
        if tmpdir is not None:
            rmtree_missing_ok(tmpdir, make_writable=True)
        # Keep the jobs witness until retirement is durable: a retry before
        # rename must be able to prove both local conditions again.
        retired_path = self.path.with_name(f"{self.path.stem}.{self.record.opencode_session_id}.retired.json")
        self.path.replace(retired_path)
        self._record_path = retired_path
        self._retired = True
        directory = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        reference_path(self.path, self.record.opencode_session_id).unlink(missing_ok=True)

    def require_attempt(self, issue: int, attempt: int) -> None:
        if (self.record.issue_id, self.record.attempt) != (issue, attempt):
            raise DaemonClientError("retained_attempt_mismatch")
        if self.record.kind != "epic":
            raise DaemonClientError("retained_not_epic_driver")

    async def quiescence(self, *, initial_dispatch: bool = False, resume_dispatch: bool = False) -> str | None:
        """Read-only, stable ended witness across the entire owned tree.

        Unlike cancellation this must never stop live work or drain resumes.
        Ignore the old controller deadline: recovery has its own bounded RPC.
        """
        async def witness(*, shells: bool = True):
            tree = await self._cleanup_call("opencode.session_tree", self.client.session_tree(self.record.opencode_session_id))
            if initial_dispatch and len(tree) != 1:
                return None
            tails = {}
            for session in tree:
                sid = session["id"]
                if await self._cleanup_call("opencode.pending_forms", self.client.pending_forms(sid)):
                    raise DaemonClientError("retained_pending_form")
                inbox = await self._cleanup_call("opencode.inbox", self.client.inbox(sid))
                for item in inbox["data"]:
                    _message(item, session_id=sid)
                if inbox["data"]:
                    reason = ("retained_pending_resume" if any(
                        m["type"] == "synthetic" for m in inbox["data"]) else "retained_pending_input")
                    raise DaemonClientError(reason)
                messages = await self._cleanup_call("opencode.messages", self._messages(sid, metadata_only=True))
                if initial_dispatch and messages:
                    return None
                if resume_dispatch and sid == self.record.opencode_session_id and (
                    [m["id"] for m in messages if m["type"] == "user"] != self.record.baseline_message_ids
                ):
                    return None
                # Except for a proved initial dispatch failure, the driver
                # needs a durable ended turn. Never-started descendants can be empty.
                if not messages and (initial_dispatch or sid != self.record.opencode_session_id):
                    tails[sid] = None
                elif not messages or messages[-1]["type"] != "idle":
                    return None
                else:
                    tails[sid] = messages[-1]["id"]
            if shells and await self._tree_shells(tree):
                raise DaemonClientError("retained_running_shells")
            if self.record.cleanup_processes:
                raise DaemonClientError("retained_process_cleanup_unverified")
            from .jobs import session_jobs
            self._cleanup_operation = "jobs.active"
            if await session_jobs(self.path, self.record.opencode_session_id):
                raise DaemonClientError("retained_running_jobs")
            return tails

        was_cancelling = self._cancelling
        self._cancelling = True
        try:
            async with asyncio.timeout(25):
                first = await witness()
                if first is None:
                    return "retained_running"
                if initial_dispatch or resume_dispatch:
                    await self._cleanup_call("opencode.log", self._read_log())
                    # Older resume checkpoints retain the exact historical
                    # user IDs but did not record a pre-send watermark.
                    baseline = self.record.baseline_seq if initial_dispatch else self.record.resume_baseline_seq
                    if baseline is not None and self.record.last_seq != baseline:
                        return "retained_running"
                second = await witness(shells=False)
                if first != second:
                    raise DaemonClientError("retained_activity_changed")
                return None
        except TimeoutError:
            raise DaemonClientError("retained_quiescence_timeout") from None
        finally:
            self._cancelling = was_cancelling

    async def _reattach_epic(self, *, operator_rearm: bool, timeout_s: float | None,
                             continued: bool = False) -> dict[str, str]:
        decision = {"recovery": "continued" if continued else "reattach"}
        if operator_rearm:
            # A pending resume already carries operator intent. Leave it for
            # dispatch to consume so the resume's interim deadline is replaced.
            if not continued:
                self._persist(operator_reattach_pending=True)
            return decision

        changes: dict[str, object] = {}
        if continued and not self._is_unresolved_resume():
            changes["operator_resume"] = "none"
        if timeout_s is not None and (self.record.operator_reattach_pending or continued):
            # Start the new budget at dispatch, not while the issue waits
            # to be claimed. A live reattach may already have a later deadline.
            fresh = int((time.time() + timeout_s) * 1000)
            changes["deadline_at_ms"] = fresh if continued else max(self.record.deadline_at_ms, fresh)
            changes["operator_reattach_pending"] = False
        if changes:
            self._persist(**changes)
        if "deadline_at_ms" in changes:
            await self._publish_epic_deadline()
        return decision

    async def recover_epic(self, *, issue: int, attempt: int, action: str, sync_base: bool = False,
                           operator_rearm: bool = False, reattach_timeout_s: float | None = None,
                           tmpdir: Path | None = None) -> dict:
        self.require_attempt(issue, attempt)
        if reattach_timeout_s is not None and (not _number(reattach_timeout_s) or reattach_timeout_s <= 0):
            raise ValueError("invalid epic reattach timeout")
        if action == "session_rearm" and sync_base:
            return await self._sync_retired_base()
        if action == "session_rearm" and self._retired:
            return {"recovery": "fresh"}
        if self._retired:
            raise DaemonClientError("retained_already_released: use rearm-session --sync-base")
        resume_unresolved = self._is_unresolved_resume()
        resume_grace_elapsed = resume_unresolved and self._dispatch_grace_elapsed("resume_dispatch_at_ms")
        resume_missing = resume_grace_elapsed and await self._dispatch_quiescent()
        if action == "session_rearm" and self.record.operator_resume != "none" and not resume_missing:
            return await self._reattach_epic(operator_rearm=operator_rearm, timeout_s=reattach_timeout_s, continued=True)
        if action == "session_resume" and self.record.operator_resume != "none" and not resume_missing:
            raise DaemonClientError("retained_resume_already_dispatched")
        if action == "session_release_quiescent" and resume_unresolved and not resume_grace_elapsed:
            raise DaemonClientError("retained_resume_already_dispatched")
        if action != "session_resume" and await self._retire_missing_initial_dispatch(tmpdir):
            return {"recovery": "fresh"} if action == "session_rearm" else {"released": True}
        try:
            reason = await self.quiescence()
        except DaemonClientError as exc:
            if action == "session_rearm" and exc.reason in {
                    "retained_running_shells", "retained_pending_resume", "retained_pending_input"}:
                return await self._reattach_epic(operator_rearm=operator_rearm, timeout_s=reattach_timeout_s)
            raise
        if reason:
            if action == "session_rearm":
                return await self._reattach_epic(operator_rearm=operator_rearm, timeout_s=reattach_timeout_s)
            raise DaemonClientError(reason)
        if action == "session_resume":
            from .session_base_sync import require_retained_checkout_access

            require_retained_checkout_access(self.record)
            self._persist(deadline_at_ms=int(time.time() * 1000) + 86400000)
            users = self.record.baseline_message_ids
            if not resume_missing:
                users = [m["id"] for m in await self._messages() if m["type"] == "user"]
                if len(users) > 16:
                    raise DaemonClientError("retained_resume_history_bound")
            base_sync = None
            if sync_base:
                from .session_base_sync import operator_base_sync

                base_sync = await asyncio.to_thread(operator_base_sync, self.record, self.path)
                # Bootstrap/verify can take time. Do not admit input over work
                # that arrived while the operator sync was running.
                if await self.quiescence():
                    raise DaemonClientError("base_sync_session_not_quiescent")
            await self._publish_epic_deadline()
            await self._read_log()
            if resume_missing and not await self._dispatch_quiescent():
                raise DaemonClientError("retained_resume_already_dispatched")
            # Persist intent BEFORE delivery. A lost ACK must not send twice.
            self._persist(baseline_message_ids=users, input_id=None, admission_state="dispatching",
                          execution_state="pending", stop_requested=False, cancellation_state="none",
                          operator_resume="dispatching", resume_dispatch_at_ms=int(time.time() * 1000),
                          resume_baseline_seq=self.record.last_seq)
            text = (f"Continue the persisted factory run {self.record.factory_run_id or f'chainlink-{issue}'} using factory resume semantics. "
                    "Resume its saved state and next step; do not create a new run or story.")
            admitted = await self.client.prompt(self.record.opencode_session_id, text, resume=True)
            _message(admitted["data"], session_id=self.record.opencode_session_id)
            self._persist(input_id=admitted["data"]["id"], admission_state="admitted", operator_resume="admitted")
            return {"resumed": True, **({"base_sync": base_sync} if base_sync is not None else {})}
        await self.release(tmpdir=tmpdir)
        return {"recovery": "fresh"} if action == "session_rearm" else {"released": True}

    async def _sync_retired_base(self) -> dict:
        """Sync before enabling normal fresh-host recovery of this same attempt.

        The executor holds the stable attempt lock throughout. Persist intent
        before Git/factory: an interrupted helper or lost ACK must fail closed,
        not repeat a merge whose factory acknowledgement may already be durable.
        The marker belongs to this retired session, not the lifetime of the run.
        """
        from .session_base_sync import operator_base_sync, require_retained_checkout_access

        if not self._retired:
            raise DaemonClientError("retained_sync_rearm_requires_retired: use resume-session --sync-base")
        if self.record.operator_base_sync != "none" or self.path.exists():
            raise DaemonClientError("retained_resume_already_dispatched")
        # Retired sessions use the durable verified cancellation witness (or
        # the executor's previous-daemon absence proof), not a vanished daemon's
        # inbox. Never cancel live work merely to qualify an operator sync.
        if self.record.cancellation_state != "verified" or self.record.cleanup_processes:
            raise DaemonClientError("retained_process_cleanup_unverified")
        require_retained_checkout_access(self.record)
        existed = self._record_path.exists()
        self._persist(operator_base_sync="dispatching")
        try:
            base_sync = await asyncio.to_thread(operator_base_sync, self.record, self.path)
        except DaemonClientError as exc:
            self._persist(operator_base_sync="none")
            if not existed:
                self._record_path.unlink()
            raise DaemonClientError(f"base_sync_failed: {exc.reason}") from None
        self._persist(operator_base_sync="synced")
        return {"recovery": "fresh", "base_sync": base_sync}


def session_environment(pass_env: object, *, home: Path, git_settings: object,
                        credentials: dict[str, str], tmpdir: Path | None = None) -> dict[str, str]:
    from mimir.otel_credentials import is_sensitive_otlp_env
    from ..contained_execution import heavy_lock_environment
    from ..project_tools import is_project_tool_export, read_project_tool_env
    from .compute import _validate_dynamic_worker_name, _validate_worker_value
    from .network_environment import network_retry_environment
    from .pytest_environment import pytest_session_environment
    from .browser_environment import browser_environment
    from .rust_environment import disable_rustup_auto_install

    if not isinstance(pass_env, dict) or len(pass_env) > 128:
        raise ValueError("invalid session pass_env")
    environment = {
        # Malformed lease settings fail closed (ValueError).
        **heavy_lock_environment(),
        **pytest_session_environment("/opt/mimir-opencode/bin:/usr/local/bin:/usr/bin:/bin"),
        "USER": "worklink", "LOGNAME": "worklink", "SHELL": "/bin/sh",
        "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8", "HOME": str(home),
        "TMPDIR": str(tmpdir if tmpdir is not None else home / "tmp"),
        "MIMIR_WORKLINK_GATE": "1", "MIMIR_SPAWN_DEPTH": "1",
    }
    exports = read_project_tool_env()
    for name, value in pass_env.items():
        if name in exports:
            if not is_project_tool_export(name, value, exports):
                raise ValueError("session pass_env differs from the installed project tool path")
            environment[name] = value
            continue
        _validate_dynamic_worker_name(name)
        _validate_worker_value(name, value)
        for candidate in re.findall(r"/[^\s,;:]+", value):
            normalized = posixpath.normpath(candidate)
            if normalized == "/home/mimir" or normalized.startswith("/home/mimir/"):
                raise ValueError("session pass_env refers to controller home")
        if (name.upper() in environment or name.upper().startswith(("XDG_", "API_"))
                or is_sensitive_otlp_env(name, value)
                or name.upper().startswith(("OPENAI_", "CODEX_", "ANTHROPIC_", "CLAUDE_", "OPENCODE_",
                                             "GOOGLE_", "GEMINI_", "GROQ_", "MINIMAX_", "OPENROUTER_", "VOYAGE_", "OTEL_", "OTLP_"))
                or any(part in name.upper() for part in ("TOKEN", "SECRET", "PASSWORD", "API_KEY", "BASE_URL"))):
            raise ValueError("sensitive session pass_env refused")
        environment[name] = value
    # Explicit pass_env (including operator-configured test_env) wins. Do this
    # after checking reserved names so callers still cannot override HOME/TMPDIR.
    environment.update(browser_environment({**os.environ, **environment}))
    for name, value in network_retry_environment().items():
        environment.setdefault(name, value)
    if not isinstance(git_settings, (tuple, list)) or len(git_settings) > 32:
        raise ValueError("invalid session git settings")
    settings = [("safe.directory", str(home)), *git_settings]
    for pair in settings:
        if (not isinstance(pair, (tuple, list)) or len(pair) != 2
                or any(not isinstance(v, str) or "\x00" in v or "\n" in v for v in pair)):
            raise ValueError("invalid session git setting")
    environment.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL="/dev/null",
                       GIT_CONFIG_COUNT=str(len(settings)))
    for index, (key, value) in enumerate(settings):
        environment[f"GIT_CONFIG_KEY_{index}"] = key
        environment[f"GIT_CONFIG_VALUE_{index}"] = value
    environment.update(credentials)
    disable_rustup_auto_install(environment)
    return environment


async def _ended_with_previous_daemon(client: OpenCodeDaemonClient, path: Path, *, session_id: str,
                                      request_generation: str | None, current_generation: object,
                                      operator_attested_restart: bool = False) -> bool:
    """Whether a retained session provably ended when its daemon was replaced.

    The daemon's state directory is not persistent: a container restart removes
    every controller record and the daemon's own sessions, and the daemon process
    that ran them exits. A run retained across that restart then has no record
    to recover, so every observe, cancel and release used to fail closed forever.
    It ended with its daemon only if all three hold: no controller record and no
    retirement witness exists; the current daemon's launch generation differs
    from the run's (or the operator attests a restart for a legacy record);
    and the current daemon reports the session absent (404).
    """
    retired = path.with_name(f"{path.stem}.{session_id}.retired.json")
    if path.exists() or retired.exists():
        return False
    if not isinstance(current_generation, str) or not current_generation or current_generation == request_generation:
        return False
    if request_generation is None and not operator_attested_restart:
        return False
    return not await client.session_exists(session_id)


async def _executor_operation(request: dict) -> dict:
    from .checkout import checkout_session_key
    from .daemon_config import DAEMON_ROOT
    from .daemon_health import load_api, validate_generation
    from .daemon_service import RuntimePaths, read_json
    from .identities import assert_worklink_identity, get_identities

    identities = get_identities()
    assert_worklink_identity(identities)
    paths = RuntimePaths()
    api = load_api(paths, uid=identities.worklink_uid)
    key = checkout_session_key(request["path"], request["issue"], request["attempt"])
    root = Path(DAEMON_ROOT) / "sessions"
    lock = os.open(root / f"{key}.lock", os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        recovering_admission = request["op"] == "session_observe" and request["opencode_session_id"] is None
        deadline = time.monotonic() + CONTROLLER_LOCK_TIMEOUT_S
        # Even read-only tree activity holds the exclusive lock: recovery and
        # controller replacement must not race its snapshot. Never unlink this
        # lock file; record replacement/retirement uses the same stable lock.
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if recovering_admission:
                    return {"admission_state": "busy"}
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return {"controller_busy": True}
                await asyncio.sleep(min(CONTROLLER_LOCK_RETRY_S, remaining))
        async with OpenCodeDaemonClient(base_url=api["url"], username=api["username"], password=api["password"], timeout=5) as client:
            path = root / f"{key}.json"
            checkout = Path(request["path"])
            info = checkout.stat()
            if (info.st_dev, info.st_ino) != (request["device"], request["inode"]):
                raise ValueError("session checkout identity changed")
            home = root / f"{key}.home"
            # The daemon provisions tmp/ as worklink-owned 0700. A 96-bit key
            # prefix keeps TMPDIR to 61 bytes in production, leaving 45 bytes
            # for a socket basename within Linux's 108-byte sun_path.
            tmpdir = root.parent / "tmp" / f"s-{key[:24]}"
            if recovering_admission:
                try:
                    path.lstat()
                except FileNotFoundError:
                    return {"admission_state": "absent"}
                controller = SessionController.recover(client, path, generation=request["generation"], checkout=checkout)
                if (controller.record.issue_id, controller.record.attempt) != (request["issue"], request["attempt"]):
                    raise ValueError("session attempt mismatch")
                return {"admission_state": "retained", "opencode_session_id": controller.record.opencode_session_id,
                        "retained_admission_state": controller.record.admission_state}
            if request["op"] == "session_create":
                launch = read_json(paths.daemon / "launch.json", uid=identities.worklink_uid, mode=0o600)
                if launch.get("launch_generation") != request["generation"]:
                    raise ValueError("session daemon generation is stale")
                if path.exists():
                    retained = SessionController.recover(client, path, generation=request["generation"], checkout=checkout)
                    if request["request"]["kind"] == "epic":
                        try:
                            decision = await retained.recover_epic(issue=request["issue"], attempt=request["attempt"],
                                                                   action="session_rearm", tmpdir=tmpdir)
                        except DaemonClientError as exc:
                            return {"admission_state": "refused", "reason": exc.reason}
                        if decision["recovery"] != "fresh":
                            return {"admission_state": "conflict", "opencode_session_id": retained.record.opencode_session_id}
                    else:
                        return {"admission_state": "conflict", "opencode_session_id": retained.record.opencode_session_id}
                home.mkdir(mode=0o700, exist_ok=True)
                credentials = {k: os.environ[k] for k in ("GH_TOKEN", "GITHUB_TOKEN", "FACTORY_PUBLISHING_IDENTITY")
                               if k in os.environ}
                env = session_environment(request["pass_env"], home=home, tmpdir=tmpdir,
                                          git_settings=request["git_settings"], credentials=credentials)
                env["GIT_CONFIG_VALUE_0"] = str(checkout)
                controller = await SessionController.create(
                    client, path, request=SessionRequest(**request["request"]), issue_id=request["issue"],
                    attempt=request["attempt"], generation=request["generation"], checkout=checkout,
                    environment=env, timeout_s=request["timeout_s"], tmpdir=tmpdir,
                )
                return {"opencode_session_id": controller.record.opencode_session_id}
            launch = read_json(paths.daemon / "launch.json", uid=identities.worklink_uid, mode=0o600)
            require_daemon_exit = request.get("require_daemon_exit") is True
            try:
                ended = await _ended_with_previous_daemon(
                    client, path, session_id=request["opencode_session_id"],
                    request_generation=request["generation"], current_generation=launch.get("launch_generation"),
                    operator_attested_restart=require_daemon_exit,
                )
            except DaemonClientError as exc:
                if request["op"] in DIAGNOSTIC_OPERATIONS:
                    raise SessionOperationError.from_exception("opencode.session_exists", exc) from None
                raise
            proof = {}
            if require_daemon_exit:
                if not ended:
                    return {"daemon_generation": None}
                if request["generation"] is not None:
                    validate_generation(request["generation"])
                proof = {"daemon_generation": validate_generation(launch.get("launch_generation"))}
            controller = None
            if not ended:
                controller = SessionController.recover_owned(
                    client, path, session_id=request["opencode_session_id"],
                    generation=request["generation"], checkout=checkout)
                controller.sensitive_values = (api["password"], *(os.environ[k] for k in ("GH_TOKEN", "GITHUB_TOKEN") if k in os.environ))
                if controller.record.opencode_session_id != request["opencode_session_id"]:
                    raise ValueError("session ownership mismatch")
                if (controller.record.issue_id, controller.record.attempt) != (request["issue"], request["attempt"]):
                    raise DaemonClientError("retained_attempt_mismatch")
            if request["op"] in {"session_rearm", "session_release_quiescent", "session_resume"}:
                if controller is None:
                    if request["op"] == "session_rearm" and request.get("sync_base") is True:
                        # _ended_with_previous_daemon proved both a new daemon
                        # generation and absence of the old session. Rebuild only
                        # that retirement witness, never a live session.
                        record = ControllerRecord(
                            1, str(uuid.uuid4()), request["issue"], request["attempt"], "epic",
                            request["opencode_session_id"], request["generation"] or proof["daemon_generation"], str(checkout),
                            info.st_dev, info.st_ino, 0, 0, [], None, "created", "interrupted",
                            True, "verified", int(time.time() * 1000) + 86400000,
                            factory_run_id=request["factory_run_id"],
                        )
                        controller = SessionController(client, path, record)
                        controller._retired = True
                        controller._record_path = path.with_name(
                            f"{path.stem}.{record.opencode_session_id}.retired.json")
                    elif request["op"] == "session_rearm":
                        return {"recovery": "fresh", **proof}
                    else:
                        raise DaemonClientError(
                            "retained_already_released: use rearm-session --sync-base"
                            if request["op"] == "session_resume" else "retained_session_absent")
                if request.get("sync_base") is True and request["op"] == "session_rearm":
                    if (controller.record.factory_run_id or f"chainlink-{request['issue']}") != request["factory_run_id"]:
                        raise DaemonClientError("base_sync_binding_invalid")
                try:
                    recovery = await controller.recover_epic(
                        issue=request["issue"], attempt=request["attempt"], action=request["op"],
                        sync_base=request.get("sync_base") is True,
                        operator_rearm=request["op"] == "session_rearm" and "reattach_timeout_s" not in request,
                        reattach_timeout_s=request.get("reattach_timeout_s"),
                        tmpdir=tmpdir,
                    )
                except DaemonClientError as exc:
                    if request["op"] == "session_release_quiescent":
                        raise controller._cleanup_diagnostic(exc) from None
                    raise
                return {**recovery, **proof}
            if request["op"] == "session_tree_activity":
                if controller is None:
                    raise ValueError("session activity unavailable after daemon replacement")
                return await controller.tree_activity()
            if request["op"] == "session_observe":
                ended = SessionOutcome(request["opencode_session_id"], "interrupted", "verified", SessionError(
                    "daemon_restarted", "OpenCode daemon was replaced; the session ended with its daemon"))
                outcome = asdict(ended if controller is None else await controller.observe(
                    stdout_limit=request["stdout_limit"], tmpdir=tmpdir,
                ))
                if not outcome["small_cap_steps"]:
                    del outcome["small_cap_steps"]
                raw = outcome.pop("stdout").encode()
                output_fd = int(os.environ["WORKLINK_SESSION_OUTPUT_FD"])
                os.ftruncate(output_fd, 0)
                os.lseek(output_fd, 0, os.SEEK_SET)
                while raw:
                    written = os.write(output_fd, raw)
                    if written <= 0:
                        raise RuntimeError("incomplete session output write")
                    raw = raw[written:]
                outcome["error_detail"] = outcome.pop("error")
                return outcome
            if request["op"] == "session_cancel":
                if controller is None:
                    return {"cancellation_state": "verified"}
                await controller.cancel()
                if controller.cancellation_error is not None:
                    raise controller.cancellation_error
                return {"cancellation_state": controller.record.cancellation_state,
                        **({"cleanup_error": controller.record.cleanup_error} if controller.record.cleanup_error else {})}
            if request["op"] == "session_release":
                from mimir._rmtree import rmtree_missing_ok

                already_retired = controller is not None and controller._retired
                if controller is not None:
                    await controller.release(confirm_quiescent=request.get("confirm_quiescent") is True, tmpdir=tmpdir)
                else:
                    from .jobs import require_jobs_closed

                    try:
                        require_jobs_closed(path, request["opencode_session_id"], require_reference=False)
                    except (OSError, RuntimeError, ValueError) as exc:
                        raise SessionOperationError.from_exception("jobs.verify_closed", exc) from None
                    rmtree_missing_ok(tmpdir, make_writable=True)
                if not already_retired:
                    rmtree_missing_ok(home, make_writable=True)
                if controller is not None and controller.record.release_attestation is not None:
                    return {"released": True, "operator_attestation": controller.record.release_attestation}
                return {"released": True}
            raise ValueError("invalid session operation")
    finally:
        os.close(lock)


def main() -> int:
    operation = None
    try:
        raw = sys.stdin.buffer.read(262145)
        if len(raw) > 262144:
            return 1
        request = json.loads(raw)
        operation = request.get("op")
        response = asyncio.run(_executor_operation(request))
        sys.stdout.write(json.dumps(response, allow_nan=False))
        return 0
    except FactorySandboxOwnershipError as exc:
        sys.stdout.write(json.dumps({"failure": {"class": type(exc).__name__, "reason": exc.reason}}))
        return 1
    except DaemonClientError as exc:
        if operation == "session_create" and exc.transport_timeout:
            sys.stdout.write('{"session_timeout":"create"}')
            return 0
        if operation in DIAGNOSTIC_OPERATIONS:
            diagnostic = SessionOperationError.from_exception(operation, exc)
            sys.stdout.write(json.dumps({"session_failure": diagnostic.evidence()}))
            return 0
        if exc.reason in {"transport failure", "missing log watermark"}:
            sys.stdout.write('{"transport_lost":true}')
            return 0
        # DaemonClientError reasons are fixed code literals, never remote bodies.
        sys.stdout.write(json.dumps({"failure": {"class": "DaemonClientError", "reason": exc.reason,
                                                 **({"status": exc.status} if type(exc.status) is int else {})}}))
        return 1
    except Exception as exc:
        if operation == "session_create" and isinstance(exc, JobServiceReadyTimeout):
            # Only the startup path's bounded, already scrubbed diagnostic may
            # augment this timeout response; generic exception text stays private.
            sys.stdout.write(json.dumps({"session_timeout": "job_service_ready", "detail": str(exc)}))
            return 0
        if operation == "session_create" and isinstance(exc, TimeoutError):
            sys.stdout.write('{"session_timeout":"create"}')
            return 0
        if operation in DIAGNOSTIC_OPERATIONS:
            # Only typed controller failures are allowed to carry free-form
            # text through this boundary. Unexpected errors can include secrets.
            message = exc.strerror if isinstance(exc, OSError) else "session helper could not complete the operation"
            diagnostic = SessionOperationError.from_exception(operation, exc, message=message or "session helper failed")
            sys.stdout.write(json.dumps({"session_failure": diagnostic.evidence()}))
            return 0
        # Remote/provider bodies and credential-bearing local errors never cross
        # the helper's stdout protocol or stderr boundary: only the class name does.
        sys.stdout.write(json.dumps({"failure": {"class": type(exc).__name__}}))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
