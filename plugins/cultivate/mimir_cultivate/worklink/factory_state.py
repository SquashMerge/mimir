from __future__ import annotations

from contextlib import contextmanager
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta
from enum import Enum
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import stat
import re
import subprocess
from typing import Any, Callable, ClassVar, Iterator, Mapping, Sequence

from mimir._atomic import atomic_write_json
from .backends.base import LaunchHandle
from .run_state import process_is_zombie, process_start_ticks


class FactoryContractError(RuntimeError):
    pass


@dataclass(frozen=True)
class FactoryStatus:
    run_id: str
    valid: bool
    sandbox_path: str
    issue_key: str | None = None
    status: str | None = None
    mode: str | None = None
    branch: str | None = None
    pr_base: str | None = None
    pr_draft: bool | None = None
    lock: str | None = None
    dead_lock: bool | None = None
    lock_session: str | None = None
    gates: dict[str, Any] | None = None
    steps: tuple[dict[str, Any], ...] | None = None
    slices: tuple[dict[str, Any], ...] | None = None
    validator: dict[str, Any] | None = None
    next_action: dict[str, Any] | None = None
    pr_url: str | None = None
    terminal_result: dict[str, Any] | None = None
    park_snapshot: str | None = None
    next: str | None = None
    next_present: bool = False
    slices_total: int | None = None
    slices_counts: dict[str, int] | None = None
    mcp_servers: tuple[str, ...] = ()

    TERMINAL_STATUSES: ClassVar[frozenset[str]] = frozenset({"completed", "blocked", "partial"})

    @property
    def is_terminal(self) -> bool:
        return self.status in self.TERMINAL_STATUSES

    @property
    def is_parked(self) -> bool:
        return self.status == "needs-human"

    def require_recovery_next(self) -> str:
        if not self.next_present or self.next is None:
            raise FactoryContractError("factory status recovery requires a nonblank next action")
        return self.next

    def to_json(self) -> dict[str, Any]:
        payload = {name: list(value) if name in {"steps", "slices", "mcp_servers"} and value is not None else value
                   for name, value in vars(self).items() if name not in {"next", "next_present"}}
        if self.slices_total is None:
            payload.pop("slices_total")
            payload.pop("slices_counts")
        if self.next_present:
            payload["next"] = self.next
        return payload


_STATUS_MAX_BYTES = 1024 * 1024
_STATUS_ROW_FIELDS = {
    "steps": {"agent": "text", "status": "text", "attempts": "count"},
    "slices": {"id": "text", "status": "text", "attempts": "count",
               "extra_attempts": "count", "retry_limit": "count"},
    "gates": {"status": "text", "at": "nullable", "artifact": "nullable", "reviewed_head": "nullable"},
    "validator": {"verdict": "text", "report": "nullable", "reviewed_head": "nullable", "loops": "count"},
    "next_action": {"kind": "text", "subject": "nullable"},
}


def _status_text(value: object, name: str, *, nullable: bool = False) -> str | None:
    if value is None and nullable:
        return None
    if not isinstance(value, str) or not value.strip():
        raise FactoryContractError(f"factory status {name} must be a nonblank string")
    text = value.strip()
    if len(text.encode("utf-8")) > 16 * 1024 or "\x00" in text:
        raise FactoryContractError(f"factory status {name} is invalid")
    return text


def _status_row(value: object, name: str) -> dict[str, Any]:
    if not isinstance(value, dict) or len(json.dumps(value).encode()) > 16 * 1024:
        raise FactoryContractError(f"factory status {name} must be a bounded object")
    fields = _STATUS_ROW_FIELDS[name]
    # Factory 0.12.1 adds an optional validator.override; records retained before it omit the key.
    if set(value) - ({"override"} if name == "validator" else set()) != set(fields):
        raise FactoryContractError(f"factory status {name} fields are invalid")
    result = {}
    for key, kind in fields.items():
        item = value[key]
        if kind == "count":
            if type(item) is not int or item < 0:
                raise FactoryContractError(f"factory status {name}.{key} must be a nonnegative integer")
        else:
            item = _status_text(item, f"{name}.{key}", nullable=kind == "nullable")
        result[key] = item
    if name == "validator" and result["verdict"] not in {"GO", "GO-WITH-NITS", "NO-GO"}:
        raise FactoryContractError("factory status validator.verdict has an unknown verdict")
    if name == "validator" and "override" in value:
        override = value["override"]
        if override is not None:
            if not isinstance(override, dict) or set(override) != {"reviewed_head", "reason", "session", "at"}:
                raise FactoryContractError(
                    "factory status validator.override must be an object with reviewed_head, reason, session and at"
                )
            override = {key: _status_text(override[key], f"validator.override.{key}") for key in sorted(override)}
            if result["verdict"] != "NO-GO":
                raise FactoryContractError("factory status validator.override requires a NO-GO verdict")
            if override["reviewed_head"] != result["reviewed_head"]:
                raise FactoryContractError("factory status validator.override must name the verdict's reviewed_head")
        result["override"] = override
    if name == "next_action" and result["kind"] not in {
        "terminal", "gate", "step", "observe-slice", "blocked-slice", "dispatch-slice",
        "seed-slices", "pr", "complete",
    }:
        raise FactoryContractError("factory status next_action.kind is unknown")
    return result


def parse_factory_status(payload: bytes | str | Mapping[str, Any]) -> FactoryStatus:
    if isinstance(payload, bytes):
        if len(payload) > _STATUS_MAX_BYTES or b"\x00" in payload:
            raise FactoryContractError("factory status output exceeds bounds")
        payload = payload.decode("utf-8", "strict")
    if isinstance(payload, str):
        if len(payload.encode("utf-8")) > _STATUS_MAX_BYTES or "\x00" in payload:
            raise FactoryContractError("factory status output exceeds bounds")
        try:
            payload = json.loads(payload, parse_constant=lambda _: (_ for _ in ()).throw(ValueError()))
        except (ValueError, json.JSONDecodeError) as exc:
            raise FactoryContractError("factory status output is not one JSON object") from exc
    if not isinstance(payload, Mapping) or not all(isinstance(key, str) for key in payload):
        raise FactoryContractError("factory status must be a JSON object")
    try:
        encoded = json.dumps(payload, ensure_ascii=False, allow_nan=False).encode("utf-8")
    except (ValueError, TypeError, UnicodeError) as exc:
        raise FactoryContractError("factory status output is not one JSON object") from exc
    if len(encoded) > _STATUS_MAX_BYTES:
        raise FactoryContractError("factory status output exceeds bounds")
    if not {"run_id", "valid", "sandbox_path"} <= payload.keys():
        raise FactoryContractError("factory status missing required field")
    if type(payload["valid"]) is not bool:
        raise FactoryContractError("factory status valid must be a boolean")
    values = {name: _status_text(payload.get(name), name, nullable=name not in {
        "run_id", "sandbox_path",
    }) for name in (
        "run_id", "sandbox_path", "issue_key", "status", "mode", "branch", "pr_base",
        "lock_session", "pr_url", "park_snapshot",
    )}
    for name in ("pr_draft", "dead_lock"):
        value = payload.get(name)
        if value is not None and type(value) is not bool:
            raise FactoryContractError(f"factory status {name} must be a boolean")
        values[name] = value
    lock = _status_text(payload.get("lock"), "lock", nullable=True)
    if lock is not None and lock not in {"fresh", "stale", "absent"}:
        raise FactoryContractError("factory status lock must be fresh, stale, or absent")
    values["lock"] = lock
    for name in ("steps", "slices"):
        rows = payload.get(name)
        if rows is not None:
            if not isinstance(rows, list) or len(rows) > 1000:
                raise FactoryContractError(f"factory status {name} must be a bounded object list")
            rows = tuple(_status_row(item, name) for item in rows)
        values[name] = rows
    from .factory_control_output import parse_mcp_servers, parse_slice_summary

    try:
        values["slices_total"], values["slices_counts"] = parse_slice_summary(payload, values["slices"])
        values["mcp_servers"] = parse_mcp_servers(payload.get("mcp_servers", []))
    except ValueError as exc:
        raise FactoryContractError(str(exc)) from exc
    gates = payload.get("gates")
    if gates is not None:
        if not isinstance(gates, dict) or len(gates) > 1000:
            raise FactoryContractError("factory status gates must be a bounded object")
        gates = {_status_text(key, "gates key"): _status_row(row, "gates") for key, row in gates.items()}
    values["gates"] = gates
    for name in ("validator", "next_action"):
        values[name] = _status_row(payload[name], name) if payload.get(name) is not None else None
    terminal = payload.get("terminal_result")
    if terminal is not None and not isinstance(terminal, dict):
        raise FactoryContractError("factory status terminal_result must be an object")
    values["terminal_result"] = terminal
    values["next_present"] = "next" in payload
    values["next"] = _status_text(payload.get("next"), "next", nullable=True)
    return FactoryStatus(valid=payload["valid"], **values)


def epic_run_id(issue_id: int) -> str:
    if type(issue_id) is not int or issue_id < 1:
        raise ValueError("epic issue id must be positive")
    return f"chainlink-{issue_id}"


# Records are available before the executor and factory adapter are installed.
# Once those provider modules arrive, use their canonical types so a record
# created by the controller compares equal to one recovered from disk.
try:
    from .compute import LaunchHandle as LaunchHandle
except ModuleNotFoundError as exc:
    if exc.name != "mimir_cultivate.worklink.compute":
        raise

try:
    from .backends.feature_factory import (
        FactoryStatus as FactoryStatus,
        epic_run_id as epic_run_id,
        parse_factory_status as parse_factory_status,
    )
except ModuleNotFoundError as exc:
    if exc.name != "mimir_cultivate.worklink.backends.feature_factory":
        raise


FACTORY_RECORD_VERSION = 2
FACTORY_STOP_GRACE_S = 900
_MAX_RECORD_BYTES = 2 * 1024 * 1024
# Emitted by the factory controller and the operator stop path.
LIVE_CONTROLLER_PHASES = frozenset({"running"})
FACTORY_ADMISSION_DEFERRED = "admission-deferred"
RETAINED_CONTROLLER_PHASES = frozenset({
    "failed", "parked", "stopped", "terminal", "published-with-controller-error", FACTORY_ADMISSION_DEFERRED,
})


def _valid_record_run_id(run_id: str) -> bool:
    return (isinstance(run_id, str)
            and re.fullmatch(r"[a-z0-9](?:[a-z0-9._-]*[a-z0-9])?", run_id) is not None
            and (not run_id.isdecimal() or not run_id.startswith("0")))


class FactoryRecordError(RuntimeError):
    pass


class FactoryRunIdentityCollision(FactoryRecordError):
    pass


@dataclass(frozen=True)
class FactoryRecordLoadFailure:
    path: Path
    reason: str
    issue_id: int | None = None


@dataclass(frozen=True)
class FactoryRecordListing:
    records: tuple[FactoryRunRecord, ...]
    failures: tuple[FactoryRecordLoadFailure, ...]


@dataclass(frozen=True)
class FactoryRunRecord:
    run_id: str
    issue_id: int
    attempt: int
    repository: str
    base_ref: str
    branch: str
    launcher: str
    sandbox: str
    session: str | None
    handle: LaunchHandle | None
    status: FactoryStatus | None
    observed_at: str | None
    controller_phase: str
    controller_error: str | None = None
    transcript: str | None = None
    # Executor proof: process descendants reaped, or owned daemon input/execution
    # reconciled quiescent. Neither PID death nor a model-turn result proves this.
    children_reaped: bool = False
    version: int = FACTORY_RECORD_VERSION
    opencode_session_id: str | None = None
    mcp_servers: tuple[str, ...] = ()
    # Absent on pre-2156 records, whose host lived in the sandbox.
    session_checkout: str | None = None
    host: str = "opencode"
    lock_session: str | None = None
    launch_generation: str | None = None
    source_reference: str | None = None
    source_unresolved: bool = False
    # Generation that confirmed an absent session after replacement. The old
    # generation is in the handle; a missing old generation denotes an
    # operator-attested restart with the same executor absence check.
    reaped_by_daemon_generation: str | None = None

    def __post_init__(self) -> None:
        from .factory_control_output import parse_mcp_servers
        from uuid import UUID

        if not isinstance(self.host, str) or self.host not in {"opencode", "claude_code"}:
            raise FactoryRecordError("factory record host is invalid")
        if self.host == "opencode" and self.lock_session is None:
            object.__setattr__(self, "lock_session", self.opencode_session_id)
        if self.host == "claude_code":
            if (self.opencode_session_id is not None
                    or self.handle is not None and (
                        self.handle.substrate != "local_subprocess"
                        or self.handle.opencode_session_id is not None
                        or self.handle.identifier != self.launch_generation
                        or type(self.handle.shim_pid) is not int or self.handle.shim_pid <= 0
                        or type(self.handle.process_start_ticks) is not int or self.handle.process_start_ticks < 0)
                    or not isinstance(self.lock_session, str)
                    or not self.lock_session.startswith("claude-code:")
                    or self.session != self.lock_session):
                raise FactoryRecordError("factory record Claude host binding is invalid")
            try:
                identifier = self.lock_session.removeprefix("claude-code:")
                if str(UUID(identifier, version=4)) != identifier or self.launch_generation != identifier:
                    raise ValueError
            except ValueError as exc:
                raise FactoryRecordError("factory record Claude lock identity is invalid") from exc
        elif (self.lock_session is not None and self.lock_session != self.opencode_session_id
                or self.launch_generation is not None):
            raise FactoryRecordError("factory record lock identity does not match the OpenCode host")

        try:
            parse_mcp_servers(self.mcp_servers)
        except (ValueError, UnicodeError) as exc:
            raise FactoryRecordError("factory record mcp_servers is invalid") from exc
        if self.opencode_session_id is not None and (
            not isinstance(self.opencode_session_id, str)
            or not self.opencode_session_id.startswith("ses_")
            or len(self.opencode_session_id) <= 4
            or len(self.opencode_session_id) > 128
            or any(not char.isascii() or not (char.isalnum() or char in "_-")
                   for char in self.opencode_session_id)
        ):
            raise FactoryRecordError("factory record OpenCode session is invalid")
        if (self.handle is not None and self.opencode_session_id is not None
                and self.handle.opencode_session_id != self.opencode_session_id):
            raise FactoryRecordError("factory record session handle mismatch")
        if self.opencode_session_id is not None and self.session is not None and self.session != self.opencode_session_id:
            raise FactoryRecordError("factory record lock identity does not match the OpenCode host")
        if type(self.children_reaped) is not bool:
            raise FactoryRecordError("factory record children_reaped is invalid")
        if self.reaped_by_daemon_generation is not None:
            generation = self.reaped_by_daemon_generation
            if (not self.children_reaped or self.handle is None
                    or self.handle.substrate != "opencode_daemon"
                    or not isinstance(generation, str) or generation == self.handle.launch_generation):
                raise FactoryRecordError("factory record daemon retirement evidence is invalid")
            try:
                if str(UUID(generation)) != generation:
                    raise ValueError
            except ValueError as exc:
                raise FactoryRecordError("factory record daemon retirement generation is invalid") from exc
        if self.version != FACTORY_RECORD_VERSION:
            raise FactoryRecordError("unsupported factory record version")
        if not _valid_record_run_id(self.run_id):
            raise FactoryRecordError("factory run id is invalid")
        expected_run_ids = set(factory_record_run_ids(self.issue_id))
        if ((self.run_id not in expected_run_ids and self.source_reference is None)
                or self.issue_id <= 0 or self.attempt <= 0):
            raise FactoryRecordError("factory record identity is invalid")
        if self.source_reference is not None and (
            not isinstance(self.source_reference, str)
            or re.fullmatch(r"https://[^\s\x00]+", self.source_reference) is None
        ):
            raise FactoryRecordError("factory record source reference is invalid")
        if type(self.source_unresolved) is not bool or self.source_unresolved and self.source_reference is None:
            raise FactoryRecordError("factory record source resolution is invalid")
        if not Path(self.launcher).is_absolute() or not Path(self.sandbox).is_absolute():
            raise FactoryRecordError("factory launcher and sandbox must be absolute")
        if self.session_checkout is not None and (
            not isinstance(self.session_checkout, str)
            or Path(self.sandbox).parent.name != ".factory-sandboxes"
            or self.session_checkout != str(Path(self.sandbox).parent.parent)
        ):
            raise FactoryRecordError("factory record session checkout is outside the operator checkout")
        for name, value in (
            ("repository", self.repository),
            ("base_ref", self.base_ref),
            ("branch", self.branch),
            ("controller_phase", self.controller_phase),
        ):
            if not isinstance(value, str) or not value.strip() or "\x00" in value:
                raise FactoryRecordError(f"factory record {name} is invalid")
        if self.session is not None and (not self.session.strip() or "\x00" in self.session):
            raise FactoryRecordError("factory record session is invalid")
        if self.status is not None:
            if self.status.run_id != self.run_id:
                raise FactoryRecordError("factory record status identity mismatch")
            if self.status.sandbox_path != self.sandbox:
                raise FactoryRecordError("factory record status sandbox mismatch")
            if self.status.pr_base is not None and self.status.pr_base != self.base_ref:
                raise FactoryRecordError(
                    "factory record status base mismatch: "
                    f"observed {self.status.pr_base!r}, expected {self.base_ref!r}"
                )
        if (self.run_id.startswith("chainlink-") or self.source_reference is not None) and Path(self.sandbox).name != self.run_id:
            raise FactoryRecordError("factory record sandbox does not match run id")
        if self.controller_error is not None and len(self.controller_error.encode("utf-8")) > 65536:
            raise FactoryRecordError("factory record error exceeds size limit")
        if self.transcript is not None and (
            not Path(self.transcript).is_absolute() or "\x00" in self.transcript
        ):
            raise FactoryRecordError("factory record transcript path is invalid")

    def to_json(self) -> dict[str, Any]:
        payload = {
            "version": self.version,
            "run_id": self.run_id,
            "issue_id": self.issue_id,
            "attempt": self.attempt,
            "repository": self.repository,
            "base_ref": self.base_ref,
            "branch": self.branch,
            "launcher": self.launcher,
            "sandbox": self.sandbox,
            "session": self.session,
            "handle": asdict(self.handle) if self.handle is not None else None,
            "status": self.status.to_json() if self.status is not None else None,
            "observed_at": self.observed_at,
            "controller_phase": self.controller_phase,
            "controller_error": self.controller_error,
            "transcript": self.transcript,
            "children_reaped": self.children_reaped,
            "opencode_session_id": self.opencode_session_id,
            "mcp_servers": list(self.mcp_servers),
            "session_checkout": self.session_checkout,
            "host": self.host,
            "lock_session": self.lock_session or self.opencode_session_id,
            "launch_generation": self.launch_generation,
            "source_reference": self.source_reference,
            "source_unresolved": self.source_unresolved,
        }
        if self.reaped_by_daemon_generation is not None:
            payload["reaped_by_daemon_generation"] = self.reaped_by_daemon_generation
        return payload

    @classmethod
    def from_json(cls, data: object) -> FactoryRunRecord:
        if not isinstance(data, dict):
            raise FactoryRecordError("factory record must be a JSON object")
        expected = {
            "version",
            "run_id",
            "issue_id",
            "attempt",
            "repository",
            "base_ref",
            "branch",
            "launcher",
            "sandbox",
            "session",
            "handle",
            "status",
            "observed_at",
            "controller_phase",
            "controller_error",
            "transcript",
        }
        data = dict(data)
        opencode_session_id = data.pop("opencode_session_id", None)
        host = data.pop("host", "opencode")
        lock_session = data.pop("lock_session", opencode_session_id)
        launch_generation = data.pop("launch_generation", None)
        source_reference = data.pop("source_reference", None)
        source_unresolved = data.pop("source_unresolved", False)
        reaped_by_daemon_generation = data.pop("reaped_by_daemon_generation", None)
        session_checkout = data.pop("session_checkout", None)
        from .factory_control_output import parse_mcp_servers

        try:
            mcp_servers = parse_mcp_servers(data.pop("mcp_servers", []))
        except (ValueError, UnicodeError) as exc:
            raise FactoryRecordError("factory record mcp_servers is invalid") from exc
        children_reaped = data.pop("children_reaped", False)
        if type(children_reaped) is not bool:
            raise FactoryRecordError("factory record children_reaped is invalid")
        version = data.get("version")
        legacy = version == 1 and set(data) == expected - {"transcript"}
        if version not in {1, FACTORY_RECORD_VERSION}:
            raise FactoryRecordError("unsupported factory record version")
        if (version == 1 and not legacy) or (
            version == FACTORY_RECORD_VERSION and set(data) != expected
        ):
            raise FactoryRecordError("factory record fields are invalid")
        handle_data = data["handle"]
        if handle_data is None:
            handle = None
        elif isinstance(handle_data, dict) and {
            "substrate",
            "identifier",
            "process_start_ticks",
            "shim_pid",
        } <= set(handle_data) <= {
            "substrate", "identifier", "process_start_ticks", "shim_pid",
            "opencode_session_id", "launch_generation",
        }:
            for name in ("substrate", "identifier"):
                if not isinstance(handle_data[name], str) or not handle_data[name]:
                    raise FactoryRecordError("factory record handle is invalid")
            for name in ("process_start_ticks", "shim_pid"):
                value = handle_data[name]
                if value is not None and (type(value) is not int or value < 0):
                    raise FactoryRecordError("factory record handle is invalid")
            for name in ("opencode_session_id", "launch_generation"):
                value = handle_data.get(name)
                if value is not None and (not isinstance(value, str) or not value or len(value) > 128):
                    raise FactoryRecordError("factory record handle is invalid")
            daemon = handle_data["substrate"] == "opencode_daemon"
            if daemon != (handle_data.get("opencode_session_id") is not None):
                raise FactoryRecordError("factory record session handle is invalid")
            if not daemon and handle_data.get("launch_generation") is not None:
                raise FactoryRecordError("factory record session handle is invalid")
            if daemon and (
                handle_data["identifier"] != handle_data["opencode_session_id"]
                or handle_data["shim_pid"] is not None
                or handle_data["process_start_ticks"] is not None
            ):
                raise FactoryRecordError("factory record session handle is invalid")
            handle = LaunchHandle(
                substrate=str(handle_data["substrate"]),
                identifier=str(handle_data["identifier"]),
                process_start_ticks=(
                    int(handle_data["process_start_ticks"])
                    if handle_data["process_start_ticks"] is not None
                    else None
                ),
                shim_pid=int(handle_data["shim_pid"]) if handle_data["shim_pid"] is not None else None,
                opencode_session_id=handle_data.get("opencode_session_id"),
                launch_generation=handle_data.get("launch_generation"),
            )
        else:
            raise FactoryRecordError("factory record handle is invalid")
        status_data = data["status"]
        status = parse_factory_status(status_data) if status_data is not None else None
        session = data["session"]
        if session is not None and not isinstance(session, str):
            raise FactoryRecordError("factory record session is invalid")
        observed_at = data["observed_at"]
        controller_error = data["controller_error"]
        if observed_at is not None and not isinstance(observed_at, str):
            raise FactoryRecordError("factory record observation time is invalid")
        if controller_error is not None and not isinstance(controller_error, str):
            raise FactoryRecordError("factory record controller error is invalid")
        transcript = None if legacy else data["transcript"]
        if transcript is not None and not isinstance(transcript, str):
            raise FactoryRecordError("factory record transcript path is invalid")
        return cls(
            version=FACTORY_RECORD_VERSION,
            session_checkout=session_checkout,
            host=host,
            lock_session=lock_session,
            launch_generation=launch_generation,
            source_reference=source_reference,
            source_unresolved=source_unresolved,
            reaped_by_daemon_generation=reaped_by_daemon_generation,
            run_id=str(data["run_id"]),
            issue_id=int(data["issue_id"]),
            attempt=int(data["attempt"]),
            repository=str(data["repository"]),
            base_ref=str(data["base_ref"]),
            branch=str(data["branch"]),
            launcher=str(data["launcher"]),
            sandbox=str(data["sandbox"]),
            session=session,
            handle=handle,
            status=status,
            observed_at=observed_at,
            controller_phase=str(data["controller_phase"]),
            controller_error=controller_error,
            transcript=transcript,
            children_reaped=children_reaped,
            opencode_session_id=opencode_session_id,
            mcp_servers=mcp_servers,
        )

    def observed(self, status: FactoryStatus, observed_at: str | None) -> FactoryRunRecord:
        identity = self.lock_session or self.opencode_session_id
        if identity is not None and status.lock_session not in {None, identity}:
            raise FactoryRecordError("factory lock session does not match the recorded host")
        return replace(
            self,
            status=status,
            session=identity or status.lock_session or self.session,
            observed_at=observed_at,
            controller_error=None,
            mcp_servers=status.mcp_servers,
        )


def factory_records_dir(home: Path) -> Path:
    return home / "state" / "worklink" / "factory-runs"


@contextmanager
def factory_checkout_interlock(home: Path, *, pruning: bool = False) -> Iterator[bool]:
    """Try a home-wide, cross-process checkout lock without waiting.

    Controllers hold a shared lock from before the authoritative retained read
    through supervision/finalization (not just durable handle publication).
    Pruners hold an exclusive lock across record reads and checkout deletion,
    returning without doing either when acquisition fails. Never unlink this
    stable lock file: replacing its inode would split the interlock.
    """
    directory_fd: int | None = None
    lock_fd: int | None = None
    acquired = False
    try:
        try:
            # Walk without following symlinks, including in the home ancestors.
            directory_fd = os.open("/", os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
            directory = home.absolute() / "state" / "worklink"
            for component in directory.parts[1:]:
                try:
                    os.mkdir(component, mode=0o700, dir_fd=directory_fd)
                except FileExistsError:
                    pass
                child_fd = os.open(
                    component,
                    os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                    dir_fd=directory_fd,
                )
                os.close(directory_fd)
                directory_fd = child_fd
            lock_fd = os.open(
                "factory-checkouts.lock",
                os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK,
                0o600,
                dir_fd=directory_fd,
            )
            value = os.fstat(lock_fd)
            if stat.S_ISREG(value.st_mode) and value.st_nlink == 1:
                fcntl.flock(lock_fd, (fcntl.LOCK_EX if pruning else fcntl.LOCK_SH) | fcntl.LOCK_NB)
                acquired = True
        except OSError:
            # Busy, unsafe or unavailable state must never authorize deletion.
            pass
        yield acquired
    finally:
        if lock_fd is not None:
            os.close(lock_fd)
        if directory_fd is not None:
            os.close(directory_fd)


class FactoryIssueResourceLockStatus(Enum):
    ACQUIRED = "acquired"
    HELD = "held"
    UNSAFE = "unsafe"


@contextmanager
def factory_issue_resource_lock_status(home: Path, issue_id: int) -> Iterator[FactoryIssueResourceLockStatus]:
    """Try the stable per-issue lock, distinguishing flock contention from other failures."""
    if not isinstance(issue_id, int) or isinstance(issue_id, bool) or issue_id < 1:
        raise ValueError("factory resource lock issue id must be positive")
    directory_fd: int | None = None
    lock_fd: int | None = None
    status = FactoryIssueResourceLockStatus.UNSAFE
    # Search-only ancestors need not be readable by the controller. O_PATH
    # retains the same no-follow/directory binding without listing authority.
    directory_flags = getattr(os, "O_PATH", os.O_RDONLY) | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
    try:
        try:
            directory_fd = os.open("/", directory_flags)
            directory = home.absolute() / "state" / "worklink"
            for component in directory.parts[1:]:
                try:
                    child_fd = os.open(
                        component, directory_flags,
                        dir_fd=directory_fd,
                    )
                except FileNotFoundError:
                    try:
                        os.mkdir(component, mode=0o700, dir_fd=directory_fd)
                    except FileExistsError:
                        pass
                    child_fd = os.open(
                        component, directory_flags,
                        dir_fd=directory_fd,
                    )
                os.close(directory_fd)
                directory_fd = child_fd
            lock_fd = os.open(
                f"factory-issue-{issue_id}.lock",
                os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK,
                0o600,
                dir_fd=directory_fd,
            )
            value = os.fstat(lock_fd)
            if (
                stat.S_ISREG(value.st_mode)
                and value.st_nlink == 1
                and value.st_uid == os.geteuid()
                and stat.S_IMODE(value.st_mode) == 0o600
            ):
                try:
                    fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError as exc:
                    if exc.errno in {errno.EAGAIN, errno.EWOULDBLOCK}:
                        status = FactoryIssueResourceLockStatus.HELD
                else:
                    status = FactoryIssueResourceLockStatus.ACQUIRED
        except OSError:
            pass
        yield status
    finally:
        if lock_fd is not None:
            os.close(lock_fd)
        if directory_fd is not None:
            os.close(directory_fd)


@contextmanager
def factory_issue_resource_lock(home: Path, issue_id: int) -> Iterator[bool]:
    """Try the per-issue lock for callers that only need to know if it was acquired."""
    with factory_issue_resource_lock_status(home, issue_id) as status:
        yield status is FactoryIssueResourceLockStatus.ACQUIRED


def factory_record_run_ids(issue_id: int) -> tuple[str, str]:
    """Return canonical and legacy record keys for an epic issue."""
    return epic_run_id(issue_id), str(issue_id)


def factory_record_path(home: Path, run_id: str) -> Path:
    if not _valid_record_run_id(run_id):
        raise FactoryRecordError("factory run id is invalid")
    return factory_records_dir(home) / f"{run_id}.json"


def factory_record_archive_dir(home: Path) -> Path:
    return factory_records_dir(home) / "archive"


def retained_factory_record_for_attempt(
    child: Path, records: Sequence[FactoryRunRecord],
) -> FactoryRunRecord | None:
    """Find non-archived control-plane evidence that holds an attempt.

    Callers must supply active records, never the archive listing. Retention is
    independent of incidents, controller retirement, status, and elapsed time.
    Match the issue as well as containment: a damaged/stale path must not release
    the issue's recovery state, nor may a mismatched identity release its sandbox.
    """
    issue, separator, attempt = child.name.partition("-")
    issue_id = int(issue) if separator and issue.isdecimal() and attempt.isdecimal() else None
    resolved = child.resolve()
    for record in records:
        sandbox = Path(record.sandbox).resolve()
        if record.issue_id == issue_id or sandbox == resolved or resolved in sandbox.parents:
            return record
    return None


def _require_safe_directory(path: Path, *, create: bool) -> bool:
    absolute = path.absolute()
    chain = tuple(reversed((absolute, *absolute.parents)))
    available = True
    for current in chain:
        try:
            value = current.lstat()
        except FileNotFoundError:
            available = False
            if not create:
                continue
            try:
                current.mkdir(mode=0o700)
                value = current.lstat()
            except OSError as exc:
                raise FactoryRecordError("factory record directory is unavailable") from exc
        except OSError as exc:
            raise FactoryRecordError("factory record directory is unavailable") from exc
        if stat.S_ISLNK(value.st_mode) or not stat.S_ISDIR(value.st_mode):
            raise FactoryRecordError("factory record directory is not contained")
    return available


@contextmanager
def _factory_run_identity_lock(home: Path, run_id: str) -> Iterator[bool]:
    """Serialize record replacement and archival across distinct Chainlink leaves."""
    identity = int(hashlib.sha256(run_id.encode()).hexdigest(), 16)
    with factory_issue_resource_lock(home, identity) as acquired:
        yield acquired


def save_factory_record(home: Path, record: FactoryRunRecord) -> Path:
    _require_safe_directory(factory_records_dir(home), create=True)
    # The per-leaf controller lock alone cannot protect a source-named record.
    with _factory_run_identity_lock(home, record.run_id) as acquired:
        if not acquired:
            raise FactoryRecordError("factory run identity lock unavailable")
        existing = load_factory_record(home, record.run_id)
        if existing is not None and existing.issue_id != record.issue_id:
            raise FactoryRunIdentityCollision(
                f"factory run {record.run_id} already maps to active leaf {existing.issue_id}"
            )
        return _save_factory_record(home, record)


def _save_factory_record(home: Path, record: FactoryRunRecord) -> Path:
    directory = factory_records_dir(home)
    _require_safe_directory(directory, create=True)
    path = factory_record_path(home, record.run_id)
    if path.exists() or path.is_symlink():
        value = path.lstat()
        if stat.S_ISLNK(value.st_mode) or not stat.S_ISREG(value.st_mode):
            raise FactoryRecordError("factory record path is not a regular file")
    payload = record.to_json()
    encoded = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    if len(encoded) > _MAX_RECORD_BYTES:
        raise FactoryRecordError("factory record exceeds size limit")
    atomic_write_json(path, payload, mode=0o600)
    return path


def _read_factory_record(home: Path, run_id: str) -> tuple[dict[str, Any], bytes] | None:
    return _read_factory_record_path(factory_record_path(home, run_id))


def _read_factory_record_path(path: Path) -> tuple[dict[str, Any], bytes] | None:
    if not _require_safe_directory(path.parent, create=False):
        return None
    try:
        value = path.lstat()
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise FactoryRecordError("factory record is unavailable") from exc
    if (
        stat.S_ISLNK(value.st_mode)
        or not stat.S_ISREG(value.st_mode)
        or value.st_size > _MAX_RECORD_BYTES
        or value.st_uid != os.geteuid()
    ):
        raise FactoryRecordError("factory record is not a bounded regular file")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
    try:
        fd = os.open(path, flags)
        try:
            opened = os.fstat(fd)
            if (
                not stat.S_ISREG(opened.st_mode)
                or opened.st_size > _MAX_RECORD_BYTES
                or opened.st_uid != os.geteuid()
                or (opened.st_dev, opened.st_ino) != (value.st_dev, value.st_ino)
            ):
                raise FactoryRecordError("factory record changed before it could be read")
            raw = os.read(fd, _MAX_RECORD_BYTES + 1)
        finally:
            os.close(fd)
    except FactoryRecordError:
        raise
    except OSError as exc:
        raise FactoryRecordError("factory record cannot be read") from exc
    if len(raw) > _MAX_RECORD_BYTES or b"\x00" in raw:
        raise FactoryRecordError("factory record exceeds size limit")
    try:
        data = json.loads(raw.decode("utf-8", "strict"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise FactoryRecordError("factory record is malformed") from exc
    if not isinstance(data, dict):
        raise FactoryRecordError("factory record must be a JSON object")
    return data, raw


def load_factory_record(home: Path, run_id: str) -> FactoryRunRecord | None:
    loaded = _read_factory_record(home, run_id)
    if loaded is None:
        return None
    data, _ = loaded
    record = FactoryRunRecord.from_json(data)
    if record.run_id != run_id:
        raise FactoryRecordError("factory record key does not match its run id")
    return record


def load_factory_records_for_issue(home: Path, issue_id: int) -> list[FactoryRunRecord]:
    """Load legacy keys and source mappings, newest attempt first."""
    canonical, legacy = factory_record_run_ids(issue_id)
    # Canonical-first construction is deliberate: it is a stable-sort fallback for
    # the explicit canonical tie-break below, not an interchangeable iteration order.
    records = []
    for run_id in (canonical, legacy):
        try:
            record = load_factory_record(home, run_id)
        except Exception as exc:
            path = factory_record_path(home, run_id)
            raise FactoryRecordError(
                f"factory record {path} cannot be loaded: {type(exc).__name__}: {exc}; "
                f"archive it with 'mimir worklink archive-factory-run {issue_id} "
                f"--home {home}'"
            ) from exc
        if record is not None:
            if record.issue_id == issue_id:
                records.append(record)
    listing = list_factory_records(home)
    for record in listing.records:
        if record.issue_id == issue_id and record.run_id not in (canonical, legacy):
            records.append(record)
    # A damaged source mapping cannot silently authorize a fresh launch.
    for failure in listing.failures:
        loaded = _read_factory_record_path(failure.path)
        if loaded is not None and loaded[0].get("issue_id") == issue_id:
            raise FactoryRecordError(f"factory record {failure.path} cannot be loaded: {failure.reason}")
    records.sort(
        key=lambda record: (record.attempt, record.run_id == canonical),
        reverse=True,
    )
    return records


def archive_factory_record(
    home: Path,
    record: FactoryRunRecord,
    *,
    event_logger: Callable[..., None] | None = None,
    source_kind: str | None = None,
    reason: str | None = None,
) -> Path:
    with factory_checkout_interlock(home) as checkout_acquired:
        if not checkout_acquired:
            raise FactoryRecordError("factory checkout interlock unavailable")
        with factory_issue_resource_lock(home, record.issue_id) as resource_acquired:
            if not resource_acquired:
                raise FactoryRecordError("factory issue resource lock unavailable")
            return _archive_factory_record(
                home,
                record,
                event_logger=event_logger,
                source_kind=source_kind,
                reason=reason,
                verify_loaded=True,
            )


def archive_factory_record_for_issue(
    home: Path,
    run_id: str,
    issue_id: int,
    *,
    event_logger: Callable[..., None] | None = None,
    source_kind: str | None = None,
    reason: str | None = None,
) -> Path | None:
    """Archive a record by trusted identity without parsing its cached status."""
    if not _valid_record_run_id(run_id):
        raise FactoryRecordError("factory record identity is invalid")
    loaded = _read_factory_record(home, run_id)
    if loaded is None:
        return None
    data, raw = loaded
    if (
        not isinstance(data.get("run_id"), str)
        or data["run_id"] != run_id
        or not isinstance(data.get("issue_id"), int)
        or isinstance(data["issue_id"], bool)
        or data["issue_id"] != issue_id
        or not isinstance(data.get("attempt"), int)
        or isinstance(data["attempt"], bool)
        or data["attempt"] <= 0
    ):
        raise FactoryRecordError("factory record identity is invalid")
    metadata = dict(data)
    metadata["status"] = None
    record = FactoryRunRecord.from_json(metadata)
    current = _read_factory_record(home, run_id)
    if current is None or current[1] != raw:
        raise FactoryRecordError("factory record changed before archival")
    return _archive_factory_record(
        home,
        record,
        event_logger=event_logger,
        source_kind=source_kind,
        reason=reason,
        verify_loaded=False,
        expected_raw=raw,
    )


def _archive_factory_record(
    home: Path,
    record: FactoryRunRecord,
    *,
    event_logger: Callable[..., None] | None,
    source_kind: str | None,
    reason: str | None,
    verify_loaded: bool,
    expected_raw: bytes | None = None,
) -> Path:
    with _factory_run_identity_lock(home, record.run_id) as acquired:
        if not acquired:
            raise FactoryRecordError("factory run identity lock unavailable")
        if expected_raw is not None:
            current = _read_factory_record(home, record.run_id)
            if current is None or current[1] != expected_raw:
                raise FactoryRecordError("factory record changed before archival")
        return _archive_factory_record_locked(
            home, record, event_logger=event_logger, source_kind=source_kind,
            reason=reason, verify_loaded=verify_loaded,
        )


def _archive_factory_record_locked(
    home: Path,
    record: FactoryRunRecord,
    *,
    event_logger: Callable[..., None] | None,
    source_kind: str | None,
    reason: str | None,
    verify_loaded: bool,
) -> Path:
    source = factory_record_path(home, record.run_id)
    if verify_loaded:
        loaded = load_factory_record(home, record.run_id)
        if loaded != record:
            raise FactoryRecordError("factory record changed before archival")
    directory = factory_record_archive_dir(home)
    _require_safe_directory(directory, create=True)
    stem = f"{record.run_id}-attempt-{record.attempt}"
    destination = directory / f"{stem}.json"
    suffix = 1
    while destination.exists() or destination.is_symlink():
        destination = directory / f"{stem}-{suffix}.json"
        suffix += 1
    try:
        os.replace(source, destination)
    except OSError as exc:
        raise FactoryRecordError("factory record cannot be archived") from exc
    if event_logger is not None:
        if not source_kind or not reason:
            os.replace(destination, source)
            raise FactoryRecordError("factory archive event context is incomplete")
        try:
            # Shared with the silent-path inventory in Chainlink #1395: that work
            # should reuse this event rather than introduce a second archive name.
            event_logger(
                "worklink_factory_record_archived",
                source=source_kind,
                issue_id=record.issue_id,
                run_id=record.run_id,
                attempt=record.attempt,
                session=record.session,
                phase=record.controller_phase,
                reason=reason,
                archive_path=str(destination),
            )
        except Exception as exc:
            try:
                os.replace(destination, source)
            except OSError as rollback_exc:
                raise FactoryRecordError(
                    "factory archive event failed and the record could not be restored"
                ) from rollback_exc
            raise FactoryRecordError("factory archive event could not be persisted") from exc
    return destination


def list_factory_records(
    home: Path, *, archived: bool = False, archived_metadata_only: bool = False,
) -> FactoryRecordListing:
    """List live records by default, or archive evidence without reactivating it."""
    directory = factory_record_archive_dir(home) if archived else factory_records_dir(home)
    if not _require_safe_directory(directory, create=False):
        return FactoryRecordListing((), ())
    records: list[FactoryRunRecord] = []
    failures: list[FactoryRecordLoadFailure] = []
    for path in sorted(directory.iterdir(), key=lambda item: item.name):
        if not path.name.endswith(".json") or (not archived and not _valid_record_run_id(path.stem)):
            continue
        loaded = None
        try:
            loaded = _read_factory_record_path(path)
            record = None
            if loaded is not None:
                data = loaded[0]
                if archived and archived_metadata_only and "status" in data:
                    # Archival retires the cached factory status. Older
                    # snapshots can predate its current schema; the controller
                    # identity and retirement fields must still validate.
                    data = {**data, "status": None}
                record = FactoryRunRecord.from_json(data)
            if record is not None and not archived and record.run_id != path.stem:
                raise FactoryRecordError("factory record key does not match its run id")
        except Exception as exc:
            issue_id = loaded[0].get("issue_id") if loaded is not None else None
            if type(issue_id) is not int or issue_id <= 0:
                # Numeric keys can be source IDs, not Chainlink issue IDs.
                key = path.stem.removeprefix("chainlink-")
                issue_id = (
                    int(key) if path.stem.startswith("chainlink-")
                    and key.isascii() and key.isdecimal() and int(key) > 0 else None
                )
            failures.append(
                FactoryRecordLoadFailure(path, f"{type(exc).__name__}: {exc}", issue_id)
            )
            continue
        if record is not None:
            records.append(record)
    return FactoryRecordListing(tuple(records), tuple(failures))


def factory_manifest_candidates(record: FactoryRunRecord) -> tuple[Path, Path]:
    """Return the root-checkout and sandbox manifests that block factory init."""
    sandbox = Path(record.sandbox)
    if (
        not _valid_record_run_id(record.run_id)
        or sandbox.parent.name != ".factory-sandboxes"
        or sandbox.name != record.run_id
    ):
        raise FactoryRecordError("factory sandbox is outside the retained-run layout")
    repository = sandbox.parent.parent
    return repository / ".factory" / record.run_id, sandbox / ".factory" / record.run_id


class FactoryRepairJournalRetired(FactoryRecordError):
    """A retained 0.14.3 run has a journal with no current publication path."""

    def __init__(self) -> None:
        super().__init__(
            "factory repair journal post-merge-repairs.md is unsupported since 0.15.0; "
            "finish or discard this run on 0.14.3 first"
        )


@contextmanager
def _open_evidence_directory(sandbox: Path, parts: tuple[str, ...]) -> Iterator[int]:
    """Open a worker-owned directory without following symlinks inside the sandbox."""
    directory = os.open(sandbox, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        for part in parts:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                            dir_fd=directory)
            os.close(directory)
            directory = child
        yield directory
    finally:
        os.close(directory)


def require_no_factory_repair_journal_at(run_directory: int) -> None:
    """Check the journal entry relative to an already-open factory run directory."""
    try:
        artifacts = os.open("artifacts", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                            dir_fd=run_directory)
        try:
            os.stat("post-merge-repairs.md", dir_fd=artifacts, follow_symlinks=False)
        finally:
            os.close(artifacts)
    except FileNotFoundError:
        return
    raise FactoryRepairJournalRetired()


def require_no_factory_repair_journal(sandbox: Path, run_id: str) -> None:
    """Refuse recovery on even an unreadable journal entry; its contents are immaterial."""
    try:
        with _open_evidence_directory(sandbox, (".factory", run_id)) as directory:
            require_no_factory_repair_journal_at(directory)
    except FileNotFoundError:
        return
    except OSError as exc:
        raise FactoryRecordError("factory recovery could not inspect the retained repair journal") from exc


def _read_factory_json(sandbox: Path, parts: tuple[str, ...]) -> dict[str, Any]:
    """Read bounded factory evidence without following worker-controlled symlinks."""
    with _open_evidence_directory(sandbox, parts[:-1]) as directory:
        fd = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC,
                     dir_fd=directory)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_size > _STATUS_MAX_BYTES:
                raise ValueError("unbounded factory evidence")
            raw = os.read(fd, _STATUS_MAX_BYTES + 1)
        finally:
            os.close(fd)
    if len(raw) > _STATUS_MAX_BYTES or b"\x00" in raw:
        raise ValueError("unbounded factory evidence")
    payload = json.loads(raw)
    if not isinstance(payload, dict):
        raise ValueError("factory evidence is not an object")
    return payload


def read_test_verifier(sandbox: Path, run_id: str, branch: str) -> dict[str, Any]:
    """Project the two worker-private files needed to bind test-verifier evidence."""
    plane = (".factory", run_id)
    evidence = _read_factory_json(sandbox, (*plane, "evidence", "test-verifier.json"))
    manifest = _read_factory_json(sandbox, (*plane, "run.json"))
    if (
        manifest.get("run_id") != run_id
        or manifest.get("branch") != branch
        or manifest.get("worktree") not in (".", str(sandbox))
        or evidence.get("run_id") != run_id
        or evidence.get("subject") != "test-verifier"
        or evidence.get("observed_by") != "orchestrator"
        or evidence.get("status") != "completed"
        or type(evidence.get("attempt")) is not int or evidence["attempt"] <= 0
        or evidence.get("worktree_clean") is not True
        or evidence.get("diff_observed") is not True
    ):
        raise ValueError("factory test-verifier evidence does not match the recorded run")
    result = {key: evidence.get(key) for key in ("branch", "worktree", "commit", "review_ready")}
    for name in ("tests", "repository_verify"):
        row = evidence.get(name)
        result[name] = ({key: row[key] for key in ("cmd", "exit", "observed", "skipped_reason", "log_path")
                         if key in row} if isinstance(row, dict) else None)
    rows = manifest.get("slices")
    result["at_recorded_merge"] = isinstance(rows, list) and any(
        isinstance(row, dict) and row.get("status") == "merged" and row.get("merge_commit") == result["commit"]
        for row in rows
    )
    return result


def _factory_test_verifier(record: FactoryRunRecord) -> dict[str, Any]:
    from ..contained_execution import worker_python_argv
    from .worker_client import factory_checkout_for_path, run_factory_control

    sandbox = Path(record.sandbox)
    binding = factory_checkout_for_path(sandbox)
    if binding is None:
        return read_test_verifier(sandbox, record.run_id, record.branch)
    checkout, issue, attempt = binding
    if (issue, attempt) != (record.issue_id, record.attempt) or sandbox != (
        checkout / ".factory-sandboxes" / record.run_id
    ):
        raise ValueError("factory test-verifier evidence is outside the recorded sandbox")
    argv = worker_python_argv("mimir_cultivate.worklink.factory_control_output",
                              "test-verifier", record.run_id, record.branch)
    try:
        result = run_factory_control(checkout, argv, env={}, output_limit=256 * 1024)
    except (RuntimeError, subprocess.SubprocessError) as exc:
        raise ValueError("factory test-verifier observation unavailable") from exc
    if result.returncode != 0:
        raise ValueError("factory test-verifier observation unavailable")
    evidence = json.loads(result.stdout)
    if not isinstance(evidence, dict):
        raise ValueError("factory test-verifier evidence is not an object")
    return evidence


def _committed_integration_config(
    sandbox: Path, head: str, runner: Callable[..., subprocess.CompletedProcess[str]],
) -> dict[str, Any] | None:
    git = ["git", "-C", str(sandbox), "--no-replace-objects"]
    if re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", head) is None:
        raise ValueError("invalid factory integration head")
    path = ".factory.json"
    entry = runner([*git, "--literal-pathspecs", "ls-tree", "-z", "--full-tree", "--name-only", head, "--", path])
    if entry.returncode != 0:
        raise ValueError("cannot list committed factory configuration")
    if entry.stdout == "":
        return None
    if entry.stdout != path + "\0":
        raise ValueError("invalid committed factory configuration path")
    blob = runner([*git, "show", f"{head}:{path}"])
    if blob.returncode != 0 or len(blob.stdout.encode("utf-8")) > _STATUS_MAX_BYTES:
        raise ValueError("cannot read committed factory configuration")
    config = json.loads(blob.stdout)
    if not isinstance(config, dict) or config.get("verify_scope", "slice") not in ("slice", "integration"):
        raise ValueError("invalid committed factory configuration")
    if config.get("verify_scope") != "integration":
        return None
    if not isinstance(config.get("verify"), str) or not config["verify"].strip():
        raise ValueError("invalid committed factory verify command")
    if "verify_unavailable_exit" in config:
        unavailable = config["verify_unavailable_exit"]
        if type(unavailable) is not int or not 1 <= unavailable <= 255:
            raise ValueError("invalid committed factory verify_unavailable_exit")
    return config


def _bound_step5_verify(
    record: FactoryRunRecord, evidence: Mapping[str, Any], head: str, config: Mapping[str, Any],
) -> dict[str, Any]:
    ran = evidence.get("repository_verify")
    if (
        evidence.get("commit") != head
        # Compare the recorded evidence path verbatim. Resolving it now would
        # check where it points today, rather than where the verify ran.
        or evidence.get("worktree") != str(Path(record.sandbox).resolve(strict=True))
        or evidence.get("branch") not in (None, record.branch)
        or not isinstance(ran, dict)
        or ran.get("cmd") != config["verify"]
    ):
        raise ValueError("factory Step 5 repository_verify is missing or does not match the integration head, worktree, and command")
    return ran


def _step5_unavailable(ran: Mapping[str, Any], config: Mapping[str, Any]) -> str | None:
    exit_code = ran.get("exit")
    if type(exit_code) is int and exit_code == config.get("verify_unavailable_exit"):
        return f"exit {exit_code}, its verify_unavailable_exit"
    # Skipping the verify after a test or bootstrap refusal also records null,
    # but only an actual execution without an exit status has a log.
    if "exit" in ran and exit_code is None and isinstance(ran.get("log_path"), str):
        return "no exit status"
    return None


def require_factory_integration_verify(
    record: FactoryRunRecord, head: str, runner: Callable[..., subprocess.CompletedProcess[str]],
) -> None:
    """Before accepting a factory PR, require Step 5 proof for the committed config."""
    try:
        config = _committed_integration_config(Path(record.sandbox), head, runner)
        if config is None:
            return
        evidence = _factory_test_verifier(record)
        ran = _bound_step5_verify(record, evidence, head, config)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        raise FactoryRecordError("cannot verify factory Step 5 repository_verify evidence") from exc
    unavailable = _step5_unavailable(ran, config)
    if unavailable is not None:
        raise FactoryRecordError(f"factory Step 5 repository_verify was unavailable ({unavailable})")
    if ran.get("observed") is not True or type(ran.get("exit")) is not int or ran["exit"] != 0:
        raise FactoryRecordError("factory Step 5 repository_verify did not pass")
    if evidence.get("review_ready") is not True:
        raise FactoryRecordError("factory Step 5 evidence is not review_ready")


def factory_driver_stop_reason(
    record: FactoryRunRecord, runner: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> str:
    """Recover the factory's verify refusal, never the host's final-answer prose.

    Missing/old/malformed evidence cannot diagnose verify exhaustion. It does not
    turn a qualified clean, unlocked stop into a failed launch, either.
    """
    fallback = "factory driver stopped cleanly; recorded factory stop reason unavailable"
    try:
        sandbox = Path(record.sandbox)
        evidence = _factory_test_verifier(record)
        commit = evidence.get("commit")
        if evidence.get("review_ready") is not False:
            return fallback
        if evidence.get("repository_verify") is not None:
            if runner is None:
                return fallback
            result = runner(["git", "-C", str(sandbox), "rev-parse", "HEAD"])
            if result.returncode != 0:
                return fallback
            head = result.stdout.strip()
            config = _committed_integration_config(sandbox, head, runner)
            if config is None:
                return fallback
            unavailable = _step5_unavailable(_bound_step5_verify(record, evidence, head, config), config)
            if unavailable is not None:
                return f"factory config entry 'verify' was unavailable at Step 5 on integration head {head} ({unavailable})."
            return fallback

        # Retained 0.15.0 merge observations, and current repositories with slice scope.
        config = _read_factory_json(sandbox, (".factory.json",))
        tests = evidence.get("tests")
        if (
            evidence.get("branch") != record.branch
            or evidence.get("worktree") != record.sandbox
            or not isinstance(commit, str) or re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", commit) is None
            or evidence.get("at_recorded_merge") is not True
            or not isinstance(tests, dict)
            or not isinstance(config.get("verify"), str) or not config["verify"].strip()
            or tests.get("cmd") != config["verify"]
            or tests.get("skipped_reason") is not None
        ):
            return fallback
        unavailable = config.get("verify_unavailable_exit")
        if (type(unavailable) is int and 1 <= unavailable <= 255
                and tests.get("observed") is True
                and type(tests.get("exit")) is int and tests["exit"] == unavailable):
            return (
                f"factory config entry 'verify' was unavailable twice after recorded merge {commit} "
                f"(exit {unavailable}, its verify_unavailable_exit); merged slice remains recorded; stop before advancing."
            )
        if tests.get("observed") is False and tests.get("exit") is None:
            return (
                f"factory config entry 'verify' failed after recorded merge {commit}; "
                "exit status unavailable; merged slice remains recorded; stop before advancing."
            )
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        pass
    return fallback


def report_retained_factory_records(
    home: Path,
    *,
    event_logger: Callable[..., None] | None = None,
    records: Sequence[FactoryRunRecord] | None = None,
) -> None:
    """Report factory runs whose control plane remains retained for recovery."""
    if event_logger is None:
        from mimir.event_logger import log_event_sync

        event_logger = log_event_sync
    if records is None:
        listing = list_factory_records(home)
        records = listing.records
        for failure in listing.failures:
            event_logger(
                "worklink_factory_record_load_failed",
                path=str(failure.path),
                error=failure.reason,
            )
    for record in records:
        if record.controller_phase not in RETAINED_CONTROLLER_PHASES and not (
            record.controller_phase in LIVE_CONTROLLER_PHASES
            and factory_process_is_verified_dead(record)
        ):
            continue
        event_logger(
            "worklink_factory_run_retained",
            issue_id=record.issue_id,
            run_id=record.run_id,
            attempt=record.attempt,
            phase=record.controller_phase,
            sandbox=record.sandbox,
            reason="factory handoff has not archived and verified the control plane",
        )


def factory_process_is_alive(record: FactoryRunRecord) -> bool:
    """Conservatively retain daemon activity until the executor proves quiescence."""
    handle = record.handle
    if handle is not None and handle.substrate == "opencode_daemon":
        return not record.children_reaped
    if handle is None or handle.substrate != "local_subprocess":
        return False
    pid = handle.shim_pid
    if pid is None:
        try:
            pid = int(handle.identifier)
        except ValueError:
            return False
    try:
        os.kill(pid, 0)
    except PermissionError:
        pass  # EPERM proves existence, not identity; check the birth marker below.
    except OSError:
        return False
    if process_is_zombie(pid) or handle.process_start_ticks is None:
        return False
    return process_start_ticks(pid) == handle.process_start_ticks


def factory_process_is_verified_dead(
    record: FactoryRunRecord, *, allow_missing_start_ticks: bool = False,
) -> bool:
    """Verify exit, optionally allowing legacy identities for operator cleanup.

    Automatic recovery still requires a recorded birth marker. An operator can
    clean a missing PID or zombie without one, but cannot infer PID reuse.
    """
    handle = record.handle
    if record.host == "claude_code" and not record.children_reaped:
        return False
    if handle is not None and handle.substrate == "opencode_daemon":
        return bool(record.children_reaped and record.opencode_session_id == handle.opencode_session_id
                    and record.session == handle.opencode_session_id
                    and (handle.launch_generation is not None or record.reaped_by_daemon_generation is not None))
    if handle is None:
        return bool(record.children_reaped and record.opencode_session_id is None)
    if (
        handle is None
        or handle.substrate != "local_subprocess"
        or (handle.process_start_ticks is None and not allow_missing_start_ticks)
    ):
        return False
    pid = handle.shim_pid
    if pid is None:
        try:
            pid = int(handle.identifier)
        except ValueError:
            return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        pass  # Still compare birth markers; EPERM alone cannot verify exit.
    except OSError:
        return False
    observed = process_start_ticks(pid)
    return process_is_zombie(pid) or (
        handle.process_start_ticks is not None
        and observed is not None and observed != handle.process_start_ticks
    )


def _factory_observation_time(value: str | None) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(value) if value else None
        if parsed is not None and parsed.tzinfo is not None and parsed.utcoffset() is not None:
            return parsed
    except (TypeError, ValueError):
        pass
    return None


def factory_run_still_going(
    record: FactoryRunRecord, status: FactoryStatus | None, *, now: datetime,
) -> bool:
    """An unverifiable driver or a current observed session prevents reclamation."""
    if not factory_process_is_verified_dead(record):
        return True
    observed = _factory_observation_time(record.observed_at)
    return bool(
        status is not None and status.lock == "fresh" and observed is not None
        and now < observed + timedelta(seconds=FACTORY_STOP_GRACE_S)
    )


def factory_run_stopped_since(
    record: FactoryRunRecord, status: FactoryStatus | None,
) -> datetime | None:
    """Latest durable observation of this stopped driver (including its session)."""
    if not factory_process_is_verified_dead(record):
        return None
    # There is no separate persisted death timestamp: observed_at is the last
    # durable death/session observation. Never infer one from checkout mtime.
    return _factory_observation_time(record.observed_at)
