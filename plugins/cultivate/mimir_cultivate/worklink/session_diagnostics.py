"""Typed cancellation and release diagnostics shared across the executor RPC."""
from __future__ import annotations

import re

DIAGNOSTIC_OPERATIONS = {"session_cancel", "session_release", "session_release_quiescent"}


class SessionOperationError(RuntimeError):
    def __init__(self, operation: str, error_type: str, message: str, status: int | None = None) -> None:
        self.operation = operation
        self.error_type = error_type
        self.message = message
        self.status = status
        label = f"{error_type}, HTTP {status}" if status is not None else error_type
        super().__init__(f"{operation} ({label}): {message}")

    @classmethod
    def from_exception(cls, operation: str, exc: Exception, *, message: str | None = None) -> SessionOperationError:
        if isinstance(exc, cls):
            return exc
        from ..opencode import redact_daemon_output
        from .daemon_client import DaemonClientError

        detail = redact_daemon_output(message if message is not None else str(exc))
        detail = " ".join(detail.split())[:1024] or "operation did not complete"
        if isinstance(exc, DaemonClientError):
            return cls(operation, exc.transport_type or type(exc).__name__, detail, exc.status)
        return cls(operation, type(exc).__name__, detail)

    def evidence(self) -> dict:
        return {"operation": self.operation, "error_type": self.error_type, "message": self.message,
                **({"http_status": self.status} if self.status is not None else {})}

    @classmethod
    def from_evidence(cls, value: object) -> SessionOperationError:
        if (not isinstance(value, dict) or not {"operation", "error_type", "message"} <= value.keys()
                or value.keys() - {"operation", "error_type", "message", "http_status"}
                or any(not isinstance(value[k], str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,80}", value[k])
                       for k in ("operation", "error_type"))
                or not isinstance(value["message"], str) or not 0 < len(value["message"]) <= 1024
                or ("http_status" in value and (type(value["http_status"]) is not int
                                                or not 100 <= value["http_status"] <= 599))):
            raise ValueError("invalid session diagnostic")
        return cls(value["operation"], value["error_type"], value["message"], value.get("http_status"))
