from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import logging
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import tempfile
import threading
import unicodedata
from typing import Any, Callable, ClassVar, Mapping, Sequence

from ..compute import ComputeResult, WorkSpec
from ..rust_environment import deployment_rust_homes
from .base import Caps, CheckoutShape, RawResult, SessionRequest, WorkOrder


FACTORY_VERSION = "0.15.1"
DEFAULT_FACTORY_ENTRYPOINT = "/opt/mimir-opencode/lib/node_modules/feature-factory/bin/factory.js"
FACTORY_COMMANDS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("init", ("init",)),
    ("status", ("status",)),
    ("amend-paths", ("amend-paths",)),
    ("resume", ("resume",)),
    ("lock", ("lock", "probe-run")),
    ("heartbeat", ("heartbeat",)),
    ("gate", ("gate",)),
    ("step", ("step",)),
    ("terminal", ("terminal",)),
    ("snapshot", ("snapshot",)),
    ("slices-seed", ("slices-seed",)),
    ("slice", ("slice",)),
    ("observe", ("observe",)),
    ("validator", ("validator",)),
    ("pr", ("pr",)),
    ("effective-push", ("effective-push",)),
)
_UNKNOWN_PROBE = "__mimir_unknown_command_probe__"
_MAX_DIAGNOSTIC_BYTES = 64 * 1024
_MAX_STATUS_BYTES = 1024 * 1024
_MAX_LIST_ITEMS = 1000
_MAX_TEXT_BYTES = 16 * 1024
_MAX_JSON_DEPTH = 32
log = logging.getLogger(__name__)

_DEFAULT_FACTORY_MAX_RETRIES = 5
_MAX_FACTORY_MAX_RETRIES = 9_007_199_254_740_991
_FACTORY_MAX_RETRIES_ENV = "MIMIR_FACTORY_MAX_RETRIES"
_ASCII_DECIMAL = re.compile(r"[0-9]+")
_RUN_ID = re.compile(r"[a-z0-9](?:[a-z0-9._-]*[a-z0-9])?")
_UNKNOWN_STRUCTURE = re.compile(r"(?im)\b(?:unknown|unrecognized)\b[^\n]*\bcommand\b")
_VALIDATOR_VERDICTS = frozenset({"GO", "GO-WITH-NITS", "NO-GO"})

Runner = Callable[..., subprocess.CompletedProcess[Any]]

REQUIREMENTS_REMEDY = (
    "add an external source issue, or add the MIMIR_WORK_ITEM_JSON passthrough "
    "to the repository resolver"
)


def source_requirements_remedy(reference: str) -> str:
    """Explain an empty resolver result for a leaf that already has a source."""
    return (
        f"the repository resolver returned no requirements for {reference}; "
        "check that the resolver accepts that reference form"
    )


def resolve_worklink_source(
    checkout: Path, reference: str, *, credentials: Mapping[str, str] | None = None,
) -> dict[str, Any] | None:
    """Resolve only inside the contained worker, never in the controller."""
    from ...contained_execution import worker_python_argv
    from ..worker_client import run_factory_control
    try:
        result = run_factory_control(
            checkout, worker_python_argv("mimir_cultivate.worklink.factory_intake",
                                        "--resolve-source", reference),
            env={"PATH": "/opt/mimir-opencode/bin:/usr/local/bin:/usr/bin:/bin",
                 "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8", **dict(credentials or {})},
            timeout=60, resolve_source=True,
        )
    except Exception as exc:
        error = FactoryContractError(f"factory resolve failed for {reference}; exit status unavailable")
        error.quiescent = bool(getattr(exc, "quiescent", False))
        error.uncertain = not error.quiescent
        raise error from None
    try:
        return _source_payload(result, reference)
    except FactoryContractError as exc:
        exc.quiescent = True
        raise


def _resolve_repository_source(
    checkout: Path, reference: str, *, runner: Runner = subprocess.run,
) -> dict[str, Any] | None:
    """Worker-only command implementation; the installed entrypoint checks UID."""
    try:
        config = json.loads((checkout / ".factory.json").read_text())
    except FileNotFoundError:
        return None
    if not isinstance(config, dict):
        raise FactoryContractError("factory repository config must be an object")
    command = config.get("resolve")
    if not isinstance(command, str) or not command.strip():
        raise FactoryContractError("factory repository has no resolve command")
    environment = dict(os.environ)
    environment.pop("MIMIR_WORK_ITEM_JSON", None)
    environment["FACTORY_INPUT"] = reference
    try:
        result = _invoke_bounded_or_injected(
            runner, ["sh", "-c", command], cwd=checkout, env=environment,
            timeout=60, output_limit=_MAX_STATUS_BYTES,
        )
    except (OSError, subprocess.TimeoutExpired):
        raise FactoryContractError(f"factory resolve failed for {reference}; exit status unavailable") from None
    return _source_payload(result, reference)


def _source_payload(result: subprocess.CompletedProcess[Any], reference: str) -> dict[str, Any] | None:
    # Resolver commands and diagnostics can contain credentials. Report only the
    # contract classification, not stderr or the expanded command.
    if result.returncode != 0:
        raise FactoryContractError(
            f"factory resolve failed for {reference} with exit status {result.returncode}"
        )
    if not result.stdout:
        return None
    try:
        payload = json.loads(result.stdout)
        run_id = payload["run_id"]
        if (not isinstance(run_id, str) or _RUN_ID.fullmatch(run_id) is None
                or run_id.isdecimal() and (run_id.startswith("0") or not int(run_id))
                or not isinstance(payload["title"], str) or not payload["title"].strip()
                or not isinstance(payload["body"], str)):
            raise ValueError
    except (ValueError, KeyError, TypeError) as exc:
        raise FactoryContractError(f"factory resolve returned malformed payload for {reference}") from exc
    return payload


def factory_accepts_work_item(checkout: Path) -> bool:
    try:
        command = json.loads((checkout / ".factory.json").read_text()).get("resolve")
    except (OSError, ValueError, AttributeError):
        return False
    return isinstance(command, str) and "MIMIR_WORK_ITEM_JSON" in command


def unresolved_source_run_id(reference: str) -> str:
    """Factory's no-payload derivation on a fresh issue/<n>-a<n> checkout."""
    keys = {key.lower() for key in re.findall(
        r"(?<![A-Za-z0-9])([A-Za-z][A-Za-z0-9]*-[1-9][0-9]*)(?![A-Za-z0-9])",
        reference,
    )}
    if len(keys) > 1:
        raise FactoryContractError("ambiguous ticket keys in original source reference")
    if keys:
        return next(iter(keys))
    normalized = "".join(char for char in unicodedata.normalize("NFKD", reference.strip())
                         if not unicodedata.combining(char)).lower()
    run_id = re.sub(r"[^a-z0-9]+", "-", normalized).strip("-")
    if _RUN_ID.fullmatch(run_id) is None:
        raise FactoryContractError("cannot derive a canonical run id from original source reference")
    return run_id


def work_item_request(payload: str | None, run_id: str) -> str:
    item = json.loads(payload) if payload is not None else {}
    source = item.get("source")
    return source["url"] if isinstance(source, dict) else run_id


def _factory_max_retries(environ: Mapping[str, str] | None = None) -> int:
    """Resolve the factory retry budget, saying so when a set value is unusable.

    Absent is the ordinary case and stays silent. A value that IS set but cannot
    be used is a misconfiguration the operator meant to take effect, so it warns
    rather than degrading quietly: the budget is frozen into run state at
    ``factory init`` and cannot be corrected on a running epic, so a silent
    fallback is not discovered until a slice exhausts the wrong budget.
    """
    source = os.environ if environ is None else environ
    raw = source.get(_FACTORY_MAX_RETRIES_ENV)
    if raw is None:
        return _DEFAULT_FACTORY_MAX_RETRIES

    def _unusable(reason: str) -> int:
        log.warning(
            "%s=%r is %s; using the default retry budget %d. The budget is frozen at "
            "factory init, so a run launched now cannot be corrected later.",
            _FACTORY_MAX_RETRIES_ENV,
            raw,
            reason,
            _DEFAULT_FACTORY_MAX_RETRIES,
        )
        return _DEFAULT_FACTORY_MAX_RETRIES

    if _ASCII_DECIMAL.fullmatch(raw) is None:
        return _unusable("not an ASCII decimal integer")
    normalized = raw.lstrip("0")
    if not normalized:
        return _unusable("zero, which is not a usable retry budget")
    maximum = str(_MAX_FACTORY_MAX_RETRIES)
    if len(normalized) > len(maximum) or (
        len(normalized) == len(maximum) and normalized > maximum
    ):
        return _unusable(f"above the maximum {_MAX_FACTORY_MAX_RETRIES}")
    return int(normalized)


class FactoryContractError(RuntimeError):
    pass


class FactoryRunLockContended(FactoryContractError):
    """A control command gave up waiting on the held run-state lock.

    The factory runs every run-scoped command's whole handler under that lock,
    so a live driver can legitimately hold it for minutes (for example, Step 5 verify), while
    ``status`` and ``heartbeat`` (``refreshSessionLock``) wait only its 1s
    default. That is a missed observation or refresh, not a fault.
    """


# feature-factory core/run-lock.js: "timed out waiting for <state> lock at <dir>".
_RUN_LOCK_TIMEOUT = re.compile(r"\btimed out waiting for \S+ lock at \S")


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

    TERMINAL_STATUSES: ClassVar[frozenset[str]] = frozenset(
        {"completed", "blocked", "partial"}
    )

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
        payload: dict[str, Any] = {
            "run_id": self.run_id,
            "issue_key": self.issue_key,
            "valid": self.valid,
            "sandbox_path": self.sandbox_path,
            "status": self.status,
            "mode": self.mode,
            "branch": self.branch,
            "pr_base": self.pr_base,
            "pr_draft": self.pr_draft,
            "lock": self.lock,
            "dead_lock": self.dead_lock,
            "lock_session": self.lock_session,
            "gates": self.gates,
            "steps": list(self.steps) if self.steps is not None else None,
            "slices": list(self.slices) if self.slices is not None else None,
            "validator": self.validator,
            "next_action": self.next_action,
            "pr_url": self.pr_url,
            "terminal_result": self.terminal_result,
            "park_snapshot": self.park_snapshot,
            "mcp_servers": list(self.mcp_servers),
        }
        if self.slices_total is not None:
            payload["slices_total"] = self.slices_total
            payload["slices_counts"] = self.slices_counts
        if self.next_present:
            payload["next"] = self.next
        return payload


_REQUIRED_STATUS_FIELDS = frozenset(
    {
        "run_id",
        "valid",
        "sandbox_path",
    }
)


def _bounded_text(value: object, name: str, *, nullable: bool = False) -> str | None:
    if value is None and nullable:
        return None
    if not isinstance(value, str) or not value.strip():
        raise FactoryContractError(f"factory status {name} must be a nonblank string")
    text = value.strip()
    try:
        size = len(text.encode("utf-8"))
    except UnicodeEncodeError as exc:
        raise FactoryContractError(f"factory status {name} is not UTF-8") from exc
    if size > _MAX_TEXT_BYTES or "\x00" in text:
        raise FactoryContractError(f"factory status {name} is invalid")
    return text


def _bool(value: object, name: str, *, nullable: bool = False) -> bool | None:
    if value is None and nullable:
        return None
    if not isinstance(value, bool):
        raise FactoryContractError(f"factory status {name} must be a boolean")
    return value


def _opaque_dict(value: object, name: str, *, nullable: bool = False) -> dict[str, Any] | None:
    if value is None and nullable:
        return None
    if not isinstance(value, dict):
        raise FactoryContractError(f"factory status {name} must be an object")
    _validate_json_value(value, name=name)
    try:
        encoded = json.dumps(
            value,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError) as exc:
        raise FactoryContractError(f"factory status {name} is not valid JSON") from exc
    if len(encoded) > _MAX_STATUS_BYTES:
        raise FactoryContractError(f"factory status {name} exceeds size limit")
    return dict(value)


_STATUS_ROW_FIELDS = {
    "steps": {"agent": "text", "status": "text", "attempts": "count"},
    "slices": {
        "id": "text", "status": "text", "attempts": "count",
        "extra_attempts": "count", "retry_limit": "count",
    },
    "gates": {
        "status": "text", "at": "nullable", "artifact": "nullable",
        "reviewed_head": "nullable",
    },
    "validator": {
        "verdict": "text", "report": "nullable", "reviewed_head": "nullable",
        "loops": "count",
    },
    "next_action": {"kind": "text", "subject": "nullable"},
}
_NEXT_ACTION_KINDS = frozenset({
    "terminal", "gate", "step", "observe-slice", "blocked-slice",
    "dispatch-slice", "seed-slices", "pr", "complete",
})
# Factory 0.12.1 adds `validator.override` (null, or an operator's decision to
# publish a NO-GO). Records retained before 0.12.1 omit it, so it is optional.
_STATUS_ROW_OPTIONAL = {"validator": frozenset({"override"})}
_VALIDATOR_OVERRIDE_FIELDS = frozenset({"reviewed_head", "reason", "session", "at"})


def _validator_override(value: object, validator: Mapping[str, Any]) -> dict[str, str] | None:
    if value is None:
        return None
    if not isinstance(value, dict) or value.keys() != _VALIDATOR_OVERRIDE_FIELDS:
        raise FactoryContractError(
            "factory status validator.override must be an object with reviewed_head, reason, session and at"
        )
    override = {
        member: _bounded_text(value[member], f"validator.override.{member}", nullable=False)
        for member in sorted(_VALIDATOR_OVERRIDE_FIELDS)
    }
    # The factory's schema allows an override only on a NO-GO, naming that verdict's head.
    if validator["verdict"] != "NO-GO":
        raise FactoryContractError("factory status validator.override requires a NO-GO verdict")
    if override["reviewed_head"] != validator["reviewed_head"]:
        raise FactoryContractError("factory status validator.override must name the verdict's reviewed_head")
    return override


def _status_row(value: object, name: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise FactoryContractError(f"factory status {name} must be an object")
    result = {}
    for member, kind in _STATUS_ROW_FIELDS[name].items():
        field_name = f"{name}.{member}"
        if member not in value:
            raise FactoryContractError(f"factory status {field_name} missing")
        item = value[member]
        if kind == "count":
            if type(item) is not int or item < 0:
                raise FactoryContractError(f"factory status {field_name} must be a nonnegative integer")
            result[member] = item
        else:
            result[member] = _bounded_text(item, field_name, nullable=kind == "nullable")
    if name == "validator" and result["verdict"] not in _VALIDATOR_VERDICTS:
        raise FactoryContractError("factory status validator.verdict has an unknown verdict")
    if name == "validator" and "override" in value:
        result["override"] = _validator_override(value["override"], result)
    if name == "next_action" and result["kind"] not in _NEXT_ACTION_KINDS:
        raise FactoryContractError("factory status next_action.kind is unknown")
    extra = value.keys() - _STATUS_ROW_FIELDS[name].keys() - _STATUS_ROW_OPTIONAL.get(name, frozenset())
    if extra:
        raise FactoryContractError(f"factory status {name}.{sorted(extra)[0]} is unknown")
    # Keep the former per-row text budget as well as bounding each member.
    if len(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")) > _MAX_TEXT_BYTES:
        raise FactoryContractError(f"factory status {name} row exceeds size limit")
    return result


def _structured_status(value: object, name: str) -> Any:
    if value is None:
        return None
    if name in {"steps", "slices"}:
        if not isinstance(value, list) or len(value) > _MAX_LIST_ITEMS:
            raise FactoryContractError(f"factory status {name} must be a bounded object list")
        return tuple(_status_row(item, name) for item in value)
    if name == "gates":
        if not isinstance(value, dict) or len(value) > _MAX_LIST_ITEMS:
            raise FactoryContractError("factory status gates must be a bounded object")
        return {
            _bounded_text(key, "gates key"): _status_row(item, name)
            for key, item in value.items()
        }
    return _status_row(value, name)


def _validate_json_value(value: object, *, name: str, depth: int = 0) -> None:
    if depth > _MAX_JSON_DEPTH:
        raise FactoryContractError(f"factory status {name} exceeds nesting limit")
    if isinstance(value, float) and not math.isfinite(value):
        raise FactoryContractError(f"factory status {name} is not finite JSON")
    if isinstance(value, dict):
        if len(value) > _MAX_LIST_ITEMS or not all(isinstance(key, str) for key in value):
            raise FactoryContractError(f"factory status {name} exceeds cardinality limit")
        for item in value.values():
            _validate_json_value(item, name=name, depth=depth + 1)
    elif isinstance(value, list):
        if len(value) > _MAX_LIST_ITEMS:
            raise FactoryContractError(f"factory status {name} exceeds cardinality limit")
        for item in value:
            _validate_json_value(item, name=name, depth=depth + 1)


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"non-finite JSON value: {value}")


def parse_factory_status(payload: bytes | str | Mapping[str, Any]) -> FactoryStatus:
    if isinstance(payload, bytes):
        if len(payload) > _MAX_STATUS_BYTES or b"\x00" in payload:
            raise FactoryContractError("factory status output exceeds bounds")
        try:
            payload = payload.decode("utf-8", "strict")
        except UnicodeDecodeError as exc:
            raise FactoryContractError("factory status output is not UTF-8") from exc
    if isinstance(payload, str):
        try:
            size = len(payload.encode("utf-8"))
        except UnicodeEncodeError as exc:
            raise FactoryContractError("factory status output is not UTF-8") from exc
        if size > _MAX_STATUS_BYTES or "\x00" in payload:
            raise FactoryContractError("factory status output exceeds bounds")
        try:
            decoded = json.loads(payload, parse_constant=_reject_json_constant)
        except (json.JSONDecodeError, ValueError) as exc:
            raise FactoryContractError("factory status output is not one JSON object") from exc
    else:
        decoded = payload
    if not isinstance(decoded, Mapping):
        raise FactoryContractError("factory status must be a JSON object")
    _validate_json_value(decoded, name="payload")
    try:
        encoded = json.dumps(
            decoded,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError) as exc:
        raise FactoryContractError("factory status output is not one JSON object") from exc
    if len(encoded) > _MAX_STATUS_BYTES:
        raise FactoryContractError("factory status output exceeds bounds")
    keys = set(decoded)
    missing = _REQUIRED_STATUS_FIELDS - keys
    if missing:
        raise FactoryContractError(f"factory status missing field: {sorted(missing)[0]}")
    lock = _bounded_text(decoded.get("lock"), "lock", nullable=True)
    if lock is not None and lock not in {"fresh", "stale", "absent"}:
        raise FactoryContractError("factory status lock must be fresh, stale, or absent")
    next_present = "next" in decoded
    next_value = _bounded_text(decoded.get("next"), "next", nullable=True) if next_present else None
    slices = _structured_status(decoded.get("slices"), "slices")
    from ..factory_control_output import parse_mcp_servers, parse_slice_summary

    try:
        slices_total, slices_counts = parse_slice_summary(decoded, slices)
        mcp_servers = parse_mcp_servers(decoded.get("mcp_servers", []))
    except ValueError as exc:
        raise FactoryContractError(str(exc)) from exc
    return FactoryStatus(
        run_id=_bounded_text(decoded["run_id"], "run_id") or "",
        valid=_bool(decoded["valid"], "valid"),
        sandbox_path=_bounded_text(decoded["sandbox_path"], "sandbox_path") or "",
        issue_key=_bounded_text(decoded.get("issue_key"), "issue_key", nullable=True),
        status=_bounded_text(decoded.get("status"), "status", nullable=True),
        mode=_bounded_text(decoded.get("mode"), "mode", nullable=True),
        branch=_bounded_text(decoded.get("branch"), "branch", nullable=True),
        pr_base=_bounded_text(decoded.get("pr_base"), "pr_base", nullable=True),
        pr_draft=_bool(decoded.get("pr_draft"), "pr_draft", nullable=True),
        lock=lock,
        dead_lock=_bool(decoded.get("dead_lock"), "dead_lock", nullable=True),
        lock_session=_bounded_text(decoded.get("lock_session"), "lock_session", nullable=True),
        gates=_structured_status(decoded.get("gates"), "gates"),
        steps=_structured_status(decoded.get("steps"), "steps"),
        slices=slices,
        slices_total=slices_total,
        slices_counts=slices_counts,
        validator=_structured_status(decoded.get("validator"), "validator"),
        next_action=_structured_status(decoded.get("next_action"), "next_action"),
        pr_url=_bounded_text(decoded.get("pr_url"), "pr_url", nullable=True),
        terminal_result=_opaque_dict(
            decoded.get("terminal_result"), "terminal_result", nullable=True
        ),
        park_snapshot=_bounded_text(
            decoded.get("park_snapshot"), "park_snapshot", nullable=True
        ),
        next=next_value,
        next_present=next_present,
        mcp_servers=mcp_servers,
    )


def _read_manifest(path: Path, expected_name: str) -> dict[str, Any]:
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise FactoryContractError(f"cannot read {expected_name} package manifest") from exc
    if len(raw) > _MAX_STATUS_BYTES or b"\x00" in raw:
        raise FactoryContractError(f"invalid {expected_name} package manifest")
    try:
        data = json.loads(
            raw.decode("utf-8", "strict"),
            parse_constant=_reject_json_constant,
        )
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        raise FactoryContractError(f"invalid {expected_name} package manifest") from exc
    if not isinstance(data, dict):
        raise FactoryContractError(f"invalid {expected_name} package manifest")
    if data.get("name") != expected_name or data.get("version") != FACTORY_VERSION:
        raise FactoryContractError(
            f"requires {expected_name}@{FACTORY_VERSION}"
        )
    return data


def resolve_factory_entrypoint(configured: str | Path, *, host: str = "opencode") -> Path:
    if host == "claude_code":
        from ..claude_factory_host import plugin_root

        try:
            plugin_root(configured)
        except (OSError, ValueError) as exc:
            raise FactoryContractError(str(exc)) from exc
        return Path(configured)
    if host != "opencode":
        raise FactoryContractError("invalid factory host")
    raw = Path(configured)
    if not raw.is_absolute():
        raise FactoryContractError("feature_factory.entrypoint must be an absolute path")
    try:
        resolved = raw.resolve(strict=True)
    except OSError as exc:
        raise FactoryContractError("feature_factory entrypoint does not exist") from exc
    if not resolved.is_file() or resolved.name != "factory.js" or resolved.parent.name != "bin":
        raise FactoryContractError("feature_factory entrypoint must name bin/factory.js")
    package_root = resolved.parent.parent
    if package_root.name != "feature-factory":
        raise FactoryContractError("feature_factory entrypoint is not package-bound")
    _read_manifest(package_root / "package.json", "feature-factory")
    legacy = package_root.parent / "opencode-feature-factory"
    if legacy.exists() or legacy.is_symlink():
        raise FactoryContractError("managed V1 opencode-feature-factory sibling is not supported")
    adapter = _read_manifest(package_root.parent / "opencode2-feature-factory" / "package.json", "opencode2-feature-factory")
    dependencies = adapter.get("dependencies")
    if not isinstance(dependencies, dict) or dependencies.get("feature-factory") != FACTORY_VERSION:
        raise FactoryContractError("opencode2-feature-factory requires exact feature-factory dependency")
    return resolved


def _tree_manifest(root: Path) -> tuple[tuple[str, str, str], ...]:
    rows: list[tuple[str, str, str]] = []
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root).as_posix()
        if path.is_symlink():
            rows.append((relative, "symlink", os.readlink(path)))
        elif path.is_dir():
            rows.append((relative, "dir", ""))
        elif path.is_file():
            rows.append((relative, "file", hashlib.sha256(path.read_bytes()).hexdigest()))
        else:
            rows.append((relative, "other", ""))
    return tuple(rows)


def _strict_diagnostic(result: subprocess.CompletedProcess[Any]) -> str:
    chunks: list[bytes] = []
    for value in (result.stdout, result.stderr):
        if value is None:
            continue
        if isinstance(value, str):
            value = value.encode("utf-8", "strict")
        if not isinstance(value, bytes):
            raise FactoryContractError("factory capability probe returned invalid output")
        chunks.append(value)
    raw = b"\n".join(chunks)
    if len(raw) > _MAX_DIAGNOSTIC_BYTES or b"\x00" in raw:
        raise FactoryContractError("factory capability probe output exceeds bounds")
    try:
        return raw.decode("utf-8", "strict").strip()
    except UnicodeDecodeError as exc:
        raise FactoryContractError("factory capability probe output is not UTF-8") from exc


def _terminate_bounded_process(process: subprocess.Popen[bytes]) -> None:
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError, OSError):
        try:
            process.kill()
        except (ProcessLookupError, OSError):
            pass


def _run_bounded(
    args: Sequence[str],
    *,
    cwd: Path | None,
    env: Mapping[str, str],
    timeout: float,
    output_limit: int,
) -> subprocess.CompletedProcess[bytes]:
    process = subprocess.Popen(
        list(args),
        cwd=cwd,
        env=dict(env),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        shell=False,
        start_new_session=True,
    )
    retained = {"stdout": bytearray(), "stderr": bytearray()}
    total = 0
    lock = threading.Lock()
    overflow = threading.Event()

    def drain(name: str, stream: Any) -> None:
        nonlocal total
        while True:
            chunk = stream.read(64 * 1024)
            if not chunk:
                return
            with lock:
                remaining = output_limit - total
                if remaining > 0:
                    kept = chunk[:remaining]
                    retained[name].extend(kept)
                    total += len(kept)
                if len(chunk) > max(remaining, 0) and not overflow.is_set():
                    overflow.set()
                    _terminate_bounded_process(process)

    threads = [
        threading.Thread(target=drain, args=("stdout", process.stdout), daemon=True),
        threading.Thread(target=drain, args=("stderr", process.stderr), daemon=True),
    ]
    for thread in threads:
        thread.start()
    try:
        process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        _terminate_bounded_process(process)
        process.wait()
        for thread in threads:
            thread.join(timeout=1)
        raise
    for thread in threads:
        thread.join(timeout=1)
    if any(thread.is_alive() for thread in threads):
        _terminate_bounded_process(process)
        for thread in threads:
            thread.join(timeout=1)
    if any(thread.is_alive() for thread in threads):
        raise FactoryContractError("factory command output could not be drained")
    if overflow.is_set():
        raise FactoryContractError("factory command output exceeds bounds")
    return subprocess.CompletedProcess(
        list(args),
        process.returncode,
        stdout=bytes(retained["stdout"]),
        stderr=bytes(retained["stderr"]),
    )


def _invoke_bounded_or_injected(
    runner: Runner,
    args: Sequence[str],
    *,
    cwd: Path | None = None,
    env: Mapping[str, str],
    timeout: float,
    output_limit: int,
) -> subprocess.CompletedProcess[Any]:
    if runner is subprocess.run:
        return _run_bounded(
            args,
            cwd=cwd,
            env=env,
            timeout=timeout,
            output_limit=output_limit,
        )
    kwargs: dict[str, Any] = {
        "env": dict(env),
        "stdin": subprocess.DEVNULL,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
        "timeout": timeout,
        "check": False,
        "shell": False,
        "start_new_session": True,
    }
    if cwd is not None:
        kwargs["cwd"] = cwd
    return runner(
        list(args),
        **kwargs,
    )


def _probe_environment(root: Path) -> dict[str, str]:
    path = os.environ.get("PATH", "")
    return {
        "PATH": path,
        "HOME": str(root / "home"),
        "XDG_CONFIG_HOME": str(root / "xdg-config"),
        "XDG_DATA_HOME": str(root / "xdg-data"),
        "XDG_CACHE_HOME": str(root / "xdg-cache"),
        "TMPDIR": str(root / "tmp"),
        "LANG": "C.UTF-8",
        "LC_ALL": "C.UTF-8",
    }


def probe_factory_capabilities(entrypoint: Path, *, runner: Runner = subprocess.run) -> None:
    with tempfile.TemporaryDirectory(prefix="mimir-factory-probe-") as temporary:
        root = Path(temporary)
        repo = root / "repo"
        repo.mkdir()
        for name in ("home", "xdg-config", "xdg-data", "xdg-cache", "tmp"):
            (root / name).mkdir()
        baseline = _tree_manifest(repo)

        def invoke(args: Sequence[str]) -> tuple[subprocess.CompletedProcess[Any], str]:
            try:
                result = _invoke_bounded_or_injected(
                    runner,
                    ["node", str(entrypoint), *args],
                    cwd=repo,
                    env=_probe_environment(root),
                    timeout=5,
                    output_limit=_MAX_DIAGNOSTIC_BYTES,
                )
            except subprocess.TimeoutExpired as exc:
                raise FactoryContractError("factory capability probe timed out") from exc
            if _tree_manifest(repo) != baseline:
                raise FactoryContractError("factory capability probe mutated its scratch repository")
            if result.returncode <= 0:
                raise FactoryContractError("factory capability probe did not fail normally")
            return result, _strict_diagnostic(result)

        _, unknown = invoke((_UNKNOWN_PROBE,))
        if _UNKNOWN_PROBE not in unknown or _UNKNOWN_STRUCTURE.search(unknown) is None:
            raise FactoryContractError("factory unknown-command control was not structural")
        for command, argv in FACTORY_COMMANDS:
            _, diagnostic = invoke(argv)
            if not diagnostic:
                raise FactoryContractError(f"factory capability probe failed for {command}")
            if _UNKNOWN_STRUCTURE.search(diagnostic) is not None:
                raise FactoryContractError(f"factory capability probe treated {command} as unknown")
            unknown_form = unknown.replace(_UNKNOWN_PROBE, command)
            if diagnostic == unknown_form or diagnostic.startswith(unknown_form):
                raise FactoryContractError(f"factory capability probe matched unknown form for {command}")


@dataclass(frozen=True)
class FeatureFactoryBackend:
    entrypoint: str = field(
        default_factory=lambda: os.environ.get(
            "MIMIR_FACTORY_ENTRYPOINT", DEFAULT_FACTORY_ENTRYPOINT
        )
    )
    name: str = "feature_factory"
    checkout_shape: CheckoutShape = CheckoutShape.ISOLATED_CLONE
    poll_interval_s: int = 10
    runner: Runner = field(default=subprocess.run, compare=False, repr=False)
    host: str = "opencode"
    model: str | None = None
    test_env: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.host, str) or self.host not in {"opencode", "claude_code"}:
            raise FactoryContractError("invalid factory host")
        if self.model is not None:
            from ...claude_code import resolve_model
            if self.host != "claude_code":
                raise FactoryContractError("factory model requires claude_code host")
            resolve_model(None, self.model)

    def capabilities(self) -> Caps:
        from ..execution_policy import CLAUDE_FACTORY, OPENCODE_FACTORY
        return Caps(
            tool_category="feature-factory",
            persistent_sessions=True,
            json_output=True,
            native_pr_creation=True,
            quota_pool="claude_code" if self.host == "claude_code" else None,
            execution=CLAUDE_FACTORY if self.host == "claude_code" else OPENCODE_FACTORY,
        )

    def admit(self) -> Path:
        resolved = resolve_factory_entrypoint(self.entrypoint, host=self.host)
        probe_factory_capabilities(resolved, runner=self.runner)
        return resolved

    def work_spec(
        self,
        order: WorkOrder,
        *,
        attempt: int,
        repo_url: str,
        base_ref: str,
        branch: str,
        test_command: str,
        session: str | None = None,
        run_id: str | None = None,
        max_retries: int | None = None,
    ) -> WorkSpec:
        if self.host == "claude_code":
            return self._claude_work_spec(order, attempt=attempt, repo_url=repo_url,
                base_ref=base_ref, branch=branch, test_command=test_command,
                session=session, run_id=run_id, max_retries=max_retries)
        from mimir.config import model_spec_at_call_time
        from mimir_cultivate.opencode import OpenCodeConfigError, resolve_daemon_model

        try:
            values = {**os.environ, **order.env}
            model_home = values.get("MIMIR_HOME")
            values.setdefault("MIMIR_MODEL_SPEC", model_spec_at_call_time(Path(model_home) if model_home else None))
            model = resolve_daemon_model(values)
        except OpenCodeConfigError as exc:
            raise FactoryContractError(
                f"feature_factory_opencode_resolution_failed:{exc.reason_code}"
            ) from exc
        if session is not None:
            raise FactoryContractError("reattach the existing daemon session without another feature command")
        run_id = run_id or epic_run_id(order.issue_id)
        if _RUN_ID.fullmatch(run_id) is None:
            raise FactoryContractError("factory launch run_id has an invalid shape")
        work_item_json = order.env.get("MIMIR_WORK_ITEM_JSON")
        if work_item_json is not None:
            try:
                work_item = json.loads(work_item_json)
            except json.JSONDecodeError as exc:
                raise FactoryContractError("factory work item JSON is malformed") from exc
            if not isinstance(work_item, dict) or work_item.get("run_id") != run_id:
                raise FactoryContractError("factory work item run_id does not match the launch run_id")
        environment = deployment_rust_homes(self.test_env)
        if work_item_json is not None:
            environment["MIMIR_WORK_ITEM_JSON"] = work_item_json
        return WorkSpec(
            issue_id=order.issue_id,
            attempt=attempt,
            repo_url=repo_url,
            base_ref=base_ref,
            branch=branch,
            prompt=order.prompt,
            rules=order.rules,
            test_command=test_command,
            backend=self.name,
            timeout_s=order.timeout_s,
            env=environment,
            backend_config={
                "entrypoint": str(self.entrypoint),
                "run_id": run_id,
                "model": f"{model['providerID']}/{model['id']}",
                "variant": model.get("variant"),
                "pass_env": tuple(environment),
                "publishing_identity": order.env.get(FACTORY_PUBLISHING_IDENTITY_ENV),
            },
            local_checkout=order.checkout,
            session_request=SessionRequest("epic", model, self.feature_text(
                work_item_request(work_item_json, run_id), max_retries=max_retries)),
            output_root=order.transcript_root,
            execution=self.capabilities().execution,
        )

    def _claude_work_spec(self, order: WorkOrder, *, attempt: int, repo_url: str,
                         base_ref: str, branch: str, test_command: str,
                         session: str | None, run_id: str | None,
                          max_retries: int | None) -> WorkSpec:
        import uuid
        from mimir.config import model_spec_at_call_time
        from ...claude_code import leaf_environment, resolve_model, secret_scrubber
        from ...contained_execution import worker_python_argv
        from ...opencode import remember_execution_secrets
        from ..daemon_config import resolve_epic_credentials

        resolve_factory_entrypoint(self.entrypoint, host=self.host)
        if session is not None:
            raise FactoryContractError("Claude factory recovery requires a fresh contained host")
        values = {**os.environ, **order.env}
        remember_execution_secrets(values)
        credentials = resolve_epic_credentials({
            **values, "MIMIR_FACTORY_PUBLISHING_IDENTITY": order.env.get(FACTORY_PUBLISHING_IDENTITY_ENV),
        }, repository_config={}).environment()
        environment = {**leaf_environment(values), **credentials}
        for name in ("MIMIR_WORK_ITEM_JSON", "GIT_AUTHOR_NAME", "GIT_AUTHOR_EMAIL",
                     "GIT_COMMITTER_NAME", "GIT_COMMITTER_EMAIL"):
            if name in order.env:
                environment[name] = order.env[name]
        remember_execution_secrets(environment)
        run_id = run_id or epic_run_id(order.issue_id)
        request = self.feature_text(
            work_item_request(environment.get("MIMIR_WORK_ITEM_JSON"), run_id),
            max_retries=max_retries)
        if "MIMIR_WORK_ITEM_JSON" in environment:
            item = json.loads(environment["MIMIR_WORK_ITEM_JSON"])
            if not isinstance(item, dict) or item.get("run_id") != run_id:
                raise FactoryContractError("factory work item run_id does not match the launch run_id")
        configured = values.get("MIMIR_MODEL_SPEC")
        if configured is None:
            home = values.get("MIMIR_HOME")
            configured = model_spec_at_call_time(Path(home) if home else None)
        model = resolve_model(configured, self.model)
        identifier = str(uuid.uuid4())
        payload = {"entrypoint": str(self.entrypoint), "session": identifier,
                   "request": request, "model": model}
        item = json.loads(environment.get("MIMIR_WORK_ITEM_JSON", "{}"))
        if item.get("source_unresolved") is True:
            environment.pop("MIMIR_WORK_ITEM_JSON", None)
        return WorkSpec(
            issue_id=order.issue_id, attempt=attempt, repo_url=repo_url, base_ref=base_ref,
            branch=branch, prompt=secret_scrubber(values).scrub_text(order.prompt),
            rules=None, test_command=test_command, backend=self.name, timeout_s=order.timeout_s,
            env=environment, backend_config={
                "entrypoint": str(self.entrypoint), "host": self.host, "run_id": run_id,
                "model": model, "lock_session": f"claude-code:{identifier}",
                "launch_generation": identifier, "worker_identifier": identifier,
                "pass_env": tuple(environment),
                "publishing_identity": credentials[FACTORY_PUBLISHING_IDENTITY_ENV],
            }, local_checkout=order.checkout,
            local_argv=tuple(worker_python_argv(
                "mimir_cultivate.worklink.claude_factory_host", json.dumps(payload))),
            output_root=order.transcript_root, execution=self.capabilities().execution,
        )

    @staticmethod
    def feature_text(run_id: str, *, max_retries: int | None = None) -> str:
        if (_RUN_ID.fullmatch(run_id) is None
                and re.fullmatch(r"https://[A-Za-z0-9._~:/?#@!$&'()*+,;=%-]+", run_id) is None):
            raise FactoryContractError("factory launch run_id has an invalid shape")
        retries = _factory_max_retries() if max_retries is None else max_retries
        if type(retries) is not int or not 0 < retries <= _MAX_FACTORY_MAX_RETRIES:
            raise FactoryContractError("factory retry budget is invalid")
        # The budget is frozen into run state by ``factory init``, so record what
        # this launch actually resolved rather than what the environment intended.
        log.info("factory launch %s: retry budget %d", run_id, retries)
        return f"--autonomous --max-retries {retries} {run_id}"

    def initialize(self, run_id: str, *, operator_checkout: Path, base_ref: str,
                   publishing_identity: str, git_settings: Sequence[tuple[str, str]] = (),
                   timeout_s: float = 60, credentials: Mapping[str, str] | None = None,
                   max_retries: int | None = None) -> FactoryStatus:
        """Let factory create its sandbox before binding a session to its inode."""
        from ..daemon_config import resolve_epic_credentials

        publishing = resolve_epic_credentials({**(credentials or {}),
            "MIMIR_FACTORY_PUBLISHING_IDENTITY": publishing_identity}, repository_config={})
        retries = _factory_max_retries() if max_retries is None else max_retries
        if type(retries) is not int or not 0 < retries <= _MAX_FACTORY_MAX_RETRIES:
            raise FactoryContractError("factory retry budget is invalid")
        self._control(self.entrypoint, ("init", run_id, "--repo", str(operator_checkout),
            "--pr-base", base_ref, "--mode", "autonomous", "--max-retries", str(retries),
            "--publishing-identity", publishing_identity), sandbox=operator_checkout,
            git_settings=git_settings, timeout_s=timeout_s, credentials=publishing.environment())
        try:
            return self.status(run_id, sandbox=operator_checkout / ".factory-sandboxes" / run_id,
                               launcher=self.entrypoint)
        except (FactoryContractError, RuntimeError, OSError, ValueError) as exc:
            # The mutating init already returned the executor's terminal receipt.
            # A failed subsequent read cannot make that bounded writer active.
            exc.quiescent = True
            raise

    def _lock_contended_control(
        self, launcher: str | Path, args: Sequence[str], *, sandbox: Path,
    ) -> subprocess.CompletedProcess[Any]:
        try:
            return self._control(launcher, args, sandbox=sandbox)
        except FactoryContractError as exc:
            if _RUN_LOCK_TIMEOUT.search(str(exc)):
                raise FactoryRunLockContended(str(exc)) from exc
            raise

    def _control(
        self,
        launcher: str | Path,
        args: Sequence[str],
        *,
        sandbox: Path,
        git_settings: Sequence[tuple[str, str]] = (),
        timeout_s: float = 30,
        credentials: Mapping[str, str] | None = None,
    ) -> subprocess.CompletedProcess[Any]:
        entrypoint = resolve_factory_entrypoint(launcher, host=self.host)
        environment = _control_environment()
        if self.host == "claude_code":
            from ..daemon_config import resolve_daemon_credentials
            from ...opencode import remember_execution_secrets

            source = {**os.environ, **(credentials or {})}
            if credentials is not None and FACTORY_PUBLISHING_IDENTITY_ENV in credentials:
                source["MIMIR_FACTORY_PUBLISHING_IDENTITY"] = credentials[FACTORY_PUBLISHING_IDENTITY_ENV]
            publishing = resolve_daemon_credentials(source).environment()
            remember_execution_secrets(publishing)
            environment.update(publishing)
        if credentials is not None:
            if set(credentials) - {"GH_TOKEN", "GITHUB_TOKEN", FACTORY_PUBLISHING_IDENTITY_ENV}:
                raise FactoryContractError("factory control credential projection is invalid")
            environment.update(credentials)
        if git_settings:
            from ..daemon_sessions import session_environment

            trusted = session_environment({}, home=sandbox, git_settings=git_settings, credentials={})
            environment.update({key: value for key, value in trusted.items() if key.startswith("GIT_CONFIG_")})
        try:
            from ..worker_client import factory_checkout_for_path, run_factory_control

            command = ["node", str(entrypoint), *args]
            if factory_checkout_for_path(sandbox) is not None:
                from ...contained_execution import worker_python_argv

                # The CLI's full status and snapshot output grows with the run.
                # Project inside the owner process before crossing the 1 MiB pipe.
                result = run_factory_control(
                    sandbox, worker_python_argv(
                        "mimir_cultivate.worklink.factory_control_output",
                        "status" if args[0] == "status" else "other", *command),
                    env=environment, timeout=timeout_s,
                    output_limit=_MAX_STATUS_BYTES,
                    **({"initialize": True} if args[0] == "init" else {}),
                    **({"host": self.host} if self.host == "claude_code" else {}),
                )
            else:
                result = _invoke_bounded_or_injected(
                    self.runner, command, env=environment,
                    timeout=timeout_s, output_limit=_MAX_STATUS_BYTES,
                )
        except subprocess.TimeoutExpired as exc:
            error = FactoryContractError("factory control command timed out")
            error.quiescent = bool(getattr(exc, "quiescent", False))
            raise error from exc
        if args[0] == "status" and result.returncode == 0:
            stdout = result.stdout or b""
            if isinstance(stdout, str):
                stdout = stdout.encode("utf-8", "strict")
            if not isinstance(stdout, bytes) or len(stdout) > 256 * 1024:
                raise FactoryContractError("factory status projection exceeds 256 KiB")
            _strict_diagnostic(subprocess.CompletedProcess(result.args, 0, b"", result.stderr))
        else:
            _strict_diagnostic(result)
        if result.returncode != 0:
            detail = _strict_diagnostic(result)
            from mimir_cultivate.opencode import redact_daemon_output

            diagnostic = redact_daemon_output(detail).encode("utf-8")[:8192].decode("utf-8", "ignore")
            error = FactoryContractError(diagnostic or f"factory control exited {result.returncode}")
            error.quiescent = True
            raise error
        return result

    def status(self, run_id: str, *, sandbox: Path, launcher: str | Path) -> FactoryStatus:
        result = self._lock_contended_control(
            launcher,
            ("status", run_id, "--repo", str(sandbox), "--json"),
            sandbox=sandbox,
        )
        stdout = result.stdout if result.stdout is not None else b""
        return parse_factory_status(stdout)

    def resume(
        self,
        run_id: str,
        *,
        session: str,
        sandbox: Path,
        launcher: str | Path,
    ) -> FactoryStatus:
        self._control(
            launcher,
            ("resume", run_id, "--session", session, "--repo", str(sandbox)),
            sandbox=sandbox,
        )
        return self.status(run_id, sandbox=sandbox, launcher=launcher)

    def heartbeat(
        self,
        run_id: str,
        *,
        session: str,
        sandbox: Path,
        launcher: str | Path,
    ) -> None:
        self._lock_contended_control(
            launcher,
            ("heartbeat", run_id, "--session", session, "--repo", str(sandbox)),
            sandbox=sandbox,
        )

    def terminal(
        self,
        run_id: str,
        status: str,
        *,
        reason: str,
        sandbox: Path,
        launcher: str | Path,
    ) -> None:
        self._control(
            launcher,
            ("terminal", run_id, status, "--reason", reason, "--repo", str(sandbox)),
            sandbox=sandbox,
        )

    def snapshot(self, run_id: str, *, sandbox: Path, launcher: str | Path) -> None:
        # Status/terminal use the sandbox as --repo, but snapshot writes under
        # the operator root. Binding the path to this run prevents publishing
        # into the sandbox (where factory status cannot find the snapshot).
        if sandbox.parent.name != ".factory-sandboxes" or sandbox.name != run_id:
            raise FactoryContractError("factory snapshot requires this run's sandbox path")
        self._control(
            launcher,
            ("snapshot", run_id, "--repo", str(sandbox.parent.parent)),
            sandbox=sandbox,
        )

    def lock(
        self,
        run_id: str,
        action: str,
        *,
        session: str,
        sandbox: Path,
        launcher: str | Path,
    ) -> None:
        if action not in {"claim", "steal", "release"}:
            raise ValueError("factory lock action must be claim, steal, or release")
        self._control(
            launcher,
            ("lock", run_id, action, "--session", session, "--repo", str(sandbox)),
            sandbox=sandbox,
        )

    async def interpret(self, order: WorkOrder, result: object) -> RawResult:
        if not isinstance(result, ComputeResult):
            raise TypeError("FeatureFactoryBackend.interpret expects ComputeResult")
        from mimir_cultivate.opencode import redact_daemon_output
        if self.host == "claude_code":
            from ...claude_code import parse_stream, secret_scrubber
            if result.launch_error or result.timed_out or result.output_overflow or result.output_truncated:
                return RawResult(-1, None, "failed", "Claude factory host output is incomplete")
            parsed = parse_stream(result.stdout, result.exit_code)
            detail = secret_scrubber({**os.environ, **order.env}).scrub_text(parsed.error or "")
            return RawResult(result.exit_code, None,
                "interrupted" if parsed.status == "success" else parsed.status,
                redact_daemon_output(detail) or None, retry_after_ms=parsed.retry_after_ms)

        sid = result.handle.opencode_session_id if result.handle else (
            result.session_outcome.opencode_session_id if result.session_outcome else None)
        if result.launch_error:
            return RawResult(-1, None, "backend_error", redact_daemon_output(result.launch_error),
                             opencode_session_id=sid)
        if result.timed_out:
            return RawResult(-1, None, "failed", "OpenCode host deadline exceeded", opencode_session_id=sid)
        outcome = result.session_outcome
        if outcome is None:
            return RawResult(-1, None, "backend_error", "OpenCode host outcome is missing", opencode_session_id=sid)
        error = result.session_error or outcome.error
        detail = redact_daemon_output(f"{error.type}: {error.message}") if error else None
        if outcome.execution_state not in {"succeeded", "interrupted"}:
            return RawResult(1, None, "failed", detail or "OpenCode host did not complete", opencode_session_id=sid)
        return RawResult(0, None, "interrupted", detail, opencode_session_id=sid)


# feature-factory 0.8.0+'s own variable, read by the factory CHILD. Distinct from
# mimir's operator-facing ``MIMIR_FACTORY_PUBLISHING_IDENTITY``, which selects the
# identity on the controller side; the resolved value is forwarded under this name.
FACTORY_PUBLISHING_IDENTITY_ENV = "FACTORY_PUBLISHING_IDENTITY"


def _control_environment() -> dict[str, str]:
    allowed = {
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "SHELL",
        "LANG",
        "TERM",
        "TMPDIR",
        "TMP",
        "TEMP",
        "TZ",
        "NODE_EXTRA_CA_CERTS",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        # feature-factory 0.8.0+ reads the declared publishing identity from this
        # inherited variable and compares it against ``gh api /user``. The mimir
        # repository is published from two accounts -- ``jasoncarreira`` from a
        # maintainer's checkout and a bot's own checkout -- so the
        # deployment must select the identity.
        #
        # It MUST be allow-listed here or the deployment can export it and the driver
        # never sees it. The symptom of the omission is a Gate 1 park that reads as a
        # deployment misconfiguration rather than a stripped variable.
        #
        # The value must never be derived from ``gh``, the token, or any command
        # result: an expectation read from the credential being checked always
        # matches, and the guard stops guarding.
        FACTORY_PUBLISHING_IDENTITY_ENV,
    }
    return {
        key: value
        for key, value in os.environ.items()
        if key in allowed or key.startswith(("LC_", "XDG_"))
    }


def epic_run_id(issue_id: int) -> str:
    if isinstance(issue_id, bool) or issue_id <= 0:
        raise ValueError("factory issue id must be positive")
    run_id = f"chainlink-{issue_id}"
    if _RUN_ID.fullmatch(run_id) is None:
        raise ValueError("factory issue id does not produce a valid run id")
    return run_id
