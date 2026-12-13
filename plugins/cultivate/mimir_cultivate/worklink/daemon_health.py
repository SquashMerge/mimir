"""Local, read-only native login inspection and credential-free health."""
from __future__ import annotations

import json
import os
import re
import sqlite3
import stat
import time
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

from mimir.worklink_daemon_activation import resolve_activation
from .daemon_client import DaemonClientError, OpenCodeDaemonClient
from .daemon_config import DAEMON_URL, parse_launch_snapshot, snapshot_matches
from .daemon_service import RuntimePaths, atomic_json, directory_fd, read_json
from .identities import WorklinkIdentities, get_identities
from .tool_pins import OPENCODE_VERSION

LOGIN_STATES = frozenset({"missing", "inactive", "malformed", "zero_expiry", "locally_unexpired",
                          "refreshable_unverified", "expired_no_refresh", "unavailable"})
ALLOWED_LOGIN = frozenset({"locally_unexpired", "refreshable_unverified"})
TELEMETRY_STATES = frozenset({"off", "metrics_only", "content_on", "disabled_sensitive_otlp"})
STATUS_FIELDS = frozenset({"version", "launch_generation", "checked_at_ms", "daemon_state", "daemon_version",
                           "login_state", "login_expires_at_ms", "telemetry_state"})
ZOMBIE_FIELDS = frozenset({"zombie_count", "zombie_parents"})
DEFAULT_ZOMBIE_THRESHOLD = 100
DAEMON_BINARIES = frozenset({"opencode", "opencode-pty"})


@dataclass(frozen=True)
class ZombieParent:
    parent_pid: int
    binary: str
    start_ticks: int
    count: int

    def public(self) -> dict[str, object]:
        return {"parent_pid": self.parent_pid, "binary": self.binary, "count": self.count}


def count_daemon_zombies(*, uid: int, proc: Path = Path("/proc")) -> list[ZombieParent] | None:
    """Count direct defunct children of this service UID's native daemons.

    Read stat/exe only, never command lines or environments. Linux comm may
    contain spaces and parentheses, so split after its LAST closing parenthesis.
    Processes can vanish mid-scan; inaccessible procfs is unknown, not zero.
    """
    parents: dict[int, tuple[str, int]] = {}
    children: dict[int, int] = {}
    try:
        with os.scandir(proc) as entries:
            for entry in entries:
                if not entry.name.isascii() or not entry.name.isdecimal():
                    continue
                path = proc / entry.name
                try:
                    owner = path.stat().st_uid
                    with (path / "stat").open() as handle:
                        fields = handle.read(4096).rsplit(")", 1)[1].split()
                    state, ppid, start = fields[0], int(fields[1]), int(fields[19])
                    if state == "Z":
                        children[ppid] = children.get(ppid, 0) + 1
                    elif owner == uid:
                        binary = Path(os.readlink(path / "exe")).name
                        if binary in DAEMON_BINARIES:
                            parents[int(entry.name)] = (binary, start)
                except FileNotFoundError:
                    continue
                except PermissionError:
                    return None
                except (OSError, ValueError, IndexError):
                    continue
    except OSError:
        return None
    return [ZombieParent(pid, binary, start, children.get(pid, 0))
            for pid, (binary, start) in sorted(parents.items())]


class ZombieMonitor:
    """Supervisor-owned crossing state; a reused PID is a new process."""

    def __init__(self, threshold: int = DEFAULT_ZOMBIE_THRESHOLD) -> None:
        if type(threshold) is not int or threshold < 1:
            raise ValueError("invalid zombie threshold")
        self.threshold = threshold
        self._above: set[tuple[int, int, str]] = set()

    def observe(self, parents: list[ZombieParent] | None) -> None:
        if parents is None:
            return  # Unknown samples must not re-arm an already emitted alert.
        above = set()
        for parent in parents:
            key = (parent.parent_pid, parent.start_ticks, parent.binary)
            if parent.count >= self.threshold:
                above.add(key)
                if key not in self._above:
                    # This clean-exec service has no controller EventLogger and
                    # cannot write agent-owned events.jsonl. Emit structured s6
                    # service telemetry instead, without process args or paths.
                    try:
                        print(json.dumps({"type": "worklink_daemon_zombies", **parent.public()}), flush=True)
                    except OSError:
                        pass  # Telemetry failure must not stop the shared daemon.
        self._above = above


@dataclass(frozen=True)
class NativeLogin:
    state: str
    expires_at_ms: int | None = None


def now_ms() -> int:
    return time.time_ns() // 1_000_000


SUPPORTED_METHODS = frozenset({"chatgpt-headless", "chatgpt-browser"})


def classify_native(value: object, method: object, *, now: int) -> NativeLogin:
    """Classify one active ``openai`` credential row.

    ``method`` is the row's ``method_id`` column. A native ``auth login`` sets
    it; OpenCode 2.5.1's ``POST /api/credential`` (the supported import the
    controller reconcile uses) leaves it NULL and records the method only as
    the value's ``methodID``. A NULL column therefore defers to the value; a
    present column must still be supported and agree with it.
    """
    if (not isinstance(value, str) or len(value.encode("utf-8")) > 65536
            or (method is not None and method not in SUPPORTED_METHODS)):
        return NativeLogin("malformed")
    try:
        credential = json.loads(value)
    except (ValueError, RecursionError):
        return NativeLogin("malformed")
    if not isinstance(credential, dict):
        return NativeLogin("malformed")
    if method is None:
        method = credential.get("methodID")
        if not isinstance(method, str) or method not in SUPPORTED_METHODS:
            return NativeLogin("malformed")
    expires = credential.get("expires")
    access = credential.get("access")
    refresh = credential.get("refresh")
    if (credential.get("type") != "oauth" or credential.get("methodID") != method
            or not isinstance(access, str) or not access.strip()
            or any(ord(c) < 32 for c in access)
            or type(expires) is not int or not 0 <= expires <= 9007199254740991
            or (refresh is not None and (not isinstance(refresh, str)
                                        or any(ord(c) < 32 for c in refresh)))):
        return NativeLogin("malformed")
    if expires == 0:
        # Only this caller's openai ChatGPT OAuth methods support the deliberate
        # no-refresh sentinel. It does not make an expired JWT healthy.
        from ..opencode import _jwt_exp

        jwt_expiry = _jwt_exp(access) * 1000
        metadata = credential.get("metadata")
        account = metadata.get("accountID") if isinstance(metadata, dict) else None
        if (jwt_expiry <= 0 or not refresh or not refresh.strip()
                or not isinstance(account, str) or not account.strip()
                or any(ord(c) < 32 for c in account)):
            return NativeLogin("zero_expiry", expires)
        return NativeLogin("locally_unexpired" if jwt_expiry > now + 5000 else "expired_no_refresh", jwt_expiry)
    if expires > now + 5000:
        return NativeLogin("locally_unexpired", expires)
    if refresh and refresh.strip():
        return NativeLogin("refreshable_unverified", expires)
    return NativeLogin("expired_no_refresh", expires)


def inspect_native_login(path: Path, *, uid: int, now: int | None = None) -> NativeLogin:
    """Open the native table read-only; never refresh or return its values.

    A pinned directory descriptor prevents parent substitution. SQLite owns its
    WAL locking and migrations; immutable mode would incorrectly ignore WAL.
    Bound the selected value in SQL before materializing it in Python.
    """
    try:
        with directory_fd(path.parent) as parent:
            info = os.stat(path.name, dir_fd=parent, follow_symlinks=False)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != uid or info.st_mode & 0o077
                    or info.st_nlink != 1):
                return NativeLogin("unavailable")
            connection = sqlite3.connect(f"file:/proc/self/fd/{parent}/{path.name}?mode=ro", uri=True, timeout=1)
            try:
                connection.execute("PRAGMA query_only=ON")
                connection.execute("PRAGMA busy_timeout=1000")
                if not connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='credential'").fetchone():
                    return NativeLogin("missing")
                rows = connection.execute(
                    "SELECT method_id, CASE WHEN length(CAST(value AS BLOB)) <= 65536 THEN value ELSE NULL END "
                    "FROM credential WHERE integration_id='openai' AND active=1 LIMIT 2"
                ).fetchall()
                if not rows:
                    inactive = connection.execute(
                        "SELECT 1 FROM credential WHERE integration_id='openai' AND active=0 LIMIT 1"
                    ).fetchone()
                    return NativeLogin("inactive" if inactive else "missing")
                if len(rows) != 1:
                    return NativeLogin("malformed")
                return classify_native(rows[0][1], rows[0][0], now=now_ms() if now is None else now)
            finally:
                connection.close()
    except FileNotFoundError:
        return NativeLogin("missing")
    except (OSError, sqlite3.Error, ValueError):
        return NativeLogin("unavailable")


def validate_generation(value: object) -> str:
    if not isinstance(value, str) or str(UUID(value)) != value:
        raise ValueError("invalid daemon generation")
    return value


def parse_status(payload: object, *, now: int | None = None) -> dict[str, object]:
    if (not isinstance(payload, dict) or set(payload) not in (STATUS_FIELDS, STATUS_FIELDS | ZOMBIE_FIELDS)
            or type(payload["version"]) is not int or payload["version"] != 1):
        raise ValueError("invalid daemon status")
    validate_generation(payload["launch_generation"])
    checked = payload["checked_at_ms"]
    current = now_ms() if now is None else now
    version = payload["daemon_version"]
    expiry = payload["login_expires_at_ms"]
    if (type(checked) is not int or not 0 <= checked <= current + 5000 or current - checked > 15000
            or payload["daemon_state"] not in {"starting", "ready", "down", "version_mismatch"}
            or payload["login_state"] not in LOGIN_STATES
            or payload["telemetry_state"] not in TELEMETRY_STATES
            or (version is not None and (not isinstance(version, str) or len(version.encode()) > 128
                                        or re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version) is None))
            or (expiry is not None and (type(expiry) is not int or not 0 <= expiry <= 9007199254740991))
            or (payload["daemon_state"] == "ready" and version != OPENCODE_VERSION)):
        raise ValueError("invalid daemon status")
    if ZOMBIE_FIELDS <= payload.keys():
        count, parents = payload["zombie_count"], payload["zombie_parents"]
        if (count is not None and (type(count) is not int or count < 0)
                or not isinstance(parents, list) or len(parents) > 128):
            raise ValueError("invalid zombie status")
        pids = set()
        for parent in parents:
            if (not isinstance(parent, dict) or set(parent) != {"parent_pid", "binary", "count"}
                    or type(parent["parent_pid"]) is not int or parent["parent_pid"] < 1
                    or parent["parent_pid"] in pids
                    or parent["binary"] not in DAEMON_BINARIES
                    or type(parent["count"]) is not int or parent["count"] < 0):
                raise ValueError("invalid zombie status")
            pids.add(parent["parent_pid"])
        if (count is None and parents) or (count is not None and count != sum(p["count"] for p in parents)):
            raise ValueError("invalid zombie status")
    return dict(payload)


def load_api(paths: RuntimePaths, *, uid: int, controller: bool = False) -> dict[str, str]:
    payload = read_json(paths.controller_api if controller else paths.api, uid=uid, mode=0o600)
    if (not isinstance(payload, dict) or set(payload) != {"version", "url", "username", "password"}
            or type(payload["version"]) is not int or payload["version"] != 1
            or payload["url"] != DAEMON_URL or payload["username"] != "opencode"
            or not isinstance(payload["password"], str) or not payload["password"]
            or any(ord(c) < 33 for c in payload["password"])):
        raise ValueError("invalid daemon API configuration")
    return payload


async def inspect_and_publish(paths: RuntimePaths, identities: WorklinkIdentities, *, down: bool = False,
                              zombie_monitor: ZombieMonitor | None = None) -> None:
    launch = read_json(paths.daemon / "launch.json", uid=identities.worklink_uid, mode=0o600)
    if (not isinstance(launch, dict) or set(launch) != {"version", "launch_generation", "telemetry_state"}
            or type(launch["version"]) is not int or launch["version"] != 1
            or launch["telemetry_state"] not in TELEMETRY_STATES):
        raise ValueError("invalid daemon launch state")
    generation = validate_generation(launch["launch_generation"])
    state, version = "down", None
    if not down:
        try:
            api = load_api(paths, uid=identities.worklink_uid)
            async with OpenCodeDaemonClient(base_url=api["url"], username=api["username"],
                                           password=api["password"], timeout=2) as client:
                info = await client.info()
            version = info["version"]
            if len(version.encode()) > 128 or re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version) is None:
                version = None
            state = "ready" if version == OPENCODE_VERSION else "version_mismatch"
        except (OSError, ValueError, DaemonClientError):
            pass
    login = inspect_native_login(paths.daemon / "data/opencode/opencode.db", uid=identities.worklink_uid)
    parents = count_daemon_zombies(uid=identities.worklink_uid)
    if parents is not None and len(parents) > 128:
        parents = None  # Keep the existing bounded public status-file contract.
    if zombie_monitor is not None:
        zombie_monitor.observe(parents)
    payload = {"version": 1, "launch_generation": generation, "checked_at_ms": now_ms(),
               "daemon_state": state, "daemon_version": version, "login_state": login.state,
               "login_expires_at_ms": login.expires_at_ms, "telemetry_state": launch["telemetry_state"],
               "zombie_count": None if parents is None else sum(p.count for p in parents),
               "zombie_parents": [] if parents is None else [p.public() for p in parents]}
    atomic_json(paths.status, payload, uid=identities.worklink_uid, gid=identities.worklink_gid, mode=0o644)


def daemon_health(environ: dict[str, str], *, paths: RuntimePaths = RuntimePaths(),
                  identities: WorklinkIdentities | None = None) -> dict[str, object]:
    """Agent-side projection; disabled paths do not read any daemon files."""
    try:
        activation = resolve_activation(environ)
        if not activation.enabled:
            return {"daemon_enabled": False, "daemon_reason": activation.reason}
        identities = identities or get_identities()
        status = parse_status(read_json(paths.status, uid=identities.worklink_uid, mode=0o644))
        snapshot = parse_launch_snapshot(read_json(paths.snapshot, uid=identities.mimir_uid, mode=0o600))
        ready = status["daemon_state"] == "ready" and status["login_state"] in ALLOWED_LOGIN
        result = {"daemon_enabled": True, "ok": ready, **status}
        if status["login_state"] == "refreshable_unverified":
            result["daemon_warning"] = "Native login refresh is unverified; provider validity is not checked"
        if status["telemetry_state"] == "disabled_sensitive_otlp":
            result["telemetry_warning"] = "Worklink telemetry disabled: sensitive or invalid OTLP configuration"
        if not snapshot_matches(snapshot, environ, status["launch_generation"]):
            result.update(ok=False, daemon_error="bot_token_stale")
        return result
    except (OSError, ValueError, RuntimeError, TypeError, RecursionError):
        return {"daemon_enabled": True, "ok": False, "daemon_error": "daemon_status_unavailable"}
