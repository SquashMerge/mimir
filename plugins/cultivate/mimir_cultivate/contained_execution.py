from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import json
import os
from pathlib import Path
import posixpath
import re
from typing import TYPE_CHECKING, Any, Callable

from mimir.output_capture import OutputSink, open_output_pair

if TYPE_CHECKING:
    from .worklink.worker_client import CheckoutCapability, WorkerProjection

WorkerClient: Any = None


class SessionCleanupError(RuntimeError):
    """The owned session must retain its checkout and recovery identity."""

    def __init__(self, handle: Any) -> None:
        super().__init__("session quiescence unverified; retain checkout")
        self.handle = handle


class SessionCancelledError(asyncio.CancelledError):
    def __init__(self, handle: Any, verified: bool) -> None:
        super().__init__("contained session cancelled")
        self.handle = handle
        self.verified = verified

__all__ = (
    "CollectedExecutionResult",
    "SensitiveMaterialScrubber",
    "base_worker_environment",
    "execute_contained",
    "heavy_lock_environment",
    "opencode_worker_environment",
    "worker_python_argv",
)

_RUNTIME_HOME_ROOT = Path("/var/lib/mimir-worklink/homes")
_REDACTION = b"<redacted>"
WORKER_PYTHON = "/opt/mimir-worklink/venv/bin/python"


def worker_python_argv(module: str, *args: str) -> list[str]:
    """Use the installed worker package, never controller-home code or Python."""
    return [WORKER_PYTHON, "-I", "-m", module, *args]


@dataclass(frozen=True)
class CollectedExecutionResult:
    exit_code: int | None
    stdout: bytes
    stderr: bytes
    timed_out: bool
    output_overflow: bool
    stdout_dropped_bytes: int
    stderr_dropped_bytes: int
    children_reaped: bool = False


HEAVY_LOCK_ENV = "MIMIR_HEAVY_LOCK_FILE"
HEAVY_LOCK_TIMEOUT_ENV = "MIMIR_HEAVY_LOCK_TIMEOUT"
HEAVY_LOCK_TIER_ENV = "MIMIR_HEAVY_TIER"
HEAVY_MAIN_SLOTS_ENV = "MIMIR_HEAVY_MAIN_SLOTS"
HEAVY_LOCK_TIERS = ("medium", "large")
_HEAVY_LOCK_PATH = re.compile(r"/[A-Za-z0-9._/-]{1,1023}\Z")
_CONTROLLER_HOME = "/home/mimir"


def validate_heavy_lock_timeout(value: str) -> str:
    """Validate the shared lease's total queue-and-run budget, in seconds."""
    if not isinstance(value, str) or re.fullmatch(r"[0-9]+", value) is None:
        raise ValueError(f"{HEAVY_LOCK_TIMEOUT_ENV} must be ASCII digits in range 60..86400")
    # Bound conversion even for very long inputs, while allowing leading zeros.
    significant = value.lstrip("0") or "0"
    if len(significant) > 5 or not 60 <= int(significant) <= 86400:
        raise ValueError(f"{HEAVY_LOCK_TIMEOUT_ENV} must be ASCII digits in range 60..86400")
    return value


def validate_heavy_lock_tier(value: str) -> str:
    """Validate the lease tier: medium takes one main slot, large takes all."""
    if value not in HEAVY_LOCK_TIERS:
        raise ValueError(f"{HEAVY_LOCK_TIER_ENV} must be medium or large")
    return value


def validate_heavy_main_slots(value: str) -> str:
    """Use the lease helper's integer parsing and preserve the configured value."""
    try:
        slots = int(value or "2")  # The helper treats an empty value as default.
    except ValueError:
        slots = 0
    if not 2 <= slots <= 8:
        raise ValueError(f"{HEAVY_MAIN_SLOTS_ENV} must be an integer from 2 to 8")
    return value


def heavy_lock_environment(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """The operator's shared heavy-run lease settings, for every Worklink command.

    scripts/heavy_run.sh serializes heavy commands across the host and its
    containers through a directory both can write. The controller's lease path
    and optional timeout, tier, class and main slot count are not credentials.
    Without the path, builders and gates cannot join the operator's lease and no
    settings are forwarded. Invalid settings for a configured lease fail closed.
    Unset settings keep the helper's defaults.
    """
    from mimir.heavy_run.heavy_run import EXCLUSIVE_CLASS_ENV, validate_exclusive_class

    environ = os.environ if environ is None else environ
    value = environ.get(HEAVY_LOCK_ENV, "")
    if not value:
        return {}
    normalized = posixpath.normpath(value)
    if (_HEAVY_LOCK_PATH.fullmatch(value) is None or normalized != value
            or normalized == _CONTROLLER_HOME or normalized.startswith(_CONTROLLER_HOME + "/")):
        raise ValueError(f"{HEAVY_LOCK_ENV} must be a normalized absolute path outside {_CONTROLLER_HOME}")
    result = {HEAVY_LOCK_ENV: value}
    if HEAVY_LOCK_TIMEOUT_ENV in environ:
        result[HEAVY_LOCK_TIMEOUT_ENV] = validate_heavy_lock_timeout(environ[HEAVY_LOCK_TIMEOUT_ENV])
    if HEAVY_LOCK_TIER_ENV in environ:
        result[HEAVY_LOCK_TIER_ENV] = validate_heavy_lock_tier(environ[HEAVY_LOCK_TIER_ENV])
    if EXCLUSIVE_CLASS_ENV in environ:
        result[EXCLUSIVE_CLASS_ENV] = validate_exclusive_class(environ[EXCLUSIVE_CLASS_ENV])
    if HEAVY_MAIN_SLOTS_ENV in environ:
        result[HEAVY_MAIN_SLOTS_ENV] = validate_heavy_main_slots(environ[HEAVY_MAIN_SLOTS_ENV])
    return result


def base_worker_environment(identifier: str) -> dict[str, str]:
    home = _RUNTIME_HOME_ROOT / identifier
    return {
        **heavy_lock_environment(),
        "USER": "worklink",
        "LOGNAME": "worklink",
        "SHELL": "/bin/sh",
        "PATH": "/usr/local/bin:/usr/bin:/bin",
        "LANG": "C.UTF-8",
        "LC_ALL": "C.UTF-8",
        "XDG_CONFIG_HOME": f"{home}/.config",
        "XDG_DATA_HOME": f"{home}/.local/share",
        "XDG_CACHE_HOME": f"{home}/.cache",
    }


def opencode_worker_environment(
    base: Mapping[str, str], invocation: Mapping[str, str]
) -> dict[str, str]:
    env = dict(base)
    if "HOME" in env:
        raise ValueError("worker HOME is assigned by the executor")
    config_home = env.get("XDG_CONFIG_HOME")
    if not config_home:
        raise ValueError("worker XDG_CONFIG_HOME is required")
    allowed = {
        "OPENCODE_PERMISSION",
        "OPENCODE_MODEL",
        "OPENCODE_PROVIDER",
        "OPENCODE_AGENT",
        "MIMIR_SPAWN_DEPTH",
    }
    unknown = set(invocation) - allowed
    if unknown:
        raise ValueError(f"OpenCode worker environment {sorted(unknown)[0]} is denied")
    for name, value in invocation.items():
        if not isinstance(value, str) or not value or "\x00" in value:
            raise ValueError(f"OpenCode worker environment {name} is invalid")
        env[name] = value
    env["OPENCODE_CONFIG"] = f"{config_home}/opencode/opencode.json"
    return env


class SensitiveMaterialScrubber:
    __slots__ = ("_materials",)

    def __init__(
        self,
        *,
        home: Path | str | None = None,
        checkout: Path | str | None = None,
        artifact_root: Path | str | None = None,
        source_paths: Sequence[Path | str] = (),
    ) -> None:
        self._materials: set[bytes] = set()
        controller_home = home if home is not None else os.environ.get("HOME")
        known_paths: list[Path | str] = list(source_paths)
        if controller_home is not None and str(controller_home):
            home_path = Path(controller_home).expanduser()
            config_root = home_path / ".config"
            data_root = home_path / ".local/share"
            known_paths.extend((
                config_root / "opencode/opencode.json",
                config_root / "opencode/opencode.jsonc",
                data_root / "opencode/auth.json",
            ))
        explicit_config = os.environ.get("OPENCODE_CONFIG")
        if explicit_config:
            known_paths.append(explicit_config)
        for path in (controller_home, checkout, artifact_root, *known_paths):
            if path is not None and str(path):
                self.add_path(path)

    def __repr__(self) -> str:
        return "SensitiveMaterialScrubber()"

    def add_path(self, path: Path | str) -> None:
        lexical = os.path.expanduser(os.fspath(path))
        forms = {lexical, str(Path(lexical).resolve(strict=False))}
        for value in tuple(forms):
            candidate = Path(value)
            if candidate.is_absolute():
                forms.add(candidate.as_uri())
        for value in tuple(forms):
            encoded = json.dumps(value, ensure_ascii=False)
            forms.add(encoded)
            forms.add(encoded[1:-1])
        for value in forms:
            self.add_scalar(value)

    def add_document(self, document: bytes | bytearray | memoryview | str) -> None:
        self._add(document)

    def add_scalar(self, value: bytes | bytearray | memoryview | str) -> None:
        self._add(value)

    def contains_sensitive(self, value: bytes | bytearray | memoryview | str) -> bool:
        payload = self._bytes(value)
        return any(material in payload for material in self._materials)

    def scrub_bytes(self, value: bytes | bytearray | memoryview | str) -> bytes:
        payload = self._bytes(value)
        for material in sorted(self._materials, key=len, reverse=True):
            payload = payload.replace(material, _REDACTION)
        return payload

    def scrub_text(
        self, value: bytes | bytearray | memoryview | str, *, errors: str = "replace"
    ) -> str:
        return self.scrub_bytes(value).decode("utf-8", errors=errors)

    def lookahead_bytes(self) -> int:
        """Bytes to read past a cut so a material spanning it is present in full."""
        if not self._materials:
            return 0
        return max(len(material) for material in self._materials) - 1

    def safe_truncation_length(
        self, value: bytes | bytearray | memoryview, limit: int
    ) -> int:
        """Largest cut at or below ``limit`` that no registered material spans.

        ``scrub_bytes`` replaces whole values, so a buffer cut through the middle
        of a material keeps a fragment that matches nothing and survives
        scrubbing verbatim. Truncation is the only step that produces such a
        fragment -- a value split across reads is reassembled before scrubbing --
        so the cut is where the boundary has to be enforced.

        ``value`` must extend ``lookahead_bytes()`` past ``limit`` wherever the
        source has that much left, so an occurrence spanning ``limit`` is present
        whole and can be located rather than inferred from its prefix. Inferring
        would move the cut for any tail that merely looks like the start of a
        material, which discards output no secret was ever in.
        """
        payload = self._bytes(value)
        cut = max(0, min(limit, len(payload)))
        while True:
            for material in self._materials:
                length = len(material)
                # The bounds admit only occurrences that start before ``cut`` and
                # end after it, so every hit genuinely spans the cut and sits
                # strictly earlier -- which is also why this terminates.
                found = payload.find(
                    material, max(0, cut - length + 1), cut + length - 1
                )
                if found != -1:
                    cut = found
                    break
            else:
                return cut

    def _add(self, value: bytes | bytearray | memoryview | str) -> None:
        payload = self._bytes(value)
        if payload:
            self._materials.add(payload)

    @staticmethod
    def _bytes(value: bytes | bytearray | memoryview | str) -> bytes:
        if isinstance(value, str):
            return value.encode("utf-8")
        return bytes(value)


def _worker_classes() -> tuple[Any, Any]:
    global WorkerClient
    from .worklink.worker_client import (
        WorkerClient as Client,
        WorkerProjection as Projection,
    )

    if WorkerClient is None:
        WorkerClient = Client
    return WorkerClient, Projection


async def execute_contained_session(directory: CheckoutCapability, request: Any, *,
                                    timeout_s: int, pass_env: Mapping[str, str] | None = None,
                                    stdout_limit: int = 1024 * 1024,
                                    on_session: Callable[[Any], None] | None = None,
                                    on_quiescence: Callable[[], None] | None = None) -> Any:
    """Use the shared daemon substrate without changing generic process dispatch."""
    from .worklink.compute import OpenCodeDaemonComputeBackend, admit_session
    from .worklink.backends.base import SessionAdmissionCancelled, SessionAdmissionError

    client_class, _ = _worker_classes()
    client = getattr(directory, "_contained_worker_client", None) or client_class(directory)
    backend = OpenCodeDaemonComputeBackend(client=client, stdout_limit=stdout_limit)
    handle = None
    try:
        try:
            handle = await admit_session(client, request, timeout_s=timeout_s, pass_env=dict(pass_env or {}))
        except (SessionAdmissionCancelled, SessionAdmissionError) as exc:
            handle = exc.handle
            if handle is not None and on_session is not None:
                on_session(handle)
            raise
        if on_session is not None:
            on_session(handle)
        result = await backend.wait(handle, timeout_s)
    except asyncio.CancelledError:
        if handle is None:
            raise
        verified = False
        try:
            await asyncio.shield(backend.cancel(handle))
            await asyncio.shield(backend.cleanup(handle))
            verified = True
            if on_quiescence is not None:
                on_quiescence()
        except (OSError, RuntimeError, ValueError):
            pass
        raise SessionCancelledError(handle, verified) from None
    except BaseException as failure:
        if handle is None:
            raise
        try:
            await asyncio.shield(backend.cancel(handle))
            await asyncio.shield(backend.cleanup(handle))
            if isinstance(failure, SessionAdmissionError):
                failure.quiescent = True
            if on_quiescence is not None:
                on_quiescence()
        except (OSError, RuntimeError, ValueError) as exc:
            raise SessionCleanupError(handle) from exc
        raise
    try:
        await asyncio.shield(backend.cleanup(handle))
        if on_quiescence is not None:
            on_quiescence()
    except (OSError, RuntimeError, ValueError) as exc:
        raise SessionCleanupError(handle) from exc
    return result


async def execute_contained(
    argv: Sequence[str],
    directory: CheckoutCapability,
    worker_env: Mapping[str, str],
    projections: Sequence[WorkerProjection] = (),
    *,
    identifier: str,
    home_projection_profile: str = "none",
    retirement: str = "process",
    timeout_s: float,
    stdout_limit: int,
    stderr_limit: int,
    scrubber: Any = None,
    stdout_sink: OutputSink | None = None,
    stderr_sink: OutputSink | None = None,
    stdout_path: Path | None = None,
    stderr_path: Path | None = None,
) -> CollectedExecutionResult:
    if stdout_limit <= 0 or stderr_limit <= 0:
        raise ValueError("worker output limits must be positive")
    if timeout_s <= 0:
        raise ValueError("worker timeout must be positive")
    if not isinstance(retirement, str) or retirement not in {"process", "contained_process_tree"}:
        raise ValueError("unknown worker retirement policy")
    if isinstance(argv, (str, bytes)) or not argv or not argv[0] or any(
        not isinstance(arg, str) or "\x00" in arg for arg in argv
    ):
        raise ValueError("worker command must contain non-empty NUL-free strings")
    if "HOME" in worker_env:
        raise ValueError("worker HOME is assigned by the executor")
    if "CLAUDE_CONFIG_DIR" in worker_env:
        raise ValueError("worker Claude config is assigned by the executor")
    if home_projection_profile == "claude_leaf" and {
        "GH_TOKEN", "GITHUB_TOKEN", "FACTORY_PUBLISHING_IDENTITY",
    }.intersection(worker_env):
        raise ValueError("Claude leaf refuses epic credentials")
    client_class, projection_class = _worker_classes()
    try:
        checked_projections = tuple(
            projection_class(path=item.path, document=item.document) for item in projections
        )
    except (AttributeError, TypeError, ValueError) as exc:
        raise ValueError("worker projection is invalid") from exc
    if len(checked_projections) > 2 or len(
        {item.path for item in checked_projections}
    ) != len(checked_projections):
        raise ValueError("worker projections must use at most two unique destinations")
    profiles = {
        "none": {},
        "claude_leaf": {".claude/.claude.json": {"hasCompletedOnboarding": True},
                        ".claude/settings.json": {"disableAllHooks": True}},
        "claude_factory": {".claude/.claude.json": {"hasCompletedOnboarding": True}},
    }
    if not isinstance(home_projection_profile, str) or home_projection_profile not in profiles:
        raise ValueError("unknown worker projection profile")
    expected = profiles[home_projection_profile]
    if {p.path for p in checked_projections} != set(expected):
        raise ValueError("worker projections do not match selected profile")
    for projection in checked_projections:
        if len(projection.document) > 1024 * 1024:
            raise ValueError("worker projection exceeds size limit")
        parsed = json.loads(projection.document)
        if parsed != expected[projection.path] or any(type(v) is not bool for v in parsed.values()):
            raise ValueError("worker projection must use generated configuration")

    opened_here = stdout_sink is None and stderr_sink is None
    if (stdout_sink is None) != (stderr_sink is None):
        raise ValueError("contained worker output sinks must be supplied together")
    if stdout_sink is None or stderr_sink is None:
        stdout_sink, stderr_sink = open_output_pair(
            stdout_path, stdout_limit, stderr_path, stderr_limit
        )
    client = (
        getattr(directory, "_contained_worker_client", None) or client_class(directory)
    )
    launch_task = asyncio.create_task(
        client.launch(
            local_checkout=directory.path,
            argv=tuple(argv),
            env=dict(worker_env),
            projections=checked_projections,
            **({"home_projection_profile": home_projection_profile} if home_projection_profile != "none" else {}),
            **({"retirement": retirement} if retirement != "process" else {}),
            identifier=identifier,
            timeout_s=timeout_s,
            stdout_sink=stdout_sink,
            stderr_sink=stderr_sink,
        )
    )
    try:
        process = await asyncio.shield(launch_task)
    except asyncio.CancelledError:
        # Do not abandon a launch after its request has crossed the socket.  Let
        # the identity-bound handshake settle, then cancel and reap that exact
        # worker before propagating cancellation to the caller.
        try:
            process = await asyncio.shield(launch_task)
        except BaseException:
            if opened_here:
                stdout_sink.close()
                stderr_sink.close()
            raise
        try:
            await asyncio.shield(client.cancel(identifier))
            await asyncio.shield(process.wait())
        finally:
            if opened_here:
                stdout_sink.close()
                stderr_sink.close()
        raise
    except BaseException:
        if opened_here:
            stdout_sink.close()
            stderr_sink.close()
        raise
    started = getattr(directory, "_contained_started", None)
    if started is not None:
        started(process)
    output_overflow = False
    cancel_task: asyncio.Task[None] | None = None

    async def cancel_for_overflow() -> None:
        try:
            await client.cancel(identifier)
        except RuntimeError:
            # The executor independently enforces the same cap and may have
            # already reaped the worker before this advisory cancellation lands.
            pass

    async def monitor_output() -> None:
        nonlocal output_overflow, cancel_task
        while True:
            overflow = await asyncio.to_thread(
                lambda: stdout_sink.overflowed() or stderr_sink.overflowed()
            )
            if overflow and not output_overflow:
                output_overflow = True
                cancel_task = asyncio.create_task(cancel_for_overflow())
            if overflow:
                lookahead = scrubber.lookahead_bytes() if scrubber is not None else 0
                stdout_sink.truncate_to_limit(lookahead)
                stderr_sink.truncate_to_limit(lookahead)
            await asyncio.sleep(0.01)

    async def collect() -> int | None:
        return await process.wait()

    monitor_task = asyncio.create_task(monitor_output())
    try:
        collect_task = asyncio.create_task(collect())
        timed_out = False
        try:
            try:
                exit_code = await asyncio.wait_for(asyncio.shield(collect_task), timeout_s)
            except TimeoutError:
                timed_out = True
                try:
                    await client.cancel(identifier)
                except Exception:
                    pass
                finally:
                    exit_code = await collect_task
        except asyncio.CancelledError:
            await asyncio.shield(client.cancel(identifier))
            try:
                await asyncio.shield(collect_task)
            finally:
                raise
        monitor_task.cancel()
        await asyncio.gather(monitor_task, return_exceptions=True)
        if cancel_task is not None:
            await cancel_task
        stdout, stdout_dropped = stdout_sink.read_bounded(scrubber=scrubber)
        stderr, stderr_dropped = stderr_sink.read_bounded(scrubber=scrubber)
        observed_overflow = (
            stdout_sink.did_overflow
            or stderr_sink.did_overflow
            or getattr(process, "output_overflow", False)
        )
        if observed_overflow and not output_overflow:
            output_overflow = True
            await cancel_for_overflow()
        stdout_sink.truncate_to_limit()
        stderr_sink.truncate_to_limit()
        return CollectedExecutionResult(
            exit_code=exit_code,
            stdout=stdout,
            stderr=stderr,
            timed_out=timed_out or getattr(process, "timed_out", False),
            output_overflow=output_overflow,
            stdout_dropped_bytes=stdout_dropped,
            stderr_dropped_bytes=stderr_dropped,
            children_reaped=getattr(process, "children_reaped", False),
        )
    finally:
        try:
            monitor_task.cancel()
            await asyncio.gather(monitor_task, return_exceptions=True)
            if cancel_task is not None:
                cancel_task.cancel()
                await asyncio.gather(cancel_task, return_exceptions=True)
        finally:
            if opened_here:
                stdout_sink.close()
                stderr_sink.close()
