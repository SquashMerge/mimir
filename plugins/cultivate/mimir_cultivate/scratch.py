"""Credential-free execution for live trusted turns without a PR workspace."""

from __future__ import annotations

import asyncio
from contextlib import nullcontext
from dataclasses import dataclass, field
import hashlib
import math
import os
from pathlib import Path
import time
from types import SimpleNamespace
from typing import Any
import uuid

from langchain.tools import ToolRuntime
from langchain_core.tools import tool

from mimir._context import get_turn_by_auth_carrier, is_same_turn_auth_carrier
from mimir.models import AuthContext
from mimir.tools.refusals import ToolPolicyRefusal
from .contained_execution import SensitiveMaterialScrubber, base_worker_environment, execute_contained
from .repository import (
    _CAPTURE_BYTES, _PATH, _RETURN_STDERR_CHARS, _RETURN_STDOUT_CHARS,
    _deployment_sccache_env, _safe_output, _safe_stderr_output, safe_log_event,
)
from .worklink.backends.opencode import validate_test_env
from .worklink.backends.registry import WorklinkConfig
from .worklink.jobs import repository_job_admission
from .worklink.worker_client import WorkerClient


@dataclass
class _Scratch:
    identifier: str = field(default_factory=lambda: str(uuid.uuid4()))
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


def _require_turn(context: Any, turn: Any) -> None:
    if (not is_same_turn_auth_carrier(turn, context) or getattr(turn, "_scratch_closed", False)):
        raise ToolPolicyRefusal("scratch_exec requires a live matching turn")
    context = turn.auth_with_plugin_state()
    if (getattr(context, "trigger", None) == "saga_session_end"
            or getattr(getattr(context, "service_authority", None), "canonical", None) == "synthesis"):
        raise ToolPolicyRefusal("scratch_exec is unavailable to synthesis turns")
    state = getattr(context, "ifc_state", None)
    if state is None or state.permission_has_untrusted_active_ingest(getattr(context, "ifc_labels", None)):
        raise ToolPolicyRefusal("scratch_exec requires an untainted turn with known integrity")
    if (getattr(context, "repo_review_state", None) is not None
            or getattr(context, "repo_pr_action_scope", None) is not None
            or getattr(context, "retained_factory_scope", None) is not None
            or any(getattr(getattr(context, name, None), "review_states", ()) for name in (
                "repo_pr_scope_registry", "server_discovered_pr_states",
            ))):
        raise ToolPolicyRefusal("scratch_exec is unavailable while a PR workspace or review snapshot is held")


async def cleanup_scratch(turn: Any) -> None:
    """Close admission first, then wait for the owned process tree to retire."""
    turn._scratch_closed = True
    scratch = getattr(turn, "_worklink_scratch", None)
    if scratch is not None:
        async with scratch.lock:
            await asyncio.to_thread(WorkerClient.for_scratch(scratch.identifier).delete_scratch)


@tool
async def scratch_exec(
    argv: tuple[str, ...], timeout_s: float = 300, heavy: bool = False,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Run argv as credential-free worklink in this turn's ephemeral scratch.

    For untainted non-synthesis turns with no PR lease or review snapshot.
    Use ["bash", "-lc", "<script>"] for shell commands. Files persist only within
    this turn; scratch is outside agent home and cannot access forge, messaging,
    or memory credentials. Default light calls serialize only within this turn;
    pass heavy=True for builds/tests to acquire the shared heavy lease.
    Timeout is capped at 300 seconds. Use repo_exec for PR lease commands.
    """
    started = time.monotonic()
    result = None
    scrubber = SensitiveMaterialScrubber(source_paths=(os.environ.get("MIMIR_HOME", ""),))
    for key in ("GH_TOKEN", "GITHUB_TOKEN"):
        if os.environ.get(key):
            scrubber.add_scalar(os.environ[key])
    try:
        context = getattr(runtime, "context", None)
        turn = get_turn_by_auth_carrier(context)
        _require_turn(context, turn)
        if (not isinstance(argv, tuple) or not argv or len(argv) > 1024
                or any(not isinstance(arg, str) or "\0" in arg for arg in argv)
                or not argv[0] or sum(len(arg.encode()) for arg in argv) > 32768):
            raise ToolPolicyRefusal("scratch_exec requires bounded nonempty argv")
        if (isinstance(timeout_s, bool) or not isinstance(timeout_s, (int, float))
                or not math.isfinite(timeout_s) or timeout_s <= 0):
            raise ToolPolicyRefusal("timeout_s must be positive and finite")
        if type(heavy) is not bool:
            raise ToolPolicyRefusal("heavy must be a boolean")
        limit = min(timeout_s, 300)
        home = os.environ.get("MIMIR_HOME", "").strip()
        if not home:
            raise ToolPolicyRefusal("MIMIR_HOME is required")
        config = WorklinkConfig.load(Path(home) / "worklink.yaml")
        exports = config.project_tool_env
        settings = config.backend_settings.get("opencode", {}).get("test_env", {})
        toolchain = {name: path for name, path in settings.items() if name not in exports}
        validate_test_env(toolchain)
        identifier = str(uuid.uuid4())
        environment = {
            **base_worker_environment(identifier), "PATH": _PATH, "CI": "1",
            "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1", "GIT_TERMINAL_PROMPT": "0",
            **_deployment_sccache_env(), **toolchain,
        }
        if any(scrubber.contains_sensitive(value) for value in (*argv, *environment.values())):
            raise ToolPolicyRefusal("command or environment contains controller material")
        scratch = getattr(turn, "_worklink_scratch", None)
        if scratch is None:
            scratch = turn._worklink_scratch = _Scratch()
        client = WorkerClient.for_scratch(scratch.identifier)
        directory = SimpleNamespace(path=client.path_checkout, _contained_worker_client=client)
        async with scratch.lock, (repository_job_admission(environment) if heavy else nullcontext()):
            _require_turn(context, turn)
            result = await execute_contained(
                argv, directory, environment, (), identifier=identifier,
                timeout_s=limit, stdout_limit=_CAPTURE_BYTES, stderr_limit=_CAPTURE_BYTES,
                scrubber=scrubber, retirement="contained_process_tree",
            )
        return {
            "ok": result.exit_code == 0 and not result.timed_out and not result.output_overflow,
            "code": "executed", "returncode": result.exit_code, "timed_out": result.timed_out,
            "output_overflow": result.output_overflow, "timeout_s": limit,
            "stdout": _safe_output(result.stdout, scrubber, _RETURN_STDOUT_CHARS)[0],
            "stderr": _safe_stderr_output(result.stderr, scrubber, _RETURN_STDERR_CHARS)[0],
        }
    except (OSError, RuntimeError, ValueError) as exc:
        raise ToolPolicyRefusal(f"scratch exec rejected: {scrubber.scrub_text(str(exc))}") from None
    finally:
        await safe_log_event(
            "scratch_exec", duration_s=time.monotonic() - started, heavy=heavy,
            argv=[_safe_output(arg.encode(), scrubber, 32768)[0]
                  for arg in argv[:1024] if isinstance(arg, str)]
            if isinstance(argv, (tuple, list)) else [],
            exit_code=result.exit_code if result is not None else None,
            stdout_sha256=hashlib.sha256(result.stdout if result is not None else b"").hexdigest(),
            stderr_sha256=hashlib.sha256(result.stderr if result is not None else b"").hexdigest(),
            stdout_bytes=len(result.stdout) if result is not None else 0,
            stderr_bytes=len(result.stderr) if result is not None else 0,
            stdout_dropped_bytes=result.stdout_dropped_bytes if result is not None else 0,
            stderr_dropped_bytes=result.stderr_dropped_bytes if result is not None else 0,
        )
