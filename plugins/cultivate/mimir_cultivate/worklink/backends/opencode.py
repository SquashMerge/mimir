"""OpenCode daemon leaf backend and retained factory process helpers."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
import json
import logging
import os
from pathlib import Path
import re
import shutil
import time
from typing import Awaitable, Callable, Mapping, Sequence

from mimir._reasoning_effort import validate_effort
from mimir.config import model_spec_at_call_time
from mimir_cultivate.opencode import (
    OpenCodeConfigError,
    builder_model_spec,
    opencode_model_from_agent_spec,
    resolve_daemon_model,
    redact_daemon_output,
)
from mimir.redaction import redact_text
from mimir.otel_credentials import filter_otlp_env
from ...project_tools import is_project_tool_export
from ..browser_environment import PLAYWRIGHT_CACHE_DIR, PLAYWRIGHT_ENV, browser_environment
from ..compute import ComputeResult, WorkSpec
from ..rust_environment import deployment_rust_homes
from .base import (
    Caps,
    CheckoutShape,
    RawResult,
    WorkOrder,
    blocked_reason_from_output,
    last_nonempty_line,
    SessionRequest,
)


DEFAULT_BASH_ALLOWLIST: tuple[str, ...] = ("git *", "uv *")
IMAGE_OPENCODE_BIN = Path("/opt/mimir-opencode/bin/opencode")


def resolve_opencode_binary(bin_name: str = "opencode") -> str:
    """Select an executable from the image or controller, never the worker env."""
    if not bin_name or ("/" in bin_name and not Path(bin_name).is_absolute()):
        raise ValueError("worklink opencode bin must be an absolute path or a bare name")
    if bin_name == "opencode" and IMAGE_OPENCODE_BIN.is_file() and os.access(IMAGE_OPENCODE_BIN, os.X_OK):
        candidate = IMAGE_OPENCODE_BIN
    else:
        found = bin_name if Path(bin_name).is_absolute() else shutil.which(bin_name)
        if found is None:
            raise FileNotFoundError("opencode_missing")
        candidate = Path(found)
    try:
        resolved = candidate.resolve(strict=True)
    except OSError as exc:
        raise FileNotFoundError("opencode_missing") from exc
    if not resolved.is_file() or not os.access(resolved, os.X_OK):
        raise FileNotFoundError("opencode_missing")
    # Keep the image-owned symlink in argv[0]; its target is an npm package
    # under the same prefix and is named opencode.exe, not opencode.
    return str(candidate if candidate.is_absolute() else resolved)


DERIVABLE_TEST_RUNNERS: frozenset[str] = frozenset({
    "bun",
    "cargo",
    "go",
    "gradle",
    "gradlew",
    "mvn",
    "mvnw",
    "npm",
    "pnpm",
    "uv",
    "yarn",
})
_INJECTED_FLAGS: tuple[str, ...] = ("-m", "--model", "--variant", "--dir", "--")
# Five total attempts wait 0.1 + 0.2 + 0.4 + 0.8 = 1.5 seconds. That
# comfortably spans the observed sub-second SQLite startup lock while bounding
# a genuinely stuck session store to a short delay.
STARTUP_CONTENTION_MAX_ATTEMPTS = 5
STARTUP_CONTENTION_INITIAL_BACKOFF_S = 0.1
STARTUP_CONTENTION_WINDOW_S = 5.0
STARTUP_CONTENTION_RESOURCE = "opencode_sqlite_session_store"
STARTUP_CONTENTION_EXHAUSTED_REASON = "opencode_startup_sqlite_contention_exhausted"
TRANSCRIPT_STREAM_MAX_BYTES = 1024 * 1024
TRANSCRIPT_MAX_BYTES = 16 * 1024 * 1024
TRANSCRIPTS_PER_ISSUE = 10
_TRANSCRIPT_COMMAND_MAX_BYTES = 256 * 1024
_TRANSCRIPT_TRUNCATED = "[earlier output omitted by Worklink]\n"
_SQLITE_CONTENTION_PATTERNS = (
    re.compile(r"\bdatabase(?: table)? is locked\b", re.IGNORECASE),
    re.compile(r"\bdatabase is busy\b", re.IGNORECASE),
    re.compile(r"\bSQLITE_BUSY\b", re.IGNORECASE),
)
log = logging.getLogger(__name__)

EventLogger = Callable[..., None]
Sleeper = Callable[[float], Awaitable[None]]
CheckoutSnapshot = Callable[[], object]
Clock = Callable[[], float]


@dataclass(frozen=True)
class OpenCodeBackend:
    """Render a single daemon input and interpret its authoritative outcome."""

    bin: str = "opencode"
    extra_args: Sequence[str] = field(default_factory=tuple)
    bash_allowlist: Sequence[str] = field(default_factory=lambda: DEFAULT_BASH_ALLOWLIST)
    test_env: Mapping[str, str] = field(default_factory=dict)
    name: str = "opencode"
    checkout_shape: CheckoutShape = CheckoutShape.ISOLATED_CLONE
    project_tool_env: Mapping[str, str] = field(default_factory=dict)
    repository: str | None = None

    def __post_init__(self) -> None:
        validate_extra_args(self.extra_args)
        validate_test_env(self.test_env, self.project_tool_env)
        if (not self.bash_allowlist or len(self.bash_allowlist) > 128
                or any(not isinstance(rule, str) or not rule or rule.strip() == "*"
                       or len(rule.encode()) > 1024 or any(char in rule for char in "\x00\r\n")
                       for rule in self.bash_allowlist)):
            raise ValueError("worklink opencode bash_allowlist requires explicit nonempty shell patterns")

    def refresh_codex_projections(self, spec: WorkSpec, env: Mapping[str, str]) -> WorkSpec:
        """Compatibility hook: daemon login is independent and never projected."""
        return replace(spec, env=filter_otlp_env(spec.env))

    def capabilities(self) -> Caps:
        from ..execution_policy import OPENCODE_LEAF
        return Caps(
            tool_category="coding-cli",
            persistent_sessions=False,
            json_output=False,
            native_pr_creation=False,
            quota_pool="opencode",
            execution=OPENCODE_LEAF,
        )

    def work_spec(
        self,
        order: WorkOrder,
        *,
        attempt: int,
        repo_url: str,
        base_ref: str,
        branch: str,
        test_command: str,
    ) -> WorkSpec:
        allowlist = tuple(self.bash_allowlist)
        prompt = _prompt_for_order(order, allowlist)
        model_home = order.env.get("MIMIR_HOME") or os.environ.get("MIMIR_HOME")
        configured = model_spec_at_call_time(Path(model_home) if model_home else None)
        values = {**os.environ, **order.env}
        test_env = {
            **browser_environment({**values, **self.test_env}),
            **self.test_env,
            **deployment_rust_homes(self.test_env),
        }
        if self.project_tool_env:
            from mimir.access_control import _github_repo_from_remote

            slug = _github_repo_from_remote(repo_url)
            if slug is None or slug.lower() != self.repository:
                test_env = {name: value for name, value in test_env.items()
                            if name not in self.project_tool_env}
        values.setdefault("MIMIR_MODEL_SPEC", configured)
        reference = resolve_daemon_model(values)
        model = f"{reference['providerID']}/{reference['id']}"
        if self.extra_args:
            raise ValueError("daemon leaf sessions do not accept CLI arguments")
        backend_config: dict[str, object] = {
            "bash_allowlist": list(allowlist),
            "model": model,
            "variant": reference.get("variant"),
            "variant_source": ("none" if "variant" not in reference else
                               "model_spec" if "#" in builder_model_spec(values) else
                               "worklink_override" if values.get("MIMIR_WORKLINK_REASONING_EFFORT") else "agent"),
            "test_env": test_env,
            "pass_env": tuple(test_env),
        }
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
            env=dict(test_env),
            backend_config=backend_config,
            local_checkout=order.checkout,
            session_request=SessionRequest("leaf", reference, prompt, allowlist),
            output_root=order.transcript_root,
            execution=self.capabilities().execution,
        )

    async def invoke_with_startup_retry(
        self,
        invoke: Callable[[], Awaitable[ComputeResult]],
        *,
        issue_id: int,
        checkout_snapshot: CheckoutSnapshot,
        event_logger: EventLogger | None = None,
        max_attempts: int = STARTUP_CONTENTION_MAX_ATTEMPTS,
        initial_backoff_s: float = STARTUP_CONTENTION_INITIAL_BACKOFF_S,
        startup_window_s: float = STARTUP_CONTENTION_WINDOW_S,
        sleeper: Sleeper = asyncio.sleep,
        clock: Clock = time.monotonic,
        codex: bool = False,
        env: Mapping[str, str] | None = None,
        refreshed_path: Path | None = None,
    ) -> ComputeResult:
        """Compatibility hook: recovery observes the owned session, never re-admits."""
        return await invoke()

    async def interpret(self, order: WorkOrder, result: object) -> RawResult:
        if not isinstance(result, ComputeResult):
            raise TypeError("OpenCodeBackend.interpret expects ComputeResult")
        transcript_file = transcript_path(order.transcript_root, order.issue_id)
        if result.launch_error:
            write_transcript(
                transcript_file,
                command=list(result.command),
                exit_code=None,
                status="backend_error",
                stdout=redact_daemon_output(result.stdout),
                stderr=redact_daemon_output(result.stderr),
                timed_out=False,
                output_overflow=False,
                stdout_path=result.stdout_path,
                stderr_path=result.stderr_path,
            )
            return RawResult(-1, transcript_file, "backend_error", redact_daemon_output(result.launch_error),
                             opencode_session_id=result.handle.opencode_session_id if result.handle else None)

        stdout, stderr = redact_daemon_output(result.stdout), redact_daemon_output(result.stderr)
        from ..completion import builder_completion
        completion = builder_completion(stdout)
        outcome = result.session_outcome
        typed_error = result.session_error or (outcome.error if outcome else None)
        blocked_reason = None
        retry_after = None
        if result.output_overflow:
            status, error = "output_overflow", "backend output exceeded configured Worklink limit"
        elif result.timed_out:
            status, error = "timeout", "Worklink session deadline exceeded"
        elif outcome is None:
            status, error = "backend_error", "OpenCode session outcome unavailable"
        elif typed_error is not None:
            status = ("backend_error" if outcome.execution_state == "incomplete"
                      and typed_error.type in {"backend_error", "session_observe_helper_timeout"}
                      else "session_not_admitted" if outcome.execution_state == "not_admitted"
                      else session_error_status(typed_error.type))
            error = ": ".join((redact_daemon_output(typed_error.type).encode()[:128].decode("utf-8", "ignore"),
                               redact_daemon_output(typed_error.message).encode()[:2048].decode("utf-8", "ignore")))
            retry = typed_error.retry_after_ms
            if type(retry) is int and 0 < retry <= 8 * 86400 * 1000:
                retry_after = retry
        elif outcome.execution_state == "succeeded":
            blocked_reason = blocked_reason_from_output(stdout, stderr)
            status, error = ("blocked", blocked_reason) if blocked_reason else ("success", None)
        else:
            status, error = "backend_error", "OpenCode session has no verified successful completion"
        write_transcript(
            transcript_file,
            command=list(result.command),
            exit_code=result.exit_code,
            status=status,
            stdout=stdout,
            stderr=stderr,
            timed_out=result.timed_out,
            output_overflow=result.output_overflow,
            stdout_path=result.stdout_path,
            stderr_path=result.stderr_path,
        )
        return RawResult(
            result.exit_code,
            transcript_file,
            status,
            error,
            blocked_reason,
            output_overflow=result.output_overflow,
            opencode_session_id=outcome.opencode_session_id if outcome else (
                result.handle.opencode_session_id if result.handle else None),
            retry_after_ms=retry_after,
            builder_complete=completion.complete,
            acceptance_criteria=completion.acceptance_criteria,
            incomplete_reason=completion.reason or None,
            pending_capped_step_ids=completion.pending_capped_step_ids,
        )


_QUOTA_TYPES = frozenset({
    "provider.quota", "provider.rate-limit", "provider.budget-limit", "provider.chatgpt-limit",
    "provider.free-limit", "provider.go-limit", "provider.model-budget-limit",
})


def session_error_status(error_type: str) -> str:
    if error_type == "provider.auth":
        return "auth_error"
    if error_type in _QUOTA_TYPES:
        return "quota_exhausted"
    return "failed"


def _coding_enabled() -> bool:
    from .. import checkout

    return checkout._cultivate_selected()


def _is_sqlite_contention(result: ComputeResult) -> bool:
    if result.exit_code == 0:
        return False
    return any(pattern.search(result.stderr) for pattern in _SQLITE_CONTENTION_PATTERNS)


def _emit_startup_contention(
    event_logger: EventLogger | None,
    issue_id: int,
    attempt: int,
    max_attempts: int,
    outcome: str,
) -> None:
    if event_logger is None:
        return
    event_logger(
        "worklink_backend_startup_contention",
        issue_id=issue_id,
        backend="opencode",
        resource=STARTUP_CONTENTION_RESOURCE,
        retry_attempt=attempt,
        max_attempts=max_attempts,
        outcome=outcome,
    )


def validate_test_env(value: object, project_tool_env: Mapping[str, str] | None = None) -> None:
    label = "worklink backends.opencode.test_env"
    if not isinstance(value, Mapping):
        raise ValueError(f"{label} must be a mapping")
    for key, text in value.items():
        if key == PLAYWRIGHT_ENV:
            if text != PLAYWRIGHT_CACHE_DIR:
                raise ValueError(f"{label}.{key} must be {PLAYWRIGHT_CACHE_DIR}")
            continue
        if project_tool_env is not None and key in project_tool_env:
            if not is_project_tool_export(key, text, project_tool_env):
                raise ValueError(f"{label}.{key} must match the installed project tool path")
            continue
        if key not in {"PYTEST_ADDOPTS", "RUSTUP_HOME", "CARGO_HOME", "UV_PYTHON_INSTALL_DIR",
                       "RUSTC_WRAPPER", "SCCACHE_DIR", "SCCACHE_CACHE_SIZE"}:
            raise ValueError(f"{label} key {key!r} is not allowed")
        if not isinstance(text, str) or any(not char.isprintable() for char in text):
            raise ValueError(f"{label}.{key} must be plain text without newlines or control characters")
        if key == "RUSTC_WRAPPER" and text != "/usr/local/bin/sccache":
            raise ValueError(f"{label}.{key} must be /usr/local/bin/sccache")
        if key == "SCCACHE_CACHE_SIZE" and re.fullmatch(r"[1-9][0-9]*[KMGT]", text) is None:
            raise ValueError(f"{label}.{key} must be a positive size such as 20G")
        if key not in {"PYTEST_ADDOPTS", "SCCACHE_CACHE_SIZE"} and (
            not text.startswith("/") or ".." in Path(text).parts
        ):
            raise ValueError(f"{label}.{key} must be an absolute path without traversal")


def validate_extra_args(args: Sequence[str]) -> None:
    for arg in args:
        flag = arg.split("=", 1)[0]
        if flag in _INJECTED_FLAGS or (
            flag == arg and arg.startswith("-m") and not arg.startswith("--") and arg != "-m"
        ):
            raise ValueError(
                f"worklink opencode args cannot contain {arg!r}: the backend injects "
                f"{flag!r} itself; remove it from backends.opencode.args"
            )


def _prompt_for_order(order: WorkOrder, bash_allowlist: Sequence[str]) -> str:
    prompt = order.prompt if order.rules is None else f"{order.rules.rstrip()}\n\n{order.prompt}"
    patterns = "\n".join(f"- `{pattern}`" for pattern in bash_allowlist)
    return (
        "## Shell permissions for this leaf session\n\n"
        "Effective shell allowlist (only these configured patterns are allowed):\n"
        f"{patterns}\n\n"
        "Each shell command must itself start with an allowed prefix. Compound commands "
        "are judged by their whole text: do not prefix an allowed command with `pwd;`, "
        "`cd …;` or similar. Use the read, grep, glob and list tools for inspection "
        "instead of `cat`, `find`, `ls` or `pwd`.\n\n"
        "A single `permission.rejected` shell result means \"use an allowed form\", "
        "not \"shell is unavailable\". Retry using an allowed command. "
        "`WORKLINK_BLOCKED` for shell access is only appropriate when an allowed command "
        "(for example, `git status` when `git *` is listed above) is itself refused.\n\n"
        f"{prompt}"
    )


def _permission_refusal_reason(
    stdout: str, stderr: str, bash_allowlist: Sequence[str], exit_code: int
) -> str | None:
    """Report an executor permission refusal, distinguished by position or exit.

    The refusal text is free-form OpenCode output, so presence alone cannot
    distinguish "the executor was refused a command" from "the executor wrote the
    words permission denied" — a build editing authorization code necessarily
    writes them into source, tests and docs. Chainlink #1152: nine of the ten
    retained transcripts (#1123, #1149 and #1152's own attempts) matched this way
    while exiting 0 with their work committed and their gate green, because the
    phrase appeared in a Python literal they were editing.

    A refusal counts when it is *positioned as a signal* — the final non-empty
    line of a stream — or when the executor also exited nonzero. This is the same
    discipline ``blocked_reason_from_output`` already applies to its own marker,
    and for the same stated reason: a backend that echoes the phrase mid-stream
    and then completes normally must not be mislabeled.

    Both fail-closed shapes are retained. A refusal that halted the executor
    surfaces via the nonzero exit wherever it appears; a refusal the executor
    reported last surfaces via position even at exit 0. Measured against the
    discarded builds, the nearest false positive sat four non-empty lines from
    the end of its stream, so neither rule admits them.
    """
    permission_pattern = re.compile(
        r"(?:permission.{0,40}(?:denied|reject)|(?:denied|reject).{0,40}permission)",
        re.IGNORECASE,
    )
    shell_pattern = re.compile(r"\b(?:bash|shell)\b", re.IGNORECASE)

    def is_refusal(value: str) -> bool:
        permission = permission_pattern.search(value)
        if permission is None:
            return False
        return any(
            abs(permission.start() - shell.start()) <= 120
            for shell in shell_pattern.finditer(value)
        )

    positioned = any(
        (last := last_nonempty_line(stream)) is not None and is_refusal(last)
        for stream in (stdout, stderr)
    )
    if not positioned and not (
        exit_code != 0 and is_refusal(f"{stdout}\n{stderr}")
    ):
        return None
    return (
        "OpenCode refused an executor shell command because it is not allowed by "
        "backends.opencode.bash_allowlist; effective patterns: "
        f"{list(bash_allowlist)!r}"
    )


def transcript_path(transcript_root: Path | None, issue_id: int) -> Path:
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    directory = transcript_root or _default_transcript_root()
    directory.mkdir(parents=True, exist_ok=True)
    return directory / f"opencode-{issue_id}-{stamp}.json"


def _default_transcript_root() -> Path:
    import os

    home = Path(os.environ.get("MIMIR_HOME", ".")).resolve()
    return home / "state" / "worklink" / "transcripts"


def _bounded_transcript_tail(value: str, limit: int) -> str:
    scrubbed = redact_daemon_output(value)
    encoded = scrubbed.encode("utf-8")
    if len(encoded) <= limit:
        return scrubbed
    marker = _TRANSCRIPT_TRUNCATED.encode("utf-8")
    if limit <= len(marker):
        return encoded[-limit:].decode("utf-8", errors="ignore")
    return _TRANSCRIPT_TRUNCATED + encoded[-(limit - len(marker)):].decode(
        "utf-8", errors="ignore"
    )


def _bounded_transcript_command(command: Sequence[str]) -> list[str]:
    retained: list[str] = []
    remaining = _TRANSCRIPT_COMMAND_MAX_BYTES
    for arg in command:
        if remaining <= 0:
            retained.append("[remaining command omitted by Worklink]")
            break
        bounded = _bounded_transcript_tail(str(arg), remaining)
        retained.append(bounded)
        remaining -= len(bounded.encode("utf-8"))
    return retained


def write_transcript(
    path: Path,
    *,
    command: Sequence[str],
    exit_code: int | None,
    status: str,
    stdout: str,
    stderr: str,
    timed_out: bool,
    output_overflow: bool,
    stdout_path: Path | None = None,
    stderr_path: Path | None = None,
) -> None:
    payload = {
        "backend": "opencode",
        "command": _bounded_transcript_command(command),
        "exit_code": exit_code,
        "status": status,
        "stdout": _bounded_transcript_tail(stdout, TRANSCRIPT_STREAM_MAX_BYTES),
        "stderr": _bounded_transcript_tail(stderr, TRANSCRIPT_STREAM_MAX_BYTES),
        "timed_out": timed_out,
        "output_overflow": output_overflow,
        "stdout_path": str(stdout_path) if stdout_path is not None else None,
        "stderr_path": str(stderr_path) if stderr_path is not None else None,
        "recorded_at": datetime.now(UTC).isoformat(),
    }
    encoded = json.dumps(payload, indent=2, sort_keys=True).encode("utf-8")
    if len(encoded) > TRANSCRIPT_MAX_BYTES:
        raise ValueError("OpenCode transcript exceeds size limit")
    path.write_bytes(encoded)
    siblings = sorted(
        path.parent.glob(f"opencode-{path.name.split('-', 2)[1]}-*.json"),
        key=lambda candidate: (candidate.stat().st_mtime_ns, candidate.name),
        reverse=True,
    )
    for stale in siblings[TRANSCRIPTS_PER_ISSUE:]:
        _remove_transcript_outputs(stale)
        stale.unlink(missing_ok=True)


def _remove_transcript_outputs(path: Path) -> None:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return
    for field in ("stdout_path", "stderr_path"):
        value = payload.get(field) if isinstance(payload, dict) else None
        if not isinstance(value, str):
            continue
        output = Path(value)
        if (
            output.parent == path.parent
            and output.name.endswith((".stdout.log", ".stderr.log"))
        ):
            output.unlink(missing_ok=True)


# OpenCode styles both the error prefix and tool-output markers. Normalize
# before classification and quoting so ANSI codes cannot hide either one.
_ANSI_CSI = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]")
_PROVIDER_AUTH_EVIDENCE = re.compile(
    r"^(?:error[: ]+|provider(?:\s+\w+)?[: ]+|openai[: ]+|codex[: ]+)?"
    r"(?:https?://\S*oauth/token\s+)?(?:http(?:/\d(?:\.\d)?)?\s+|status(?:\s+code)?[:= ]+)?40[13]\b"
    r"|^(?:error[: ]+|provider(?:\s+\w+)?[: ]+|openai[: ]+|codex[: ]+)"
    r".*(?:invalid or expired token|authentication failed|unauthorized token|"
    r"(?:refresh|oauth/token).*?(?:refused|failed|40[13]))\b"
    r"|^(?:(?:error|provider|openai|codex|post|request)[: ]+)?"
    r"(?:https?://\S*)?oauth/token\b.*\b40[13]\b"
    r"|^token refresh failed[: ]+40[13]\b",
    re.IGNORECASE,
)
_HTTP_QUOTA_STATUS = (
    r"http(?:/\d(?:\.\d)?)?\s+429\b"
    r"|status(?:\s+code)?[:= ]+429\b|429\s+Too Many Requests\b"
)
# OpenCode v1.18.21 cli/ui.ts emits exactly "Error: " before the message.
# cli/cmd/run.ts prints session.error.data.message, not the structured statusCode;
# provider/error.ts preserves the API message (or falls back to STATUS_CODES).
# Match the beginning of that message, never a status mentioned in tool output.
# "Too Many Requests" is the status-text fallback for an HTTP 429 API error.
_PROVIDER_QUOTA_EVIDENCE = re.compile(
    r"^(?:the usage limit has been reached\b|rate limit (?:exceeded|reached)\b|"
    r"Too Many Requests\b|" + _HTTP_QUOTA_STATUS + r")",
    re.IGNORECASE,
)
_ERROR_RECORD = re.compile(r"^Error: ")


def _provider_quota_line(stdout: str, stderr: str) -> str | None:
    for stream, is_stderr in ((stderr, True), (stdout, False)):
        for line in stream.splitlines():
            clean = _ANSI_CSI.sub("", line).strip()
            prefix = _ERROR_RECORD.match(clean)
            if prefix is not None:
                message = clean[prefix.end():]
            elif is_stderr:
                message = clean
            else:
                continue
            if _PROVIDER_QUOTA_EVIDENCE.match(message):
                return clean
    return None


def _provider_auth_line(stderr: str) -> str | None:
    for line in stderr.splitlines():
        stripped = _ANSI_CSI.sub("", line).strip()
        if (
            stripped
            and not stripped.startswith(("→", ">", "|"))
            and _PROVIDER_AUTH_EVIDENCE.search(stripped)
        ):
            return stripped
    return None


def _status_from_output(exit_code: int, stdout: str, stderr: str) -> str:
    if exit_code == 0:
        return "success"
    if _provider_auth_line(stderr) is not None:
        return "auth_error"
    if _provider_quota_line(stdout, stderr) is not None:
        return "quota_exhausted"
    return "failed"


def _error_from_status(
    status: str,
    stdout: str,
    stderr: str,
    command: Sequence[str] = (),
) -> str | None:
    if status == "success":
        return None
    detail = stderr.strip() or stdout.strip()
    message = detail.splitlines()[-1] if detail else status
    if status == "failed":
        structured = _unknown_error_detail(stderr)
        if structured is not None:
            return redact_text(structured)
    if status == "auth_error":
        message = _provider_auth_line(stderr) or message
    if status == "quota_exhausted":
        message = _provider_quota_line(stdout, stderr) or message
    if status == "timeout":
        return f"opencode execution timed out: {message}"
    if status == "auth_error":
        provider = _provider_from_command(command)
        return f"OpenCode provider {provider!r} authentication failed: {message}"
    if re.search(r"\bEACCES\b", detail, re.IGNORECASE):
        return detail
    return message


def _unknown_error_detail(stderr: str) -> str | None:
    """Extract OpenCode's UnknownError JSON and its preceding diagnostic log."""
    lines = _ANSI_CSI.sub("", stderr).splitlines()
    for index, line in enumerate(lines):
        start = line.find("{")
        if start < 0:
            continue
        try:
            payload, _ = json.JSONDecoder().raw_decode("\n".join([line[start:], *lines[index + 1:]]))
        except ValueError:
            continue
        if not isinstance(payload, dict) or payload.get("name") != "UnknownError":
            continue
        data = payload.get("data")
        if not isinstance(data, dict) or not isinstance(data.get("message"), str):
            continue
        parts = [data["message"]]
        ref = payload.get("ref", data.get("ref"))
        if isinstance(ref, str) and ref:
            parts.append(f"ref: {ref}")
        for previous in reversed(lines[:index]):
            if "level=ERROR" in previous and "error=" in previous:
                parts.insert(0, previous.strip())
                break
        return " | ".join(parts)
    return None


def _provider_from_command(command: Sequence[str]) -> str:
    for index in range(len(command) - 2, -1, -1):
        if command[index] in {"-m", "--model"}:
            return command[index + 1].partition("/")[0] or "unknown"
    return "unknown"
