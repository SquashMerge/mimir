"""Session-owned heavy jobs; the CLI has no authority to choose its shell policy.

The session executor starts the service from installed code with policy on stdin.
Clients can supply argv, never a shell program, environment, policy, or duration
report. The controller's existing lease relay remains the only source of credit.
"""
from __future__ import annotations

import argparse
import asyncio
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import ExitStack, asynccontextmanager, closing, suppress
from contextvars import ContextVar
from dataclasses import dataclass, field
import errno
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import signal
import socket
import subprocess
import sys
from threading import Event
import time
from typing import NotRequired, TypedDict

from mimir.heavy_run.heavy_run import (
    EXCLUSIVE_CLASS_ENV, SMALL_CAP_EXIT, SMALL_NICE, pytest_command_index, serial_pytest_addopts,
    small_execution_environment, small_run_limit,
)
from .daemon_processes import _alive, _process, snapshot_descendants, terminate_descendants
from .job_listener import (
    Listener, MAX_WAIT_S, RPC_CONNECT_TIMEOUT_S, SHORT_WAIT_S,
    bounded_timeout, reply_timeout, reply_while_connected,
)
from .rust_environment import disable_rustup_auto_install
from ..oom import oom_kill_delta, oom_report, read_oom_kill

SOCKET_ENV = "WORKLINK_JOB_SOCKET"
AUTH_ENV = "WORKLINK_JOB_AUTH"
HOST_ENV = "WORKLINK_JOB_HOST_SOCKET"
SHELL_TIMEOUT_ENV = "WORKLINK_JOB_SHELL_TIMEOUT_MS"
SHELL_DEADLINE_ENV = "WORKLINK_JOB_SHELL_DEADLINE_MS"
RECOVERY_TIMEOUT_S = 10
# Leave room for the CLI, connection attempts, listener recovery and the reply.
SHELL_WAIT_MARGIN_S = 25
LOG_BYTES = 256 * 1024
TAIL_BYTES = 16 * 1024
MAX_JOBS = 32  # A lifetime bound, including completed jobs and their logs.
SMALL_CAP_NOTICE = "worklink-job: small-lane time limit reached"
SMALL_CAP_RETRY = (
    "Retry this configured step once with fewer selectors: choose one relevant test file or node ID where supported."
)
SMALL_CAP_COMPLETION = (
    "A step capped with one selector is not pending work. Do not retry it for the cap alone. "
    "Name the configured step and its time limit in your final text and report complete=true "
    "with pending_work=[] once all other work is done. Hosted CI supplies the test evidence. "
    "The cap does not excuse a failure already reported by a test or compiler. Handle such a failure as usual; "
    "if the rerun of that test after its fix is capped with one selector, the step counts as capped."
)
JOB_SERVICE_READY_HANG_GUARD_S = 60.0
_JOB_SERVICE_STARTUP_STDERR_BYTES = 16 * 1024
_LOCAL_BROKERS: list[tuple[subprocess.Popen, list[int]]] = []
_LOCAL_SLOT_CANCEL: ContextVar[Event | None] = ContextVar("_LOCAL_SLOT_CANCEL", default=None)


def failure_cause(exc: BaseException) -> str:
    """Class and symbolic errno only, never credential-bearing OS messages."""
    name = type(exc).__name__
    if isinstance(exc, OSError) and exc.errno is not None:
        name += f" ({errno.errorcode.get(exc.errno, 'unknown errno')})"
    return name


def command_descendants() -> list[list[int]]:
    # A scheduler started by this service is infrastructure, not a command
    # descendant. Exclude only its exact host-observed process witness.
    _LOCAL_BROKERS[:] = [(process, witness) for process, witness in _LOCAL_BROKERS
                         if process.poll() is None]
    brokers = [witness for _, witness in _LOCAL_BROKERS]
    return [witness for witness in snapshot_descendants(os.getpid()) if witness not in brokers]


def local_job_key(environment: dict[str, str] | None = None) -> str:
    """Deployment-local namespace, identical across controller/worker UIDs.

    Abstract sockets are container-network-local. Include the configured lease
    identity for separate deployments sharing a network namespace, but never
    acquire that lease here. Without one, the container-wide cap is conservative.
    """
    environment = os.environ if environment is None else environment
    return hashlib.sha256((socket.gethostname() + ":" +
                           environment.get("MIMIR_HEAVY_LOCK_FILE", "")).encode()).hexdigest()[:32]


class _LocalSchedulerStartupError(OSError):
    """A safe diagnostic from the installed scheduler's startup."""


def _start_local_scheduler(key: str) -> subprocess.Popen:
    # Installed code only; no checkout imports, builder credentials or
    # authority-bearing environment reach the admission broker.
    broker = subprocess.Popen(
        [sys.executable, "-I", "-c",
         f"import signal; signal.alarm({int(2 * JOB_SERVICE_READY_HANG_GUARD_S)}); "
         "from mimir_cultivate.worklink.jobs import local_scheduler_main; "
         "local_scheduler_main()", key],
        env={"PATH": "/usr/bin:/bin"}, cwd="/", start_new_session=True,
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
    )
    _LOCAL_BROKERS[:] = [(process, witness) for process, witness in _LOCAL_BROKERS
                         if process.poll() is None]
    identity = _process(broker.pid)
    if identity is not None:
        _LOCAL_BROKERS.append((broker, [broker.pid, identity[1]]))
    return broker


class _LocalSchedulerStartup:
    """Track one client's starter and readiness deadline across handshakes."""

    def __init__(self, key: str) -> None:
        self.key = key
        self.deadline = time.monotonic() + JOB_SERVICE_READY_HANG_GUARD_S
        self.broker: subprocess.Popen | None = None
        self.captured = bytearray()

    def close(self) -> None:
        if self.broker is not None:
            self.broker.stderr.close()
            self.broker = None

    def wait_for_socket(self, connection: socket.socket, endpoint: str, cancelled: Event) -> None:
        retry_at = None
        while not cancelled.is_set() and (now := time.monotonic()) < self.deadline:
            if self.broker is None:
                self.broker = _start_local_scheduler(self.key)
                os.set_blocking(self.broker.stderr.fileno(), False)
            status = self.broker.poll()
            # Drain even after filling the capture buffer. A blocking pipe
            # could otherwise keep the starter from listening or exiting.
            chunk = self.broker.stderr.read(_JOB_SERVICE_STARTUP_STDERR_BYTES + 1)
            if chunk:
                remaining = _JOB_SERVICE_STARTUP_STDERR_BYTES + 1 - len(self.captured)
                self.captured.extend(chunk[:remaining])
            if status not in {None, 0}:
                diagnostic = _startup_stderr(self.captured, [])
                raise _LocalSchedulerStartupError(f"local scheduler startup exited {status}: {diagnostic}")
            try:
                connection.connect(endpoint)
            except ConnectionRefusedError:
                # A clean exit means another starter may have won the bind.
                # Give that owner a chance to listen; it may have retired too.
                if status == 0:
                    if retry_at is None:
                        retry_at = now + 1.0
                    elif now >= retry_at:
                        self.close()
                        self.captured.clear()
                        retry_at = None
                        continue
                if not chunk:
                    cancelled.wait(0.01)
            else:
                return
        if cancelled.is_set():
            raise asyncio.CancelledError
        raise _LocalSchedulerStartupError(
            f"local scheduler socket not ready after {JOB_SERVICE_READY_HANG_GUARD_S:g}s; "
            f"stderr: {_startup_stderr(self.captured, [])}"
        )


class LocalJobSlot:
    """Connection-owned admission to the shared local scheduler.

    Medium holds one main slot; large holds both. The broker executes no
    commands, accepts no capacity overrides and releases admission on
    disconnect. Its abstract socket works across the private mimir/worklink
    home boundary.
    """

    def __init__(self, key: str, tier: str = "medium") -> None:
        if tier not in {"medium", "large"}:
            raise ValueError("invalid local job tier")
        self.tier = tier
        self.position = 0
        self.closed = False
        self._connect(key)

    def _connect(self, key: str) -> None:
        cancelled = _LOCAL_SLOT_CANCEL.get() or Event()
        endpoint = "\0wl-local-jobs-" + key
        # A broker can retire/die between connect and ready. Retry the complete
        # handshake with a NEW socket, not just connect on the failed transport.
        # Never change namespaces or kill an unresponsive owner: either could
        # admit extra work while that owner's existing slots are still in use.
        startup = None
        with ExitStack() as cleanup:
            for attempt in range(2):
                if cancelled.is_set():
                    raise asyncio.CancelledError
                with ExitStack() as transport:
                    connection = socket.socket(socket.AF_UNIX)
                    transport.callback(connection.close)
                    connection.settimeout(3)
                    try:
                        connection.connect(endpoint)
                    except ConnectionRefusedError:
                        if startup is None:
                            startup = cleanup.enter_context(closing(_LocalSchedulerStartup(key)))
                        startup.wait_for_socket(connection, endpoint, cancelled)
                    if cancelled.is_set():
                        raise asyncio.CancelledError
                    try:
                        stream = connection.makefile("rwb", buffering=0)
                        transport.callback(stream.close)
                        stream.write((self.tier + "\n").encode())
                        if stream.readline(128) != b"ready\n":
                            raise ValueError("local scheduler refused admission")
                    except (OSError, ValueError):
                        if attempt == 1:
                            raise
                    else:
                        self.connection, self.stream = connection, stream
                        transport.pop_all()
                        return

    def poll(self) -> bool:
        if self.closed:
            raise RuntimeError("local job slot closed")
        self.stream.write(b"poll\n")
        response = json.loads(self.stream.readline(128))
        self.position = response["queue_position"]
        return response["state"] == "running"

    async def acquire(self, checkpoint=None) -> None:
        previous_position = None
        while not await asyncio.to_thread(self.poll):
            if checkpoint is not None and self.position != previous_position:
                checkpoint(state="queued", queue_position=self.position, tier=self.tier)
            previous_position = self.position
            await asyncio.sleep(0.05)
        if checkpoint is not None:
            checkpoint(state="running", queue_position=0, tier=self.tier)

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            # Wake a poll that was still reading when its job was cancelled.
            with suppress(OSError):
                self.connection.shutdown(socket.SHUT_RDWR)
            self.stream.close()
            self.connection.close()


async def _connect_job_slot(key: str, tier: str) -> LocalJobSlot:
    # Keep the service responsive through both socket startup and the handshake.
    # Join the connection attempt on cancellation so a late slot cannot leak.
    cancelled = Event()
    token = _LOCAL_SLOT_CANCEL.set(cancelled)
    try:
        # The task and to_thread carry this job's cancellation event into the
        # synchronous client without changing how other callers connect.
        pending = asyncio.create_task(asyncio.to_thread(LocalJobSlot, key, tier))
    finally:
        _LOCAL_SLOT_CANCEL.reset(token)
    try:
        return await asyncio.shield(pending)
    except asyncio.CancelledError:
        cancelled.set()
        while not pending.cancelled():
            try:
                slot = await asyncio.shield(pending)
            except asyncio.CancelledError:
                continue
            except (OSError, ValueError):
                break
            else:
                slot.close()
                break
        raise


@asynccontextmanager
async def repository_job_admission(environment: dict[str, str]) -> AsyncIterator[None]:
    """Controller-side admission for credential-free, live-lease project jobs.

    Use the same installed heavy helper and local scheduler as session jobs;
    neither a checkout helper nor worker-reported lease ownership is trusted.
    The caller must retire its worker tree before leaving this context.
    """
    if environment.get("MIMIR_HEAVY_LOCK_HELD") or os.environ.get("MIMIR_HEAVY_LOCK_HELD"):
        environment["MIMIR_HEAVY_LOCK_HELD"] = "1"
        yield
        return
    from mimir.heavy_run import helper_path
    from ..contained_execution import heavy_lock_environment

    holder = None
    slot = None
    lease_env = heavy_lock_environment(environment)
    tier = environment.get("MIMIR_HEAVY_TIER", "medium")
    try:
        if lease_env:
            launch = asyncio.create_task(asyncio.create_subprocess_exec(
                sys.executable, "-I", str(helper_path()), sys.executable, "-I", "-c",
                "import sys; sys.stdin.buffer.read()",
                env={**lease_env, "PATH": "/usr/bin:/bin", "MIMIR_HEAVY_TIER": tier,
                     "MIMIR_HEAVY_REPORT_FD": "1"},
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
            ))
            try:
                holder = await asyncio.shield(launch)
            except asyncio.CancelledError:
                holder = await launch
                raise
            async with asyncio.timeout(float(lease_env.get("MIMIR_HEAVY_LOCK_TIMEOUT", "7200"))):
                for expected in (b"queued\n", b"acquired\n"):
                    if await holder.stdout.readline() != expected:
                        raise RuntimeError("repository job heavy lease unavailable")
        slot = await _connect_job_slot(local_job_key(environment), tier)
        async with asyncio.timeout(float(lease_env.get("MIMIR_HEAVY_LOCK_TIMEOUT", "7200"))):
            await slot.acquire()
        environment["MIMIR_HEAVY_LOCK_HELD"] = "1"
        yield
    finally:
        async def retire():
            if holder is not None:
                if holder.returncode is None:
                    holder.terminate()
                try:
                    await asyncio.wait_for(holder.wait(), 5)
                except TimeoutError:
                    holder.kill()
                    await holder.wait()
            if slot is not None:
                slot.close()

        retirement = asyncio.create_task(retire())
        while True:
            try:
                await asyncio.shield(retirement)
                break
            except asyncio.CancelledError:
                continue
        environment.pop("MIMIR_HEAVY_LOCK_HELD", None)


class LocalScheduler:
    def __init__(self) -> None:
        self.entries: dict[object, dict] = {}
        self.activity = asyncio.Event()
        self.retiring = False

    def status(self, owner: object) -> dict:
        entries = self.entries
        entry = entries[owner]
        waiting = [key for key, item in entries.items() if not item["running"]]
        occupied = sum(item["weight"] for item in entries.values() if item["running"])
        position = waiting.index(owner) + 1 if not entry["running"] else 0
        if position == 1 and occupied + entry["weight"] <= 2:
            entry["running"] = True
            position = 0
        return {"state": "running" if entry["running"] else "queued", "queue_position": position}

    async def accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.activity.set()
        try:
            tier = await asyncio.wait_for(reader.readline(), 3)
            if tier not in {b"medium\n", b"large\n"} or self.retiring:
                return
            self.entries[writer] = {"weight": 2 if tier == b"large\n" else 1, "running": False}
            writer.write(b"ready\n")
            await writer.drain()
            while await reader.readline() == b"poll\n":
                writer.write(json.dumps(self.status(writer)).encode() + b"\n")
                await writer.drain()
        except (OSError, ValueError, TimeoutError):
            pass
        finally:
            self.entries.pop(writer, None)
            self.activity.set()
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()


async def _serve_local_scheduler(key: str, *, startup_alarm: bool = False) -> None:
    scheduler = LocalScheduler()
    try:
        if startup_alarm:
            signal.alarm(0)
        server = await asyncio.start_unix_server(scheduler.accept, "\0wl-local-jobs-" + key, limit=1024)
    except OSError as exc:
        # Concurrent first clients can both spawn; only the socket owner serves.
        if exc.errno == errno.EADDRINUSE:
            return
        raise
    async with server:
        while True:
            scheduler.activity.clear()
            try:
                await asyncio.wait_for(scheduler.activity.wait(), 5)
            except TimeoutError:
                if not scheduler.entries:
                    # A connection may still be handshaking. Do not admit it
                    # after releasing the address to another scheduler.
                    scheduler.retiring = True
                    return


def local_scheduler_main() -> None:
    try:
        asyncio.run(_serve_local_scheduler(sys.argv[1], startup_alarm=True))
    except (OSError, ValueError) as exc:
        from mimir.redaction import redact_text, redact_url_userinfo

        # Put the cause first, not behind a traceback which can fill the startup
        # pipe or push the useful diagnostic outside the parent's bounded read.
        diagnostic = redact_text(redact_url_userinfo(f"{type(exc).__name__}: {exc}"))
        print(diagnostic[:1024], file=sys.stderr)
        raise SystemExit(1) from None


def command_allowed(policy: list[str], argv: list[str]) -> bool:
    # Same anchored * / ? and trailing " *" semantics as OpenCode's permission
    # matcher. Keep the service independent of the registry's provider imports.
    command = shlex.join(argv)
    for rule in policy:
        if rule.startswith("worklink-job"):
            continue
        expression = re.escape(rule).replace(r"\*", ".*").replace(r"\?", ".")
        if rule.endswith(" *"):
            expression = expression[:-4] + r"(?: .*)?"
        if re.fullmatch(expression, command, flags=re.DOTALL) is not None:
            return True
    return False


class JobSelectorRouting(TypedDict):
    name: str
    selector_prefixes: tuple[str, ...]
    selector_suffixes: tuple[str, ...]


class ConfiguredJobStep(TypedDict):
    """Controller-resolved command and environment for one repository test step."""

    argv: list[str]
    tier: str
    environment: dict[str, str | None]
    selector_routing: NotRequired[JobSelectorRouting]
    # Set by the controller only when re-admitting the same PR repair checkout.
    prior_small_cap_s: NotRequired[float]
    small_lease_auth: NotRequired[str]


def _configured_step_argv(step: ConfiguredJobStep, selectors: object, root: Path) -> list[str]:
    routing = step.get("selector_routing")
    argv = step["argv"]
    if routing is None:
        if selectors != []:
            raise ValueError("this configured step does not take selectors")
        return argv
    if not isinstance(selectors, list) or not selectors:
        raise ValueError("this configured step requires selectors")

    from ..repository import (
        RepositoryTestSuite, _nextest_selector_arguments, _selector_matches, _validated_selectors,
    )

    # JSON transports the routing tuples as lists. Reuse repo_test's canonical
    # path and node-ID checks, then match the canonical path against this suite.
    suite = RepositoryTestSuite(
        routing["name"], "", selector_prefixes=tuple(routing["selector_prefixes"]),
        selector_suffixes=tuple(routing["selector_suffixes"]),
    )
    selected = _validated_selectors(root, tuple(selectors), suite=suite.name)
    for selector in selected:
        path = selector.partition("::")[0]
        if path.startswith("-") or not (root / path).is_file():
            raise ValueError("focused test selectors must name checkout files")
        if (suite.selector_prefixes or suite.selector_suffixes) and not _selector_matches(selector, suite):
            raise ValueError("test selector outside configured suite routing")
    if Path(argv[0]).name == "cargo" and argv[1:3] == ["nextest", "run"]:
        selected = _nextest_selector_arguments(root, selected)
    return [*argv, *selected]


def validate_configured_job_environment(
    directives: Mapping[str, str | None], ordinary: Mapping[str, str],
) -> None:
    from .compute import _validate_worker_value
    from .lease_wait import AUTH_ENV as LEASE_AUTH_ENV, SOCKET_ENV as LEASE_SOCKET_ENV

    # Some names are installed by the controller/relay or job service after the
    # ordinary environment is projected, so checking for conflicts alone is insufficient.
    runtime = {"GH_TOKEN", "GITHUB_TOKEN", "FACTORY_PUBLISHING_IDENTITY", "MIMIR_MODEL_SPEC",
               LEASE_SOCKET_ENV, LEASE_AUTH_ENV, "MIMIR_HEAVY_TIER", "MIMIR_HEAVY_LOCK_HELD"}
    for name, value in directives.items():
        if name in runtime or (name in ordinary and ordinary[name] != value):
            raise ValueError(f"configured PR test step conflicts with the ordinary job environment for {name}")
        if value:
            _validate_worker_value(name, value)


def address(value: str) -> str:
    # Linux abstract sockets avoid sockaddr_un's path limit on private homes.
    return "\0" + value.removeprefix("@")


def shell_wait_limit(timeout_ms: str | None) -> float:
    """Fit in the native shell's foreground timeout, when it was supplied."""
    try:
        timeout = int(timeout_ms)
    except (TypeError, ValueError):
        return SHORT_WAIT_S
    if timeout <= 0:
        # OpenCode sends 0 for a shell with no foreground timeout (e.g. Code Mode).
        # Keep the short wait unless we know the enclosing tool's time budget.
        return SHORT_WAIT_S
    available = max(0, min(timeout, (MAX_WAIT_S + SHELL_WAIT_MARGIN_S) * 1000)
                    / 1000 - SHELL_WAIT_MARGIN_S)
    return MAX_WAIT_S if available >= MAX_WAIT_S else min(SHORT_WAIT_S, available)


def shell_wait_remaining(deadline_ms: str | None) -> float | None:
    try:
        deadline = int(deadline_ms)
    except (TypeError, ValueError):
        return None
    remaining_ms = deadline - time.time_ns() // 1_000_000 - SHELL_WAIT_MARGIN_S * 1000
    return max(0, min(remaining_ms, MAX_WAIT_S * 1000)) / 1000


@dataclass
class Job:
    identifier: str
    argv: list[str]
    cwd: Path
    tier: str
    state: str = "queued"
    exit_code: int | None = None
    log: bytearray = field(default_factory=bytearray)
    task: asyncio.Task | None = None
    done: asyncio.Event = field(default_factory=asyncio.Event)
    left_queue: asyncio.Event = field(default_factory=asyncio.Event)
    queued_at: float = field(default_factory=time.monotonic)
    queue_position: int = 0
    oom_killed: int = 0
    lease_refused: bool = False
    env_overrides: Mapping[str, str | None] = field(default_factory=dict, repr=False)
    small_lease_auth: str | None = field(default=None, repr=False)
    focused_pytest: bool = False
    configured_step_id: str | None = None
    selector_count: int = 0
    small_cap_s: float | None = None
    launched: bool = False
    cancelled: bool = False

    def finish(self, task: asyncio.Task) -> None:
        # This also runs if cancellation prevented the coroutine from starting.
        if task.cancelling():
            self.exit_code = 130
            self.small_cap_s = None
            self.cancelled = True
        self.state = "done"
        self.left_queue.set()
        self.done.set()

    def small_cap_notice(self, seconds: float) -> str:
        guidance = SMALL_CAP_RETRY + " " if self.selector_count > 1 else ""
        return (
            f"{SMALL_CAP_NOTICE} ({seconds:g} s) for configured step {self.configured_step_id} "
            f"(selectors: {self.selector_count}). "
            f"{guidance}{SMALL_CAP_COMPLETION}"
        )


class JobService:
    def __init__(self, *, policy: list[str], checkout: Path, logs: Path,
                 environment: dict[str, str], token: str, local_key: str | None = None,
                 configured_steps: Mapping[str, ConfiguredJobStep] | None = None) -> None:
        self.policy = policy
        self.checkout = checkout.resolve()
        self.logs = logs
        self.environment = environment
        self.configured_steps = dict(configured_steps or {})
        self.token = token
        self.local_key = local_key if local_key is not None else local_job_key(environment)
        self.jobs: dict[str, Job] = {}
        # Only one command tree runs at once. This also lets the subreaper
        # attribute double-forked descendants without trusting process groups.
        self.execution = asyncio.Lock()
        self.stopping = False
        self.stop = asyncio.Event()
        self.handlers: set[asyncio.Task] = set()
        self.cleanup_error = False
        self.holders: list[asyncio.StreamWriter] = []
        self.local_holders: list[LocalJobSlot] = []
        self.infrastructure: list[list[int]] = []
        self.listener_lock = asyncio.Lock()
        self.recover = None
        self.admission_error: tuple[str, str] | None = None

    def command_descendants(self) -> list[list[int]]:
        return [w for w in command_descendants() if w not in self.infrastructure]

    async def reap_adopted_children(self, payload_pid: int | None = None) -> None:
        # Wait for listener recovery to publish its witness or reap a failed
        # launch before inspecting children.
        # All other host-spawned children are already registered at this point.
        async with self.listener_lock:
            infrastructure = self.infrastructure + [witness for _, witness in _LOCAL_BROKERS]
            children = Path(f"/proc/self/task/{os.getpid()}/children").read_text().split()
            for child in children:
                pid = int(child)
                if pid == payload_pid:
                    continue  # asyncio owns the command's wait status.
                identity = _process(pid)
                if identity is None or [pid, identity[1]] in infrastructure:
                    continue
                try:
                    os.waitpid(pid, os.WNOHANG)
                except ChildProcessError:
                    continue

    def append(self, job: Job, data: bytes) -> None:
        job.log.extend(data)
        del job.log[:-LOG_BYTES]
        path = self.logs / (job.identifier + ".log")
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "wb") as stream:
            stream.write(job.log)

    def start(self, argv: object, cwd: object, tier: object, *,
              configured_step: ConfiguredJobStep | None = None, step_id: str | None = None,
              selector_count: int = 0) -> Job:
        if (not isinstance(argv, list) or not argv or len(argv) > 1024
                or any(not isinstance(arg, str) or "\0" in arg for arg in argv)
                or sum(len(arg.encode()) for arg in argv) > 32768):
            raise ValueError("invalid command argv")
        # Helper permission is NOT permission to recursively execute arbitrary
        # payloads. Match only the original backend rules, not the helper rule.
        if not command_allowed(self.policy, argv):
            raise ValueError("command outside session shell allowlist")
        focused = configured_step is not None and configured_step.get("selector_routing") is not None
        if not isinstance(tier, str) or (tier not in {"medium", "large"} and not (tier == "small" and focused)):
            raise ValueError("invalid heavy tier")
        if not isinstance(cwd, str) or not Path(cwd).resolve().is_relative_to(self.checkout):
            raise ValueError("job directory outside session checkout")
        if self.stopping or self.cleanup_error or len(self.jobs) >= MAX_JOBS:
            raise ValueError("session jobs closed or full")
        overrides = dict(configured_step["environment"]) if configured_step is not None else {}
        if overrides:
            validate_configured_job_environment(overrides, self.environment)
        job = Job(secrets.token_hex(16), argv, Path(cwd).resolve(), tier, env_overrides=overrides,
                  small_lease_auth=configured_step.get("small_lease_auth") if focused else None,
                  focused_pytest=focused and pytest_command_index(argv) is not None,
                  configured_step_id=step_id, selector_count=selector_count)
        self.jobs[job.identifier] = job
        job.task = asyncio.create_task(self.run(job))
        job.task.add_done_callback(job.finish)
        return job

    async def run(self, job: Job) -> None:
        connection = None
        process = None
        pump = None
        slot = None
        oom_before = None
        run_timeout = None
        small_limit = None
        capped_limit = None
        stage = "job admission"

        def checkpoint(**updates):
            job.queue_position = updates["queue_position"]

        try:
            async with self.execution:
                # Previously admitted jobs may have been waiting when another
                # job's retirement failed. They must fail closed as well.
                if self.cleanup_error:
                    raise RuntimeError("job process cleanup unverified")
                try:
                    environment = dict(self.environment)
                    if job.tier == "small" and (
                        not environment.get("WORKLINK_LEASE_SOCKET") or not job.small_lease_auth
                    ):
                        stage = "controller lease relay"
                        raise ValueError("focused small jobs require controller lease authority")
                    if environment.get("WORKLINK_LEASE_SOCKET"):
                        stage = "controller lease relay"
                        reader, connection = await asyncio.open_unix_connection(
                            environment["WORKLINK_LEASE_SOCKET"], limit=1024)
                        auth = job.small_lease_auth if job.tier == "small" else environment["WORKLINK_LEASE_AUTH"]
                        request = {"auth": auth, "tier": job.tier}
                        if EXCLUSIVE_CLASS_ENV in environment:
                            request["exclusive_class"] = environment[EXCLUSIVE_CLASS_ENV]
                        connection.write((json.dumps(request) + "\n").encode())
                        await connection.drain()
                        expected = b"acquired " if job.tier == "small" else b"acquired\n"
                        response = await reader.readline()
                        if not response.startswith(expected):
                            job.lease_refused = True
                            raise ValueError("controller refused heavy lease")
                        if job.tier == "small":
                            seconds = response.removeprefix(expected).decode("ascii").strip()
                            if not seconds:
                                raise ValueError("controller omitted small lease time limit")
                            small_limit = small_run_limit({"MIMIR_HEAVY_SMALL_MAX_S": seconds})
                    elif environment.get("MIMIR_HEAVY_LOCK_FILE"):
                        raise ValueError("heavy jobs require the controller lease relay")
                    if job.tier != "small":
                        # Small steps use the shared scheduler across sessions
                        # instead, so their queue time is credited.
                        stage = "local compile scheduler"
                        slot = await _connect_job_slot(self.local_key, job.tier)
                        await slot.acquire(checkpoint)
                    self.admission_error = None
                    stage = "command execution"
                    for name, value in job.env_overrides.items():
                        if value is None:
                            environment.pop(name, None)
                        else:
                            environment[name] = value
                    disable_rustup_auto_install(environment)
                    # Nested helpers MUST honor this signal before trying either
                    # the shared lock or the relay. Cultivate's installed .sh does.
                    environment["MIMIR_HEAVY_LOCK_HELD"] = "1"
                    environment["MIMIR_HEAVY_TIER"] = job.tier
                    oom_before = read_oom_kill()
                    argv = job.argv
                    if small_limit is not None:
                        environment = small_execution_environment(argv, environment, configured_step=True)
                        argv = ["/usr/bin/nice", "-n", str(SMALL_NICE), "--", *argv]
                    elif job.focused_pytest:
                        environment["PYTEST_ADDOPTS"] = serial_pytest_addopts(environment.get("PYTEST_ADDOPTS", ""))
                    run_timeout = asyncio.timeout(small_limit)
                    async with run_timeout:
                        launch = asyncio.create_task(asyncio.create_subprocess_exec(
                            *argv, cwd=job.cwd, env=environment,
                            stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE,
                            stderr=asyncio.subprocess.STDOUT, start_new_session=True,
                        ))
                        try:
                            process = await asyncio.shield(launch)
                        except asyncio.CancelledError:
                            # Cancellation must not lose a just-spawned process.
                            process = await launch
                            raise
                        job.state = "running"
                        job.launched = True
                        job.left_queue.set()

                        async def output() -> None:
                            while data := await process.stdout.read(65536):
                                self.append(job, data)

                        pump = asyncio.create_task(output())
                        # Process.wait() can wait for inherited pipes after the
                        # leader exits. Notice that exit before cleaning adoptees.
                        while process.returncode is None:
                            # An adopted zombie keeps its process group visible.
                            # Commands may wait for that group to disappear.
                            await self.reap_adopted_children(process.pid)
                            await asyncio.sleep(0.02)
                        job.exit_code = process.returncode
                except TimeoutError:
                    if run_timeout is None or not run_timeout.expired():
                        raise
                    # A command can exit while the polling loop sleeps. Keep
                    # its real status if it already exited before retirement.
                    if process is not None and process.returncode is not None:
                        job.exit_code = process.returncode
                    else:
                        capped_limit = small_limit
                finally:
                    async def retire() -> None:
                        if process is None:
                            if connection is not None:
                                connection.close()
                                await connection.wait_closed()
                            if slot is not None:
                                slot.close()
                            return
                        # Include escaped process groups and reparented children.
                        # The installed service is a Linux subreaper.
                        try:
                            survivors = await terminate_descendants(self.command_descendants())
                            if survivors:
                                raise RuntimeError("job process cleanup unverified")
                            await process.wait()
                            if pump is not None:
                                await asyncio.wait_for(pump, 2)
                            await self.reap_adopted_children()
                        except BaseException:
                            self.cleanup_error = True
                            if connection is not None:
                                self.holders.append(connection)
                            if slot is not None:
                                self.local_holders.append(slot)
                            raise
                        if connection is not None:
                            connection.close()
                            await connection.wait_closed()
                        if slot is not None:
                            slot.close()

                    retirement = asyncio.create_task(retire())
                    try:
                        while True:
                            try:
                                await asyncio.shield(retirement)
                                break
                            except asyncio.CancelledError:
                                continue
                    finally:
                        job.oom_killed = oom_kill_delta(oom_before)
                if capped_limit is not None:
                    if job.oom_killed:
                        raise TimeoutError  # Keep the OOM on the ordinary failure path.
                    separator = "\n" if job.log and not job.log.endswith(b"\n") else ""
                    self.append(job, (separator + job.small_cap_notice(capped_limit) + "\n").encode())
                    job.exit_code = SMALL_CAP_EXIT
                    job.small_cap_s = capped_limit
        except (OSError, ValueError, RuntimeError, TimeoutError) as exc:
            # This is a downstream admission/command failure, not a failed
            # connection from the CLI to this service. Never conflate the two.
            cause = str(exc) if isinstance(exc, _LocalSchedulerStartupError) else failure_cause(exc)
            guidance = ("this job can be started again" if stage == "local compile scheduler"
                        else "command not retried; inspect the named service")
            self.append(job, f"worklink-job: JobExecutionError: {stage}: {cause}; {guidance}\n".encode())
            if stage in {"controller lease relay", "local compile scheduler"}:
                self.admission_error = (stage, cause)
            job.exit_code = 1
        finally:
            if pump is not None and not pump.done():
                pump.cancel()
                await asyncio.gather(pump, return_exceptions=True)

    def result(self, job: Job, tail: int = 80) -> dict:
        text = bytes(job.log[-TAIL_BYTES:]).decode("utf-8", "replace")
        result = {"id": job.identifier, "state": job.state, "tier": job.tier,
                  "exit_code": job.exit_code if job.state == "done" else None,
                  "log": "\n".join(text.splitlines()[-tail:]) if tail else "",
                  "queue_position": job.queue_position, **oom_report(job.oom_killed)}
        if job.state == "queued":
            result.update(queue_wait_s=round(max(0, time.monotonic() - job.queued_at), 3),
                          queue_notice="The controller adds witnessed heavy-lease queue time to the "
                                       "builder window, up to its cap.")
        elif job.lease_refused:
            result["queue_notice"] = (
                "The heavy-lease request was refused. Only queue time already witnessed by the "
                "controller is added to the builder window.")
        if job.done.is_set() and job.small_cap_s is not None:
            # Separate service-owned metadata from the command's arbitrary log.
            result["cap_notice"] = job.small_cap_notice(job.small_cap_s)
        return result

    def small_cap_steps(self) -> dict[str, float]:
        # Jobs are in start order. A command that failed after the cap removes
        # the record; one that failed earlier may have been fixed since. A job
        # that was cancelled or never launched has no result of its own.
        caps = {step_id: step["prior_small_cap_s"] for step_id, step in self.configured_steps.items()
                if "prior_small_cap_s" in step}
        for job in self.jobs.values():
            if job.configured_step_id is None or not job.done.is_set():
                continue
            if job.small_cap_s is not None:
                if job.selector_count == 1:
                    caps[job.configured_step_id] = job.small_cap_s
            elif job.launched and not job.cancelled and job.exit_code != 0:
                caps.pop(job.configured_step_id, None)
        return caps

    async def queue_result(self, job: Job, tail: int = 80) -> dict:
        from .lease_wait import credit_status

        if job.state != "queued":
            return self.result(job, tail)
        credit = await credit_status(self.environment)
        result = self.result(job, tail)
        if result["state"] == "queued":
            result.update(credit)
        return result

    async def dispatch(self, request: dict) -> dict:
        if (not isinstance(request, dict) or not isinstance(request.get("auth"), str)
                or not hmac.compare_digest(request["auth"], self.token)):
            raise ValueError("unknown session job")
        op = request.get("op")
        if op == "recover" and self.recover is not None:
            if self.stopping:
                raise JobServiceUnavailable("ListenerRestartRefused: session host is closing")
            await self.recover()
            return {"recovered": True, "listener": self.infrastructure}
        if op == "start":
            if request.keys() & {"duration", "state"}:
                raise ValueError("job duration and state are service-owned")
            return self.result(self.start(request.get("argv"), request.get("cwd"), request.get("tier")))
        if op == "start-step":
            step_id = request.get("step")
            step = self.configured_steps.get(step_id)
            if step is None:
                raise ValueError("unknown configured job step")
            if request.keys() & {"tier", "duration", "state"}:
                raise ValueError("configured step tier, duration and state are service-owned")
            selectors = request.get("selectors", [])
            argv = _configured_step_argv(step, selectors, self.checkout)
            return self.result(self.start(argv, str(self.checkout), step["tier"], configured_step=step,
                                          step_id=step_id, selector_count=len({Path(item) for item in selectors})))
        if op == "active":
            result = {"active": self.cleanup_error or any(not job.done.is_set() for job in self.jobs.values()),
                      "jobs": len(self.jobs)}
            if not result["active"] and (caps := self.small_cap_steps()):
                result["small_cap_steps"] = caps
            if self.admission_error:
                stage, cause = self.admission_error
                result["service_error"] = f"{stage}: {cause}; job admission unavailable"
                if stage == "local compile scheduler":
                    result["service_error_retryable"] = True
            return result
        if op == "close":
            self.stopping = True  # Fence admission before cancelling anything.
            await self.close_jobs()
            return {"closed": True}
        job = self.jobs.get(request.get("id"))
        if job is None:
            raise ValueError("unknown session job")
        if op == "wait":
            timeout = bounded_timeout(request.get("timeout", SHORT_WAIT_S))
            if job.state == "queued":
                # Queue waits in either lane return promptly when the job starts.
                event = job.left_queue
            else:
                # Running jobs return completion or a bounded log update.
                event = job.done
                timeout = min(timeout, SHORT_WAIT_S)
            try:
                async with asyncio.timeout(timeout):
                    await event.wait()
            except TimeoutError:
                pass
            return await self.queue_result(job)
        elif op == "cancel":
            if not job.done.is_set():
                if not job.task.cancelling():
                    job.task.cancel()
                await job.done.wait()
            if self.cleanup_error:
                raise RuntimeError("job process cleanup unverified")
        elif op == "log":
            tail = request.get("tail", 80)
            if type(tail) is not int or not 0 <= tail <= 1000:
                raise ValueError("invalid log tail")
            return await self.queue_result(job, tail)
        else:
            raise ValueError("unknown job operation")
        return self.result(job)

    async def accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        self.handlers.add(task)
        try:
            if self.stop.is_set():
                return
            try:
                request = json.loads(await asyncio.wait_for(reader.readline(), 5))
                if isinstance(request, dict) and request.get("op") == "wait":
                    response = await reply_while_connected(reader, self.dispatch(request))
                    if response is None:
                        return
                else:
                    response = await self.dispatch(request)
            except JobServiceUnavailable as exc:
                response = {"error": str(exc), "type": "job_service_unavailable"}
            except (OSError, ValueError, TypeError, RuntimeError, TimeoutError):
                response = {"error": "job request refused"}
            writer.write(json.dumps(response).encode() + b"\n")
            await writer.drain()
            if response.get("closed"):
                self.stop.set()
        except OSError:
            pass
        finally:
            writer.close()
            try:
                with suppress(OSError):
                    await writer.wait_closed()
            finally:
                self.handlers.discard(task)

    async def close_jobs(self) -> None:
        self.stopping = True
        for job in self.jobs.values():
            if not job.done.is_set() and not job.task.cancelling():
                job.task.cancel()
        # A task can already be done while its finalization callback is pending.
        await asyncio.gather(
            *(job.task for job in self.jobs.values()),
            *(job.done.wait() for job in self.jobs.values()),
            return_exceptions=True,
        )
        if self.cleanup_error:
            survivors = await terminate_descendants(self.command_descendants())
            if survivors:
                raise RuntimeError("job process cleanup unverified")
            self.cleanup_error = False
            for connection in self.holders:
                connection.close()
                await connection.wait_closed()
            self.holders.clear()
            for slot in self.local_holders:
                slot.close()
            self.local_holders.clear()


class JobServiceUnavailable(RuntimeError):
    """Safe, typed transport failure; no payload or credential in diagnostics."""


class JobWaitConnectionLost(JobServiceUnavailable):
    def __init__(self) -> None:
        super().__init__(
            "Connection lost while waiting for a job. The job is unaffected by the disconnect; "
            "retry worklink-job wait in a fresh shell call."
        )


async def _rpc(reference: dict, op: str, **arguments: object) -> dict:
    reader, writer = await asyncio.wait_for(
        asyncio.open_unix_connection(address(reference["socket"]), limit=128 * 1024), RPC_CONNECT_TIMEOUT_S)
    try:
        request = {"auth": reference["auth"], "op": op, **arguments}
        writer.write((json.dumps(request) + "\n").encode())
        await writer.drain()
        reply = await asyncio.wait_for(reader.readline(), reply_timeout(request))
        if op == "wait" and not reply:
            raise JobWaitConnectionLost()
        response = json.loads(reply)
        if "error" in response:
            if response.get("type") == "job_service_unavailable":
                raise JobServiceUnavailable(response["error"])
            raise ValueError(response["error"])
        return response
    except (ConnectionResetError, BrokenPipeError):
        if op == "wait":
            raise JobWaitConnectionLost() from None
        raise
    finally:
        writer.close()
        with suppress(OSError):
            await writer.wait_closed()


async def rpc(reference: dict, op: str, **arguments: object) -> dict:
    # Only a refused/missing listener is unambiguously before admission. Never
    # replay an uncertain start after a reset/timeout once bytes may be sent.
    try:
        return await _rpc(reference, op, **arguments)
    except (ConnectionRefusedError, FileNotFoundError) as cause:
        recovery = reference.get("host_socket")
        if recovery is None:
            raise JobServiceUnavailable(
                f"JobServiceUnavailable: {failure_cause(cause)}; recovery unavailable (no lifetime host)") from None
        try:
            async with asyncio.timeout(RECOVERY_TIMEOUT_S):
                await _rpc({**reference, "socket": recovery}, "recover")
            return await _rpc(reference, op, **arguments)
        except JobWaitConnectionLost:
            raise
        except (OSError, ValueError, RuntimeError, TimeoutError) as exc:
            detail = str(exc) if isinstance(exc, JobServiceUnavailable) else failure_cause(exc)
            raise JobServiceUnavailable(
                f"JobServiceUnavailable: {failure_cause(cause)}; listener restart and one retry failed: "
                f"{detail}; stop attempt with work preserved") from None
    except (OSError, TimeoutError) as exc:
        raise JobServiceUnavailable(
            f"JobServiceUnavailable: {failure_cause(exc)}; admission uncertain, not replayed; "
            "stop attempt with work preserved") from None


def reference_path(controller: Path, session: str) -> Path:
    return controller.with_name(f"{controller.stem}.{session}.jobs.json")


class JobServiceReadyTimeout(TimeoutError):
    """Readiness expired before the session could be admitted."""


async def _capture_startup_stderr(reader: asyncio.StreamReader, captured: bytearray) -> None:
    while chunk := await reader.read(4096):
        # Drain even after filling the buffer so log output cannot stall startup.
        remaining = _JOB_SERVICE_STARTUP_STDERR_BYTES + 1 - len(captured)
        captured.extend(chunk[:remaining])


def _startup_stderr(captured: bytearray, sensitive: list[str]) -> str:
    from mimir.redaction import redact_text, redact_url_userinfo

    if len(captured) > _JOB_SERVICE_STARTUP_STDERR_BYTES:
        # Do not publish a prefix that could end inside a sensitive value.
        return "<startup stderr exceeded capture limit>"
    text = captured.decode(errors="replace")
    materials = {form for value in sensitive if value for form in (value, json.dumps(value)[1:-1])}
    for value in sorted(materials, key=len, reverse=True):
        text = text.replace(value, "<redacted>")
    text = redact_text(redact_url_userinfo(text))
    text = " ".join("".join(c for c in text if c.isprintable() or c.isspace()).split())
    return text[-768:] or "<empty>"


async def start_service(controller: Path, session: str, *, policy: list[str], checkout: Path,
                        environment: dict[str, str], deadline_ms: int,
                        configured_steps: Mapping[str, ConfiguredJobStep] | None = None) -> dict[str, str]:
    from .daemon_service import atomic_json

    logs = Path(environment["HOME"]) / (session + ".jobs")
    logs.mkdir(mode=0o700)
    reference = {"socket": "@wl-job-" + secrets.token_hex(16),
                 "host_socket": "@wl-job-host-" + secrets.token_hex(16), "auth": secrets.token_hex(32),
                 "finished": str(logs / "closed.json")}
    config = {"policy": policy, "checkout": str(checkout), "logs": str(logs),
              "environment": environment, "reference": reference, "deadline_ms": deadline_ms,
              "local_key": local_job_key(environment), "configured_steps": configured_steps or {}}
    loop = asyncio.get_running_loop()
    started = loop.time()
    remaining = deadline_ms / 1000 - time.time()
    if remaining <= 0:
        raise JobServiceReadyTimeout("session job service readiness timed out after 0.0s; stderr: <empty>")
    ready_by = started + min(JOB_SERVICE_READY_HANG_GUARD_S, remaining)
    guard = asyncio.timeout_at(ready_by)
    process = None
    capture = None
    captured = bytearray()
    try:
        async with guard:
            process = await asyncio.create_subprocess_exec(
                sys.executable, "-I", "-c",
                "from mimir_cultivate.worklink.jobs import service_main; service_main()",
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE, start_new_session=True,
                # Never import from checkout/PYTHONPATH, or inherit builder secrets here.
                env={"PATH": "/usr/bin:/bin"}, cwd="/",
            )
            capture = asyncio.create_task(_capture_startup_stderr(process.stderr, captured))
            identity = _process(process.pid)
            if identity is None:
                raise RuntimeError("session job service exited during startup")
            reference.update(pid=process.pid, ticks=identity[1])
            # Persist the process witness BEFORE sending configuration/admitting jobs.
            atomic_json(reference_path(controller, session), reference,
                        uid=os.geteuid(), gid=os.getegid(), mode=0o600)
            process.stdin.write(json.dumps(config).encode() + b"\n")
            await process.stdin.drain()
            process.stdin.close()
            if await process.stdout.readline() != b"ready\n":
                raise RuntimeError("session job service unavailable")
            if loop.time() >= ready_by or time.time() * 1000 >= deadline_ms:
                raise JobServiceReadyTimeout
    except BaseException as exc:
        readiness_expired = isinstance(exc, JobServiceReadyTimeout) or (
            isinstance(exc, TimeoutError) and guard.expired()
        )
        elapsed = loop.time() - started
        if process is not None:
            if process.returncode is None:
                process.kill()
            await process.wait()
            if capture is not None:
                await capture
            # No credentials reached the session, so no command could be admitted.
            atomic_json(Path(reference["finished"]), {"closed": True},
                        uid=os.geteuid(), gid=os.getegid(), mode=0o600)
        if readiness_expired:
            sensitive = [reference["auth"], *(environment.get(key, "") for key in
                         ("GH_TOKEN", "GITHUB_TOKEN", "FACTORY_PUBLISHING_IDENTITY"))]
            raise JobServiceReadyTimeout(
                f"session job service readiness timed out after {elapsed:.1f}s; "
                f"stderr: {_startup_stderr(captured, sensitive)}"
            ) from None
        raise
    finally:
        if capture is not None and not capture.done():
            capture.cancel()
            await asyncio.gather(capture, return_exceptions=True)
    return {SOCKET_ENV: reference["socket"], AUTH_ENV: reference["auth"],
            HOST_ENV: reference["host_socket"]}


def _job_reference(controller: Path, session: str) -> dict:
    from .daemon_service import read_json

    reference = read_json(reference_path(controller, session), uid=os.geteuid(), mode=0o600)
    if (not isinstance(reference, dict)
            or type(reference.get("pid")) is not int or reference["pid"] <= 1
            or type(reference.get("ticks")) is not int or reference["ticks"] <= 0
            or not isinstance(reference.get("finished"), str) or not Path(reference["finished"]).is_absolute()):
        raise RuntimeError("invalid session job relay witness")
    return reference


def _require_closed_marker(reference: dict) -> None:
    from .daemon_service import read_json

    try:
        ended = read_json(Path(reference["finished"]), uid=os.geteuid(), mode=0o600)
    except FileNotFoundError:
        raise RuntimeError("session job cleanup unverified: jobs channel has no closed marker") from None
    if not isinstance(ended, dict) or set(ended) != {"closed"} or ended["closed"] is not True:
        raise RuntimeError("session job cleanup unverified: jobs channel closed marker is invalid")


def require_jobs_closed(controller: Path, session: str, *, require_reference: bool = True) -> None:
    """Local-only proof. Do not contact or restart the listener during attestation."""
    try:
        reference = _job_reference(controller, session)
    except FileNotFoundError:
        if require_reference:
            raise RuntimeError("session job cleanup unverified: missing job relay witness") from None
        return
    if _alive([reference["pid"], reference["ticks"]]):
        raise RuntimeError("session job cleanup unverified: job relay is still alive")
    _require_closed_marker(reference)


async def session_jobs(controller: Path, session: str, *, close: bool = False,
                       require_live: bool = False, small_cap_steps: dict[str, float] | None = None) -> bool:
    try:
        reference = _job_reference(controller, session)
    except FileNotFoundError:
        return False
    witness = [reference["pid"], reference["ticks"]]
    if not _alive(witness):
        # A vanished server alone is not proof that its children were reaped.
        _require_closed_marker(reference)
        if require_live:
            raise JobServiceUnavailable(
                "JobServiceUnavailable: lifetime host exited with clean shutdown; "
                "cannot recover listener without host; retain work and end attempt")
        return False
    if not close:
        try:
            async with asyncio.timeout(RECOVERY_TIMEOUT_S + 4):
                status = await rpc(reference, "active")
            # Scheduler admission is attempted afresh for each job. Its last
            # failure is diagnostic, not a reason to retire the session.
            if (not status["active"] and status.get("service_error")
                    and status.get("service_error_retryable") is not True):
                raise JobServiceUnavailable(
                    "JobServiceUnavailable: " + status["service_error"] +
                    "; no command replayed; inspect named dependency or stop with work preserved")
            if small_cap_steps is not None and not status["active"]:
                small_cap_steps.update(status.get("small_cap_steps", {}))
            return status["active"]
        except (JobServiceUnavailable, TimeoutError) as cause:
            # A working lifetime host can still own a long-running job even
            # when listener replacement fails. Do not mistake that for idleness.
            if reference.get("host_socket"):
                try:
                    async with asyncio.timeout(3):
                        status = await _rpc({**reference, "socket": reference["host_socket"]}, "active")
                    if status["active"]:
                        return True
                except (OSError, ValueError, RuntimeError, TimeoutError):
                    pass
            if isinstance(cause, TimeoutError):
                raise JobServiceUnavailable(
                    "JobServiceUnavailable: host health probe timed out; "
                    "bounded listener recovery/probe failed; retain work") from None
            raise
    # At the builder deadline the lifetime host can close its socket before it
    # replies to "close". Allow that in-flight shutdown to finish, and use only
    # the local exit + closed marker as proof. Never restart a closing listener.
    try:
        async with asyncio.timeout(5):
            try:
                await _rpc({**reference, "socket": reference.get("host_socket", reference["socket"])}, "close")
            except (OSError, ValueError, RuntimeError):
                pass
            while _alive(witness):
                await asyncio.sleep(0.02)
    except TimeoutError:
        pass
    require_jobs_closed(controller, session)
    return False


async def serve(config: dict, *, on_ready: Callable[[], None] | None = None) -> None:
    import ctypes

    # Reparent double forks here rather than to PID 1, preserving cleanup scope.
    if ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0) != 0:
        raise RuntimeError("job service requires Linux child subreaper")
    service = JobService(policy=config["policy"], checkout=Path(config["checkout"]),
                         logs=Path(config["logs"]), environment=config["environment"],
                         token=config["reference"]["auth"], local_key=config["local_key"],
                         configured_steps=config.get("configured_steps"))
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, service.stop.set)
    # The lifetime host owns all job state/processes. A disposable public
    # listener forwards requests; replacing it cannot reset MAX_JOBS, lose a
    # running job, or require resubmitting a command.
    listener = Listener(config["reference"], service.infrastructure, service.listener_lock)
    service.recover = listener.recover
    server = await asyncio.start_unix_server(
        service.accept, address(config["reference"].get("host_socket", config["reference"]["socket"])),
        limit=65536)
    try:
        if "host_socket" in config["reference"]:
            await listener.recover()
        # The helper captures stderr only through startup. Do not retain its
        # pipe (or block/break on writes) after the helper has returned.
        if on_ready is not None:
            on_ready()
        print("ready", flush=True)
        await asyncio.wait_for(service.stop.wait(), max(0, config["deadline_ms"] / 1000 - time.time()))
    except TimeoutError:
        pass
    finally:
        server.close()
        service.stop.set()
        await service.close_jobs()
        await listener.retire()
        pending = list(service.handlers)
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        # Python 3.12+ waits for connected clients too.
        await server.wait_closed()
        from .daemon_service import atomic_json
        atomic_json(Path(config["reference"]["finished"]), {"closed": True},
                    uid=os.geteuid(), gid=os.getegid(), mode=0o600)


def main() -> int:
    from .builder_reports import submit_report

    parser = argparse.ArgumentParser(prog="worklink-job")
    sub = parser.add_subparsers(dest="op", required=True)
    start = sub.add_parser("start")
    start.add_argument("--tier", choices=("medium", "large"), default="medium")
    start.add_argument("argv", nargs=argparse.REMAINDER)
    start_step = sub.add_parser("start-step", help="Run a controller-configured test step")
    start_step.add_argument("step")
    start_step.add_argument("selectors", nargs=argparse.REMAINDER)
    report = sub.add_parser("report", help="Record a builder problem for the operator")
    report.add_argument("category")
    report.add_argument("text")
    for op in ("wait", "log", "cancel"):
        item = sub.add_parser(op)
        item.add_argument("id")
        if op == "wait":
            item.add_argument("--timeout", type=float, help="request a shorter wait (seconds)")
        if op == "log":
            item.add_argument("--tail", type=int, default=80)
    args = vars(parser.parse_args())
    op = args.pop("op")
    if op == "report":
        try:
            submit_report(Path(os.environ["HOME"]), **args)
        except (KeyError, OSError, ValueError, RecursionError):
            print("worklink-job: builder report refused (check the category, text and report limit)",
                  file=sys.stderr)
            return 1
        print("Builder report queued for Worklink to observe.")
        return 0
    if op == "start":
        args["argv"] = args["argv"][1:] if args["argv"][:1] == ["--"] else args["argv"]
        args["cwd"] = os.getcwd()
    if op == "start-step" and args["selectors"][:1] == ["--"]:
        args["selectors"] = args["selectors"][1:]
    try:
        no_wait_budget = False
        if op == "wait":
            limit = shell_wait_limit(os.environ.get(SHELL_TIMEOUT_ENV))
            remaining = shell_wait_remaining(os.environ.get(SHELL_DEADLINE_ENV))
            if remaining is not None:
                # Clock skew or a backwards jump may overstate the remainder.
                # Never wait longer than the original native timeout allows.
                limit = min(limit, remaining)
                no_wait_budget = limit == 0
            requested = args["timeout"]
            args["timeout"] = limit if requested is None else min(bounded_timeout(requested), limit)
        reference = {"socket": os.environ[SOCKET_ENV], "auth": os.environ[AUTH_ENV],
                     "host_socket": os.environ.get(HOST_ENV)}
        result = asyncio.run(rpc(reference, op, **args))
        if no_wait_budget and result["state"] != "done":
            result["wait_notice"] = (
                "Too little time remains in this shell call to wait. "
                "Run worklink-job wait again in a fresh shell call."
            )
        print(json.dumps(result))
        return 0
    except JobServiceUnavailable as exc:
        print(f"worklink-job: {exc}", file=sys.stderr)
        return 1
    except (KeyError, OSError, ValueError, TimeoutError):
        print("worklink-job: session job request refused", file=sys.stderr)
        return 1


def service_main() -> None:
    """Private installed Python entry point, deliberately absent from the CLI."""
    def close_startup_stderr() -> None:
        with open(os.devnull, "wb") as discard:
            os.dup2(discard.fileno(), sys.stderr.fileno())

    asyncio.run(serve(json.loads(sys.stdin.buffer.readline(262144)), on_ready=close_startup_stderr))


if __name__ == "__main__":
    raise SystemExit(main())
