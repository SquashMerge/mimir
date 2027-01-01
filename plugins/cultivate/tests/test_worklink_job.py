"""Installed async heavy jobs, exercised without a coding CLI or deployment."""
from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack, asynccontextmanager, closing, nullcontext
import inspect
import json
import os
from pathlib import Path
import select
import shlex
import signal
import socket
import subprocess
import sys
import textwrap
from threading import Event
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call

import pytest

from mimir.heavy_run import helper_path
from mimir_cultivate.repository import _ResolvedTestLeg
from mimir_cultivate.worklink import job_listener, jobs, lease_wait
from mimir_cultivate.worklink.backends.base import SessionRequest
from mimir_cultivate.worklink.compute import (
    ComputeResult, LaunchHandle, PRRemediationSuite, WorkSpec, _pr_test_directives, _pr_worker_test_commands,
)
from mimir_cultivate.worklink.daemon_client import OpenCodeDaemonClient
from mimir_cultivate.worklink.daemon_processes import _alive, _process, _signal
from mimir_cultivate.worklink.daemon_service import read_json
from mimir_cultivate.worklink.daemon_sessions import SessionController, session_environment, session_permissions
from mimir_cultivate.worklink.lease_wait import BuilderLeaseCompute, LeaseRelay
from tests.timing import HANG_GUARD_SECONDS, SUBPROCESS_HANG_GUARD_SECONDS
from tests.worklink_daemon_fixtures import FakeOpenCodeDaemon

pytestmark = pytest.mark.skipif(not sys.platform.startswith("linux"), reason="Linux Worklink executor jobs")


def test_local_scheduler_tiers_capacity_and_fifo():
    scheduler = jobs.LocalScheduler()
    for owner, weight in (("builder", 1), ("repair", 1)):
        scheduler.entries[owner] = {"weight": weight, "running": False}
        assert scheduler.status(owner) == {"state": "running", "queue_position": 0}
    scheduler.entries["large"] = {"weight": 2, "running": False}
    scheduler.entries["later"] = {"weight": 1, "running": False}
    assert scheduler.status("large") == {"state": "queued", "queue_position": 1}
    assert scheduler.status("later") == {"state": "queued", "queue_position": 2}
    del scheduler.entries["builder"]
    assert scheduler.status("large")["state"] == "queued"
    # A medium cannot jump the waiting large even though one slot is free.
    assert scheduler.status("later")["state"] == "queued"
    del scheduler.entries["repair"]
    assert scheduler.status("large")["state"] == "running"
    assert scheduler.status("later")["state"] == "queued"
    del scheduler.entries["large"]
    assert scheduler.status("later")["state"] == "running"


def test_command_cleanup_excludes_only_exact_installed_broker(monkeypatch):
    broker = SimpleNamespace(poll=lambda: None)
    monkeypatch.setattr(jobs, "_LOCAL_BROKERS", [(broker, [111, 12])])
    monkeypatch.setattr(jobs, "snapshot_descendants", lambda pid: [[111, 12], [111, 13], [222, 12]])
    assert jobs.command_descendants() == [[111, 13], [222, 12]]


async def test_local_scheduler_disconnect_releases_capacity(scheduler_key):
    key = scheduler_key
    # A concurrent starter cannot bind the same abstract socket.
    await asyncio.wait_for(jobs._serve_local_scheduler(key), SUBPROCESS_HANG_GUARD_SECONDS)
    first = jobs.LocalJobSlot(key, "large")
    second = jobs.LocalJobSlot(key)
    try:
        assert first.poll()
        assert not second.poll() and second.position == 1
        first.close()
        await asyncio.wait_for(second.acquire(), 5)
        assert second.position == 0
    finally:
        first.close()
        second.close()


def test_local_job_slot_recovers_when_scheduler_dies_before_ready(monkeypatch):
    """Kill the connected socket owner, not a mock of the reconnect operation."""
    import secrets

    key = secrets.token_hex(16)
    # Own all process witnesses and the namespace used by this test.
    monkeypatch.setattr(jobs, "_LOCAL_BROKERS", [])
    listener = socket.socket(socket.AF_UNIX)
    listener.bind("\0wl-local-jobs-" + key)
    listener.listen()
    process = subprocess.Popen([
        sys.executable, "-I", "-c",
        "import socket, sys; "
        "listener = socket.socket(fileno=int(sys.argv[1])); "
        "connection, _ = listener.accept(); listener.close(); "
        "connection.recv(128); connection.close()",
        str(listener.fileno()),
    ], pass_fds=(listener.fileno(),))
    listener.close()
    slot = None
    try:
        slot = jobs.LocalJobSlot(key)
        assert slot.poll()
        assert len(jobs._LOCAL_BROKERS) == 1
    finally:
        if slot is not None:
            slot.close()
        if process.poll() is None:
            process.kill()
        process.wait(timeout=5)
        for broker, _ in jobs._LOCAL_BROKERS:
            if broker.poll() is None:
                broker.kill()
            broker.wait(timeout=5)


def test_local_job_slot_reinitialization_mutation_killed(monkeypatch):
    monkeypatch.setattr(jobs.LocalJobSlot, "_connect", mutant(
        jobs.LocalJobSlot._connect, "if attempt == 1:", "if True:",
    ))
    with pytest.raises((OSError, ValueError)):
        test_local_job_slot_recovers_when_scheduler_dies_before_ready(monkeypatch)


def startup_pipe(data=b""):
    reader, writer = os.pipe()
    with os.fdopen(writer, "wb") as stream:
        stream.write(data)
    return os.fdopen(reader, "rb")


def test_local_job_slot_startup_failure_has_cause_and_closes_transports(monkeypatch):
    transports = []
    def connection(*args):
        transport = Mock()
        transport.connect.side_effect = ConnectionRefusedError()
        transports.append(transport)
        return transport

    errors = []
    def spawn(*args, **kwargs):
        assert kwargs["stderr"] == subprocess.PIPE
        error = startup_pipe(b"OSError: [Errno 24] Too many open files")
        errors.append(error)
        return SimpleNamespace(pid=123, poll=lambda: 1, stderr=error)

    monkeypatch.setattr(jobs.socket, "socket", connection)
    monkeypatch.setattr(jobs.subprocess, "Popen", spawn)
    monkeypatch.setattr(jobs, "_process", lambda pid: None)
    monkeypatch.setattr(jobs, "_LOCAL_BROKERS", [])
    with pytest.raises(OSError, match="startup exited 1: OSError:.*Too many open files"):
        jobs.LocalJobSlot("unit")
    assert len(transports) == len(errors) == 1
    assert errors[0].closed
    transports[0].close.assert_called_once()


@pytest.fixture
def scheduler_clock(monkeypatch):
    clock = SimpleNamespace(now=0.0)

    def wait(_seconds):
        clock.now += 0.25
        assert clock.now <= 8.0, "startup exceeded the original readiness deadline"

    monkeypatch.setattr(jobs, "Event", lambda: SimpleNamespace(is_set=lambda: False, wait=wait))
    monkeypatch.setattr(jobs, "time", SimpleNamespace(monotonic=lambda: clock.now))
    monkeypatch.setattr(jobs, "JOB_SERVICE_READY_HANG_GUARD_S", 8.0)
    return clock


@pytest.mark.parametrize("statuses,ready_at,starts", [
    ((None,), 7.0, [0.0]),  # Still starting well past the lost-bind grace period.
    ((0,), 0.5, [0.0]),  # The winner becomes reachable.
    ((0, None), 1.25, [0.0, 1.0]),  # The winner is gone; the replacement serves.
    ((0, 0, 0), 2.25, [0.0, 1.0, 2.0]),  # Each clean exit gets its own grace period.
    ((0, None), None, [0.0, 1.0]),  # The replacement stalls; the original deadline applies.
])
def test_local_job_slot_restarts_only_after_clean_exit_and_refused_connections(
    monkeypatch, scheduler_clock, statuses, ready_at, starts,
):
    spawn_times = []
    brokers = []

    def spawn(key):
        assert key == "same-cap"
        status = statuses[len(brokers)]
        if brokers:
            assert brokers[-1].stderr.closed
        data = b"waiting on https://sample-user@example.invalid\n" if ready_at is None else b""
        broker = SimpleNamespace(poll=lambda: status, stderr=startup_pipe(data))
        brokers.append(broker)
        spawn_times.append(scheduler_clock.now)
        return broker

    def connect(endpoint):
        assert endpoint == "\0wl-local-jobs-same-cap"
        if ready_at is None or scheduler_clock.now < ready_at:
            raise ConnectionRefusedError

    transport = Mock()
    transport.connect.side_effect = connect
    transport.makefile.return_value.readline.return_value = b"ready\n"
    monkeypatch.setattr(jobs, "_start_local_scheduler", spawn)
    monkeypatch.setattr(jobs.socket, "socket", lambda *_: transport)

    if ready_at is None:
        with pytest.raises(jobs._LocalSchedulerStartupError) as error:
            jobs.LocalJobSlot("same-cap")
        assert scheduler_clock.now == 8.0
        assert str(error.value) == (
            "local scheduler socket not ready after 8s; "
            "stderr: waiting on https://[REDACTED]@example.invalid"
        )
    else:
        with closing(jobs.LocalJobSlot("same-cap")):
            assert scheduler_clock.now == ready_at
    assert spawn_times == starts
    assert all(broker.stderr.closed for broker in brokers)


def test_local_job_slot_keeps_live_starter_across_handshakes(monkeypatch, scheduler_clock):
    spawn_times = []

    def spawn(_key):
        spawn_times.append(scheduler_clock.now)
        return SimpleNamespace(poll=lambda: None, stderr=startup_pipe())

    def transport_ready_at(ready_at, reply):
        def connect(endpoint):
            assert endpoint == "\0wl-local-jobs-same-cap"
            if scheduler_clock.now < ready_at:
                raise ConnectionRefusedError

        def readline(_limit):
            assert scheduler_clock.now == ready_at
            return reply

        transport = Mock()
        transport.connect.side_effect = connect
        transport.makefile.return_value.readline.side_effect = readline
        return transport

    # Another owner accepts while this job's own starter is still running,
    # then drops the handshake. The next socket must wait for the same starter.
    retiring = transport_ready_at(0.25, b"")
    ready = transport_ready_at(0.75, b"ready\n")
    monkeypatch.setattr(jobs, "_start_local_scheduler", spawn)
    monkeypatch.setattr(jobs.socket, "socket", Mock(side_effect=[retiring, ready]))

    with closing(jobs.LocalJobSlot("same-cap")) as slot:
        assert slot.connection is ready
        retiring.close.assert_called_once_with()
        retiring.makefile.return_value.close.assert_called_once_with()
    assert spawn_times == [0.0]


def test_local_job_slot_failed_replacement_reports_only_its_own_stderr(monkeypatch, scheduler_clock):
    starters = iter([(0, b"first starter warning\n"), (1, b"second starter failed\n")])

    def spawn(_key):
        status, data = next(starters)
        return SimpleNamespace(poll=lambda: status, stderr=startup_pipe(data))

    transport = Mock()
    transport.connect.side_effect = ConnectionRefusedError
    monkeypatch.setattr(jobs, "_start_local_scheduler", spawn)
    monkeypatch.setattr(jobs.socket, "socket", lambda *_: transport)

    with pytest.raises(jobs._LocalSchedulerStartupError) as error:
        jobs.LocalJobSlot("same-cap")
    assert str(error.value) == "local scheduler startup exited 1: second starter failed"
    assert scheduler_clock.now == 1.0


def test_local_job_slot_captures_stderr_written_as_starter_exits(monkeypatch):
    reader, writer = os.pipe()
    with os.fdopen(reader, "rb") as stderr, os.fdopen(writer, "wb") as output:
        def poll():
            # The final diagnostic becomes readable just as poll observes exit.
            output.write(b"starter's final diagnostic\n")
            output.close()
            return 1

        transport = Mock()
        transport.connect.side_effect = ConnectionRefusedError
        monkeypatch.setattr(jobs.socket, "socket", lambda *_: transport)
        monkeypatch.setattr(jobs, "_start_local_scheduler", lambda _: SimpleNamespace(
            poll=poll, stderr=stderr,
        ))
        with pytest.raises(jobs._LocalSchedulerStartupError, match="startup exited 1: starter's final diagnostic"):
            jobs.LocalJobSlot("same-cap")


@pytest.mark.parametrize("reply", [TimeoutError("scheduler admission timed out"), b"refused\n"],
                         ids=["timeout", "refusal"])
def test_local_job_slot_unresponsive_owner_retries_without_bypassing_cap(monkeypatch, reply):
    transports = []
    streams = []
    def connection(*args):
        stream = Mock()
        stream.readline.side_effect = [reply]
        transport = Mock()
        transport.makefile.return_value = stream
        transports.append(transport)
        streams.append(stream)
        return transport

    monkeypatch.setattr(jobs.socket, "socket", connection)
    spawn = Mock(side_effect=AssertionError("must not replace a live socket owner"))
    monkeypatch.setattr(jobs.subprocess, "Popen", spawn)
    with pytest.raises((TimeoutError, ValueError), match="timed out|refused admission"):
        jobs.LocalJobSlot("same-cap")
    spawn.assert_not_called()
    assert len(transports) == 2
    for transport, stream in zip(transports, streams):
        transport.connect.assert_called_once_with("\0wl-local-jobs-same-cap")
        transport.close.assert_called_once()
        stream.close.assert_called_once()


def test_local_job_slot_cancellation_prevents_second_handshake(monkeypatch):
    cancelled = Event()
    transport = Mock()
    stream = transport.makefile.return_value

    def refuse(_limit):
        cancelled.set()
        return b""

    stream.readline.side_effect = refuse
    connect = Mock(return_value=transport)
    monkeypatch.setattr(jobs.socket, "socket", connect)
    token = jobs._LOCAL_SLOT_CANCEL.set(cancelled)
    try:
        with pytest.raises(asyncio.CancelledError):
            jobs.LocalJobSlot("same-cap")
    finally:
        jobs._LOCAL_SLOT_CANCEL.reset(token)
    connect.assert_called_once_with(socket.AF_UNIX)
    stream.close.assert_called_once()
    transport.close.assert_called_once()


@pytest.mark.parametrize("cancel_again", [False, True])
async def test_connect_job_slot_joins_cancelled_thread_and_closes_late_slot(monkeypatch, cancel_again):
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    release = Event()
    late_slot = Mock()

    def connect(_key, _tier):
        loop.call_soon_threadsafe(started.set)
        assert release.wait(HANG_GUARD_SECONDS)
        return late_slot

    monkeypatch.setattr(jobs, "LocalJobSlot", connect)
    task = asyncio.create_task(jobs._connect_job_slot("late", "medium"))
    try:
        await asyncio.wait_for(started.wait(), HANG_GUARD_SECONDS)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done(), "cancellation returned before the connector finished"
        if cancel_again:
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done(), "repeated cancellation abandoned the connector"
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, HANG_GUARD_SECONDS)
        late_slot.close.assert_called_once_with()
    finally:
        release.set()
        await asyncio.gather(task, return_exceptions=True)


async def test_local_job_slot_close_wakes_a_pending_poll(monkeypatch):
    connection, peer = socket.socketpair()
    loop = asyncio.get_running_loop()
    reading = asyncio.Event()

    with connection, peer, connection.makefile("rwb", buffering=0) as stream:
        def read_response(limit):
            # Model the kernel's reference to the socket during a blocked read:
            # closing the client fd does not release the in-flight reference.
            with connection.dup() as inflight, inflight.makefile("rb", buffering=0) as reader:
                loop.call_soon_threadsafe(reading.set)
                return reader.readline(limit)

        def connect(slot, _key):
            slot.connection = connection
            slot.stream = Mock(wraps=stream)
            slot.stream.readline.side_effect = read_response

        monkeypatch.setattr(jobs.LocalJobSlot, "_connect", connect)
        with closing(jobs.LocalJobSlot("pending-poll")) as slot:
            poll = asyncio.create_task(asyncio.to_thread(slot.poll))
            try:
                await asyncio.wait_for(reading.wait(), HANG_GUARD_SECONDS)
                slot.close()
                with pytest.raises(json.JSONDecodeError):  # The shutdown delivers EOF.
                    await asyncio.wait_for(asyncio.shield(poll), HANG_GUARD_SECONDS)
            finally:
                peer.shutdown(socket.SHUT_RDWR)
                await asyncio.gather(poll, return_exceptions=True)


@pytest.fixture
def scheduler_child(monkeypatch):
    """Run the real launcher, optionally instrumenting the child interpreter."""
    processes = []
    popen = subprocess.Popen
    monkeypatch.setattr(jobs, "_LOCAL_BROKERS", [])

    def instrument(prelude):
        def launch(argv, **kwargs):
            child = popen([*argv[:3], textwrap.dedent(prelude) + "\n" + argv[3], *argv[4:]], **kwargs)
            processes.append(child)
            return child

        monkeypatch.setattr(jobs, "subprocess", SimpleNamespace(**{**vars(subprocess), "Popen": launch}))

    yield instrument
    for child in processes:
        if child.poll() is None:
            child.kill()
        child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS)
        child.stderr.close()


def test_local_scheduler_startup_alarm_ends_child_stuck_importing_jobs(monkeypatch, scheduler_child):
    monkeypatch.setattr(jobs, "JOB_SERVICE_READY_HANG_GUARD_S", 1.0)
    scheduler_child("""
        import builtins, signal
        original_import = builtins.__import__
        original_alarm = signal.alarm
        alarms = []
        def arm(seconds):
            alarms.append(seconds)
            return original_alarm(seconds)
        def stall(name, *args, **kwargs):
            if name == "mimir_cultivate.worklink.jobs":
                assert alarms == [2], alarms
                while True:
                    signal.pause()
            return original_import(name, *args, **kwargs)
        signal.alarm = arm
        builtins.__import__ = stall
    """)
    child = jobs._start_local_scheduler(os.urandom(16).hex())
    assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == -signal.SIGALRM, child.stderr.read()


def test_local_scheduler_clears_startup_alarm_before_listening(scheduler_child):
    scheduler_child("""
        import asyncio, signal
        original_start = asyncio.start_unix_server
        async def start(*args, **kwargs):
            assert signal.getitimer(signal.ITIMER_REAL) == (0, 0), "serving child still has an alarm"
            return await original_start(*args, **kwargs)
        asyncio.start_unix_server = start
    """)
    with closing(jobs.LocalJobSlot(os.urandom(16).hex())) as slot:
        assert slot.poll()


@pytest.mark.parametrize("overflow", [False, True])
def test_local_job_slot_drains_startup_pipe_and_keeps_redacted_tail(scheduler_child, overflow):
    # Even the in-limit case exceeds the real pipe's capacity. Its secret
    # crosses the truncation boundary, so cropping before redaction leaks it.
    padding = jobs._JOB_SERVICE_STARTUP_STDERR_BYTES if overflow else 8192
    stderr = b"x" * padding + b"\ntoken=" + b"private-secret-" * 70 + b"\nImportError: final cause\n"
    scheduler_child(f"""
        import fcntl, os
        fcntl.fcntl(2, fcntl.F_SETPIPE_SZ, 4096)
        os.write(2, {stderr!r})
        raise SystemExit(1)
    """)
    with pytest.raises(jobs._LocalSchedulerStartupError, match="startup exited 1: ") as error:
        jobs.LocalJobSlot(os.urandom(16).hex())
    diagnostic = str(error.value).partition("startup exited 1: ")[2]
    if overflow:
        assert diagnostic == "<startup stderr exceeded capture limit>"
    else:
        assert len(diagnostic) == 768
        assert diagnostic.endswith("ImportError: final cause")
        assert "private-secret" not in diagnostic


async def test_local_scheduler_bind_failure_is_not_silently_discarded(monkeypatch):
    import errno

    start = AsyncMock(side_effect=OSError(errno.EMFILE, "Too many open files"))
    monkeypatch.setattr(jobs.asyncio, "start_unix_server", start)
    with pytest.raises(OSError, match="Too many open files"):
        await jobs._serve_local_scheduler("unit")
    start.side_effect = OSError(errno.EADDRINUSE, "Address already in use")
    await jobs._serve_local_scheduler("unit")  # A concurrent winner owns the cap.


async def test_local_scheduler_retirement_refuses_pending_handshake(monkeypatch):
    key = os.urandom(16).hex()
    endpoint = jobs.address("wl-local-jobs-" + key)
    scheduler = jobs.LocalScheduler()
    idle = asyncio.Event()
    retire = asyncio.Event()

    async def wait_for(awaitable, timeout):
        if timeout != 5:
            return await asyncio.wait_for(awaitable, timeout)
        # Expire the idle wait on demand while a connection has sent no tier.
        awaitable.close()
        idle.set()
        await retire.wait()
        raise TimeoutError

    monkeypatch.setattr(jobs, "LocalScheduler", lambda: scheduler)
    monkeypatch.setattr(jobs, "asyncio", SimpleNamespace(**{**vars(asyncio), "wait_for": wait_for}))
    serving = asyncio.create_task(jobs._serve_local_scheduler(key))
    try:
        async with asyncio.timeout(SUBPROCESS_HANG_GUARD_SECONDS):
            await idle.wait()
            reader, writer = await asyncio.open_unix_connection(endpoint)
            try:
                await scheduler.activity.wait()
                retire.set()
                await until(lambda: scheduler.retiring)
                writer.write(b"large\n")
                await writer.drain()
                assert await reader.readline() == b""
            finally:
                writer.close()
                await writer.wait_closed()
    finally:
        retire.set()
        await asyncio.wait_for(serving, SUBPROCESS_HANG_GUARD_SECONDS)


def test_local_scheduler_startup_reports_short_redacted_cause(monkeypatch, capsys):
    prefix = "Too many open files token=private-token "
    # The raw userinfo straddles 1024 characters, hiding its terminating @
    # from the redactor if the diagnostic is cut first.
    padding = "x" * (980 - len(f"OSError: {prefix} https://"))
    userinfo = "synthetic-user-" * 6
    diagnostic = f"{prefix}{padding} https://{userinfo}@example.invalid " + "x" * 2000
    monkeypatch.setattr(jobs.sys, "argv", ["scheduler", "unit"])
    monkeypatch.setattr(jobs, "_serve_local_scheduler", AsyncMock(
        side_effect=OSError(diagnostic),
    ))
    with pytest.raises(SystemExit) as raised:
        jobs.local_scheduler_main()
    assert raised.value.code == 1
    error = capsys.readouterr().err
    assert error.startswith("OSError: Too many open files")
    assert "private-token" not in error, "scheduler startup cause leaked sensitive material"
    assert "synthetic-user-" not in error, "scheduler startup cause leaked URL userinfo"
    assert "https://[REDACTED]@example.invalid" in error
    assert len(error) == 1025


def test_local_scheduler_startup_redaction_mutation_killed(monkeypatch, capsys):
    monkeypatch.setattr(jobs, "_serve_local_scheduler", AsyncMock(
        side_effect=OSError("Too many open files token=private-token " + "x" * 2000),
    ))
    monkeypatch.setattr(jobs, "local_scheduler_main", mutant(
        jobs.local_scheduler_main, "redact_text(", "str(",
    ))
    with pytest.raises(AssertionError, match="scheduler startup cause leaked sensitive material"):
        test_local_scheduler_startup_reports_short_redacted_cause(monkeypatch, capsys)


async def check_local_scheduler_tier_guard():
    scheduler = jobs.LocalScheduler()
    for tier in (b"invalid\n", b"small\n", b"medium\n", b"large\n"):
        reader = asyncio.StreamReader()
        reader.feed_data(tier + b"poll\n")
        reader.feed_eof()
        output = bytearray()
        writer = SimpleNamespace(
            write=output.extend, drain=AsyncMock(), close=lambda: None, wait_closed=AsyncMock(),
        )
        # Use an identity-hashable stream carrier like a real StreamWriter.
        class Writer:
            write = staticmethod(writer.write)
            drain = staticmethod(writer.drain)
            close = staticmethod(writer.close)
            wait_closed = staticmethod(writer.wait_closed)
        await scheduler.accept(reader, Writer())
        if tier in {b"medium\n", b"large\n"}:
            assert b'"state": "running"' in output
        else:
            assert not output
        assert not scheduler.entries


async def test_local_scheduler_tier_guard():
    await check_local_scheduler_tier_guard()
    with pytest.raises(ValueError, match="invalid local job tier"):
        jobs.LocalJobSlot("unused", "small")


async def until(predicate):
    async with asyncio.timeout(8):
        while not predicate():
            await asyncio.sleep(0.01)


@pytest.fixture
def lease_env(tmp_path):
    return {
        "MIMIR_HEAVY_LOCK_FILE": str(tmp_path / "heavy"),
        "MIMIR_HEAVY_LOCK_TIMEOUT": "10",
        "MIMIR_HEAVY_HEARTBEAT_SECONDS": "0.02",
    }


async def start_holder(environment, code="import sys; sys.stdin.read()"):
    return await asyncio.create_subprocess_exec(
        sys.executable, "-I", str(helper_path()), sys.executable, "-I", "-c",
        # The holder occupies the whole machine; the helper's default tier is medium.
        code,
        env={"MIMIR_HEAVY_TIER": "large", **environment, "MIMIR_HEAVY_REPORT_FD": "1"},
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
    )


async def holder(environment):
    process = await start_holder(environment)
    assert await asyncio.wait_for(process.stdout.readline(), 8) == b"queued\n"
    assert await asyncio.wait_for(process.stdout.readline(), 8) == b"acquired\n"
    return process


@pytest.fixture(scope="module")
def scheduler_key():
    """Own a ready broker, not its unrelated cold-start/idle-expiry race (#2309)."""
    key = os.urandom(16).hex()
    code = textwrap.dedent("""
        import asyncio, sys
        from mimir_cultivate.worklink.jobs import LocalScheduler
        async def main():
            scheduler = LocalScheduler()
            server = await asyncio.start_unix_server(
                scheduler.accept, "\\0wl-local-jobs-" + sys.argv[1], limit=1024)
            print("ready", flush=True)
            async with server:
                await server.serve_forever()
        asyncio.run(main())
    """)
    process = subprocess.Popen(
        [sys.executable, "-I", "-c", code, key], stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, env={"PATH": "/usr/bin:/bin"}, cwd="/",
    )
    try:
        assert select.select([process.stdout], [], [], 15)[0], "test scheduler startup timed out"
        assert process.stdout.readline() == b"ready\n"
        yield key
    finally:
        process.kill()
        process.communicate(timeout=5)


@pytest.fixture
async def service(tmp_path, monkeypatch, scheduler_key):
    """Only this fixture's own service/processes, never ambient process state."""
    home = tmp_path / "home"
    home.mkdir(mode=0o700)
    references = []
    # Own the scheduler namespace too; ambient builders are not test fixtures.
    monkeypatch.setattr(jobs, "local_job_key", lambda environment=None: scheduler_key)

    async def start(*, policy=None, environment=None, deadline_s=60, session=None, configured_steps=None):
        sid = session or f"ses_test{len(references)}"
        env = {"PATH": os.environ["PATH"], "HOME": str(home), **(environment or {})}
        values = await jobs.start_service(
            tmp_path / "controller.json", sid, policy=policy or [f"{sys.executable} *"],
            checkout=tmp_path, environment=env, deadline_ms=int((time.time() + deadline_s) * 1000),
            configured_steps=configured_steps,
        )
        reference = read_json(jobs.reference_path(tmp_path / "controller.json", sid),
                              uid=os.geteuid(), mode=0o600)
        references.append((sid, reference))
        return sid, reference, values

    yield start
    for sid, reference in references:
        witness = [reference["pid"], reference["ticks"]]
        if _alive(witness):
            try:
                await jobs.session_jobs(tmp_path / "controller.json", sid, close=True)
            finally:
                if _alive(witness):
                    _signal(witness, 15)
                    await until(lambda: not _alive(witness))


@pytest.fixture
def service_clock(tmp_path, monkeypatch):
    """Advance only the job service's loop clock, after the test arms expiry."""
    trigger = tmp_path / "expire-deadline"
    spawn = asyncio.create_subprocess_exec
    entrypoint = "from mimir_cultivate.worklink.jobs import service_main; service_main()"
    controlled_entrypoint = textwrap.dedent(f"""
        import asyncio
        import json
        from pathlib import Path
        import sys
        from mimir_cultivate.worklink.jobs import serve

        async def main():
            loop = asyncio.get_running_loop()
            clock = loop.time
            trigger = Path({str(trigger)!r})
            loop.time = lambda: clock() + (120 if trigger.exists() else 0)
            await serve(json.loads(sys.stdin.buffer.readline(262144)))

        asyncio.run(main())
    """)

    async def start(*argv, **kwargs):
        if argv == (sys.executable, "-I", "-c", entrypoint):
            argv = (*argv[:3], controlled_entrypoint)
        return await spawn(*argv, **kwargs)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", start)
    return trigger


@pytest.fixture
def long_waits_entered(tmp_path, monkeypatch):
    """Record actual long requests reaching the installed lifetime host."""
    observed = tmp_path / "long-waits"
    spawn = asyncio.create_subprocess_exec
    entrypoint = "from mimir_cultivate.worklink.jobs import service_main; service_main()"
    instrumented = textwrap.dedent(f"""
        from mimir_cultivate.worklink.jobs import JobService, service_main

        dispatch = JobService.dispatch
        async def observe(self, request):
            if request.get("op") == "wait" and request.get("timeout", 0) >= 600:
                with open({str(observed)!r}, "a") as log:
                    log.write(request["id"] + "\\n")
            return await dispatch(self, request)
        JobService.dispatch = observe
        service_main()
    """)

    async def start(*argv, **kwargs):
        if argv == (sys.executable, "-I", "-c", entrypoint):
            argv = (*argv[:3], instrumented)
        return await spawn(*argv, **kwargs)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", start)

    async def wait_for_calls(identifier, count):
        await until(lambda: observed.exists() and observed.read_text().splitlines().count(identifier) >= count)

    return wait_for_calls


@pytest.fixture
def live_wait_chain(tmp_path, monkeypatch):
    """Run both production socket handlers on one loop, with an owned queued job."""
    @asynccontextmanager
    async def start():
        import ctypes

        suffix = os.urandom(8).hex()
        reference = {"auth": "own", "socket": f"@wait-listener-{suffix}",
                     "host_socket": f"@wait-host-{suffix}"}
        ready = {hop: asyncio.Event() for hop in ("listener", "host")}
        accepted = {hop: asyncio.Queue() for hop in ready}
        handlers = {hop: [] for hop in ready}
        stop = {}
        reply_deadlines = {}
        closed = set()
        host = None

        async def start_server(hop, accept, address, **kwargs):
            nonlocal host
            if hop == "host":
                host = accept.__self__

            async def observe(reader, writer):
                connection = SimpleNamespace(task=asyncio.current_task(), eof=asyncio.Event(), watching=False)
                read = reader.read
                feed_eof = reader.feed_eof

                def watch_disconnect(*args):
                    connection.watching = True
                    return read(*args)

                def peer_closed():
                    feed_eof()
                    connection.eof.set()

                reader.read = watch_disconnect
                reader.feed_eof = peer_closed
                handlers[hop].append(connection.task)
                accepted[hop].put_nowait(connection)
                await accept(reader, writer)

            server = await asyncio.start_unix_server(observe, address, **kwargs)

            async def wait_closed():
                # Enforce the ordering even on 3.11, where wait_closed can
                # return early despite a live accepted connection.
                assert not server.is_serving(), f"{hop} still accepts connections"
                assert all(task.done() for task in handlers[hop]), f"{hop} still has a live handler"
                if hop == "host":
                    assert all(job.done.is_set() for job in host.jobs.values())
                await server.wait_closed()
                closed.add(hop)

            ready[hop].set()
            return SimpleNamespace(close=server.close, wait_closed=wait_closed)

        def observed_asyncio(hop, reply_hop):
            async def wait_for(awaitable, timeout):
                if getattr(awaitable, "cr_code", None) is asyncio.StreamReader.readline.__code__:
                    if timeout == 5:
                        # Keep idle request reads parked until shutdown cancels them.
                        return await awaitable
                    reply_deadlines[reply_hop] = timeout
                return await asyncio.wait_for(awaitable, timeout)

            def add_signal_handler(sig, callback):
                if sig == signal.SIGTERM:
                    stop[hop] = callback

            return SimpleNamespace(**{
                **vars(asyncio),
                "start_unix_server": lambda *a, **kw: start_server(hop, *a, **kw),
                "wait_for": wait_for,
                "get_running_loop": lambda: SimpleNamespace(add_signal_handler=add_signal_handler),
            })

        monkeypatch.setattr(jobs, "asyncio", observed_asyncio("host", "caller"))
        monkeypatch.setattr(job_listener, "asyncio", observed_asyncio("listener", "listener"))
        finished = tmp_path / "closed.json"
        config = dict(policy=[], checkout=str(tmp_path), logs=str(tmp_path), environment={}, local_key="test",
                      reference={"auth": "own", "socket": reference["host_socket"], "finished": str(finished)},
                      deadline_ms=int((time.time() + 3600) * 1000))
        servers = {"host": asyncio.create_task(jobs.serve(config)),
                   "listener": asyncio.create_task(job_listener.serve(reference))}
        waiting = None
        try:
            # The test owns the two servers but has no subprocesses to reparent.
            with monkeypatch.context() as startup:
                startup.setattr(ctypes, "CDLL", lambda *a, **kw: SimpleNamespace(prctl=lambda *a: 0))
                await asyncio.wait_for(asyncio.gather(*(event.wait() for event in ready.values())), 8)
            job = jobs.Job("queued-job", [], tmp_path, "medium")
            job.task = asyncio.create_task(asyncio.Event().wait())
            job.task.add_done_callback(job.finish)
            host.jobs[job.identifier] = job
            entered = asyncio.Event()
            queue_wait_finished = asyncio.Event()
            wait_in_queue = job.left_queue.wait

            async def observe_queue_wait():
                entered.set()
                try:
                    await wait_in_queue()
                finally:
                    queue_wait_finished.set()

            monkeypatch.setattr(job.left_queue, "wait", observe_queue_wait)
            waiting = asyncio.create_task(jobs.rpc(reference, "wait", id=job.identifier, timeout=600))
            await asyncio.wait_for(entered.wait(), 8)
            assert not waiting.done() and job.state == "queued"
            connections = {hop: queue.get_nowait() for hop, queue in accepted.items()}
            yield SimpleNamespace(waiting=waiting, job=job, host=host,
                                  connections=connections, queue_wait_finished=queue_wait_finished,
                                  reply_deadlines=reply_deadlines, stop=stop, servers=servers,
                                  closed=closed, finished=finished, accepted=accepted, reference=reference)
        finally:
            if waiting is not None:
                waiting.cancel()
                await asyncio.gather(waiting, return_exceptions=True)
            for request_stop in stop.values():
                request_stop()
            await asyncio.wait_for(asyncio.gather(*servers.values()), 8)

    return start


async def start_job(reference, tmp_path, code="print('complete')", **extra):
    return await jobs.rpc(reference, "start", argv=[sys.executable, "-c", code],
                          cwd=str(tmp_path), tier="medium", **extra)


async def done(reference, identifier, *, timeout=8):
    async with asyncio.timeout(timeout):
        while True:
            result = await jobs.rpc(reference, "wait", id=identifier, timeout=0.05)
            if result["state"] == "done":
                return result


async def kill_listener(reference):
    host = {**reference, "socket": reference["host_socket"]}
    witness = (await jobs._rpc(host, "recover"))["listener"][0]
    _signal(witness, 9)
    await until(lambda: not _alive(witness))
    return witness


async def test_worklink_job_reaps_watchdog_timer_before_command_exits(service, tmp_path):
    _, reference, _ = await service()
    (tmp_path / "watchdog.sh").write_text(textwrap.dedent("""\
        trap 'exit 0' USR1
        sleep 60 >/dev/null &
        printf '%s\\n' "$!"
        wait "$!"
    """))
    job = await start_job(reference, tmp_path, textwrap.dedent("""\
        import os, signal, subprocess, time
        from pathlib import Path

        watchdog = subprocess.Popen(["sh", "watchdog.sh"], stdout=subprocess.PIPE,
                                    start_new_session=True)
        timer = int(watchdog.stdout.readline())
        watchdog.send_signal(signal.SIGUSR1)
        assert watchdog.wait(timeout=5) == 0
        # Kill after the watchdog has exited to guarantee adoption by the job
        # host. Like Trellis, wait for the entire group's PID entries to go.
        os.kill(timer, signal.SIGKILL)
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            try:
                os.killpg(watchdog.pid, 0)
            except ProcessLookupError:
                print("watchdog group gone")
                break
            time.sleep(0.02)
        else:
            state, parent, *_ = Path(f"/proc/{timer}/stat").read_text().rsplit(")", 1)[1].split()
            raise AssertionError(f"watchdog timer {timer} still in group {watchdog.pid}: "
                                 f"state={state}, parent={parent}")
    """))
    result = await done(reference, job["id"])
    assert result["exit_code"] == 0, f"job host PID {reference['pid']}: {result['log']}"
    assert result["log"] == "watchdog group gone"


async def test_worklink_job_reaps_child_that_exits_during_retirement(service, tmp_path):
    _, reference, _ = await service()
    job = await start_job(reference, tmp_path, textwrap.dedent("""\
        import os, signal
        from pathlib import Path

        # Block before forking so the retirement signal cannot race child setup.
        signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM})
        if os.fork() != 0:
            os._exit(0)

        # Stay alive through every live reap. Only retirement, after the
        # leader exits, sends SIGTERM. Bound the wait even if cleanup regresses.
        assert signal.sigtimedwait({signal.SIGTERM}, 5) is not None
        stat = Path("/proc/self/stat").read_text().rsplit(")", 1)[1].split()
        print(os.getpid(), stat[19], os.getppid(), flush=True)
        os._exit(0)
    """))
    result = await done(reference, job["id"])
    assert result["exit_code"] == 0, result["log"]
    child_pid, child_ticks, parent_pid = map(int, result["log"].split())
    assert parent_pid == reference["pid"], "job host did not adopt the child"
    assert not (await jobs.rpc(reference, "active"))["active"], "job cleanup was flagged"
    # _alive() treats zombies as dead; check whether this process identity
    # actually disappeared, before service teardown or another job can reap it.
    child = _process(child_pid)
    assert child is None or child[1] != child_ticks, f"child {child_pid} was not reaped: {child}"


async def test_worklink_job_listener_recovers_without_losing_jobs_or_budget(service, tmp_path):
    _, reference, values = await service()
    started = tmp_path / "started"
    release = tmp_path / "release"
    job = await start_job(reference, tmp_path,
        f"from pathlib import Path; import time; Path({str(started)!r}).touch(); "
        f"\nwhile not Path({str(release)!r}).exists(): time.sleep(.01)\nprint('kept job')")
    try:
        await until(started.exists)
    except TimeoutError:
        pytest.fail(f"job did not start: {await jobs.rpc(reference, 'log', id=job['id'])}")
    await kill_listener(reference)
    assert (await jobs.rpc(reference, "wait", id=job["id"], timeout=0))["id"] == job["id"]
    await kill_listener(reference)
    # A real installed CLI exercises environment transport and listener restart.
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-I", "-m", "mimir_cultivate.worklink.jobs",
        "wait", job["id"], "--timeout", "0",
        env={**os.environ, **values}, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await asyncio.wait_for(process.communicate(), 8)
    assert process.returncode == 0, stderr.decode()
    assert json.loads(stdout)["id"] == job["id"]
    host = {**reference, "socket": reference["host_socket"]}
    assert (await jobs._rpc(host, "active"))["jobs"] == 1
    release.touch()
    assert (await done(reference, job["id"]))["log"] == "kept job"
    await kill_listener(reference)
    second = await start_job(reference, tmp_path)
    assert (await done(reference, second["id"]))["exit_code"] == 0
    assert (await jobs._rpc(host, "active"))["jobs"] == 2


async def test_worklink_job_listener_recovery_mutation_killed(service, tmp_path, monkeypatch):
    with monkeypatch.context() as mutation:
        mutation.setattr(jobs, "rpc", mutant(
            jobs.rpc, 'await _rpc({**reference, "socket": recovery}, "recover")', "pass"))
        with pytest.raises(jobs.JobServiceUnavailable, match="restart and one retry failed"):
            await test_worklink_job_listener_recovers_without_losing_jobs_or_budget(service, tmp_path)


async def test_worklink_job_persistently_dead_host_is_typed(service, tmp_path):
    _, reference, values = await service()
    listener = await kill_listener(reference)
    # Replace the listener, then kill its authority host too.
    host = {**reference, "socket": reference["host_socket"]}
    listener = (await jobs._rpc(host, "recover"))["listener"][0]
    witness = [reference["pid"], reference["ticks"]]
    _signal(witness, 9)
    await until(lambda: not _alive(witness))
    try:
        with pytest.raises(jobs.JobServiceUnavailable, match="lifetime host unreachable"):
            await start_job(reference, tmp_path)
        _signal(listener, 9)
        await until(lambda: not _alive(listener))
        with pytest.raises(jobs.JobServiceUnavailable, match="restart and one retry failed"):
            await start_job(reference, tmp_path)
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-I", "-m", "mimir_cultivate.worklink.jobs",
            "start", "--", sys.executable, "-c", "print('must not run')",
            env={**os.environ, **values}, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(process.communicate(), 8)
        assert process.returncode == 1 and not stdout
        assert b"JobServiceUnavailable:" in stderr and b"restart and one retry failed" in stderr
    finally:
        _signal(listener, 9)


async def test_worklink_job_recovery_still_authenticates(service, tmp_path):
    _, reference, _ = await service()
    await kill_listener(reference)
    with pytest.raises(jobs.JobServiceUnavailable, match="restart and one retry failed"):
        await start_job({**reference, "auth": "foreign-session"}, tmp_path)
    # An unauthorized recovery did not even replace the listener.
    with pytest.raises(ConnectionRefusedError):
        await jobs._rpc(reference, "active")
    assert (await start_job(reference, tmp_path))["id"]


async def test_worklink_job_recovery_auth_mutation_killed(tmp_path, monkeypatch):
    service = jobs.JobService(policy=[], checkout=tmp_path, logs=tmp_path,
                              environment={}, token="owner")
    service.recover = AsyncMock()
    request = {"auth": "foreign", "op": "recover"}
    with pytest.raises(ValueError):
        await service.dispatch(request)
    service.recover.assert_not_awaited()
    monkeypatch.setattr(jobs.JobService, "dispatch", mutant(
        jobs.JobService.dispatch,
        'or not hmac.compare_digest(request["auth"], self.token)', "or False"))
    with pytest.raises(pytest.fail.Exception):
        with pytest.raises(ValueError):
            await service.dispatch(request)


async def test_worklink_job_listener_retirement_fence_and_mutation_killed(monkeypatch):
    from mimir_cultivate.worklink.job_listener import Listener
    listener = Listener({}, [], asyncio.Lock())
    listener.close = AsyncMock()
    listener._recover = AsyncMock()
    await listener.retire()
    with pytest.raises(jobs.JobServiceUnavailable, match="host is closing"):
        await listener.recover()
    listener._recover.assert_not_awaited()
    monkeypatch.setattr(Listener, "recover", mutant(
        Listener.recover, "if self.closed:", "if False:"))
    with pytest.raises(pytest.fail.Exception):
        with pytest.raises(jobs.JobServiceUnavailable):
            await listener.recover()


async def test_worklink_job_host_closing_recovery_fence_and_mutation_killed(tmp_path, monkeypatch):
    service = jobs.JobService(policy=[], checkout=tmp_path, logs=tmp_path, environment={}, token="own")
    service.recover = AsyncMock()
    service.stopping = True
    with pytest.raises(jobs.JobServiceUnavailable, match="host is closing"):
        await service.dispatch({"auth": "own", "op": "recover"})
    service.recover.assert_not_awaited()
    monkeypatch.setattr(jobs.JobService, "dispatch", mutant(
        jobs.JobService.dispatch, "if self.stopping:", "if False:"))
    with pytest.raises(pytest.fail.Exception):
        with pytest.raises(jobs.JobServiceUnavailable):
            await service.dispatch({"auth": "own", "op": "recover"})


@pytest.mark.parametrize("before,after", [
    ("if error is not None:", "if False:"),
    ("return self._failed_cancellation(error)", "return True"),
])
async def test_worklink_job_unverified_cancellation_mutations_killed(tmp_path, monkeypatch, before, after):
    from mimir_cultivate.worklink.session_diagnostics import SessionOperationError

    def check():
        assert controller._finish_cancellation(SessionOperationError(
            "jobs.verify_closed", "RuntimeError", "session job cleanup unverified",
        )) is False
        assert controller.record.cancellation_state == "unverified"
        assert "job service idle" in controller.record.cleanup_error

    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        controller = await SessionController.create(
            client, tmp_path / "controller.json",
            request=SessionRequest("leaf", {"providerID": "unit", "id": "unit"}, "build", ("git *",)),
            issue_id=2310, attempt=1, generation="unit", checkout=tmp_path,
            environment={}, timeout_s=60,
        )
        controller._persist(stop_requested=True, cancellation_state="requested", job_service_failure="job service idle")
        check()
        monkeypatch.setattr(SessionController, "_finish_cancellation", mutant(
            SessionController._finish_cancellation, before, after))
        with pytest.raises(AssertionError):
            check()


@pytest.mark.parametrize("replacement", [
    "if False",
    "if w[0] not in [item[0] for item in self.infrastructure]",
])
def test_worklink_job_listener_cleanup_exclusion_is_exact_and_mutation_killed(
    tmp_path, monkeypatch, replacement,
):
    service = jobs.JobService(policy=[], checkout=tmp_path, logs=tmp_path, environment={}, token="own")
    service.infrastructure[:] = [[111, 12]]
    monkeypatch.setattr(jobs, "command_descendants", lambda: [[111, 12], [111, 13], [222, 12]])
    def check():
        assert service.command_descendants() == [[111, 13], [222, 12]]
    check()
    changed = mutant(jobs.JobService.command_descendants, "if w not in self.infrastructure", replacement)
    # This method shares its name with the module helper it calls. exec's
    # top-level binding must not turn that helper into accidental recursion.
    changed.__globals__["command_descendants"] = jobs.command_descendants
    monkeypatch.setattr(jobs.JobService, "command_descendants", changed)
    with pytest.raises(AssertionError):
        check()


async def test_worklink_job_uncertain_admission_is_never_replayed(monkeypatch):
    call = AsyncMock(side_effect=ConnectionResetError)
    monkeypatch.setattr(jobs, "_rpc", call)
    with pytest.raises(jobs.JobServiceUnavailable, match="admission uncertain, not replayed"):
        await jobs.rpc({"host_socket": "host"}, "start")
    assert call.await_count == 1


async def test_worklink_job_recovery_retries_once_and_names_safe_cause(monkeypatch):
    call = AsyncMock(side_effect=[ConnectionRefusedError(), {"recovered": True}, ConnectionRefusedError()])
    monkeypatch.setattr(jobs, "_rpc", call)
    with pytest.raises(jobs.JobServiceUnavailable, match="restart and one retry failed"):
        await jobs.rpc({"socket": "listener", "host_socket": "host"}, "start")
    assert [item.args[1] for item in call.await_args_list] == ["start", "recover", "start"]
    call.side_effect = [ConnectionRefusedError(), OSError(24, "private-auth-material")]
    with pytest.raises(jobs.JobServiceUnavailable, match="EMFILE") as error:
        await jobs.rpc({"socket": "listener", "host_socket": "host"}, "start")
    assert "private-auth-material" not in str(error.value)


@pytest.mark.parametrize("op", ["wait", "start"])
async def test_worklink_job_connection_reset_before_listener_reads_request(monkeypatch, op):
    suffix = os.urandom(8).hex()
    reference = {"auth": "own", "socket": f"@reset-listener-{suffix}", "host_socket": f"@reset-host-{suffix}"}
    loop = asyncio.get_running_loop()
    open_connection = asyncio.open_unix_connection
    readers = []

    async def connect(*args, **kwargs):
        reader, writer = await open_connection(*args, **kwargs)
        readers.append(reader)
        return reader, writer

    attempt = AsyncMock(side_effect=connect)
    monkeypatch.setattr(asyncio, "open_unix_connection", attempt)

    with socket.socket(socket.AF_UNIX) as listener:
        listener.bind(jobs.address(reference["socket"]))
        listener.listen()
        listener.setblocking(False)

        async def close_without_reading():
            peer, _ = await loop.sock_accept(listener)
            with peer:
                # Closing a Linux Unix socket with an unread request causes a
                # reset. Wait for readable data so this cannot be a clean EOF.
                readable = asyncio.Event()
                loop.add_reader(peer.fileno(), readable.set)
                try:
                    await readable.wait()
                finally:
                    loop.remove_reader(peer.fileno())

        peer = asyncio.create_task(close_without_reading())
        try:
            async with asyncio.timeout(5):
                if op == "wait":
                    with pytest.raises(jobs.JobWaitConnectionLost, match="retry worklink-job wait"):
                        await jobs.rpc(reference, op, id="owned", timeout=60)
                else:
                    with pytest.raises(jobs.JobServiceUnavailable, match=(
                        r"(ConnectionResetError|BrokenPipeError).*admission uncertain, not replayed"
                    )) as error:
                        await jobs.rpc(reference, op, argv=["git", "status"])
                    assert not isinstance(error.value, jobs.JobWaitConnectionLost)
                await peer
            assert attempt.await_count == 1
            reader, = readers
            assert isinstance(reader.exception(), (ConnectionResetError, BrokenPipeError))
        finally:
            peer.cancel()
            await asyncio.gather(peer, return_exceptions=True)


async def test_worklink_job_wait_connection_lost_after_listener_recovery():
    suffix = os.urandom(8).hex()
    reference = {"auth": "own", "socket": f"@retry-listener-{suffix}", "host_socket": f"@retry-host-{suffix}"}
    requests = []

    async def disconnect(reader, writer):
        try:
            requests.append(json.loads(await reader.readline()))
        finally:
            writer.close()
            await writer.wait_closed()

    async with AsyncExitStack() as servers:
        async def recover(reader, writer):
            try:
                requests.append(json.loads(await reader.readline()))
                # The first connect is refused; only recovery starts the listener.
                await servers.enter_async_context(await asyncio.start_unix_server(
                    disconnect, jobs.address(reference["socket"])))
                writer.write(b'{"recovered": true}\n')
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        await servers.enter_async_context(await asyncio.start_unix_server(
            recover, jobs.address(reference["host_socket"])))
        with pytest.raises(jobs.JobWaitConnectionLost, match="retry worklink-job wait"):
            await asyncio.wait_for(jobs.rpc(reference, "wait", id="owned", timeout=60), 5)
    assert requests == [
        {"auth": "own", "op": "recover"},
        {"auth": "own", "op": "wait", "id": "owned", "timeout": 60},
    ]


async def test_worklink_job_downstream_connection_failure_names_service(service, tmp_path):
    _, reference, _ = await service(environment={
        "WORKLINK_LEASE_SOCKET": "\0missing-relay-" + os.urandom(8).hex(), "WORKLINK_LEASE_AUTH": "private"})
    result = await done(reference, (await start_job(reference, tmp_path))["id"])
    assert result["exit_code"] == 1
    assert "JobExecutionError: controller lease relay: ConnectionRefusedError" in result["log"]
    assert "queue_notice" not in result
    assert "command not retried" in result["log"]
    assert str(tmp_path) not in result["log"] and "private" not in result["log"]
    with pytest.raises(jobs.JobServiceUnavailable, match="controller lease relay"):
        await jobs.session_jobs(tmp_path / "controller.json", "ses_test0", require_live=True)


@pytest.fixture
async def scheduler_startup(tmp_path, monkeypatch):
    """Run the RPC host and payload, controlling only the scheduler's startup."""
    key = os.urandom(16).hex()
    service = jobs.JobService(policy=[f"{sys.executable} *"], checkout=tmp_path, logs=tmp_path,
                              environment={}, token="own", local_key=key)
    reference = {"socket": "@wl-job-" + key, "auth": "own",
                 "pid": os.getpid(), "ticks": _process(os.getpid())[1]}
    monkeypatch.setattr(jobs, "_job_reference", lambda *_: reference)
    # The test payload does not fork; never inspect or reap other pytest fixtures.
    monkeypatch.setattr(service, "command_descendants", lambda: [])
    monkeypatch.setattr(service, "reap_adopted_children", AsyncMock())

    loop = asyncio.get_running_loop()
    attempts = []
    waiting = asyncio.Queue()
    clock = SimpleNamespace(now=0.0, advanced=asyncio.Event())

    def monotonic():
        now = clock.now
        if now:
            loop.call_soon_threadsafe(clock.advanced.set)
        return now

    def spawn(endpoint_key):
        assert endpoint_key == key
        broker = SimpleNamespace(status=None, stderr=startup_pipe(b"OSError: bind failed token=private-token"))

        def poll():
            if not broker.polled:
                broker.polled = True
                loop.call_soon_threadsafe(waiting.put_nowait, broker)
            return broker.status

        broker.polled = False
        broker.poll = poll
        attempts.append(broker)
        return broker

    monkeypatch.setattr(jobs, "time", SimpleNamespace(monotonic=monotonic))
    monkeypatch.setattr(jobs, "_start_local_scheduler", spawn)
    server = await asyncio.start_unix_server(service.accept, jobs.address(reference["socket"]), limit=65536)
    async with server:
        try:
            yield SimpleNamespace(key=key, reference=reference, clock=clock, waiting=waiting, attempts=attempts)
        finally:
            await service.close_jobs()


async def test_worklink_job_waits_past_old_scheduler_limit(scheduler_startup, tmp_path):
    startup = scheduler_startup
    reference = startup.reference
    job = await start_job(reference, tmp_path)
    async with asyncio.timeout(SUBPROCESS_HANG_GUARD_SECONDS):
        broker = await startup.waiting.get()
        startup.clock.now = 7.0  # Beyond both of the old three-second waits.
        await startup.clock.advanced.wait()

        other = await start_job(reference, tmp_path, code="print('must not run')")
        assert await jobs.rpc(reference, "active") == {"active": True, "jobs": 2}
        assert (await jobs.rpc(reference, "log", id=other["id"]))["state"] == "queued"
        assert (await jobs.rpc(reference, "wait", id=other["id"], timeout=0))["state"] == "queued"
        assert (await jobs.rpc(reference, "cancel", id=other["id"]))["exit_code"] == 130
        assert (await jobs.rpc(reference, "log", id=job["id"]))["state"] == "queued"

        scheduler = jobs.LocalScheduler()
        async with await asyncio.start_unix_server(scheduler.accept, jobs.address("wl-local-jobs-" + startup.key)):
            result = await done(reference, job["id"], timeout=SUBPROCESS_HANG_GUARD_SECONDS)
    assert result["exit_code"] == 0 and result["log"] == "complete", result
    assert startup.attempts == [broker] and broker.stderr.closed


async def test_worklink_job_cancels_while_scheduler_is_starting(scheduler_startup, tmp_path):
    startup = scheduler_startup
    job = await start_job(startup.reference, tmp_path)
    async with asyncio.timeout(SUBPROCESS_HANG_GUARD_SECONDS):
        broker = await startup.waiting.get()
        result = await jobs.rpc(startup.reference, "cancel", id=job["id"])
    assert result["state"] == "done" and result["exit_code"] == 130 and result["log"] == ""
    assert startup.attempts == [broker] and broker.stderr.closed
    assert await jobs.rpc(startup.reference, "active") == {"active": False, "jobs": 1}


async def test_worklink_job_scheduler_launch_error_keeps_os_message_private(scheduler_startup, tmp_path, monkeypatch):
    reference = scheduler_startup.reference
    monkeypatch.setattr(jobs, "_start_local_scheduler", Mock(side_effect=PermissionError("private-path")))
    result = await done(
        reference, (await start_job(reference, tmp_path))["id"], timeout=SUBPROCESS_HANG_GUARD_SECONDS,
    )
    assert result["exit_code"] == 1 and "PermissionError" in result["log"]
    assert "private-path" not in result["log"]
    assert "private-path" not in (await jobs.rpc(reference, "active"))["service_error"]


@pytest.mark.parametrize("failure", ["timeout", "exit"])
async def test_worklink_job_next_admission_recovers_scheduler(scheduler_startup, tmp_path, failure):
    startup = scheduler_startup
    reference = startup.reference
    first = await start_job(reference, tmp_path, code="print('must not run')")
    async with asyncio.timeout(SUBPROCESS_HANG_GUARD_SECONDS):
        broker = await startup.waiting.get()
        if failure == "timeout":
            startup.clock.now = jobs.JOB_SERVICE_READY_HANG_GUARD_S
            diagnostic = "local scheduler socket not ready"
        else:
            broker.status = 1  # Keep the clock frozen: a real exit must report immediately.
            diagnostic = "local scheduler startup exited 1: OSError: bind failed"
        failed = await done(reference, first["id"], timeout=SUBPROCESS_HANG_GUARD_SECONDS)
        assert failed["exit_code"] == 1 and diagnostic in failed["log"]
        assert "this job can be started again" in failed["log"]
        assert "private-token" not in failed["log"]
        assert "must not run" not in failed["log"]
        assert startup.attempts == [broker] and broker.stderr.closed

        status = await jobs.rpc(reference, "active")
        assert status["active"] is False and diagnostic in status["service_error"]
        assert "private-token" not in status["service_error"]
        # The controller must not start its down-service watchdog for this error.
        assert await jobs.session_jobs(tmp_path / "controller.json", "unit", require_live=True) is False

        second = await start_job(reference, tmp_path)
        second_broker = await startup.waiting.get()
        scheduler = jobs.LocalScheduler()
        async with await asyncio.start_unix_server(scheduler.accept, jobs.address("wl-local-jobs-" + startup.key)):
            result = await done(reference, second["id"], timeout=SUBPROCESS_HANG_GUARD_SECONDS)
    assert result["exit_code"] == 0 and result["log"] == "complete", result
    assert startup.attempts == [broker, second_broker] and second_broker.stderr.closed
    assert await jobs.rpc(reference, "active") == {"active": False, "jobs": 2}


async def test_worklink_job_refuses_disallowed_payload(service, tmp_path):
    _, reference, _ = await service(policy=["git *", "worklink-job *"])
    with pytest.raises(ValueError, match="refused"):
        await start_job(reference, tmp_path)
    with pytest.raises(ValueError, match="refused"):
        await jobs.rpc(reference, "start", argv=["worklink-job", "start", "--", "arbitrary"],
                       cwd=str(tmp_path), tier="medium")
    assert list((tmp_path / "home/ses_test0.jobs").glob("*.log")) == []
    assert (await jobs.rpc(reference, "active")) == {"active": False, "jobs": 0}


@pytest.mark.parametrize("fields", [{"duration": 86400}, {"state": "acquired"}])
async def test_worklink_job_start_refuses_service_owned_fields(service, tmp_path, fields):
    _, reference, _ = await service()
    with pytest.raises(ValueError, match="refused"):
        await start_job(reference, tmp_path, **fields)
    assert (await jobs.rpc(reference, "active")) == {"active": False, "jobs": 0}


async def test_worklink_job_original_policy_not_client_environment(service, tmp_path):
    _, reference, values = await service(policy=["git status"])
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-I", "-m", "mimir_cultivate.worklink.jobs", "start", "--",
        sys.executable, "-c", "print('not allowed')", cwd=tmp_path,
        env={**os.environ, **values, "WORKLINK_JOB_ALLOWLIST": "*"},
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await process.communicate()
    assert process.returncode == 1
    assert b"refused" in stderr and not stdout
    assert not (await jobs.rpc(reference, "active"))["active"]


@pytest.mark.parametrize("value", [None, "large"])
def test_pr_remediation_configured_job_refuses_runtime_environment(value):
    with pytest.raises(ValueError, match="ordinary job environment for MIMIR_HEAVY_TIER"):
        jobs.validate_configured_job_environment({"MIMIR_HEAVY_TIER": value}, {})


def test_pr_remediation_configured_job_refuses_controller_home():
    from mimir_cultivate.worklink.compute import ComputeLaunchError

    with pytest.raises(ComputeLaunchError, match="refers to controller home"):
        jobs.validate_configured_job_environment({"RUSTUP_HOME": "/home/mimir/.rustup"}, {})


async def test_pr_remediation_configured_job_cli_runs_bound_step(service, tmp_path):
    argv = [sys.executable, "-c", "import os; print(os.environ['MIMIR_PLUGINS'])"]
    _, reference, values = await service(configured_steps={
        "1": {"argv": argv, "tier": "medium", "environment": {"MIMIR_PLUGINS": "cultivate"}},
        "2": {"argv": ["/bin/false"], "tier": "medium", "environment": {}},
        "3": {"argv": argv, "tier": "medium", "environment": {"PATH": "/conflicting-path"}},
    })
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-I", "-m", "mimir_cultivate.worklink.jobs", "start-step", "1",
        cwd=tmp_path, env={**os.environ, **values}, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await process.communicate()
    assert process.returncode == 0, stderr.decode()
    result = await done(reference, json.loads(stdout)["id"])
    assert result["exit_code"] == 0 and result["log"] == "cultivate"
    job = await jobs.rpc(reference, "start-step", step="1", environment={"MIMIR_PLUGINS": "core"})
    result = await done(reference, job["id"])
    assert result["exit_code"] == 0 and result["log"] == "cultivate"
    # The client cannot supply replacement argv or environment for a step.
    with pytest.raises(ValueError, match="refused"):
        await jobs.rpc(reference, "start-step", step="2", argv=argv, environment={"MIMIR_PLUGINS": "core"})
    # Check against the worker's actual ordinary environment before starting.
    with pytest.raises(ValueError, match="refused"):
        await jobs.rpc(reference, "start-step", step="3")


async def test_pr_remediation_focused_step_cli_only_adds_validated_selectors(service, tmp_path):
    argv = [sys.executable, "-c", "import os, sys; print(os.environ['MIMIR_PLUGINS'], *sys.argv[1:])"]
    restricted = [sys.executable, "-c", "print('restricted')"]
    routing = {"name": "python", "selector_prefixes": ["tests/"], "selector_suffixes": [".test.py"]}
    step = {"argv": argv, "tier": "medium", "environment": {"MIMIR_PLUGINS": "cultivate"},
            "selector_routing": routing}
    (tmp_path / "tests").mkdir()
    (tmp_path / "tests/test_app.py").touch()
    (tmp_path / "-option.test.py").touch()
    (tmp_path / "tests/link.py").symlink_to("test_app.py")
    selector = "tests/test_app.py::test_example"
    bytes_remaining = 32768 - sum(len(arg.encode()) for arg in argv)
    _, reference, values = await service(
        policy=[shlex.join(argv) + " *", shlex.join([*restricted, "tests/test_app.py"])],
        configured_steps={
            "1": step,
            "2": {**step, "argv": [*argv, *([""] * (1024 - len(argv)))]},
            "3": {**step, "argv": restricted},
            "4": {**step, "environment": {"MIMIR_HEAVY_TIER": None}},
            "5": {**step, "argv": [*argv, "x" * bytes_remaining]},
        },
    )
    for step_id, selectors in (
        ("1", {selector: True}), ("1", ["./-option.test.py"]), ("1", ["tests/link.py"]),
        ("2", [selector]), ("3", [selector]), ("4", [selector]), ("5", [selector]),
    ):
        with pytest.raises(ValueError, match="refused"):
            await jobs.rpc(reference, "start-step", step=step_id, selectors=selectors)
    assert await jobs.rpc(reference, "active") == {"active": False, "jobs": 0}

    process = await asyncio.create_subprocess_exec(
        sys.executable, "-I", "-m", "mimir_cultivate.worklink.jobs", "start-step", "1", "--", selector,
        cwd=tmp_path, env={**os.environ, **values}, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await process.communicate()
    assert process.returncode == 0, stderr.decode()
    result = await done(reference, json.loads(stdout)["id"])
    assert result["exit_code"] == 0 and result["log"] == f"cultivate {selector}"


def test_pr_remediation_frontend_step_forwards_focused_files_to_npm(tmp_path):
    from mimir_cultivate.repository import ProjectTestRefusal
    from mimir_cultivate.worklink.compute import _pr_focused_test_argv

    path = "frontend/test_app.tsx"
    (tmp_path / "frontend").mkdir()
    (tmp_path / path).touch()
    step = {
        "argv": _pr_focused_test_argv(["npm", "run", "test:ci"]),
        "tier": "medium",
        "environment": {},
        "selector_routing": {"name": "frontend", "selector_prefixes": ("frontend/",), "selector_suffixes": ()},
    }
    assert jobs._configured_step_argv(step, [path], tmp_path) == ["npm", "run", "test:ci", "--", path]
    with pytest.raises(ProjectTestRefusal, match="without node ids"):
        jobs._configured_step_argv(step, [f"{path}::test_app"], tmp_path)


def test_small_lease_credential_only_routes_to_configured_small_selector_steps():
    base = {"argv": ["pytest"], "environment": {}, "tier": "medium"}
    routed = {**base, "selector_routing": {"name": "python", "selector_prefixes": ("tests/",),
                                          "selector_suffixes": ()}}
    steps = {
        "setup": base,
        "unrouted-small": {**base, "tier": "small"},
        "routed-medium": routed,
        "routed-small": {**routed, "tier": "small"},
    }
    request = SessionRequest("leaf", {"providerID": "fixture", "id": "fixture"}, "", configured_job_steps=steps)
    spec = WorkSpec(1, 1, "", "main", "test", "", None, "", "opencode", 30, session_request=request)
    updated = lease_wait.with_small_lease_auth(spec, "small-credential")
    assert updated.session_request.configured_job_steps == {
        **steps, "routed-small": {**steps["routed-small"], "small_lease_auth": "small-credential"},
    }
    assert all("small_lease_auth" not in step for step in steps.values())
    assert updated.env == spec.env


@pytest.mark.parametrize("missing", ["relay", "credential"])
async def test_configured_small_step_requires_controller_lease_authority(service, tmp_path, missing):
    selector = "test_repair.py"
    (tmp_path / selector).touch()
    step = {
        "argv": [sys.executable, "-c", "print('payload ran without authority')"],
        "tier": "small", "environment": {},
        "selector_routing": {"name": "python", "selector_prefixes": (), "selector_suffixes": (".py",)},
    }
    environment = {}
    if missing == "relay":
        step["small_lease_auth"] = "a" * 64
    else:
        # The ordinary credential cannot substitute, and admission must reject
        # it before attempting to connect to the relay (which would raise OSError).
        environment = {lease_wait.SOCKET_ENV: str(tmp_path / "not-listening"), lease_wait.AUTH_ENV: "b" * 64}
    _, reference, _ = await service(environment=environment, configured_steps={"1": step})
    job = await jobs.rpc(reference, "start-step", step="1", selectors=[selector])
    result = await done(reference, job["id"])
    assert result["exit_code"] == 1, result
    assert result["log"].startswith("worklink-job: JobExecutionError: controller lease relay: ValueError;"), result
    assert "cap_notice" not in result
    assert "small_cap_steps" not in await jobs.rpc(reference, "active")


@asynccontextmanager
async def occupying_lease(environment, tier):
    process = await holder({**environment, "MIMIR_HEAVY_TIER": tier})
    try:
        yield process
    finally:
        process.stdin.close()
        await process.wait()


@pytest.fixture
def repair_jobs(service, tmp_path, monkeypatch):
    selector = "test_repair.py"
    (tmp_path / selector).touch()

    @asynccontextmanager
    async def start(environment, *, code="print('focused step')", test_tier="medium",
                    pytest_args=None, python_flags=(), test_env=None):
        small_settings = ("MIMIR_HEAVY_SMALL_SLOTS", "MIMIR_HEAVY_SMALL_MIN_FREE_GIB", "MIMIR_HEAVY_SMALL_MAX_S")
        for name in small_settings:
            if name in environment:
                monkeypatch.setenv(name, environment[name])
            else:
                monkeypatch.delenv(name, raising=False)
        lease = {name: value for name, value in environment.items() if name not in small_settings}
        monkeypatch.setattr("mimir_cultivate.worklink.compute._heavy_lock_environment", lambda: dict(lease))
        policy = (f"{sys.executable} *",)
        setup = _ResolvedTestLeg(
            "setup", (sys.executable, "-c", "import os; print(os.environ['REPAIR_SETUP'])"),
            env=(("REPAIR_SETUP", "setup"),), is_setup=True, tier="large",
        )
        argv = ((sys.executable, "-c", code) if pytest_args is None
                else (sys.executable, *python_flags, "-m", "pytest", *pytest_args))
        test = _ResolvedTestLeg("test", argv, tier=test_tier)
        full = _ResolvedTestLeg("full", (sys.executable, "-c", "print('full step')"))
        suites = (
            PRRemediationSuite(
                "python", (setup, test), tuple(_pr_test_directives(shlex.join(leg.command), leg) for leg in (setup, test)),
                selector_routing={"name": "python", "selector_prefixes": (), "selector_suffixes": (".py",)},
            ),
            PRRemediationSuite("full", (full,), (_pr_test_directives(shlex.join(full.command), full),)),
        )
        commands, configured = _pr_worker_test_commands(
            suites, allowlist=policy, root=tmp_path, ordinary={"PATH": os.environ["PATH"], **lease},
        )
        request = SessionRequest("leaf", {"providerID": "fixture", "id": "fixture"}, "",
                                 shell_allowlist=policy, configured_job_steps=configured)
        spec = WorkSpec(1, 1, "", "main", "test", "", None, "", "opencode", 30,
                        env=test_env or {}, session_request=request, builder_lease_credit=True)

        class Repair(BuilderLeaseCompute):
            async def _launch(self, spec):
                self.worker_env = {**spec.env}
                if "MIMIR_HEAVY_LOCK_FILE" in lease:
                    self.worker_env["MIMIR_HEAVY_LOCK_FILE"] = lease["MIMIR_HEAVY_LOCK_FILE"]
                self.sid, self.reference, _ = await service(
                    environment=self.worker_env, configured_steps=spec.session_request.configured_job_steps,
                )
                return LaunchHandle("repair", "session")

            async def _cleanup(self, handle):
                await jobs.session_jobs(tmp_path / "controller.json", self.sid, close=True)

            async def focused(self, selectors=(selector,)):
                self.job = await jobs.rpc(self.reference, "start-step", step=commands["python"][1]["step"],
                                          selectors=list(selectors))
                return self.job

            async def _wait(self, handle, timeout_s):
                result = await done(self.reference, self.job["id"])
                return ComputeResult(result["exit_code"], result["log"], "")

        repair = Repair()
        handle = await repair.launch(spec)
        repair.handle = handle
        try:
            yield repair, commands
        finally:
            await repair.cleanup(handle)

    return start


@pytest.mark.parametrize("shared_lease", [True, False])
@pytest.mark.parametrize("python_flags,execution_options", [
    ((), ("-n", "2", "-x")),
    (("-I",), ("-xn2",)),
    (("-u",), ("-xn", "2")),
    (("-B",), ("-n", "2", "-xf")),
])
async def test_configured_focused_pytest_strips_xdist_and_keeps_other_options(
    repair_jobs, lease_env, tmp_path, shared_lease, python_flags, execution_options,
):
    (tmp_path / "pytest.ini").write_text("[pytest]\naddopts = -n 2\n")
    (tmp_path / "test_other.py").write_text("def test_wrong_serial_selection(): assert False\n")
    test_env = {"PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
                "PYTEST_ADDOPTS": "-n 6 --no-loadscope-reorder -k 'serial or unused'"}
    pytest_args = ("-p", "xdist.plugin", *execution_options, "--no-loadscope-reorder",
                    "--maxprocesses=2", "-d", "--tx", "popen", "--ramp", "10s",
                    "-q", "--tb", "short", "test_other.py")
    async with repair_jobs(lease_env if shared_lease else {}, pytest_args=pytest_args,
                           python_flags=python_flags, test_env=test_env) as (repair, _):
        (tmp_path / "test_repair.py").write_text(textwrap.dedent("""\
            def test_serial(pytestconfig, worker_id):
                assert worker_id == "master"
                assert pytestconfig.getoption("loadscopereorder") is True
                assert pytestconfig.getoption("tbstyle") == "short"
                assert pytestconfig.getoption("keyword") == "serial or unused"
                assert pytestconfig.getoption("maxfail") == 1
        """))
        job = await repair.focused()
        result = await done(repair.reference, job["id"], timeout=SUBPROCESS_HANG_GUARD_SECONDS)
        assert result["tier"] == ("small" if shared_lease else "medium")
        assert result["exit_code"] == 0 and "1 passed" in result["log"], result


async def test_unleased_configured_pytest_preserves_xdist_plugin_from_addopts(repair_jobs, tmp_path):
    test_env = {"PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1", "PYTEST_ADDOPTS": "-p xdist.plugin -n 2"}
    async with repair_jobs({}, pytest_args=("-q",), test_env=test_env) as (repair, _):
        (tmp_path / "test_repair.py").write_text(textwrap.dedent("""\
            def test_serial(worker_id):
                assert worker_id == "master"
        """))
        job = await repair.focused()
        result = await done(repair.reference, job["id"], timeout=SUBPROCESS_HANG_GUARD_SECONDS)
        assert result["tier"] == "medium"
        assert result["exit_code"] == 0 and "1 passed" in result["log"], result


@pytest.mark.parametrize("shared_lease", [True, False])
async def test_configured_focused_pytest_wrapper_can_use_xdist(repair_jobs, lease_env, tmp_path, shared_lease):
    wrapper = textwrap.dedent("""\
        import subprocess, sys
        raise SystemExit(subprocess.call([sys.executable, "-I", "-m", "pytest", "-n", "2", "-q", *sys.argv[1:]]))
    """)
    test_env = {"PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1", "PYTEST_ADDOPTS": "-p xdist.plugin"}
    async with repair_jobs(lease_env if shared_lease else {}, code=wrapper, test_env=test_env) as (repair, _):
        (tmp_path / "test_repair.py").write_text(textwrap.dedent("""\
            def test_wrapper(worker_id):
                assert worker_id in {"gw0", "gw1"}
        """))
        job = await repair.focused()
        result = await done(repair.reference, job["id"], timeout=SUBPROCESS_HANG_GUARD_SECONDS)
        assert result["tier"] == ("small" if shared_lease else "medium")
        assert result["exit_code"] == 0 and "1 passed" in result["log"], result


async def test_repair_focused_step_bypasses_full_main_and_local_pools(
    repair_jobs, lease_env, tmp_path, scheduler_key,
):
    code = textwrap.dedent("""\
        import json, os

        keys = ("MIMIR_HEAVY_TIER", "CARGO_BUILD_JOBS", "NEXTEST_TEST_THREADS", "UV_CONCURRENT_BUILDS")
        print(*(os.environ[key] for key in keys), os.getpriority(os.PRIO_PROCESS, 0))
        print(json.dumps(list(os.environ.values())))
    """)
    # A focused step must reach the shared scheduler even when the local
    # scheduler's main slots are occupied.
    with closing(jobs.LocalJobSlot(scheduler_key, "large")) as slot:
        assert slot.poll()
        async with occupying_lease(lease_env, "medium"), occupying_lease(lease_env, "medium"):
            async with repair_jobs(lease_env, code=code) as (repair, commands):
                job = await repair.focused()
                result = await done(repair.reference, job["id"])
                nice = min(19, os.getpriority(os.PRIO_PROCESS, 0) + 10)
                assert result["exit_code"] == 0, result
                profile, payload_values = result["log"].splitlines()
                assert profile == f"small 4 4 4 {nice}"
                relay, _ = repair._lease_relays["session"]
                assert relay.small_token not in json.dumps(repair.worker_env)
                assert relay.small_token not in payload_values
                assert result["tier"] == job["tier"] == commands["python"][1]["tier"] == "small"
                assert commands["python"][0]["tier"] == "large" and commands["python"][0]["setup"]

                step = commands["full"][0]
                full = await jobs.rpc(repair.reference, "start", argv=step["argv"], tier=step["tier"], cwd=str(tmp_path))
                assert full["tier"] == "medium"
                queue = tmp_path / "heavy.queue"
                await until(lambda: any(queue.iterdir()))
                result = await jobs.rpc(repair.reference, "wait", id=full["id"], timeout=0.05)
                assert result["state"] == "queued" and result["exit_code"] is None
                assert (await jobs.rpc(repair.reference, "cancel", id=full["id"]))["exit_code"] == 130


@pytest.mark.parametrize("occupied_tier", ["small", "large"])
async def test_repair_focused_step_waits_in_small_queue(repair_jobs, lease_env, tmp_path, occupied_tier):
    # A large job still has exclusive access. A repair waits in its own queue
    # even then, rather than promoting and losing its runtime cap.
    async with AsyncExitStack() as occupants:
        if occupied_tier == "small":
            await occupants.enter_async_context(occupying_lease(lease_env, "small"))
        release = await occupants.enter_async_context(occupying_lease(lease_env, occupied_tier))
        async with repair_jobs(lease_env) as (repair, _):
            job = await repair.focused()
            await until(lambda: any(tmp_path.glob("heavy.small.queue/*/owner")))
            result = await jobs.rpc(repair.reference, "wait", id=job["id"], timeout=0.05)
            assert result["state"] == "queued" and result["log"] == ""
            if occupied_tier == "large":
                assert not list(tmp_path.glob("heavy.small.lease*"))
            release.stdin.close()
            await release.wait()
            result = await done(repair.reference, job["id"])
            assert result["tier"] == "small" and result["exit_code"] == 0 and result["log"] == "focused step"


async def test_repair_eligible_head_runs_before_later_large_jobs(repair_jobs, lease_env, tmp_path):
    active = await holder(lease_env)
    later = []
    try:
        async with repair_jobs(lease_env) as (repair, _):
            job = await repair.focused()
            # The repair retains its small FIFO ticket and also registers its
            # order against large jobs, while the original large is still running.
            await until(lambda: any(tmp_path.glob("heavy.queue/*/owner")))
            assert any(tmp_path.glob("heavy.small.queue/*/owner"))
            for _ in range(3):
                process = await start_holder(lease_env)
                later.append(process)
                assert await asyncio.wait_for(process.stdout.readline(), 8) == b"queued\n"
            assert (await jobs.rpc(repair.reference, "log", id=job["id"]))["state"] == "queued"
            active.stdin.close()
            assert await active.wait() == 0
            # The later large payloads all hold until explicitly released; any
            # one of them jumping the queued repair prevents it from completing.
            result = await done(repair.reference, job["id"])
            assert result["tier"] == "small" and result["exit_code"] == 0
            for process in later:
                assert await asyncio.wait_for(process.stdout.readline(), 8) == b"acquired\n"
                process.stdin.close()
                assert await process.wait() == 0
    finally:
        for process in (active, *later):
            if process.returncode is None:
                process.terminate()
                await process.wait()


async def test_third_focused_step_in_container_queues_in_both_shared_queues_and_gets_credit(
    repair_jobs, lease_env, tmp_path, builder_clock,
):
    async with AsyncExitStack() as stack:
        repairs = []
        for index in range(3):
            release = tmp_path / f"release-{index}"
            running = tmp_path / f"running-{index}"
            code = textwrap.dedent(f"""\
                import time
                from pathlib import Path

                Path({str(running)!r}).touch()
                while not Path({str(release)!r}).exists():
                    time.sleep(0.02)
            """)
            repair, _ = await stack.enter_async_context(repair_jobs(lease_env, code=code))
            job = await repair.focused()
            repairs.append((repair, job["id"], running, release))
            if index < 2:
                await until(running.exists)
                assert (await jobs.rpc(repair.reference, "log", id=job["id"]))["state"] == "running"

        third, third_id, third_running, third_release = repairs[-1]
        relay, _ = third._lease_relays[third.handle.identifier]
        await until(lambda: relay.queued_since is not None and any(tmp_path.glob("heavy.queue/*/owner")))
        assert len(list(tmp_path.glob("heavy.small.queue/*/owner"))) == 1
        assert len(list(tmp_path.glob("heavy.small.lease*/owner"))) == 2
        status = await jobs.rpc(third.reference, "wait", id=third_id, timeout=0.05)
        assert status["state"] == "queued" and status["exit_code"] is None
        assert not third_running.exists()

        waiting = asyncio.create_task(third.wait(third.handle, 3))
        try:
            # The third builder crosses its uncredited deadline before a slot
            # frees up. The shared lease wait must extend that deadline.
            await asyncio.wait_for(builder_clock.observed.wait(), 8)
            builder_clock.observed.clear()
            builder_clock.now = 3.1
            await asyncio.wait_for(builder_clock.observed.wait(), 8)
            assert not waiting.done()

            first, first_id, _, first_release = repairs[0]
            first_release.touch()
            assert (await done(first.reference, first_id))["exit_code"] == 0
            assert (await jobs.rpc(third.reference, "wait", id=third_id, timeout=8))["state"] == "running"
            await until(third_running.exists)
            assert not list(tmp_path.glob("heavy.queue/*/owner"))
            assert not list(tmp_path.glob("heavy.small.queue/*/owner"))
            third_release.touch()
            evidence = await asyncio.wait_for(waiting, 8)
            assert evidence.exit_code == 0 and not evidence.timed_out
            assert evidence.lease_extension_s == evidence.lease_wait_s >= 3.1

            second, second_id, _, second_release = repairs[1]
            second_release.touch()
            assert (await done(second.reference, second_id))["exit_code"] == 0
        finally:
            if not waiting.done():
                waiting.cancel()
            await asyncio.gather(waiting, return_exceptions=True)


@pytest.mark.parametrize("wait_timeout", [30, 600])
async def test_repair_wait_returns_when_focused_step_leaves_queue(repair_jobs, lease_env, tmp_path, wait_timeout):
    async with occupying_lease(lease_env, "large") as large:
        env = {**lease_env, "MIMIR_HEAVY_SMALL_MAX_S": "1"}
        async with repair_jobs(env, code="import time; time.sleep(60)") as (repair, _):
            job = await repair.focused()
            await until(lambda: any(tmp_path.glob("heavy.small.queue/*/owner")))
            waiting = asyncio.create_task(jobs.rpc(repair.reference, "wait", id=job["id"], timeout=wait_timeout))
            try:
                # Deliberately queue for longer than the run cap.
                await asyncio.sleep(1.1)
                assert not waiting.done()
                assert not list(tmp_path.glob("heavy.small.lease*"))
                large.stdin.close()
                await large.wait()
                result = await asyncio.wait_for(waiting, 8)
                assert result["state"] == "running" and result["exit_code"] is None
                assert (await done(repair.reference, job["id"]))["exit_code"] == 125
            finally:
                waiting.cancel()
                await asyncio.gather(waiting, return_exceptions=True)


@pytest.mark.parametrize("selectors", [
    ["test_repair.py::example"], ["test_repair.py", "./test_repair.py"], ["test_repair.py", "test_other.py"],
])
async def test_repair_focused_step_timeout_reaps_group_and_releases_slot(repair_jobs, lease_env, tmp_path, selectors):
    group = tmp_path / "payload-group"
    (tmp_path / "test_other.py").touch()
    code = textwrap.dedent(f"""\
        import os, signal, time
        from pathlib import Path

        if Path({str(group)!r}).exists():
            raise SystemExit(101)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        if os.fork():
            Path({str(group)!r}).write_text(str(os.getpgrp()))
            print(os.getpgrp(), flush=True)
        time.sleep(60)
    """)
    large_code = textwrap.dedent(f"""\
        import os
        from pathlib import Path

        try:
            os.killpg(int(Path({str(group)!r}).read_text()), 0)
        except ProcessLookupError:
            pass
        else:
            raise SystemExit("the small payload was still alive when the large payload started")
    """)
    async with repair_jobs({**lease_env, "MIMIR_HEAVY_SMALL_MAX_S": "1"}, code=code) as (repair, commands):
        job = await repair.focused(selectors)
        await until(group.exists)
        large = await start_holder(lease_env, large_code)
        try:
            assert await asyncio.wait_for(large.stdout.readline(), 8) == b"queued\n"
            result = await done(repair.reference, job["id"])
            assert result["exit_code"] == jobs.SMALL_CAP_EXIT, result
            assert result["tier"] == "small" and "queue_notice" not in result
            pgid, message = result["log"].splitlines()
            step_id = commands["python"][1]["step"]
            assert result["cap_notice"] == message
            assert f"small-lane time limit reached (1 s) for configured step {step_id}" in message
            assert ("Retry this configured step once with fewer selectors" in message) == (len({Path(item) for item in selectors}) > 1)
            assert "A step capped with one selector is not pending work" in message
            assert "Do not retry it for the cap alone" in message
            assert "Name the configured step and its time limit in your final text" in message
            assert "complete=true with pending_work=[] once all other work is done" in message
            assert "Hosted CI supplies the test evidence" in message
            assert "The cap does not excuse a failure already reported by a test or compiler." in message
            controller = tmp_path / "controller.json"
            caps = {}
            assert not await jobs.session_jobs(controller, repair.sid, small_cap_steps=caps)
            assert caps == ({step_id: 1.0} if len({Path(item) for item in selectors}) == 1 else {})
            with pytest.raises(ProcessLookupError):
                os.killpg(int(pgid), 0)
            assert await asyncio.wait_for(large.stdout.readline(), 8) == b"acquired\n"
            assert await asyncio.wait_for(large.wait(), 8) == 0
            assert not (tmp_path / "heavy.small.lease").exists()
            if len(selectors) == 1:
                # If another run of this step actually fails, the earlier cap
                # does not defer that failure to hosted CI.
                failed = await repair.focused(selectors)
                failure = await done(repair.reference, failed["id"])
                assert failure["exit_code"] == 101 and "cap_notice" not in failure
                caps.clear()
                assert not await jobs.session_jobs(controller, repair.sid, small_cap_steps=caps)
                assert caps == {}
        finally:
            if large.returncode is None:
                large.terminate()
                await large.wait()


@pytest.mark.parametrize(("case", "command_exit", "expected_exit"), [
    ("test_failed", 1, 1),
    ("compile_failed", 101, 101),
    ("cap_lookalike", jobs.SMALL_CAP_EXIT, jobs.SMALL_CAP_EXIT),
    ("exited_during_poll", None, 101),
    ("oom", None, 1),
    ("unrelated_timeout", None, 1),
    ("cleanup_failure", None, 1),
    ("cancelled_during_cleanup", None, 130),
])
async def test_small_cap_does_not_override_other_outcomes(
    tmp_path, monkeypatch, memory_events, case, command_exit, expected_exit,
):
    service = jobs.JobService(
        policy=[], checkout=tmp_path, logs=tmp_path, environment={lease_wait.SOCKET_ENV: "relay"}, token="own",
    )
    reader = asyncio.StreamReader()
    reader.feed_data(b"acquired 0.1\n")
    writer = SimpleNamespace(write=Mock(), drain=AsyncMock(), close=Mock(), wait_closed=AsyncMock())
    monkeypatch.setattr(asyncio, "open_unix_connection", AsyncMock(return_value=(reader, writer)))
    output = asyncio.StreamReader()
    if case == "cap_lookalike":
        output.feed_data(f"{jobs.SMALL_CAP_NOTICE} (0.1 s) for configured step 1 (selectors: 1).\n".encode())
    output.feed_eof()
    process = SimpleNamespace(pid=1234, returncode=command_exit, stdout=output, wait=AsyncMock())
    retiring = asyncio.Event()
    can_retire = asyncio.Event()

    async def reap(payload_pid=None):
        if payload_pid is not None:
            if case == "exited_during_poll":
                process.returncode = 101
            if case == "oom":
                memory_events.write_text("oom_kill 4\n")
            # Let the real small-lane timeout fire before the next status poll.
            await asyncio.Future()

    async def terminate(_):
        if case == "cancelled_during_cleanup":
            retiring.set()
            await can_retire.wait()
        return [[1234, 1]] if case == "cleanup_failure" else []

    spawn = AsyncMock(return_value=process)
    if case == "unrelated_timeout":
        spawn.side_effect = TimeoutError
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    monkeypatch.setattr(service, "command_descendants", lambda: [])
    monkeypatch.setattr(service, "reap_adopted_children", reap)
    monkeypatch.setattr(jobs, "terminate_descendants", terminate)
    job = jobs.Job("unit", ["cargo", "nextest", "run"], tmp_path, "small", small_lease_auth="own",
                   configured_step_id="1", selector_count=1)
    service.jobs[job.identifier] = job
    job.task = asyncio.create_task(service.run(job))
    job.task.add_done_callback(job.finish)
    if case == "cancelled_during_cleanup":
        await asyncio.wait_for(retiring.wait(), 5)
        job.task.cancel()
        can_retire.set()
    await asyncio.wait_for(job.done.wait(), 5)
    result = service.result(job)
    assert result["exit_code"] == expected_exit
    assert result.get("oom_killed", 0) == (1 if case == "oom" else 0)
    assert "cap_notice" not in result
    if case not in {"cap_lookalike", "cancelled_during_cleanup"}:
        assert jobs.SMALL_CAP_NOTICE not in result["log"]
    assert not service.small_cap_steps()


@pytest.mark.parametrize(("runs", "recorded"), [
    (["failed", "capped"], True),
    (["cancelled", "capped"], True),
    (["refused", "capped"], True),
    (["capped", "cancelled"], True),
    (["capped", "refused"], True),
    (["capped", "passed"], True),
    (["capped", "failed"], False),
    (["capped", "oom"], False),
    (["failed"], False),
])
async def test_small_cap_record_follows_the_order_of_runs(tmp_path, monkeypatch, memory_events, runs, recorded):
    """Only a command that failed after the cap withdraws the step's cap record."""
    service = jobs.JobService(
        policy=[], checkout=tmp_path, logs=tmp_path, environment={lease_wait.SOCKET_ENV: "relay"}, token="own",
    )
    process = None

    async def connect(*args, **kwargs):
        reader = asyncio.StreamReader()
        reader.feed_data(b"refused\n" if run == "refused" else b"acquired 0.1\n" if run == "capped"
                         else b"acquired 900\n")
        reader.feed_eof()
        return reader, SimpleNamespace(write=Mock(), drain=AsyncMock(), close=Mock(), wait_closed=AsyncMock())

    async def spawn(*args, **kwargs):
        nonlocal process
        stdout = asyncio.StreamReader()
        stdout.feed_eof()
        process = SimpleNamespace(pid=1234, stdout=stdout, wait=AsyncMock(),
                                  returncode={"failed": 1, "passed": 0, "oom": -9}.get(run))
        if run == "oom":
            memory_events.write_text("oom_kill 4\n")
        return process

    async def reap(payload_pid=None):
        if payload_pid is not None:
            await asyncio.Future()

    monkeypatch.setattr(asyncio, "open_unix_connection", connect)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    monkeypatch.setattr(service, "command_descendants", lambda: [])
    monkeypatch.setattr(service, "reap_adopted_children", reap)
    monkeypatch.setattr(jobs, "terminate_descendants", AsyncMock(return_value=[]))
    exit_codes = {"failed": 1, "passed": 0, "oom": -9, "cancelled": 130, "refused": 1, "capped": jobs.SMALL_CAP_EXIT}
    for number, run in enumerate(runs):
        job = jobs.Job(f"unit{number}", ["cargo", "nextest", "run"], tmp_path, "small", small_lease_auth="own",
                       configured_step_id="1", selector_count=1)
        service.jobs[job.identifier] = job
        job.task = asyncio.create_task(service.run(job))
        job.task.add_done_callback(job.finish)
        if run == "cancelled":
            await asyncio.wait_for(job.left_queue.wait(), 5)
            job.task.cancel()
        await asyncio.wait_for(job.done.wait(), 5)
        assert job.exit_code == exit_codes[run], service.result(job)
    assert service.small_cap_steps() == ({"1": 0.1} if recorded else {})


async def test_repair_cancel_queued_focused_step_removes_small_ticket(repair_jobs, lease_env, tmp_path):
    async with occupying_lease(lease_env, "small"), occupying_lease(lease_env, "small"):
        async with repair_jobs(lease_env) as (repair, _):
            job = await repair.focused()
            queue = tmp_path / "heavy.small.queue"
            priority = tmp_path / "heavy.queue"
            await until(lambda: any(priority.glob("*/owner")))
            assert any(queue.glob("*/owner"))
            assert (await jobs.rpc(repair.reference, "wait", id=job["id"], timeout=0))["state"] == "queued"
            result = await jobs.rpc(repair.reference, "cancel", id=job["id"])
            assert result["state"] == "done" and result["exit_code"] == 130 and result["log"] == ""
            assert "cap_notice" not in result
            assert "small_cap_steps" not in await jobs.rpc(repair.reference, "active")
            await until(lambda: not any(queue.iterdir()) and not any(priority.iterdir()))
            assert len(list(tmp_path.glob("heavy.small.lease*/owner"))) == 2


async def test_repair_focused_step_runs_without_shared_lease(repair_jobs, tmp_path):
    # No shared lease: keep the suite's tier and the ordinary execution profile.
    code = (
        "import os, time; time.sleep(0.1); "
        "print(os.getpriority(os.PRIO_PROCESS, 0), os.environ.get('CARGO_BUILD_JOBS'))"
    )
    async with repair_jobs({"MIMIR_HEAVY_SMALL_MAX_S": "0.01"}, code=code, test_tier="large") as (repair, commands):
        with pytest.raises(ValueError, match="refused"):
            await jobs.rpc(repair.reference, "start", argv=commands["full"][0]["argv"], tier="small", cwd=str(tmp_path))
        for extra in ({"tier": "small"}, {"duration": 86400}, {"state": "acquired"}):
            with pytest.raises(ValueError, match="refused"):
                await jobs.rpc(repair.reference, "start-step", step=commands["python"][0]["step"], **extra)
        setup = await jobs.rpc(repair.reference, "start-step", step=commands["python"][0]["step"])
        result = await done(repair.reference, setup["id"])
        assert result["tier"] == "large" and result["exit_code"] == 0 and result["log"] == "setup"

        job = await repair.focused()
        result = await done(repair.reference, job["id"])
        assert result["tier"] == "large" and result["exit_code"] == 0
        assert result["log"] == f"{os.getpriority(os.PRIO_PROCESS, 0)} None"


async def test_worklink_job_cli_has_no_service_or_policy_entrypoint(service, tmp_path):
    _, _, values = await service()
    # A valid private configuration, not empty stdin: exposing the internal
    # service entry point must fail this test rather than fail by JSON accident.
    config = dict(policy=["*"], checkout=str(tmp_path), logs=str(tmp_path), environment={},
                  reference={"auth": "forged", "socket": "@wl-forged-" + os.urandom(8).hex(),
                             "finished": str(tmp_path / "forged-closed.json")}, deadline_ms=0)
    for arguments in (["--serve"], ["start", "--policy", "*", "--", "bad"]):
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-I", "-m", "mimir_cultivate.worklink.jobs", *arguments,
            env={**os.environ, **values}, stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        await process.communicate(json.dumps(config).encode() + b"\n")
        assert process.returncode != 0


async def test_worklink_job_cli_detaches_and_supports_wait_log_cancel(service, tmp_path):
    _, _, values = await service()
    async def cli(*arguments):
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-I", "-m", "mimir_cultivate.worklink.jobs", *arguments,
            cwd=tmp_path, env={**os.environ, **values},
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        # This proves detachment from the 60-second job, not provider-import
        # latency. The old four-second guard also times out on the base service.
        stdout, stderr = await asyncio.wait_for(process.communicate(), 8)
        assert process.returncode == 0, stderr.decode()
        return json.loads(stdout)
    marker = tmp_path / "started"
    job = await cli("start", "--tier", "medium", "--", sys.executable, "-c",
                    f"import time; from pathlib import Path; print('started', flush=True); "
                    f"Path({str(marker)!r}).touch(); time.sleep(60)")
    assert job["state"] == "queued" and job["id"]
    await until(marker.exists)
    assert (await cli("wait", job["id"], "--timeout", "0.01"))["state"] == "running"
    assert (await cli("log", job["id"], "--tail", "1"))["log"] == "started"
    assert (await cli("cancel", job["id"]))["state"] == "done"
    assert (await cli("wait", job["id"], "--timeout", "0"))["exit_code"] == 130


async def test_worklink_job_command_is_argv_not_shell(service, tmp_path):
    _, reference, _ = await service()
    command = [sys.executable, "-c", "import sys; print(sys.argv[1])", "$(touch injected); echo pwned"]
    result = await jobs.rpc(reference, "start", argv=command, cwd=str(tmp_path), tier="medium")
    result = await done(reference, result["id"])
    assert result["exit_code"] == 0
    assert "$(touch injected); echo pwned" in result["log"]
    assert not (tmp_path / "injected").exists()


async def test_worklink_job_foreign_session_is_invisible(service, tmp_path):
    _, first, _ = await service()
    _, second, _ = await service()
    job = await start_job(first, tmp_path)
    for operation in ("wait", "log", "cancel"):
        with pytest.raises(ValueError, match="refused"):
            await jobs.rpc(second, operation, id=job["id"], timeout=0)
        with pytest.raises(ValueError, match="refused"):
            await jobs.rpc({**first, "auth": second["auth"]}, operation, id=job["id"], timeout=0)
    assert (await done(first, job["id"]))["exit_code"] == 0


async def test_worklink_job_tier_directory_and_argument_guards(service, tmp_path):
    _, reference, _ = await service()
    base = dict(argv=[sys.executable, "-c", "print('valid')"], cwd=str(tmp_path), tier="medium")
    for changes in ({"tier": "invalid"}, {"cwd": str(tmp_path.parent)},
                    {"argv": []}, {"argv": ["bad\0command"]}, {"argv": "python -c bad"},
                    {"argv": [True]}, {"argv": ["x" * 32769]}):
        with pytest.raises(ValueError, match="refused"):
            await jobs.rpc(reference, "start", **{**base, **changes})
    assert not (await jobs.rpc(reference, "active"))["active"]


@pytest.fixture
def builder_clock(monkeypatch):
    clock = SimpleNamespace(now=0.0, observed=asyncio.Event(), reader=None)

    def monotonic():
        if clock.reader is None or asyncio.current_task() is clock.reader:
            clock.observed.set()
        return clock.now

    # Replace only this module's clock, not asyncio's or the helper processes'.
    # Freeze it after advancing the queued phase: startup/execution then have
    # only the loose outer hang guards, not an uncredited wall-clock remainder.
    monkeypatch.setattr(lease_wait, "time", SimpleNamespace(monotonic=monotonic))
    return clock


async def test_worklink_job_queued_wait_is_bounded_then_credit_in_evidence(
    service, tmp_path, lease_env, monkeypatch, builder_clock,
):
    """Real job/lease evidence, with deadline time independent of runner speed."""
    queued_time = 3.1
    cancelled = asyncio.Event()
    monkeypatch.setattr("mimir_cultivate.worklink.compute._heavy_lock_environment", lambda: lease_env)
    occupying = await holder(lease_env)

    class Builder(BuilderLeaseCompute):
        async def _launch(self, spec):
            self.sid, self.reference, _ = await service(environment={**lease_env, **spec.env})
            self.job = await start_job(self.reference, tmp_path)
            return LaunchHandle("test", "builder")

        async def _wait(self, handle, timeout_s):
            result = await done(self.reference, self.job["id"])
            return ComputeResult(result["exit_code"], result["log"], "")

        async def cancel(self, handle):
            cancelled.set()
            await jobs.session_jobs(tmp_path / "controller.json", self.sid, close=True)

        async def _cleanup(self, handle):
            await self.cancel(handle)

    builder = Builder()
    spec = WorkSpec(2243, 1, "", "main", "test", "", None, "", "test", 3,
                    local_checkout=tmp_path, builder_lease_credit=True)
    handle = await builder.launch(spec)
    relay, _ = builder._lease_relays[handle.identifier]
    waiting = asyncio.create_task(builder.wait(handle, 3))
    try:
        await until(lambda: relay.queued_since is not None)
        result = await jobs.rpc(builder.reference, "wait", id=builder.job["id"], timeout=0.03)
        assert result["state"] == "queued" and result["exit_code"] is None
        # Cross the uncredited deadline while still holding the real lease.
        # The job service can read this clock for credit, but only the builder
        # wait task should acknowledge its deadline check.
        builder_clock.reader = waiting
        builder_clock.observed.clear()
        builder_clock.now = queued_time
        _ = relay.wait_s
        assert not builder_clock.observed.is_set()
        await asyncio.wait_for(builder_clock.observed.wait(), 8)
        assert not cancelled.is_set(), "queued time exhausted the builder deadline"
        assert not waiting.done()
        occupying.stdin.close()
        await occupying.wait()
        evidence = await asyncio.wait_for(waiting, 8)
        assert evidence.exit_code == 0 and not evidence.timed_out
        assert "complete" in evidence.stdout
        assert evidence.lease_wait_s >= queued_time
        assert evidence.lease_extension_s == evidence.lease_wait_s
    finally:
        if occupying.returncode is None:
            occupying.terminate()
            await occupying.wait()
        await asyncio.gather(waiting, return_exceptions=True)
        await builder.cleanup(handle)


async def test_worklink_job_queued_credit_mutation_killed(
    service, tmp_path, lease_env, monkeypatch, builder_clock,
):
    monkeypatch.setattr(LeaseRelay, "wait", mutant(
        LeaseRelay.wait, " + min(self._wait_at(now), self.cap)", "",
    ))
    with pytest.raises(AssertionError, match="queued time exhausted the builder deadline"):
        await test_worklink_job_queued_wait_is_bounded_then_credit_in_evidence(
            service, tmp_path, lease_env, monkeypatch, builder_clock,
        )


async def test_worklink_job_cancel_queued_never_executes(service, tmp_path, lease_env):
    relay = LeaseRelay(lease_env)
    await relay.start()
    occupying = await holder(lease_env)
    try:
        _, reference, _ = await service(environment={**lease_env, **relay.env})
        marker = tmp_path / "must-not-exist"
        job = await start_job(reference, tmp_path, f"from pathlib import Path; Path({str(marker)!r}).touch()")
        await until(lambda: relay.queued_since is not None)
        assert (await jobs.rpc(reference, "wait", id=job["id"], timeout=0.01))["state"] == "queued"
        assert (await jobs.rpc(reference, "cancel", id=job["id"]))["state"] == "done"
        await until(lambda: relay.queued_since is None)
        occupying.stdin.close()
        await occupying.wait()
        assert (await done(reference, job["id"]))["exit_code"] == 130
        assert not marker.exists()
    finally:
        if occupying.returncode is None:
            occupying.terminate()
            await occupying.wait()
        await relay.close()


async def test_worklink_job_cancel_before_task_starts_finishes_job(tmp_path, monkeypatch):
    service = jobs.JobService(policy=["true"], checkout=tmp_path, logs=tmp_path, environment={}, token="own")
    run = AsyncMock()
    monkeypatch.setattr(service, "run", run)
    job = service.start(["true"], str(tmp_path), "medium")
    result = await service.dispatch({"auth": "own", "op": "cancel", "id": job.identifier})
    run.assert_not_awaited()
    assert result["state"] == "done" and result["exit_code"] == 130
    assert job.done.is_set() and job.left_queue.is_set()


async def test_worklink_job_30_minutes_queued_needs_at_most_three_waits(tmp_path, monkeypatch):
    service = jobs.JobService(policy=[], checkout=tmp_path, logs=tmp_path, environment={}, token="own")
    job = jobs.Job("known", [], tmp_path, "medium", queued_at=0)
    service.jobs[job.identifier] = job
    elapsed = 0

    def advance(seconds):
        nonlocal elapsed
        elapsed += seconds
        return asyncio.timeout(0)  # Expire the real wait without wall-clock delay.

    monkeypatch.setattr(jobs, "asyncio", SimpleNamespace(timeout=advance))
    monkeypatch.setattr(jobs, "time", SimpleNamespace(monotonic=lambda: elapsed))
    # Use the normal requested duration from a shell that can sustain the long wait.
    request = {"auth": "own", "op": "wait", "id": "known", "timeout": jobs.shell_wait_limit("625000")}
    for _ in range(3):
        result = await service.dispatch(request)
        assert result["state"] == "queued"
        assert result["queue_wait_s"] == elapsed
        if elapsed >= 30 * 60:
            break
    assert elapsed >= 30 * 60, "30 minutes of queueing required more than three waits"


async def test_worklink_job_60_second_cap_mutation_killed(tmp_path, monkeypatch):
    monkeypatch.setattr(jobs, "bounded_timeout", mutant(
        jobs.bounded_timeout, "float(min(value, MAX_WAIT_S))", "float(min(value, 60))"))
    with pytest.raises(AssertionError, match="more than three waits"):
        await test_worklink_job_30_minutes_queued_needs_at_most_three_waits(tmp_path, monkeypatch)


@pytest.mark.parametrize("shell_timeout_ms, expected", [
    (None, 60), ("0", 60), ("-1", 60), ("120000", 60), ("40000", 15),
])
def test_worklink_job_cli_honors_short_backend_limit(monkeypatch, shell_timeout_ms, expected):
    monkeypatch.delenv(jobs.SHELL_DEADLINE_ENV, raising=False)
    if shell_timeout_ms is None:
        monkeypatch.delenv(jobs.SHELL_TIMEOUT_ENV, raising=False)
    else:
        monkeypatch.setenv(jobs.SHELL_TIMEOUT_ENV, shell_timeout_ms)
    monkeypatch.setenv(jobs.SOCKET_ENV, "socket")
    monkeypatch.setenv(jobs.AUTH_ENV, "owner")
    rpc = AsyncMock(return_value={"state": "queued"})
    monkeypatch.setattr(jobs, "rpc", rpc)
    for args in ([], ["--timeout", "99999"]):
        monkeypatch.setattr(sys, "argv", ["worklink-job", "wait", "owned", *args])
        assert jobs.main() == 0
        assert rpc.await_args.kwargs["timeout"] == expected, "wait ignored the backend's actual shell limit"


@pytest.fixture
def cli_shell_wait(monkeypatch):
    clock = SimpleNamespace(ms=1_000_000)
    monkeypatch.setattr(jobs, "time", SimpleNamespace(time_ns=lambda: clock.ms * 1_000_000))
    monkeypatch.setenv(jobs.SOCKET_ENV, "socket")
    monkeypatch.setenv(jobs.AUTH_ENV, "owner")
    monkeypatch.setenv(jobs.SHELL_TIMEOUT_ENV, "625000")
    monkeypatch.setenv(jobs.SHELL_DEADLINE_ENV, str(clock.ms + 625_000))
    rpc = AsyncMock()
    monkeypatch.setattr(jobs, "rpc", rpc)

    def wait(identifier, *args, state="queued"):
        rpc.return_value = {"state": state, "queue_notice": "controller credit"}
        monkeypatch.setattr(sys, "argv", ["worklink-job", "wait", identifier, *args])
        assert jobs.main() == 0
        assert rpc.await_args.args[1] == "wait"
        assert rpc.await_args.kwargs["id"] == identifier
        return rpc.await_args.kwargs["timeout"]

    return clock, wait


def test_two_job_waits_share_one_shell_deadline(cli_shell_wait):
    clock, wait = cli_shell_wait
    assert wait("first") == 600
    clock.ms += 550_000  # Shell time consumed by the first wait.
    assert wait("second") == 50


def test_job_wait_after_slow_shell_command_uses_remaining_time(cli_shell_wait):
    clock, wait = cli_shell_wait
    clock.ms += 80_000
    assert wait("after-command") == 520
    assert wait("explicit-shorter-wait", "--timeout", "20") == 20


def test_job_wait_with_only_shell_reserve_left_reports_current_state(cli_shell_wait, capsys):
    clock, wait = cli_shell_wait
    clock.ms += 601_000
    assert wait("queued") == 0
    result = json.loads(capsys.readouterr().out)
    assert result["state"] == "queued" and result["queue_notice"] == "controller credit"
    assert "fresh shell call" in result["wait_notice"]


def test_job_wait_without_shell_budget_reports_done_without_notice(cli_shell_wait, capsys):
    clock, wait = cli_shell_wait
    clock.ms += 625_000
    assert wait("finished", state="done") == 0
    result = json.loads(capsys.readouterr().out)
    assert result["state"] == "done"
    assert "wait_notice" not in result


@pytest.mark.parametrize("value, expected_limit, expected_remaining, expected_wait", [
    pytest.param("", 60, None, 15, id="empty"),
    pytest.param("abc", 60, None, 15, id="malformed"),
    pytest.param("-1", 60, 0, 0, id="negative"),
    pytest.param("0", 60, 0, 0, id="zero"),
    pytest.param("9" * 400, 600, 600, 15, id="oversized"),
])
def test_job_wait_shell_budget_edge_values(
    cli_shell_wait, monkeypatch, capsys, value, expected_limit, expected_remaining, expected_wait,
):
    _, wait = cli_shell_wait
    assert jobs.shell_wait_limit(value) == expected_limit
    assert jobs.shell_wait_remaining(value) == expected_remaining

    # A 40-second shell timeout leaves 15 seconds after the reply margin.
    monkeypatch.setenv(jobs.SHELL_TIMEOUT_ENV, "40000")
    monkeypatch.setenv(jobs.SHELL_DEADLINE_ENV, value)
    assert wait("queued", "--timeout", "99999") == expected_wait
    result = json.loads(capsys.readouterr().out)
    assert ("wait_notice" in result) == (expected_wait == 0)


@pytest.mark.parametrize("native_timeout, expected", [("40000", 15), ("120000", 60), ("625000", 600)])
def test_job_wait_clock_mismatch_cannot_extend_native_cap(cli_shell_wait, monkeypatch, native_timeout, expected):
    clock, wait = cli_shell_wait
    monkeypatch.setenv(jobs.SHELL_TIMEOUT_ENV, native_timeout)
    clock.ms -= 3_600_000
    assert wait("after-clock-jump") == expected


def test_worklink_job_ignoring_backend_limit_mutation_killed(monkeypatch):
    monkeypatch.setattr(jobs, "shell_wait_limit", mutant(
        jobs.shell_wait_limit, "return MAX_WAIT_S if available >= MAX_WAIT_S else min(SHORT_WAIT_S, available)",
        "return MAX_WAIT_S"))
    with pytest.raises(AssertionError, match="ignored the backend"):
        test_worklink_job_cli_honors_short_backend_limit(monkeypatch, "120000", 60)


@pytest.mark.parametrize("shell_timeout_ms", ["0", "-1"])
def test_worklink_job_nonpositive_shell_timeout_mutation_killed(monkeypatch, shell_timeout_ms):
    monkeypatch.setattr(jobs, "shell_wait_limit", mutant(
        jobs.shell_wait_limit, "if timeout <= 0:", "if False:",
    ))
    with pytest.raises(AssertionError, match="ignored the backend"):
        test_worklink_job_cli_honors_short_backend_limit(monkeypatch, shell_timeout_ms, 60)


@pytest.mark.parametrize("capped_hop", [
    pytest.param(None, id="production"),
    pytest.param("caller", id="caller-65s"),
    pytest.param("listener", id="listener-65s"),
])
async def test_long_wait_reply_deadlines_exceed_requested_wait(live_wait_chain, monkeypatch, capped_hop):
    if capped_hop is not None:
        # Each module has its own binding; restoring the old cap here affects only this hop.
        module = jobs if capped_hop == "caller" else job_listener
        monkeypatch.setattr(module, "reply_timeout", lambda request: 65)

    async with live_wait_chain() as chain:
        chain.job.state = "running"
        chain.job.left_queue.set()
        assert (await asyncio.wait_for(chain.waiting, 8))["state"] == "running"
        for hop in ("caller", "listener"):
            expected = (pytest.raises(AssertionError, match=f"{hop} reply deadline")
                        if hop == capped_hop else nullcontext())
            with expected:
                assert chain.reply_deadlines.get(hop, 0) > 600, (
                    f"{hop} reply deadline did not cover the requested wait"
                )


@pytest.mark.parametrize("unguarded_hop", [
    pytest.param(None, id="production"),
    pytest.param("listener", id="listener-plain-await"),
    pytest.param("host", id="host-plain-await"),
])
async def test_disconnected_caller_retires_both_wait_handlers(live_wait_chain, monkeypatch, unguarded_hop):
    async def plain_await(reader, reply):
        return await reply

    if unguarded_hop is not None:
        module = jobs if unguarded_hop == "host" else job_listener
        monkeypatch.setattr(module, "reply_while_connected", plain_await)

    async with live_wait_chain() as chain:
        # _rpc closes its real Unix socket when the caller abandons the reply.
        chain.waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await chain.waiting

        async def retired(hop):
            connection = chain.connections[hop]
            await asyncio.wait_for(connection.eof.wait(), 8)
            # Check the watch was armed once real EOF arrives. The plain-await
            # controls fail here without waiting for a wall-clock deadline.
            assert connection.watching, f"{hop} did not watch for disconnect"
            await asyncio.wait_for(asyncio.shield(connection.task), 8)

        for hop in ("listener", "host"):
            expected = (pytest.raises(AssertionError, match=f"{hop} did not watch for disconnect")
                        if hop == unguarded_hop else nullcontext())
            with expected:
                await retired(hop)
                if hop == "host":
                    assert chain.queue_wait_finished.is_set(), "the host leaked the detached queue wait"
            if hop == unguarded_hop:
                assert not chain.connections[hop].task.done()
                assert not chain.queue_wait_finished.is_set()
                break
        assert chain.host.jobs[chain.job.identifier] is chain.job
        assert chain.job.state == "queued" and not chain.job.left_queue.is_set()
        assert not chain.job.task.done()


@pytest.mark.parametrize("hop", ["host", "listener"])
async def test_shutdown_retires_live_wait_before_wait_closed(live_wait_chain, hop):
    async with live_wait_chain() as chain:
        # Closing the jobs can wake the long wait on its own. An additional
        # idle connection still needs explicit handler retirement on each hop.
        socket_key = "host_socket" if hop == "host" else "socket"
        reader, writer = await asyncio.open_unix_connection(jobs.address(chain.reference[socket_key]))
        try:
            idle = await asyncio.wait_for(chain.accepted[hop].get(), 8)
            assert not chain.connections[hop].task.done()
            chain.stop[hop]()
            await asyncio.wait_for(asyncio.shield(chain.servers[hop]), 8)
            assert hop in chain.closed and chain.connections[hop].task.done() and idle.task.done()
            assert await asyncio.wait_for(reader.read(), 8) == b""
            if hop == "host":
                assert chain.job.done.is_set() and chain.job.exit_code == 130
                assert json.loads(chain.finished.read_text()) == {"closed": True}
            else:
                assert chain.job.state == "queued" and not chain.job.task.done()
        finally:
            writer.close()
            await writer.wait_closed()


async def test_listener_preserves_eof_from_host_during_wait(live_wait_chain):
    async with live_wait_chain() as chain:
        chain.connections["host"].task.cancel()
        with pytest.raises(jobs.JobWaitConnectionLost, match="Connection lost"):
            await asyncio.wait_for(chain.waiting, 8)
        assert not chain.job.task.done()


async def test_worklink_job_listener_ends_during_cli_wait(service, tmp_path, long_waits_entered):
    _, reference, environment = await service()
    release = tmp_path / "finish"
    job = await start_job(reference, tmp_path, "import time; from pathlib import Path\n"
                          f"while not Path({str(release)!r}).exists(): time.sleep(0.01)")
    identifier = job["id"]
    shell_timeout_ms = 635_000
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-I", "-m", "mimir_cultivate.worklink.jobs", "wait", identifier,
        cwd=tmp_path, env={
            **os.environ, **environment,
            jobs.SHELL_TIMEOUT_ENV: str(shell_timeout_ms),
            jobs.SHELL_DEADLINE_ENV: str(time.time_ns() // 1_000_000 + shell_timeout_ms),
        },
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    try:
        await long_waits_entered(identifier, 1)
        await kill_listener(reference)
        output, error = await asyncio.wait_for(process.communicate(), 8)
        assert process.returncode == 1 and not output
        assert b"Connection lost" in error and b"The job is unaffected" in error
        assert b"retry worklink-job wait" in error and b"request refused" not in error
        assert (await jobs.rpc(reference, "wait", id=identifier, timeout=0))["state"] in {"queued", "running"}
        release.touch()
        assert (await done(reference, identifier))["exit_code"] == 0
    finally:
        release.touch()
        if process.returncode is None:
            process.kill()
            await process.wait()


async def test_listener_shutdown_retires_connection_accepted_as_stop_is_set(monkeypatch):
    suffix = os.urandom(8).hex()
    reference = {"socket": f"@late-listener-{suffix}", "host_socket": f"@late-host-{suffix}"}
    ready = asyncio.Event()
    shutting_down = asyncio.Event()
    accepted = asyncio.get_running_loop().create_future()
    request_stop = None

    def add_signal_handler(sig, callback):
        nonlocal request_stop
        assert sig == signal.SIGTERM
        request_stop = callback

    async def start_server(accept, address, **kwargs):
        async def late_accept(reader, writer):
            accepted.set_result(asyncio.current_task())
            # Enter the real handler after serve's snapshot of handlers to cancel.
            await shutting_down.wait()
            await accept(reader, writer)

        server = await asyncio.start_unix_server(late_accept, address, **kwargs)

        async def wait_closed():
            shutting_down.set()
            await server.wait_closed()

        ready.set()
        return SimpleNamespace(close=server.close, wait_closed=wait_closed)

    monkeypatch.setattr(job_listener, "asyncio", SimpleNamespace(**{
        **vars(asyncio), "start_unix_server": start_server,
        "get_running_loop": lambda: SimpleNamespace(add_signal_handler=add_signal_handler),
    }))

    with socket.socket(socket.AF_UNIX) as host:
        # The upstream socket accepts connections at the kernel level but never replies.
        host.bind(jobs.address(reference["host_socket"]))
        host.listen()
        serving = asyncio.create_task(job_listener.serve(reference))
        writer = None
        try:
            async with asyncio.timeout(5):
                await ready.wait()
                reader, writer = await asyncio.open_unix_connection(jobs.address(reference["socket"]))
                writer.write(b'{"auth":"own","op":"wait","id":"queued-job","timeout":600}\n')
                await writer.drain()
                handler = await asyncio.shield(accepted)
            request_stop()
            try:
                async with asyncio.timeout(2):
                    await asyncio.shield(serving)
                    # On 3.11, wait_closed can return with the client still connected.
                    await asyncio.shield(handler)
                    assert await reader.read() == b""
            except TimeoutError:
                pytest.fail("listener did not promptly retire a connection accepted during shutdown")
        finally:
            async with asyncio.timeout(5):
                if writer is not None:
                    writer.close()
                    await writer.wait_closed()
                if request_stop is not None:
                    request_stop()
                await serving
                if accepted.done():
                    await accepted.result()


@pytest.mark.parametrize("remove_cap", [
    pytest.param(False, id="production"), pytest.param(True, id="no-running-cap"),
])
@pytest.mark.parametrize("tier", ["small", "medium"])
async def test_running_job_wait_is_capped_at_one_minute(tmp_path, monkeypatch, remove_cap, tier):
    service = jobs.JobService(policy=[], checkout=tmp_path, logs=tmp_path, environment={}, token="own")
    job = jobs.Job("known", [], tmp_path, tier, state="running")
    job.left_queue.set()
    service.jobs[job.identifier] = job
    actual = []

    def expire(seconds):
        actual.append(seconds)
        return asyncio.timeout(0)

    monkeypatch.setattr(jobs, "asyncio", SimpleNamespace(timeout=expire))
    if remove_cap:
        monkeypatch.setattr(jobs.JobService, "dispatch", mutant(
            jobs.JobService.dispatch, "timeout = min(timeout, SHORT_WAIT_S)", "pass",
        ))
    result = await service.dispatch({"auth": "own", "op": "wait", "id": job.identifier, "timeout": 600})
    assert result["state"] == "running" and not job.done.is_set()
    expected = (pytest.raises(AssertionError, match="running job wait must be capped at 60 seconds")
                if remove_cap else nullcontext())
    with expected:
        assert actual == [60], "running job wait must be capped at 60 seconds"


@pytest.mark.parametrize("admitted", [True, False])
async def test_worklink_job_long_wait_wakes_for_start_refusal_and_exit_status(
    service, tmp_path, long_waits_entered, admitted,
):
    # Hold the lease reply until a long request has reached the host, so this
    # cannot pass by starting a wait after the job has already changed state.
    release_lease = asyncio.Event()
    relay = LeaseRelay({})

    async def hold(tier, exclusive_class, writer, disconnected):
        await release_lease.wait()
        writer.write(b"acquired\n" if admitted else b"refused\n")
        await writer.drain()
        await disconnected

    relay._hold = hold
    await relay.start()
    release_command = tmp_path / "finish"
    waiting = None
    try:
        _, reference, _ = await service(environment=relay.env)
        job = await start_job(reference, tmp_path, "import time; from pathlib import Path\n"
                              f"while not Path({str(release_command)!r}).exists(): time.sleep(0.01)\n"
                              "raise SystemExit(17)")
        identifier = job["id"]
        waiting = asyncio.create_task(jobs.rpc(reference, "wait", id=identifier, timeout=600))
        await long_waits_entered(identifier, 1)
        assert not waiting.done()
        release_lease.set()
        result = await asyncio.wait_for(waiting, 8)
        if not admitted:
            assert result["state"] == "done" and result["exit_code"] == 1
            assert "refused" in result["queue_notice"]
            return
        assert result["state"] == "running" and result["exit_code"] is None, result
        waiting = asyncio.create_task(jobs.rpc(reference, "wait", id=identifier, timeout=600))
        await long_waits_entered(identifier, 2)
        assert not waiting.done()
        release_command.touch()
        result = await asyncio.wait_for(waiting, 8)
        assert result["state"] == "done" and result["exit_code"] == 17
    finally:
        release_lease.set()
        release_command.touch()
        if waiting is not None:
            waiting.cancel()
            await asyncio.gather(waiting, return_exceptions=True)
        await relay.close()


async def test_lease_relay_close_retires_connected_worker(lease_env, monkeypatch):
    relay = LeaseRelay({**lease_env, "MIMIR_HEAVY_LOCK_TIMEOUT": "60"})
    await relay.start()
    writer = None
    try:
        async with asyncio.timeout(8):
            reader, writer = await asyncio.open_unix_connection(relay.path)
            writer.write(json.dumps({"auth": relay.token, "tier": "medium"}).encode() + b"\n")
            await writer.drain()
            assert await reader.readline() == b"acquired\n"
        handler, = relay.tasks
        assert not handler.done()
        wait_closed = relay.server.wait_closed

        async def check_wait_closed():
            # Enforce the ordering on 3.11 too, where wait_closed can return
            # early despite an open worker connection.
            assert not relay.server.is_serving()
            assert handler.done(), "relay still has a live handler in wait_closed"
            await wait_closed()

        with monkeypatch.context() as patch:
            patch.setattr(relay.server, "wait_closed", check_wait_closed)
            await asyncio.wait_for(relay.close(), 5)
        assert not relay.tasks
        assert await asyncio.wait_for(reader.read(), 5) == b""
    finally:
        if writer is not None:
            writer.close()
            await writer.wait_closed()
        await asyncio.wait_for(relay.close(), 8)


async def test_lease_relay_close_rejects_late_accept(monkeypatch):
    relay = LeaseRelay({})
    await relay.start()
    reader = asyncio.StreamReader()
    reader.feed_data(json.dumps({"auth": relay.token, "tier": "medium"}).encode() + b"\n")
    writer = Mock(wait_closed=AsyncMock())
    hold = AsyncMock()
    monkeypatch.setattr(relay, "_hold", hold)
    wait_closed = relay.server.wait_closed

    async def finish_server_shutdown():
        assert not relay.server.is_serving()
        # Run a callback already scheduled by the server after close() has
        # cancelled and gathered its snapshot of handlers.
        await asyncio.create_task(relay._accept(reader, writer))
        await wait_closed()

    try:
        with monkeypatch.context() as patch:
            patch.setattr(relay.server, "wait_closed", finish_server_shutdown)
            await asyncio.wait_for(relay.close(), 5)
        writer.close.assert_called_once()
        writer.wait_closed.assert_awaited_once()
        hold.assert_not_awaited()
        assert not relay.tasks
    finally:
        await asyncio.wait_for(relay.close(), 8)


@pytest.mark.parametrize("waited,capped,extension", [(80, False, 80), (130, True, 120)])
async def test_worklink_job_queue_result_reports_controller_credit(
    service, tmp_path, lease_env, builder_clock, waited, capped, extension,
):
    relay = LeaseRelay({**lease_env, "MIMIR_HEAVY_LOCK_TIMEOUT": "120"})
    await relay.start()
    occupying = await holder(lease_env)
    try:
        _, reference, _ = await service(environment={**lease_env, **relay.env})
        job = await start_job(reference, tmp_path)
        await until(lambda: relay.queued_since is not None)
        builder_clock.now = waited
        result = await jobs.rpc(reference, "wait", id=job["id"], timeout=0)
        assert result["state"] == "queued"
        assert result["queue_wait_s"] > 0
        assert result["lease_wait_s"] == waited and result["lease_extension_s"] == extension
        assert result["lease_extension_status"] == ("capped" if capped else "available")
        assert f"builder window has been extended by {extension:.1f}s" in result["queue_notice"]
        assert ("capped at 120.0s" in result["queue_notice"]) is capped
    finally:
        await relay.close()
        occupying.stdin.close()
        await occupying.wait()


async def test_worklink_job_queue_credit_auth_and_mutation(monkeypatch):
    async def assert_refused():
        relay = LeaseRelay({})
        relay.total = 100
        await relay.start()
        try:
            assert (await lease_wait.credit_status(relay.env))["lease_extension_s"] == 100
            result = await lease_wait.credit_status({**relay.env, lease_wait.AUTH_ENV: "foreign"})
            assert result["lease_extension_status"] == "unavailable", "foreign session read lease credit"
            assert "refused" in result["queue_notice"]
        finally:
            await relay.close()

    await assert_refused()
    monkeypatch.setattr(LeaseRelay, "_accept", mutant(
        LeaseRelay._accept, 'if not hmac.compare_digest(request["auth"], self.token):', "if False:"))
    with pytest.raises(AssertionError, match="foreign session read lease credit"):
        await assert_refused()


async def test_small_lease_token_gets_no_credit_reply():
    relay = LeaseRelay({})
    relay.total = 100
    await relay.start()
    try:
        reader, writer = await asyncio.open_unix_connection(relay.path)
        try:
            writer.write(json.dumps({"auth": relay.small_token, "op": "credit"}).encode() + b"\n")
            await writer.drain()
            assert await asyncio.wait_for(reader.readline(), 5) == b""
        finally:
            writer.close()
            await writer.wait_closed()
        assert (await lease_wait.credit_status(relay.env))["lease_extension_s"] == 100
    finally:
        await relay.close()


async def test_credit_status_without_relay():
    assert await lease_wait.credit_status({}) == {
        "lease_extension_status": "unavailable", "lease_extension_s": 0,
        "queue_notice": "No controller lease credit is available for this session.",
    }


@pytest.mark.parametrize("reply", [b"not JSON\n", b"[10,11,60]\n"])
async def test_credit_status_refuses_malformed_relay_reply(monkeypatch, reply):
    reader = asyncio.StreamReader()
    reader.feed_data(reply)
    reader.feed_eof()
    writer = Mock(drain=AsyncMock(), wait_closed=AsyncMock())
    connect = AsyncMock(return_value=(reader, writer))
    monkeypatch.setattr(lease_wait.asyncio, "open_unix_connection", connect)

    result = await lease_wait.credit_status({lease_wait.SOCKET_ENV: "relay", lease_wait.AUTH_ENV: "own"})
    assert result == {
        "lease_extension_status": "unavailable",
        "queue_notice": "The controller refused or could not report lease credit; "
                        "do not assume this queue time extends the builder window.",
    }
    connect.assert_awaited_once_with("relay", limit=1024)
    writer.write.assert_called_once_with(b'{"auth": "own", "op": "credit"}\n')
    writer.wait_closed.assert_awaited_once()


async def test_worklink_job_wait_never_exceeds_server_bound(tmp_path, monkeypatch):
    # Exercise the wait branch directly: changing bounded_timeout's cap makes
    # this wait exceed the loose outer hang guard, not just a numeric assertion.
    monkeypatch.setattr(job_listener, "MAX_WAIT_S", 0.03)
    service = jobs.JobService(policy=[], checkout=tmp_path, logs=tmp_path, environment={}, token="own")
    job = jobs.Job("known", [], tmp_path, "medium", state="running")
    service.jobs[job.identifier] = job
    result = await asyncio.wait_for(service.dispatch(
        {"auth": "own", "op": "wait", "id": "known", "timeout": 999999}), 0.5)
    assert result["state"] == "running" and not job.done.is_set()
    for invalid in (-1, float("inf"), float("nan"), "1", True):
        with pytest.raises(ValueError):
            await service.dispatch({"auth": "own", "op": "wait", "id": "known", "timeout": invalid})


async def check_admission_guard(tmp_path, monkeypatch, guard):
    service = jobs.JobService(policy=[f"{sys.executable} *"], checkout=tmp_path, logs=tmp_path,
                              environment={}, token="own")
    monkeypatch.setattr(service, "run", AsyncMock())
    argv, cwd, tier = [sys.executable, "-c", "print('ok')"], str(tmp_path), "medium"
    configured_step = None
    if guard == "allowlist":
        service.policy = ["git *"]
    elif guard == "recursive":
        service.policy, argv = ["worklink-job *"], ["worklink-job", "start", "--", "bad"]
    elif guard == "tier":
        tier = "unknown"
        configured_step = {"argv": argv, "tier": tier, "environment": {},
                           "selector_routing": {"name": "test", "selector_prefixes": (), "selector_suffixes": ()}}
    elif guard == "ordinary_small":
        tier = "small"
    elif guard == "unrouted_small":
        tier = "small"
        configured_step = {"argv": argv, "tier": tier, "environment": {}}
    elif guard == "directory":
        cwd = str(tmp_path.parent)
    elif guard == "arguments":
        argv = [sys.executable, "x" * 32769]
    elif guard == "closed":
        service.stopping = True
    elif guard == "cleanup":
        service.cleanup_error = True
    elif guard == "capacity":
        service.jobs = {str(i): None for i in range(jobs.MAX_JOBS)}
    elif guard == "auth":
        with pytest.raises(ValueError):
            await service.dispatch({"auth": "foreign", "op": "active"})
        return
    try:
        with pytest.raises(ValueError):
            service.start(argv, cwd, tier, configured_step=configured_step)
    finally:
        # Mutants that admit a command use the harmless coroutine above.
        tasks = [job.task for job in service.jobs.values() if job is not None]
        await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.parametrize("guard", [
    "allowlist", "recursive", "tier", "ordinary_small", "unrouted_small", "directory",
    "arguments", "closed", "cleanup", "capacity", "auth",
])
async def test_worklink_job_admission_security_guards(tmp_path, monkeypatch, guard):
    await check_admission_guard(tmp_path, monkeypatch, guard)


def mutant(function, before, after):
    """Compile one changed production guard without writing another checkout.

    The exact same acceptance assertion must fail under the permissive mutation.
    monkeypatch restores the original function after each test.
    """
    source = textwrap.dedent(inspect.getsource(function))
    assert source.count(before) == 1, before
    namespace = dict(function.__globals__)
    exec(compile(source.replace(before, after), "<worklink-job-security-mutant>", "exec"), namespace)
    return namespace[function.__name__]


@pytest.mark.parametrize("before,after", [
    ("async with self.listener_lock:", "if True:"),
    ("if pid == payload_pid:", "if False:"),
    ("identity is None or ", "identity is not None and "),
    (" or [pid, identity[1]] in infrastructure", ""),
    ("[pid, identity[1]] in infrastructure", "pid in [item[0] for item in infrastructure]"),
    (" + [witness for _, witness in _LOCAL_BROKERS]", ""),
])
async def test_worklink_job_reap_ownership_mutations_killed(tmp_path, monkeypatch, before, after):
    service = jobs.JobService(policy=[], checkout=tmp_path, logs=tmp_path, environment={}, token="own")
    service.infrastructure[:] = [[102, 12], [104, 14]]
    monkeypatch.setattr(jobs, "_LOCAL_BROKERS", [(Mock(), [103, 13])])

    def read_children():
        # 101 is the payload; 102 and 103 are the listener and broker. 104 is
        # an adopted child with a reused PID, and 105 vanished after enumeration.
        assert service.listener_lock.locked()
        return "101 102 103 104 105"

    monkeypatch.setattr(jobs, "Path", lambda _: SimpleNamespace(read_text=read_children))
    identities = {101: (1, 11, "Z"), 102: (1, 12, "Z"), 103: (1, 13, "Z"), 104: (1, 24, "Z")}
    monkeypatch.setattr(jobs, "_process", identities.get)
    waitpid = Mock()
    monkeypatch.setattr(os, "waitpid", waitpid)

    async def check():
        waitpid.reset_mock()
        await service.reap_adopted_children(101)
        assert waitpid.call_args_list == [call(104, os.WNOHANG)]

    await check()
    monkeypatch.setattr(jobs.JobService, "reap_adopted_children", mutant(
        jobs.JobService.reap_adopted_children, before, after))
    with pytest.raises(AssertionError):
        await check()


@pytest.mark.parametrize("before,after", [
    (' and occupied + entry["weight"] <= 2', ""),
    ('position == 1 and ', ""),
])
def test_local_scheduler_bound_mutations_killed(monkeypatch, before, after):
    monkeypatch.setattr(jobs.LocalScheduler, "status", mutant(jobs.LocalScheduler.status, before, after))
    with pytest.raises(AssertionError):
        test_local_scheduler_tiers_capacity_and_fifo()


def test_command_cleanup_exclusion_mutation_killed(monkeypatch):
    monkeypatch.setattr(jobs, "command_descendants", mutant(
        jobs.command_descendants, "if witness not in brokers", "if False",
    ))
    with pytest.raises(AssertionError):
        test_command_cleanup_excludes_only_exact_installed_broker(monkeypatch)


async def test_local_scheduler_tier_guard_mutation_killed(monkeypatch):
    monkeypatch.setattr(jobs.LocalScheduler, "accept", mutant(
        jobs.LocalScheduler.accept, 'tier not in {b"medium\\n", b"large\\n"}', "False",
    ))
    with pytest.raises(AssertionError):
        await check_local_scheduler_tier_guard()


@pytest.mark.parametrize("guard,target,before,after", [
    ("allowlist", "start", "if not command_allowed(self.policy, argv):", "if False:"),
    ("recursive", "command_allowed", 'if rule.startswith("worklink-job"):', "if False:"),
    ("tier", "start", 'tier == "small" and focused', "focused"),
    ("ordinary_small", "start", 'tier == "small" and focused', 'tier == "small"'),
    ("unrouted_small", "start", ' and configured_step.get("selector_routing") is not None', ""),
    ("directory", "start",
     "if not isinstance(cwd, str) or not Path(cwd).resolve().is_relative_to(self.checkout):", "if False:"),
    ("arguments", "start", "or sum(len(arg.encode()) for arg in argv) > 32768", ""),
    ("closed", "start", "self.stopping or self.cleanup_error", "self.cleanup_error"),
    ("cleanup", "start", "or self.cleanup_error", ""),
    ("capacity", "start", "or len(self.jobs) >= MAX_JOBS", ""),
    ("auth", "dispatch", 'or not hmac.compare_digest(request["auth"], self.token)', ""),
])
async def test_worklink_job_admission_mutations_killed(tmp_path, monkeypatch, guard, target, before, after):
    owner = jobs if target == "command_allowed" else jobs.JobService
    monkeypatch.setattr(owner, target, mutant(getattr(owner, target), before, after))
    # pytest's "DID NOT RAISE" failure is the refusal acceptance test going red.
    with pytest.raises(pytest.fail.Exception):
        await check_admission_guard(tmp_path, monkeypatch, guard)


async def check_cleanup_guard(tmp_path, monkeypatch):
    service = jobs.JobService(policy=[], checkout=tmp_path, logs=tmp_path,
                              environment={"WORKLINK_LEASE_SOCKET": "test", "WORKLINK_LEASE_AUTH": "own"},
                              token="own")
    reader = asyncio.StreamReader()
    reader.feed_data(b"acquired\n")
    reader.feed_eof()
    writer = SimpleNamespace(write=lambda _: None, drain=AsyncMock(), close=lambda: None,
                             wait_closed=AsyncMock())
    output = asyncio.StreamReader()
    output.feed_eof()
    process = SimpleNamespace(returncode=0, stdout=output, wait=AsyncMock(return_value=0))
    monkeypatch.setattr(asyncio, "open_unix_connection", AsyncMock(return_value=(reader, writer)))
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=process))
    monkeypatch.setattr(jobs, "LocalJobSlot", lambda *args: SimpleNamespace(
        acquire=AsyncMock(), close=Mock()))
    monkeypatch.setattr(jobs, "snapshot_descendants", lambda _: [[123, 456]])
    monkeypatch.setattr(jobs, "terminate_descendants", AsyncMock(return_value=[[123, 456]]))
    monkeypatch.setattr(os, "waitpid", lambda *_: (0, 0))
    job = jobs.Job("unit", [sys.executable], tmp_path, "medium")
    await service.run(job)
    assert service.cleanup_error
    assert writer in service.holders
    writer.wait_closed.assert_not_awaited()  # Never release on an unverified tree.
    assert (await service.dispatch({"auth": "own", "op": "active"}))["active"]
    with pytest.raises(RuntimeError, match="unverified"):
        await service.close_jobs()


@pytest.mark.parametrize("delta", [0, 2])
async def test_worklink_job_failed_build_oom(tmp_path, monkeypatch, memory_events, delta):
    from mimir_cultivate import oom

    service = jobs.JobService(policy=["cargo *"], checkout=tmp_path, logs=tmp_path,
                              environment={}, token="own")
    output = asyncio.StreamReader()
    output.feed_eof()
    process = SimpleNamespace(returncode=101, stdout=output, wait=AsyncMock(return_value=101))

    async def spawn(*args, **kwargs):
        memory_events.write_text(f"oom_kill {3 + delta}\n")
        return process

    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    monkeypatch.setattr(jobs, "LocalJobSlot", lambda *args: SimpleNamespace(
        acquire=AsyncMock(), close=Mock()))
    monkeypatch.setattr(jobs, "terminate_descendants", AsyncMock(return_value=[]))
    monkeypatch.setattr(service, "command_descendants", lambda: [])
    monkeypatch.setattr(os, "waitpid", lambda *_: (0, 0))
    job = service.start(["cargo", "build"], str(tmp_path), "medium")
    await job.task
    result = service.result(job)
    assert result["state"] == "done" and result["exit_code"] == 101
    if delta:
        assert job.oom_killed == result["oom_killed"] == delta
        assert result["summary"] == result["diagnostics"] == oom.OOM_DIAGNOSTIC
        assert result["remediation_guidance"] == oom.OOM_REMEDIATION
    else:
        assert "oom_killed" not in result


async def test_worklink_job_unverified_cleanup_retains_lease(tmp_path, monkeypatch):
    await check_cleanup_guard(tmp_path, monkeypatch)


async def test_worklink_job_already_queued_after_cleanup_failure_and_mutation(tmp_path, monkeypatch):
    service = jobs.JobService(policy=[], checkout=tmp_path, logs=tmp_path, environment={}, token="own")
    service.cleanup_error = True
    output = asyncio.StreamReader()
    output.feed_eof()
    spawn = AsyncMock(return_value=SimpleNamespace(returncode=0, stdout=output, wait=AsyncMock(return_value=0)))
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    monkeypatch.setattr(jobs, "LocalJobSlot", lambda *args: SimpleNamespace(
        acquire=AsyncMock(), close=Mock()))
    monkeypatch.setattr(jobs, "snapshot_descendants", lambda _: [])
    monkeypatch.setattr(jobs, "terminate_descendants", AsyncMock(return_value=[]))
    monkeypatch.setattr(os, "waitpid", lambda *_: (0, 0))
    async def check():
        job = jobs.Job("unit", [sys.executable], tmp_path, "medium")
        await service.run(job)
        assert job.exit_code == 1
        spawn.assert_not_awaited()
    await check()
    monkeypatch.setattr(jobs.JobService, "run", mutant(
        jobs.JobService.run, "if self.cleanup_error:", "if False:"))
    with pytest.raises(AssertionError):
        await check()


@pytest.mark.parametrize("method", ["run", "close_jobs"])
async def test_worklink_job_cleanup_mutations_killed(tmp_path, monkeypatch, method):
    original = getattr(jobs.JobService, method)
    monkeypatch.setattr(jobs.JobService, method, mutant(original, "if survivors:", "if False:"))
    with pytest.raises((AssertionError, pytest.fail.Exception)):
        await check_cleanup_guard(tmp_path, monkeypatch)


@pytest.mark.parametrize("target,before,after", [
    ("append", "del job.log[:-LOG_BYTES]", "pass"),
    ("result", "job.log[-TAIL_BYTES:]", "job.log"),
])
def test_worklink_job_log_bound_mutations_killed(tmp_path, monkeypatch, target, before, after):
    def check():
        service = jobs.JobService(policy=[], checkout=tmp_path, logs=tmp_path, environment={}, token="own")
        job = jobs.Job("unit", [], tmp_path, "medium")
        service.append(job, b"x" * (jobs.LOG_BYTES * 2))
        assert len(job.log) <= jobs.LOG_BYTES
        assert (tmp_path / "unit.log").stat().st_size <= jobs.LOG_BYTES
        assert len(service.result(job)["log"].encode()) <= jobs.TAIL_BYTES
    check()
    monkeypatch.setattr(jobs.JobService, target, mutant(getattr(jobs.JobService, target), before, after))
    with pytest.raises(AssertionError):
        check()


async def test_worklink_job_wait_bound_mutation_killed(tmp_path, monkeypatch):
    await test_worklink_job_wait_never_exceeds_server_bound(tmp_path, monkeypatch)
    monkeypatch.setattr(jobs, "bounded_timeout", mutant(
        jobs.bounded_timeout, "float(min(value, MAX_WAIT_S))", "float(value)"))
    with pytest.raises(TimeoutError):
        await test_worklink_job_wait_never_exceeds_server_bound(tmp_path, monkeypatch)


def test_worklink_job_log_symlink_refused_and_mutation_killed(tmp_path, monkeypatch):
    outside = tmp_path / "private-output"
    outside.write_text("preserve")
    (tmp_path / "unit.log").symlink_to(outside)
    service = jobs.JobService(policy=[], checkout=tmp_path, logs=tmp_path, environment={}, token="own")
    job = jobs.Job("unit", [], tmp_path, "medium")
    def check():
        with pytest.raises(OSError):
            service.append(job, b"overwrite")
        assert outside.read_text() == "preserve"
    check()
    monkeypatch.setattr(jobs.JobService, "append", mutant(
        jobs.JobService.append, " | os.O_NOFOLLOW", ""))
    with pytest.raises(pytest.fail.Exception):
        check()


async def test_worklink_job_subreaper_failure_and_mutation_killed(tmp_path, monkeypatch):
    import ctypes
    monkeypatch.setattr(ctypes, "CDLL", lambda *a, **kw: SimpleNamespace(prctl=lambda *a: -1))
    config = dict(policy=[], checkout=str(tmp_path), logs=str(tmp_path), environment={},
                  reference={"auth": "own", "socket": "@unit", "finished": str(tmp_path / "closed.json")},
                  deadline_ms=0, local_key="unit")
    async def check():
        with pytest.raises(RuntimeError, match="subreaper"):
            await jobs.serve(config)
    await check()
    # The mutant must not alter the test process's signal handlers or bind a
    # real socket; it runs no jobs and reaches its immediate expired deadline.
    monkeypatch.setattr(asyncio.get_running_loop(), "add_signal_handler", lambda *a: None)
    monkeypatch.setattr(asyncio, "start_unix_server", AsyncMock(return_value=SimpleNamespace(
        close=lambda: None, wait_closed=AsyncMock())))
    monkeypatch.setattr(jobs, "serve", mutant(
        jobs.serve, "if ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0) != 0:", "if False:"))
    with pytest.raises(pytest.fail.Exception):
        await check()


@pytest.mark.parametrize("witness", ["missing", "malformed"])
async def test_worklink_job_dead_service_requires_cleanup_witness_and_mutation(tmp_path, monkeypatch, witness):
    from mimir_cultivate.worklink import daemon_service
    controller = tmp_path / "controller.json"
    reference_path = jobs.reference_path(controller, "ses_unit")
    reference = {"pid": 123, "ticks": 456, "finished": str(tmp_path / "closed.json")}
    def read(path, **kwargs):
        if path == reference_path:
            return reference
        if witness == "missing":
            raise FileNotFoundError
        return {"closed": False}
    monkeypatch.setattr(daemon_service, "read_json", read)
    monkeypatch.setattr(jobs, "_alive", lambda _: False)
    async def check():
        with pytest.raises(RuntimeError, match="cleanup unverified"):
            await jobs.session_jobs(controller, "ses_unit")
    await check()
    before = ('raise RuntimeError("session job cleanup unverified: jobs channel has no closed marker") from None'
              if witness == "missing" else
              'if not isinstance(ended, dict) or set(ended) != {"closed"} or ended["closed"] is not True:')
    after = "return" if witness == "missing" else "if False:"
    monkeypatch.setattr(jobs, "_require_closed_marker", mutant(jobs._require_closed_marker, before, after))
    with pytest.raises(pytest.fail.Exception):
        await check()


async def test_worklink_job_log_is_private_bounded_and_tail_limited(service, tmp_path):
    sid, reference, _ = await service()
    result = await done(reference, (await start_job(reference, tmp_path,
        "print('x' * 600000); print('last line')"))["id"])
    assert result["exit_code"] == 0
    assert len(result["log"].encode()) <= jobs.TAIL_BYTES
    log = await jobs.rpc(reference, "log", id=result["id"], tail=1)
    assert log["log"] == "last line"
    assert (await jobs.rpc(reference, "log", id=result["id"], tail=0))["log"] == ""
    path = tmp_path / "home" / (sid + ".jobs") / (result["id"] + ".log")
    assert path.stat().st_size <= jobs.LOG_BYTES
    assert path.stat().st_mode & 0o777 == 0o600
    assert path.parent.stat().st_mode & 0o777 == 0o700
    for invalid in (-1, 1001, True, "10"):
        with pytest.raises(ValueError):
            await jobs.rpc(reference, "log", id=result["id"], tail=invalid)


async def test_worklink_job_nested_installed_heavy_helper_does_not_deadlock(
    service, tmp_path, lease_env,
):
    relay = LeaseRelay(lease_env)
    await relay.start()
    # This is the exact .sh asset installed by executor.sh, not modified checkout
    # code or a helper invented by the test.
    nested = Path(__file__).resolve().parents[3] / "scripts/heavy_run.sh"
    try:
        _, reference, _ = await service(policy=["sh *"], environment={**lease_env, **relay.env})
        job = await jobs.rpc(reference, "start", argv=[
            "sh", str(nested), sys.executable, "-c",
            "import os; print(os.environ['MIMIR_HEAVY_LOCK_HELD'])",
        ], cwd=str(tmp_path), tier="large")
        result = await done(reference, job["id"])
        assert result["exit_code"] == 0 and result["log"] == "1"
    finally:
        await relay.close()


@pytest.mark.parametrize("ending", ["cancel", "session", "deadline"])
async def test_worklink_job_ending_kills_escaped_descendant_and_releases_lease(
    service, tmp_path, lease_env, service_clock, ending,
):
    relay = LeaseRelay(lease_env)
    await relay.start()
    child = tmp_path / "child.json"
    sid, reference, _ = await service(environment={**lease_env, **relay.env}, deadline_s=60)
    # A double-forked setsid child exercises the service's subreaper, not just
    # the command's process group.
    code = (
        "import os,time,json; "
        f"p={str(child)!r}; "
        "\nif os.fork() == 0:\n"
        " os.setsid()\n"
        " if os.fork() == 0:\n"
        "  fields=open('/proc/self/stat').read().split(') ')[1].split()\n"
        "  open(p,'w').write(json.dumps([os.getpid(),int(fields[19])]))\n"
        "  time.sleep(60)\n"
        " os._exit(0)\n"
        "time.sleep(60)\n"
    )
    witness = None
    try:
        job = await start_job(reference, tmp_path, code)
        try:
            await until(lambda: child.exists() and child.stat().st_size > 0)
        except TimeoutError:
            pytest.fail("escaped descendant witness startup: child.json was not written within 8 s")
        witness = json.loads(child.read_text())
        assert _alive(witness)
        if ending == "cancel":
            result = await jobs.rpc(reference, "cancel", id=job["id"])
            assert result["state"] == "done" and result["exit_code"] == 130
        elif ending == "session":
            await jobs.session_jobs(tmp_path / "controller.json", sid, close=True)
        else:
            # The real wait_for deadline is already scheduled. Move its clock
            # past expiry only after the double-forked witness is known alive.
            service_clock.touch()
            try:
                await until(lambda: not _alive([reference["pid"], reference["ticks"]]))
            except TimeoutError:
                assert not _alive(witness), "escaped descendant survived service deadline expiry"
                pytest.fail("job service did not exit after deadline expiry")
        assert not _alive(witness)
        # A fresh large holder proves BOTH slots were freed, not just telemetry.
        next_holder = await asyncio.wait_for(holder(lease_env), 8)
        next_holder.stdin.close()
        await next_holder.wait()
    finally:
        if witness is not None and _alive(witness):
            _signal(witness, 9)
        await relay.close()


async def test_worklink_job_missing_or_refused_relay_never_executes(service, tmp_path, lease_env):
    for environment in (lease_env, {**lease_env, "WORKLINK_LEASE_SOCKET": str(tmp_path / "absent"),
                                    "WORKLINK_LEASE_AUTH": "bad"}):
        _, reference, _ = await service(environment=environment)
        result = await done(reference, (await start_job(
            reference, tmp_path, "print('must not run')"))["id"])
        assert result["exit_code"] == 1
        assert "must not run" not in result["log"]
    relay = LeaseRelay(lease_env)
    await relay.start()
    try:
        _, reference, _ = await service(environment={**lease_env, **relay.env, "WORKLINK_LEASE_AUTH": "bad"})
        result = await done(reference, (await start_job(reference, tmp_path, "print('must not run')"))["id"])
        assert result["exit_code"] == 1 and "must not run" not in result["log"]
        assert relay.wait_s == 0
    finally:
        await relay.close()


async def test_worklink_job_controller_quiescence_and_cleanup(tmp_path, monkeypatch, scheduler_key):
    monkeypatch.setattr(jobs, "local_job_key", lambda environment=None: scheduler_key)
    home = tmp_path / "private"
    home.mkdir(mode=0o700)
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        controller = await SessionController.create(
            client, tmp_path / "controller.json",
            request=SessionRequest("leaf", {"providerID": "unit", "id": "unit"}, "build",
                                   (f"{sys.executable} *",)),
            issue_id=2243, attempt=1, generation="unit", checkout=tmp_path,
            environment={"PATH": os.environ["PATH"], "HOME": str(home)}, timeout_s=60,
        )
        sid = controller.record.opencode_session_id
        reference = read_json(jobs.reference_path(controller.path, sid), uid=os.geteuid(), mode=0o600)
        marker = tmp_path / "started"
        try:
            job = await start_job(reference, tmp_path, f"from pathlib import Path; import time; Path({str(marker)!r}).touch(); time.sleep(60)")
            await until(marker.exists)
            daemon.finish(sid)
            assert (await controller.observe()).execution_state == "started"
            recovered = SessionController.recover(client, controller.path, generation="unit", checkout=tmp_path)
            with pytest.raises(RuntimeError, match="retained_running_jobs"):
                await recovered.quiescence()
            assert await recovered.cancel(timeout_s=2), recovered.record.cleanup_error
            assert not _alive([reference["pid"], reference["ticks"]])
            assert (await recovered.observe()).execution_state == "succeeded"
            await recovered.release()
            assert not jobs.reference_path(controller.path, sid).exists()
            assert (await recovered.observe()).execution_state == "succeeded"
        finally:
            await jobs.session_jobs(controller.path, sid, close=True)


async def test_worklink_job_uses_session_rustup_and_cargo_home(tmp_path, monkeypatch, scheduler_key):
    monkeypatch.setattr(jobs, "local_job_key", lambda environment=None: scheduler_key)
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE", raising=False)
    home = tmp_path / "private"
    home.mkdir(mode=0o700)
    homes = {"RUSTUP_HOME": "/opt/rustup", "CARGO_HOME": "/var/cache/mimir-cargo"}
    environment = session_environment(homes, home=home, git_settings=(), credentials={})
    path = tmp_path / "controller.json"
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        controller = await SessionController.create(
            client, path,
            request=SessionRequest("leaf", {"providerID": "unit", "id": "unit"}, "build",
                                   (f"{sys.executable} *",)),
            issue_id=2430, attempt=1, generation="unit", checkout=tmp_path,
            environment=environment, timeout_s=60,
        )
        sid = controller.record.opencode_session_id
        reference = read_json(jobs.reference_path(path, sid), uid=os.geteuid(), mode=0o600)
        try:
            expected = {**homes, "HOME": str(home), "RUSTUP_AUTO_INSTALL": "0"}
            assert {key: daemon.sessions[sid].environment[key] for key in expected} == expected
            code = (
                "import json, os; "
                f"print(json.dumps({{key: os.environ[key] for key in {list(expected)!r}}}))"
            )
            job = await start_job(reference, tmp_path, code, env={
                "RUSTUP_HOME": "/checkout/rustup", "CARGO_HOME": "/checkout/cargo",
            })
            result = await done(reference, job["id"])
            assert result["exit_code"] == 0, result["log"]
            assert json.loads(result["log"]) == expected
        finally:
            await jobs.session_jobs(path, sid, close=True)


@pytest.fixture
async def watchdog_controller(tmp_path, monkeypatch, scheduler_key):
    from mimir_cultivate.worklink import daemon_sessions

    home = tmp_path / "private"
    home.mkdir(mode=0o700)
    # Whole seconds make the millisecond-boundary assertions deterministic.
    clock = [int(time.time())]
    monkeypatch.setattr(daemon_sessions, "time", SimpleNamespace(time=lambda: clock[0]))
    monkeypatch.setattr(jobs, "local_job_key", lambda environment=None: scheduler_key)
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        controller = await SessionController.create(
            client, tmp_path / "controller.json",
            request=SessionRequest("leaf", {"providerID": "unit", "id": "unit"}, "build",
                                   (f"{sys.executable} *",)),
            issue_id=2310, attempt=1, generation="unit", checkout=tmp_path,
            environment={"PATH": os.environ["PATH"], "HOME": str(home)}, timeout_s=3600,
        )
        try:
            yield controller, daemon, clock
        finally:
            await jobs.session_jobs(controller.path, controller.record.opencode_session_id, close=True)


async def test_worklink_job_long_wait_survives_idle_checks_and_is_reaped_at_session_close(
    long_waits_entered, watchdog_controller, tmp_path, scheduler_key,
):
    from mimir_cultivate.worklink.daemon_sessions import SESSION_ADMISSION_GRACE_MS
    from mimir_cultivate.worklink.job_watchdog import IDLE_WINDOW_MS

    controller, daemon, clock = watchdog_controller
    sid = controller.record.opencode_session_id
    reference = jobs._job_reference(controller.path, sid)
    listener = (await jobs._rpc({**reference, "socket": reference["host_socket"]}, "recover"))["listener"][0]
    environment = daemon.sessions[sid].environment
    prompt = next(body["text"] for method, path, _, body in daemon.requests
                  if method == "POST" and path.endswith("/prompt"))
    assert "foreground shell call" in prompt and "`timeout` set to 625000 milliseconds" in prompt
    slot = jobs.LocalJobSlot(scheduler_key, "large")
    process = None
    marker = tmp_path / "queued-job-ran"
    try:
        assert slot.poll()
        job = await start_job(reference, tmp_path, f"from pathlib import Path; Path({str(marker)!r}).touch()")
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-I", "-m", "mimir_cultivate.worklink.jobs", "wait", job["id"],
            cwd=tmp_path, env={**os.environ, **environment, jobs.SHELL_TIMEOUT_ENV: "625000"},
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        await long_waits_entered(job["id"], 1)
        identity = _process(process.pid)
        assert identity is not None
        daemon.finish(sid)
        messages = list(daemon.sessions[sid].messages)
        for _ in range(2):
            clock[0] += max(SESSION_ADMISSION_GRACE_MS, IDLE_WINDOW_MS) // 1000 + 1
            outcome = await controller.observe()
            assert outcome.execution_state == "started" and outcome.error is None
            assert not outcome.output_overflow and controller.record.job_down_since_ms == 0
            assert process.returncode is None
        assert daemon.sessions[sid].messages == messages
        assert await controller.cancel(timeout_s=5), controller.record.cleanup_error
        await asyncio.wait_for(process.communicate(), 8)
        assert not _alive([process.pid, identity[1]])
        assert not _alive([reference["pid"], reference["ticks"]])
        assert not _alive(listener)
        assert not marker.exists()
        jobs.require_jobs_closed(controller.path, sid)
    finally:
        if process is not None and process.returncode is None:
            process.kill()
            await process.communicate()
        await jobs.session_jobs(controller.path, sid, close=True)
        slot.close()


async def test_worklink_job_watchdog_does_not_arm_on_healthy_service(watchdog_controller):
    from mimir_cultivate.worklink.job_watchdog import IDLE_WINDOW_MS

    controller, daemon, clock = watchdog_controller
    sid = controller.record.opencode_session_id
    messages = list(daemon.sessions[sid].messages)
    for _ in range(3):
        outcome = await controller.observe()
        assert outcome.execution_state == "started" and outcome.error is None
        assert controller.record.job_down_since_ms == 0
        assert controller.record.job_progress_at_ms == 0
        assert controller.record.job_service_failure is None
        assert daemon.sessions[sid].active
        clock[0] += IDLE_WINDOW_MS // 1000 + 1
    assert daemon.sessions[sid].messages == messages
    assert not any(path.endswith("/interrupt") for _, path, _, _ in daemon.requests)


async def test_worklink_job_watchdog_tool_only_progress_then_expiry(watchdog_controller, monkeypatch):
    from mimir_cultivate.worklink.job_watchdog import IDLE_WINDOW_MS

    controller, daemon, clock = watchdog_controller
    sid = controller.record.opencode_session_id
    session_jobs = jobs.session_jobs

    async def unavailable(*args, close=False, **kwargs):
        if close:
            return await session_jobs(*args, close=True, **kwargs)
        raise jobs.JobServiceUnavailable("fixture transport unavailable")

    monkeypatch.setattr(jobs, "session_jobs", unavailable)
    assert (await controller.observe()).error is None
    edits = controller.record.job_edit_signature
    logs = controller.record.job_log_signature
    down_since = controller.record.job_down_since_ms
    assert down_since == clock[0] * 1000
    assert edits and logs
    for index in range(3):
        previous = controller.record.job_progress_signature
        clock[0] += IDLE_WINDOW_MS // 1000 - 1
        daemon.activity(sid, clock[0] * 1000)
        daemon.sessions[sid].messages[-1]["content"].append({
            "type": "tool", "id": f"owned-read-{index}", "name": "read",
            "state": {"status": "running", "input": {}, "metadata": {}},
            "time": {"created": clock[0] * 1000},
        })
        outcome = await controller.observe()
        assert outcome.execution_state == "started" and outcome.error is None
        assert controller.record.job_progress_at_ms == clock[0] * 1000
        assert controller.record.job_progress_signature != previous
        assert controller.record.job_down_since_ms == down_since
        # Neither checkout edits nor owned job logs can mask ignored tools.
        assert controller.record.job_edit_signature == edits
        assert controller.record.job_log_signature == logs
    latest = controller.record.job_progress_at_ms
    clock[0] += IDLE_WINDOW_MS // 1000 - 1
    assert (await controller.observe()).error is None
    assert controller.record.job_progress_at_ms == latest
    clock[0] += 2
    outcome = await controller.observe()
    assert outcome.error.type == "job_service_idle"
    assert outcome.execution_state == "incomplete"
    assert not daemon.sessions[sid].active


async def test_worklink_job_watchdog_recovery_restarts_outage_window(watchdog_controller, monkeypatch):
    from mimir_cultivate.worklink.job_watchdog import IDLE_WINDOW_MS

    controller, daemon, clock = watchdog_controller
    session_jobs = jobs.session_jobs
    down = True

    async def service_health(*args, close=False, **kwargs):
        if down and not close:
            raise jobs.JobServiceUnavailable("fixture transport unavailable")
        return await session_jobs(*args, close=close, **kwargs)

    monkeypatch.setattr(jobs, "session_jobs", service_health)
    assert (await controller.observe()).error is None
    first_outage = controller.record.job_progress_at_ms
    assert first_outage == clock[0] * 1000
    clock[0] += IDLE_WINDOW_MS // 1000 - 1
    assert (await controller.observe()).error is None
    assert controller.record.job_progress_at_ms == first_outage
    down = False
    assert (await controller.observe()).error is None
    assert controller.record.job_down_since_ms == 0
    assert controller.record.job_progress_at_ms == 0
    assert controller.record.job_progress_signature == ""
    assert controller.record.job_edit_signature == ""
    assert controller.record.job_log_signature == ""
    controller = SessionController.recover(
        controller.client, controller.path, generation="unit", checkout=Path(controller.record.checkout_path))
    assert controller.record.job_down_since_ms == 0
    assert controller.record.job_progress_at_ms == 0
    # The second outage begins beyond the ORIGINAL expiry, without any new
    # tool, log or checkout progress. Recovery alone must grant a fresh window.
    clock[0] += 2
    down = True
    outcome = await controller.observe()
    assert outcome.execution_state == "started" and outcome.error is None
    second_outage = clock[0] * 1000
    assert second_outage - first_outage > IDLE_WINDOW_MS
    assert controller.record.job_down_since_ms == second_outage
    assert controller.record.job_progress_at_ms == second_outage
    clock[0] += IDLE_WINDOW_MS // 1000 - 1
    assert (await controller.observe()).error is None
    assert controller.record.job_progress_at_ms == second_outage
    clock[0] += 2
    outcome = await controller.observe()
    assert outcome.error.type == "job_service_idle"
    assert not daemon.sessions[controller.record.opencode_session_id].active


@pytest.mark.parametrize("clean", [True, False, "downstream"])
async def test_worklink_job_dead_service_watchdog_progress_and_recovery(tmp_path, monkeypatch, clean):
    from mimir_cultivate.worklink import daemon_sessions, job_watchdog
    home = tmp_path / "private"
    home.mkdir(mode=0o700)
    clock = [time.time()]
    monkeypatch.setattr(daemon_sessions, "time", SimpleNamespace(time=lambda: clock[0]))
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        controller = await SessionController.create(
            client, tmp_path / "controller.json",
            request=SessionRequest("leaf", {"providerID": "unit", "id": "unit"}, "build",
                                   (f"{sys.executable} *",)),
            issue_id=2310, attempt=1, generation="unit", checkout=tmp_path,
            environment={"PATH": os.environ["PATH"], "HOME": str(home), **({
                "WORKLINK_LEASE_SOCKET": "missing-relay-" + os.urandom(8).hex(),
                "WORKLINK_LEASE_AUTH": "private",
            } if clean == "downstream" else {})}, timeout_s=3600,
        )
        sid = controller.record.opencode_session_id
        reference = read_json(jobs.reference_path(controller.path, sid), uid=os.geteuid(), mode=0o600)
        host = {**reference, "socket": reference["host_socket"]}
        listener = (await jobs._rpc(host, "recover"))["listener"][0]
        try:
            if clean is True:
                await jobs.session_jobs(controller.path, sid, close=True)
            elif clean == "downstream":
                failed_job = await start_job(reference, tmp_path)
                assert (await done(reference, failed_job["id"]))["exit_code"] == 1
            else:
                witness = [reference["pid"], reference["ticks"]]
                _signal(witness, 9)
                await until(lambda: not _alive(witness))
            assert (await controller.observe()).execution_state == "started"
            first = controller.record.job_progress_at_ms
            clock[0] += 299
            assert (await controller.observe()).execution_state == "started"
            assert controller.record.job_progress_at_ms == first
            # An edit and actual tool activity each buy a fresh window.
            work = tmp_path / "keep.py"
            work.write_text("work = 'preserved'\n")
            await controller.observe()
            assert controller.record.job_progress_at_ms > first
            clock[0] += 299
            daemon.activity(sid, clock[0] * 1000)
            # Empty/narration-only messages are not tool activity.
            previous = controller.record.job_progress_at_ms
            await controller.observe()
            assert controller.record.job_progress_at_ms == previous
            daemon.sessions[sid].messages[-1]["content"].append({
                "type": "tool", "id": "owned-read", "name": "read",
                "state": {"status": "running", "input": {}, "metadata": {}},
                "time": {"created": clock[0] * 1000},
            })
            await controller.observe()
            clock[0] += 299
            # Output from a previously admitted job is progress too, even if
            # its host died and it has not edited the checkout.
            (Path(reference["finished"]).parent / ("b" * 32 + ".log")).write_text("job output\n")
            await controller.observe()
            latest = controller.record.job_progress_at_ms
            # Fresh observer processes must not reset the durable idle clock.
            controller = SessionController.recover(client, controller.path, generation="unit", checkout=tmp_path)
            clock[0] += (job_watchdog.IDLE_WINDOW_MS - 1) / 1000
            assert (await controller.observe()).execution_state == "started"
            assert controller.record.job_progress_at_ms == latest
            # A failed/oversized scan must not manufacture another idle window.
            monkeypatch.setattr(job_watchdog, "edit_fingerprint", lambda *args: "")
            clock[0] += .002
            outcome = await controller.observe()
            assert outcome.execution_state == "incomplete"
            assert outcome.error.type == "job_service_idle"
            assert "300s" in outcome.error.message and "Job service down" in outcome.error.message
            assert outcome.cancellation_state == ("verified" if clean else "unverified")
            assert work.read_text() == "work = 'preserved'\n"
            assert controller.path.exists()
            assert controller.record.deadline_at_ms > clock[0] * 1000
            controller = SessionController.recover(client, controller.path, generation="unit", checkout=tmp_path)
            assert (await controller.observe()).error == outcome.error
        finally:
            _signal(listener, 9)
            if _alive([reference["pid"], reference["ticks"]]):
                await jobs.session_jobs(controller.path, sid, close=True)


async def test_worklink_job_watchdog_mutation_killed(tmp_path, monkeypatch):
    monkeypatch.setattr(SessionController, "_job_service_watchdog", mutant(
        SessionController._job_service_watchdog,
        "elif now - self.record.job_progress_at_ms >= IDLE_WINDOW_MS:", "elif False:",
        # Imports in the function supply its dependencies, as in production.
    ))
    with pytest.raises(AssertionError):
        await test_worklink_job_dead_service_watchdog_progress_and_recovery(tmp_path, monkeypatch, True)


async def test_worklink_job_retained_quiescence_mutation_killed(tmp_path, monkeypatch, scheduler_key):
    monkeypatch.setattr(SessionController, "quiescence", mutant(
        SessionController.quiescence,
        "if await session_jobs(self.path, self.record.opencode_session_id):", "if False:"))
    with pytest.raises(pytest.fail.Exception):
        await test_worklink_job_controller_quiescence_and_cleanup(tmp_path, monkeypatch, scheduler_key)


def test_worklink_job_builtin_permission_does_not_mutate_payload_policy():
    request = SessionRequest("leaf", {"providerID": "unit", "id": "unit"}, "build", ("git *",))
    assert {"action": "shell", "resource": "worklink-job *", "effect": "allow"} in session_permissions(
        request, jobs_enabled=True)
    assert request.shell_allowlist == ("git *",)


@pytest.mark.parametrize("pattern", ["git *", "./tools/verify --lane ratchet", "uv run *", "x?z *"])
@pytest.mark.parametrize("argv", [
    ["git"], ["git", "status"], ["git", "log", "quoted text"],
    ["./tools/verify", "--lane", "ratchet"], ["uv", "run", "pytest", "-k", "a or b"], ["xyz", "foo"],
])
def test_worklink_job_matcher_agrees_with_backend(pattern, argv):
    from mimir_cultivate.worklink.backends.registry import _opencode_pattern_matches
    assert jobs.command_allowed([pattern], argv) == _opencode_pattern_matches(pattern, shlex.join(argv))


def test_worklink_job_install_and_order_guidance():
    root = Path(__file__).resolve().parents[1] / "mimir_cultivate"
    wrapper = (root / "docker/pytest_guard/worklink-job").read_text()
    assert "python -I -m mimir_cultivate.worklink.jobs" in wrapper
    install = (root / "docker/executor.sh").read_text()
    assert '"worklink-job"' in install
    assert install.count("install_pytest_guard\n") == 2  # wheel and source installs
    assert "chown -R root:root /opt/mimir-worklink" in install
    template = (root / "prompt_templates/worklink-order.md").read_text()
    for text in ("worklink-job start", "worklink-job wait", "queued", "not a failure",
                 "MIMIR_HEAVY_LOCK_HELD", "Focused local tests still run directly"):
        assert text in template
