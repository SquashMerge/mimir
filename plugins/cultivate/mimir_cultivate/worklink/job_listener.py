"""Disposable session RPC listener; authority and jobs stay in the lifetime host."""
from __future__ import annotations

import asyncio
from collections.abc import Coroutine
from contextlib import suppress
import json
import math
from pathlib import Path
import signal
import sys
from typing import TypeVar


SHORT_WAIT_S = 60.0
MAX_WAIT_S = 600.0
RPC_CONNECT_TIMEOUT_S = 3
RPC_REPLY_GRACE_S = 5


def bounded_timeout(value: object) -> float:
    if (type(value) not in {int, float} or value < 0
            or (type(value) is float and not math.isfinite(value))):
        raise ValueError("invalid wait timeout")
    return float(min(value, MAX_WAIT_S))


def reply_timeout(request: object) -> float:
    if isinstance(request, dict) and request.get("op") == "wait":
        try:
            return bounded_timeout(request.get("timeout", SHORT_WAIT_S)) + RPC_REPLY_GRACE_S
        except ValueError:
            pass  # Give the host time to refuse a malformed request.
    return SHORT_WAIT_S + RPC_REPLY_GRACE_S


_Reply = TypeVar("_Reply")


async def reply_while_connected(
    reader: asyncio.StreamReader, reply: Coroutine[object, object, _Reply],
) -> _Reply | None:
    """Retire an in-flight reply as soon as the caller disconnects."""
    response = asyncio.create_task(reply)
    disconnected = asyncio.create_task(reader.read(1))
    try:
        done, _ = await asyncio.wait((response, disconnected), return_when=asyncio.FIRST_COMPLETED)
        return response.result() if response in done else None
    finally:
        response.cancel()
        disconnected.cancel()
        await asyncio.gather(response, disconnected, return_exceptions=True)


class Listener:
    def __init__(self, reference: dict, infrastructure: list[list[int]],
                 lock: asyncio.Lock) -> None:
        self.reference = reference
        self.infrastructure = infrastructure
        self.process = None
        self.lock = lock
        self.closed = False

    async def recover(self) -> None:
        from .jobs import JobServiceUnavailable, failure_cause

        async with self.lock:
            if self.closed:
                raise JobServiceUnavailable("ListenerRestartRefused: session host is closing")
            try:
                await self._recover()
            except (OSError, RuntimeError, TimeoutError) as exc:
                await self.close()
                raise JobServiceUnavailable(
                    f"ListenerRestartFailed: {failure_cause(exc)}; installed listener restart failed") from None

    async def retire(self) -> None:
        async with self.lock:
            self.closed = True
            await self.close()

    async def _recover(self) -> None:
        from .daemon_processes import _process
        from .jobs import _rpc

        if self.process is not None and self.process.returncode is None:
            try:
                async with asyncio.timeout(1):
                    await _rpc(self.reference, "active")
                return
            except (OSError, ValueError, RuntimeError, TimeoutError):
                await self.close()
        # Installed entry point only, with immutable session addresses on
        # stdin. Client recovery cannot supply policy/env/cwd or a program.
        self.process = await asyncio.create_subprocess_exec(
            sys.executable, "-I", str(Path(__file__).resolve()),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL, env={"PATH": "/usr/bin:/bin"},
            cwd="/", start_new_session=True,
        )
        identity = _process(self.process.pid)
        if identity is None:
            raise RuntimeError("session listener exited during startup")
        self.infrastructure[:] = [[self.process.pid, identity[1]]]
        self.process.stdin.write(json.dumps({
            key: self.reference[key] for key in ("socket", "host_socket")
        }).encode() + b"\n")
        await self.process.stdin.drain()
        self.process.stdin.close()
        if await asyncio.wait_for(self.process.stdout.readline(), 3) != b"ready\n":
            await self.close()
            raise RuntimeError("session listener restart failed")

    async def close(self) -> None:
        if self.process is not None:
            if self.process.returncode is None:
                self.process.terminate()
                try:
                    await asyncio.wait_for(self.process.wait(), 1)
                except TimeoutError:
                    self.process.kill()
            await self.process.wait()
        self.infrastructure.clear()


async def serve(reference: dict) -> None:
    stop = asyncio.Event()
    handlers = set()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)

    async def accept(reader, writer):
        task = asyncio.current_task()
        handlers.add(task)
        upstream = None
        try:
            if stop.is_set():
                return
            try:
                request = await asyncio.wait_for(reader.readline(), 5)
                # Transparent forwarding: this process has NO session auth token.
                # Only the lifetime host can authenticate or dispatch a request.
                payload = json.loads(request)
                timeout = reply_timeout(payload)
                host_reader, upstream = await asyncio.wait_for(
                    asyncio.open_unix_connection("\0" + reference["host_socket"].removeprefix("@"),
                                                 limit=128 * 1024), RPC_CONNECT_TIMEOUT_S)
                upstream.write(request)
                await upstream.drain()
                reply = await reply_while_connected(reader, asyncio.wait_for(host_reader.readline(), timeout))
                if reply is None:
                    return
                if not reply and isinstance(payload, dict) and payload.get("op") == "wait":
                    return  # Preserve EOF so the caller can report a lost wait connection.
                response = json.loads(reply)
            except (OSError, TimeoutError) as exc:
                response = {
                    "type": "job_service_unavailable",
                    "error": f"JobServiceUnavailable: lifetime host unreachable ({type(exc).__name__}); "
                             "listener cannot recover without host; stop attempt with work preserved",
                }
            except (ValueError, TypeError, RuntimeError):
                response = {"error": "job request refused"}
            writer.write(json.dumps(response).encode() + b"\n")
            await writer.drain()
        except OSError:
            pass
        finally:
            if upstream is not None:
                upstream.close()
            writer.close()
            try:
                with suppress(OSError):
                    await writer.wait_closed()
                if upstream is not None:
                    with suppress(OSError):
                        await upstream.wait_closed()
            finally:
                handlers.discard(task)

    server = await asyncio.start_unix_server(
        accept, "\0" + reference["socket"].removeprefix("@"), limit=65536)
    try:
        print("ready", flush=True)
        await stop.wait()
    finally:
        server.close()
        stop.set()
        pending = list(handlers)
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        # Python 3.12+ waits for connected clients too.
        await server.wait_closed()


if __name__ == "__main__":
    asyncio.run(serve(json.loads(sys.stdin.buffer.readline(262144))))
