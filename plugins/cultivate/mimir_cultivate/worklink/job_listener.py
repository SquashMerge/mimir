"""Disposable session RPC listener; authority and jobs stay in the lifetime host."""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
import signal
import sys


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
            request = await asyncio.wait_for(reader.readline(), 5)
            # Transparent forwarding: this process has NO session auth token.
            # Only the lifetime host can authenticate or dispatch a request.
            host_reader, upstream = await asyncio.wait_for(
                asyncio.open_unix_connection("\0" + reference["host_socket"].removeprefix("@"),
                                             limit=128 * 1024), 3)
            upstream.write(request)
            await upstream.drain()
            response = json.loads(await asyncio.wait_for(host_reader.readline(), 65))
        except (OSError, TimeoutError) as exc:
            response = {
                "type": "job_service_unavailable",
                "error": f"JobServiceUnavailable: lifetime host unreachable ({type(exc).__name__}); "
                         "listener cannot recover without host; stop attempt with work preserved",
            }
        except (ValueError, TypeError, RuntimeError):
            response = {"error": "job request refused"}
        try:
            writer.write(json.dumps(response).encode() + b"\n")
            await writer.drain()
        except OSError:
            pass
        finally:
            if upstream is not None:
                upstream.close()
                await upstream.wait_closed()
            writer.close()
            await writer.wait_closed()
            handlers.discard(task)

    server = await asyncio.start_unix_server(
        accept, "\0" + reference["socket"].removeprefix("@"), limit=65536)
    print("ready", flush=True)
    async with server:
        await stop.wait()
        server.close()
        await server.wait_closed()
        await asyncio.gather(*handlers, return_exceptions=True)


if __name__ == "__main__":
    asyncio.run(serve(json.loads(sys.stdin.buffer.readline(262144))))
