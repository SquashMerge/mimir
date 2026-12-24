"""Run the real Claude Code process against a scripted stand-in for the Messages API."""

from __future__ import annotations

import itertools
import json
import os
import signal
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

PREFIX = "mcp__langchain-tools__"
_ids = itertools.count(1)


def text(value: str) -> dict[str, Any]:
    return {"type": "text", "text": value}


def use(name: str, id: str | None = None, prefix: str = PREFIX, **args: Any) -> dict[str, Any]:
    return {"type": "tool_use", "id": id or f"toolu_{next(_ids):06d}", "name": prefix + name, "input": args}


def results(body: dict[str, Any]) -> dict[str, str]:
    """The tool results in a request, as {id: text}."""
    found = {}
    for message in body["messages"]:
        for block in message["content"] if isinstance(message["content"], list) else []:
            if block.get("type") == "tool_result":
                content = block["content"]
                found[block["tool_use_id"]] = content if isinstance(content, str) else "".join(
                    part.get("text", "") for part in content
                )
    return found


def offered(body: dict[str, Any]) -> set[str]:
    return {tool["name"] for tool in body["tools"]}


class ClaudeApi:
    """Calls ``script(body)`` for each request; it returns the blocks of the answer, or a status, headers and message."""

    def __init__(self, script: Any) -> None:
        self.requests: list[dict[str, Any]] = []
        self.input_tokens = 100
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args: Any) -> None:
                pass

            def do_HEAD(self) -> None:
                self.send_response(200)
                self.end_headers()

            def do_GET(self) -> None:
                self.send_response(404)
                self.end_headers()

            def do_POST(self) -> None:
                body = json.loads(self.rfile.read(int(self.headers.get("content-length") or 0)) or b"{}")
                if not self.path.startswith("/v1/messages") or "count_tokens" in self.path:
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(b'{"input_tokens": 1}')
                    return
                outer.requests.append(body)
                blocks = script(body)
                if isinstance(blocks, tuple):
                    status, headers, *said = blocks
                    error = {"type": "invalid_request_error", "message": said[0]} if said else {}
                    data = json.dumps({"type": "error", "error": error}).encode() if said else b""
                    self.send_response(status)
                    for name, value in {**headers, "content-length": str(len(data))}.items():
                        self.send_header(name, value)
                    self.end_headers()
                    self.wfile.write(data)
                    return
                self.send_response(200)
                self.send_header("content-type", "text/event-stream")
                self.end_headers()
                self.event("message_start", message={
                    "id": f"msg_{next(_ids)}", "type": "message", "role": "assistant", "model": body["model"],
                    "content": [], "stop_reason": None, "stop_sequence": None,
                    "usage": {"input_tokens": outer.input_tokens, "output_tokens": 1},
                })
                for index, block in enumerate(blocks):
                    if block["type"] == "text":
                        start, delta = {**block, "text": ""}, {"type": "text_delta", "text": block["text"]}
                    else:
                        start = {**block, "input": {}}
                        delta = {"type": "input_json_delta", "partial_json": json.dumps(block["input"])}
                    self.event("content_block_start", index=index, content_block=start)
                    self.event("content_block_delta", index=index, delta=delta)
                    self.event("content_block_stop", index=index)
                reason = "tool_use" if any(block["type"] == "tool_use" for block in blocks) else "end_turn"
                self.event("message_delta", delta={"stop_reason": reason, "stop_sequence": None}, usage={"output_tokens": 7})
                self.event("message_stop")

            def event(self, kind: str, **data: Any) -> None:
                self.wfile.write(f"event: {kind}\ndata: {json.dumps({'type': kind, **data})}\n\n".encode())
                self.wfile.flush()

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


@pytest.fixture
def claude(monkeypatch, tmp_path):
    """The bundled Claude Code with an empty home and a fake key; no process may outlive the test."""
    pytest.importorskip("claude_agent_sdk")
    from claude_agent_sdk._internal.transport.subprocess_cli import SubprocessCLITransport

    from mimir import providers

    class Claude:
        home = tmp_path / "claude-home"
        pids: list[int] = []
        options: list[Any] = []
        api: ClaudeApi

        def script(self, answer: Any) -> ClaudeApi:
            self.api = ClaudeApi(answer)
            monkeypatch.setenv("ANTHROPIC_BASE_URL", self.api.url)
            return self.api

        def running(self) -> list[int]:
            return [pid for pid in self.pids if _alive(pid)]

    state = Claude()
    state.pids, state.options = [], []
    state.home.mkdir()
    for name in ("ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    for name, value in {
        "ANTHROPIC_API_KEY": "fake", "CLAUDE_CODE_MAX_RETRIES": "0",
        "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
        "HOME": str(state.home), "CLAUDE_CONFIG_DIR": str(state.home / ".claude"),
        "MIMIR_MODEL_SPEC": "claude-code:sonnet",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.chdir(state.home)
    monkeypatch.setattr(providers, "claude_code_auth_status",
                        lambda **_: providers.ClaudeCodeAuthStatus(True, "", ""))
    connect = SubprocessCLITransport.connect

    async def recorded(self: Any) -> None:
        await connect(self)
        state.pids.append(self._process.pid)
        state.options.append(self._options)

    monkeypatch.setattr(SubprocessCLITransport, "connect", recorded)
    yield state
    state.api.close()
    left = state.running()
    for pid in left:
        os.kill(pid, signal.SIGKILL)
    assert not left, "a Claude Code process outlived the test"
