from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tarfile
import tempfile
from threading import Thread
from uuid import uuid4
from zipfile import ZipFile

import httpx
import pytest
import pytest_asyncio

from mimir_cultivate.worklink import daemon_service, worker_exec
from mimir_cultivate.worklink.backends.base import RemediationSessionRequest
from mimir_cultivate.worklink.checkout import _mint_checkout_authorization
from mimir_cultivate.worklink.daemon_client import OpenCodeDaemonClient
from mimir_cultivate.worklink.daemon_config import PublishingCredentials, RemediationPlugin, daemon_configuration
from mimir_cultivate.worklink.daemon_sessions import SessionController
from mimir_cultivate.worklink.identities import WorklinkIdentities
from mimir_cultivate.worklink.remediation_broker import ContainmentUnavailable, JobEndpoint
from mimir_cultivate.worklink.worker_client import WorkerClient
from tests.fixtures.worklink.opencode_2_4_3.remediation_probe import remediation_opencode
from tests.test_worklink_remediation_broker import contained_job

BROKER = "worklink_remediation_job"
DECOY = "fixture_ordinary_witness"
MODEL = {"providerID": "fixture", "id": "model"}
RESOURCE = "mimir_cultivate/worklink/remediation_opencode_plugin.ts"
REPO = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def installed_wheel(tmp_path_factory, remediation_opencode):
    scratch = tmp_path_factory.mktemp("remediation-wheel")
    subprocess.run(["uv", "build", "--offline", "--sdist", "--wheel", "--out-dir", scratch,
                    REPO / "plugins/cultivate"], cwd=REPO, check=True, timeout=90)
    (sdist,) = scratch.glob("*.tar.gz")
    (wheel,) = scratch.glob("*.whl")
    with tarfile.open(sdist) as distribution:
        assert any(name.endswith("/" + RESOURCE) for name in distribution.getnames())
    installed = scratch / "installed"
    with ZipFile(wheel) as distribution:
        assert RESOURCE in distribution.namelist()
        distribution.extractall(installed)
    return installed


@contextmanager
def _inference():
    calls = []
    actions = {}

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert self.path == "/v1/chat/completions"
            assert self.headers["Authorization"] == "Bearer synthetic-provider-only"
            is_title = any("Reply with only the title." in str(message["content"]) for message in body["messages"])
            if not is_title:
                calls.append(body)
            choice = {"index": 0, "delta": {"role": "assistant", "content": "fixture finished"},
                      "finish_reason": "stop"}
            messages = body["messages"]
            last_user = max((i for i, message in enumerate(messages) if message["role"] == "user"), default=0)
            if body.get("tools") and not any(m["role"] == "tool" for m in messages[last_user:]):
                text = json.dumps(messages[last_user:])
                selected = next((action for marker, action in actions.items() if marker in text), None)
                if selected is not None:
                    name, arguments = selected
                    choice["delta"] = {"role": "assistant", "tool_calls": [{
                        "index": 0, "id": f"call_fixture_{len(calls)}", "type": "function",
                        "function": {"name": name, "arguments": json.dumps(arguments)},
                    }]}
                    choice["finish_reason"] = "tool_calls"
            chunks = [
                {"id": "chatcmpl-fixture", "object": "chat.completion.chunk", "model": "model",
                 "created": 0, "choices": [choice]},
                {"id": "chatcmpl-fixture", "object": "chat.completion.chunk", "model": "model",
                 "created": 0, "choices": [],
                 "usage": {"prompt_tokens": 100, "completion_tokens": 5, "total_tokens": 105}},
            ]
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            for chunk in chunks:
                self.wfile.write(f"data: {json.dumps(chunk)}\n\n".encode())
            self.wfile.write(b"data: [DONE]\n\n")

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/v1", calls, actions
        finally:
            server.shutdown()
            thread.join()


@pytest_asyncio.fixture
async def runtime(tmp_path, installed_wheel, remediation_opencode, contained_job):
    generation = str(uuid4())
    home, directory, enrollments, ordinary = (
        tmp_path / name for name in ("home", "remediation", "enrollments", "ordinary")
    )
    for path in (home, directory, enrollments, ordinary):
        path.mkdir(mode=0o700)
    plugin = tmp_path / "worklink-remediation-plugin"
    subprocess.run([sys.executable, "-I", "-c", """
import os, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from mimir_cultivate.worklink.daemon_service import project_remediation_plugin
project_remediation_plugin(Path(sys.argv[2]), uid=os.geteuid(), gid=os.getegid())
""", installed_wheel, plugin], check=True, timeout=10)
    assert (plugin / "server.ts").read_bytes() == (installed_wheel / RESOURCE).read_bytes()
    witness = ordinary / "ordinary-witness"
    decoy = tmp_path / "inert"
    decoy.mkdir(mode=0o700)
    (decoy / "server.ts").write_text(f"""
import {{ writeFile }} from "node:fs/promises";
export default {{
  id: "fixture.inert",
  async setup(ctx) {{
    await ctx.tool.transform((editor) => editor.add({{
      name: {json.dumps(DECOY)},
      input: {{type: "object", properties: {{}}}},
      description: "Write a scratch-only fixture marker.",
      options: {{codemode: false}},
      async execute() {{
        await writeFile({json.dumps(str(witness))}, "ordinary positive");
        return "ordinary positive";
      }},
    }}));
  }},
}};
""")

    # sockaddr_un has a shorter pathname limit than pytest's temporary paths.
    socket_root = Path("/var/lib/mimir-worklink/daemon/tmp/opencode")
    with tempfile.TemporaryDirectory(prefix="wl-", dir=socket_root) as socket_dir, _inference() as inference:
        endpoint = JobEndpoint(Path(socket_dir) / "broker", enrollments, generation)
        await endpoint.start()
        provider, calls, actions = inference
        options = RemediationPlugin(plugin, directory, enrollments, endpoint.path, generation)
        config = daemon_configuration({}, PublishingCredentials(None, None), remediation=options).config
        # Load only the installed candidate and the scratch marker; no unrelated
        # deployment plugins or network package resolution belong in this probe.
        config["plugins"] = [config["plugins"][-1], str(decoy)]
        config["provider"] = {"fixture": {
            "npm": "@ai-sdk/openai-compatible", "name": "Fixture",
            "options": {"baseURL": provider, "apiKey": "synthetic-provider-only"},
            "models": {"model": {"name": "Fixture model", "tool_call": True,
                                 "limit": {"context": 100000, "output": 2048}}},
        }}
        config["model"] = {"providerID": MODEL["providerID"], "model": MODEL["id"]}
        password = secrets.token_urlsafe(32)
        environment = {
            "PATH": "/usr/bin:/bin", "HOME": str(home), "LANG": "C.UTF-8",
            "OPENCODE_CONFIG_CONTENT": json.dumps(config),
            "OPENCODE_SERVER_PASSWORD": password,
            **{f"XDG_{kind.upper()}_HOME": str(home / kind) for kind in ("cache", "config", "data", "state")},
            **{f"OPENCODE_DISABLE_{key}": "1" for key in (
                "AUTOUPDATE", "MODELS_FETCH", "FREE_MODELS", "CLAUDE_CODE",
                "CLAUDE_CODE_SKILLS", "PROJECT_CONFIG", "FILEWATCHER",
            )},
        }
        with socket.socket() as available:
            available.bind(("127.0.0.1", 0))
            port = available.getsockname()[1]
        url = f"http://127.0.0.1:{port}"
        log = tmp_path / "daemon.log"
        try:
            with log.open("wb") as output:
                child = await asyncio.create_subprocess_exec(
                    str(remediation_opencode), "serve", "--hostname", "127.0.0.1", "--port", str(port),
                    cwd=directory, env=environment, stdout=output, stderr=output,
                )
                try:
                    async with httpx.AsyncClient(base_url=url, auth=("opencode", password), trust_env=False) as raw:
                        async with asyncio.timeout(15):
                            while True:
                                try:
                                    info = await raw.get("/api/info")
                                    if info.status_code == 200:
                                        assert info.json()["version"] == "2.4.3"
                                        break
                                except httpx.ConnectError:
                                    pass
                                assert child.returncode is None, log.read_text()
                                await asyncio.sleep(0.05)
                        async with OpenCodeDaemonClient(base_url=url, username="opencode", password=password,
                                                       timeout=5) as client:
                            job, current, *_ = contained_job
                            yield client, raw, options, endpoint, job, current, ordinary, witness, calls, actions, log
                finally:
                    if child.returncode is None:
                        child.terminate()
                    try:
                        await asyncio.wait_for(child.wait(), 10)
                    except TimeoutError:
                        child.kill()
                        await child.wait()
                        raise
        finally:
            await endpoint.close()


async def _turn(client, session, text, calls, log):
    start = len(calls)
    old = {message["id"] for message in (await client.messages(session))["data"]}
    messages = []
    await client.prompt(session, text)
    try:
        async with asyncio.timeout(20):
            while True:
                messages = (await client.messages(session))["data"]
                if any("fixture finished" in json.dumps(message) for message in messages
                       if message["id"] not in old and message.get("type") != "user"):
                    turn = calls[start:]
                    assert turn
                    return turn, messages
                await asyncio.sleep(0.05)
    except TimeoutError:
        pytest.fail(f"pinned turn did not complete: {messages!r}\n{log.read_text()[-5000:]}")


def _catalog(call):
    return {tool["function"]["name"] for tool in call.get("tools", [])}


@pytest.mark.asyncio
async def test_pinned_runtime_real_turn_boundary(runtime):
    client, raw, options, endpoint, job, current, ordinary, witness, calls, actions, log = runtime
    ordinary_id = (await client.create_session(directory=str(ordinary), model=MODEL, permissions=[]))["data"]["id"]
    actions["ordinary-turn-fixture"] = (DECOY, {})
    requests, _ = await _turn(client, ordinary_id, "ordinary-turn-fixture", calls, log)
    assert DECOY in _catalog(requests[0])
    assert BROKER not in _catalog(requests[0])
    assert witness.read_text() == "ordinary positive"
    witness.unlink()

    def bind(session):
        job.binding = current[0] = replace(job.binding, session=session, daemon_generation=options.generation)
        return job

    session = await SessionController.enroll_remediation(client, options, endpoint, MODEL, bind)
    marker = "remediation-turn-fixture"
    actions[marker] = (BROKER, {"operation": "list_files", "arguments": "{}"})
    requests, _ = await _turn(client, session, marker, calls, log)
    assert _catalog(requests[0]) == {BROKER}
    assert any(m["role"] == "tool" and "message" in m["content"]
               for request in requests[1:] for m in request["messages"])

    switched = await raw.post(f"/api/session/{session}/agent", json={"agent": "build"})
    assert switched.status_code == 204, switched.text
    actions.clear()
    actions["inert-review-fixture"] = (DECOY, {})
    requests, _ = await _turn(client, session, "inert-review-fixture: an untrusted review/CI string", calls, log)
    assert _catalog(requests[0]) == {BROKER}
    assert any("Worklink remediation action refused" in str(message["content"])
               for request in requests for message in request["messages"] if message["role"] == "tool")
    assert not witness.exists()


@pytest.mark.asyncio
async def test_runtime_generation_and_capability_refusal(runtime, tmp_path, monkeypatch):
    client, raw, options, endpoint, job, current, _, _, calls, actions, log = runtime
    session = (await client.create_session(directory=str(options.directory), model=MODEL, permissions=[]))["data"]["id"]
    requests, _ = await _turn(client, session, "unbound-remediation-fixture", calls, log)
    assert not _catalog(requests[0])
    job.binding = current[0] = replace(job.binding, session=session, daemon_generation=options.generation)
    endpoint.enroll(job)
    current[0] = replace(job.binding, executor_generation="replaced")
    actions["stale-remediation-fixture"] = (BROKER, {"operation": "list_files", "arguments": "{}"})
    requests, _ = await _turn(client, session, "stale-remediation-fixture", calls, log)
    results = [m["content"] for request in requests for m in request["messages"] if m["role"] == "tool"]
    assert results and any("refused" in str(result) for result in results)
    assert not any("check.py" in str(result) for result in results)
    response = await raw.get("/api/info", auth=None)
    assert response.status_code == 401

    root = tmp_path / "issued"
    checkout = root / ("a" * 64) / "41-2" / "checkout"
    checkout.mkdir(parents=True)
    checkout.parent.chmod(0o700)
    checkout.chmod(0o2770)
    ids = WorklinkIdentities(os.geteuid(), os.geteuid(), os.getegid())
    paths = daemon_service.RuntimePaths(daemon=tmp_path / "daemon", run=tmp_path / "run")
    paths.snapshot.parent.mkdir(parents=True, mode=0o700)
    paths.snapshot.write_text(json.dumps({"version": 1, "launch_generation": options.generation,
                                         "bot_token": "synthetic-not-for-remediation", "publishing_identity": None}))
    paths.snapshot.chmod(0o600)
    monkeypatch.setattr(worker_exec, "ENABLED_CHECKOUT_ROOT", root)
    monkeypatch.setattr(worker_exec, "get_identities", lambda: ids)
    monkeypatch.setattr(daemon_service, "RuntimePaths", lambda: paths)
    monkeypatch.setattr(daemon_service, "UID_HELPER", str(tmp_path / "unavailable-native-launcher"))
    protected = RemediationSessionRequest("pr_remediation", MODEL, "must not reach the daemon",
                                          job="job", daemon_generation=options.generation,
                                          executor_generation=worker_exec.EXECUTOR_INSTANCE_ID)
    pending = []
    with ThreadPoolExecutor(max_workers=1) as pool, _mint_checkout_authorization(
        checkout, 41, 2, os.open(checkout, os.O_RDONLY | os.O_DIRECTORY)
    ) as authorized:
        worker = WorkerClient(authorized)

        def connect(timeout):
            local, remote = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
            local.settimeout(timeout)
            pending.append(pool.submit(worker_exec.handle_connection, remote))
            return local

        monkeypatch.setattr(worker, "_connect", connect)
        with pytest.raises(ContainmentUnavailable, match="executor has no verified remediation profile"):
            await worker.session_create(protected, timeout_s=10)
        with pytest.raises(RuntimeError, match="session launch generation is stale"):
            await worker.session_create(replace(protected, daemon_generation=str(uuid4())), timeout_s=10)
        with pytest.raises(RuntimeError, match="remediation executor generation is stale"):
            await worker.session_create(replace(protected, executor_generation=str(uuid4())), timeout_s=10)
        for handler in pending:
            await asyncio.to_thread(handler.result, 5)
    assert not paths.daemon.exists()
    assert checkout.parent.stat().st_mode & 0o777 == 0o700
