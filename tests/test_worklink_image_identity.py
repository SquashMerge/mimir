from __future__ import annotations

import hashlib
from pathlib import Path
import runpy
import subprocess
import zipfile

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[1]
PROOF = ROOT / "scripts/worklink_image_identity.py"


def test_image_job_builds_and_proves_both_modes() -> None:
    workflow = yaml.safe_load((ROOT / ".github/workflows/tests.yml").read_text())
    steps = workflow["jobs"]["worklink-image-identity"]["steps"]
    commands = [step.get("run", "") for step in steps]
    source = next(i for i, command in enumerate(commands) if "--mode source" in command)
    assets = next(i for i, command in enumerate(commands) if "npm run build" in command)
    wheels = next(i for i, command in enumerate(commands) if "uv build --wheel" in command)
    pypi = next(i for i, command in enumerate(commands) if "--mode pypi" in command)
    assert source < assets < wheels < pypi
    assert "uv build --wheel --out-dir dist/agent" in commands[wheels]
    assert "uv build --wheel --out-dir dist/cultivate plugins/cultivate" in commands[wheels]
    assert "--agent-wheel dist/agent/*.whl --cultivate-wheel dist/cultivate/*.whl" in commands[pypi]
    assert workflow["jobs"]["worklink-image-identity"]["env"]["WORKLINK_REPO"] == "/workspace/worklink-base"


@pytest.mark.parametrize("mode", ["source", "pypi"])
def test_live_proofs_initialize_lease_root_before_services(
    mode: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    namespace = runpy.run_path(str(PROOF))
    proof = namespace["prove_" + mode]
    globals_ = proof.__globals__
    calls = []

    class Started(Exception):
        pass

    def record(args, **kwargs):
        calls.append(args)
        if args[:3] == ["git", "status", "--porcelain=v1"]:
            output = ""
        elif args[:3] == ["git", "rev-parse", "HEAD"]:
            output = "a" * 40
        else:
            output = ""
        return subprocess.CompletedProcess(args, 0, stdout=output)

    def stop_after_launch():
        raise Started

    deploy = tmp_path / "deployment"
    deploy.mkdir()
    (deploy / "manifest.json").write_text('{"layer_tag":"proof-layer"}')
    monkeypatch.setenv("WORKLINK_REPO", "/workspace/worklink-base")
    monkeypatch.setitem(globals_, "run", record)
    monkeypatch.setitem(globals_, "source_ref", lambda: "refs/pull/30/merge")
    monkeypatch.setitem(globals_, "source_url", lambda: None)
    monkeypatch.setitem(globals_, "require_rust_native_toolchain", lambda _: None)
    monkeypatch.setitem(globals_, "prepare_pypi_deployment", lambda *args: deploy)
    monkeypatch.setitem(globals_, "wheel_identity", lambda *args: ("1.0", "0" * 64))
    monkeypatch.setitem(globals_, "wait_for_runtime", stop_after_launch)
    monkeypatch.setattr(subprocess, "run", lambda *args, **kwargs: None)  # Docker cleanup only.
    args = () if mode == "source" else (tmp_path / "agent.whl", tmp_path / "cultivate.whl")
    with pytest.raises(Started):
        proof(*args)
    launch, = [call for call in calls if call[:3] == ["docker", "run", "--detach"]]
    environments = [launch[i + 1] for i, arg in enumerate(launch) if arg == "--env"]
    assert "MIMIR_PLUGINS=cultivate" in environments
    assert "MIMIR_PR_CHECKOUT_LEASE_ROOT=/workspace/pr-leases" in environments
    if mode == "source":
        assert "WORKLINK_REPO=/workspace/worklink-base" in environments
    assert launch[launch.index("--entrypoint") + 1:] == [
        "/bin/sh", globals_["IMAGE"], "-ceu",
        "install -d -o mimir -g mimir -m 0755 /workspace/pr-leases; exec /init",
    ]


def test_source_fixture_uses_shared_root_privilege_launch():
    script = PROOF.read_text()
    assert "'--detach', '--user', 'root'" in script
    assert 'from mimir_cultivate.worklink.daemon_service import exec_worklink' in script
    assert 'exec_worklink(("/opt/mimir-worklink/venv/bin/python", ' in script
    assert 'printf attacked > {shlex.quote(str(repo / \'tracked\'))}' in script


def test_source_mode_keeps_explicit_build_arg_and_live_proof() -> None:
    script = PROOF.read_text()
    assert '"MIMIR_INSTALL_MODE=source"' in script
    assert 'f"MIMIR_GIT_REF={git_ref}"' in script
    assert 'f"MIMIR_CONTROLLER_COMMIT={source_commit}"' in script
    assert 'f"MIMIR_EXECUTOR_COMMIT={source_commit}"' in script
    for invariant in ("stat -c %U:%G /opt/mimir-worklink/uv-cache",
                      "sibling-access negative control did not detect a cross-write",
                      "ControllerGitPublication.capture", "SPAWN_PROOF", "TOOLCHAIN_PROOF"):
        assert invariant in script


def test_pypi_proof_builds_local_context_and_checks_runtime() -> None:
    script = PROOF.read_text()
    for invariant in ("prepare_pypi_deployment", 'installer.setup(args,',
                      'run(["sh", str(deploy / "build.sh")]',
                      '"--platform", "linux/amd64"', '"--embedding", "local"'):
        assert invariant in script
    namespace = runpy.run_path(str(PROOF))
    compile(namespace["PYPI_RUNTIME_PROOF"], "PYPI_RUNTIME_PROOF", "exec")
    for invariant in ("controller_identity() == expected", "executor_identity() == expected",
                      "verify_executor_identity()", "status == 503", "status == 200",
                      "worklink_install_status"):
        assert invariant in namespace["PYPI_RUNTIME_PROOF"]
    assert "# altered installed content" in script
    assert "executor-install-identity.json" in script


def test_pypi_protocol_proof_uses_controller_uid_and_root_only_for_mutations(monkeypatch):
    import base64

    namespace = runpy.run_path(str(PROOF))
    prove = namespace['prove_pypi_runtime']
    calls = []
    def execute(*args, user='root', **kwargs):
        calls.append((args, user))
        if 'print(next(Path' in args[2]:
            return args[3] + '/lib/python3.11/site-packages/mimir_cultivate/install_identity.py\n'
        if 'tempfile.mkstemp()' in args[2]:
            return '/tmp/private-root-backup\n'
        return ''

    monkeypatch.setitem(prove.__globals__, 'docker_exec', execute)
    prove({'distributions': {'agent': {'wheel': 'agent.whl'}, 'cultivate': {'wheel': 'cultivate.whl'}}})
    bytecode_proof = namespace['PYPI_THIRD_PARTY_BYTECODE_PROOF']
    assert calls[:2] == [
        (('/home/mimir/venv/bin/python', '-I', '-B', '-c', bytecode_proof), 'mimir'),
        (('/opt/mimir-worklink/venv/bin/python', '-I', '-B', '-c', bytecode_proof), 'worklink'),
    ]
    checks = [(args, user) for args, user in calls if args[2] == namespace['PYPI_RUNTIME_PROOF']]
    assert len(checks) == 13  # initial plus failure/recovery for all six mutations
    assert all(user == 'mimir' for _, user in checks)
    assert [args[4] for args, _ in checks] == ['', 'controller', '', 'worker', '', 'controller', '', 'worker', '', 'both', '', 'both', '']
    imports = [(args, user) for args, user in calls if args[2] == namespace['PYPI_READONLY_IMPORT_PROOF']]
    assert len(imports) == 1 and imports[0][1] == 'mimir'
    writes = [(args, user) for args, user in calls if 'write_bytes(' in args[2]]
    assert len(writes) == 6
    assert all(user == 'root' for _, user in writes)
    restores = [(args, user) for args, user in calls if 'shutil.copyfile(sys.argv[2]' in args[2]]
    assert len(restores) == 6
    assert all(user == 'root' and args[4] == '/tmp/private-root-backup' for args, user in restores)
    assert [args[3] for args, _ in writes] == [args[3] for args, _ in restores]
    for args, _ in writes:
        if args[3].endswith('.py'):
            assert base64.b64decode(args[4]) == b'# altered installed content\n'
            assert 'path.read_bytes() + data' in args[2]


@pytest.mark.parametrize("damage", [
    pytest.param("missing", id="missing"),
    pytest.param("truncated", id="truncated"),
    pytest.param(0, id="wrong-magic"),
    pytest.param(4, id="hash-mode"),
    pytest.param(8, id="wrong-timestamp"),
    pytest.param(12, id="wrong-size"),
])
def test_pypi_third_party_bytecode_proof_rejects_bad_cache(tmp_path, monkeypatch, damage):
    from importlib.util import cache_from_source
    import py_compile
    import sysconfig

    payload = runpy.run_path(str(PROOF))["PYPI_THIRD_PARTY_BYTECODE_PROOF"]
    source = tmp_path / "packaging/version.py"
    source.parent.mkdir()
    source.with_name("__init__.py").touch()
    source.write_text("value = 1\n")
    monkeypatch.setattr(sysconfig, "get_path", lambda name: str(tmp_path))
    cache = Path(cache_from_source(str(source)))
    if damage == "missing":
        with pytest.raises(FileNotFoundError, match=r"version\..*\.pyc"):
            exec(payload, {})
        assert not cache.exists()
        return

    py_compile.compile(
        str(source), str(cache), doraise=True, invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP,
    )
    contents = bytearray(cache.read_bytes())
    if damage == "truncated":
        del contents[15:]
    else:
        contents[damage] ^= 1
    cache.write_bytes(contents)
    with pytest.raises(AssertionError, match="invalid timestamp bytecode header"):
        exec(payload, {})


def test_pypi_runtime_proof_refuses_root_before_protocol(monkeypatch):
    import os
    import sys

    namespace = runpy.run_path(str(PROOF))
    monkeypatch.setattr(os, 'geteuid', lambda: 0)
    monkeypatch.setattr(sys, 'argv', ['proof', '{}'])
    with pytest.raises(AssertionError, match='must run as mimir'):
        exec(namespace['PYPI_RUNTIME_PROOF'], {})


@pytest.mark.parametrize(
    ("state", "error"),
    [
        ({"ok": False, "daemon_enabled": True}, None),
        ({"ok": True, "daemon_enabled": True}, "unexpectedly passed"),
        ({"ok": True, "daemon_enabled": False}, "unexpectedly passed"),
    ],
)
def test_setup_daemon_image_proof_requires_refusal(state, error, monkeypatch) -> None:
    import json
    setup = pytest.importorskip("mimir_cultivate.setup", reason="daemon setup belongs to Cultivate")

    payload = runpy.run_path(str(PROOF))["SETUP_DAEMON_PROOF"]
    calls = []

    def execute(argv, **kwargs):
        calls.append((argv, kwargs))
        return subprocess.CompletedProcess(argv, 0, stdout=json.dumps(state), stderr="")

    monkeypatch.setattr(subprocess, "run", execute)
    # The embedded payload replaces _run as it does in the image. Restore it
    # after the test, without substituting the real verification function.
    monkeypatch.setattr(setup, "_run", setup._run)
    if error:
        with pytest.raises(AssertionError, match=error):
            exec(payload, {})
    else:
        exec(payload, {})
    assert calls == [(
        ["/command/s6-setuidgid", "mimir", "python", "-c", setup._OPENCODE_DAEMON_PROBE],
        {"cwd": "/tmp", "capture_output": True, "text": True, "timeout": 30},
    )]


def test_setup_daemon_image_proof_rejects_unrelated_setup_error(monkeypatch) -> None:
    setup = pytest.importorskip("mimir_cultivate.setup", reason="daemon setup belongs to Cultivate")

    def fail(*args, **kwargs):
        raise setup.SetupError("unrelated setup failure")

    monkeypatch.setattr(setup, "_verify_opencode_daemon", fail)
    monkeypatch.setattr(setup, "_run", setup._run)
    with pytest.raises(AssertionError, match="unrelated setup failure"):
        exec(runpy.run_path(str(PROOF))["SETUP_DAEMON_PROOF"], {})


def test_setup_daemon_image_proof_rejects_wrong_user_before_execution(monkeypatch) -> None:
    setup = pytest.importorskip("mimir_cultivate.setup", reason="daemon setup belongs to Cultivate")

    def wrong_user(deploy, *argv):
        return setup._run(["docker", "compose", "exec", "-T", "-u", "worklink", "agent", *argv], cwd=deploy)

    def forbidden(*args, **kwargs):
        pytest.fail("wrong-user probe reached subprocess execution")

    monkeypatch.setattr(setup, "_agent_exec", wrong_user)
    monkeypatch.setattr(setup, "_run", setup._run)
    monkeypatch.setattr(subprocess, "run", forbidden)
    with pytest.raises(AssertionError, match="worklink"):
        exec(runpy.run_path(str(PROOF))["SETUP_DAEMON_PROOF"], {})


@pytest.mark.parametrize("kind", ["leaf", "spawn"])
async def test_image_daemon_fixture_uses_production_session_controller(kind, tmp_path, monkeypatch):
    pytest.importorskip("mimir_cultivate", reason="daemon sessions belong to Cultivate")
    import asyncio
    from http.server import ThreadingHTTPServer
    from threading import Thread
    from types import SimpleNamespace
    from mimir_cultivate.worklink.backends.base import SessionRequest
    from mimir_cultivate.worklink.daemon_client import OpenCodeDaemonClient, DaemonClientError
    from mimir_cultivate.worklink.daemon_sessions import SessionController

    namespace = {"__name__": "image_fixture"}
    exec(runpy.run_path(str(PROOF))["DAEMON_FIXTURE"], namespace)
    namespace["api"] = {"username": "fixture", "password": "fixture-password"}
    calls = []

    def payload(argv, **kwargs):
        calls.append((argv, kwargs))
        assert kwargs["cwd"] == str(tmp_path)
        assert kwargs["env"]["MIMIR_WORKLINK_GATE"] == "1"
        assert kwargs["env"]["MIMIR_MODEL_SPEC"] == "proof/model"
        assert kwargs["timeout"] == 25
        return subprocess.CompletedProcess(argv, 0, stdout="fixed payload ran", stderr="")

    namespace["subprocess"] = SimpleNamespace(run=payload)
    server = ThreadingHTTPServer(("127.0.0.1", 0), namespace["Handler"])
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    connection = {"base_url": f"http://127.0.0.1:{server.server_port}", **namespace["api"]}
    try:
        async with OpenCodeDaemonClient(**{**connection, "password": "wrong"}) as bad:
            with pytest.raises(DaemonClientError, match="HTTP 401"):
                await bad.info()
        async with OpenCodeDaemonClient(**connection) as client:
            controller = await SessionController.create(
                client, tmp_path / "record.json", request=SessionRequest(
                    kind, {"providerID": "proof", "id": "model"}, "fixed input", ("git *",)),
                issue_id=1, attempt=1, generation="fixture", checkout=tmp_path,
                environment={"PATH": "/usr/bin:/bin"}, timeout_s=30)
            result = await controller.observe()
            assert result.execution_state == "succeeded"
            assert result.stdout == "fixed payload ran"
            assert controller.record.admission_state == "admitted"
            await controller.release()
            assert controller.record.cancellation_state == "verified"
        assert len(namespace["sessions"]) == 1
        assert calls[0][0] == ["/tmp/opencode-proof" if kind == "leaf" else "/tmp/opencode-spawn-proof"]
        assert len(calls) == 1
    finally:
        await asyncio.to_thread(server.shutdown)
        server.server_close()
        thread.join(timeout=5)


async def test_missing_login_image_payload_uses_real_health_and_refuses_before_session(tmp_path, monkeypatch, capsys):
    pytest.importorskip("mimir_cultivate", reason="daemon health belongs to Cultivate")
    import json
    import os
    import time
    from types import SimpleNamespace
    from mimir.tools.registry import _STATE
    from mimir.worklink_daemon_activation import DaemonActivation
    from mimir_cultivate.worklink import daemon_health as health_module
    from mimir_cultivate.worklink.daemon_config import make_launch_snapshot, resolve_daemon_credentials

    namespace = {"__name__": "image_refusal"}
    exec(runpy.run_path(str(PROOF))["MISSING_LOGIN_PROOF"], namespace)
    monkeypatch.setenv("WORKLINK_REPO", str(tmp_path))
    monkeypatch.setenv("HOME", str(tmp_path))
    # With Cultivate selected, this refusal runs credential reconciliation.
    # Its standalone durable logger must not default to the repository checkout.
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path / "data"))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "config"))
    generation = "12345678-1234-4234-8234-123456789abc"
    status = {"version": 1, "launch_generation": generation, "checked_at_ms": time.time_ns() // 1_000_000,
              "daemon_state": "ready", "daemon_version": "2.5.1", "login_state": "missing",
              "login_expires_at_ms": None, "telemetry_state": "off"}
    snapshot = make_launch_snapshot(resolve_daemon_credentials(dict(os.environ)), generation).to_dict()
    monkeypatch.setattr(health_module, "resolve_activation", lambda env: DaemonActivation(True, "enabled"))
    monkeypatch.setattr(health_module, "get_identities", lambda: SimpleNamespace(worklink_uid=1002, mimir_uid=1001))
    monkeypatch.setattr(health_module, "read_json", lambda path, **kw: status if path.name == "status.json" else snapshot)
    monkeypatch.setitem(_STATE, "spawn_config", _STATE["spawn_config"])
    namespace["os"] = SimpleNamespace(environ=os.environ, geteuid=lambda: 1001)
    namespace["Path"] = lambda path: tmp_path / "artifacts" if path == "/home/mimir/worklink-refusal-artifacts" else Path(path)
    await namespace["main"]()
    result = json.loads(capsys.readouterr().out)
    assert result == {"proof": "missing_login", "reason_code": "login_missing",
                      "sessions_started": 0, "native_login_proven": False}


def test_positive_image_proofs_keep_session_fixture_boundaries_and_evidence():
    namespace = runpy.run_path(str(PROOF))
    for name in ("CONTROLLER_PROOF", "SPAWN_PROOF"):
        payload = namespace[name]
        compile(payload, name, "exec")
        assert 'patch("mimir_cultivate.worklink.daemon_health.daemon_health"' in payload
        assert '"native_login_proven": False' in payload
    assert "ControllerGitPublication.capture" in namespace["CONTROLLER_PROOF"]
    assert '"gate-euid=1002"' in namespace["CONTROLLER_PROOF"]
    assert '"spawn-euid=1002"' in namespace["SPAWN_PROOF"]
    assert 'proposal["sha256"]' in namespace["SPAWN_PROOF"] or 'proposal.get("sha256")' in namespace["SPAWN_PROOF"]
    script = PROOF.read_text()
    assert script.index("'-c', FACTORY_PLUGIN_PROOF, user='mimir'") < script.index("input_text=DAEMON_FIXTURE")
    assert script.index("'-c', JOB_WAIT_SHELL_PROOF, user='worklink'") < script.index("input_text=DAEMON_FIXTURE")
    assert script.index("'-c', MISSING_LOGIN_PROOF, user='mimir'") < script.index("input_text=DAEMON_FIXTURE")
    assert "chmod 0755 /usr/local/bin/opencode" not in script


@pytest.mark.parametrize(("version", "uid", "shell_plugin", "accept"), [
    pytest.param("2.5.1", 1001, True, True, id="accept_opencode_2_5_1"),
    pytest.param("2.4.3", 1001, True, False, id="reject_old_opencode_2_4_3"),
    pytest.param("2.3.0", 1001, True, False, id="reject_opencode_2_3_0"),
    pytest.param("2.2.7", 1001, True, False, id="reject_opencode_2_2_7"),
    pytest.param("2.5.1", 0, True, False, id="reject_root_uid"),
    pytest.param("2.5.1", 1001, False, False, id="reject_capture_without_file_plugin"),
])
async def test_native_image_factory_registration_payload(version, uid, shell_plugin, accept, capsys):
    pytest.importorskip("mimir_cultivate", reason="daemon transport belongs to Cultivate")
    import json
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    root = Path(__file__).parent / "fixtures/worklink/opencode_2_3_0"
    captured = json.loads((root / "factory-result.json").read_text())
    plugins = captured["plugins"]
    if shell_plugin:
        # The historical capture omits file plugins; supply that row only for
        # this unit test. The image proof reads the production daemon's list.
        plugins.append({"id": "worklink.job-wait-shell", "state": {"status": "active"}})
    namespace = {"__name__": "image_factory_registration"}
    exec(runpy.run_path(str(PROOF))["FACTORY_PLUGIN_PROOF"], namespace)

    class Client:
        def __init__(self, **connection):
            assert connection == {"base_url": "http://127.0.0.1:1234", "username": "opencode", "password": "synthetic"}

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            pass

        async def info(self):
            return {"version": version}

        async def _request(self, method, path):
            assert method == "GET"
            data = {"/api/plugin": plugins, "/api/agent": captured["agents"],
                    "/api/skill": [{"id": s} for s in captured["skills"]],
                    "/api/command": [{"name": c} for c in captured["commands"]]}
            return {"data": data[path]}

    def load_api(paths, *, uid, controller):
        assert uid == 1001 and controller is True
        return {"url": "http://127.0.0.1:1234", "username": "opencode", "password": "synthetic"}

    namespace.update(OpenCodeDaemonClient=Client, load_api=load_api, os=SimpleNamespace(geteuid=lambda: uid),
                     asyncio=SimpleNamespace(sleep=AsyncMock()))
    if accept:
        await namespace["main"]()
        assert "factory registration passed" in capsys.readouterr().out
    else:
        with pytest.raises(AssertionError, match="worklink.job-wait-shell" if not shell_plugin else None):
            await namespace["main"]()


@pytest.fixture
def native_image_shell_proof():
    pytest.importorskip("mimir_cultivate", reason="daemon transport belongs to Cultivate")
    namespace = {"__name__": "image_shell_proof"}
    exec(runpy.run_path(str(PROOF))["JOB_WAIT_SHELL_PROOF"], namespace)
    return namespace


@pytest.fixture
def shell_startup(native_image_shell_proof, tmp_path):
    import asyncio
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock

    clock = SimpleNamespace(sleep=AsyncMock(), timeout=Mock(side_effect=asyncio.timeout))
    native_image_shell_proof["asyncio"] = clock
    client = native_image_shell_proof["OpenCodeDaemonClient"](
        base_url="http://127.0.0.1:4097", username="opencode", password="synthetic",
    )
    request = client._request = AsyncMock()
    location = {"location[directory]": str(tmp_path)}
    child = SimpleNamespace(returncode=None)

    async def wait():
        await native_image_shell_proof["wait_for_startup"](client, child, location)

    return SimpleNamespace(wait=wait, request=request, clock=clock, location=location, child=child,
                           info={"version": native_image_shell_proof["OPENCODE_VERSION"]})


@pytest.mark.parametrize("probe", ["/api/info", "/api/plugin"])
@pytest.mark.parametrize("status", [pytest.param(None, id="transport"), 503, 401, 500])
async def test_native_image_shell_startup_retries_only_transient_errors(shell_startup, probe, status):
    from unittest.mock import call
    from mimir_cultivate.worklink.daemon_client import DaemonClientError

    error = (DaemonClientError("transport failure", transport_type="ServerDisconnectedError")
             if status is None else DaemonClientError("HTTP failure", status=status))
    paths = ["/api/info", "/api/plugin"]
    services = [shell_startup.info, {"data": [{"id": "worklink.job-wait-shell", "state": {"status": "active"}}]}]
    failed_probe = paths.index(probe)
    shell_startup.request.side_effect = [*services[:failed_probe], error, *services]
    attempted = paths[:failed_probe + 1]
    if status in (None, 503):
        await shell_startup.wait()
        attempted.extend(paths)
        shell_startup.clock.sleep.assert_awaited_once_with(0.2)
    else:
        with pytest.raises(DaemonClientError) as raised:
            await shell_startup.wait()
        assert raised.value is error
        shell_startup.clock.sleep.assert_not_awaited()
    expected_calls = {
        "/api/info": call("GET", "/api/info"),
        "/api/plugin": call("GET", "/api/plugin", params=shell_startup.location),
    }
    assert shell_startup.request.await_args_list == [expected_calls[path] for path in attempted]


@pytest.mark.parametrize("probe_error", [True, False], ids=["last-error", "no-active-plugin"])
async def test_native_image_shell_startup_deadline_reports_why_not_ready(shell_startup, probe_error):
    import asyncio
    from mimir_cultivate.worklink.daemon_client import DaemonClientError

    if probe_error:
        responses = [
            DaemonClientError("transport failure", transport_type="ClientConnectorError"),
            shell_startup.info,
            DaemonClientError("HTTP failure", status=503),
        ]
        diagnostic = r"within 45s; last startup error: /api/plugin: .*HTTP 503"
    else:
        responses = [shell_startup.info, {"data": [
            {"id": "worklink.job-wait-shell", "state": {"status": "inactive"}},
            {"id": "wrong-plugin", "state": {"status": "active"}},
        ]}]
        diagnostic = r"active worklink\.job-wait-shell plugin within 45s"
    shell_startup.request.side_effect = responses
    deadline = asyncio.timeout(None)
    shell_startup.clock.timeout.side_effect = None
    shell_startup.clock.timeout.return_value = deadline

    async def expire_after_last_probe(_):
        if shell_startup.request.await_count == len(responses):
            deadline.reschedule(asyncio.get_running_loop().time())
            await asyncio.Future()

    shell_startup.clock.sleep.side_effect = expire_after_last_probe
    with pytest.raises(TimeoutError, match=diagnostic):
        await shell_startup.wait()
    shell_startup.clock.timeout.assert_called_once_with(45)


async def test_native_image_shell_startup_rejects_wrong_version(shell_startup):
    shell_startup.request.return_value = {"version": "0.0.0"}
    with pytest.raises(AssertionError, match=r"0\.0\.0"):
        await shell_startup.wait()
    shell_startup.request.assert_awaited_once_with("GET", "/api/info")
    shell_startup.clock.sleep.assert_not_awaited()


async def test_native_image_shell_startup_stops_as_soon_as_daemon_exits(shell_startup):
    from mimir_cultivate.worklink.daemon_client import DaemonClientError

    shell_startup.request.side_effect = [DaemonClientError("startup still pending", status=503)]

    async def daemon_exits(_):
        shell_startup.child.returncode = 1

    shell_startup.clock.sleep.side_effect = daemon_exits
    with pytest.raises(AssertionError, match="proof daemon exited during startup"):
        await shell_startup.wait()
    shell_startup.clock.sleep.assert_awaited_once_with(0.2)
    shell_startup.request.assert_awaited_once_with("GET", "/api/info")


@pytest.mark.parametrize(("output", "first_wait", "second_wait", "error"), [
    pytest.param("native-deadline=1625000\n", 598, 597, None, id="propagated"),
    pytest.param("native-deadline=\n", 598, 597, "native hook missed shell deadline", id="hook-missing"),
    pytest.param("native-deadline=625000\n", 598, 597, "wrong shell deadline", id="duration-not-deadline"),
    pytest.param("native-deadline=1625000\n", 60, 60, "did not use the remaining shell time", id="cli-fallback"),
    pytest.param("native-deadline=1625000\n", 600, 600, "did not use the remaining shell time", id="ignores-slow-command"),
    pytest.param("native-deadline=1625000\n", 598, 598, "second wait reused", id="ignores-first-wait"),
])
async def test_native_image_shell_payload_requires_propagated_deadline(
    native_image_shell_proof, tmp_path, output, first_wait, second_wait, error,
):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, call

    native_image_shell_proof["now_ms"] = lambda: 1_000_000
    observed = [
        (1_002_100, {"auth": "shell-proof", "op": "wait", "id": "hook-first", "timeout": first_wait}),
        (1_003_100, {"auth": "shell-proof", "op": "wait", "id": "hook-second", "timeout": second_wait}),
    ]
    request = AsyncMock(side_effect=[
        {"data": {"id": "sh_proof", "status": "exited", "exit": 0}},
        {"data": {"output": output}},
    ])
    client = SimpleNamespace(_request=request)
    location = {"location[directory]": str(tmp_path)}
    check_deadline = native_image_shell_proof["check_deadline"]
    if error:
        with pytest.raises(AssertionError, match=error):
            await check_deadline(client, location, observed)
    else:
        await check_deadline(client, location, observed)
    start, read_output = request.await_args_list
    assert start.args == ("POST", "/api/shell")
    assert start.kwargs["params"] == location
    assert start.kwargs["payload"]["command"].startswith(
        "sleep 1 && worklink-job wait hook-first && worklink-job wait hook-second && "
    )
    assert start.kwargs["payload"]["timeout"] == 625000
    assert read_output == call("GET", "/api/shell/sh_proof/output", params=location)


def test_wheel_identity_checks_metadata_and_cultivate_pair(tmp_path: Path) -> None:
    wheel_identity = runpy.run_path(str(PROOF))["wheel_identity"]
    wheel = tmp_path / "mimir_cultivate-1.0.0rc2-py3-none-any.whl"

    def write(metadata: str) -> None:
        with zipfile.ZipFile(wheel, "w") as archive:
            archive.writestr("mimir_cultivate-1.0.0rc2.dist-info/METADATA", metadata)

    write("Name: mimir-cultivate\nVersion: 1.0.0rc2\nRequires-Dist: mimir-agent==1.0.0rc2\n")
    assert wheel_identity(wheel, "mimir-cultivate") == ("1.0.0rc2", hashlib.sha256(wheel.read_bytes()).hexdigest())
    write("Name: mimir-cultivate\nVersion: 1.0.0rc2\nRequires-Dist: mimir-agent==1.0.0rc1\n")
    with pytest.raises(ValueError, match="paired core"):
        wheel_identity(wheel, "mimir-cultivate")
    with pytest.raises(ValueError, match="expected mimir-agent"):
        wheel_identity(wheel, "mimir-agent")


def test_pypi_refuses_mismatched_versions_before_docker_build(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    namespace = runpy.run_path(str(PROOF))
    calls = []
    monkeypatch.setitem(namespace["prove_pypi"].__globals__, "run", lambda args, **kw: calls.append(args))
    monkeypatch.setitem(namespace["prove_pypi"].__globals__, "wheel_identity",
                        lambda path, name: ("1.0" if name == "mimir-agent" else "2.0", "0" * 64))
    with pytest.raises(ValueError, match="same exact version"):
        namespace["prove_pypi"](tmp_path / "agent.whl", tmp_path / "cultivate.whl")
    assert calls == [["docker", "info"]]
