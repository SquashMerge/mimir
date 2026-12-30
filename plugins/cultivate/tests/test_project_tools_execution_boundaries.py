"""Exercise the existing environment handoffs used to find image-installed tools."""

from __future__ import annotations

from dataclasses import replace
import json
import os
from pathlib import Path
import stat
import subprocess
from types import SimpleNamespace
from unittest.mock import Mock
import uuid

import pytest
import yaml

from mimir import worklink_daemon_activation as activation
from mimir_cultivate import project_tools, repository
from mimir_cultivate.contained_execution import CollectedExecutionResult
from mimir_cultivate.worklink import (
    compute, daemon_service, daemon_sessions, evidence, worker_client, worker_exec,
)
from mimir_cultivate.worklink.execution_policy import CLAUDE_FACTORY


SHORT_PATH = "/usr/local/bin:/usr/bin:/bin"
DAEMON_PATH = "/opt/mimir-opencode/bin:/usr/local/bin:/usr/bin:/bin"
REPOSITORY_PATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
XDG_SUFFIXES = {
    "XDG_CONFIG_HOME": ".config",
    "XDG_DATA_HOME": ".local/share",
    "XDG_CACHE_HOME": ".cache",
}


@pytest.fixture
def poisoned_environment(tmp_path, monkeypatch):
    values = {
        "PATH": str(tmp_path / "controller-bin"),
        "HOME": str(tmp_path / "controller-home"),
        "TMPDIR": str(tmp_path / "controller-tmp"),
        "NODE_OPTIONS": "--require=controller-injection",
        "PYTHONPATH": str(tmp_path / "controller-python"),
        "OPENCODE_CONFIG": str(tmp_path / "controller-opencode.json"),
        "CLAUDE_CONFIG_DIR": str(tmp_path / "controller-claude"),
        "GIT_CONFIG_GLOBAL": str(tmp_path / "controller.gitconfig"),
        "MIMIR_MODEL_SPEC": "controller-model",
        "OTEL_EXPORTER_OTLP_HEADERS": "authorization=fixture-secret",
        "OTEL_EXPORTER_OTLP_ENDPOINT": "https://telemetry.invalid/v1",
        "OTEL_SERVICE_NAME": "fixture-maintenance",
        **{name: str(tmp_path / f"controller-{name}") for name in XDG_SUFFIXES},
    }
    for name, value in values.items():
        monkeypatch.setenv(name, value)
    # Lease and retry forwarding are intentional, but must not depend on the host.
    for name in (
        "MIMIR_HEAVY_LOCK_FILE", "MIMIR_HEAVY_LOCK_HELD",
        "MIMIR_HEAVY_LOCK_TIMEOUT", "MIMIR_HEAVY_TIER",
        "PLAYWRIGHT_BROWSERS_PATH",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("CARGO_NET_RETRY", "3")
    monkeypatch.setenv("CARGO_HTTP_TIMEOUT", "20")
    monkeypatch.setenv("GH_TOKEN", "ambient-token")
    monkeypatch.setenv("GITHUB_TOKEN", "ambient-token")
    return values


@pytest.fixture
def repository_configuration(tmp_path, monkeypatch, poisoned_environment):
    home = tmp_path / "deployment"
    home.mkdir()
    root = tmp_path / "checkout"
    root.mkdir()
    executable = tmp_path / "fixture-runner"
    executable.write_text("#!/bin/sh\nexit 0\n")
    executable.chmod(0o755)
    (home / "worklink.yaml").write_text("defaults:\n  test_command: fixture-runner -q\n")
    (home / "repositories.yaml").write_text(yaml.safe_dump({
        "repositories": [{
            "slug": "fixture/project", "root": str(root),
            "origin": "https://github.com/fixture/project.git",
            "mode": "rw", "base_branch": "main",
            "test_command": "fixture-runner --repository",
        }],
    }))
    monkeypatch.setenv("MIMIR_HOME", str(home))
    lookups = []

    def which(command, *, path):
        lookups.append((command, path))
        assert command == "fixture-runner"
        return str(executable)

    monkeypatch.setattr(repository.shutil, "which", which)
    return SimpleNamespace(home=home, root=root, executable=executable, lookups=lookups)


def _assert_execution_xdg(environment, identifier):
    home = Path("/var/lib/mimir-worklink/homes") / identifier
    for name, suffix in XDG_SUFFIXES.items():
        assert environment[name] == str(home / suffix)


def test_activation_uses_fixed_lookup_path(tmp_path, monkeypatch, poisoned_environment):
    marker = tmp_path / "installed"
    marker.write_bytes(b"1\n")
    # Marker ownership is an image-storage boundary, not an environment producer.
    def installed(path):
        assert path == marker
        return path.read_bytes() == b"1\n"

    monkeypatch.setattr(activation, "read_installed_marker", installed)
    lookup = Mock(return_value="/opt/mimir-opencode/bin/opencode")
    monkeypatch.setattr(activation.shutil, "which", lookup)
    caller = {**poisoned_environment, "MIMIR_PLUGINS": "cultivate"}
    original = dict(caller)
    result = activation.resolve_activation(caller, marker=marker)
    assert result.enabled
    lookup.assert_called_once_with("opencode", path=DAEMON_PATH)
    assert caller == original
    # Activation is metadata-only; HOME allocation belongs to execution.


def test_worker_session_helper_environment(tmp_path, monkeypatch, poisoned_environment):
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    generation = str(uuid.uuid4())
    snapshot = {
        "version": 1, "launch_generation": generation,
        "bot_token": "snapshot-token", "publishing_identity": "fixture-bot",
    }
    monkeypatch.setattr(daemon_service, "read_json", lambda *args, **kwargs: snapshot)
    monkeypatch.setattr(worker_exec, "_validate_checkout", lambda *args: None)
    monkeypatch.setattr(worker_exec, "_normalize_checkout_fd", lambda *args, **kwargs: None)
    connection = Mock()
    metadata = checkout.stat()
    request = {
        "version": 1, "op": "session_create",
        "executor_identity": worker_exec.EXECUTOR_PROTOCOL_IDENTITY,
        "issue": 41, "attempt": 1, "device": metadata.st_dev, "inode": metadata.st_ino,
        "path": str(checkout), "generation": generation,
        "request": {
            "kind": "leaf", "model": {"providerID": "fixture", "id": "fixture-model"},
            "text": "Inspect the fixture checkout.", "shell_allowlist": [],
            "spawn_depth": 1, "agent": None,
        },
        "timeout_s": 30, "pass_env": {}, "git_settings": [],
    }
    launches = []

    def run(argv, **kwargs):
        launches.append((argv, kwargs))
        return subprocess.CompletedProcess(argv, 0, b'{"opencode_session_id":"ses_fixture"}')

    monkeypatch.setattr(worker_exec.subprocess, "run", run)
    fd = os.open(checkout, os.O_RDONLY | os.O_DIRECTORY)
    try:
        worker_exec._handle_session(connection, request, [fd])
    finally:
        os.close(fd)
    assert len(launches) == 1
    argv, options = launches[0]
    assert argv == [
        daemon_service.UID_HELPER, "worklink", daemon_service.PYTHON,
        "-I", "-m", "mimir_cultivate.worklink.daemon_sessions",
    ]
    assert options["env"] == {
        "PATH": SHORT_PATH, "LANG": "C.UTF-8",
        "CARGO_NET_RETRY": "3", "CARGO_HTTP_TIMEOUT": "20",
        "GH_TOKEN": "snapshot-token", "GITHUB_TOKEN": "snapshot-token",
        "FACTORY_PUBLISHING_IDENTITY": "fixture-bot",
    }
    assert json.loads(options["input"]) == request
    assert options["cwd"] == "/"
    assert options["pass_fds"] == ()
    assert json.loads(connection.send.call_args.args[0]) == {"opencode_session_id": "ses_fixture"}


def test_session_environment_home_and_path(tmp_path, poisoned_environment):
    environments = []
    for index in range(2):
        home = tmp_path / f"session-{index}"
        scratch = tmp_path / f"scratch-{index}"
        env = daemon_sessions.session_environment(
            {}, home=home, git_settings=[], tmpdir=scratch,
            credentials={"GH_TOKEN": "explicit-publishing-token"},
        )
        # The existing pytest guard precedes the daemon's fixed lookup path.
        assert env["PATH"] == f"/opt/mimir-worklink/pytest-guard/bin:{DAEMON_PATH}"
        assert env["HOME"] == str(home)
        assert env["TMPDIR"] == str(scratch)
        assert env["GH_TOKEN"] == "explicit-publishing-token"
        assert "NODE_OPTIONS" not in env
        assert "OPENCODE_CONFIG" not in env
        assert "CLAUDE_CONFIG_DIR" not in env
        assert env["PYTHONPATH"] == "/opt/mimir-worklink/pytest-guard/python"
        assert env["GIT_CONFIG_GLOBAL"] == "/dev/null"
        for name in XDG_SUFFIXES:
            assert name not in env
        environments.append(env)
        for name in ("HOME", "PATH"):
            with pytest.raises(compute.ComputeLaunchError, match=f"worker environment {name} is denied"):
                daemon_sessions.session_environment(
                    {name: poisoned_environment[name]}, home=home,
                    git_settings=[], credentials={},
                )
    assert environments[0]["HOME"] != environments[1]["HOME"]


def test_repository_configured_command_environment(repository_configuration):
    fixture = repository_configuration
    command, env, source, suite, default = repository._configured_command(
        "fixture/project", root=fixture.root,
    )
    assert command == (str(fixture.executable), "--repository")
    assert (source, suite, default) == ("repository", "default", True)
    assert fixture.lookups == [("fixture-runner", REPOSITORY_PATH)]
    assert env["PATH"] == REPOSITORY_PATH
    assert "HOME" not in env
    assert env["GIT_CONFIG_GLOBAL"] == "/dev/null"
    assert env["GIT_CONFIG_NOSYSTEM"] == "1"
    assert env["GIT_TERMINAL_PROMPT"] == "0"
    leg = repository._resolve_test_leg(
        repository.RepositoryTestLeg("explicit", "env -u CI fixture-runner --leg"),
        fixture.root, env, (), True, "repository",
    )
    assert leg.command == (str(fixture.executable), "--leg")
    assert fixture.lookups == [("fixture-runner", REPOSITORY_PATH)] * 2
    assert dict(leg.env)["PATH"] == REPOSITORY_PATH
    assert "HOME" not in dict(leg.env)
    assert "CI" not in dict(leg.env)
    assert env["CI"] == "1"


@pytest.mark.asyncio
async def test_repository_execution_environment_handoff(repository_configuration, monkeypatch):
    fixture = repository_configuration
    scope = SimpleNamespace(
        canonical_repo="fixture/project", pr_number=41, scope_id="fixture-scope",
        allowed_operations=("repo.test",), event_type="pr_opened", pinned_review=False,
    )
    state = SimpleNamespace(
        action_scope=scope, git_expected_head="a" * 40, checkout_lease=None,
        remerge_needs_test=False,
    )
    # Replace checkout authorization/storage, leaving command resolution and env assembly real.
    monkeypatch.setattr(repository, "RepoGitTools", lambda state: SimpleNamespace(
        _require_legacy_write=lambda: None,
        validated_checkout_root=lambda: fixture.root,
    ))
    calls = []
    closed = []

    def checkout(source, **kwargs):
        assert source == fixture.root
        return SimpleNamespace(
            path=source, capability=SimpleNamespace(path=source),
            close=lambda: closed.append(source),
        )

    async def run(argv, capability, environment, projections, **kwargs):
        calls.append((argv, dict(environment), projections, kwargs["identifier"]))
        assert capability.path == fixture.root
        return CollectedExecutionResult(0, b"ok", b"", False, False, 0, 0)

    tests = repository.RepoProjectTests(state, runner=run, checkout_factory=checkout)
    for _ in range(2):
        result = await tests.execute(record_evidence=False)
        assert result.ok
    assert len(calls) == len(closed) == 2
    assert calls[0][3] != calls[1][3]
    for argv, env, projections, identifier in calls:
        assert argv == (str(fixture.executable), "--repository")
        assert projections == ()
        assert env["PATH"] == REPOSITORY_PATH
        assert "HOME" not in env
        assert "NODE_OPTIONS" not in env
        assert env["GIT_CONFIG_GLOBAL"] == "/dev/null"
        assert env["GIT_CONFIG_KEY_0"] == "safe.directory"
        assert env["GIT_CONFIG_VALUE_0"] == "*"
        _assert_execution_xdg(env, identifier)
    assert fixture.lookups == [("fixture-runner", REPOSITORY_PATH)] * 2


def test_executor_assigns_isolated_home(tmp_path, monkeypatch, poisoned_environment):
    homes = tmp_path / "homes"
    homes.mkdir()
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    monkeypatch.setattr(worker_exec, "HOME_ROOT", homes)
    monkeypatch.setattr(worker_exec, "_validate_checkout", lambda *args: None)
    monkeypatch.setattr(worker_exec.os, "chown", lambda *args, **kwargs: None)
    monkeypatch.setattr(worker_exec, "process_start_ticks", lambda pid: 1)
    monkeypatch.setattr(worker_exec, "_wait_with_output_limits", lambda *args: (0, False, False, 0, 0))
    seen = []

    def popen(argv, **kwargs):
        env = kwargs["env"]
        home = Path(env["HOME"])
        assert home.parent == homes
        assert stat.S_IMODE(home.stat().st_mode) == 0o700
        assert env["PATH"] == REPOSITORY_PATH
        assert home != Path(poisoned_environment["HOME"])
        assert callable(kwargs["preexec_fn"])  # Never execute the privilege-changing callback.
        seen.append(home)
        return SimpleNamespace(pid=12345, poll=lambda: 0)

    monkeypatch.setattr(worker_exec.subprocess, "Popen", popen)
    for _ in range(2):
        identifier = str(uuid.uuid4())
        request = {
            "version": 1, "op": "launch",
            "executor_identity": worker_exec.EXECUTOR_PROTOCOL_IDENTITY,
            "id": identifier, "issue": 41, "attempt": 1, "device": 0, "inode": 0,
            "argv": ["/fixture/command"], "env": {"PATH": REPOSITORY_PATH},
            "projections": [], "home_projection_profile": "none", "retirement": "process",
            "timeout_s": 30, "stdout_limit": 1024, "stderr_limit": 1024,
        }
        fds = [
            os.open(checkout, os.O_RDONLY | os.O_DIRECTORY),
            os.open(tmp_path / f"{identifier}.out", os.O_RDWR | os.O_CREAT, 0o600),
            os.open(tmp_path / f"{identifier}.err", os.O_RDWR | os.O_CREAT, 0o600),
        ]
        try:
            with pytest.raises(RuntimeError, match="HOME is assigned by the executor"):
                worker_exec._handle_launch(Mock(), {
                    **request, "env": {**request["env"], "HOME": poisoned_environment["HOME"]},
                }, fds)
            worker_exec._handle_launch(Mock(), request, fds)
            assert seen[-1] == homes / identifier
            assert not seen[-1].exists()
        finally:
            for fd in fds:
                os.close(fd)
            # Retired IDs belong to this fixture, not another executor test.
            worker_exec._exited.discard(identifier)
    assert len(seen) == 2
    assert seen[0] != seen[1]


def test_compute_requires_installed_project_tool_export_path(tmp_path, monkeypatch):
    name = "PROJECT_DRIVER_BIN"
    installed = "/usr/local/bin/fixture-driver"
    record = tmp_path / "installed-env.json"
    record.write_text(json.dumps({"repository": "fixture/project", "env": {name: installed}}))
    monkeypatch.setattr(project_tools, "PROJECT_TOOL_ENV_FILE", record)
    spec = compute.WorkSpec(
        41, 1, "https://github.com/fixture/project", "main", "branch", "prompt",
        None, "fixture-test", "opencode", 30,
        env={name: installed}, backend_config={"pass_env": (name,)},
    )
    assert compute._enabled_child_env(spec, "fixture-worker")[name] == installed

    mismatched = replace(spec, env={name: "/usr/local/bin/other-driver"})
    with pytest.raises(compute.ComputeLaunchError, match="differs from the installed project tool path"):
        compute._enabled_child_env(mismatched, "fixture-worker")


@pytest.mark.asyncio
async def test_compute_gate_environment_handoff(tmp_path, monkeypatch, poisoned_environment):
    calls = []

    def control(checkout, argv, **kwargs):
        calls.append((checkout, argv, kwargs))
        return subprocess.CompletedProcess(argv, 0, b"gate passed", b"")

    monkeypatch.setattr(worker_client, "run_factory_control", control)
    spec = compute.WorkSpec(
        41, 1, "https://github.com/fixture/project", "main", "branch", "prompt",
        None, "fixture-test", "feature_factory", 30,
        execution=CLAUDE_FACTORY,
        backend_config={"pass_env": (), "worker_identifier": "old-worker", "worker_projections": ("old",)},
    )
    controller = Mock()
    for _ in range(2):
        result = await evidence._run_compute_gate_command(
            "fixture-test --version", checkout=tmp_path, work_spec=spec, compute=controller,
        )
        assert result.exit_code == 0
    assert len(calls) == 2
    controller.launch.assert_not_called()
    controller._launch_contained.assert_not_called()
    assert calls[0][2]["identifier"] != calls[1][2]["identifier"]
    for checkout, argv, options in calls:
        assert checkout == tmp_path
        assert argv == ("/bin/sh", "-c", f"cd {tmp_path} && fixture-test --version")
        env, identifier = options["env"], options["identifier"]
        assert env["PATH"] == SHORT_PATH
        # _enabled_child_env intentionally supplies an identifier-derived HOME.
        assert env["HOME"] == f"/var/lib/mimir-worklink/homes/{identifier}"
        _assert_execution_xdg(env, identifier)
        assert "CLAUDE_CONFIG_DIR" not in env
        assert "NODE_OPTIONS" not in env
        assert "PYTHONPATH" not in env  # No Claude/pytest home projection.
        assert env["OPENCODE_CONFIG"] == f'{env["XDG_CONFIG_HOME"]}/opencode/opencode.json'
        assert options["timeout"] == 30


def test_shell_evidence_environment(tmp_path, monkeypatch, poisoned_environment):
    homes = []

    class Process:
        returncode = 0

        def __init__(self, command, **kwargs):
            assert command == "fixture-tool --version"
            assert kwargs["shell"] is True
            assert kwargs["start_new_session"] is True
            env = kwargs["env"]
            assert env["PATH"] == SHORT_PATH
            home = Path(env["HOME"])
            assert home != Path(poisoned_environment["HOME"])
            assert not home.is_relative_to(tmp_path)
            assert stat.S_IMODE(home.stat().st_mode) == 0o700
            for name, suffix in XDG_SUFFIXES.items():
                path = home / suffix
                assert env[name] == str(path)
                assert stat.S_IMODE(path.stat().st_mode) == 0o700
            for name in ("NODE_OPTIONS", "OPENCODE_CONFIG", "CLAUDE_CONFIG_DIR", "MIMIR_MODEL_SPEC",
                         "OTEL_EXPORTER_OTLP_HEADERS", "PYTHONPATH"):
                assert name not in env
            homes.append(home)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def communicate(self, *, timeout):
            assert timeout == 12
            return "version fixture", ""

    monkeypatch.setattr(evidence.subprocess, "Popen", Process)
    for _ in range(2):
        result = evidence._run("fixture-tool --version", cwd=tmp_path, timeout=12)
        assert result.returncode == 0
        assert result.stdout == "version fixture"
        assert not homes[-1].exists()
    assert len(homes) == 2
    assert homes[0] != homes[1]


def test_evidence_argv_maintenance_environment(tmp_path, monkeypatch, poisoned_environment):
    calls = []

    def run(argv, **kwargs):
        calls.append((argv, kwargs))
        return subprocess.CompletedProcess(argv, 0, "maintenance", "")

    monkeypatch.setattr(evidence.subprocess, "run", run)
    result = evidence._run(["fixture-git", "status"], cwd=tmp_path)
    assert result.stdout == "maintenance"
    assert len(calls) == 1
    argv, options = calls[0]
    assert argv == ["fixture-git", "status"]
    assert options["cwd"] == tmp_path
    env = options["env"]
    # Maintenance argv deliberately retains ambient configuration. It is NOT
    # covered by the shell/contained fixed-PATH and fresh-HOME guarantee.
    for name, value in poisoned_environment.items():
        if name not in {"MIMIR_MODEL_SPEC", "OTEL_EXPORTER_OTLP_HEADERS"}:
            assert env[name] == value
    assert "MIMIR_MODEL_SPEC" not in env
    assert "OTEL_EXPORTER_OTLP_HEADERS" not in env
    assert env["CARGO_NET_RETRY"] == "3"
    assert env["CARGO_HTTP_TIMEOUT"] == "20"
