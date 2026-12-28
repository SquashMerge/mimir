"""Built distributions and activation boundary for Cultivate."""

from __future__ import annotations

import os
import hashlib
import json
import shutil
import subprocess
import sys
import tarfile
import time
import tomllib
from pathlib import Path
from types import SimpleNamespace
from zipfile import ZipFile

import pytest

from tests.uv_subprocess import isolated_uv_env


ROOT = Path(__file__).resolve().parents[3]
PLUGIN = ROOT / "plugins/cultivate"


@pytest.fixture(scope="module")
def built_packages(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Path]:
    dest = tmp_path_factory.mktemp("cultivate-packages")
    env = isolated_uv_env(tmp_path_factory.mktemp("cultivate-packages-uv"))
    for name in ("mimir-agent", "mimir-cultivate"):
        subprocess.run(["uv", "build", "--package", name, "--out-dir", str(dest)],
                       cwd=ROOT, check=True, capture_output=True, text=True, env=env)
    return {path.name: path for path in dest.iterdir()}


def test_workspace_metadata_and_manifest() -> None:
    root = tomllib.loads((ROOT / "pyproject.toml").read_text())
    project = tomllib.loads((PLUGIN / "pyproject.toml").read_text())
    manifest = tomllib.loads((PLUGIN / "mimir-plugin.toml").read_text())
    version = root["project"]["version"]
    assert "plugins/cultivate" in root["tool"]["uv"]["workspace"]["members"]
    assert "coding" not in root["project"]["optional-dependencies"]
    assert project["project"]["version"] == manifest["version"] == version
    assert project["project"]["dependencies"] == [f"mimir-agent=={version}"]
    assert project["project"]["license"] == manifest["license"] == "BUSL-1.1"
    assert project["project"]["entry-points"]["mimir.plugins"] == {
        "cultivate": "mimir_cultivate:provider"}
    assert manifest["name"] == "cultivate"
    assert manifest["requires_mimir"] == f"=={version}"
    assert set(manifest) == {
        "name", "version", "license", "requires_mimir", "defaults", "optional", "frontend", "themes",
        "cli",
    }
    assert manifest["cli"] == {
        "cultivate": True, "worklink": False, "opencode-bootstrap": False,
    }
    assert manifest["defaults"]["version"] == version
    assert set(manifest["defaults"]["skills"]) == {
        "defaults/skills/chainlink-orchestrator", "defaults/skills/worklink-tool-pins",
    }
    optional = manifest["optional"]["skills"]
    assert len(optional) == 5
    assert {entry["path"] for entry in optional} == {
        f"defaults/skills/{name}"
        for name in ("github-poller", "github-ci-watch", "github", "review", "tracker-poller")
    }
    by_name = {Path(entry["path"]).name: entry for entry in optional}
    assert set(by_name["tracker-poller"]) == {"path"}
    assert all(
        set(entry) == {"path", "forge"} and entry["forge"] == "github"
        for name, entry in by_name.items() if name != "tracker-poller"
    )
    assert (PLUGIN / "brand/LICENSE").read_bytes() == (ROOT / "brand/LICENSE").read_bytes()


def test_built_distribution_boundaries(built_packages: dict[str, Path]) -> None:
    for name, path in built_packages.items():
        if name.startswith("mimir_agent-") and name.endswith(".whl"):
            with ZipFile(path) as archive:
                assert not any(member.startswith(("plugins/", "mimir_cultivate/", "mimir_cultivate-"))
                               for member in archive.namelist())
        elif name.startswith("mimir_agent-") and name.endswith(".tar.gz"):
            with tarfile.open(path) as archive:
                assert not any(member.name.split("/", 1)[-1].startswith("plugins/")
                               for member in archive.getmembers())
        elif name.startswith("mimir_cultivate-") and name.endswith(".whl"):
            with ZipFile(path) as archive:
                members = set(archive.namelist())
                for source, packaged in (
                    ("LICENSE", "mimir_cultivate/LICENSE"),
                    ("brand/LICENSE", "mimir_cultivate/brand/LICENSE"),
                    ("mimir-plugin.toml", "mimir_cultivate/mimir-plugin.toml"),
                ):
                    assert archive.read(packaged) == (PLUGIN / source).read_bytes()
                assert "mimir_cultivate/registration.py" in members
                for skill in ("github-poller", "github-ci-watch", "chainlink-orchestrator",
                              "worklink-tool-pins", "github", "review", "tracker-poller"):
                    resource = f"mimir_cultivate/defaults/skills/{skill}/SKILL.md"
                    assert archive.read(resource) == (
                        PLUGIN / resource
                    ).read_bytes()
                assert not any(member.startswith("mimir/") for member in members)
        elif name.startswith("mimir_cultivate-") and name.endswith(".tar.gz"):
            with tarfile.open(path) as archive:
                members = archive.getnames()
                assert any(member.endswith("/brand/LICENSE") for member in members)
                assert any(member.endswith("/mimir-plugin.toml") for member in members)
                assert any(member.endswith("/defaults/skills/github-poller/scripts/poller.py")
                           for member in members)


def test_released_wheels_supply_the_entire_local_docker_context(built_packages, tmp_path) -> None:
    from mimir.plugin_dockerfile import _CONTEXT_SCRIPTS, _S6_FILES, build_pypi_context

    version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    agent = next(path for name, path in built_packages.items() if name.startswith("mimir_agent-") and name.endswith(".whl"))
    cultivate = next(path for name, path in built_packages.items() if name.startswith("mimir_cultivate-") and name.endswith(".whl"))
    digest = lambda path: hashlib.sha256(path.read_bytes()).hexdigest()
    with ZipFile(agent) as wheel:
        assert wheel.read("mimir/docker_context/Dockerfile") == (ROOT / "Dockerfile").read_bytes()
        for name in _S6_FILES:
            assert wheel.read(f"mimir/docker_context/deploy/s6-overlay/s6-rc.d/{name}") == (
                ROOT / "deploy/s6-overlay/s6-rc.d" / name).read_bytes()
    with ZipFile(cultivate) as wheel:
        for name in _CONTEXT_SCRIPTS:
            assert wheel.read(f"mimir_cultivate/docker/{name}") == (
                PLUGIN / "mimir_cultivate/docker" / name).read_bytes()
    context = tmp_path / "context"
    arguments = dict(agent_wheel=agent, cultivate_wheel=cultivate, version=version,
                     agent_sha256=digest(agent), cultivate_sha256=digest(cultivate))
    build_pypi_context(context, **arguments)
    expected = {"Dockerfile", *(f"deploy/s6-overlay/s6-rc.d/{name}" for name in _S6_FILES),
                *(f"plugins/cultivate/mimir_cultivate/docker/{name}" for name in _CONTEXT_SCRIPTS),
                f"plugins/cultivate/mimir_cultivate/docker/wheels/{agent.name}",
                f"plugins/cultivate/mimir_cultivate/docker/wheels/{cultivate.name}"}
    assert {str(path.relative_to(context)) for path in context.rglob("*") if path.is_file()} == expected
    for changed in (dict(agent_sha256="0" * 64), dict(version="0.0.0")):
        with pytest.raises(ValueError, match="identity mismatch"):
            build_pypi_context(tmp_path / "rejected", **(arguments | changed))
    broken = tmp_path / agent.name
    shutil.copyfile(agent, broken)
    broken.write_bytes(broken.read_bytes() + b"altered")
    with pytest.raises(ValueError, match="identity mismatch"):
        build_pypi_context(tmp_path / "rejected", **(arguments | {"agent_wheel": broken}))


def test_resolved_released_pair_is_the_only_pair_accepted_by_image_context(built_packages, tmp_path) -> None:
    """AC2/3/4: index bytes must survive resolution into the source-free build context."""
    from mimir.plugin_dockerfile import build_pypi_context
    from mimir_cultivate.release_resolver import resolve_release

    version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    archives = {project: next(path for name, path in built_packages.items()
                              if name.startswith(project.replace("-", "_") + "-") and name.endswith(".whl"))
                for project in ("mimir-agent", "mimir-cultivate")}
    sources = {}
    for project, archive in archives.items():
        url = f"https://files.pythonhosted.org/packages/{archive.name}"
        data = archive.read_bytes()
        sources[url] = data
        sources[f"https://pypi.org/pypi/{project}/json"] = json.dumps({"releases": {version: [{
            "filename": archive.name, "url": url, "packagetype": "bdist_wheel",
            "digests": {"sha256": hashlib.sha256(data).hexdigest()},
        }]}}).encode()

    selected = resolve_release(fetch=lambda url, limit: sources[url])
    assert selected.version == version
    wheel_paths = {}
    for project, wheel in (("mimir-agent", selected.agent), ("mimir-cultivate", selected.cultivate)):
        assert wheel.sha256 == hashlib.sha256(wheel.data).hexdigest()
        wheel_paths[project] = tmp_path / wheel.filename
        wheel_paths[project].write_bytes(wheel.data)
    arguments = dict(agent_wheel=wheel_paths["mimir-agent"], cultivate_wheel=wheel_paths["mimir-cultivate"],
                     version=selected.version, agent_sha256=selected.agent.sha256,
                     cultivate_sha256=selected.cultivate.sha256)
    context = tmp_path / "context"
    build_pypi_context(context, **arguments)
    retained = context / "plugins/cultivate/mimir_cultivate/docker/wheels"
    assert (context / "Dockerfile").is_file()
    assert {p.name for p in retained.iterdir()} == {selected.agent.filename, selected.cultivate.filename}
    assert all((retained / wheel.filename).read_bytes() == wheel.data
               for wheel in (selected.agent, selected.cultivate))

    # Each distribution independently rejects bytes that disagree with the resolved index digest.
    for project in wheel_paths:
        original = wheel_paths[project].read_bytes()
        wheel_paths[project].write_bytes(original + b"tampered")
        with pytest.raises(ValueError, match="wheel identity mismatch"):
            build_pypi_context(tmp_path / f"rejected-{project}", **arguments)
        wheel_paths[project].write_bytes(original)


def test_wheel_pair_verifies_both_installed_venvs_and_retained_archives(built_packages, tmp_path) -> None:
    import runpy

    check = runpy.run_path(str(PLUGIN / "mimir_cultivate/docker/verify_wheels.py"))["check"]
    version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    wheels = tmp_path / "wheels"
    wheels.mkdir()
    archives = [next(path for name, path in built_packages.items()
                     if name.startswith(prefix) and name.endswith(".whl"))
                for prefix in ("mimir_agent-", "mimir_cultivate-")]
    for archive in archives:
        shutil.copyfile(archive, wheels / archive.name)
    agent, cultivate = archives
    sha = lambda path: hashlib.sha256(path.read_bytes()).hexdigest()
    identity = check(wheels, version, agent.name, sha(agent), cultivate.name, sha(cultivate))
    assert identity["mode"] == "pypi"
    for label in ("controller", "worker"):
        venv = tmp_path / label
        subprocess.run([sys.executable, "-m", "venv", str(venv)], check=True)
        subprocess.run(["uv", "pip", "install", "--python", str(venv / "bin/python"), "--no-deps",
                        "packaging", str(wheels / agent.name), str(wheels / cultivate.name)],
                       check=True, capture_output=True, text=True)
        marker = venv / "controller-install-identity.json"
        marker.write_text(json.dumps(identity))
        loader = ("from pathlib import Path; import runpy, sys; "
                  "module = runpy.run_path(str(Path(sys.prefix) / 'lib' / "
                  "f'python{sys.version_info.major}.{sys.version_info.minor}' / "
                  "'site-packages/mimir_cultivate/install_identity.py')); ")
        hooks = tmp_path / f"{label}-startup-hooks.json"
        # Simulate the distinct image-build step once. Rechecks after corruption
        # must reuse this pinned evidence, never regenerate it from the venv.
        built = subprocess.run([str(venv / "bin/python"), "-B", "-c",
                                loader + "module['write_startup_hooks'](Path(sys.argv[1]))",
                                str(hooks)], capture_output=True, text=True)
        assert built.returncode == 0, built.stderr
        code = loader + ("module['verify_install_identity'](Path(sys.argv[1]), "
                         "wheels=Path(sys.argv[2]), hooks_manifest=Path(sys.argv[3]))")
        cmd = [str(venv / "bin/python"), "-B", "-c", code, str(marker), str(wheels), str(hooks)]
        result = subprocess.run(cmd, capture_output=True, text=True)
        assert result.returncode == 0, result.stderr
        with pytest.raises(ValueError, match="hash mismatch"):
            check(wheels, version, agent.name, "0" * 64, cultivate.name, sha(cultivate))
        with pytest.raises(ValueError, match="name, version"):
            check(wheels, "0.0.0", agent.name, sha(agent), cultivate.name, sha(cultivate))
        (wheels / cultivate.name).write_bytes(b"corrupted")
        result = subprocess.run(cmd, capture_output=True, text=True)
        assert result.returncode != 0 and "archive hash mismatch" in result.stderr
        shutil.copyfile(cultivate, wheels / cultivate.name)
        assert subprocess.run(cmd, capture_output=True).returncode == 0


def test_disabled_provider_is_not_imported() -> None:
    env = os.environ.copy()
    env.pop("MIMIR_PLUGINS", None)
    result = subprocess.run([
        sys.executable, "-c",
        "import sys; from mimir.plugins.manager import load_plugins; "
        "assert not load_plugins(enable='').plugins; "
        "assert not any(n == 'mimir_cultivate' or n.startswith('mimir_cultivate.') "
        "for n in sys.modules)",
    ], cwd=ROOT, env=env, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


def test_selected_provider_registers_its_coding_resources() -> None:
    from mimir.plugins.manager import load_plugins
    from mimir.plugins.core import core_policy_registry, core_runtime_names
    from mimir_cultivate.forge import FORGE_TOOLS
    from mimir_cultivate.package_compare import PACKAGE_TOOLS
    from mimir_cultivate.policy import TRACKER_TOOL_NAMES
    from mimir_cultivate.repository import REPO_TOOLS

    manager = load_plugins(enable="cultivate")
    assert [plugin.candidate.name for plugin in manager.plugins] == ["cultivate"]
    repository = {tool.name for tool in REPO_TOOLS}
    forge = {tool.name for tool in FORGE_TOOLS}
    packages = {tool.name for tool in PACKAGE_TOOLS}
    assert len(repository) == 21
    assert "repo_exec" in repository
    assert "repo_delete_paths" in repository
    assert "repo_format" in repository
    assert len(forge) == 22
    assert "pr_mark_ready" in forge
    assert packages == {"package_compare"}
    assert repository.isdisjoint(forge)
    with pytest.raises(KeyError):
        core_runtime_names("coding")
    coding = {"spawn_open_code", "worklink_run", "worklink_resume"} | repository | forge | packages
    assert len(coding) == 47
    # Scratch execution is provider-owned but does not require a coding workspace.
    owned = coding | TRACKER_TOOL_NAMES | {"scratch_exec"}
    assert len(TRACKER_TOOL_NAMES) == 3
    assert {name for name, tool in manager.policy.tools.items() if tool.owner == "cultivate"} == owned
    assert owned.isdisjoint(core_policy_registry().tools)
    assert all(manager.policy.tools[name].factory is not None for name in owned)


def test_selected_provider_registers_from_installed_wheel(built_packages, tmp_path: Path) -> None:
    wheels = [path for path in built_packages.values() if path.suffix == ".whl"]
    target = tmp_path / "installed"
    subprocess.run(
        ["uv", "pip", "install", "--no-deps", "--target", str(target), *map(str, wheels)],
        env=isolated_uv_env(tmp_path), check=True, capture_output=True, text=True,
    )
    result = subprocess.run([sys.executable, "-I", "-c", """
import sys
from pathlib import Path

target = Path(sys.argv[1])
sys.path.insert(0, str(target))
import mimir_cultivate
from mimir.plugins.discovery import enabled_plugins
from mimir.plugins.manager import load_plugins

assert Path(mimir_cultivate.__file__).is_relative_to(target)
candidate, = enabled_plugins(enable="cultivate")
assert candidate.entry_point.value == "mimir_cultivate:provider"
assert candidate.entry_point.dist.locate_file("") == target
assert "mimir_cultivate.registration" not in sys.modules

manager = load_plugins(enable="cultivate")
from mimir_cultivate import provider

plugin, = manager.plugins
assert plugin.contributor is provider
assert manager.policy.tools["worklink_run"].owner == "cultivate"
assert manager.policy.cli_commands["worklink"].owner == "cultivate"
""", str(target)], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("error_type", [AttributeError, ImportError])
def test_registration_import_failure_is_reported_at_plugin_load(error_type: type[Exception]) -> None:
    result = subprocess.run([sys.executable, "-I", "-c", """
import builtins
from pathlib import Path
import sys

provider_root, error_type = sys.argv[1:]
failure = getattr(builtins, error_type)("simulated failure inside registration")


class FailRegistration:
    def find_spec(self, fullname, path=None, target=None):
        if fullname == "mimir_cultivate.registration":
            raise failure
        return None


sys.meta_path.insert(0, FailRegistration())
import mimir_cultivate

origin = Path(mimir_cultivate.__file__).resolve()
assert origin.is_relative_to(provider_root), (
    f"Expected mimir_cultivate beneath {provider_root}, imported {origin}"
)

from mimir.plugins.discovery import PluginDiscoveryError
from mimir.plugins.manager import load_plugins

try:
    load_plugins(enable="cultivate")
except PluginDiscoveryError as exc:
    assert "cultivate" in str(exc) and str(failure) in str(exc), exc
    assert exc.__cause__ is failure, exc.__cause__
else:
    raise AssertionError("plugin startup accepted a failed registration import")
""", str(PLUGIN / "mimir_cultivate"), error_type.__name__], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


@pytest.mark.asyncio
@pytest.mark.parametrize("named", [True, False])
async def test_selected_provider_preserves_authenticated_approval_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, named: bool,
) -> None:
    from mimir import approval_requests
    from mimir.models import AgentEvent
    from tests.test_agent import _resolver
    from tests.test_turn_prompt_assembly import _make_agent

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    agent = _make_agent(tmp_path)
    assert [plugin.candidate.name for plugin in agent._config.plugin_manager.plugins] == ["cultivate"]
    agent._identity_resolver = _resolver(tmp_path, """people:
  - canonical: operator
    aliases: [discord-99]
    access: {roles: [admin]}
""")
    channel = f"cultivate-approval-{tmp_path.name}"
    entry = approval_requests.register(
        kind="update", channel_id=channel,
        description="test update", expires_at=time.monotonic() + 60,
        resolver=lambda *_args: "granted", inject_into_turn=False,
    )
    try:
        def reject_turn_setup(*_args: object, **_kwargs: object) -> None:
            pytest.fail("approval entered ordinary turn setup")

        monkeypatch.setattr("mimir.agent._initialize_ifc_labels", reject_turn_setup)
        result = await agent.run_turn(AgentEvent(
            trigger="user_message", channel_id=channel, source="discord",
            author="discord-99", content=(f"approve {entry.approval_id}" if named else "approve"),
        ))
        assert result.kind == "operator_approval"
        assert result.output == f"granted {entry.approval_id}"
        assert approval_requests.pending(channel) == ()
    finally:
        approval_requests.cancel(entry.approval_id)


@pytest.mark.asyncio
async def test_selected_empty_provider_does_not_bypass_invalid_reply(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mimir import approval_requests
    from mimir.models import AgentEvent
    from tests.test_agent import _resolver
    from tests.test_turn_prompt_assembly import _make_agent

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    agent = _make_agent(tmp_path)
    agent._identity_resolver = _resolver(tmp_path, """people:
  - canonical: operator
    aliases: [discord-99]
    access: {roles: [admin]}
""")
    channel = f"cultivate-invalid-{tmp_path.name}"
    entry = approval_requests.register(
        kind="update", channel_id=channel,
        description="test update", expires_at=time.monotonic() + 60,
        resolver=lambda *_args: pytest.fail("unauthenticated approval resolved"),
        inject_into_turn=False,
    )
    try:
        def ordinary_setup(*_args: object, **_kwargs: object) -> None:
            raise RuntimeError("ordinary turn reached")

        monkeypatch.setattr("mimir.agent._initialize_ifc_labels", ordinary_setup)
        with pytest.raises(RuntimeError, match="ordinary turn reached"):
            await agent.run_turn(AgentEvent(
                trigger="user_message", channel_id=channel, source="discord",
                author="discord-98", content=f"approve {entry.approval_id}",
            ))
        assert approval_requests.pending(channel) == (entry,)
    finally:
        approval_requests.cancel(entry.approval_id)


@pytest.mark.asyncio
async def test_selected_empty_provider_keeps_core_health_response() -> None:
    import json

    from mimir.plugins.manager import load_plugins
    from mimir.server import _handle_health

    manager = load_plugins(enable="cultivate")
    assert len(manager.plugins) == 1
    response = await _handle_health(SimpleNamespace(app={
        "plugin_manager": manager, "check_worker_executor_health": False,
    }))
    assert json.loads(response.text) == {"ok": True}
