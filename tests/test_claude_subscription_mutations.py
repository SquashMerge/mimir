from __future__ import annotations

from dataclasses import dataclass
import csv
from importlib import metadata
import os
from pathlib import Path
import shutil
import subprocess
import sys
import sysconfig
import tomllib

import pytest


ROOT = Path(__file__).resolve().parents[1]
CULTIVATE = "plugins/cultivate/mimir_cultivate/"


@dataclass(frozen=True)
class Mutation:
    name: str
    path: str
    edits: tuple[tuple[str, str], ...]
    test: str
    assertion: str
    # Why the mapped test can only run on Linux; empty when it runs anywhere.
    linux_only: str = ""


# The non-dry-run leaf path recovers admission, reads the PR ledger and claims
# under Worklink's protected PR control lock. Its no-follow directory walk needs
# O_PATH, and the controller it models drops to the worklink uid: both Linux.
_PROTECTED_LEAF_RUN = "the non-dry-run Worklink leaf path needs Linux O_PATH and uid drop"

MUTATIONS = (
    Mutation(
        "old-class-compute-selection", CULTIVATE + "worklink/orchestrator.py",
        # The first-run selection (the CI-resume path repeats the condition).
        (('elif execution.home_projection_profile != "none":\n            from .identities import get_identities',
          'elif backend.__class__.__name__ == "OpenCodeBackend":\n            from .identities import get_identities'),),
        "tests/test_worklink_orchestrator.py::test_claude_compute_selection_uses_capabilities",
        "assert requested_uids == [4242]",
    ),
    Mutation(
        "old-name-uid-drop", CULTIVATE + "worklink/orchestrator.py",
        (('or execution.home_projection_profile != "none"\n        )',
          'or backend.name == "opencode"\n        )'),),
        "tests/test_worklink_orchestrator.py::test_claude_uid_drop_uses_capabilities",
        'assert checkout_requests[0]["worker_eligible"] is True',
        linux_only=_PROTECTED_LEAF_RUN,
    ),
    Mutation(
        "old-name-containment", CULTIVATE + "worklink/compute.py",
        (('if spec.execution.home_projection_profile != "none":',
          'if self.name == "opencode":'),),
        "tests/test_worklink_claude_code.py::test_claude_containment_does_not_depend_on_compute_name",
        "controller fallback",
    ),
    Mutation(
        "leaf-github-credential-leak", CULTIVATE + "claude_code.py",
        (("if EPIC_CREDENTIALS.intersection(pass_env):",
          "if False and EPIC_CREDENTIALS.intersection(pass_env):"),),
        "tests/test_claude_code.py::test_claude_leaf_rejects_epic_credentials",
        "DID NOT RAISE",
    ),
    Mutation(
        "dual-spawn-registration", CULTIVATE + "policy.py",
        (("for name, declaration in sorted(_TOOL_DECLARATIONS.items()):",
          'for name, declaration in sorted(_TOOL_DECLARATIONS.items()) + '
          '[("spawn_claude_code", _TOOL_DECLARATIONS["spawn_open_code"])]:'),
         ('if name == "spawn_open_code" and claude_route:',
          'if False and name == "spawn_open_code" and claude_route:')),
        "tests/test_spawn_claude_code.py::test_claude_spawn_surface_is_route_exclusive",
        'assert "spawn_open_code" not in selected.tools',
    ),
    Mutation(
        "unconditional-opencode-install", CULTIVATE + "docker/base.sh",
        (('if [ "$MIMIR_ENABLE_OPENCODE" = "1" ]; then', "if true; then"),),
        "tests/test_root_dockerfile.py::test_claude_route_does_not_install_opencode",
        "assert installs ==",
    ),
    Mutation(
        "unconditional-claude-install", CULTIVATE + "docker/base.sh",
        (('if [ "${MIMIR_WORKLINK_HOST:-opencode}" = claude_code ]; then', "if true; then"),),
        "tests/test_root_dockerfile.py::test_legacy_routes_do_not_install_claude[1]",
        "assert len(installs) == 2 * int(enabled)",
    ),
)


@pytest.fixture
def disposable_repository(tmp_path: Path) -> Path:
    """Copy source and tests, never the active checkout's Git or runtime state."""
    destination = tmp_path / "repository"
    destination.mkdir()
    for name in ("mimir", "plugins", "tests", "scripts", "deploy"):
        shutil.copytree(
            ROOT / name, destination / name,
            ignore=shutil.ignore_patterns(
                "__pycache__", "*.pyc", ".pytest_cache", ".venv", "node_modules",
            ),
        )
    for name in ("Dockerfile", "pyproject.toml", "uv.lock"):
        shutil.copy2(ROOT / name, destination / name)
    plugin = destination / "plugins/cultivate"
    configuration = tomllib.loads((plugin / "pyproject.toml").read_text())
    project = configuration["project"]
    # Reproduce the wheel's resource layout and inventory from its declaration,
    # not from an optional installation in the interpreter running these tests.
    includes = configuration["tool"]["hatch"]["build"]["targets"]["wheel"]["force-include"]
    for source, target in includes.items():
        source_path, target_path = plugin / source, plugin / target
        if source_path == target_path:
            continue
        target_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source_path, target_path)
    distribution = plugin / f"mimir_cultivate-{project['version']}.dist-info"
    distribution.mkdir()
    (distribution / "METADATA").write_text(
        f"Metadata-Version: 2.1\nName: {project['name']}\nVersion: {project['version']}\n"
    )
    entries = project["entry-points"]["mimir.plugins"]
    (distribution / "entry_points.txt").write_text(
        "[mimir.plugins]\n" + "".join(f"{name} = {value}\n" for name, value in entries.items())
    )
    with (distribution / "RECORD").open("w", newline="") as stream:
        writer = csv.writer(stream)
        for path in sorted((plugin / "mimir_cultivate").rglob("*")):
            if path.is_file():
                writer.writerow((path.relative_to(plugin).as_posix(), "", ""))

    # Start children without site initialization. Mirror dependencies but omit
    # ambient Cultivate metadata, so neither missing nor installed workspace
    # metadata can change discovery or create duplicate plugin candidates.
    dependencies = destination / "dependencies"
    dependencies.mkdir()
    for library in {sysconfig.get_path("purelib"), sysconfig.get_path("platlib")}:
        for path in Path(library).iterdir():
            if path.name.endswith((".dist-info", ".egg-info")):
                name = metadata.PathDistribution(path).metadata.get("Name", "")
                if name.lower().replace("_", "-") == "mimir-cultivate":
                    continue
            target = dependencies / path.name
            if not target.exists():
                target.symlink_to(path, target_is_directory=path.is_dir())
    return destination


def run_control(repository: Path, mutation: Mutation, stage: str) -> subprocess.CompletedProcess:
    env = dict(os.environ)
    env.pop("PYTEST_ADDOPTS", None)
    env.pop("MIMIR_PLUGINS", None)
    env.pop("MIMIR_ACCESS_CONTROL_ENFORCED", None)
    env.pop("PYTHONPATH", None)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    # Use a fixture-owned, non-symlinked base: inherited TMPDIR may have a
    # symlinked session home, which the real issue-resource lock rightly refuses.
    result = subprocess.run(
        [sys.executable, "-S", "-c", """
from pathlib import Path
import runpy
import sys

repository = Path(sys.argv.pop(1))
sys.path[:0] = [str(repository), str(repository / "plugins/cultivate"),
               str(repository / "dependencies")]
from importlib import metadata
import mimir_cultivate
from mimir.plugins.discovery import enabled_plugins

assert Path(mimir_cultivate.__file__).is_relative_to(repository)
candidates = enabled_plugins(enable="cultivate")
assert len(candidates) == 1 and candidates[0].name == "cultivate"
assert Path(candidates[0].entry_point.dist.locate_file("")).is_relative_to(repository)
assert metadata.version("mimir-cultivate") == candidates[0].version
sys.argv[0] = "pytest"
runpy.run_module("pytest", run_name="__main__")
""", str(repository), "-q", "--tb=short", "-o", "addopts=",
         # Own the child temp root as well as its source tree. Worklink's
         # inherited TMPDIR may sit behind execute-only home ancestors; the
         # fail-closed resource lock must be able to open every ancestor.
         "--basetemp", str(repository.parent / f"pytest-{stage}"),
         mutation.test],
        cwd=repository, env=env, text=True, stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, timeout=180,
    )
    (repository.parent / f"{mutation.name}-{stage}.log").write_text(result.stdout)
    return result


def test_subscription_mutation_child_owns_temporary_root(tmp_path, monkeypatch):
    repository = tmp_path / "repository"
    repository.mkdir()
    monkeypatch.setenv("TMPDIR", str(tmp_path / "unrelated-runtime-home"))
    calls = []

    def run(argv, **kwargs):
        calls.append((argv, kwargs))
        return subprocess.CompletedProcess(argv, 0, stdout="1 passed\n")

    monkeypatch.setattr(subprocess, "run", run)
    mutation = MUTATIONS[0]
    for stage in ("baseline", "mutant", "restored"):
        run_control(repository, mutation, stage)
        argv, kwargs = calls[-1]
        base = Path(argv[argv.index("--basetemp") + 1])
        assert base == tmp_path / f"pytest-{stage}"
        assert kwargs["cwd"] == repository
    assert len({argv[argv.index("--basetemp") + 1] for argv, _ in calls}) == 3


@pytest.mark.parametrize("mutation", [
    pytest.param(mutation, id=mutation.name, marks=pytest.mark.skipif(
        sys.platform != "linux", reason=f"Linux-only: {mutation.linux_only}",
    ) if mutation.linux_only else ())
    for mutation in MUTATIONS
])
def test_reversible_subscription_mutation(disposable_repository: Path, mutation: Mutation) -> None:
    repository = disposable_repository
    path = repository / mutation.path
    original = path.read_bytes()
    baseline = run_control(repository, mutation, "baseline")
    assert baseline.returncode == 0, baseline.stdout
    assert "1 passed" in baseline.stdout and "skipped" not in baseline.stdout, baseline.stdout

    changed = original.decode()
    for before, after in mutation.edits:
        assert changed.count(before) == 1, (mutation.name, before)
        changed = changed.replace(before, after)
    try:
        path.write_text(changed)
        # A mutant must remain executable; collection/import/syntax failures
        # cannot stand in for the mapped behavioral assertion.
        if path.suffix == ".py":
            compile(changed, str(path), "exec")
        else:
            subprocess.run(["sh", "-n", str(path)], check=True)
        mutant = run_control(repository, mutation, "mutant")
    finally:
        path.write_bytes(original)
    assert path.read_bytes() == original
    restored = run_control(repository, mutation, "restored")
    assert restored.returncode == 0, restored.stdout
    assert "1 passed" in restored.stdout and "skipped" not in restored.stdout, restored.stdout
    assert mutant.returncode == 1, mutant.stdout
    assert "1 failed" in mutant.stdout and "ERROR" not in mutant.stdout, mutant.stdout
    assert mutation.assertion in mutant.stdout, mutant.stdout
    assert any(message in mutant.stdout for message in (
        "AssertionError", "DID NOT RAISE", "\nE   assert ", "\nE   Failed: controller fallback",
    )), mutant.stdout
