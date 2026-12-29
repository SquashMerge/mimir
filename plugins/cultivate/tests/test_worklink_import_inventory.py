"""Ensure Worklink helpers can import Cultivate without the model tool stack."""

from __future__ import annotations

import ast
from pathlib import Path
import re
import subprocess
import sys

import pytest


ROOT = Path(__file__).resolve().parents[3]
PROVIDER = Path(__file__).resolve().parents[1] / "mimir_cultivate"
RETIRED = ("mimir.worklink", "mimir.contained_execution", "mimir.opencode_config")
RETIRED_TYPES = frozenset({
    "RepoPRAction", "RepoPRActionScope", "RepoPRScopeProvenance",
    "RepoPRScopeRegistry", "RepoReviewState", "RetainedFactoryScope",
    "ServerDiscoveredPRStates", "ServerDiscoveredPRScopeStore",
})

REGISTRATION = "mimir_cultivate.registration"
LANGCHAIN = ("langchain", "langchain_core", "langgraph", "langsmith")

# Import targets of -m and -c subprocesses. Check the imports without starting
# services, accessing operator credentials, or running checkout operations.
WORKLINK_PROCESS_MODULES = {
    "mimir_cultivate",
    "mimir_cultivate.worklink.daemon_sessions",  # worker_exec.py
    "mimir_cultivate.worklink.jobs",  # worklink-job and the jobs.py service launchers
    "mimir_cultivate.worklink.worker_exec",  # service.sh, factory-file child, autonomy.py restore
    "mimir_cultivate.worklink.daemon_service",  # worklink-opencode-service and supervisor
    "mimir_cultivate.worklink.daemon_login",  # worklink-opencode-login
    "mimir_cultivate.worklink.factory_intake",  # worker_python_argv targets
    "mimir_cultivate.worklink.factory_control_output",
    "mimir_cultivate.worklink.claude_factory_host",
    "mimir_cultivate.worklink.factory_store",
    "mimir_cultivate.install_identity",  # executor.sh
    "mimir_cultivate.worklink.identities",  # autonomy.py restore
    "mimir_cultivate.setup",  # setup.py: Codex auth and toolchain environment
    "mimir_cultivate.repository",  # setup.py: PR lease and repository binding probes
    "mimir_cultivate.worklink.backends.registry",  # setup.py: toolchain environment
    "mimir_cultivate.opencode",  # setup.py: OpenCode daemon probe
    "mimir_cultivate.worklink.daemon_gate",  # setup.py: OpenCode daemon probe, worklink-daemon-gate
    "mimir_cultivate.worklink.worker_client",  # setup.py: executor identity probe
}

# The setup probes need functions from modules that also define model tools.
# They may load LangChain through those tools, but must still skip registration.
LANGCHAIN_EXCEPTIONS = {
    "mimir_cultivate.repository",  # PR lease and binding helpers share the repo_* tool module.
    # setup.py's OpenCode daemon and Codex login probes need resolve_daemon_model and _jwt_exp.
    "mimir_cultivate.opencode",
    "mimir_cultivate.worklink.backends.registry",  # WorklinkConfig imports the OpenCode backend.
}

_CULTIVATE_MODULE = r"mimir_cultivate(?:\.[A-Za-z_]\w*)*"
# Match shell command text and JSON-form Docker arguments.
_SCRIPT_MODULE_TARGET = re.compile(
    rf"""(?<![\w-])-m(?:["']?\s+|["']\s*,\s*)["']?({_CULTIVATE_MODULE})(?![\w.-])"""
)


def _package_modules() -> set[str]:
    modules = set()
    for path in PROVIDER.rglob("*.py"):
        # Docker scripts and bundled poller skills are resources, not Python packages.
        if not (path.parent / "__init__.py").is_file():
            continue
        module_path = path.parent if path.name == "__init__.py" else path.with_suffix("")
        modules.add(".".join(module_path.relative_to(PROVIDER.parent).parts))
    return modules


def _python_launch_targets(path: Path) -> set[str]:
    targets = set()
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in ast.walk(tree):
        match node:
            case ast.Call(
                func=ast.Name(id="worker_python_argv") | ast.Attribute(attr="worker_python_argv"),
                args=[ast.Constant(value=str(target)), *_],
            ):
                targets.add(target)
            case ast.List(elts=argv) | ast.Tuple(elts=argv) | ast.Call(args=argv):
                for flag, argument in zip(argv, argv[1:]):
                    if (isinstance(flag, ast.Constant) and flag.value == "-m"
                            and isinstance(argument, ast.Constant) and isinstance(argument.value, str)
                            and re.fullmatch(_CULTIVATE_MODULE, argument.value)):
                        targets.add(argument.value)
            case ast.Constant(value=str(script)):
                targets.update(_SCRIPT_MODULE_TARGET.findall(script.replace("\\\n", "")))
    return targets


_CHECK_IMPORTS = """
import importlib
import os
from pathlib import Path
import runpy
import sys

provider_root, module, *forbidden = sys.argv[1:]
cli_args = None
if "--" in forbidden:
    separator = forbidden.index("--")
    cli_args = forbidden[separator + 1:]
    forbidden = forbidden[:separator]
importers = {}


def watched_prefix(name):
    return next((prefix for prefix in forbidden
                 if name == prefix or name.startswith(prefix + ".")), None)


class ImportObserver:
    def find_spec(self, fullname, path=None, target=None):
        prefix = watched_prefix(fullname)
        if prefix and prefix not in importers:
            frame = sys._getframe(1)
            while frame is not None:
                importer = frame.f_globals["__name__"]
                if not importer.startswith(("_frozen_importlib", "importlib.")):
                    importers[prefix] = importer
                    break
                frame = frame.f_back
        # Observe the request without changing import resolution.
        return None


sys.meta_path.insert(0, ImportObserver())
import mimir_cultivate

origin = Path(mimir_cultivate.__file__).resolve()
assert origin.is_relative_to(provider_root), (
    f"Expected mimir_cultivate beneath {provider_root}, imported {origin}"
)

if cli_args is None:
    importlib.import_module(module)
else:
    for key in ("WORKLINK_JOB_SOCKET", "WORKLINK_JOB_AUTH", "WORKLINK_JOB_HOST_SOCKET"):
        os.environ.pop(key, None)
    sys.argv = [module, *cli_args]
    try:
        runpy.run_module(module, run_name="__main__", alter_sys=True)
    except SystemExit as exc:
        assert exc.code == 1, f"{module}: expected exit 1, got {exc.code!r}"
    else:
        raise AssertionError(f"{module}: expected exit 1, CLI returned without exiting")

loaded = {prefix for name in sys.modules if (prefix := watched_prefix(name))}
assert not loaded, "\\n".join(
    f"{module}: {prefix} imported by {importers.get(prefix, 'interpreter startup')}"
    for prefix in sorted(loaded)
)
"""


def test_retired_core_sources_are_absent() -> None:
    assert not tuple((ROOT / "mimir/worklink").rglob("*.py"))
    assert not (ROOT / "mimir/contained_execution.py").exists()
    assert not (ROOT / "mimir/opencode_config.py").exists()


def test_provider_imports_do_not_point_back_to_retired_core() -> None:
    for path in PROVIDER.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"), filename=str(path))):
            if isinstance(node, ast.Import):
                imports = (alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.level == 0:
                if node.module == "mimir.models":
                    assert RETIRED_TYPES.isdisjoint(alias.name for alias in node.names), path
                imports = (node.module or "",)
            else:
                continue
            assert all(not (name == old or name.startswith(old + "."))
                       for name in imports for old in RETIRED), path


def test_worklink_process_targets_are_in_inventory() -> None:
    targets = set()
    for path in PROVIDER.rglob("*.py"):
        targets.update(_python_launch_targets(path))

    script_paths = {
        *PROVIDER.parent.rglob("*.sh"),
        *PROVIDER.parent.rglob("Dockerfile*"),
        # Docker also installs extensionless launchers such as worklink-job.
        *(path for path in (PROVIDER / "docker").rglob("*") if not path.suffix),
    }
    for path in script_paths:
        if path.is_file():
            script = path.read_text(encoding="utf-8").replace("\\\n", "")
            targets.update(_SCRIPT_MODULE_TARGET.findall(script))

    assert targets, f"No Worklink Python launch targets found under {PROVIDER.parent}"
    missing = targets - WORKLINK_PROCESS_MODULES
    assert not missing, f"Missing from WORKLINK_PROCESS_MODULES: {', '.join(sorted(missing))}"


@pytest.mark.parametrize("module", sorted(_package_modules() | WORKLINK_PROCESS_MODULES))
def test_cultivate_module_import_in_fresh_process(module: str) -> None:
    forbidden = [] if module == REGISTRATION else [REGISTRATION]
    if module in WORKLINK_PROCESS_MODULES - LANGCHAIN_EXCEPTIONS:
        forbidden.extend(LANGCHAIN)
    result = subprocess.run(
        [sys.executable, "-I", "-c", _CHECK_IMPORTS, str(PROVIDER), module, *forbidden],
        capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    ("module", "args", "stdin", "error"),
    [
        ("mimir_cultivate.worklink.jobs", ("wait", "abc"), "", "session job request refused"),
        ("mimir_cultivate.worklink.daemon_sessions", (), "not JSON", None),
    ],
)
def test_worklink_cli_in_fresh_process(
    module: str, args: tuple[str, ...], stdin: str, error: str | None,
) -> None:
    result = subprocess.run(
        [sys.executable, "-I", "-c", _CHECK_IMPORTS, str(PROVIDER), module,
         REGISTRATION, *LANGCHAIN, "--", *args],
        input=stdin, capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stderr
    if error is not None:
        assert error in result.stderr
