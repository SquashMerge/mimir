#!/usr/bin/env python3
"""Run one ratified acceptance target using the approved offline dependencies."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parents[1]
BASE = "87a12030be503360f71709f848270f803e414a9a"
SCRATCH = Path("/var/lib/mimir-worklink/daemon/tmp/opencode")
UV = "/usr/local/bin/uv"
UV_CACHE = "/var/lib/mimir-worklink/daemon/cache/uv"
SYSTEM_PATH = "/usr/bin:/bin"
PREFIX = "PR_REMEDIATION_EVIDENCE "
PYTEST = ("python3", "-m", "pytest", "-o", "addopts=", "-q", "-rA")
T = "plugins/cultivate/tests/"
P = T + "test_worklink_remediation_profile.py"
J = T + "test_worklink_remediation.py"
R = T + "test_worklink_remediation_runtime.py"
L = T + "test_pr_lease_retirement.py"
S = "plugins/cultivate/mimir_cultivate/defaults/skills/github-poller/tests/"
SAFE_GIT = "tests/test_worklink_safe_git.py::test_capture_rejects_invalid_branch_and_missing_remote"
POLLER = S + "test_github_poller_own_feedback.py::test_missing_feedback_id_cannot_enter_remediation"
DAEMON = T + "test_worklink_daemon_config.py::test_closed_environment_exact_values_and_no_parent_changes"
RECOVERY = T + "test_repository.py::test_repo_test_recovery_requires_confirmed_worker_retirement"
RECOVERY_CASES = tuple(f"{RECOVERY}[{case}]" for case in
                       ("None", "unknown worker id", "cleanup unverified"))
POLLERS = (S + "test_github_poller_worklink_ownership.py", POLLER)
INGRESS = tuple(f"{J}::{name}" for name in (
    "test_triage", "test_attach_at_both_emitters", "test_poller_rpc", "test_poller_turn_receipt",
    "test_ingress_lifecycle", "test_transport_receipt_boundary", "test_owner_lifecycle",
    "test_inbox_consumption", "test_claim_fairness", "test_parked_owner_releases_only_local_slot",
    "test_owner_compatibility", "test_core_pr_preparation", "test_controller_default_inventory",
    "test_controller_bundle_package",
))
TARGETS = {
    "profile": ((P,),),
    "ingress": (INGRESS, POLLERS),
    "controller": ((J, SAFE_GIT), POLLERS),
    "managed": ((R, DAEMON),),
    "retirement": ((L, RECOVERY, T + "test_defaults.py"),),
}


def _git(*args: str) -> bytes:
    return subprocess.check_output(
        ("/usr/bin/git", "-C", str(ROOT), *args),
        env={"PATH": SYSTEM_PATH, "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null"},
    )


def _manifest(name: str) -> bool:
    return Path(name).name in {"pyproject.toml", "uv.lock", "uv.toml", ".python-version"}


def prepare(root: Path) -> dict[str, str]:
    """Install the immutable source artifact, never build the slice's source."""
    approved = set(filter(_manifest, _git("ls-tree", "-r", "--name-only", BASE).decode().splitlines()))
    current = set(filter(_manifest, _git("ls-files", "--cached", "--others", "--exclude-standard")
                         .decode().splitlines()))
    if current != approved or any(
        (ROOT / name).is_symlink() or (ROOT / name).read_bytes() != _git("show", f"{BASE}:{name}")
        for name in approved
    ):
        raise RuntimeError("dependency or build manifests differ from the approved base")
    source = root / "approved-source"
    source.mkdir()
    with subprocess.Popen(
        ("/usr/bin/git", "-C", str(ROOT), "archive", BASE), stdout=subprocess.PIPE,
        env={"PATH": SYSTEM_PATH, "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"},
    ) as archive:
        with tarfile.open(fileobj=archive.stdout, mode="r|") as tree:
            tree.extractall(source, filter="data")
        if archive.wait():
            raise RuntimeError("could not export approved dependencies")
    home = root / "home"
    home.mkdir()
    temp = root / "tmp"
    temp.mkdir()
    runtime = root / "runtime"
    env = {"PATH": SYSTEM_PATH, "HOME": str(home), "TMPDIR": str(temp), "LC_ALL": "C.UTF-8",
           "XDG_CONFIG_HOME": str(home / "config"), "XDG_DATA_HOME": str(home / "data"),
           "XDG_STATE_HOME": str(home / "state"), "XDG_CACHE_HOME": str(home / "cache")}
    subprocess.run(
        (UV, "sync", "--locked", "--offline", "--all-packages", "--extra", "dev", "--extra",
         "bench", "--no-editable"),
        cwd=source, env={**env, "UV_PROJECT_ENVIRONMENT": str(runtime), "UV_CACHE_DIR": UV_CACHE,
                         "UV_LINK_MODE": "copy", "UV_PYTHON_DOWNLOADS": "never",
                         "UV_PYTHON": str(Path(sys.executable).resolve(strict=True))},
        check=True,
    )
    runner = root / "runner"
    runner.mkdir()
    reporter = runner / "pr_remediation_pytest_evidence.py"
    shutil.copyfile(ROOT / "scripts" / reporter.name, reporter)
    reporter.chmod(0o444)
    runner.chmod(0o555)
    python = runtime / "bin/python3"
    env.update(
        PATH=f"{python.parent}:{SYSTEM_PATH}",
        PYTHONPATH=os.pathsep.join(map(str, (ROOT, ROOT / "plugins/cultivate", runner))),
        PYTEST_ADDOPTS="", PYTEST_PLUGINS="pr_remediation_pytest_evidence",
        PYTHONDONTWRITEBYTECODE="1", PYTHONNOUSERSITE="1",
        MIMIR_PLUGINS="cultivate", GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL="/dev/null",
        GIT_TERMINAL_PROMPT="0", GIT_CONFIG_COUNT="1",
        GIT_CONFIG_KEY_0="maintenance.auto", GIT_CONFIG_VALUE_0="false",
    )
    check = """
from importlib import metadata, util
import json
from pathlib import Path
import sys
import pytest
print(json.dumps([sys.executable, sys.base_prefix, pytest.__file__,
                  *(util.find_spec(n).origin for n in ('mimir', 'mimir_cultivate')),
                  str(metadata.distribution('mimir-cultivate').locate_file(''))]))
"""
    info = json.loads(subprocess.check_output(
        (str(python), "-c", check), env=env, cwd=ROOT, text=True,
    ))
    expected = [str(ROOT / "mimir/__init__.py"), str(ROOT / "plugins/cultivate/mimir_cultivate/__init__.py")]
    if (info[0] != str(python) or info[3:5] != expected or
            not all(Path(info[i]).resolve().is_relative_to(runtime) for i in (2, 5))):
        raise RuntimeError("prepared pytest or current-worktree imports do not match")
    return env


def validate_evidence(
    output: str, selectors: tuple[str, ...], env: dict[str, str], *,
    required: tuple[str, ...] = (),
) -> dict:
    reports = [json.loads(line.removeprefix(PREFIX)) for line in output.splitlines()
               if line.startswith(PREFIX)]
    if len(reports) != 1:
        raise RuntimeError("missing or duplicate pytest evidence")
    report = reports[0]
    collected = report["collected"]
    origins = {"mimir": ROOT / "mimir/__init__.py",
               "mimir_cultivate": ROOT / "plugins/cultivate/mimir_cultivate/__init__.py"}
    expected = {
        "argv": [*PYTEST[1:], *selectors],
        "executable": str(Path(env["PATH"].split(":")[0]) / "python3"),
        "imports": {key: str(path) for key, path in origins.items()},
        "lock": hashlib.sha256((ROOT / "uv.lock").read_bytes()).hexdigest(),
        "profile": hashlib.sha256((ROOT / ("plugins/cultivate/mimir_cultivate/worklink/"
                                         "remediation_profile.py")).read_bytes()).hexdigest(),
        "selection": env.get("MIMIR_REMEDIATION_EVIDENCE", ""),
        "exit": 0,
    }
    for key, value in expected.items():
        if report.get(key) != value:
            raise RuntimeError(f"pytest evidence mismatch: {key}")
    def matches(node: str, selector: str) -> bool:
        return node == selector or node.startswith((selector + "::", selector + "["))

    if (not collected or len(set(collected)) != len(collected)
            or any(not any(matches(node, selector) for node in collected)
                   for selector in (*selectors, *required))
            or any(not any(matches(node, selector) for selector in selectors) for node in collected)
            or (env.get("MIMIR_REMEDIATION_EVIDENCE") in {"profile", "managed"} and report["deselected"])
            or set(report["reports"]) != set(collected)):
        raise RuntimeError("missing, deselected or unexpected required pytest cases")
    for node in collected:
        if report["reports"][node] != [
            [phase, "passed", False] for phase in ("setup", "call", "teardown")
        ]:
            raise RuntimeError(f"required pytest case did not pass: {node}")
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", choices=TARGETS)
    target = parser.parse_args().target
    try:
        with tempfile.TemporaryDirectory(prefix="remediation-acceptance-", dir=SCRATCH) as directory:
            root = Path(directory)
            env = prepare(root)
            if target in {"profile", "managed"}:
                env["MIMIR_REMEDIATION_EVIDENCE"] = target
            try:
                for selectors in TARGETS[target]:
                    command = (*PYTEST, *selectors)
                    print("+", " ".join(command), flush=True)
                    result = subprocess.run(command, cwd=ROOT, env=env, stdout=subprocess.PIPE,
                                            stderr=subprocess.STDOUT, text=True, check=False)
                    print(result.stdout, end="", flush=True)
                    if result.returncode:
                        return result.returncode
                    required = RECOVERY_CASES if RECOVERY in selectors else ()
                    validate_evidence(result.stdout, selectors, env, required=required)
            finally:
                (root / "runner").chmod(0o700)
    except (OSError, RuntimeError, ValueError, subprocess.CalledProcessError) as exc:
        print(f"remediation {target}: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
