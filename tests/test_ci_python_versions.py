"""Keep the reviewed Python coverage and interpreter selection honest."""

from __future__ import annotations

import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tomllib

from packaging.specifiers import SpecifierSet
import pytest
import yaml


ROOT = Path(__file__).resolve().parents[1]
JOBS = ("pytest", "pytest-core", "pytest-macos")


def _assert_matrix_matches(requires_python: str, versions: list[str]) -> None:
    # >=3.11 is open-ended; 3.13 is the reviewed coverage horizon for #1757.
    # Extend the horizon with future interpreter support, not the package bound.
    declared = SpecifierSet(requires_python)
    expected = {f"3.{minor}" for minor in range(14) if f"3.{minor}" in declared}
    assert expected <= set(versions), f"Missing Python coverage: {expected - set(versions)}"
    assert all(version in declared for version in versions), requires_python
    assert len(versions) == len(set(versions)), "Duplicate Python matrix entries"


@pytest.mark.parametrize("job_name", JOBS)
def test_ci_python_versions_match_package(job_name: str) -> None:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())
    workflow = yaml.safe_load((ROOT / ".github/workflows/tests.yml").read_text())
    job = workflow["jobs"][job_name]
    requires_python = project["project"]["requires-python"]
    assert requires_python == ">=3.11", "#1757 extends CI; do not narrow package support"
    versions = job["strategy"]["matrix"]["python-version"]
    if job_name != "pytest-macos":
        versions = [
            version for name in ("pytest", "pytest-core")
            for version in workflow["jobs"][name]["strategy"]["matrix"]["python-version"]
        ]
    _assert_matrix_matches(requires_python, versions)
    assert job["env"]["UV_PYTHON"] == "${{ matrix.python-version }}"
    assert job["strategy"]["matrix"]["python-version"] == {
        "pytest": ["3.11", "3.13"], "pytest-core": ["3.12"],
        "pytest-macos": ["3.11", "3.12", "3.13"],
    }[job_name]
    for step in job["steps"]:
        assert "UV_PYTHON" not in step.get("env", {}), "Do not override matrix selection"

    steps = job["steps"]
    verification = next(step for step in steps if step.get("name") == "Verify selected Python")
    assert steps.index(verification) > next(
        i for i, step in enumerate(steps) if step.get("run", "").startswith("uv sync ")
    )
    assert steps.index(verification) < next(
        i for i, step in enumerate(steps) if step.get("name") == "Run mimir test suite"
    )
    command = shlex.split(verification["run"])
    assert command[:4] == ["uv", "run", "python", "-c"]
    # Exercise the actual CI assertion without needing every interpreter locally.
    for version, expected_returncode in ((f"{sys.version_info.major}.{sys.version_info.minor}", 0), ("0.0", 1)):
        result = subprocess.run(
            [sys.executable, *command[3:]],
            env={**os.environ, "UV_PYTHON": version},
            capture_output=True,
            text=True,
        )
        assert result.returncode == expected_returncode, result.stderr

    # Assert the whole-suite check shape without changing test collection counts.
    if job_name == "pytest":
        jobs = workflow["jobs"]
        assert set(jobs) == {
            "package", "skill-conformance", "chainlink-cli-audit", "pytest",
            "pytest-worker-uid", "pytest-macos", "pytest-fresh-resolve", "pytest-enforced",
            "worklink-image-identity", "claude-code-extra-smoke", "frontend",
            "pytest-core", "pytest-312", "pytest-enforced-core",
            "pytest-cultivate-shadow", "pytest-cultivate-enforced",
        }
        suites = {
            "pytest": (35, "Run mimir test suite"),
            "pytest-macos": (35, "Run mimir test suite"),
            "pytest-worker-uid": (20, "Run mimir test suite as the non-owning worker uid"),
            "pytest-core": (15, "Run mimir test suite"),
            "pytest-enforced-core": (15, "Run mimir test suite (enforcement on)"),
            "pytest-cultivate-shadow": (18, "Run selected Cultivate shard"),
            "pytest-cultivate-enforced": (18, "Run selected Cultivate shard"),
            "pytest-fresh-resolve": (20, "Run mimir test suite against the fresh resolution"),
        }
        for name, (cap, suite_name) in suites.items():
            suite_job = jobs[name]
            assert suite_job["timeout-minutes"] == cap
            assert "name" not in suite_job  # Default check contexts use the job ids.
            suite_steps = suite_job["steps"]
            report = next(step for step in suite_steps if step.get("name") == "Report pytest worker capacity")
            suite = next(step for step in suite_steps if step.get("name") == suite_name)
            assert suite_steps.index(report) < suite_steps.index(suite)
            report_command = shlex.split(report["run"])
            assert report_command[-2] == "-c"
            assert "os.cpu_count()" in report_command[-1]
            assert "pytest_xdist_auto_num_workers" in report_command[-1]
            reported = subprocess.run(
                [sys.executable, "-c", report_command[-1]],
                capture_output=True, text=True, check=True,
            )
            assert "logical CPUs:" in reported.stdout
            assert "xdist -n auto workers:" in reported.stdout
            assert "--durations=25" in suite["run"]


@pytest.mark.parametrize("probe_status", [0, 37])
def test_macos_installs_and_probes_timeout_before_tests(tmp_path: Path, probe_status: int) -> None:
    workflow = yaml.safe_load((ROOT / ".github/workflows/tests.yml").read_text())
    steps = workflow["jobs"]["pytest-macos"]["steps"]
    install = next(step for step in steps if step.get("name") == "Install GNU timeout")
    suite = next(step for step in steps if step.get("name") == "Run mimir test suite")
    assert steps.index(install) < steps.index(suite)
    assert [shlex.split(line) for line in install["run"].splitlines() if line.strip()] == [
        ["brew", "install", "coreutils"], ["gtimeout", "--version"],
    ]
    # Execute the shipped step with fixture-owned tools: prove the readiness
    # probe is reached, and a broken install cannot silently pass its step.
    log = tmp_path / "calls"
    for name, status in (("brew", 0), ("gtimeout", probe_status)):
        tool = tmp_path / name
        tool.write_text(
            f'#!/bin/sh\nprintf "%s\\n" "{name} $*" >> "$PROBE_LOG"\nexit {status}\n'
        )
        tool.chmod(0o755)
    result = subprocess.run(
        ["/bin/bash", "-eo", "pipefail", "-c", install["run"]],
        env={**os.environ, "PATH": str(tmp_path), "PROBE_LOG": str(log)},
        capture_output=True, text=True,
    )
    assert result.returncode == probe_status, result.stderr
    assert log.read_text().splitlines() == ["brew install coreutils", "gtimeout --version"]


@pytest.mark.parametrize(
    "requires_python, versions",
    [
        (">=3.11", ["3.11", "3.12"]),
        (">=3.11", ["3.11", "3.13"]),
        (">=3.11", ["3.12", "3.13"]),
        (">=3.10", ["3.11", "3.12", "3.13"]),
        (">=3.12", ["3.11", "3.12", "3.13"]),
        (">=3.11,!=3.12.*", ["3.11", "3.12", "3.13"]),
    ],
)
def test_matrix_check_rejects_drift(requires_python: str, versions: list[str]) -> None:
    with pytest.raises(AssertionError):
        _assert_matrix_matches(requires_python, versions)


def test_hosted_macos_job_is_dispatch_only_and_not_a_verify_gate() -> None:
    """Hosted macOS is unpaid: it must not run on PRs, pushes or the merge queue.

    A job-level ``if`` makes GitHub report it as skipped there, which satisfies
    branch protection, while ``scripts/ci_verify.sh`` must not wait on it (it
    treats a skipped required check as inconclusive and would never finish).
    """
    workflow = yaml.safe_load((ROOT / ".github/workflows/tests.yml").read_text())
    assert workflow["jobs"]["pytest-macos"]["if"] == "github.event_name == 'workflow_dispatch'"
    verify = (ROOT / "scripts/ci_verify.sh").read_text()
    block = verify.split("REQUIRED_CHECKS = (", 1)[1].split("\n)\n", 1)[0]
    required = re.findall(r'^\s*"([^"]+)",\s*$', block, re.MULTILINE)
    assert "pytest (3.13)" in required and "worklink-image-identity" in required
    assert not [name for name in required if name.startswith("pytest-macos")]

