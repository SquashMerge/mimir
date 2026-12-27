"""Keep the reviewed Python coverage and interpreter selection honest."""

from __future__ import annotations

import json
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


def _macos_versions(job: dict, event: str) -> list[str]:
    """The versions the macOS job runs for an event, read from its matrix expression."""
    match = re.fullmatch(
        r"\$\{\{ fromJSON\(github\.event_name == 'pull_request' && '(\[.+?\])' \|\| '(\[.+?\])'\) \}\}",
        job["strategy"]["matrix"]["python-version"],
    )
    assert match, "Only pull requests may run fewer macOS versions"
    return json.loads(match[1 if event == "pull_request" else 2])


@pytest.mark.parametrize("job_name", JOBS)
def test_ci_python_versions_match_package(job_name: str) -> None:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())
    workflow = yaml.safe_load((ROOT / ".github/workflows/tests.yml").read_text())
    job = workflow["jobs"][job_name]
    requires_python = project["project"]["requires-python"]
    assert requires_python == ">=3.11", "#1757 extends CI; do not narrow package support"
    versions = job["strategy"]["matrix"]["python-version"]
    if job_name == "pytest-macos":
        versions = _macos_versions(job, "merge_group")
    else:
        versions = [
            version for name in ("pytest", "pytest-core")
            for version in workflow["jobs"][name]["strategy"]["matrix"]["python-version"]
        ]
    _assert_matrix_matches(requires_python, versions)
    assert job["env"]["UV_PYTHON"] == "${{ matrix.python-version }}"
    if job_name != "pytest-macos":
        assert job["strategy"]["matrix"]["python-version"] == {
            "pytest": ["3.11", "3.13"], "pytest-core": ["3.12"],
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
            "pytest-worker-uid", "pytest-macos", "pytest-macos-queue-only",
            "pytest-fresh-resolve", "pytest-enforced",
            "worklink-image-identity", "claude-code-extra-smoke", "frontend",
            "pytest-core", "pytest-312", "pytest-enforced-core",
            "pytest-cultivate-shadow", "pytest-cultivate-enforced",
        }
        suites = {
            "pytest": (35, "Run mimir test suite"),
            "pytest-macos": (240, "Run mimir test suite"),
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


def test_macos_does_not_restore_the_actions_uv_cache_into_the_shared_runner_cache() -> None:
    """The self-hosted macOS runner keeps one persistent uv cache for every matrix job.

    Restoring the Actions cache into it from three concurrent jobs corrupted a cached
    wheel ("Metadata field Name not found"), so the job must rely on the local cache.
    """
    workflow = yaml.safe_load((ROOT / ".github/workflows/tests.yml").read_text())
    job = workflow["jobs"]["pytest-macos"]
    assert "self-hosted" in job["runs-on"]
    uv = next(step for step in job["steps"] if step.get("uses", "").startswith("astral-sh/setup-uv@"))
    assert uv["with"]["enable-cache"] is False
    assert "cache-dependency-glob" not in uv["with"]


@pytest.mark.parametrize(
    "preinstalled, brew_status, probe_status, expected_status, expected_calls",
    [
        # Self-hosted runner: coreutils is preinstalled and Homebrew is not
        # writable, so brew must not run; the readiness probe still decides.
        (True, 0, 0, 0, ["gtimeout --version"]),
        (True, 0, 37, 37, ["gtimeout --version"]),
        # Missing gtimeout: install it, and a broken install cannot silently pass.
        (False, 0, 0, 0, ["brew install coreutils", "gtimeout --version"]),
        (False, 23, 0, 23, ["brew install coreutils"]),
    ],
)
def test_macos_installs_and_probes_timeout_before_tests(
    tmp_path: Path, preinstalled: bool, brew_status: int, probe_status: int,
    expected_status: int, expected_calls: list[str],
) -> None:
    workflow = yaml.safe_load((ROOT / ".github/workflows/tests.yml").read_text())
    steps = workflow["jobs"]["pytest-macos"]["steps"]
    install = next(step for step in steps if step.get("name") == "Install GNU timeout")
    suite = next(step for step in steps if step.get("name") == "Run mimir test suite")
    assert steps.index(install) < steps.index(suite)
    assert [shlex.split(line) for line in install["run"].splitlines() if line.strip()] == [
        ["command", "-v", "gtimeout", ">/dev/null", "||", "brew", "install", "coreutils"],
        ["gtimeout", "--version"],
    ]
    # Execute the shipped step with fixture-owned tools. A successful brew
    # "installs" gtimeout by creating it, as the real formula would.
    log = tmp_path / "calls"
    gtimeout = (
        f'#!/bin/sh\nprintf "%s\\n" "gtimeout $*" >> "$PROBE_LOG"\nexit {probe_status}\n'
    )
    brew = tmp_path / "brew"
    brew.write_text(
        '#!/bin/sh\nprintf "%s\\n" "brew $*" >> "$PROBE_LOG"\n'
        + (f"cat > \"$(dirname \"$0\")/gtimeout\" <<'EOF'\n{gtimeout}EOF\n"
           f"chmod 755 \"$(dirname \"$0\")/gtimeout\"\n" if brew_status == 0 else "")
        + f"exit {brew_status}\n"
    )
    brew.chmod(0o755)
    if preinstalled:
        (tmp_path / "gtimeout").write_text(gtimeout)
        (tmp_path / "gtimeout").chmod(0o755)
    result = subprocess.run(
        ["/bin/bash", "-eo", "pipefail", "-c", install["run"]],
        env={**os.environ, "PATH": f"{tmp_path}:/usr/bin:/bin", "PROBE_LOG": str(log)},
        capture_output=True, text=True,
    )
    assert result.returncode == expected_status, result.stderr
    assert log.read_text().splitlines() == expected_calls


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


def test_pull_requests_defer_other_macos_versions_to_the_merge_queue() -> None:
    """A pull request reports every required macOS check but occupies one macOS runner."""
    jobs = yaml.safe_load((ROOT / ".github/workflows/tests.yml").read_text())["jobs"]
    macos, deferred = jobs["pytest-macos"], jobs["pytest-macos-queue-only"]
    tested = _macos_versions(macos, "pull_request")
    assert tested == ["3.13"]
    # Together they report exactly the names that the merge queue proves, each once.
    # An unreported required name would keep every pull request out of the queue.
    reported = tested + deferred["strategy"]["matrix"]["python-version"]
    assert sorted(reported) == sorted(_macos_versions(macos, "merge_group"))
    assert "name" not in macos
    assert deferred["name"] == "pytest-macos (${{ matrix.python-version }})"
    # Outside a pull request this job must not report success for an untested version.
    assert deferred["if"] == "${{ github.event_name == 'pull_request' }}"
    assert deferred["runs-on"].startswith("ubuntu-")


def test_macos_job_runs_on_the_self_hosted_runner_under_the_shared_lease() -> None:
    """Hosted macOS is unpaid; the job runs on the project's self-hosted runner.

    Admission is the repository's fork-PR approval setting, not a workflow
    condition: a fork run a maintainer approves must still produce the required
    ``pytest-macos (3.x)`` check runs, so the job carries no head-repository guard.
    """
    job = yaml.safe_load((ROOT / ".github/workflows/tests.yml").read_text())["jobs"]["pytest-macos"]
    assert job["runs-on"] == ["self-hosted", "macOS", "mimir-local"]
    assert "if" not in job  # an approved fork run must produce the required checks
    # The job budget includes waiting for the lease, so it must cover the lease timeout.
    assert job["timeout-minutes"] * 60 >= int(job["env"]["MIMIR_HEAVY_LOCK_TIMEOUT"])
    # A shared machine: the core suite takes the host's heavy-run lease (an absolute
    # path, since the runner user's HOME differs) and xdist is capped below one worker
    # per logical CPU.
    env = job["env"]
    assert env["MIMIR_HEAVY_LOCK_FILE"] == "/Users/Shared/mimir-heavy-locks/heavy.lock"
    assert env["MIMIR_HEAVY_MAIN_SLOTS"] == "3"
    assert env["MIMIR_HEAVY_TIER"] == "medium"
    # Three medium holders x 4 workers fit the shared 18-core host with headroom.
    assert int(env["PYTEST_XDIST_AUTO_NUM_WORKERS"]) <= 4
    suite = next(step for step in job["steps"] if step.get("name") == "Run mimir test suite")
    assert shlex.split(suite["run"])[:2] == ["sh", "scripts/heavy_run.sh"]
    # Concurrent matrix jobs on one host: each has its own evidence/basetemp root and
    # removes only that root, last, whatever the outcome.
    assert "${{ matrix.python-version }}" in env["PYTEST_EVIDENCE_DIR_NAME"]
    assert "${{ github.run_id }}" in env["PYTEST_EVIDENCE_DIR_NAME"]
    cleanup = job["steps"][-1]
    assert cleanup["name"] == "Remove pytest evidence directory"
    assert cleanup["if"].startswith("${{ always()")
    assert 'rm -rf -- "$PYTEST_EVIDENCE_ROOT"' in cleanup["run"]

