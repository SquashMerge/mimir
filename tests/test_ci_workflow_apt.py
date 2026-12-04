"""Package-mirror trouble must fail CI setup, not consume a pytest job's timeout."""

from __future__ import annotations

from pathlib import Path
import shlex
import subprocess

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[1]
PARSER = "/usr/sbin/apparmor_parser"
NETWORK_OPTIONS = [
    "-o", "Acquire::Retries=3",
    "-o", "Acquire::http::Timeout=30",
    "-o", "Acquire::https::Timeout=30",
]


def _jobs() -> dict:
    return yaml.safe_load((ROOT / ".github/workflows/tests.yml").read_text())["jobs"]


def _apparmor_step() -> dict:
    return next(step for step in _jobs()["pytest"]["steps"] if "apt-get" in step.get("run", ""))


def test_all_workflow_apt_steps_share_bounded_setup() -> None:
    expected = _apparmor_step()
    found = set()
    for path in sorted((ROOT / ".github/workflows").glob("*.y*ml")):
        jobs = yaml.safe_load(path.read_text()).get("jobs", {})
        for name, job in jobs.items():
            for step in job.get("steps", []):
                if "apt-get" not in step.get("run", ""):
                    continue
                found.add((path.name, name))
                assert step == expected, (path, name)
                assert not step.get("continue-on-error")
                assert step["timeout-minutes"] == 5 < job["timeout-minutes"]
    assert found == {
        ("tests.yml", name) for name in (
            "pytest", "pytest-core", "pytest-cultivate-shadow",
            "pytest-cultivate-enforced", "pytest-worker-uid",
            "pytest-fresh-resolve", "pytest-enforced-core",
        )
    }


def _run_setup(
    tmp_path: Path, *, installed: bool = False, failure: str = "", status: int = 100,
) -> tuple[subprocess.CompletedProcess, list[list[str]]]:
    """Run the shipped Bash with fixture-owned parser, timeout and sudo; never apt."""
    calls = tmp_path / "calls"
    parser = tmp_path / "apparmor_parser"
    parser.write_text(
        '#!/bin/bash\nprintf "parser %s\\n" "$*" >> "$CALLS"\n'
        f"exit {status if failure == 'parser' else 0}\n"
    )
    if installed:
        parser.chmod(0o755)
    # Log the actual timeout/apt arguments, then model success, apt failure, or
    # timeout(1)'s exit status without sleeping or touching the host package DB.
    timeout = tmp_path / "timeout"
    timeout.write_text(
        '#!/bin/bash\nprintf "timeout %s\\n" "$*" >> "$CALLS"\n'
        f'if [[ " $* " == *" {failure} "* ]]; then exit {status}; fi\n'
        f'if [[ " $* " == *" install "* ]]; then chmod +x "{parser}"; fi\n'
    )
    timeout.chmod(0o755)
    sudo = tmp_path / "sudo"
    sudo.write_text("#!/bin/bash\nexit 99\n")
    sudo.chmod(0o755)
    script = _apparmor_step()["run"]
    assert script.count(PARSER) == 2
    script = script.replace(PARSER, shlex.quote(str(parser)))
    result = subprocess.run(
        ["/bin/bash", "-eo", "pipefail", "-c", script],
        env={"PATH": f"{tmp_path}:/usr/bin:/bin", "CALLS": str(calls)},
        capture_output=True, text=True, timeout=10,
    )
    return result, [shlex.split(line) for line in calls.read_text().splitlines()]


def test_existing_parser_skips_all_apt(tmp_path: Path) -> None:
    result, calls = _run_setup(tmp_path, installed=True)
    assert result.returncode == 0, result.stderr
    assert calls == [["parser", "--version"]]
    assert "skipping apt" in result.stdout


def test_missing_parser_installs_with_network_and_wall_clock_bounds(tmp_path: Path) -> None:
    result, calls = _run_setup(tmp_path)
    assert result.returncode == 0, result.stderr
    prefix = ["timeout", "--kill-after=5s", "120s", "sudo", "apt-get", *NETWORK_OPTIONS]
    assert calls == [
        [*prefix, "-o", "APT::Update::Error-Mode=any", "update"],
        [*prefix, "install", "-y", "apparmor"],
        ["parser", "--version"],
    ]
    # Two hard deadlines plus kill grace leave time to report an explicit error
    # before Actions' outer step timeout, even if both mirrors stall.
    assert 2 * (120 + 5) < _apparmor_step()["timeout-minutes"] * 60


@pytest.mark.parametrize("failure", ["update", "install"])
@pytest.mark.parametrize("status", [100, 124, 137])
def test_apt_error_or_deadline_fails_setup_clearly(tmp_path: Path, failure: str, status: int) -> None:
    result, calls = _run_setup(tmp_path, failure=failure, status=status)
    assert result.returncode == 1
    assert f"::error::CI infrastructure: apt-get {failure}" in result.stderr
    assert "bounded retries or its 120s deadline; tests have not run" in result.stderr
    assert calls[-1][-1] == ("update" if failure == "update" else "apparmor")
    assert len(calls) == (1 if failure == "update" else 2)


@pytest.mark.parametrize("installed", [False, True])
def test_broken_parser_never_silently_passes_setup(tmp_path: Path, installed: bool) -> None:
    result, calls = _run_setup(tmp_path, installed=installed, failure="parser", status=37)
    assert result.returncode == 1
    assert calls[-1] == ["parser", "--version"]
    assert "::error::CI infrastructure: AppArmor syntax checker verification failed" in result.stderr
