"""Explicit, non-skipping lane for the remediation containment proof."""
from __future__ import annotations

from collections import defaultdict
from pathlib import Path

import pytest

PROOF_NODES = frozenset({
    "tests/test_worklink_remediation_runtime.py::test_pinned_runtime_real_turn_boundary",
    "tests/test_worklink_remediation_runtime.py::test_runtime_generation_and_capability_refusal",
    "tests/test_worklink_remediation_broker.py::test_unprivileged_profile_real_job",
    "tests/test_worklink_remediation_broker.py::test_profile_refusal_has_no_spawn_fallback",
    "tests/test_worklink_remediation_broker.py::test_attempt_replacement_and_tested_tree_fence",
})
PHASES = {"setup", "call", "teardown"}


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption("--worklink-remediation-proof-opencode", type=Path)


@pytest.fixture(scope="session")
def remediation_opencode(request: pytest.FixtureRequest) -> Path:
    binary = request.config.getoption("--worklink-remediation-proof-opencode", default=None)
    if binary is None:
        pytest.skip("requires the explicitly provisioned remediation proof lane")
    if not binary.is_absolute() or not binary.is_file():
        pytest.fail("the pinned OpenCode binary is unavailable")
    return binary


class _ProofRun:
    def __init__(self) -> None:
        self.passed: dict[str, set[str]] = defaultdict(set)
        self.nonpassing: set[str] = set()

    def pytest_collection_finish(self, session: pytest.Session) -> None:
        missing = PROOF_NODES - {item.nodeid for item in session.items}
        if missing and session.exitstatus == pytest.ExitCode.OK:
            raise pytest.UsageError("missing remediation proof nodes: " + ", ".join(sorted(missing)))

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        if report.nodeid not in PROOF_NODES:
            return
        if report.passed and not hasattr(report, "wasxfail"):
            self.passed[report.nodeid].add(report.when)
        else:
            self.nonpassing.add(report.nodeid)

    def pytest_sessionfinish(self, session: pytest.Session, exitstatus: int) -> None:
        incomplete = self.nonpassing | {node for node in PROOF_NODES if self.passed[node] != PHASES}
        if incomplete and exitstatus == pytest.ExitCode.OK:
            session.exitstatus = pytest.ExitCode.TESTS_FAILED
            terminal = session.config.pluginmanager.get_plugin("terminalreporter")
            if terminal is not None:
                terminal.write_sep("=", "missing passing remediation proof: " + ", ".join(sorted(incomplete)))


def pytest_configure(config: pytest.Config) -> None:
    if config.getoption("--worklink-remediation-proof-opencode") is not None:
        if config.option.collectonly:
            raise pytest.UsageError("the remediation proof requires execution, not collection only")
        config.pluginmanager.register(_ProofRun(), "worklink-remediation-proof")
