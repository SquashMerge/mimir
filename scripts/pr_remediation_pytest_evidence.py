"""Report actual pytest collection and all three result phases to the launcher."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys

import pytest

PREFIX = "PR_REMEDIATION_EVIDENCE "


class _Run:
    def __init__(self) -> None:
        self.deselected: list[str] = []
        self.reports: dict[str, list[list[object]]] = {}

    def pytest_deselected(self, items) -> None:
        self.deselected.extend(item.nodeid for item in items)

    def pytest_runtest_logreport(self, report) -> None:
        self.reports.setdefault(report.nodeid, []).append(
            [report.when, report.outcome, hasattr(report, "wasxfail")]
        )

    def pytest_sessionfinish(self, session, exitstatus) -> None:
        root = Path.cwd()
        profile = root / "plugins/cultivate/mimir_cultivate/worklink/remediation_profile.py"
        evidence = {
            "executable": sys.executable,
            "argv": sys.orig_argv[1:],
            "imports": {name: importlib.util.find_spec(name).origin
                        for name in ("mimir", "mimir_cultivate")},
            "lock": hashlib.sha256((root / "uv.lock").read_bytes()).hexdigest(),
            "profile": hashlib.sha256(profile.read_bytes()).hexdigest(),
            "selection": os.environ.get("MIMIR_REMEDIATION_EVIDENCE", ""),
            "collected": [item.nodeid for item in session.items],
            "deselected": self.deselected,
            "reports": self.reports,
            "exit": int(exitstatus),
        }
        terminal = session.config.pluginmanager.get_plugin("terminalreporter")
        terminal.write_line("\n" + PREFIX + json.dumps(evidence, separators=(",", ":"), sort_keys=True))


def pytest_configure(config: pytest.Config) -> None:
    config.pluginmanager.register(_Run(), "worklink-remediation-evidence")
