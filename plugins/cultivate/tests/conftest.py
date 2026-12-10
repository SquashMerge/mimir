"""Cultivate provider tests run under the core suite's isolation fixtures.

``testpaths`` names only ``tests``, so ``tests/conftest.py`` never applies here.
Import the shared autouse fixtures instead of redefining them: the provider
tests must get the same environment, Git, identity and telemetry isolation, and
must not drift from it.
"""

from __future__ import annotations

import os
import tempfile
from collections.abc import Iterator
from pathlib import Path

import pytest

from tests.isolation_fixtures import (  # noqa: F401  (autouse fixtures)
    _isolate_github_identity_latch,
    _clear_host_mimir_environment,
    _clear_inherited_git_environment,
    _disable_git_auto_maintenance,
    _event_log_read_barrier,
    _isolate_installed_saga_config,
    _isolate_memory_tool_client,
    _isolate_process_env,
    maintenance_pinned_executables,
    synthetic_worklink_identities,
    _hide_host_coding_clis,
    real_coding_cli,
    stub_opencode,
)


_DEDICATED = {
    "test_worklink_remediation_profile.py": ("remediation_real_profile", "profile"),
    "test_worklink_remediation_runtime.py": ("remediation_real_243", "managed"),
}


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line("markers", "remediation_real_profile: requires the dedicated Linux profile")
    config.addinivalue_line("markers", "remediation_real_243: requires the dedicated pinned runtime")


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    selection = os.environ.get("MIMIR_REMEDIATION_EVIDENCE")
    excluded = []
    selected = []
    for item in items:
        marker, target = _DEDICATED.get(item.path.name, ("", ""))
        if marker and selection != target and item.get_closest_marker(marker):
            excluded.append(item)
        else:
            selected.append(item)
    items[:] = selected
    if excluded:
        config.hook.pytest_deselected(items=excluded)


@pytest.fixture
def daemon_operator_home(tmp_path, monkeypatch):
    home = tmp_path / "operator"
    home.mkdir()
    (home / "worklink.yaml").write_text("{}\n", encoding="utf-8")
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("CODEX_HOME", str(home / ".codex"))
    return home


@pytest.fixture
def memory_events(tmp_path, monkeypatch):
    from mimir_cultivate import oom

    path = tmp_path / "memory.events"
    path.write_text("oom 7\noom_kill 3\noom_group_kill 0\n")
    monkeypatch.setattr(oom, "MEMORY_EVENTS", path)
    return path


@pytest.fixture
def short_socket_dir() -> Iterator[Path]:
    """A private directory short enough for AF_UNIX socket paths.

    ``sun_path`` holds 108 bytes on Linux and 104 on macOS, and pytest's
    ``tmp_path`` under a CI ``--basetemp`` exceeds that, so ``bind`` fails with
    "AF_UNIX path too long". The core executor tests use a ``/tmp`` directory for
    the same reason.
    """
    with tempfile.TemporaryDirectory(prefix="mimir-sock-", dir="/tmp") as directory:
        yield Path(directory)
