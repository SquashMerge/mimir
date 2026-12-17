"""PR control opens its directories without following a link, on any host.

The github-poller writes PR control too (head samples, ownership reads), and a
poller may run where ``os.O_PATH`` does not exist (macOS). Linux keeps the
Worklink daemon's ``O_PATH`` walk exactly; without it each component opens
``O_RDONLY`` with the same no-follow walk and the same ownership checks.
"""

from __future__ import annotations

import os
from pathlib import Path
import stat

import pytest

from mimir_cultivate.worklink import daemon_service
from mimir_cultivate.worklink import pr_ownership as ownership


def _round_trip(home: Path) -> None:
    with ownership.protected_pr_lock(home) as files:
        files.replace_json("probe.json", {"ok": True})
    with ownership.protected_pr_lock(home, create=False) as files:
        assert files.read_json("probe.json") == {"ok": True}
        files.remove_json("probe.json")


def _private_directory(path: Path) -> None:
    path.mkdir()
    path.chmod(0o700)


@pytest.fixture
def without_o_path(monkeypatch: pytest.MonkeyPatch) -> None:
    """Model a host without O_PATH: the daemon walk must never be reached."""

    def daemon_walk(path: Path):
        raise AssertionError(f"the O_PATH daemon walk opened {path}")

    monkeypatch.setattr(ownership, "_HAS_O_PATH", False)
    monkeypatch.setattr(daemon_service, "directory_fd", daemon_walk)


@pytest.mark.skipif(not hasattr(os, "O_PATH"), reason="the Worklink daemon walk needs Linux O_PATH")
def test_linux_pr_control_keeps_the_daemon_walk(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    walked: list[Path] = []
    original = daemon_service.directory_fd

    def daemon_walk(path: Path):
        walked.append(path)
        return original(path)

    monkeypatch.setattr(daemon_service, "directory_fd", daemon_walk)
    assert ownership._HAS_O_PATH is True
    _round_trip(tmp_path)
    control = ownership.pr_control_directory(tmp_path)
    assert tmp_path.absolute() in walked and control in walked


def test_pr_control_without_o_path_round_trips(tmp_path: Path, without_o_path: None) -> None:
    _round_trip(tmp_path)
    control = ownership.pr_control_directory(tmp_path)
    assert stat.S_IMODE(control.stat().st_mode) == 0o700
    assert sorted(path.name for path in control.iterdir()) == ["pr-control.lock"]


def test_pr_control_without_o_path_keeps_ownership_checks(tmp_path: Path, without_o_path: None) -> None:
    _round_trip(tmp_path)
    ownership.pr_control_directory(tmp_path).chmod(0o750)
    with pytest.raises(ownership.PRControlError, match="invalid PR control directory"):
        with ownership.protected_pr_lock(tmp_path, create=False):
            pass


@pytest.mark.parametrize("depth", [1, 2, 3], ids=[".mimir", "cultivate", "pr-control"])
def test_pr_control_without_o_path_never_follows_a_link(tmp_path: Path, without_o_path: None, depth: int) -> None:
    home = tmp_path / "home"
    _private_directory(home)
    parts = ownership.pr_control_directory(home).relative_to(home.absolute()).parts
    parent = home
    for part in parts[:depth - 1]:
        parent = parent / part
        _private_directory(parent)
    target = tmp_path / "elsewhere"
    _private_directory(target)
    (parent / parts[depth - 1]).symlink_to(target, target_is_directory=True)
    for create in (True, False):
        with pytest.raises(OSError):
            with ownership.protected_pr_lock(home, create=create):
                pass
    assert list(target.iterdir()) == []


def test_pr_control_walk_without_o_path_opens_only_directories(tmp_path: Path, without_o_path: None) -> None:
    regular = tmp_path / "regular"
    regular.write_text("")
    with pytest.raises(NotADirectoryError):
        with ownership._control_directory_fd(regular):
            pass


@pytest.mark.parametrize("path", [Path("relative/home"), Path("/tmp/../etc")])
def test_pr_control_walk_without_o_path_refuses_unanchored_paths(without_o_path: None, path: Path) -> None:
    with pytest.raises(daemon_service.PrivateStateError):
        with ownership._control_directory_fd(path):
            pass
