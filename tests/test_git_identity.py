from __future__ import annotations

import subprocess

import pytest

from mimir.git_bootstrap import DEFAULT_USER_EMAIL, DEFAULT_USER_NAME
from mimir.git_identity import MAX_IDENTITY_LENGTH, resolve_controller_git_identity


@pytest.fixture
def source(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))
    monkeypatch.delenv("GH_USER_NAME", raising=False)
    monkeypatch.delenv("GH_USER_EMAIL", raising=False)
    path = tmp_path / "source"
    subprocess.run(["git", "init", "-q", str(path)], check=True)
    return path


def config(source, key, value):
    subprocess.run(["git", "-C", str(source), "config", key, value], check=True)


def test_controller_identity_precedence_and_partial_fallback(source, monkeypatch):
    monkeypatch.setenv("GH_USER_NAME", "environment bot")
    monkeypatch.setenv("GH_USER_EMAIL", "environment@example.test")
    assert resolve_controller_git_identity(source) == ("environment bot", "environment@example.test")
    config(source, "user.name", "source bot")
    assert resolve_controller_git_identity(source) == ("source bot", "environment@example.test")
    config(source, "user.email", "source@example.test")
    assert resolve_controller_git_identity(source) == ("source bot", "source@example.test")


def test_controller_identity_defaults(source):
    assert resolve_controller_git_identity(source) == (DEFAULT_USER_NAME, DEFAULT_USER_EMAIL)


def test_controller_identity_inherits_global_config(source, monkeypatch, tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    (home / ".gitconfig").write_text("[user]\nname = global bot\nemail = global@example.test\n")
    assert resolve_controller_git_identity(source) == ("global bot", "global@example.test")


@pytest.mark.parametrize("variable,key", [
    ("GH_USER_NAME", "user.name"), ("GH_USER_EMAIL", "user.email"),
])
@pytest.mark.parametrize("bad", [
    "bot\n", "bot\r", "bot\t", "bot\x7f", "bot\x85", "bot\u2028", "bot\u200b",
    "b" * (MAX_IDENTITY_LENGTH + 1), "bot <alias>",
])
@pytest.mark.parametrize("location", ["source", "environment"])
def test_controller_identity_refuses_invalid_values(source, monkeypatch, variable, key, bad, location):
    if location == "source":
        config(source, key, bad)
    else:
        monkeypatch.setenv(variable, bad)
    with pytest.raises(ValueError, match="invalid_controller_git_identity"):
        resolve_controller_git_identity(source)


def test_controller_identity_ignores_git_environment_injection(source, monkeypatch, tmp_path):
    config(source, "user.name", "source bot")
    config(source, "user.email", "source@example.test")
    hostile = tmp_path / "hostile"
    subprocess.run(["git", "init", "-q", str(hostile)], check=True)
    config(hostile, "user.email", "hostile@example.test")
    monkeypatch.setenv("GIT_DIR", str(hostile / ".git"))
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GIT_CONFIG_KEY_0", "user.name")
    monkeypatch.setenv("GIT_CONFIG_VALUE_0", "hostile")
    assert resolve_controller_git_identity(source) == ("source bot", "source@example.test")


def test_controller_identity_refuses_unreadable_config(source):
    (source / ".git" / "config").write_text("invalid config\n")
    with pytest.raises(ValueError, match="controller_git_identity_config_unreadable"):
        resolve_controller_git_identity(source)
