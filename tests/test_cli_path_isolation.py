"""The default suite must not inherit host coding executables."""

from __future__ import annotations

import inspect
import os
import shutil
import stat
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

from tests.isolation_fixtures import _coding_cli_path, _HOST_CODING_CLIS
from tests.nested_pytest import pytest_command


@pytest.mark.parametrize("name", (
    "opencode", "codex", "factory.js", "feature-factory", "chainlink", "gh",
))
def test_host_coding_cli_is_not_on_path(name: str) -> None:
    assert shutil.which(name) is None


@pytest.mark.skipif(os.name != "posix", reason="POSIX command lookup")
def test_later_tests_hide_host_cli_after_path_leak(tmp_path: Path) -> None:
    repo_root = Path(__file__).resolve().parents[1]
    host_bin = tmp_path / "host-bin"
    host_bin.mkdir()
    cli = host_bin / "opencode"
    cli.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    cli.chmod(0o755)
    original = os.pathsep.join((str(host_bin), os.environ["PATH"]))

    leaking_test = tmp_path / "test_path_leak.py"
    leaking_test.write_text(
        f"""\
import os
import shutil

import pytest


@pytest.fixture(scope="module", autouse=True)
def late_path_restore():
    yield
    # A wider-scoped fixture can undo the function-scoped environment cleanup.
    os.environ["PATH"] = {original!r}


@pytest.mark.real_coding_cli("opencode")
def test_leaks_path(real_coding_cli):
    assert shutil.which("opencode") is None
    assert real_coding_cli == {str(cli)!r}
    os.environ["PATH"] = {original!r}
    assert shutil.which("opencode") == real_coding_cli
""",
        encoding="utf-8",
    )
    result = subprocess.run(
        pytest_command(
            tmp_path, "--noconftest", "-p", "tests.conftest", "-o", "addopts=", "-q",
            "-c", str(repo_root / "pyproject.toml"),
            "--confcutdir", str(tmp_path), "--rootdir", str(tmp_path), "--pyargs",
            f"{leaking_test}::test_leaks_path",
            "tests.test_cli_path_isolation::test_host_coding_cli_is_not_on_path[opencode]",
        ),
        cwd=repo_root,
        env={**os.environ, "PATH": original, "PYTEST_ADDOPTS": ""},
        capture_output=True, text=True, timeout=120,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "2 passed" in result.stdout


def test_real_opencode_admission_requires_explicit_executable() -> None:
    pytest.importorskip("mimir_cultivate")
    from mimir_cultivate.opencode import opencode_available

    assert not opencode_available()


@pytest.mark.skipif(os.name != "posix", reason="POSIX uid traversal contract")
@pytest.mark.parametrize("umask", (0o022, 0o077))
def test_mirrored_tools_survive_private_pytest_and_tmpdir_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, umask: int,
) -> None:
    source = tmp_path / "bin"
    source.mkdir()
    for name in (_HOST_CODING_CLIS - {"gh"}) | {"GH", "git"}:
        executable = source / name
        executable.write_text("#!/bin/sh\necho fixture-git\n", encoding="utf-8")
        executable.chmod(0o755)
    private_temp = tmp_path / "private-temp"
    private_temp.mkdir(mode=0o700)
    monkeypatch.setenv("TMPDIR", str(private_temp))
    monkeypatch.setattr(tempfile, "tempdir", str(private_temp))
    original_umask = os.umask(umask)
    try:
        with _coding_cli_path(str(source)) as sanitized:
            mirror = Path(sanitized)
            assert mirror.parent.parent == Path("/tmp")
            for directory in (mirror, mirror.parent):
                assert stat.S_IMODE(directory.stat().st_mode) == 0o755
            for name in _HOST_CODING_CLIS:
                assert shutil.which(name, path=sanitized) is None
            assert not (mirror / "GH").exists()
            assert (mirror / "git").resolve() == source / "git"
            result = subprocess.run(
                ["git"], env={"PATH": sanitized}, capture_output=True, text=True,
                check=True,
            )
            assert result.stdout.strip() == "fixture-git"
        assert not mirror.parent.exists()
    finally:
        os.umask(original_umask)


def test_mirrored_git_executes_after_dropping_uid() -> None:
    if sys.platform != "linux" or os.geteuid() != 0:
        pytest.skip("requires Linux root to execute under a distinct uid")
    import pwd

    try:
        worker = pwd.getpwnam("nobody")
    except KeyError:
        pytest.skip("requires an unprivileged nobody account")
    assert worker.pw_uid != 0
    git = shutil.which("git")
    assert git is not None
    with tempfile.TemporaryDirectory(prefix="mimir-cli-source-", dir="/tmp") as temporary:
        source = Path(temporary)
        source.chmod(0o755)
        (source / "git").symlink_to(Path(git).resolve())
        coding_cli = source / "gh"
        coding_cli.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        coding_cli.chmod(0o755)
        with _coding_cli_path(str(source)) as sanitized:
            result = subprocess.run(
                ["git", "--version"], env={"PATH": sanitized}, cwd="/",
                user=worker.pw_uid, group=worker.pw_gid, extra_groups=[],
                capture_output=True, text=True, check=True,
            )
            assert result.stdout.startswith("git version ")
            assert shutil.which("gh", path=sanitized) is None


@pytest.mark.skipif(os.name != "posix", reason="POSIX directory permissions")
@pytest.mark.parametrize("private_ambient_home", [False, True])
def test_unreadable_path_entry_does_not_break_fixture_or_tools(private_ambient_home) -> None:
    # Run the actual context manager unprivileged even when the suite is root.
    # Embedding its source avoids giving that uid access to private pytest data.
    # Numeric identities need no host passwd entry; -I ignores ambient Python config.
    options = {}
    interpreter = sys.executable
    if os.geteuid() == 0:
        options = {"user": 65534, "group": 65534, "extra_groups": []}
        interpreter = shutil.which("python3", path=os.defpath) or sys._base_executable
    with tempfile.TemporaryDirectory(prefix="mimir-unreadable-path-", dir="/tmp") as temporary:
        root = Path(temporary)
        root.chmod(0o755)
        unreadable = root / "private"
        unreadable.mkdir()
        (unreadable / "factory.js").write_text("private")
        unreadable.chmod(0)
        private_home = root / "ambient-home"
        private_home.mkdir(mode=0o700)
        private_home.chmod(0)
        child_env = {"HOME": str(private_home) if private_ambient_home else str(root),
                     "PATH": os.defpath, "TMPDIR": str(private_home)}
        try:
            script = (
                "import os, tempfile, subprocess\n"
                "from pathlib import Path\n"
                "from contextlib import contextmanager\n"
                f"_HOST_CODING_CLIS = {_HOST_CODING_CLIS!r}\n"
                + inspect.getsource(_coding_cli_path)
                + f"\noriginal = {str(unreadable)!r} + os.pathsep + '/usr/bin:/bin'\n"
                "assert os.geteuid() != 0\n"
                "assert not os.access(original.split(os.pathsep)[0], os.R_OK | os.X_OK)\n"
                "try:\n"
                " (Path(original.split(os.pathsep)[0]) / 'factory.js').stat()\n"
                "except PermissionError:\n"
                " pass\n"
                "else:\n"
                " raise AssertionError('fixture did not produce a real permission denial')\n"
                "with _coding_cli_path(original) as sanitized:\n"
                " assert sanitized.split(os.pathsep)[0] == original.split(os.pathsep)[0]\n"
                " result = subprocess.run(['sh', '-c', 'echo test-ran'], env={'PATH': sanitized}, "
                "capture_output=True, text=True, check=True)\n"
                " assert result.stdout.strip() == 'test-ran'\n"
            )
            result = subprocess.run(
                [interpreter, "-I", "-c", script], cwd=root,
                env=child_env, capture_output=True, text=True, **options,
            )
            assert result.returncode == 0, result.stderr
        finally:
            unreadable.chmod(0o700)
            private_home.chmod(0o700)


@pytest.mark.skipif(os.name != "posix", reason="POSIX symlinks")
def test_uninspectable_cli_target_does_not_expose_other_clis(tmp_path, monkeypatch):
    source = tmp_path / "bin"
    source.mkdir()
    # Make the first probe in the old sanitizer fail before it sees the tools
    # alongside this link, independent of the process's hash seed.
    blocked = source / next(iter(_HOST_CODING_CLIS))
    blocked.symlink_to(tmp_path / "private" / "tool")
    for name in (_HOST_CODING_CLIS - {blocked.name}) | {"git"}:
        executable = source / name
        executable.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        executable.chmod(0o755)

    original_stat = Path.stat

    def stat_with_private_target(path, *args, **kwargs):
        if path == blocked:
            raise PermissionError("cannot stat the symlink target")
        return original_stat(path, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", stat_with_private_target)
    with _coding_cli_path(str(source)) as sanitized:
        for name in _HOST_CODING_CLIS:
            assert shutil.which(name, path=sanitized) is None
        assert shutil.which("git", path=sanitized) is not None


@pytest.mark.parametrize("error", [PermissionError, OSError])
def test_uninspectable_path_entry_is_preserved(tmp_path, monkeypatch, error):
    source = tmp_path / "bin"
    source.mkdir()
    cli = source / "gh"
    cli.write_text("#!/bin/sh\n")
    cli.chmod(0o755)

    def fail(*args, **kwargs):
        raise error("uninspectable PATH")

    monkeypatch.setattr(Path, "iterdir", fail)
    with _coding_cli_path(str(source)) as sanitized:
        assert sanitized == str(source)
