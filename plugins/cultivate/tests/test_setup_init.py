"""Execute the generated init with real utilities, without Docker or host paths."""

from __future__ import annotations

import os
from pathlib import Path
import stat
import subprocess

import pytest
import yaml

from mimir.scaffold_docker import render_compose_yml
from mimir_cultivate import setup as installer
from mimir_cultivate.worklink.browser_environment import PLAYWRIGHT_CACHE_DIR


WORKSPACE_WALK = (
    "find /workspace -path /workspace/.worklink -prune -o "
    "-exec chown -h 1001:1001 {} +"
)


def _init():
    template = render_compose_yml(service_name="agent", web_port=8123, mode="pypi")
    return yaml.safe_load(installer.render_compose(
        template, "image:sha", "python", "repo", codex=True))


def _snapshot(paths):
    # chown to the same uid also changes ctime: this discriminates on non-root
    # developer machines as well as when real worker/controller uids are used.
    return {
        path: (s.st_uid, s.st_gid, s.st_mode, s.st_ino, s.st_ctime_ns)
        for path in paths for s in [path.lstat()]
    }


def _survival(tmp_path: Path, command: str) -> None:
    workspace = tmp_path / "workspace"
    attempt = workspace / ".worklink" / "repo" / "7-5"
    checkout = attempt / "checkout"
    runtime = attempt / ".factory-runtime"
    run_state = checkout / ".factory-sandboxes" / "run" / "run.json"
    run_state.parent.mkdir(parents=True)
    runtime.mkdir()
    run_state.write_text("private retained state")
    (runtime / "store").write_text("runtime")
    run_state.chmod(0o600)
    worker_uid = 1002 if os.geteuid() == 0 else os.geteuid()
    worker_gid = 1002 if os.geteuid() == 0 else os.getegid()
    protected = [attempt.parent, attempt, *attempt.rglob("*")]
    if os.geteuid() == 0:
        for path in protected:
            os.chown(path, worker_uid, worker_gid)
        os.chown(attempt, 1001, worker_gid)
    attempt.chmod(0o2750)
    before = _snapshot(protected)

    outside = tmp_path / "outside"
    outside.mkdir()
    secret = outside / "secret"
    secret.write_text("do not re-own")
    link = workspace / "outside-link"
    link.symlink_to(outside, target_is_directory=True)
    outside_before = _snapshot([outside, secret])
    ordinary = workspace / "ordinary" / "file"
    ordinary.parent.mkdir()
    ordinary.write_text("repair this owner")
    if os.geteuid() == 0:
        os.chown(ordinary, worker_uid, worker_gid)
    codex = tmp_path / "home/mimir/.codex"
    codex.mkdir(parents=True)
    (codex / "auth").write_text("codex")
    # Map only the absolute roots and account numbers. All filesystem traversal,
    # pruning, chmod and chown are performed by the actual rendered command.
    command = command.replace("1001:1001", f"{os.geteuid()}:{os.getegid()}")
    command = command.replace("-o worklink -g worklink", f"-o {worker_uid} -g {worker_gid}")
    for root in ["/workspace", "/home/mimir", PLAYWRIGHT_CACHE_DIR]:
        command = command.replace(root, str(tmp_path / root.lstrip("/")))
    for _ in range(2):  # fresh init, then compose up/upgrade
        result = subprocess.run(["/bin/sh", "-c", command], capture_output=True, text=True)
        assert result.returncode == 0, result.stderr
        assert _snapshot(protected) == before, "init changed the worker attempt tree"
        assert _snapshot([outside, secret]) == outside_before, "init followed a symlink"
        for relative in ["", "pr-leases", "worklink", ".worklink"]:
            info = (workspace / relative).stat()
            assert (info.st_uid, info.st_gid) == (os.geteuid(), os.getegid())
            assert stat.S_IMODE(info.st_mode) == 0o755
        for path in [ordinary, codex, codex / "auth",
                     tmp_path / "home/mimir/agent", tmp_path / "home/mimir/.cache"]:
            info = path.stat()
            assert (info.st_uid, info.st_gid) == (os.geteuid(), os.getegid())
        assert stat.S_IMODE(codex.stat().st_mode) == 0o700
        assert run_state.read_text() == "private retained state"
        assert (runtime / "store").read_text() == "runtime"


def test_generated_init_excludes_worklink_and_keeps_volumes():
    compose = _init()
    init = compose["services"]["init"]
    assert WORKSPACE_WALK in init["command"][0]
    assert "chown -R 1001:1001 /workspace" not in init["command"][0]
    assert "chown -h 1001:1001 /workspace/.worklink" in init["command"][0]
    assert init["volumes"] == compose["services"]["agent"]["volumes"]
    assert init["volumes"][:6] == [
        "home:/home/mimir/agent", "cache:/home/mimir/.cache", "workspace:/workspace",
        "pr-leases:/workspace/pr-leases", "worklink:/workspace/worklink",
        "worklink-daemon:/var/lib/mimir-worklink/daemon",
    ]


def test_init_worker_attempt_survives_unchanged(tmp_path):
    _survival(tmp_path, _init()["services"]["init"]["command"][0])


@pytest.mark.parametrize("mutant", ["recursive", "follow-symlink"])
def test_init_ownership_mutations_are_killed(tmp_path, mutant):
    command = _init()["services"]["init"]["command"][0]
    assert WORKSPACE_WALK in command
    replacement = ("chown -R 1001:1001 /workspace" if mutant == "recursive" else
                   WORKSPACE_WALK.replace("chown -h", "chown"))
    command = command.replace(WORKSPACE_WALK, replacement)
    with pytest.raises(AssertionError, match="init (changed the worker attempt tree|followed a symlink)"):
        _survival(tmp_path, command)
