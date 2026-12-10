#!/usr/bin/env python3
"""Exercise stock tools and unchanged representative tests in the real worker."""

from __future__ import annotations

from contextlib import ExitStack, contextmanager
from functools import partial
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import sysconfig
import tempfile

from mimir_cultivate.worklink.identities import assert_worklink_identity, get_identities
from mimir_cultivate.worklink.remediation_broker import DeclaredCommand, Permit, RemediationBroker
from mimir_cultivate.worklink.remediation_profile import landlock_abi
from mimir_cultivate.worklink.worker_client import RemediationWorkerClient
from mimir_cultivate.worklink.worker_exec import dispatch_remediation
from scripts.run_pr_remediation_acceptance import (
    DAEMON, POLLER, PYTEST, RECOVERY, RECOVERY_CASES, ROOT, SAFE_GIT, SCRATCH, validate_evidence,
)

_GIT = Path("/usr/bin/git").resolve()
_PYTHON = Path(sys.executable)
_INTERPRETER = _PYTHON.resolve()
_INITIAL = b"initial fixture\n"
_UPDATED = b"updated fixture\n"
_DEVNULL = """
import os
import subprocess
import sys
with open('/dev/null', 'r+b', buffering=0) as sink:
    assert sink.read() == b''
    assert sink.write(b'fixture') == 7
subprocess.run([sys.executable, '-c', 'import os; assert os.read(0, 10) == b""'],
               stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
               check=True)
print(f'null read/write and DEVNULL subprocess; uid={os.getuid()} gid={os.getgid()}')
"""


def _runtime(suite: bool) -> tuple[Path, ...]:
    libs = Path("/usr/lib") / sysconfig.get_config_var("MULTIARCH")
    entries = {_GIT, _INTERPRETER, Path("/bin/sh").resolve(), Path("/usr/bin/true").resolve(),
               Path("/usr/bin/cat").resolve(), libs.resolve(),
               Path(sysconfig.get_path("stdlib")).resolve(),
               Path("/usr/share/git-core/templates").resolve()}
    for path in (Path("/etc/ld.so.cache"), Path("/etc/passwd"), Path("/etc/group"),
                 Path("/usr/lib/locale/C.utf8"), Path("/usr/share/zoneinfo/Etc/UTC")):
        if path.exists():
            entries.add(path.resolve())
    for path in Path(sys.base_prefix, "lib").glob("libpython*.so*"):
        entries.add(path.resolve())
    if _PYTHON != _INTERPRETER:
        entries.add(_PYTHON.parent.parent)
    if suite:
        roots = tuple(map(Path, os.environ["PYTHONPATH"].split(os.pathsep)))
        if roots[:2] != (ROOT, ROOT / "plugins/cultivate") or len(roots) != 3:
            raise RuntimeError("invalid prepared worktree and evidence import roots")
        entries.update((roots[2], ROOT / "mimir", ROOT / "plugins/cultivate/mimir_cultivate",
                        ROOT / "plugins/cultivate/tests", ROOT / "tests",
                        ROOT / "pyproject.toml", ROOT / "conftest.py", ROOT / "uv.lock"))
    return tuple(sorted(entries))


def _environment(scratch: Path) -> dict[str, str]:
    env = {"PATH": f"{_PYTHON.parent}:/usr/bin:/bin", "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8",
           "USER": "worklink", "LOGNAME": "worklink", "GIT_CONFIG_NOSYSTEM": "1",
           "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_TERMINAL_PROMPT": "0",
           "GIT_AUTHOR_NAME": "Fixture", "GIT_AUTHOR_EMAIL": "fixture@example.test",
           "GIT_COMMITTER_NAME": "Fixture", "GIT_COMMITTER_EMAIL": "fixture@example.test",
           "GIT_CONFIG_COUNT": "2", "GIT_CONFIG_KEY_0": "maintenance.auto",
           "GIT_CONFIG_VALUE_0": "false", "GIT_CONFIG_KEY_1": "core.hooksPath",
           "GIT_CONFIG_VALUE_1": "/dev/null", "PYTHONDONTWRITEBYTECODE": "1",
           "PYTHONNOUSERSITE": "1"}
    for key in ("HOME", "TMPDIR", "XDG_CACHE_HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME",
                "XDG_STATE_HOME"):
        path = scratch / key.lower()
        path.mkdir()
        env[key] = str(path)
    return env


@contextmanager
def broker_fixture(
    commands: dict[str, DeclaredCommand], *, representative: bool = False,
    readonly: tuple[Path, ...] = (), current_permit=None, checkout_name: str = "checkout",
):
    """Create explicit private grants; the shared scratch parents are never added."""
    with ExitStack() as stack:
        root = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="profile-job-", dir=SCRATCH)))
        checkout = root / checkout_name
        checkout.mkdir(0o700)
        scratch = root / "scratch"
        scratch.mkdir(0o700)
        fixtures = tuple(Path(stack.enter_context(tempfile.TemporaryDirectory(
            prefix="worklink-profile-", dir=parent,
        ))) for parent in ("/tmp", "/var/tmp"))
        env = _environment(scratch)
        env.update(WORKLINK_TEST_PATH_MIRROR_ROOT=str(fixtures[0]),
                   WORKLINK_TEST_MAINTENANCE_PIN_ROOT=str(fixtures[1]))
        if representative:
            env.update(PYTHONPATH=os.environ["PYTHONPATH"], PYTEST_ADDOPTS="",
                       PYTEST_PLUGINS="pr_remediation_pytest_evidence", MIMIR_PLUGINS="cultivate")
        permit = Permit("fixture-owner-epoch", "fixture-attempt", "fixture-generation")
        broker = stack.enter_context(RemediationBroker(
            permit=permit, current_permit=(lambda: permit) if current_permit is None else current_permit,
            checkout=checkout, scratch=scratch, runtime=(*_runtime(representative), *readonly),
            git=_GIT, suites=commands, environment=env,
            shell_allowlist=("git *", "python3 *"),
            fixture_roots=fixtures,
        ))
        yield RemediationWorkerClient(partial(dispatch_remediation, broker)), checkout, scratch, fixtures, env


def _passed(result: subprocess.CompletedProcess[bytes]) -> str:
    if result.returncode:
        raise RuntimeError(
            f"{result.args!r} exited {result.returncode}\n"
            f"{result.stdout.decode(errors='replace')}{result.stderr.decode(errors='replace')}"
        )
    return result.stdout.decode()


def main() -> int:
    assert_worklink_identity(get_identities())
    print(json.dumps({"machine": platform.machine(), "landlock_abi": landlock_abi(),
                      "worklink_uid": os.getuid(), "worklink_gid": os.getgid(),
                      "effective_capabilities": 0, "python": str(_PYTHON),
                      "python_version": platform.python_version()}), flush=True)
    commands = {
        "git-version": DeclaredCommand(("git", "--version"), _GIT),
        "init": DeclaredCommand(("git", "init", "-q"), _GIT),
        "devnull": DeclaredCommand(("python3", "-c", _DEVNULL), _INTERPRETER),
        "committed": DeclaredCommand(("git", "show", "HEAD:fixture.txt"), _GIT),
    }
    representatives = dict(zip(("safe-git", "poller", "daemon", "recovery"),
                               (SAFE_GIT, POLLER, DAEMON, RECOVERY)))
    for name, selector in representatives.items():
        commands[name] = DeclaredCommand((*PYTEST, selector), _PYTHON, timeout=120, cwd=ROOT)
    with broker_fixture(commands, representative=True) as (broker, _, _, _, env):
        print(_passed(broker.run_suite("git-version")), end="", flush=True)
        _passed(broker.run_suite("init"))
        broker.patch("fixture.txt", None, _INITIAL)
        _passed(broker.git_stage(("fixture.txt",)))
        _passed(broker.git_commit("fixture only"))
        assert _passed(broker.run_suite("committed")).encode() == _INITIAL
        broker.patch("fixture.txt", _INITIAL, _UPDATED)
        diff = _passed(broker.git_diff()).encode()
        assert b"-" + _INITIAL + b"+" + _UPDATED in diff
        print(_passed(broker.run_suite("devnull")), end="", flush=True)
        for name, selector in representatives.items():
            print("+", " ".join((*PYTEST, selector)), flush=True)
            output = _passed(broker.run_suite(name))
            print(output, end="", flush=True)
            validate_evidence(output, (selector,), env,
                              required=RECOVERY_CASES if selector == RECOVERY else (selector,))
        broker.complete()
    return 0


if __name__ == "__main__":
    sys.exit(main())
