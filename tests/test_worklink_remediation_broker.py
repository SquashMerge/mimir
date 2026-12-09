from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
import fcntl
import os
from pathlib import Path
import re
import shutil
import subprocess

import pytest

from mimir_cultivate.worklink import remediation_broker as broker
from mimir_cultivate.worklink.lease_wait import controller_heavy_lease
from tests.fixtures.worklink.opencode_2_4_3.remediation_probe import remediation_opencode

pytestmark = pytest.mark.usefixtures("remediation_opencode")


def _system_dependencies(executable: Path) -> set[Path]:
    output = subprocess.run(
        ["/usr/bin/ldd", executable], env={"LC_ALL": "C", "PATH": "/usr/bin:/bin"},
        check=True, capture_output=True, text=True,
    ).stdout
    assert "not found" not in output
    return {Path(path).resolve(strict=True) for path in re.findall(r"(?:^|\s)(/[^\s]+)\s", output)}


@pytest.fixture
def contained_job(tmp_path):
    checkout = tmp_path / "checkout"
    scratch = tmp_path / "scratch"
    git_dir = tmp_path / "metadata"
    sibling = tmp_path / "sibling"
    template = tmp_path / "empty-template"
    for directory in (checkout, scratch, sibling, template):
        directory.mkdir(mode=0o700)
    outside = sibling / "canary"
    outside.write_text("unchanged\n")
    git = Path("/usr/bin/git").resolve(strict=True)
    python = Path("/usr/bin/python3").resolve(strict=True)
    standard_library = Path(subprocess.check_output(
        [python, "-I", "-S", "-c", "import sysconfig; print(sysconfig.get_path('stdlib'))"],
        text=True,
    ).strip()).resolve(strict=True)
    dynload = standard_library / "lib-dynload"
    native_modules = (*dynload.glob("_socket.*.so"), *dynload.glob("fcntl.*.so"))
    libraries = {*_system_dependencies(git), *_system_dependencies(python)}
    for module in native_modules:
        libraries.update(_system_dependencies(module))
    loaders = {path for path in libraries if path.name.startswith("ld-linux-")}
    assert loaders
    toolchain = broker.Toolchain((git, python), (standard_library, *sorted(libraries - loaders)),
                                 tuple(sorted(loaders)))
    (checkout / "message").write_text("original\n")
    (checkout / "check.py").write_text(
        f"""import errno, os, pathlib, socket

assert pathlib.Path("message").read_text() == "reviewed\\n"
assert set(os.environ) == {{'HOME', 'TMPDIR', 'PATH', 'LANG', 'LC_ALL'}}
try:
    os.fstat(128)
except OSError as error:
    assert error.errno == errno.EBADF
else:
    raise AssertionError("job inherited a non-stdio file descriptor")
for path in ({str(outside)!r}, {str(git_dir / "config")!r}):
    try:
        pathlib.Path(path).read_bytes()
    except PermissionError:
        pass
    else:
        raise AssertionError("job read outside the snapshot")
try:
    pathlib.Path("message").write_text("not allowed")
except PermissionError:
    pass
else:
    raise AssertionError("suite changed sealed input")
for family in (socket.AF_INET, socket.AF_INET6, socket.AF_UNIX):
    try:
        socket.socket(family).close()
    except PermissionError:
        pass
    else:
        raise AssertionError("job got a socket")
try:
    os.getpgid(0)
except PermissionError:
    pass
else:
    raise AssertionError("job got a process-group inspection syscall")
pathlib.Path(os.environ["TMPDIR"], "effect").write_text("real confined suite")
print("suite-witness")
""",
    )
    env = {"HOME": str(scratch), "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": str(scratch / "absent"),
           "LC_ALL": "C"}

    def git_setup(*args: str) -> str:
        return subprocess.check_output(
            [git, "-c", "user.name=Fixture", "-c", "user.email=fixture@localhost", *args],
            env=env, text=True, cwd=checkout,
        ).strip()

    git_setup("init", "-q", "-b", "review", f"--template={template}", f"--separate-git-dir={git_dir}")
    git_setup("add", ".")
    git_setup("commit", "-qm", "Reviewed head")
    old_head = git_setup("rev-parse", "HEAD")
    (checkout / ".git").unlink()
    info = checkout.stat()
    binding = broker.JobBinding("job", 1, "ses_test", checkout, info.st_dev, info.st_ino, "daemon", "executor")
    current = [binding]
    lease_path = tmp_path / "lease"
    job = broker.RemediationJob(
        binding, lambda: current[0], git_dir, scratch, git, toolchain,
        {"focused": broker.Suite((
            str(python), "-I", "-S", "-B", "-c",
            'exec(compile(open("check.py").read(), "check.py", "exec"))',
        ), "medium")},
        lambda tier: controller_heavy_lease({"MIMIR_HEAVY_LOCK_FILE": str(lease_path)}, tier),
    )
    return job, current, outside, old_head, lease_path


@pytest.mark.asyncio
async def test_unprivileged_profile_real_job(contained_job, monkeypatch):
    job, _, outside, old_head, lease_path = contained_job
    monkeypatch.setenv("GITHUB_TOKEN", "synthetic-forge-sentinel")
    monkeypatch.setenv("GIT_ASKPASS", "synthetic-helper-sentinel")
    monkeypatch.setenv("OPENCODE_SERVER_PASSWORD", "synthetic-daemon-sentinel")

    async def call(identifier, operation, **arguments):
        return await job.dispatch(identifier, operation, arguments)

    assert await call("list", "list_files") == {"paths": ["check.py", "message"]}
    assert await call("read", "read_file", path="message") == {"text": "original\n"}
    with pytest.raises(broker.JobRefused, match="invalid remediation file path"):
        await call("escape", "read_file", path="../sibling/canary")
    with pytest.raises(broker.JobRefused, match="invalid remediation file path"):
        await call("git", "read_file", path=".git/config")
    with pytest.raises(broker.JobRefused, match="not declared"):
        await call("unknown-suite", "run_suite", suite="arbitrary")
    arguments = {"path": "message", "before": "original", "after": "reviewed"}
    assert await call("edit", "apply_patch", **arguments) == {"changed": True}
    assert await call("edit", "apply_patch", **arguments) == {"changed": True}

    # Separately observe the executable OS profile before requiring the full
    # Git → sealed tree → suite → local commit/completion chain below.
    sample = job.scratch.parent / "profile-sample"
    shutil.copytree(job.binding.checkout, sample)
    with outside.open("rb") as canary:
        sentinel = fcntl.fcntl(canary, fcntl.F_DUPFD, 128)
        try:
            os.set_inheritable(sentinel, True)
            async with job.lease("medium"):
                assert Path(f"{lease_path}.lease").is_dir()
                proof = await asyncio.to_thread(
                    broker.run_confined, job.suites["focused"].argv, toolchain=job.toolchain,
                    cwd=sample, scratch=job.scratch,
                )
                assert proof.status == 0, proof.output
                assert proof.output == b"suite-witness\n"
        finally:
            os.close(sentinel)
    assert outside.read_text() == "unchanged\n"
    assert (job.scratch / "effect").read_text() == "real confined suite"
    (job.scratch / "effect").unlink()

    assert "+reviewed" in (await call("diff", "diff"))["diff"]
    suite = await call("suite", "run_suite", suite="focused")
    assert suite["status"] == 0, suite["output"]
    assert suite["output"] == "suite-witness\n"
    assert (job.scratch / "effect").read_text() == "real confined suite"
    assert not Path(f"{lease_path}.lease").exists()
    commit = await call("commit", "commit")
    assert commit["commit"] != old_head
    assert await call("finish", "builder_complete") == {**commit, "tree": suite["tree"]}
    assert outside.read_text() == "unchanged\n"


def test_profile_refusal_has_no_spawn_fallback(contained_job, monkeypatch):
    job, *_ = contained_job
    monkeypatch.setattr(broker, "_LANDLOCK_ABI", 2**31 - 1)
    effect = job.scratch / "effect"
    python = job.suites["focused"].argv[0]
    argv = (python, "-I", "-S", "-c", f"from pathlib import Path; Path({str(effect)!r}).touch()")
    with pytest.raises(broker.ContainmentUnavailable, match="Landlock ABI 6 is required"):
        broker.run_confined(argv, toolchain=job.toolchain,
                            cwd=job.binding.checkout, scratch=job.scratch)
    assert not effect.exists()


@pytest.mark.asyncio
async def test_attempt_replacement_and_tested_tree_fence(contained_job):
    job, current, _, _, _ = contained_job
    assert await job.dispatch("list", "list_files", {}) == {"paths": ["check.py", "message"]}
    current[0] = replace(job.binding, attempt=2)
    with pytest.raises(broker.JobRefused, match="attempt is not current"):
        await job.dispatch("list", "list_files", {})
    current[0] = job.binding
    await job.dispatch("edit", "apply_patch", {"path": "message", "before": "original", "after": "reviewed"})
    result = await job.dispatch("suite", "run_suite", {"suite": "focused"})
    assert result["status"] == 0, result["output"]
    await job.dispatch("edit-again", "apply_patch", {"path": "message", "before": "reviewed", "after": "untested"})
    await job.dispatch("commit", "commit", {})
    with pytest.raises(broker.JobRefused, match="no matching successful suite and commit"):
        await job.dispatch("finish", "builder_complete", {})

    entered = asyncio.Event()
    release = asyncio.Event()
    previous_lease = job.lease

    @asynccontextmanager
    async def paused_lease(tier):
        async with previous_lease(tier):
            entered.set()
            await release.wait()
            yield

    job.lease = paused_lease
    pending = asyncio.create_task(job.dispatch("waiting", "run_suite", {"suite": "focused"}))
    await asyncio.wait_for(entered.wait(), 10)
    current[0] = replace(job.binding, attempt=2)
    release.set()
    with pytest.raises(broker.JobRefused, match="attempt is not current"):
        await pending
    with pytest.raises(broker.JobRefused, match="attempt is not current"):
        await job.dispatch("suite", "run_suite", {"suite": "focused"})
