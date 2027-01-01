"""Real local processes exercise the cross-host directory-lease protocol."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, suppress
import errno
import importlib.util
from io import BytesIO
import json
import os
from pathlib import Path
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import threading
import time
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest

from tests.timing import SUBPROCESS_HANG_GUARD_SECONDS

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "heavy_run.sh"
SMALL_SCRIPT = SCRIPT.with_name("heavy-small.sh")
REPORT_SCRIPT = SCRIPT.with_name("heavy-run-report.py")
TIMEOUT_HELPER = Path(__file__).with_name("heavy_timeout.py")


@pytest.fixture(autouse=True)
def _hermetic_tools(tmp_path: Path, monkeypatch) -> None:
    # These tests own their lease, not an enclosing Worklink builder's relay.
    monkeypatch.delenv("WORKLINK_LEASE_SOCKET", raising=False)
    monkeypatch.delenv("WORKLINK_LEASE_AUTH", raising=False)
    # Exercise every lease test as on a macOS runner without coreutils. Only
    # ordinary POSIX utilities needed by the wrapper/payloads are available.
    bindir = tmp_path / "posix-bin"
    bindir.mkdir()
    for name in ("sh", "dirname", "uname", "touch", "sleep", "true"):
        tool = shutil.which(name)
        assert tool is not None, f"missing POSIX utility: {name}"
        (bindir / name).symlink_to(tool)
    monkeypatch.setenv("PATH", str(bindir))
    assert shutil.which("timeout") is None and shutil.which("gtimeout") is None
    timeout = tmp_path / "test-timeout"
    timeout.write_text(f"#!/bin/sh\nexec {shlex.quote(sys.executable)} "
                       f'{shlex.quote(str(TIMEOUT_HELPER))} "$@"\n')
    timeout.chmod(0o755)


def _env(tmp_path: Path, **extra: str) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("MIMIR_HEAVY_")}
    env.update(MIMIR_HEAVY_LOCK_FILE=str(tmp_path / "heavy.lock"),
               MIMIR_HEAVY_TIMEOUT_TOOL=str(tmp_path / "test-timeout"),
               MIMIR_HEAVY_PYTHON=sys.executable, MIMIR_HEAVY_LOCK_TIMEOUT="60",
               MIMIR_HEAVY_HEARTBEAT_SECONDS="0.03")
    env.update(extra)
    return env


def _lease(tmp_path: Path) -> Path:
    return tmp_path / "heavy.lock.lease"


def _run(tmp_path: Path, *args: str, script: Path = SCRIPT,
         **extra: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run([shutil.which("sh"), str(script), *args],
                          env=_env(tmp_path, **extra), capture_output=True, text=True, timeout=90)


def _wait(predicate, seconds: float = 15) -> None:
    end = time.monotonic() + seconds
    while not predicate():
        assert time.monotonic() < end, "condition never became true"
        time.sleep(0.01)


@pytest.fixture
def start(tmp_path: Path):
    children = []

    def launch(*args: str, script: Path = SCRIPT, hold_small_lease: bool = False, **extra: str):
        if hold_small_lease:
            argv = [sys.executable, str(SCRIPT.with_suffix(".py")), "--hold-small-lease"]
            extra["MIMIR_HEAVY_TIER"] = "small"
        else:
            argv = ["sh", str(script), *args]
        child = subprocess.Popen(argv, env=_env(tmp_path, **extra),
                                 stdin=subprocess.PIPE if hold_small_lease else None,
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        children.append(child)
        return child

    yield launch
    for child in children:
        if child.poll() is None:
            child.terminate()
        child.communicate(timeout=15)


def _default_large(launch):
    """These tests pin large-tier (whole-machine) behaviour; the helper defaults to medium."""
    def launch_large(*args, **extra):
        extra.setdefault("MIMIR_HEAVY_TIER", "large")
        return launch(*args, **extra)
    return launch_large


def _blocking_payload(release: Path) -> str:
    return ("from pathlib import Path; import time; "
            f"p=Path({str(release)!r})\nwhile not p.exists(): time.sleep(.01)")


@pytest.mark.parametrize("status", [0, 3])
def test_release_on_exit_and_owner_metadata(tmp_path: Path, start, status: int) -> None:
    start = _default_large(start)
    release = tmp_path / "release"
    child = start(sys.executable, "-c",
                  "import os,sys; print(os.environ['MIMIR_HEAVY_LOCK_HELD'], flush=True); "
                  + _blocking_payload(release) + f"\nsys.exit({status})")
    assert child.stdout.readline().strip() == "1"
    owner = json.loads((_lease(tmp_path) / "owner").read_text())
    assert owner["host"] and owner["pid"] > 0 and owner["start_time"] > 0
    assert owner["timeout"] == "60"
    assert len(owner["token"]) == 32
    if sys.platform == "darwin" or Path("/proc/sys/kernel/random/boot_id").is_file():
        assert owner["boot_id"]
    assert owner["heartbeat_interval"] == 0.03
    assert "label" not in owner  # unlabelled holders keep the original record shape
    other_owner = json.loads((_slot(tmp_path, "lease2") / "owner").read_text())
    assert other_owner["token"] != owner["token"] and other_owner["boot_id"] == owner["boot_id"]
    release.touch()
    assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == status
    assert not _lease(tmp_path).exists()
    assert not list(tmp_path.glob("*.retired-*"))


def test_two_wrappers_serialize(tmp_path: Path, start) -> None:
    start = _default_large(start)
    release = tmp_path / "release"
    first = start(sys.executable, "-c", _blocking_payload(release))
    heartbeat = _lease(tmp_path) / "heartbeat"
    _wait(heartbeat.exists)
    second = start("touch", str(tmp_path / "second"))
    # Observe the holder's advancing counter, rather than a process-start sleep.
    _wait(lambda: int(heartbeat.read_text()) >= 8)
    assert second.poll() is None and not (tmp_path / "second").exists()
    release.touch()
    assert (
        first.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS)
        == second.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    )
    assert (tmp_path / "second").exists()


def test_hundreds_of_raced_acquisitions_have_one_holder(tmp_path: Path) -> None:
    # Independent payload mkdir detects overlap, rather than trusting the lease's
    # own assertion of ownership.
    payload = ("from pathlib import Path; import time; "
               f"p=Path({str(tmp_path / 'payload-active')!r}); p.mkdir(); "
               f"log=Path({str(tmp_path / 'completed')!r}); time.sleep(.002); "
               "f=log.open('a'); f.write('done\\n'); f.close(); p.rmdir()")
    with ThreadPoolExecutor(max_workers=12) as pool:
        results = list(pool.map(lambda _: _run(tmp_path, sys.executable, "-c", payload,
                                               MIMIR_HEAVY_TIER="large"), range(240)))
    assert all(p.returncode == 0 for p in results), [p.stderr for p in results if p.returncode]
    assert len((tmp_path / "completed").read_text().splitlines()) == 240
    assert not _lease(tmp_path).exists()


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
def test_signal_kills_command_group_before_release(tmp_path: Path, start, sig: int) -> None:
    holder = start(sys.executable, "-c",
                   "import subprocess,sys,time; "
                   "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)']); "
                   "print('ready', flush=True); time.sleep(60)")
    assert holder.stdout.readline().strip() == "ready"
    holder.send_signal(sig)
    # EOF is held by the grandchild too: communicate proves the whole group died.
    holder.communicate(timeout=15)
    assert holder.returncode == 128 + sig
    assert not _lease(tmp_path).exists()
    assert _run(tmp_path, "true").returncode == 0


def test_overall_timeout_covers_queue_and_execution(tmp_path: Path, start) -> None:
    start = _default_large(start)
    holder = start("sleep", "60", MIMIR_HEAVY_LOCK_TIMEOUT="3")
    _wait(lambda: (_lease(tmp_path) / "owner").exists())
    queued = start("touch", str(tmp_path / "unexpected"), MIMIR_HEAVY_LOCK_TIMEOUT="0.3")
    queued.communicate(timeout=5)  # Far below the payload's unbounded 60-second run.
    assert queued.returncode == 124 and not (tmp_path / "unexpected").exists()
    assert holder.wait(timeout=15) == 124
    assert not _lease(tmp_path).exists()


def test_timeout_helper_allows_term_cleanup_during_kill_grace(tmp_path: Path) -> None:
    release = tmp_path / "release"
    payload = ("import signal,time; "
               "signal.signal(signal.SIGTERM, lambda *_: print('term', flush=True)); "
               + _blocking_payload(release))
    child = subprocess.Popen([sys.executable, str(TIMEOUT_HELPER), "-k", "5s", "0.5s",
                              sys.executable, "-c", payload],
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        assert child.stdout.readline().strip() == "term"
        assert child.poll() is None, "SIGTERM must allow cleanup before SIGKILL"
        release.touch()
        child.communicate(timeout=3)
        assert child.returncode == 124
    finally:
        release.touch()
        child.terminate()
        child.communicate(timeout=10)


def test_timeout_helper_kills_stubborn_command_group_after_grace(tmp_path: Path) -> None:
    payload = ("import signal,subprocess,sys,time; "
               "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
               "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)']); "
               "print('ready', flush=True); time.sleep(60)")
    result = subprocess.run([sys.executable, str(TIMEOUT_HELPER), "-k", "0.2s", "0.5s",
                             sys.executable, "-c", payload],
                            capture_output=True, text=True, timeout=5)
    assert result.stdout.strip() == "ready"
    assert result.returncode == 137, result.stderr


def _is_zombie(pid: int) -> bool:
    stat = Path(f"/proc/{pid}/stat")
    if stat.exists():  # Linux; slim images ship no ps.
        return stat.read_text().rpartition(")")[2].split()[0] == "Z"
    return subprocess.run(["/bin/ps", "-o", "stat=", "-p", str(pid)],
                          capture_output=True, text=True).stdout.strip().startswith("Z")


def test_timeout_helper_tolerates_a_zombie_only_command_group() -> None:
    """macOS answers killpg on an all-zombie group with EPERM (chainlink #2146 fallout)."""
    spec = importlib.util.spec_from_file_location("heavy_timeout_under_test", TIMEOUT_HELPER)
    helper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(helper)
    leader = subprocess.Popen([sys.executable, "-c", "pass"], start_new_session=True)
    try:
        deadline = time.monotonic() + 10
        while not _is_zombie(leader.pid):
            assert time.monotonic() < deadline, "leader never became a zombie"
            time.sleep(0.01)
        helper.signal_group(leader.pid, signal.SIGKILL)  # Zombie-only group.
    finally:
        leader.wait(timeout=10)
    helper.signal_group(leader.pid, signal.SIGKILL)  # Reaped group.


def test_heartbeat_stops_when_child_exits(tmp_path: Path, start) -> None:
    release = tmp_path / "release"
    holder = start(sys.executable, "-c", _blocking_payload(release))
    heartbeat = _lease(tmp_path) / "heartbeat"
    _wait(lambda: heartbeat.exists() and int(heartbeat.read_text()) >= 3)
    # Retain the generation fd to detect writes after detachment as well.
    fd = os.open(_lease(tmp_path), os.O_RDONLY | os.O_DIRECTORY)
    try:
        release.touch()
        assert holder.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
        assert os.listdir(fd) == []
        time.sleep(0.12)
        assert os.listdir(fd) == []
    finally:
        os.close(fd)
    assert not _lease(tmp_path).exists()


def _frozen(tmp_path: Path, timestamp: float = 0) -> Path:
    lease = _lease(tmp_path)
    lease.mkdir()
    (lease / "owner").write_text(json.dumps({"host": "other-host", "pid": 123,
                                            "start_time": timestamp, "timeout": 7200}))
    (lease / "heartbeat").write_text("7\n")
    return lease


def _acquire_slot1(module, lease: Path, stale: float = 600, interval: float = 1) -> int:
    """Take slot 1 (``<base>.lease``) alone through the real acquisition loop.

    A medium acquisition takes exactly slot 1 when nothing else holds the
    lease, so the single-directory protocol tests keep exercising _acquire.
    """
    assert lease.name.endswith(".lease")
    held = module.Heartbeat()
    module._acquire(str(lease)[: -len(".lease")], "medium", stale, interval, held)
    assert list(held.held) == [lease.absolute()]
    return held.held.pop(lease.absolute())


def _helper(path: Path = SCRIPT.with_suffix(".py")):
    spec = importlib.util.spec_from_file_location("heavy_run_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _patch_lease_clock(module, monkeypatch, sleep, *, monotonic=None) -> None:
    # macOS boot-ID lookup uses subprocess waits. Only lease waits should use
    # the fake clock, or those subprocess waits can advance the test scenario.
    if monotonic is None:
        now = 0.0

        def advance(seconds):
            nonlocal now
            now += seconds
            sleep(seconds)

        def monotonic():
            return now
    else:
        advance = sleep
    monkeypatch.setattr(
        module, "time", SimpleNamespace(sleep=advance, monotonic=monotonic, time=time.time),
    )


def _observe(module, fd):
    return module._observation(fd, module._read_owner(fd))


def test_stale_lease_has_single_winner_among_process_waiters(tmp_path: Path, start) -> None:
    start = _default_large(start)
    _frozen(tmp_path, timestamp=10**12)  # future owner time must not prevent recovery
    payload = ("from pathlib import Path; import time; "
               f"p=Path({str(tmp_path / 'active')!r}); p.mkdir(); time.sleep(.05); p.rmdir()")
    waiters = [start(sys.executable, "-c", payload, MIMIR_HEAVY_STALE_SECONDS="1.2") for _ in range(8)]
    outputs = [p.communicate(timeout=SUBPROCESS_HANG_GUARD_SECONDS) for p in waiters]
    assert all(p.returncode == 0 for p in waiters), outputs
    assert sum(err.count("retired stale lease") for _, err in outputs) == 1
    assert not _lease(tmp_path).exists()


def test_retired_cleanup_races_losing_waiter_without_failing_run(tmp_path: Path, monkeypatch, capsys) -> None:
    module = _helper()
    lease = _frozen(tmp_path)
    loser_fd = os.open(lease, os.O_RDONLY | os.O_DIRECTORY)
    observation = _observe(module, loser_fd)
    claimed, resume = threading.Event(), threading.Event()
    real_current, real_rmdir = module._is_current, module.os.rmdir
    retired = []
    loser = None

    def pause_loser(path, identity):
        if threading.current_thread() is not threading.main_thread():
            claimed.set()  # _break_stale has created breaking through its fd.
            assert resume.wait(10)
        return real_current(path, identity)

    with ThreadPoolExecutor(max_workers=1) as pool:
        def race_final_rmdir(path, *, dir_fd=None):
            nonlocal loser
            if dir_fd is None and Path(path).name.startswith(lease.name + ".retired-") and not retired:
                retired.append(Path(path))
                assert not (Path(path) / "breaking").exists()
                loser = pool.submit(module._break_stale, lease, loser_fd, observation)
                assert claimed.wait(10)
                assert (Path(path) / "breaking").is_dir()
                # Real rmdir now raises ENOTEMPTY, with the loser still paused.
            return real_rmdir(path, dir_fd=dir_fd)

        monkeypatch.setattr(module, "_is_current", pause_loser)
        monkeypatch.setattr(module.os, "rmdir", race_final_rmdir)
        # run() owns signal handlers in production; keep this in-process test
        # from changing the test runner's handlers.
        monkeypatch.setattr(module.signal, "signal", lambda *args: None)
        for name, value in _env(tmp_path, MIMIR_HEAVY_STALE_SECONDS="0.06").items():
            monkeypatch.setenv(name, value)
        marker = tmp_path / "ran-with-leftover"
        payload = ("from pathlib import Path; "
                   f"p=Path({str(tmp_path)!r}); "
                   "assert len(list(p.glob('heavy.lock.lease.retired-*'))) == 1; "
                   f"Path({str(marker)!r}).touch()")
        try:
            assert module.run([sys.executable, "-c", payload]) == 0
            assert marker.exists(), "winner's command must run despite ENOTEMPTY"
            assert len(retired) == 1 and not retired[0].exists(), "release must sweep the leftover"
        finally:
            resume.set()
            try:
                if loser is not None:
                    assert loser.result(timeout=10) is False
            finally:
                os.close(loser_fd)
    warnings = [line for line in capsys.readouterr().err.splitlines() if "cleanup deferred" in line]
    assert len(warnings) == 1
    assert f"errno={errno.ENOTEMPTY}" in warnings[0]


@pytest.mark.parametrize("operation", ["acquire", "release"])
def test_sweep_only_retired_directories_for_this_lease(tmp_path: Path, capsys, operation: str) -> None:
    module = _helper()
    lease = tmp_path / "heavy[1].lock.lease"
    fd = _acquire_slot1(module, lease) if operation == "release" else None
    retired = lease.with_name(lease.name + ".retired-old")
    retired.mkdir()
    (retired / "breaking").mkdir()
    other = tmp_path / "heavy1.lock.lease.retired-other"
    other.mkdir()
    target = tmp_path / "target"
    target.mkdir()
    link = lease.with_name(lease.name + ".retired-link")
    link.symlink_to(target, target_is_directory=True)
    ordinary_file = lease.with_name(lease.name + ".retired-file")
    ordinary_file.touch()
    try:
        if operation == "acquire":
            fd = _acquire_slot1(module, lease)
            assert lease.is_dir()
        else:
            module._release(lease, fd)
        assert not retired.exists()
        assert other.is_dir() and target.is_dir() and link.is_symlink() and ordinary_file.is_file()
        assert capsys.readouterr().err == ""
    finally:
        if fd is not None:
            module._release(lease, fd)
            os.close(fd)


@pytest.mark.parametrize("operation", ["acquire", "release"])
@pytest.mark.parametrize("fault", ["delete", "scan", "already-removed"])
def test_retired_sweep_errors_are_nonfatal_and_sanitized(tmp_path: Path, monkeypatch, capsys,
                                                       operation: str, fault: str) -> None:
    module = _helper()
    parent = tmp_path / "parent\n\x1b[31m"
    parent.mkdir()
    lease = parent / "heavy\n\x1b[31m.lock.lease"
    fd = _acquire_slot1(module, lease)
    retired = lease.with_name(lease.name + ".retired-old")
    retired.mkdir()

    def fail(*args, **kwargs):
        error = FileNotFoundError if fault == "already-removed" else PermissionError
        raise error(errno.ENOENT if fault == "already-removed" else errno.EACCES, "unsafe\n\x1btext")

    monkeypatch.setattr(module.os if fault == "scan" else module.shutil,
                        "scandir" if fault == "scan" else "rmtree", fail)
    try:
        if operation == "acquire":
            # Keep the live generation as a replacement, but make a fresh
            # acquisition possible without invoking release's sweep.
            lease.rename(tmp_path / "displaced")
            acquired = _acquire_slot1(module, lease)
            os.close(acquired)
        else:
            module._release(lease, fd)
    finally:
        os.close(fd)
    lines = capsys.readouterr().err.splitlines()
    # Acquisition sweeps both slot names, then releases its queue ticket, which
    # retires and removes the ticket directory and sweeps that name too. So a
    # failing delete warns for slot 1's leftover and for the retired ticket, and
    # a failing scan warns for each sweep (slot 1, slot 2, ticket twice).
    expected = {"already-removed": 0, "delete": 2, "scan": 4} if operation == "acquire" else \
        {"already-removed": 0, "delete": 2, "scan": 2}
    assert len(lines) == expected[fault]
    for line in lines:
        assert "cleanup deferred" in line and "errno=13" in line
        assert "\x1b" not in line and "unsafe" not in line
        assert "\\n" in line and "\\x1b" in line


def test_stale_break_single_winner_preserves_replacement(tmp_path: Path, monkeypatch) -> None:
    # Every waiter observed the old generation. Insert a replacement immediately
    # after the winner's rename, before any delayed loser resumes.
    module = _helper()
    lease = _frozen(tmp_path)
    fds = [os.open(lease, os.O_RDONLY | os.O_DIRECTORY) for _ in range(8)]
    observation = _observe(module, fds[0])
    real_delete = module.shutil.rmtree

    def delete_detached(path):
        assert path != lease, "must rename before deleting: direct deletion races new holders"
        lease.mkdir()
        (lease / "heartbeat").write_text("new-holder\n")
        real_delete(path)

    monkeypatch.setattr(module.shutil, "rmtree", delete_detached)
    try:
        winners = [module._break_stale(lease, fd, observation) for fd in fds]
        assert winners == [True] + [False] * 7
        assert (lease / "heartbeat").read_text() == "new-holder\n"
    finally:
        for fd in fds:
            os.close(fd)


def test_failed_stale_rename_does_not_delete(tmp_path: Path, monkeypatch) -> None:
    module = _helper()
    lease = _frozen(tmp_path)
    fd = os.open(lease, os.O_RDONLY | os.O_DIRECTORY)

    def lost_rename(*args):
        raise FileNotFoundError("another waiter won")

    def unexpected_delete(*args):
        pytest.fail("a failed rename must never delete a lease")

    monkeypatch.setattr(Path, "rename", lost_rename)
    monkeypatch.setattr(module.shutil, "rmtree", unexpected_delete)
    try:
        assert module._break_stale(lease, fd, _observe(module, fd)) is False
        assert (lease / "heartbeat").read_text() == "7\n"
    finally:
        os.close(fd)


def test_abandoned_empty_lease_gets_full_monotonic_grace(tmp_path: Path, monkeypatch) -> None:
    module = _helper()
    lease = _lease(tmp_path)
    lease.mkdir()  # creator died between mkdir and its first heartbeat
    now = [100.0]
    sleeps = []

    def advance(seconds):
        sleeps.append(seconds)
        now[0] += 100

    _patch_lease_clock(module, monkeypatch, advance, monotonic=lambda: now[0])
    real_break, breaks = module._break_stale, []

    def observed_break(*args):
        breaks.append(now[0])
        return real_break(*args)

    monkeypatch.setattr(module, "_break_stale", observed_break)
    fd = _acquire_slot1(module, lease)
    try:
        # Broken once, and only after the full 600 s of unchanged observation.
        assert len(breaks) == 1 and breaks[0] - 100.0 >= 600
        assert len(sleeps) <= 7
    finally:
        module._release(lease, fd)
        os.close(fd)


@pytest.mark.parametrize("change", ["counter", "generation", "owner", "missing"])
def test_break_revalidates_observed_generation_and_counter(tmp_path: Path, monkeypatch, change: str) -> None:
    module = _helper()
    lease = _frozen(tmp_path)
    fd = os.open(lease, os.O_RDONLY | os.O_DIRECTORY)
    try:
        observation = _observe(module, fd)
        displaced = tmp_path / "old-generation"
        if change in ("generation", "missing"):
            lease.rename(displaced)
            if change == "generation":
                _frozen(tmp_path)  # Identical legacy contents, different generation.
            else:
                def unexpected_retire(path):
                    pytest.fail("a missing path must not be renamed; it could have a new holder")

                monkeypatch.setattr(module, "_retire", unexpected_retire)
        elif change == "owner":
            module._hold(fd, "medium", "slot1")
            (lease / "heartbeat").write_text("7\n")
        else:
            (lease / "heartbeat").write_text("8\n")
        assert module._break_stale(lease, fd, observation) is False
        assert lease.is_dir() == (change != "missing")
        assert not (lease / "breaking").exists()
        assert not (displaced / "breaking").exists()
    finally:
        os.close(fd)


def test_normal_release_coordinates_with_inflight_stale_break(tmp_path: Path, monkeypatch) -> None:
    module = _helper()
    lease = _frozen(tmp_path)
    fd = os.open(lease, os.O_RDONLY | os.O_DIRECTORY)
    renaming, resume, release_waiting = threading.Event(), threading.Event(), threading.Event()
    real_retire, real_sleep = module._retire, module.time.sleep
    retired_by = []

    def pause_retire(path):
        retired_by.append(threading.current_thread().name)
        renaming.set()
        assert resume.wait(10)
        real_retire(path)
        lease.mkdir()
        (lease / "heartbeat").write_text("replacement\n")

    def observe_wait(seconds):
        if threading.current_thread().name == "releasing-holder":
            release_waiting.set()
        real_sleep(seconds)

    monkeypatch.setattr(module, "_retire", pause_retire)
    _patch_lease_clock(module, monkeypatch, observe_wait, monotonic=time.monotonic)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            breaker = pool.submit(module._break_stale, lease, fd, _observe(module, fd))
            assert renaming.wait(10)

            def release():
                threading.current_thread().name = "releasing-holder"
                module._release(lease, fd)

            holder = pool.submit(release)
            try:
                assert release_waiting.wait(10), "holder did not wait for stale-break claim"
            finally:
                resume.set()
            assert breaker.result(timeout=10) is True
            holder.result(timeout=10)
        assert len(retired_by) == 1
        assert (lease / "heartbeat").read_text() == "replacement\n"
    finally:
        resume.set()
        os.close(fd)


def test_displaced_holder_never_updates_or_releases_replacement(tmp_path: Path, start) -> None:
    release = tmp_path / "release"
    holder = start(sys.executable, "-c", _blocking_payload(release))
    lease = _lease(tmp_path)
    _wait(lambda: (lease / "heartbeat").exists() and int((lease / "heartbeat").read_text()) >= 3)
    displaced = tmp_path / "displaced"
    lease.rename(displaced)
    _frozen(tmp_path)
    initial = int((displaced / "heartbeat").read_text())
    _wait(lambda: int((displaced / "heartbeat").read_text()) > initial)
    assert (lease / "heartbeat").read_text() == "7\n"
    release.touch()
    assert holder.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    assert (lease / "heartbeat").read_text() == "7\n"


def test_release_rechecks_generation_after_claim(tmp_path: Path, monkeypatch) -> None:
    module = _helper()
    lease = _lease(tmp_path)
    fd = _acquire_slot1(module, lease)
    displaced = tmp_path / "displaced"
    mkdir = module.os.mkdir

    def replace_before_claim(path, mode=0o777, *, dir_fd=None):
        if path == "breaking" and dir_fd == fd:
            # Another waiter retired the old generation; its cleanup is delayed.
            lease.rename(displaced)
            _frozen(tmp_path)
        return mkdir(path, mode, dir_fd=dir_fd)

    monkeypatch.setattr(module.os, "mkdir", replace_before_claim)
    try:
        module._release(lease, fd)
        assert (lease / "heartbeat").read_text() == "7\n"
        assert not (displaced / "breaking").exists()
    finally:
        os.close(fd)


@pytest.mark.parametrize("timestamp", [0, 10**12])
def test_changing_counter_with_old_or_future_timestamp_is_never_broken(tmp_path: Path, start, timestamp: float) -> None:
    lease = _frozen(tmp_path, timestamp)
    stop = threading.Event()

    def update():
        counter = 7
        while not stop.wait(.02):
            counter += 1
            temporary = lease / "update"
            temporary.write_text(f"{counter}\n")
            temporary.replace(lease / "heartbeat")

    updater = threading.Thread(target=update)
    updater.start()
    try:
        waiter = start("touch", str(tmp_path / "entered"), MIMIR_HEAVY_STALE_SECONDS="1.2")
        # Multiple complete stale windows while the counter keeps changing.
        end = time.monotonic() + 2.5
        _wait(lambda: time.monotonic() >= end)
        assert waiter.poll() is None
        assert not (tmp_path / "entered").exists()
        assert json.loads((lease / "owner").read_text())["start_time"] == timestamp
    finally:
        stop.set()
        updater.join(timeout=10)


@pytest.mark.parametrize("fault", ["missing-parent", "not-directory", "symlink", "unwritable", "timeout", "no-timeout", "python", "invalid-stale", "invalid-interval", "invalid-tier"])
def test_unusable_configuration_fails_closed(tmp_path: Path, fault: str) -> None:
    extra = {}
    if fault == "missing-parent":
        extra["MIMIR_HEAVY_LOCK_FILE"] = str(tmp_path / "absent" / "heavy.lock")
    elif fault == "not-directory":
        _lease(tmp_path).touch()
    elif fault == "symlink":
        target = tmp_path / "target"
        target.mkdir()
        _lease(tmp_path).symlink_to(target, target_is_directory=True)
    elif fault == "unwritable":
        # /sys is read-only even in root sandboxes. Non-root/macOS uses EACCES.
        if sys.platform == "linux" and os.geteuid() == 0:
            extra["MIMIR_HEAVY_LOCK_FILE"] = "/sys/mimir-heavy-test.lock"
        else:
            parent = tmp_path / "readonly"
            parent.mkdir(mode=0o555)
            extra["MIMIR_HEAVY_LOCK_FILE"] = str(parent / "heavy.lock")
    elif fault == "timeout":
        extra["MIMIR_HEAVY_TIMEOUT_TOOL"] = str(tmp_path / "absent-tool")
    elif fault == "no-timeout":
        bindir = tmp_path / "bin"
        bindir.mkdir()
        (bindir / "python3").symlink_to(sys.executable)
        extra["PATH"] = str(bindir)
        extra["MIMIR_HEAVY_TIMEOUT_TOOL"] = ""
    elif fault == "python":
        extra["MIMIR_HEAVY_PYTHON"] = str(tmp_path / "absent-python")
    elif fault == "invalid-tier":
        extra["MIMIR_HEAVY_TIER"] = "huge"
    elif fault == "invalid-interval":
        extra["MIMIR_HEAVY_HEARTBEAT_SECONDS"] = "600"
    else:
        extra["MIMIR_HEAVY_STALE_SECONDS"] = "nan"
    result = _run(tmp_path, sys.executable, "-c", "print('RAN')", **extra)
    assert result.returncode != 0, result
    assert "RAN" not in result.stdout
    assert "heavy_run:" in result.stderr
    if fault in {"timeout", "no-timeout"}:
        assert "requires gtimeout or timeout" in result.stderr


@pytest.mark.parametrize("setting", ["unset", "empty", "held"])
def test_unconfigured_or_ancestor_held_runs_directly(tmp_path: Path, setting: str) -> None:
    env = _env(tmp_path, MIMIR_HEAVY_TIMEOUT_TOOL="/absent")
    if setting == "unset":
        env.pop("MIMIR_HEAVY_LOCK_FILE")
    elif setting == "empty":
        env["MIMIR_HEAVY_LOCK_FILE"] = ""
    else:
        env["MIMIR_HEAVY_LOCK_HELD"] = "1"
    result = subprocess.run(["sh", str(SCRIPT), "sh", "-c", "echo ran"], env=env,
                            capture_output=True, text=True, timeout=15)
    assert result.returncode == 0 and result.stdout.strip() == "ran"
    assert not _lease(tmp_path).exists()


def test_nested_wrapper_inherits_held_marker(tmp_path: Path) -> None:
    result = _run(tmp_path, "sh", str(SCRIPT), "sh", "-c", "echo held=$MIMIR_HEAVY_LOCK_HELD")
    assert result.returncode == 0 and result.stdout.strip() == "held=1"
    assert not _lease(tmp_path).exists()


@pytest.mark.parametrize("override", ["MIMIR_HEAVY_TIMEOUT_TOOL", "MIMIR_HEAVY_GTIMEOUT"])
def test_timeout_tool_override_and_arguments(tmp_path: Path, override: str) -> None:
    timeout = tmp_path / "custom-timeout"
    log = tmp_path / "timeout-args"
    timeout.write_text(f'#!/bin/sh\nprintf "%s\\n" "$1" "$2" "$3" > "{log}"\nshift 3\nexec "$@"\n')
    timeout.chmod(0o755)
    extra = {"MIMIR_HEAVY_TIMEOUT_TOOL": "", override: str(timeout),
             "MIMIR_HEAVY_LOCK_TIMEOUT": "123"}
    result = _run(tmp_path, "true", **extra)
    assert result.returncode == 0, result.stderr
    assert log.read_text().splitlines() == ["-k", "10s", "123s"]


@pytest.mark.parametrize("platform,expected", [("Darwin", "gtimeout"), ("Linux", "timeout")])
def test_timeout_tool_is_selected_for_platform(tmp_path: Path, platform: str, expected: str) -> None:
    bindir = tmp_path / "bin"
    bindir.mkdir()
    log = tmp_path / "selected"
    for name in ("timeout", "gtimeout"):
        tool = bindir / name
        tool.write_text(f'#!/bin/sh\nprintf "%s" "{name}" > "{log}"\nshift 3\nexec "$@"\n')
        tool.chmod(0o755)
    uname = bindir / "uname"
    uname.write_text(f'#!/bin/sh\nprintf "%s" "{platform}"\n')
    uname.chmod(0o755)
    (bindir / "dirname").symlink_to(shutil.which("dirname"))
    result = _run(tmp_path, sys.executable, "-c", "pass", PATH=str(bindir),
                  MIMIR_HEAVY_TIMEOUT_TOOL="")
    assert result.returncode == 0, result.stderr
    assert log.read_text() == expected


def test_requires_a_command(tmp_path: Path) -> None:
    result = _run(tmp_path)
    assert result.returncode == 64 and "usage" in result.stderr


def test_lease_generation_is_shared_across_identities_whatever_the_umask(tmp_path: Path) -> None:
    # Participants are different uids without a shared group (host user, container
    # mimir and worklink). A stale waiter must create its breaker claim inside the
    # holder's generation and read its heartbeat, so a strict holder umask must not
    # leak into the lease. The payload observes the live generation.
    probe = tmp_path / "modes.json"
    payload = ("import json, os, stat; from pathlib import Path; "
               f"lease=Path({str(_lease(tmp_path))!r}); "
               "mode=lambda p: stat.S_IMODE(os.stat(p).st_mode); "
               f"Path({str(probe)!r}).write_text(json.dumps("
               "{'lease': mode(lease), 'owner': mode(lease/'owner'), 'heartbeat': mode(lease/'heartbeat')}))")
    child = subprocess.Popen(["sh", str(SCRIPT), sys.executable, "-c", payload], env=_env(tmp_path),
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                             umask=0o077)
    out, err = child.communicate(timeout=60)
    assert child.returncode == 0, (out, err)
    assert json.loads(probe.read_text()) == {"lease": 0o777, "owner": 0o644, "heartbeat": 0o644}


def test_generation_is_published_open_and_the_umask_is_restored(tmp_path: Path, monkeypatch) -> None:
    # Observe the generation at the instant mkdir publishes it: a concurrent
    # waiter of another identity must never see a umask-restricted directory.
    module = _helper()
    real_mkdir, modes = module.os.mkdir, []

    def observed(path, mode=0o777, **kwargs):
        real_mkdir(path, mode, **kwargs)
        if Path(path) == _lease(tmp_path):
            modes.append((stat.S_IMODE(os.stat(path).st_mode), os.umask(os.umask(0))))

    monkeypatch.setattr(module.os, "mkdir", observed)
    previous = os.umask(0o077)
    try:
        fd = _acquire_slot1(module, _lease(tmp_path))
        after = os.umask(0o077)
    finally:
        os.umask(previous)
    os.close(fd)
    assert modes == [(0o777, 0)]
    assert after == 0o077


@pytest.mark.skipif(sys.platform != "linux" or os.geteuid() != 0,
                    reason="two real identities need Linux root")
@pytest.mark.parametrize("holder_uid, waiter_uid", [(41001, 41002), (41002, 41001)])
def test_stale_lease_recovers_across_identities_without_a_shared_group(
        tmp_path: Path, holder_uid: int, waiter_uid: int) -> None:
    # Real wrappers as two uids with distinct primary groups, no supplementary
    # groups and umask 022: the holder dies by SIGKILL, the other identity must
    # retire its lease. Everything both identities touch lives in one shared tree.
    import tempfile
    shared = Path(tempfile.mkdtemp(prefix="heavy-xuid-", dir="/tmp"))
    try:
        shared.chmod(0o755)
        locks = shared / "locks"
        locks.mkdir()
        locks.chmod(0o777)  # shared parent: writable by all, not sticky
        tools = shared / "bin"
        tools.mkdir()
        for name in ("sh", "dirname", "uname", "sleep"):
            (tools / name).symlink_to(shutil.which(name, path=os.defpath) or f"/bin/{name}")
        timeout = shared / "test-timeout"
        timeout.write_text(f"#!/bin/sh\nexec {shlex.quote(sys.executable)} "
                           f'{shlex.quote(str(TIMEOUT_HELPER))} "$@"\n')
        timeout.chmod(0o755)
        env = _env(locks, PATH=str(tools), MIMIR_HEAVY_TIMEOUT_TOOL=str(timeout),
                   MIMIR_HEAVY_STALE_SECONDS="1")
        probe = subprocess.run([sys.executable, "-c", "pass"], user=holder_uid, group=holder_uid,
                               extra_groups=[], capture_output=True)
        if probe.returncode:
            pytest.skip("interpreter is not readable by an unprivileged identity here")

        def wrapper(uid: int, log: Path, *command: str) -> subprocess.Popen[bytes]:
            # Files, not pipes: the holder's orphaned command group would keep a pipe open.
            with log.open("wb") as output:
                return subprocess.Popen(["sh", str(SCRIPT), *command], env=env, user=uid, group=uid,
                                        extra_groups=[], umask=0o022, start_new_session=True,
                                        stdout=output, stderr=subprocess.STDOUT)

        scratch = shared / "scratch"
        scratch.mkdir()
        scratch.chmod(0o777)
        pid_file = scratch / "holder.pid"
        holder_log = shared / "holder.log"
        holder = wrapper(holder_uid, holder_log, sys.executable, "-c",
                         f"import os, time; open({str(pid_file)!r}, 'w').write(str(os.getpid())); time.sleep(300)")
        try:
            _wait(lambda: pid_file.exists() and (_lease(locks) / "heartbeat").exists())
        except AssertionError:
            os.killpg(holder.pid, signal.SIGKILL)
            holder.wait(timeout=15)
            raise AssertionError(holder_log.read_text()) from None
        # Kill the lease helper itself (the timeout tool runs it in its own group)
        # before its command, so it can never release: a dead holder, not an exit.
        helper_pid = json.loads((_lease(locks) / "owner").read_text())["pid"]
        os.kill(helper_pid, signal.SIGKILL)
        os.killpg(holder.pid, signal.SIGKILL)
        holder.wait(timeout=15)
        os.kill(int(pid_file.read_text()), signal.SIGKILL)  # the orphaned command group
        assert _lease(locks).stat().st_uid == holder_uid

        done = scratch / "waiter-ran"
        waiter_log = shared / "waiter.log"
        waiter = wrapper(waiter_uid, waiter_log, sys.executable, "-c", f"open({str(done)!r}, 'w').close()")
        waiter.wait(timeout=60)
        err = waiter_log.read_text()
        assert waiter.returncode == 0, err
        assert done.exists()
        # The dead holder ran large (the default), so it left both slots to retire.
        assert err.count("retired stale lease") == 2, err
        assert not _lease(locks).exists() and not _slot(locks, "lease2").exists()
    finally:
        shutil.rmtree(shared, ignore_errors=True)


@pytest.mark.skipif(sys.platform != "linux" or os.geteuid() != 0,
                    reason="two real identities need Linux root")
def test_waiter_of_another_identity_waits_through_generation_initialization(tmp_path: Path) -> None:
    # A umask-077 holder of one uid is paused between publishing its generation
    # and taking ownership; a real waiter of another uid (no shared group) must
    # keep waiting, then run once the holder releases.
    import tempfile
    shared = Path(tempfile.mkdtemp(prefix="heavy-xinit-", dir="/tmp"))
    try:
        shared.chmod(0o755)
        locks, scratch = shared / "locks", shared / "scratch"
        for directory in (locks, scratch):
            directory.mkdir()
            directory.chmod(0o777)
        tools = shared / "bin"
        tools.mkdir()
        for name in ("sh", "dirname", "uname", "sleep"):
            (tools / name).symlink_to(shutil.which(name, path=os.defpath) or f"/bin/{name}")
        timeout = shared / "test-timeout"
        timeout.write_text(f"#!/bin/sh\nexec {shlex.quote(sys.executable)} "
                           f'{shlex.quote(str(TIMEOUT_HELPER))} "$@"\n')
        timeout.chmod(0o755)
        lease = _lease(locks)
        published, go, done = scratch / "published", scratch / "go", scratch / "waiter-ran"
        harness = shared / "holder.py"
        harness.write_text(f"""
import importlib.util, os, time
from pathlib import Path
spec = importlib.util.spec_from_file_location("heavy_run_holder", {str(SCRIPT.with_suffix('.py'))!r})
module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
real_mkdir = module.os.mkdir
def paused(path, mode=0o777, **kwargs):
    real_mkdir(path, mode, **kwargs)
    Path({str(published)!r}).touch()
    while not Path({str(go)!r}).exists():
        time.sleep(.01)
module.os.mkdir = paused
held = module.Heartbeat()
module._acquire({str(locks / "heavy.lock")!r}, "medium", 600, 1, held)
assert list(held.held) == [Path({str(lease)!r})]
for path, fd in held.held.items():
    module._release(path, fd)
    os.close(fd)
""")
        harness.chmod(0o644)
        probe = subprocess.run([sys.executable, "-c", "pass"], user=41001, group=41001,
                               extra_groups=[], capture_output=True)
        if probe.returncode:
            pytest.skip("interpreter is not readable by an unprivileged identity here")
        holder = subprocess.Popen([sys.executable, str(harness)], user=41001, group=41001,
                                  extra_groups=[], umask=0o077,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        _wait(published.exists)
        waiter_log = shared / "waiter.log"
        with waiter_log.open("wb") as output:
            waiter = subprocess.Popen(
                ["sh", str(SCRIPT), sys.executable, "-c", f"open({str(done)!r}, 'w').close()"],
                env=_env(locks, PATH=str(tools), MIMIR_HEAVY_TIMEOUT_TOOL=str(timeout)),
                user=41002, group=41002, extra_groups=[], umask=0o022,
                stdout=output, stderr=subprocess.STDOUT)
        time.sleep(1.5)  # the waiter observes the initializing generation repeatedly
        assert waiter.poll() is None, waiter_log.read_text()
        assert not done.exists()
        go.touch()
        assert holder.wait(timeout=30) == 0, holder.stderr.read()
        assert waiter.wait(timeout=60) == 0, waiter_log.read_text()
        assert done.exists()
    finally:
        shutil.rmtree(shared, ignore_errors=True)


def _marking_payload(entered: Path, release: Path) -> str:
    return (f"from pathlib import Path; Path({str(entered)!r}).touch()\n"
            + _blocking_payload(release))


def _slot(tmp_path: Path, name: str) -> Path:
    return tmp_path / f"heavy.lock.{name}"


def test_two_medium_jobs_share_the_lease_and_a_third_waits(tmp_path: Path, start) -> None:
    entered = {name: tmp_path / f"{name}-in" for name in ("m1", "m2", "m3")}
    release = {name: tmp_path / f"{name}-release" for name in ("m1", "m2")}
    m1 = start(sys.executable, "-c", _marking_payload(entered["m1"], release["m1"]), MIMIR_HEAVY_TIER="medium")
    _wait(entered["m1"].exists)
    m2 = start(sys.executable, "-c", _marking_payload(entered["m2"], release["m2"]), MIMIR_HEAVY_TIER="medium")
    _wait(entered["m2"].exists)  # Both medium commands run at once.
    assert json.loads((_slot(tmp_path, "lease2") / "owner").read_text())["tier"] == "medium"
    m3 = start("touch", str(entered["m3"]), MIMIR_HEAVY_TIER="medium")
    heartbeat = _slot(tmp_path, "lease") / "heartbeat"
    seen = int(heartbeat.read_text())
    _wait(lambda: int(heartbeat.read_text()) >= seen + 8)
    assert m3.poll() is None and not entered["m3"].exists()
    release["m1"].touch()
    _wait(entered["m3"].exists)
    release["m2"].touch()
    for child in (m1, m2, m3):
        assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0


def test_waiting_large_job_runs_alone_before_later_medium_jobs(tmp_path: Path, start) -> None:
    start = _default_large(start)
    entered = {name: tmp_path / f"{name}-in" for name in ("m1", "large", "m2")}
    release = {name: tmp_path / f"{name}-release" for name in ("m1", "large", "m2")}
    m1 = start(sys.executable, "-c", _marking_payload(entered["m1"], release["m1"]), MIMIR_HEAVY_TIER="medium")
    _wait(entered["m1"].exists)
    # No tier means large: v1 callers keep running alone.
    large = start(sys.executable, "-c", _marking_payload(entered["large"], release["large"]))
    _wait(_slot(tmp_path, "lease2").is_dir)  # At the queue head, it holds the free slot.
    m2 = start(sys.executable, "-c", _marking_payload(entered["m2"], release["m2"]), MIMIR_HEAVY_TIER="medium")
    heartbeat = _slot(tmp_path, "lease") / "heartbeat"
    seen = int(heartbeat.read_text())
    _wait(lambda: int(heartbeat.read_text()) >= seen + 8)
    assert not entered["large"].exists() and not entered["m2"].exists()
    release["m1"].touch()
    _wait(entered["large"].exists)
    assert _slot(tmp_path, "lease").is_dir() and _slot(tmp_path, "lease2").is_dir()
    assert not entered["m2"].exists()
    release["large"].touch()
    _wait(entered["m2"].exists)
    release["m2"].touch()
    for child in (m1, large, m2):
        assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0


def _medium_acquire_blocked_until(module, tmp_path: Path, monkeypatch, blocker: Path,
                                  rounds: int = 50) -> tuple[int, list[Path]]:
    """Run a medium _acquire whose sleep removes ``blocker`` after ``rounds`` waits."""
    sleeps = []

    def fake_sleep(seconds):
        sleeps.append(seconds)
        if len(sleeps) == rounds:
            assert not _slot(tmp_path, "lease2").exists()
            shutil.rmtree(blocker)

    _patch_lease_clock(module, monkeypatch, fake_sleep)
    held = module.Heartbeat()
    module._acquire(str(tmp_path / "heavy.lock"), "medium", 600, 1, held)
    taken = list(held.held)
    for path, fd in held.held.items():
        module._release(path, fd)
        os.close(fd)
    return len(sleeps), taken


@pytest.mark.parametrize("tier", [None, "large", "unknown", "medium"])
def test_medium_takes_slot_two_only_beside_a_medium_slot_one(tmp_path: Path, monkeypatch, tier) -> None:
    module = _helper()
    holder = _frozen(tmp_path)  # A v1 holder writes no tier.
    if tier is not None:
        owner = json.loads((holder / "owner").read_text())
        (holder / "owner").write_text(json.dumps({**owner, "tier": tier}))
    rounds, taken = _medium_acquire_blocked_until(module, tmp_path, monkeypatch, holder)
    if tier == "medium":
        assert (rounds, taken) == (0, [_slot(tmp_path, "lease2").absolute()])
    else:  # Missing, large or unreadable tiers all count as large.
        assert (rounds, taken) == (50, [_slot(tmp_path, "lease").absolute()])


@pytest.mark.parametrize("waiting_large", [False, True])
def test_legacy_large_intent_still_blocks_new_medium_jobs(tmp_path: Path, monkeypatch, waiting_large) -> None:
    module = _helper()
    intent = _slot(tmp_path, "intent")
    if waiting_large:
        intent.mkdir()
        (intent / "owner").write_text(json.dumps({"tier": "large", "role": "intent"}))
        (intent / "heartbeat").write_text("1\n")
    rounds, taken = _medium_acquire_blocked_until(module, tmp_path, monkeypatch, intent)
    assert taken == [_slot(tmp_path, "lease").absolute()]
    assert rounds == (50 if waiting_large else 0)


def test_medium_pair_handoff_keeps_a_v2_large_out_until_the_slot_two_medium_exits(tmp_path: Path, start) -> None:
    start = _default_large(start)
    # The slot-1 medium leaves first; slot 1 is free while slot 2's medium runs on.
    entered = {name: tmp_path / f"{name}-in" for name in ("m1", "m2", "large")}
    release = {name: tmp_path / f"{name}-release" for name in ("m1", "m2", "large")}
    m1 = start(sys.executable, "-c", _marking_payload(entered["m1"], release["m1"]), MIMIR_HEAVY_TIER="medium")
    _wait(entered["m1"].exists)
    m2 = start(sys.executable, "-c", _marking_payload(entered["m2"], release["m2"]), MIMIR_HEAVY_TIER="medium")
    _wait(entered["m2"].exists)
    release["m1"].touch()
    assert m1.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    large = start(sys.executable, "-c", _marking_payload(entered["large"], release["large"]))
    heartbeat = _slot(tmp_path, "lease2") / "heartbeat"
    _wait(lambda: _slot(tmp_path, "lease").is_dir())  # The large job holds slot 1 ...
    seen = int(heartbeat.read_text())
    _wait(lambda: int(heartbeat.read_text()) >= seen + 8)
    assert not entered["large"].exists()  # ... but waits for the slot-2 medium.
    release["m2"].touch()
    _wait(entered["large"].exists)
    release["large"].touch()
    for child in (m2, large):
        assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0


def test_documented_gap_a_slot_one_only_helper_can_join_a_slot_two_medium(tmp_path: Path, start) -> None:
    # Characterizes the limitation heavy_run.py documents: an older helper knows
    # only slot 1, so after the handoff above it can take slot 1 beside the
    # remaining slot-2 medium. That is why medium needs every participant
    # upgraded. A change that closes the gap should flip this assertion.
    module = _helper()
    entered = {name: tmp_path / f"{name}-in" for name in ("m1", "m2")}
    release = {name: tmp_path / f"{name}-release" for name in ("m1", "m2")}
    m1 = start(sys.executable, "-c", _marking_payload(entered["m1"], release["m1"]), MIMIR_HEAVY_TIER="medium")
    _wait(entered["m1"].exists)
    m2 = start(sys.executable, "-c", _marking_payload(entered["m2"], release["m2"]), MIMIR_HEAVY_TIER="medium")
    _wait(entered["m2"].exists)
    release["m1"].touch()
    assert m1.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    slot1 = _slot(tmp_path, "lease")
    fd = module.Lease(slot1.absolute(), 600).try_take()  # What a v1 helper does.
    try:
        assert fd is not None and _slot(tmp_path, "lease2").is_dir()
    finally:
        if fd is not None:
            module._release(slot1.absolute(), fd)
            os.close(fd)
        release["m2"].touch()
    assert m2.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0


def test_jobs_start_in_arrival_order(tmp_path: Path, start) -> None:
    start = _default_large(start)
    # A large job holds the machine; three medium jobs queue behind it in order.
    entered = {name: tmp_path / f"{name}-in" for name in ("large", "a", "b", "c")}
    release = {name: tmp_path / f"{name}-release" for name in ("large", "a", "b", "c")}
    large = start(sys.executable, "-c", _marking_payload(entered["large"], release["large"]))
    _wait(entered["large"].exists)
    queue = _slot(tmp_path, "queue")
    children = [large]
    for count, name in enumerate(("a", "b", "c"), start=1):
        children.append(start(sys.executable, "-c", _marking_payload(entered[name], release[name]),
                              MIMIR_HEAVY_TIER="medium"))
        _wait(lambda: len([p for p in queue.iterdir() if p.name.isdigit()]) == count)
    release["large"].touch()
    _wait(lambda: entered["a"].exists() and entered["b"].exists())
    assert not entered["c"].exists()  # Two medium slots, taken by the first two arrivals.
    release["b"].touch()
    _wait(entered["c"].exists)
    for name in ("a", "c"):
        release[name].touch()
    for child in children:
        assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0


def _remap_inode_view(module, monkeypatch, *, stable: bool) -> None:
    # Use an independent filesystem view for only this helper, so the other
    # observer and filesystem assertions keep seeing the underlying values.
    def remap(info, offset):
        return SimpleNamespace(st_dev=info.st_dev + offset, st_ino=info.st_ino + offset)

    monkeypatch.setattr(module, "os", SimpleNamespace(
        **{**vars(os), "stat": lambda *args, **kwargs: remap(os.stat(*args, **kwargs), 100),
           "fstat": lambda fd: remap(os.fstat(fd), 100 if stable else 200)},
    ))


@pytest.mark.parametrize("metadata", ["current", "legacy", "unparseable"])
def test_cross_host_queue_waits_for_a_lagging_older_ticket(tmp_path: Path, monkeypatch,
                                                         metadata: str) -> None:
    host, guest = _helper(), _helper()
    base = str(tmp_path / "heavy.lock")
    ticket, fd = host.Queue(base, 2).enqueue()
    host._hold(fd, "medium", "ticket")
    if metadata == "legacy":
        (ticket / "owner").write_text('{"host": "macOS", "pid": 123, "role": "ticket"}\n')
    elif metadata == "unparseable":
        (ticket / "owner").write_bytes(b"\xff")
    heartbeat = host.Heartbeat()
    heartbeat.held[ticket] = fd
    now = [0.0]
    _remap_inode_view(guest, monkeypatch, stable=True)
    assert guest.os.stat(ticket).st_ino != host.os.stat(ticket).st_ino
    host_slot = _lease(tmp_path)
    host_slot_fds = []
    guest_held = guest.Heartbeat()

    def advance(_delay):
        now[0] += 0.5
        if now[0] <= 4 and now[0].is_integer():
            heartbeat.beat()
        if now[0] == 4:
            slot_fd = host.Lease(host_slot, 2).try_take()
            assert slot_fd is not None, "the guest took the older host ticket's slot"
            host_slot_fds.append(slot_fd)
            host._hold(slot_fd, "medium", "slot1")
            host._release(ticket, fd)
        assert now[0] <= 5, "the guest did not make progress after the host entered"

    real_read = guest._read

    def lagged_read(open_fd, name):
        value = real_read(open_fd, name)
        # A heartbeat arrives 1.5 seconds late: the first visible advance is
        # at t=2.5, beyond the old two-second stale threshold.
        if name == "heartbeat" and value is not None and os.path.sameopenfile(fd, open_fd):
            return f"{max(0, int(now[0] - 1.5))}\n"
        return value

    monkeypatch.setattr(guest, "_read", lagged_read)
    monkeypatch.setattr(guest, "time", SimpleNamespace(monotonic=lambda: now[0], sleep=advance,
                                                      time=time.time))
    try:
        # A guest that beats faster must still use the known owner's interval;
        # with an unknown owner it falls back to its own interval.
        interval = 0.5 if metadata == "current" else 1
        guest._acquire(base, "medium", 2, interval, guest_held)
        assert list(guest_held.held) == [_slot(tmp_path, "lease2")], (
            "the guest overtook the older live host ticket"
        )
    finally:
        for path, held_fd in guest_held.held.items():
            guest._release(path, held_fd)
            os.close(held_fd)
        for slot_fd in host_slot_fds:
            host._release(host_slot, slot_fd)
            os.close(slot_fd)
        host._release(ticket, fd)
        os.close(fd)


def test_crashed_ticket_is_reclaimed_across_an_inode_remap(tmp_path: Path, monkeypatch) -> None:
    host, guest = _helper(), _helper()
    base = str(tmp_path / "heavy.lock")
    host_queue = host.Queue(base, 3)
    ticket, fd = host_queue.enqueue()
    # The owner advertises a slower heartbeat; its floor is 6 seconds.
    host._hold(fd, "medium", "ticket", 2)
    host._write(fd, "heartbeat", "7\n")
    os.close(fd)  # Crashed before it could release.
    guest_queue = guest.Queue(base, 3)
    mine, mine_fd = guest_queue.enqueue()
    guest._hold(mine_fd, "medium", "ticket")
    now = [0]
    monkeypatch.setattr(guest, "time", SimpleNamespace(monotonic=lambda: now[0]))
    read = guest._read

    def read_with_older_sample(fd, name):
        return "3\n" if now[0] == 5 and name == "heartbeat" else read(fd, name)

    monkeypatch.setattr(guest, "_read", read_with_older_sample)
    _remap_inode_view(guest, monkeypatch, stable=True)
    try:
        assert not guest_queue.at_head(mine)
        # Simulate a remap after the initial observation; an fd and the path
        # can now report different numbers for the same shared directory.
        _remap_inode_view(guest, monkeypatch, stable=False)
        now[0] = 5
        assert not guest_queue.at_head(mine)
        assert ticket.is_dir()
        now[0] = 6
        guest_queue.at_head(mine)  # Retires the ticket; re-lists on the next pass.
        assert not ticket.exists()
        assert guest_queue.at_head(mine)
        guest._release(mine, mine_fd)
        assert not mine.exists()
    finally:
        os.close(mine_fd)


def test_reused_ticket_with_unparseable_owner_gets_its_own_stale_window(tmp_path: Path, monkeypatch) -> None:
    module = _helper()
    queue = module.Queue(str(tmp_path / "heavy.lock"), 3)
    now = [0]
    monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: now[0]))
    ticket, fd = queue.enqueue()
    os.close(fd)
    mine = ticket.with_name("000000000002")

    def publish_counter():
        (ticket / "owner").write_bytes(b"\xff")
        (ticket / "heartbeat").write_text("0\n")

    publish_counter()
    assert not queue.at_head(mine)
    shutil.rmtree(ticket)
    ticket.mkdir()  # A delayed enqueuer publishes the same ticket number.
    publish_counter()
    now[0] = 3
    assert not queue.at_head(mine)
    assert ticket.is_dir(), "the new generation must not inherit the old stale timer"
    now[0] = 6
    queue.at_head(mine)
    assert not ticket.exists()
    assert queue.at_head(mine)


def test_listed_older_ticket_blocks_admission_during_a_lookup_miss(tmp_path: Path, monkeypatch) -> None:
    module = _helper()
    queue = module.Queue(str(tmp_path / "heavy.lock"), 3)
    ticket, fd = queue.enqueue()
    os.close(fd)
    mine = ticket.with_name("000000000002")
    real_open = os.open
    real_exists = Path.exists

    def stale_lookup(path, *args, **kwargs):
        if path == ticket:
            raise FileNotFoundError(path)
        return real_open(path, *args, **kwargs)

    def stale_exists(path, *args, **kwargs):
        return path != ticket and real_exists(path, *args, **kwargs)

    monkeypatch.setattr(module, "os", SimpleNamespace(**{**vars(os), "open": stale_lookup}))
    monkeypatch.setattr(Path, "exists", stale_exists)
    assert not queue.at_head(mine)
    ticket.rmdir()
    assert queue.at_head(mine)


def test_a_dead_waiters_ticket_goes_stale_and_does_not_block(tmp_path: Path, start) -> None:
    queue = _slot(tmp_path, "queue")
    queue.mkdir()
    ticket = queue / "000000000001"
    ticket.mkdir()
    (ticket / "owner").write_text(json.dumps({"tier": "large", "role": "ticket"}))
    (ticket / "heartbeat").write_text("3\n")  # Never advances: its helper is dead.
    done = tmp_path / "ran"
    child = start("touch", str(done), MIMIR_HEAVY_TIER="medium", MIMIR_HEAVY_STALE_SECONDS="1")
    assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0, child.stderr.read()
    assert done.exists() and not ticket.exists()


def _legacy_lease(path: Path, tier: str, role: str, **metadata: object) -> None:
    path.mkdir()
    (path / "owner").write_text(json.dumps({"tier": tier, "role": role, **metadata}))
    (path / "heartbeat").write_text("1\n")


@pytest.mark.parametrize("operation", ["acquire", "acquire_small", "drain_small"])
@pytest.mark.parametrize("interval", [1.0, 0.35])
@pytest.mark.parametrize("scan_cost", [0.0, 0.2])
def test_wait_polling_backs_off(
    tmp_path: Path, monkeypatch, operation: str, interval: float, scan_cost: float,
) -> None:
    module = _helper()
    base = str(tmp_path / "heavy.lock")
    main_wait = operation == "acquire"
    blocker = _slot(tmp_path, "lease" if main_wait else "small.lease")
    _legacy_lease(blocker, "medium" if main_wait else "small", "slot1")
    hb = module.Heartbeat()
    now = 0.0
    free_at = float("inf")
    rounds = []
    beats = [now]  # Publishing the ticket or main slots writes the initial heartbeat.
    probe_stale, beat = module.Lease.probe_stale, hb.beat

    def probe(lease):
        nonlocal free_at
        probe_stale(lease)
        if lease.path == blocker:
            rounds.append(now)
            if now >= 60 and free_at == float("inf"):
                free_at = now + 0.005  # Just missed by this poll, after a minute of waiting.
            advance(scan_cost)

    def record_beat():
        beat()
        beats.append(now)

    def advance(seconds):
        nonlocal now
        now += seconds
        if now >= free_at and blocker.exists():
            shutil.rmtree(blocker)
        assert now <= free_at + 2, "waiter did not proceed after the blocker left"

    _patch_lease_clock(module, monkeypatch, advance, monotonic=lambda: now)
    monkeypatch.setattr(module.Lease, "probe_stale", probe)
    monkeypatch.setattr(hb, "beat", record_beat)
    try:
        if operation == "acquire_small":
            assert module._acquire_small(base, 1, 600, interval, hb)
        else:
            module._acquire(base, "large", 600, interval, hb)
            if operation == "drain_small":
                module._drain_small(base, 600, interval, hb)

        if interval == 1:
            assert sum(t < 60 for t in rounds) <= 80
        for left, right in zip(rounds, rounds[1:]):
            if left < 2 - 1e-9:
                assert right - left == pytest.approx(scan_cost + 0.1)
        slow_delay = min(interval, 1)
        for left, right in zip(rounds, rounds[1:]):
            if left >= 2 - 1e-9:
                assert right - left == pytest.approx(slow_delay)
        assert free_at <= now <= free_at + slow_delay
        beats.append(now)
        longest = max(right - left for left, right in zip(beats, beats[1:]))
        assert longest <= interval + scan_cost + 1e-9
    finally:
        for path, fd in reversed(hb.held.items()):
            module._release(path, fd)
            os.close(fd)


def test_scan_longer_than_the_interval_keeps_pausing_and_beating(monkeypatch) -> None:
    module = _helper()
    now = 0.0
    polls, beats = [], []

    def sleep(seconds):
        nonlocal now
        assert seconds >= 0, "time.sleep() rejects a negative delay"
        now += seconds

    _patch_lease_clock(module, monkeypatch, sleep, monotonic=lambda: now)
    hb = module.Heartbeat()
    monkeypatch.setattr(hb, "beat", lambda: beats.append(now))
    for _ in module._waiting_rounds(1.0, hb):
        polls.append(now)
        if len(polls) == 6:
            break
        now += 1.25
    assert polls == pytest.approx([n * 1.35 for n in range(6)])
    assert beats == pytest.approx([n * 1.35 + 1.25 for n in range(5)])


def test_later_wait_of_the_same_run_stays_slow(monkeypatch) -> None:
    module = _helper()
    now = 0.0

    def sleep(seconds):
        nonlocal now
        now += seconds

    _patch_lease_clock(module, monkeypatch, sleep, monotonic=lambda: now)
    hb = module.Heartbeat()
    for _ in module._waiting_rounds(1.0, hb):
        if now >= 10:
            break
    started = now
    polls = []
    for _ in module._waiting_rounds(1.0, hb):
        polls.append(now - started)
        if len(polls) == 4:
            break
    assert polls == pytest.approx([0, 1, 2, 3])


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
def test_slow_wait_checks_signals_before_polling_again(monkeypatch, sig: int) -> None:
    module = _helper()
    now = 0.0
    signal_at = 2.125

    def sleep(seconds):
        nonlocal now
        now += seconds
        if now >= signal_at:
            module._interrupt(sig, None)

    _patch_lease_clock(module, monkeypatch, sleep, monotonic=lambda: now)
    with pytest.raises(module.Interrupted) as interrupted:
        for _ in module._waiting_rounds(5.0, module.Heartbeat()):
            assert now < signal_at, "polled again after receiving a signal"
    assert interrupted.value.signum == sig
    assert signal_at <= now <= signal_at + 1


def test_fifo_large_takes_no_slot_while_a_legacy_large_holds_the_intent(tmp_path: Path, monkeypatch) -> None:
    # A pre-queue large helper holds the intent and slot 1 and waits for slot 2.
    # Reserving the free slot 2 would form a cycle both sides keep alive.
    module = _helper()
    intent, slot1, slot2 = (_slot(tmp_path, name) for name in ("intent", "lease", "lease2"))
    _legacy_lease(intent, "large", "intent")
    _legacy_lease(slot1, "large", "slot1")
    rounds = []

    def fake_sleep(seconds):
        rounds.append(seconds)
        assert not slot2.exists(), "FIFO large reserved slot 2 beside a legacy large"
        if len(rounds) == 50:  # The legacy job ran and released everything.
            shutil.rmtree(intent)
            shutil.rmtree(slot1)

    _patch_lease_clock(module, monkeypatch, fake_sleep)
    held = module.Heartbeat()
    module._acquire(str(tmp_path / "heavy.lock"), "large", 600, 1, held)
    try:
        assert len(rounds) == 50
        assert set(held.held) == {slot1.absolute(), slot2.absolute()}
    finally:
        for path, fd in held.held.items():
            module._release(path, fd)
            os.close(fd)


def test_fifo_large_gives_back_a_reserved_slot_when_a_legacy_intent_appears(tmp_path: Path, monkeypatch) -> None:
    module = _helper()
    intent, slot1, slot2 = (_slot(tmp_path, name) for name in ("intent", "lease", "lease2"))
    _legacy_lease(slot1, "medium", "slot1")  # Slot 1 busy; the FIFO large reserves slot 2.
    rounds = []

    def fake_sleep(seconds):
        rounds.append(seconds)
        if len(rounds) == 5:
            assert slot2.is_dir()  # Reserved while waiting for slot 1.
            _legacy_lease(intent, "large", "intent")  # A pre-queue large starts waiting.
        if len(rounds) == 10:
            assert not slot2.exists(), "reserved slot was not given back"
        if len(rounds) == 20:  # The medium and the legacy large are done.
            shutil.rmtree(intent)
            shutil.rmtree(slot1)

    _patch_lease_clock(module, monkeypatch, fake_sleep)
    held = module.Heartbeat()
    module._acquire(str(tmp_path / "heavy.lock"), "large", 600, 1, held)
    try:
        assert len(rounds) == 20
        assert set(held.held) == {slot1.absolute(), slot2.absolute()}
    finally:
        for path, fd in held.held.items():
            module._release(path, fd)
            os.close(fd)


def test_a_large_waiter_gives_back_its_reservation_when_a_ticket_lands_ahead(tmp_path: Path, monkeypatch) -> None:
    # Ticket numbers come from a directory snapshot, so a delayed enqueuer can
    # publish a number below a waiting job. The waiter that loses the head must
    # not keep a reserved slot, or two large waiters could hold one slot each.
    module = _helper()
    slot1, slot2, queue = (_slot(tmp_path, name) for name in ("lease", "lease2", "queue"))
    _legacy_lease(slot1, "medium", "slot1")  # Busy, so the large job reserves slot 2.
    inserted = queue / "000000000000"
    rounds = []

    def fake_sleep(seconds):
        rounds.append(seconds)
        if len(rounds) == 5:
            assert slot2.is_dir()
            ticket, = _tickets(queue)
            assert (ticket / "wait_reason").read_text().strip() == "large_capturing:1/2"
            _legacy_lease(inserted, "large", "ticket")  # Published late, below ours.
        if len(rounds) == 10:
            assert not slot2.exists(), "a non-head waiter kept its reserved slot"
            assert not list(queue.glob("*/wait_reason"))
        if len(rounds) == 15:
            shutil.rmtree(inserted)
            shutil.rmtree(slot1)

    _patch_lease_clock(module, monkeypatch, fake_sleep)
    held = module.Heartbeat()
    module._acquire(str(tmp_path / "heavy.lock"), "large", 600, 1, held)
    try:
        assert len(rounds) == 15
        assert set(held.held) == {slot1.absolute(), slot2.absolute()}
    finally:
        for path, fd in held.held.items():
            module._release(path, fd)
            os.close(fd)


def _python39() -> str | None:
    """A Python 3.9 interpreter, the helper's floor, when the host has one.

    heavy_run.sh runs the helper with whatever ``python3`` is on PATH; over ssh
    on macOS that is the system 3.9, whatever the project's own interpreter is.
    """
    for candidate in ("/usr/bin/python3", "/usr/bin/python3.9", "/usr/local/bin/python3.9"):
        if not os.access(candidate, os.X_OK):
            continue
        try:
            probe = subprocess.run([candidate, "-I", "-c", "import sys; print(sys.version_info[:2])"],
                                   capture_output=True, text=True, timeout=30)
        except (OSError, subprocess.TimeoutExpired):
            continue
        if probe.returncode == 0 and probe.stdout.strip() == "(3, 9)":
            return candidate
    return None


def test_helper_source_parses_at_the_python39_floor() -> None:
    import ast
    ast.parse(SCRIPT.with_suffix(".py").read_text(), feature_version=(3, 9))


@pytest.mark.parametrize("tier", ["medium", "large", "small"])
def test_acquire_run_release_under_python39(tmp_path: Path, tier: str) -> None:
    # Regression: Path.stat(follow_symlinks=...) is 3.10+. Under the system 3.9 the
    # helper ran its command, then raised in _release and left the lease held.
    python = _python39()
    if python is None:
        pytest.skip("no Python 3.9 interpreter on this host")
    done = tmp_path / "ran"
    result = _run(tmp_path, "touch", str(done), MIMIR_HEAVY_PYTHON=python, MIMIR_HEAVY_TIER=tier)
    assert result.returncode == 0, result.stderr
    assert "Traceback" not in result.stderr, result.stderr
    assert done.exists()
    assert not _slot(tmp_path, "lease").exists() and not _slot(tmp_path, "lease2").exists()
    queue = _slot(tmp_path, "queue")
    assert not queue.exists() or not any(queue.iterdir())
    small_queue = _slot(tmp_path, "small.queue")
    assert not small_queue.exists() or not any(small_queue.iterdir())
    assert not _slot(tmp_path, "small.lease").exists()
    assert not list(tmp_path.glob("*.retired-*"))


def _tickets(queue: Path) -> list[Path]:
    return sorted(path for path in queue.glob("*") if path.name.isdigit())


def test_focused_step_passes_an_inactive_large_with_both_main_slots_busy(tmp_path: Path, start) -> None:
    mediums = [_hold_job(start, tmp_path, f"medium-{n}", MIMIR_HEAVY_TIER="medium") for n in range(2)]
    _wait(lambda: all(entered.exists() for _, entered, _ in mediums))
    large, large_in, large_go = _hold_job(start, tmp_path, "large", MIMIR_HEAVY_TIER="large")
    queue = _slot(tmp_path, "queue")
    _wait(lambda: any(queue.glob("*/owner")))

    focused = start(hold_small_lease=True)
    _wait(lambda: _published_tier(_slot(tmp_path, "small.lease")) == "small")
    assert not large_in.exists()
    assert all(_published_tier(_slot(tmp_path, name)) == "medium" for name in ("lease", "lease2"))
    _, stderr = focused.communicate(timeout=SUBPROCESS_HANG_GUARD_SECONDS)
    assert focused.returncode == 0, stderr
    for medium, _, release in mediums:
        release.touch()
        assert medium.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    _wait(large_in.exists)
    large_go.touch()
    assert large.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0


def test_all_focused_waiters_keep_priority_over_later_large_arrivals(tmp_path: Path, start) -> None:
    active, active_in, active_go = _hold_job(start, tmp_path, "active", MIMIR_HEAVY_TIER="large")
    _wait(active_in.exists)
    main_queue, small_queue = (_slot(tmp_path, name) for name in ("queue", "small.queue"))
    focused = []
    for count in range(1, 4):
        focused.append(start(hold_small_lease=True, MIMIR_HEAVY_SMALL_SLOTS="1"))
        _wait(lambda: len(list(main_queue.glob("*/owner"))) == count)
        assert len(_tickets(small_queue)) == count
    priority_tickets = _tickets(main_queue)
    later = []
    for count in range(1, 3):
        later.append(_hold_job(start, tmp_path, f"later-{count}", MIMIR_HEAVY_TIER="large"))
        _wait(lambda: len(list(main_queue.glob("*/owner"))) == len(focused) + count)
    active_go.touch()
    assert active.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0

    for child, priority_ticket in zip(focused, priority_tickets, strict=True):
        _wait(lambda: _published_tier(_slot(tmp_path, "small.lease")) == "small")
        assert _slot_owner_pid(tmp_path, "small.lease") == child.pid
        _wait(lambda: not priority_ticket.exists())  # Retired at admission, before this step exits.
        assert child.poll() is None and not any(entered.exists() for _, entered, _ in later)
        _, stderr = child.communicate(timeout=SUBPROCESS_HANG_GUARD_SECONDS)
        assert child.returncode == 0, stderr
    for child, entered, release in later:
        _wait(entered.exists)
        release.touch()
        assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0


@pytest.mark.parametrize("follower_floor", ["25", "0"])
def test_focused_waiters_give_up_main_priority_until_memory_recovers(
        tmp_path: Path, start, follower_floor: str) -> None:
    module = _helper()
    snapshot = _slot(tmp_path, "hostmem")
    module._write_host_memory(snapshot, 25)
    active, active_in, active_go = _hold_job(start, tmp_path, "active", MIMIR_HEAVY_TIER="large")
    _wait(active_in.exists)
    main_queue, small_queue = (_slot(tmp_path, name) for name in ("queue", "small.queue"))
    focused = []
    for count, floor in enumerate(["25", follower_floor], 1):
        focused.append(start(hold_small_lease=True, MIMIR_HEAVY_SMALL_MIN_FREE_GIB=floor))
        _wait(lambda: len(list(main_queue.glob("*/owner"))) == count)
    small_tickets = _tickets(small_queue)
    assert len(small_tickets) == 2

    module._write_host_memory(snapshot, 24)
    _wait(lambda: not _tickets(main_queue))
    assert (small_tickets[0] / "wait_reason").read_text().strip() == "host_memory"
    if follower_floor == "25":
        assert (small_tickets[1] / "wait_reason").read_text().strip() == "host_memory"
    large, large_in, large_go = _hold_job(start, tmp_path, "large", MIMIR_HEAVY_TIER="large")
    active_go.touch()
    assert active.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    _wait(large_in.exists)
    large_go.touch()
    assert large.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    assert _tickets(small_queue) == small_tickets
    heartbeat = small_tickets[0] / "heartbeat"
    seen = int(heartbeat.read_text())
    _wait(lambda: int(heartbeat.read_text()) >= seen + 2)
    assert not list(tmp_path.glob("heavy.lock.small.lease*"))

    module._write_host_memory(snapshot, 25)
    for child, ticket in zip(focused, small_tickets, strict=True):
        _wait(lambda: not ticket.exists())
        assert child.poll() is None
        _, stderr = child.communicate(timeout=SUBPROCESS_HANG_GUARD_SECONDS)
        assert child.returncode == 0, stderr
    assert not _tickets(main_queue)


def test_focused_waiter_yields_main_priority_to_an_earlier_small_memory_gate(tmp_path: Path, start) -> None:
    module = _helper()
    snapshot = _slot(tmp_path, "hostmem")
    module._write_host_memory(snapshot, 20)
    main_queue, small_queue = (_slot(tmp_path, name) for name in ("queue", "small.queue"))
    small_in = tmp_path / "small-in"
    small = start("touch", str(small_in), script=SMALL_SCRIPT, MIMIR_HEAVY_SMALL_MIN_FREE_GIB="30")
    _wait(lambda: any(small_queue.glob("*/wait_reason")))
    small_ticket, = _tickets(small_queue)
    small_pid = json.loads((small_ticket / "owner").read_text())["pid"]

    # Keep the real standalone ticket in place until recovery. Otherwise the
    # standalone helper promotes to medium as soon as the first large takes a slot.
    os.kill(small_pid, signal.SIGSTOP)
    try:
        focused = start(hold_small_lease=True, MIMIR_HEAVY_SMALL_MIN_FREE_GIB="0")
        _wait(lambda: len(list(small_queue.glob("*/owner"))) == 2)
        focused_ticket = _tickets(small_queue)[1]
        heartbeat = focused_ticket / "heartbeat"
        _wait(lambda: heartbeat.exists() and int(heartbeat.read_text()) >= 2)
        assert not _tickets(main_queue)

        large, large_in, large_go = _hold_job(start, tmp_path, "large", MIMIR_HEAVY_TIER="large")
        _wait(lambda: large_in.exists() or any(main_queue.glob("*/owner")))
        medium, medium_in, medium_go = _hold_job(start, tmp_path, "medium", MIMIR_HEAVY_TIER="medium")
        _wait(large_in.exists)
        _wait(lambda: any(_published_tier(ticket) == "medium" for ticket in _tickets(main_queue)))
        assert not medium_in.exists() and not small_in.exists()
        assert _tickets(small_queue) == [small_ticket, focused_ticket]

        module._write_host_memory(snapshot, 30)
        # Publish recovery on behalf of the paused standalone helper.
        (small_ticket / "wait_reason").unlink()
        _wait(lambda: any(_published_tier(ticket) == "small" for ticket in _tickets(main_queue)))
        later, later_in, later_go = _hold_job(start, tmp_path, "later-large", MIMIR_HEAVY_TIER="large")
        _wait(lambda: any(_published_tier(ticket) == "large" for ticket in _tickets(main_queue)))
    finally:
        os.kill(small_pid, signal.SIGCONT)

    _wait(lambda: not small_ticket.exists())
    large_go.touch()
    assert large.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    _wait(lambda: _published_tier(_slot(tmp_path, "small.lease")) == "small")
    assert _slot_owner_pid(tmp_path, "small.lease") == focused.pid and not later_in.exists()
    _wait(medium_in.exists)
    medium_go.touch()
    assert medium.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    assert not later_in.exists()
    _, stderr = focused.communicate(timeout=SUBPROCESS_HANG_GUARD_SECONDS)
    assert focused.returncode == 0, stderr
    _wait(later_in.exists)
    later_go.touch()
    assert later.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    assert small.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0 and small_in.exists()


@pytest.mark.parametrize("snapshot_state", ["legacy", "missing", "clock-skewed"])
def test_first_small_memory_marker_releases_and_restores_focused_priority(
        tmp_path: Path, start, snapshot_state: str) -> None:
    module = _helper()
    snapshot = _slot(tmp_path, "hostmem")
    main_queue, small_queue = (_slot(tmp_path, name) for name in ("queue", "small.queue"))
    small_queue.mkdir()
    first, second = (small_queue / f"{number:012d}" for number in (1, 2))
    if snapshot_state == "legacy":
        _legacy_lease(first, "small", "ticket")  # Older helpers publish no floor.
    else:
        _legacy_lease(first, "small", "ticket", small_memory_min_gib=30)
    _legacy_lease(second, "small", "ticket", small_memory_min_gib=10)
    module._write_host_memory(snapshot, 30)

    focused = start(hold_small_lease=True, MIMIR_HEAVY_SMALL_MIN_FREE_GIB="0")
    _wait(lambda: [_published_tier(ticket) for ticket in _tickets(main_queue)] == ["small"])
    focused_priority, = _tickets(main_queue)
    first_ticket, second_ticket, focused_ticket = _tickets(small_queue)
    assert (first_ticket, second_ticket) == (first, second)
    large, large_in, large_go = _hold_job(start, tmp_path, "large", MIMIR_HEAVY_TIER="large")
    _wait(lambda: [_published_tier(ticket) for ticket in _tickets(main_queue)] == ["small", "large"])
    medium, medium_in, medium_go = _hold_job(start, tmp_path, "medium", MIMIR_HEAVY_TIER="medium")
    _wait(lambda: [_published_tier(ticket) for ticket in _tickets(main_queue)] == ["small", "large", "medium"])
    assert not large_in.exists() and not medium_in.exists()

    if snapshot_state == "missing":
        snapshot.unlink()
    elif snapshot_state == "clock-skewed":
        record = json.loads(snapshot.read_text())
        record.update(time=time.time() + 3600, free_gib=20)
        snapshot.write_text(json.dumps(record))
        assert module._read_host_memory(snapshot) == (None, "stale or clock-skewed")
    else:
        module._write_host_memory(snapshot, 20)
    marker = first / "wait_reason"
    marker.write_text("host_memory\n")
    _wait(large_in.exists)
    assert not focused_priority.exists()
    assert [_published_tier(ticket) for ticket in _tickets(main_queue)] == ["medium"]
    assert _tickets(small_queue) == [first, second, focused_ticket]
    assert not medium_in.exists() and not _slot(tmp_path, "small.lease").exists()
    large_go.touch()
    assert large.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    _wait(medium_in.exists)
    medium_go.touch()
    assert medium.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    assert _tickets(small_queue) == [first, second, focused_ticket]
    assert not _tickets(main_queue)

    module._write_host_memory(snapshot, 30)
    marker.unlink()
    _wait(lambda: [_published_tier(ticket) for ticket in _tickets(main_queue)] == ["small"])
    assert _tickets(small_queue) == [first, second, focused_ticket]
    module._retire(first)
    module._retire(second)
    _wait(lambda: _published_tier(_slot(tmp_path, "small.lease")) == "small")
    assert _slot_owner_pid(tmp_path, "small.lease") == focused.pid
    _, stderr = focused.communicate(timeout=SUBPROCESS_HANG_GUARD_SECONDS)
    assert focused.returncode == 0, stderr


@pytest.mark.parametrize("floors", [(10, 30), (30, 10)])
def test_focused_waiter_uses_highest_predecessor_memory_floor(tmp_path: Path, floors) -> None:
    module = _helper()
    queue = module.Queue(str(_slot(tmp_path, "small")), 600)
    queue.dir.mkdir()
    for number, floor in enumerate(floors, 1):
        _legacy_lease(queue.dir / f"{number:012d}", "small", "ticket", small_memory_min_gib=floor)
    mine = queue.dir / "000000000003"
    snapshot = _slot(tmp_path, "hostmem")

    module._write_host_memory(snapshot, 20)
    assert queue.focused_small_turn(mine, snapshot) == (False, True)
    module._write_host_memory(snapshot, 30)
    assert queue.focused_small_turn(mine, snapshot) == (False, False)


@pytest.mark.parametrize("fault", ["missing", "stale"])
def test_predecessor_memory_floor_needs_a_current_snapshot(tmp_path: Path, fault) -> None:
    module = _helper()
    queue = module.Queue(str(_slot(tmp_path, "small")), 600)
    queue.dir.mkdir()
    _legacy_lease(queue.dir / "000000000001", "small", "ticket", small_memory_min_gib=30)
    mine = queue.dir / "000000000002"
    snapshot = _slot(tmp_path, "hostmem")
    module._write_host_memory(snapshot, 20)
    assert queue.focused_small_turn(mine, snapshot) == (False, True)

    if fault == "missing":
        snapshot.unlink()
    else:
        record = json.loads(snapshot.read_text())
        record["time"] -= module._HOST_MEMORY_MAX_AGE + 1
        snapshot.write_text(json.dumps(record))
    assert queue.focused_small_turn(mine, snapshot) == (False, False)


@pytest.mark.parametrize("floor", ["30", True, 30.5, -30, None, {"gib": 30}])
def test_malformed_predecessor_memory_floor_does_not_block(tmp_path: Path, floor) -> None:
    module = _helper()
    queue = module.Queue(str(_slot(tmp_path, "small")), 600)
    queue.dir.mkdir()
    ticket = queue.dir / "000000000001"
    _legacy_lease(ticket, "small", "ticket", small_memory_min_gib=floor)
    mine = queue.dir / "000000000002"
    snapshot = _slot(tmp_path, "hostmem")
    module._write_host_memory(snapshot, 0)
    assert queue.focused_small_turn(mine, snapshot) == (False, False)
    (ticket / "wait_reason").write_text("host_memory\n")
    assert queue.focused_small_turn(mine, snapshot) == (False, True)


def test_focused_step_recovers_a_stale_large_holder(tmp_path: Path, start) -> None:
    slot = _slot(tmp_path, "lease3")
    _legacy_lease(slot, "large", "slot3")  # Its former owner no longer heartbeats.
    focused = start(hold_small_lease=True, MIMIR_HEAVY_STALE_SECONDS="0.3")
    _wait(lambda: _published_tier(_slot(tmp_path, "small.lease")) == "small")
    assert not slot.exists()
    _, stderr = focused.communicate(timeout=SUBPROCESS_HANG_GUARD_SECONDS)
    assert focused.returncode == 0, stderr


def test_host_memory_wait_keeps_small_fifo_position_and_heartbeat(tmp_path: Path, start) -> None:
    module = _helper()
    snapshot = _slot(tmp_path, "hostmem")
    module._write_host_memory(snapshot, 24.9)
    queue = _slot(tmp_path, "small.queue")
    first_in, first_go = tmp_path / "first-in", tmp_path / "first-go"
    second_in = tmp_path / "second-in"
    options = dict(MIMIR_HEAVY_SMALL_MIN_FREE_GIB="25", MIMIR_HEAVY_SMALL_SLOTS="1")
    first = start(sys.executable, "-c", _marking_payload(first_in, first_go),
                  script=SMALL_SCRIPT, **options)
    head = queue / "000000000001"
    reason = head / "wait_reason"
    _wait(lambda: reason.exists() or first_in.exists())
    assert not first_in.exists() and reason.read_text().strip() == "host_memory"
    assert not _slot(tmp_path, "small.lease").exists()

    second = start("touch", str(second_in), script=SMALL_SCRIPT, **options)
    _wait(lambda: len(_tickets(queue)) == 2 or second_in.exists())
    assert _tickets(queue)[0] == head and len(_tickets(queue)) == 2
    follower = _tickets(queue)[1]
    follower_beat = follower / "heartbeat"
    head_beat = head / "heartbeat"
    beat = int(head_beat.read_text())
    _wait(lambda: follower_beat.exists() and int(follower_beat.read_text()) > 0
          and int(head_beat.read_text()) > beat)
    assert not (follower / "wait_reason").exists()
    assert not first_in.exists() and not second_in.exists()

    module._write_host_memory(snapshot, 25)  # Exactly at the floor admits.
    _wait(lambda: first_in.exists() or second_in.exists())
    assert first_in.exists() and not second_in.exists()
    assert not head.exists()
    first_go.touch()
    assert first.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    assert second.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    assert second_in.exists() and not _tickets(queue)
    records = [json.loads(line) for line in _slot(tmp_path, "metrics").read_text().splitlines()]
    by_cmd = {record["cmd"]: record for record in records}
    memory_waiter = by_cmd[Path(sys.executable).name]
    assert memory_waiter["wait_reason"] == "host_memory" and memory_waiter["wait_s"] > 0
    assert memory_waiter["cap_killed"] is False
    assert "wait_reason" not in by_cmd["touch"]


def test_host_memory_reason_clears_when_only_the_slot_is_blocking(tmp_path: Path, start) -> None:
    module = _helper()
    snapshot = _slot(tmp_path, "hostmem")
    module._write_host_memory(snapshot, 25)
    options = dict(MIMIR_HEAVY_SMALL_MIN_FREE_GIB="25", MIMIR_HEAVY_SMALL_SLOTS="1")
    held_in, held_go = tmp_path / "held-in", tmp_path / "held-go"
    holder = start(sys.executable, "-c", _marking_payload(held_in, held_go),
                   script=SMALL_SCRIPT, **options)
    _wait(held_in.exists)
    module._write_host_memory(snapshot, 20)
    waited_in = tmp_path / "waited-in"
    waiter = start("touch", str(waited_in), script=SMALL_SCRIPT, **options)
    reason = _slot(tmp_path, "small.queue") / "000000000001" / "wait_reason"
    _wait(reason.exists)

    module._write_host_memory(snapshot, 26)
    _wait(lambda: not reason.exists())
    assert reason.parent.is_dir() and not waited_in.exists()
    held_go.touch()
    assert holder.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    assert waiter.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    assert waited_in.exists()


@pytest.mark.parametrize("fault", ["missing", "stale", "unreadable"])
def test_host_memory_snapshot_failure_admits_a_small_job(tmp_path: Path, fault: str) -> None:
    snapshot = _slot(tmp_path, "hostmem")
    if fault == "stale":
        snapshot.write_text(json.dumps({"time": time.time() - 61, "free_gib": 1,
                                        "source": "macos-memory-pressure"}))
    elif fault == "unreadable":
        snapshot.write_text("{")
    result = _run(tmp_path, "true", script=SMALL_SCRIPT, MIMIR_HEAVY_SMALL_MIN_FREE_GIB="25",
                  MIMIR_HEAVY_LOCK_TIMEOUT="3")
    assert result.returncode == 0, result.stderr
    assert f"host memory snapshot {fault}" in result.stderr
    assert "wait_reason" not in json.loads(_slot(tmp_path, "metrics").read_text())


def test_host_memory_snapshot_failure_is_logged_once_per_job(tmp_path: Path, capsys) -> None:
    gate = _helper().SmallMemoryGate(str(tmp_path / "heavy.lock"), 25)
    assert not gate.blocked()
    assert not gate.blocked()
    assert capsys.readouterr().err.count("host memory snapshot missing") == 1
    assert not gate.waited


@pytest.mark.parametrize("free_gib, blocked", [(24.9, True), (25, False)])
def test_host_memory_gate_blocks_strictly_below_the_floor(tmp_path: Path, free_gib, blocked) -> None:
    module = _helper()
    gate = module.SmallMemoryGate(str(tmp_path / "heavy.lock"), 25)
    module._write_host_memory(gate.path, free_gib)
    assert gate.blocked() is blocked
    assert gate.waited is blocked


def test_host_memory_wait_reason_write_failure_does_not_abort_acquisition(
    tmp_path: Path, monkeypatch,
) -> None:
    module = _helper()
    base = str(tmp_path / "heavy.lock")
    gate = module.SmallMemoryGate(base, 25)
    module._write_host_memory(gate.path, 1)
    real_write = module._write

    def write(fd, name, value):
        if name == "wait_reason":
            raise PermissionError("cannot publish reason")
        real_write(fd, name, value)

    def recover(_seconds):
        module._write_host_memory(gate.path, 25)

    monkeypatch.setattr(module, "_write", write)
    _patch_lease_clock(module, monkeypatch, recover)
    hb = module.Heartbeat()
    try:
        assert module._acquire_small(base, 1, 600, 0.03, hb, gate)
        assert gate.waited and list(hb.held) == [_slot(tmp_path, "small.lease")]
    finally:
        for path, fd in hb.held.items():
            module._release(path, fd)
            os.close(fd)


def test_small_wait_retries_failed_memory_marker_removal_on_next_poll(tmp_path: Path, monkeypatch) -> None:
    module = _helper()
    base = str(tmp_path / "heavy.lock")
    gate = module.SmallMemoryGate(base, 25)
    module._write_host_memory(gate.path, 1)
    # Keep the slot busy after memory recovers so we can observe the same ticket.
    slot = _slot(tmp_path, "small.lease")
    _legacy_lease(slot, "small", "slot1")
    queue = _slot(tmp_path, "small.queue")
    polls = 0
    removals = 0

    def unlink(name, *args, **kwargs):
        nonlocal removals
        if name == "wait_reason":
            removals += 1
            if removals == 1:
                raise PermissionError("transient marker removal failure")
        return os.unlink(name, *args, **kwargs)

    def advance(_):
        nonlocal polls
        polls += 1
        ticket, = _tickets(queue)
        marker = ticket / "wait_reason"
        if polls == 1:
            assert marker.read_text().strip() == "host_memory"
            module._write_host_memory(gate.path, 25)
        elif polls == 2:
            assert removals == 1 and marker.exists()
        else:
            assert polls == 3
            assert removals == 2 and not marker.exists()
            shutil.rmtree(slot)

    monkeypatch.setattr(module, "os", SimpleNamespace(**{**vars(os), "unlink": unlink}))
    _patch_lease_clock(module, monkeypatch, advance)
    hb = module.Heartbeat()
    try:
        assert module._acquire_small(base, 1, 600, 1, hb, gate)
        assert polls == 3
    finally:
        for path, fd in hb.held.items():
            module._release(path, fd)
            os.close(fd)


@pytest.mark.parametrize("threshold", [None, "0"])
@pytest.mark.parametrize("has_snapshot", [False, True])
def test_host_memory_gate_is_off_at_zero_or_unset(tmp_path: Path, threshold, has_snapshot) -> None:
    if has_snapshot:
        _helper()._write_host_memory(_slot(tmp_path, "hostmem"), 0)
    options = {} if threshold is None else {"MIMIR_HEAVY_SMALL_MIN_FREE_GIB": threshold}
    result = _run(tmp_path, "true", script=SMALL_SCRIPT, MIMIR_HEAVY_LOCK_TIMEOUT="3", **options)
    assert result.returncode == 0 and "host memory" not in result.stderr, result
    assert "wait_reason" not in json.loads(_slot(tmp_path, "metrics").read_text())


def test_host_memory_gate_is_ignored_without_a_lease(tmp_path: Path) -> None:
    result = _run(tmp_path, "true", script=SMALL_SCRIPT, MIMIR_HEAVY_LOCK_FILE="",
                  MIMIR_HEAVY_SMALL_MIN_FREE_GIB="not-used")
    assert result.returncode == 0 and "host memory" not in result.stderr, result
    assert not _slot(tmp_path, "small.queue").exists()


@pytest.mark.parametrize("tier", ["medium", "large"])
def test_host_memory_gate_does_not_apply_to_main_lanes(tmp_path: Path, tier: str) -> None:
    _helper()._write_host_memory(_slot(tmp_path, "hostmem"), 1)
    result = _run(tmp_path, "true", MIMIR_HEAVY_TIER=tier, MIMIR_HEAVY_SMALL_MIN_FREE_GIB="25",
                  MIMIR_HEAVY_LOCK_TIMEOUT="3")
    assert result.returncode == 0 and "host memory" not in result.stderr, result
    record = json.loads(_slot(tmp_path, "metrics").read_text())
    assert record["tier"] == tier and "wait_reason" not in record
    assert not _slot(tmp_path, "small.queue").exists()


@pytest.mark.parametrize("changes, expected", [
    ({}, (1, "")),
    ({"time": 940}, (1, "")),  # Exactly 60 seconds old.
    ({"time": 939.9}, (None, "stale or clock-skewed")),
    ({"time": 1005}, (1, "")),
    ({"time": 1005.1}, (None, "stale or clock-skewed")),
    ({"time": True}, (None, "invalid")),
    ({"time": float("nan")}, (None, "stale or clock-skewed")),
    ({"time": 10 ** 310}, (None, "unreadable")),
    ({"free_gib": True}, (None, "invalid")),
    ({"free_gib": "1"}, (None, "invalid")),
    ({"free_gib": -0.1}, (None, "invalid")),
    ({"free_gib": float("inf")}, (None, "invalid")),
    ({"source": "vm"}, (None, "invalid")),
])
def test_host_memory_snapshot_requires_a_valid_fresh_reading(
    tmp_path: Path, monkeypatch, changes: dict, expected: tuple,
) -> None:
    module = _helper()
    monkeypatch.setattr(module, "time", SimpleNamespace(time=lambda: 1000.0))
    snapshot = _slot(tmp_path, "hostmem")
    snapshot.write_text(json.dumps({"time": 1000, "free_gib": 1,
                                    "source": "macos-memory-pressure", **changes}))
    assert module._read_host_memory(snapshot) == expected


@pytest.mark.parametrize("size, expected", [(1024, (1, "")), (1025, (None, "unreadable"))])
def test_host_memory_snapshot_caps_even_valid_json(tmp_path: Path, size: int, expected: tuple) -> None:
    module = _helper()
    snapshot = _slot(tmp_path, "hostmem")
    module._write_host_memory(snapshot, 1)
    snapshot.write_bytes(snapshot.read_bytes().ljust(size))
    assert module._read_host_memory(snapshot) == expected


@pytest.mark.parametrize("content, expected", [
    (b"host_memory", True),
    (b"host_memory\n", True),
    (b"host_memory\n\n", False),
    (b"host_memory\nextra", False),
    (b"host_memory_later", False),
    (b" host_memory", False),
    (b"host_memory ", False),
    (b"host_memory\r\n", False),
])
def test_waiting_for_memory_requires_an_exact_marker(tmp_path: Path, content: bytes, expected: bool) -> None:
    (tmp_path / "wait_reason").write_bytes(content)
    assert _helper().Lease(tmp_path, 600).waiting_for_memory() is expected


@pytest.fixture(params=["marker", "snapshot"])
def memory_input(tmp_path: Path, request):
    module = _helper()
    if request.param == "marker":
        lease = module.Lease(tmp_path, 600)
        return module, tmp_path / "wait_reason", b"host_memory\n", lease.waiting_for_memory, False
    snapshot = _slot(tmp_path, "hostmem")
    record = tmp_path / "record"
    module._write_host_memory(record, 1)
    return module, snapshot, record.read_bytes(), lambda: module._read_host_memory(snapshot), (None, "unreadable")


def test_memory_input_does_not_follow_a_symlink(tmp_path: Path, memory_input) -> None:
    _, path, content, read, rejected = memory_input
    target = tmp_path / "other"
    target.write_bytes(content)
    path.symlink_to(target)
    assert read() == rejected


def test_memory_input_never_waits_on_or_reads_a_fifo(memory_input, monkeypatch) -> None:
    module, path, content, read, rejected = memory_input
    os.mkfifo(path)
    # Buffer an otherwise valid input so accepting a nonregular file is visible.
    reader = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
    try:
        path.write_bytes(content)
        real_open = os.open

        def nonblocking_open(name, flags, *, dir_fd=None):
            if name in (path, path.name):
                assert flags & os.O_NONBLOCK
            return real_open(name, flags, dir_fd=dir_fd)

        with monkeypatch.context() as patch:
            patch.setattr(module, "os", SimpleNamespace(**{**vars(os), "open": nonblocking_open}))
            assert read() == rejected
    finally:
        os.close(reader)


@pytest.mark.parametrize("failure", ["directory", "fdopen"])
def test_rejected_memory_input_closes_all_descriptors(memory_input, monkeypatch, failure: str) -> None:
    module, path, content, read, rejected = memory_input
    if failure == "directory":
        path.mkdir()
    else:
        path.write_bytes(content)
    real_open = os.open
    opened = []

    def track_open(*args, **kwargs):
        fd = real_open(*args, **kwargs)
        opened.append(fd)
        return fd

    def fail_fdopen(*args, **kwargs):
        raise OSError(errno.EIO, "fdopen failed")

    with monkeypatch.context() as patch:
        helper_os = SimpleNamespace(**{**vars(os), "open": track_open})
        if failure == "fdopen":
            helper_os.fdopen = fail_fdopen
        patch.setattr(module, "os", helper_os)
        result = read()

    leaked = []
    for fd in opened:
        try:
            os.close(fd)
        except OSError as exc:
            assert exc.errno == errno.EBADF
        else:
            leaked.append(fd)
    assert opened and not leaked, f"leaked descriptors: {leaked}"
    assert result == rejected


@pytest.mark.parametrize("replace_fails", [False, True])
def test_host_memory_snapshot_is_atomically_replaced(tmp_path: Path, monkeypatch, replace_fails) -> None:
    module = _helper()
    snapshot = _slot(tmp_path, "hostmem")
    module._write_host_memory(snapshot, 26)
    old = snapshot.read_bytes()
    real_replace = os.replace
    staged_paths = []

    def inspect_staging(source, target):
        staged = Path(source)
        staged_paths.append(staged)
        assert staged != snapshot and staged.parent == snapshot.parent
        assert target == snapshot and snapshot.read_bytes() == old
        assert json.loads(staged.read_text())["free_gib"] == 9.5
        assert stat.S_IMODE(staged.stat().st_mode) == 0o644
        if replace_fails:
            raise PermissionError("replacement denied")
        real_replace(source, target)

    monkeypatch.setattr(module.os, "replace", inspect_staging)
    previous = os.umask(0o077)
    try:
        if replace_fails:
            with pytest.raises(PermissionError):
                module._write_host_memory(snapshot, 9.5)
            assert snapshot.read_bytes() == old
        else:
            module._write_host_memory(snapshot, 9.5)
            assert module._read_host_memory(snapshot) == (9.5, "")
    finally:
        os.umask(previous)
    assert len(staged_paths) == 1 and not staged_paths[0].exists()


@pytest.mark.parametrize("total, pressure, expected", [
    (b"68719476736\n", b"System-wide memory free percentage: 50%\n", 32),
    (b"68719476736\n", b"System-wide memory free percentage: 100%\n", 64),
    (b"68719476736\n", b"System-wide memory free percentage: 101%\n", None),
    (b"68719476736\n", b"unexpected output", None),
    (b"0\n", b"System-wide memory free percentage: 50%\n", None),
])
def test_host_memory_publisher_measures_macos_free_gib(monkeypatch, total, pressure, expected) -> None:
    module = _helper()
    commands = {("/usr/sbin/sysctl", "-n", "hw.memsize"): total,
                ("/usr/bin/memory_pressure",): pressure}

    def output(command, *, stderr, timeout):
        assert timeout == 2
        return commands.pop(tuple(command))

    monkeypatch.setattr(module.subprocess, "check_output", output)
    if expected is None:
        with pytest.raises(ValueError, match="invalid macOS memory reading"):
            module._macos_free_gib()
    else:
        assert module._macos_free_gib() == expected
    assert not commands


def test_host_memory_publisher_retries_without_overwriting_last_sample(
    tmp_path: Path, monkeypatch, capsys,
) -> None:
    module = _helper()
    monkeypatch.setattr(module, "sys", SimpleNamespace(platform="darwin", stderr=sys.stderr))
    monkeypatch.setenv("MIMIR_HEAVY_LOCK_FILE", str(tmp_path / "heavy.lock"))
    snapshot = _slot(tmp_path, "hostmem")
    readings = iter([10, None, None, 30, None])
    observed = []

    def sample():
        reading = next(readings)
        if reading is None:
            raise subprocess.TimeoutExpired("memory_pressure", 2)
        return reading

    def sleep(seconds):
        assert seconds == 5
        observed.append(json.loads(snapshot.read_text())["free_gib"])

    monkeypatch.setattr(module, "_macos_free_gib", sample)
    monkeypatch.setattr(module, "time", SimpleNamespace(time=time.time, sleep=sleep))
    with pytest.raises(StopIteration):
        module._publish_host_memory()
    assert observed == [10, 10, 10, 30, 30]
    assert capsys.readouterr().err.count("cannot refresh host memory snapshot") == 2


@pytest.mark.parametrize("platform, base, error", [
    ("linux", "/would-be-a-lock", "requires the macOS host"),
    ("darwin", "", "requires MIMIR_HEAVY_LOCK_FILE"),
])
def test_host_memory_publisher_requires_macos_and_a_shared_base(
    monkeypatch, platform, base, error,
) -> None:
    module = _helper()
    monkeypatch.setattr(module, "sys", SimpleNamespace(platform=platform))
    monkeypatch.setenv("MIMIR_HEAVY_LOCK_FILE", base)
    monkeypatch.setattr(module, "_macos_free_gib", lambda: pytest.fail("tried to sample memory"))
    with pytest.raises(ValueError, match=error):
        module._publish_host_memory()


def test_host_memory_publisher_entry_point_needs_no_lease(tmp_path: Path) -> None:
    result = _run(tmp_path, "--publish-host-memory", script=SMALL_SCRIPT,
                  MIMIR_HEAVY_LOCK_FILE="", MIMIR_HEAVY_TIMEOUT_TOOL="/absent")
    assert result.returncode == 1, result
    assert "host memory publisher requires" in result.stderr
    assert not _slot(tmp_path, "small.queue").exists()


def test_host_memory_publisher_does_not_run_under_the_lease_timeout(tmp_path: Path) -> None:
    python = tmp_path / "python"
    python.write_text('#!/bin/sh\n[ "$2" = --publish-host-memory ]\n')
    python.chmod(0o755)
    result = _run(tmp_path, "--publish-host-memory", script=SMALL_SCRIPT,
                  MIMIR_HEAVY_PYTHON=str(python), MIMIR_HEAVY_TIMEOUT_TOOL="/absent")
    assert result.returncode == 0, result
    assert not _slot(tmp_path, "small.queue").exists()


def test_small_and_main_pools_are_independent(tmp_path: Path, start) -> None:
    # One small slot, so the second small job must queue in the small FIFO.
    first_in, first_go = tmp_path / "first-in", tmp_path / "first-go"
    small = start(sys.executable, "-c", _marking_payload(first_in, first_go), script=SMALL_SCRIPT,
                  MIMIR_HEAVY_SMALL_SLOTS="1")
    _wait(first_in.exists)
    assert _slot(tmp_path, "small.lease").is_dir()
    assert not _slot(tmp_path, "queue").exists()
    assert not _slot(tmp_path, "lease2").exists()
    # A v1 helper takes this exact directory and knows nothing about the small lane.
    module = _helper()
    legacy = module.Lease(_lease(tmp_path), 600)
    fd = legacy.try_take()
    assert fd is not None, "a small job took the v1/main slot"
    try:
        module._release(legacy.path, fd)
    finally:
        os.close(fd)

    # A medium job runs beside small-lane work: the pools have separate slots.
    medium_in, medium_go = tmp_path / "medium-in", tmp_path / "medium-go"
    medium = start(sys.executable, "-c", _marking_payload(medium_in, medium_go),
                   MIMIR_HEAVY_TIER="medium")
    _wait(medium_in.exists)
    assert _lease(tmp_path).is_dir() and _slot(tmp_path, "small.lease").is_dir()

    next_in = tmp_path / "next-in"
    next_small = start("touch", str(next_in), MIMIR_HEAVY_TIER="small", MIMIR_HEAVY_SMALL_SLOTS="1")
    _wait(lambda: len(_tickets(_slot(tmp_path, "small.queue"))) == 1)
    assert not _slot(tmp_path, "queue").exists() or not _tickets(_slot(tmp_path, "queue"))
    first_go.touch()
    _wait(next_in.exists)
    assert medium.poll() is None
    medium_go.touch()
    for child in (small, next_small, medium):
        assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0


def test_large_job_drains_small_lane_and_promotes_new_small_jobs(tmp_path: Path, start) -> None:
    """A large job gets a quiet machine (Jason, 2026-12-15).

    It waits for running small jobs to finish, and small jobs that arrive while it
    holds the machine queue behind it as medium instead of running beside it. They
    lose the small lane and its cap but keep the small execution profile.
    """
    small_in, small_go = tmp_path / "small-in", tmp_path / "small-go"
    small = start(sys.executable, "-c", _marking_payload(small_in, small_go), script=SMALL_SCRIPT)
    _wait(small_in.exists)

    large_in, large_go = tmp_path / "large-in", tmp_path / "large-go"
    large = start(sys.executable, "-c", _marking_payload(large_in, large_go),
                  MIMIR_HEAVY_TIER="large")
    _wait(lambda: _lease(tmp_path).is_dir() and _slot(tmp_path, "lease2").is_dir())
    time.sleep(0.5)
    assert not large_in.exists(), "the large job started beside a running small job"

    # Arrives while the large job holds the machine; would be capped at 0.3 s as small.
    late_in = tmp_path / "late-in"
    late = start(sys.executable, "-c",
                 "import os, time, pathlib; time.sleep(1); "
                 f"pathlib.Path({str(late_in)!r}).write_text("
                 "f\"{os.getpriority(os.PRIO_PROCESS, 0)} {os.environ['CARGO_BUILD_JOBS']}\")",
                 MIMIR_HEAVY_TIER="small", MIMIR_HEAVY_SMALL_MAX_S="0.3",
                 MIMIR_HEAVY_LABEL="late lint")
    _wait(lambda: len(_tickets(_slot(tmp_path, "queue"))) == 1)  # queued in the MAIN pool
    assert not _tickets(_slot(tmp_path, "small.queue"))

    small_go.touch()
    _wait(large_in.exists)  # the small lane drained, so the large job starts
    time.sleep(0.5)
    assert not late_in.exists() and late.poll() is None, "promoted job ran beside the large job"
    large_go.touch()
    _, err = late.communicate(timeout=SUBPROCESS_HANG_GUARD_SECONDS)
    assert late.returncode == 0 and late_in.exists(), err  # ran uncapped, after the large job
    assert "queues as medium and runs after it" in err
    # Promotion changes queue placement and the cap, not the execution profile.
    niceness, cargo_jobs = late_in.read_text().split()
    assert int(niceness) == min(19, os.getpriority(os.PRIO_PROCESS, 0) + 10)
    assert cargo_jobs == "4"
    for child in (small, large):
        assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    records = [json.loads(line) for line in _slot(tmp_path, "metrics").read_text().splitlines()]
    promoted = [r for r in records if r.get("label") == "late lint"]
    assert len(promoted) == 1
    assert promoted[0]["tier"] == "medium" and promoted[0]["promoted_from"] == "small"
    assert promoted[0]["cap_killed"] is False
    assert all("promoted_from" not in r for r in records if r.get("label") != "late lint")


def test_initializing_main_slot_does_not_promote_a_small_job(tmp_path: Path) -> None:
    """A main slot with no published owner record is not a large job.

    ``Lease.try_take`` creates the slot before ``_hold`` publishes its owner. A small
    job that looks in that window must stay in its lane and keep its cap; promoting
    on an unconfirmed holder would move it to the main FIFO, uncapped, for good.
    """
    _lease(tmp_path).mkdir()  # a medium holder paused between slot creation and publication
    result = _run(tmp_path, sys.executable, "-c", "import time; time.sleep(5)",
                  script=SMALL_SCRIPT, MIMIR_HEAVY_SMALL_SLOTS="1",
                  MIMIR_HEAVY_SMALL_MAX_S="0.5", MIMIR_HEAVY_SMALL_GRACE_S="0.2",
                  MIMIR_HEAVY_LOCK_TIMEOUT="5")
    assert result.returncode == 125, result  # the small cap fired: it ran in the small lane
    assert "queues as medium" not in result.stderr
    record = json.loads(_slot(tmp_path, "metrics").read_text().splitlines()[-1])
    assert record["tier"] == "small" and record["cap_killed"] is True
    assert "promoted_from" not in record


def test_published_legacy_owner_without_a_tier_still_promotes(tmp_path: Path) -> None:
    """A published owner record with no tier is an older whole-machine lease: large."""
    _lease(tmp_path).mkdir()
    (_lease(tmp_path) / "owner").write_text(json.dumps({"pid": 1, "host": "legacy-helper"}))
    result = _run(tmp_path, sys.executable, "-c", "print('unexpectedly ran')",
                  script=SMALL_SCRIPT, MIMIR_HEAVY_SMALL_SLOTS="1", MIMIR_HEAVY_LOCK_TIMEOUT="2")
    assert "queues as medium and runs after it" in result.stderr, result
    assert result.returncode == 124 and "unexpectedly ran" not in result.stdout


def test_default_tier_is_medium(tmp_path: Path, start) -> None:
    release = tmp_path / "release"
    child = start(sys.executable, "-c", "print(1, flush=True)\n" + _blocking_payload(release))
    assert child.stdout.readline().strip() == "1"
    assert json.loads((_lease(tmp_path) / "owner").read_text())["tier"] == "medium"
    assert not _slot(tmp_path, "lease2").exists()
    release.touch()
    assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0

def test_small_fifo_never_borrows_idle_main_slots(tmp_path: Path, start) -> None:
    # One small slot, so every later small job queues while both main slots sit idle.
    queue = _slot(tmp_path, "small.queue")
    children = []
    entered = [tmp_path / f"in-{i}" for i in range(3)]
    release = [tmp_path / f"release-{i}" for i in range(3)]
    children.append(start(sys.executable, "-c", _marking_payload(entered[0], release[0]),
                          script=SMALL_SCRIPT, MIMIR_HEAVY_SMALL_SLOTS="1"))
    _wait(entered[0].exists)
    for i in (1, 2):
        children.append(start(sys.executable, "-c", _marking_payload(entered[i], release[i]),
                              script=SMALL_SCRIPT, MIMIR_HEAVY_SMALL_SLOTS="1"))
        _wait(lambda: len(_tickets(queue)) == i)
    ticket_beat = _tickets(queue)[0] / "heartbeat"
    _wait(lambda: ticket_beat.exists() and int(ticket_beat.read_text()) >= 3)
    assert not any(path.exists() for path in entered[1:])
    assert not any(_slot(tmp_path, name).exists() for name in ("lease", "lease2", "queue"))
    for i in (0, 1):
        release[i].touch()
        _wait(entered[i + 1].exists)
        assert not any(path.exists() for path in entered[i + 2:])
    release[2].touch()
    for child in children:
        assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    assert not _tickets(queue)


@pytest.mark.parametrize("configured", [None, "2"], ids=["default", "explicit"])
def test_small_lane_runs_two_slots_by_default(tmp_path: Path, start,
                                              configured: str | None) -> None:
    """The shared host runs two small slots. A participant that never sets the count
    must use both, or its head-of-queue ticket waits for slot 1 while slot 2 sits idle."""
    release = tmp_path / "release"
    extra = {} if configured is None else {"MIMIR_HEAVY_SMALL_SLOTS": configured}
    children = [start(sys.executable, "-c", _marking_payload(tmp_path / f"in-{i}", release),
                      script=SMALL_SCRIPT, **extra) for i in range(3)]
    _wait(lambda: sum(path.exists() for path in tmp_path.glob("in-*")) == 2)
    _wait(lambda: len(_tickets(_slot(tmp_path, "small.queue"))) == 1)
    assert _slot(tmp_path, "small.lease2").is_dir()
    release.touch()
    for child in children:
        assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    assert len(list(tmp_path.glob("in-*"))) == 3


def test_small_cap_terms_then_kills_group_but_leaves_identical_command_alive(
        tmp_path: Path, start) -> None:
    grandchild = (
        "import signal, time\n"
        "signal.signal(signal.SIGTERM, lambda *_: print('grandchild got TERM', flush=True))\n"
        "print('grandchild ready', flush=True)\n"
        "time.sleep(60)\n"
    )
    payload = (
        "import os, subprocess, sys, time\n"
        "from pathlib import Path\n"
        "if 'UNRELATED' in os.environ:\n"
        "    print('unrelated ready', flush=True)\n"
        "else:\n"
        "    Path(sys.argv[1]).write_text(str(os.getpgrp()))\n"
        f"    subprocess.Popen([sys.executable, '-c', {grandchild!r}])\n"
        "time.sleep(60)\n"
    )
    # A separate group with the exact same argv detects pattern matching.
    group_id = tmp_path / "unique-command"
    command = [sys.executable, "-c", payload, str(group_id)]
    unrelated = subprocess.Popen(command, env={**os.environ, "UNRELATED": "1"},
                                 start_new_session=True, stdout=subprocess.PIPE, text=True)
    try:
        assert unrelated.stdout.readline().strip() == "unrelated ready"
        holder = start(*command, script=SMALL_SCRIPT,
                       MIMIR_HEAVY_SMALL_MAX_S="1.5", MIMIR_HEAVY_SMALL_GRACE_S="0.3")
        # The grandchild keeps stdout open even after the leader exits on TERM.
        # EOF within this guard proves the TERM-resistant grandchild was killed.
        try:
            assert holder.wait(timeout=12) == 125
            assert unrelated.poll() is None, "cap signalled an unrelated process with identical argv"
            out, err = holder.communicate(timeout=12)
        except (AssertionError, subprocess.TimeoutExpired):
            if group_id.exists():
                try:
                    os.killpg(int(group_id.read_text()), signal.SIGKILL)
                except ProcessLookupError:
                    pass
            raise
        assert out.splitlines() == ["grandchild ready", "grandchild got TERM"]
        assert err.strip() == (
            "small-lane cap exceeded after 1.5 s; rerun as medium; "
            "a killed cargo/nextest run may leave the target dir inconsistent: "
            "`cargo clean -p <pkg>` if you see link errors"
        )
        assert not _slot(tmp_path, "small.lease").exists()
        record = json.loads(_slot(tmp_path, "metrics").read_text())
        assert record["cap_killed"] is True
        assert record["cmd"].startswith(os.path.basename(sys.executable))  # attributable
        assert record["run_s"] >= 1.8  # The full grace is measured after the cap.
    finally:
        unrelated.kill()
        unrelated.communicate(timeout=10)


def test_unleased_small_still_enforces_cap(tmp_path: Path) -> None:
    result = _run(tmp_path, "sleep", "2", script=SMALL_SCRIPT, MIMIR_HEAVY_LOCK_FILE="",
                  MIMIR_HEAVY_TIMEOUT_TOOL="/absent", MIMIR_HEAVY_SMALL_MAX_S="0.1",
                  MIMIR_HEAVY_SMALL_GRACE_S="0.1")
    assert result.returncode == 125, result
    assert not _slot(tmp_path, "small.queue").exists()


@pytest.mark.parametrize("args,addopts", [
    (["-n", "2"], ""), (["-nauto"], ""), (["--numprocesses=2"], ""),
    (["--dist", "load"], ""), (["--tx=popen"], ""), ([], "-n auto"),
    (["-xf"], ""), (["-xd"], ""),
    (["-p", "xdist.plugin"], ""), (["-pxdist"], ""), (["-p=xdist.plugin"], ""),
    ([], "-p xdist.plugin"), ([], "-pxdist.plugin"), ([], "-p=xdist.plugin"),
])
def test_small_refuses_xdist_before_running(
        tmp_path: Path, args: list[str], addopts: str) -> None:
    pytest_script = tmp_path / "pytest"
    pytest_script.write_text("print('unexpectedly ran')\n")
    result = _run(tmp_path, sys.executable, str(pytest_script), *args, script=SMALL_SCRIPT,
                  PYTEST_ADDOPTS=addopts)
    assert result.returncode != 0 and "small lane refuses pytest -n/xdist" in result.stderr
    assert result.stdout == ""
    assert not _slot(tmp_path, "small.queue").exists()


@pytest.mark.parametrize("options,expected", [
    (["-n", "6"], []),
    (["-n6"], []),
    (["-xn2"], ["-x"]),
    (["-xn", "2"], ["-x"]),
    (["-xf", "-dx", "-df", "-xfn", "2"], ["-x", "-x", "-x"]),
    (["-xfds", "test_file.py"], ["-xs", "test_file.py"]),
    (["--numprocesses=6"], []),
    (["-p", "xdist.plugin"], ["-p", "xdist.plugin"]),
    (["-pxdist.plugin"], ["-pxdist.plugin"]),
    (["-p=xdist.plugin"], ["-p=xdist.plugin"]),
    (["--loadscope-reorder", "--no-loadscope-reorder"], []),
    (["-k", "--no-loadscope-reorder", "-m", "-xn2"], ["-k", "--no-loadscope-reorder", "-m", "-xn2"]),
    (["--log-format", "-n 6"], ["--log-format", "-n 6"]),
    (["-kn2", "-p", "other.plugin"], ["-kn2", "-p", "other.plugin"]),
])
def test_focused_pytest_xdist_option_normalization(options, expected) -> None:
    module = _helper()
    assert module.without_pytest_xdist([*options, "-q"]) == [*expected, "-q"]
    addopts = module.serial_pytest_addopts(shlex.join(options))
    assert shlex.split(addopts) == [*expected, "-o", "addopts="]


def test_focused_pytest_normalization_keeps_the_end_of_options_marker() -> None:
    module = _helper()
    assert module.without_pytest_xdist(["-n6", "--", "-n6"]) == ["--", "-n6"]
    assert shlex.split(module.serial_pytest_addopts("-n6 -- -n6")) == ["-o", "addopts=", "--", "-n6"]


@pytest.mark.parametrize("prefix,index", [
    (["python", "-m", "pytest"], 2),
    (["python3", "-u", "-m", "pytest"], 3),
    (["/venv/bin/python3.12", "-IB", "-u", "-m", "pytest"], 4),
    (["python", "-c", "print(1)", "-m", "pytest"], None),
    (["python", "-W", "ignore", "-m", "pytest"], None),
    (["python", "-X", "dev", "-m", "pytest"], None),
    (["python", "-Im", "pytest"], None),
    (["uv", "run", "python", "-m", "pytest"], 4),
    (["uv", "run", "python", "-W", "ignore", "-m", "pytest"], 6),
    (["uv", "run", "python", "-Im", "pytest"], 4),
    (["python", "test_runner.py", "-m", "pytest"], None),
])
def test_focused_pytest_recognizes_value_free_interpreter_flags(prefix, index) -> None:
    assert _helper().pytest_command_index([*prefix, "-n", "2"]) == index


@pytest.mark.parametrize("requested,expected", [
    (("32", "auto", "0"), ("4", "4", "4")),
    (("1", "2", "3"), ("1", "2", "3")),
])
def test_small_parallelism_limits_and_serial_pytest_config(tmp_path: Path, requested, expected) -> None:
    config = tmp_path / "pytest.ini"
    config.write_text("[pytest]\naddopts = -n auto\n")
    selection = tmp_path / "test_serial.py"
    selection.write_text(
        "import os\n"
        "def test_small_limits(pytestconfig):\n"
        "    assert pytestconfig.pluginmanager.is_blocked('xdist')\n"
        "    names = ('CARGO_BUILD_JOBS', 'NEXTEST_TEST_THREADS', 'UV_CONCURRENT_BUILDS')\n"
        f"    assert tuple(os.environ[name] for name in names) == {expected!r}\n"
        "    assert os.getpriority(os.PRIO_PROCESS, 0) == min(19, "
        + str(os.getpriority(os.PRIO_PROCESS, 0) + 10) + ")\n"
    )
    result = _run(tmp_path, sys.executable, "-m", "pytest", "-c", str(config), "-q", str(selection),
                   script=SMALL_SCRIPT, CARGO_BUILD_JOBS=requested[0], NEXTEST_TEST_THREADS=requested[1],
                   UV_CONCURRENT_BUILDS=requested[2], PYTEST_DISABLE_PLUGIN_AUTOLOAD="1")
    assert result.returncode == 0 and "1 passed" in result.stdout, result


_PRINT_CARGO_JOBS = "import os; print(os.environ.get('CARGO_BUILD_JOBS', '<unset>'))"


@pytest.mark.parametrize("requested, configured, expected", [
    (None, None, "8"),        # cargo's own default is one rustc per CPU
    ("32", None, "8"),        # higher is clamped
    ("4", None, "4"),         # a caller's lower value is kept
    ("-1", None, "8"),        # negative means "CPUs minus N": clamped
    ("default", None, "8"),   # non-numeric: clamped
    (None, "6", "6"),         # the cap is configurable
    ("8", "6", "6"),
])
def test_medium_caps_cargo_build_jobs(tmp_path: Path, monkeypatch, requested: str | None,
                                      configured: str | None, expected: str) -> None:
    """Two uncapped cargo builds in the two main slots push the shared host into swap."""
    monkeypatch.delenv("CARGO_BUILD_JOBS", raising=False)  # e.g. set by an enclosing small lane
    extra = {"MIMIR_HEAVY_TIER": "medium"}
    if requested is not None:
        extra["CARGO_BUILD_JOBS"] = requested
    if configured is not None:
        extra["MIMIR_HEAVY_MEDIUM_CARGO_JOBS"] = configured
    result = _run(tmp_path, sys.executable, "-c", _PRINT_CARGO_JOBS, **extra)
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == expected


@pytest.mark.parametrize("requested", [None, "32"])
def test_large_does_not_cap_cargo_build_jobs(tmp_path: Path, monkeypatch,
                                             requested: str | None) -> None:
    """A large job holds every main slot and needs the whole machine."""
    monkeypatch.delenv("CARGO_BUILD_JOBS", raising=False)
    extra = {"MIMIR_HEAVY_TIER": "large"}
    if requested is not None:
        extra["CARGO_BUILD_JOBS"] = requested
    result = _run(tmp_path, sys.executable, "-c", _PRINT_CARGO_JOBS, **extra)
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == (requested or "<unset>")


@pytest.mark.parametrize("value", ["0", "257", "eight"])
def test_invalid_medium_cargo_jobs_fails_closed(tmp_path: Path, value: str) -> None:
    result = _run(tmp_path, sys.executable, "-c", "print('unexpectedly ran')",
                  MIMIR_HEAVY_TIER="medium", MIMIR_HEAVY_MEDIUM_CARGO_JOBS=value)
    assert result.returncode != 0 and "MIMIR_HEAVY_MEDIUM_CARGO_JOBS" in result.stderr
    assert result.stdout == ""
    assert not _lease(tmp_path).exists() and not _slot(tmp_path, "queue").exists()


def test_small_non_pytest_job_can_run_with_ambient_xdist_defaults(tmp_path: Path) -> None:
    result = _run(tmp_path, sys.executable, "-c", "import os; print(os.environ['PYTEST_ADDOPTS'])",
                  script=SMALL_SCRIPT, PYTEST_ADDOPTS="-n auto")
    assert result.returncode == 0 and result.stdout.strip() == "-o addopts= -p no:xdist"


@pytest.mark.parametrize("name,value", [
    ("MIMIR_HEAVY_SMALL_SLOTS", "0"), ("MIMIR_HEAVY_SMALL_MAX_S", "nan"),
    ("MIMIR_HEAVY_SMALL_MAX_S", "0"), ("MIMIR_HEAVY_SMALL_GRACE_S", "inf"),
    ("MIMIR_HEAVY_SMALL_MIN_FREE_GIB", "-1"), ("MIMIR_HEAVY_SMALL_MIN_FREE_GIB", "1.5"),
])
def test_invalid_small_settings_fail_closed(tmp_path: Path, name: str, value: str) -> None:
    result = _run(tmp_path, sys.executable, "-c", "print('unexpectedly ran')", script=SMALL_SCRIPT,
                  **{name: value})
    assert result.returncode != 0 and name in result.stderr
    assert result.stdout == "" and not _slot(tmp_path, "small.queue").exists()


def test_empty_small_settings_use_defaults() -> None:
    module = _helper()
    assert module.small_slots({"MIMIR_HEAVY_SMALL_SLOTS": ""}) == 2
    assert module.small_run_limit({"MIMIR_HEAVY_SMALL_MAX_S": ""}) == 900


def test_small_relay_requires_a_configured_worklink_step(tmp_path: Path, monkeypatch) -> None:
    module = _helper()
    monkeypatch.setenv("WORKLINK_LEASE_SOCKET", str(tmp_path / "never-contact"))
    monkeypatch.setenv("MIMIR_HEAVY_TIER", "small")
    monkeypatch.setattr(module, "_relay_run", lambda *args: pytest.fail("relayed a small job"))
    with pytest.raises(ValueError, match="require a controller-configured test step"):
        module.run(["true"])


def test_nested_small_wrapper_skips_relay_and_reacquisition(tmp_path: Path) -> None:
    result = _run(tmp_path, "sh", "-c", "echo nested", script=SMALL_SCRIPT,
                  MIMIR_HEAVY_LOCK_HELD="1", WORKLINK_LEASE_SOCKET=str(tmp_path / "absent"),
                  MIMIR_HEAVY_TIMEOUT_TOOL="/absent")
    assert result.returncode == 0 and result.stdout.strip() == "nested", result
    assert not _slot(tmp_path, "small.queue").exists()


@pytest.mark.skipif(sys.platform != "linux", reason="Linux cgroup controls")
def test_small_configures_quota_and_enrolls_child(tmp_path: Path, monkeypatch) -> None:
    module = _helper()
    read_text = Path.read_text
    mkdir = Path.mkdir

    def publish_controls(path, *args, **kwargs):
        mkdir(path, *args, **kwargs)
        if path.parent == tmp_path:
            (path / "cpu.max").touch()
            (path / "cgroup.procs").touch()

    monkeypatch.setattr(Path, "mkdir", publish_controls)
    monkeypatch.setattr(Path, "read_text", lambda path: (
        "0::/test\n" if path == Path("/proc/self/cgroup") else read_text(path)
    ))
    monkeypatch.setenv("MIMIR_HEAVY_SMALL_CGROUP", str(tmp_path))
    group = module._small_cgroup()
    assert group.parent == tmp_path and (group / "cpu.max").read_text() == "400000 100000"
    monkeypatch.setattr(module.os, "nice", lambda value: None)
    module._small_child(group)
    assert (group / "cgroup.procs").read_text() == str(os.getpid())


@pytest.mark.skipif(sys.platform != "linux", reason="Linux cgroup controls")
def test_small_missing_quota_controller_falls_back(tmp_path: Path, monkeypatch) -> None:
    module = _helper()
    parent = tmp_path / "delegated"
    parent.mkdir()
    monkeypatch.setattr(Path, "read_text", lambda path: "0::/test\n")
    monkeypatch.setenv("MIMIR_HEAVY_SMALL_CGROUP", str(parent))
    assert module._small_cgroup() is None
    assert not list(parent.iterdir())


@pytest.mark.skipif(sys.platform != "linux", reason="Linux cgroup controls")
def test_small_does_not_use_cgroup_membership_outside_mount(monkeypatch) -> None:
    module = _helper()
    monkeypatch.delenv("MIMIR_HEAVY_SMALL_CGROUP", raising=False)
    monkeypatch.setattr(Path, "read_text", lambda path: "0::/../../outside-mount\n")
    monkeypatch.setattr(Path, "mkdir", lambda path: pytest.fail("tried to use cgroup outside mount"))
    assert module._small_cgroup() is None


@pytest.mark.parametrize("platform", ["linux", "darwin"])
def test_zombie_group_permission_error_is_only_ignored_on_macos(monkeypatch, platform: str) -> None:
    module = _helper()
    monkeypatch.setattr(module, "sys", SimpleNamespace(platform=platform))

    def refused(*args):
        raise PermissionError

    monkeypatch.setattr(module.os, "killpg", refused)
    if platform == "darwin":
        assert not module._signal_group(42, signal.SIGKILL)
    else:
        with pytest.raises(PermissionError):
            module._signal_group(42, signal.SIGKILL)


@pytest.fixture
def interrupted_zombie_payload(monkeypatch, platform):
    module = _helper()
    child = Mock(pid=42)
    child.wait.return_value = 0
    killpg = Mock(side_effect=PermissionError(errno.EPERM, "zombie-only group"))

    def spawn(*args, **kwargs):
        # The payload has exited but has not been reaped when TERM arrives.
        module._interrupt(signal.SIGTERM, None)
        return child

    monkeypatch.setattr(module, "sys", SimpleNamespace(platform=platform, stderr=sys.stderr))
    monkeypatch.setattr(module, "_boot_id", lambda: None)
    monkeypatch.setattr(module, "os", SimpleNamespace(**(vars(os) | {"killpg": killpg})))
    monkeypatch.setattr(module, "subprocess", SimpleNamespace(Popen=spawn))
    monkeypatch.setattr(module.signal, "signal", lambda *args: None)
    return module, child, killpg


@pytest.mark.parametrize("platform", ["darwin", "linux"])
def test_interrupted_run_with_zombie_payload(tmp_path, monkeypatch, platform, interrupted_zombie_payload):
    module, child, killpg = interrupted_zombie_payload
    monkeypatch.setattr(module.os, "environ", _env(tmp_path, MIMIR_HEAVY_TIER="large"))
    slots = [_lease(tmp_path), _slot(tmp_path, "lease2")]
    heartbeat = module.Heartbeat()
    monkeypatch.setattr(module, "Heartbeat", lambda: heartbeat)

    def reap():
        assert all(path.is_dir() for path in slots), "reap before releasing either lease"
        return 0

    child.wait.side_effect = reap
    try:
        if platform == "darwin":
            assert module.run(["true"]) == 143
            child.wait.assert_called_once_with()
            assert not any(path.exists() for path in slots)
            assert not _tickets(_slot(tmp_path, "queue"))
        else:
            with pytest.raises(PermissionError, match="zombie-only group"):
                module.run(["true"])
        killpg.assert_called_once_with(child.pid, signal.SIGKILL)
    finally:
        # Close descriptors left behind when cleanup raises.
        for path, fd in heartbeat.held.items():
            if path.exists():
                with suppress(OSError):
                    os.close(fd)


@pytest.mark.parametrize("platform", ["darwin", "linux"])
def test_interrupted_relay_with_zombie_payload(tmp_path, monkeypatch, platform, interrupted_zombie_payload):
    module, child, killpg = interrupted_zombie_payload
    monkeypatch.setenv("WORKLINK_LEASE_SOCKET", str(tmp_path / "relay.sock"))
    monkeypatch.setenv("WORKLINK_LEASE_AUTH", "test-auth")
    connection = MagicMock()
    connection.__enter__.return_value = connection
    connection.makefile.return_value = BytesIO(b"acquired\n")
    monkeypatch.setattr(module, "socket", SimpleNamespace(
        AF_UNIX=module.socket.AF_UNIX, socket=lambda *_: connection,
    ))

    def reap():
        connection.__exit__.assert_not_called()
        return 0

    child.wait.side_effect = reap
    if platform == "darwin":
        assert module._relay_run(["true"], "medium", None) == 143
        child.wait.assert_called_once_with()
    else:
        with pytest.raises(PermissionError, match="zombie-only group"):
            module._relay_run(["true"], "medium", None)
    killpg.assert_called_once_with(child.pid, signal.SIGKILL)
    connection.__exit__.assert_called_once()


def test_metrics_appended_by_all_tiers_and_reported(tmp_path: Path, start) -> None:
    # One after another: a small job that arrives while a large one holds the machine
    # is promoted to medium, which would make the tier set depend on timing.
    for tier in ("small", "medium", "large"):
        assert start("true", MIMIR_HEAVY_TIER=tier).wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    metrics = _slot(tmp_path, "metrics")
    records = [json.loads(line) for line in metrics.read_text().splitlines()]
    assert stat.S_IMODE(metrics.stat().st_mode) == 0o666
    assert sorted(record["tier"] for record in records) == ["large", "medium", "small"]
    for record in records:
        assert record["wait_s"] >= 0 and record["run_s"] > 0 and record["cap_killed"] is False
    with metrics.open("a") as output:
        output.write(json.dumps({"tier": "small", "time": time.time(), "wait_s": 42,
                                 "run_s": 901, "cap_killed": True}) + "\n")
    report = subprocess.run([sys.executable, str(REPORT_SCRIPT), "--days", "7",
                             str(tmp_path / "heavy.lock")], text=True, capture_output=True, timeout=10)
    assert report.returncode == 0, report.stderr
    assert "small: 2 jobs, p95 wait 42.00s, p95 run 901.00s" in report.stdout
    assert "medium: 1 jobs, p95 wait" in report.stdout
    assert "large: 1 jobs, p95 wait" in report.stdout
    assert "small cap-hit rate: 1/2 (50.0%)" in report.stdout


def test_metrics_never_follow_a_symlink(tmp_path: Path) -> None:
    target = tmp_path / "untouched"
    target.write_text("keep\n")
    metrics = _slot(tmp_path, "metrics")
    metrics.symlink_to(target)
    result = _run(tmp_path, "true")
    assert result.returncode == 0 and "metrics append failed" in result.stderr
    assert target.read_text() == "keep\n"


@pytest.mark.parametrize("with_reader", [False, True])
def test_metrics_never_write_to_a_fifo(tmp_path: Path, with_reader: bool) -> None:
    metrics = _slot(tmp_path, "metrics")
    os.mkfifo(metrics)
    reader = os.open(metrics, os.O_RDONLY | os.O_NONBLOCK) if with_reader else None
    try:
        result = subprocess.run([sys.executable, str(SCRIPT.with_suffix(".py")), "true"],
                                env=_env(tmp_path), text=True, capture_output=True, timeout=10)
        assert result.returncode == 0 and "metrics append failed" in result.stderr
        if reader is not None:
            assert os.read(reader, 1) == b""
    finally:
        if reader is not None:
            os.close(reader)



@pytest.mark.parametrize("raw, expected", [
    ("gh:SquashMerge/trellis rust/tests #1234 py3.13", "gh:SquashMerge/trellis rust/tests #1234 py3.13"),
    # Untrusted CI text: control and shell/terminal metacharacters are neutralised, never stored raw.
    ("ci\n\x1b[31mred$(id);`x`", "ci???31mred?(id)??x?"),
    ("x" * 300, "x" * 120),
    ("   ", None),
])
def test_owner_label_is_sanitised_display_metadata(tmp_path: Path, start, raw: str, expected) -> None:
    release = tmp_path / "release"
    child = start(sys.executable, "-c", "print(1, flush=True)\n" + _blocking_payload(release),
                  MIMIR_HEAVY_LABEL=raw)
    assert child.stdout.readline().strip() == "1"
    owner = json.loads((_lease(tmp_path) / "owner").read_text())
    assert owner.get("label") == expected
    assert owner["role"] and owner["token"]  # the label adds a key; it replaces nothing
    release.touch()
    assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0


def test_metrics_attribute_each_job_without_any_argument(tmp_path: Path, start) -> None:
    """A cap kill or long wait must be traceable to its owner, never leaking arguments.

    Credentials can be environment assignments, option values or positional words, so
    the metrics record keeps only the executable's name plus the explicit label.
    """
    child = start("/usr/bin/env", "-u", "UNSET_ME", "API_TOKEN=s3cr3t-env", "/usr/bin/true",
                  "--token=s3cr3t-option", "--password", "s3cr3t-value", "s3cr3t-positional",
                  MIMIR_HEAVY_TIER="small", MIMIR_HEAVY_LABEL="gh:SquashMerge/trellis lint #7")
    _, err = child.communicate(timeout=SUBPROCESS_HANG_GUARD_SECONDS)
    assert child.returncode == 0, err
    child = start("true", "s3cr3t-bare", MIMIR_HEAVY_TIER="small")
    assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    text = _slot(tmp_path, "metrics").read_text()
    for secret in ("s3cr3t", "API_TOKEN", "UNSET_ME", "--token", "--password"):
        assert secret not in text, secret
    labelled, plain = [json.loads(line) for line in text.splitlines()]
    assert labelled["label"] == "gh:SquashMerge/trellis lint #7"
    assert labelled["cmd"] == "env"  # the launched program itself; wrappers are not parsed
    assert "label" not in plain and plain["cmd"] == "true"


@pytest.mark.parametrize("command, expected", [
    (["/usr/bin/env"], "env"),
    (["env", "-i", "A=1", "-u", "B", "cargo", "test", "--", "secret"], "env"),
    # GNU env -a/--argv0 takes a separate value: a wrapper parser could mistake it
    # for the program. Only command[0] is ever recorded.
    (["env", "-a", "s3cr3t-argv0", "/usr/bin/true"], "env"),
    (["env", "--argv0", "s3cr3t-argv0", "/usr/bin/true"], "env"),
    (["sh", "tools/verify", "--lane", "lint"], "sh"),
    (["/opt/homebrew/bin/gtimeout/", "10"], "gtimeout"),
    ([], None),
])
def test_command_summary_is_the_launched_program_only(command, expected) -> None:
    assert _helper()._command_summary(command) == expected


def test_metrics_never_record_a_wrapper_option_value(tmp_path: Path, start) -> None:
    # Review (#475): a value following env -a was written as cmd by a look-through parser.
    child = start("/bin/sh", "-c", "true", "s3cr3t-argv0", MIMIR_HEAVY_TIER="small")
    assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    module = _helper()
    assert module._command_summary(["env", "-a", "s3cr3t-argv0", "/usr/bin/true"]) == "env"
    text = _slot(tmp_path, "metrics").read_text()
    assert "s3cr3t" not in text and json.loads(text)["cmd"] == "sh"


def test_small_job_that_loses_a_race_with_a_large_job_gives_its_slot_back(tmp_path: Path,
                                                                          monkeypatch) -> None:
    # A large job can take the machine between the small job's check and its slot.
    module = _helper()
    answers = iter([False, True])  # clear before taking the slot, large right after
    monkeypatch.setattr(module, "_large_active", lambda base, stale: next(answers))
    held = module.Heartbeat()
    base = str(tmp_path / "heavy.lock")
    assert module._acquire_small(base, 1, 600, 0.03, held) is False
    assert held.held == {}  # neither the slot nor the ticket is kept
    assert not Path(base + ".small.lease").exists()
    assert not _tickets(Path(base + ".small.queue"))


def test_large_drain_breaks_a_crashed_small_holder(tmp_path: Path, start) -> None:
    module = _helper()
    crashed = module.Lease(Path(str(tmp_path / "heavy.lock") + ".small.lease"), 600)
    fd = crashed.try_take()
    assert fd is not None
    module._hold(fd, "small", "slot1")  # owner record and a heartbeat that never advances
    os.close(fd)
    large_in, large_go = tmp_path / "large-in", tmp_path / "large-go"
    large = start(sys.executable, "-c", _marking_payload(large_in, large_go),
                  MIMIR_HEAVY_TIER="large", MIMIR_HEAVY_STALE_SECONDS="1.2")
    _wait(large_in.exists, seconds=30)
    assert not crashed.path.exists()
    large_go.touch()
    assert large.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0


def _owner_pid(directory: Path) -> int:
    return json.loads((directory / "owner").read_text())["pid"]


def _kill_helper(directory: Path) -> None:
    """SIGKILL the helper that owns a lease or ticket, as a cancelled CI job or OOM would."""
    pid = _owner_pid(directory)
    os.kill(pid, signal.SIGKILL)

    def gone() -> bool:  # reaped by its parent shell, not merely a zombie
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        return False
    _wait(gone)


def test_killed_slot_holder_is_not_reclaimed_while_its_payload_lives(tmp_path: Path, start) -> None:
    """Helper death alone does not free a held slot (mimirbot review of #478).

    The payload runs in its own session; a SIGKILLed helper skips the cleanup that
    kills it, so the workload can still be running. A successor must not be admitted
    beside it on the fast path: held slots keep the ordinary stale window.
    """
    held_in, held_go = tmp_path / "held-in", tmp_path / "held-go"
    holder = start(sys.executable, "-c", _marking_payload(held_in, held_go), MIMIR_HEAVY_TIER="large")
    try:
        _wait(held_in.exists)
        owner = json.loads((_lease(tmp_path) / "owner").read_text())
        assert owner["pid_namespace"] and owner["boot_id"]  # would qualify as provably dead
        _kill_helper(_lease(tmp_path))
        after = tmp_path / "after"
        follower = start("touch", str(after), MIMIR_HEAVY_TIER="large",
                         MIMIR_HEAVY_STALE_SECONDS="600", MIMIR_HEAVY_LOCK_TIMEOUT="3")
        assert follower.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 124  # queued, never admitted
        assert not after.exists() and _lease(tmp_path).is_dir()
        assert not held_go.exists()  # the orphaned payload was still live throughout
    finally:
        held_go.touch()  # lets the orphaned payload of the killed helper exit
        holder.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS)


def test_killed_waiter_at_the_head_of_the_queue_does_not_stall_it(tmp_path: Path, start) -> None:
    """A waiter killed while queued (e.g. a cancelled CI job) left a ticket that
    stalled every later job for the full stale window once it reached the head."""
    held_in, held_go = tmp_path / "held-in", tmp_path / "held-go"
    holder = start(sys.executable, "-c", _marking_payload(held_in, held_go), MIMIR_HEAVY_TIER="large")
    _wait(held_in.exists)
    queue = _slot(tmp_path, "queue")
    killed_marker, next_marker = tmp_path / "killed-ran", tmp_path / "next-ran"
    killed = start("touch", str(killed_marker), MIMIR_HEAVY_TIER="large", MIMIR_HEAVY_STALE_SECONDS="600")
    _wait(lambda: len(_tickets(queue)) == 1 and (_tickets(queue)[0] / "owner").exists())
    dead_ticket = _tickets(queue)[0]
    _kill_helper(dead_ticket)
    started = time.monotonic()
    nxt = start("touch", str(next_marker), MIMIR_HEAVY_TIER="large", MIMIR_HEAVY_STALE_SECONDS="600")
    # The next waiter breaks the dead head ticket at once (not after 600 s) and
    # becomes the head itself, still waiting for the live holder.
    _wait(lambda: not dead_ticket.exists() and len(_tickets(queue)) == 1)
    assert time.monotonic() - started < 60
    assert nxt.poll() is None and not next_marker.exists()
    held_go.touch()
    assert holder.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    assert nxt.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    assert next_marker.exists() and not killed_marker.exists()
    killed.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS)


def _exited_pid() -> int:
    child = subprocess.Popen(["true"])
    child.wait()
    return child.pid


@pytest.mark.parametrize("change, gone", [
    ({}, True),
    ({"host": "another-host"}, False),
    ({"boot_id": "another-boot"}, False),
    ({"pid_namespace": None}, False),             # older owner records never qualify
    ({"pid_namespace": "pid:[1]"}, False),        # another container in the same VM
    ({"pid": "self"}, False),                     # a live owner
    ({"pid": 1}, False),
    ({"pid": True}, False),
    ({"pid": "123"}, False),
])
def test_owner_process_gone_only_for_provably_dead_local_owners(change, gone) -> None:
    import socket
    module = _helper()
    owner = {"pid": _exited_pid(), "host": socket.gethostname(),
             "boot_id": module._boot_id(), "pid_namespace": module._pid_namespace()}
    owner.update(change)
    if owner["pid"] == "self":
        owner["pid"] = os.getpid()
    if change.get("pid_namespace", "") is None:
        del owner["pid_namespace"]
    assert module._owner_process_gone(owner) is gone


def test_owner_process_gone_treats_a_pid_we_may_not_signal_as_alive(monkeypatch) -> None:
    import socket
    module = _helper()
    owner = {"pid": 4242, "host": socket.gethostname(),
             "boot_id": module._boot_id(), "pid_namespace": module._pid_namespace()}

    def refused(pid, sig):
        raise PermissionError(errno.EPERM, "another uid")
    monkeypatch.setattr(module.os, "kill", refused)
    assert module._owner_process_gone(owner) is False


@pytest.mark.parametrize("pid", [2**31, 2**63, 2**64])
def test_owner_process_gone_treats_an_out_of_range_pid_as_inconclusive(monkeypatch, pid) -> None:
    """A malformed record's pid outside pid_t makes os.kill raise OverflowError, not
    OSError. That must not abort the waiter: the ticket stays on the heartbeat path
    (mimirbot review of #478). The real os.kill is used; the namespace and boot are
    pinned so the check reaches it on every platform."""
    import socket
    module = _helper()
    monkeypatch.setattr(module, "_pid_namespace", lambda: "pid:[4026531836]")
    monkeypatch.setattr(module, "_boot_id", lambda: "boot-under-test")
    owner = {"pid": pid, "host": socket.gethostname(),
             "boot_id": "boot-under-test", "pid_namespace": "pid:[4026531836]"}
    assert module._owner_process_gone(owner) is False


@pytest.mark.parametrize("pid, gone", [(4242, True), (1, False), (0, False), (-5, False), (True, False)])
def test_owner_process_gone_never_probes_init_groups_or_bools(monkeypatch, pid, gone) -> None:
    # Pid 1 is a container's own init; 0 and negative pids address process groups.
    # Isolate the pid check from what kill() happens to answer on this platform.
    import socket
    module = _helper()
    owner = {"pid": pid, "host": socket.gethostname(),
             "boot_id": module._boot_id(), "pid_namespace": module._pid_namespace()}

    def absent(target, sig):
        raise ProcessLookupError(errno.ESRCH, "no such process")
    monkeypatch.setattr(module.os, "kill", absent)
    assert module._owner_process_gone(owner) is gone



def _hold_job(start, tmp_path: Path, name: str, **extra: str):
    """A leased job that records its helper's pid on entry and blocks until released."""
    entered, release = tmp_path / f"{name}-in", tmp_path / f"{name}-go"
    # Rename the record into place: a waiter that sees it must be able to read the pid.
    payload = (f"import os; from pathlib import Path; entered = Path({str(entered)!r}); "
               "partial = entered.with_suffix('.partial'); partial.write_text(str(os.getppid())); "
               "partial.replace(entered)\n" + _blocking_payload(release))
    child = start(sys.executable, "-c", payload, **extra)
    return child, entered, release


def _slot_owner_pid(tmp_path: Path, name: str) -> int:
    return json.loads((_slot(tmp_path, name) / "owner").read_text())["pid"]


def _published_tier(directory: Path) -> str | None:
    """The holder's tier once its owner record is published.

    The helper creates a slot directory before it renames the owner record in,
    so a poll between the two must read "not yet" rather than raise.
    """
    try:
        return json.loads((directory / "owner").read_text())["tier"]
    except FileNotFoundError:
        return None


def _class_ticket(tmp_path: Path, label: str) -> Path:
    for ticket in _tickets(_slot(tmp_path, "queue")):
        try:
            if json.loads((ticket / "owner").read_text()).get("label") == label:
                return ticket
        except FileNotFoundError:
            continue
    raise AssertionError(f"no live ticket for {label}")


def _class_wait_reported(tmp_path: Path, label: str) -> bool:
    try:
        return (_class_ticket(tmp_path, label) / "wait_reason").read_text().strip() == "exclusive_class:rust-lib"
    except (AssertionError, FileNotFoundError):
        return False


def test_exclusive_class_waits_then_runs_and_reports_wait(tmp_path: Path, start) -> None:
    tagged = {"MIMIR_HEAVY_EXCLUSIVE_CLASS": "rust-lib"}
    holder, holder_in, holder_go = _hold_job(start, tmp_path, "holder", **tagged, MIMIR_HEAVY_LABEL="holder")
    _wait(holder_in.exists)
    owner = json.loads((_lease(tmp_path) / "owner").read_text())
    assert (owner["tier"], owner["label"], owner["exclusive_class"]) == ("medium", "holder", "rust-lib")
    waiter, waiter_in, waiter_go = _hold_job(start, tmp_path, "waiter", **tagged, MIMIR_HEAVY_LABEL="waiter")
    _wait(lambda: _class_wait_reported(tmp_path, "waiter"), seconds=5)
    ticket = _class_ticket(tmp_path, "waiter")
    owner = json.loads((ticket / "owner").read_text())
    assert (owner["tier"], owner["label"], owner["exclusive_class"]) == ("medium", "waiter", "rust-lib")
    heartbeat = ticket / "heartbeat"
    seen = int(heartbeat.read_text())
    _wait(lambda: int(heartbeat.read_text()) > seen)
    assert not waiter_in.exists() and not _slot(tmp_path, "lease2").exists()

    holder_go.touch()
    _wait(waiter_in.exists)
    waiter_go.touch()
    for child in (holder, waiter):
        assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    metrics = [json.loads(line) for line in _slot(tmp_path, "metrics").read_text().splitlines()]
    reasons = {record["label"]: record.get("wait_reason") for record in metrics}
    assert reasons == {"holder": None, "waiter": "exclusive_class:rust-lib"}


@pytest.mark.parametrize("later_class", ["", "rust-other"], ids=["untagged", "different-class"])
def test_exclusive_class_bypass_preserves_eligible_fifo(tmp_path: Path, start, later_class: str) -> None:
    tagged = {"MIMIR_HEAVY_EXCLUSIVE_CLASS": "rust-lib"}
    active, active_in, active_go = _hold_job(start, tmp_path, "active", **tagged)
    _wait(active_in.exists)
    blocked, blocked_in, blocked_go = _hold_job(start, tmp_path, "blocked", **tagged, MIMIR_HEAVY_LABEL="blocked")
    _wait(lambda: _class_wait_reported(tmp_path, "blocked"), seconds=5)
    first_ticket = _class_ticket(tmp_path, "blocked")
    same, same_in, same_go = _hold_job(start, tmp_path, "same", **tagged, MIMIR_HEAVY_LABEL="same")
    _wait(lambda: _class_wait_reported(tmp_path, "same"), seconds=5)
    bypass, bypass_in, bypass_go = _hold_job(
        start, tmp_path, "bypass", MIMIR_HEAVY_EXCLUSIVE_CLASS=later_class,
    )
    _wait(bypass_in.exists, seconds=5)  # Runs beside the active class holder.
    other_owner = json.loads((_slot(tmp_path, "lease2") / "owner").read_text())
    if later_class:
        assert other_owner["exclusive_class"] == later_class
    else:
        assert "exclusive_class" not in other_owner
    assert not blocked_in.exists()
    assert _class_ticket(tmp_path, "blocked") == first_ticket

    queue = _slot(tmp_path, "queue")
    later = _hold_job(start, tmp_path, "later")
    _wait(lambda: len(_tickets(queue)) == 3)
    last = _hold_job(start, tmp_path, "last")
    _wait(lambda: len(_tickets(queue)) == 4)
    assert _tickets(queue)[0] == first_ticket
    active_go.touch()
    _wait(blocked_in.exists, seconds=5)
    assert not same_in.exists() and not later[1].exists() and not last[1].exists()
    bypass_go.touch()
    _wait(later[1].exists, seconds=5)
    assert not last[1].exists()
    later[2].touch()
    _wait(last[1].exists, seconds=5)
    blocked_go.touch()
    _wait(same_in.exists, seconds=5)
    same_go.touch()
    last[2].touch()
    for child in (active, blocked, same, bypass, later[0], last[0]):
        assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0


def _seed_main_ticket(tmp_path: Path, number: int, tier: str, **metadata: str | int) -> Path:
    queue = _slot(tmp_path, "queue")
    queue.mkdir(exist_ok=True)
    ticket = queue / f"{number:012d}"
    _legacy_lease(ticket, tier, "ticket", **metadata)
    return ticket


@contextmanager
def _admit_main(module, tmp_path: Path, monkeypatch, tier: str, *,
                slots: int = 2, exclusive_class: str | None = None, on_wait=None):
    """Run the real admission loop with explicit events at each wait."""
    held = module.Heartbeat()
    now = 0.0

    def sleep(delay):
        nonlocal now
        now += delay
        assert on_wait is not None, f"{tier} waited with a slot available"
        on_wait()

    try:
        with monkeypatch.context() as patch:
            _patch_lease_clock(module, patch, sleep, monotonic=lambda: now)
            module._acquire(str(tmp_path / "heavy.lock"), tier, 600, 1, held,
                            slots, exclusive_class=exclusive_class)
        yield held
    finally:
        for path, fd in reversed(held.held.items()):
            module._release(path, fd)
            os.close(fd)


def test_medium_ignores_focused_ticket_but_respects_head_large(tmp_path: Path, monkeypatch) -> None:
    module = _helper()
    focused = _seed_main_ticket(tmp_path, 1, "small")
    with _admit_main(module, tmp_path, monkeypatch, "medium") as medium:
        assert list(medium.held) == [_lease(tmp_path)]
        assert not medium.backfill and _tickets(focused.parent) == [focused]

    large = _seed_main_ticket(tmp_path, 2, "large")

    def stop_follower():
        assert not _lease(tmp_path).exists()
        raise module.Interrupted(signal.SIGTERM)

    with pytest.raises(module.Interrupted):
        with _admit_main(module, tmp_path, monkeypatch, "medium", on_wait=stop_follower):
            pytest.fail("medium overtook the first main-queue job")
    assert _tickets(focused.parent) == [focused, large]


def test_backfill_replays_the_class_blocked_host_snapshot(tmp_path: Path, monkeypatch) -> None:
    module = _helper()
    slot1, slot2 = _lease(tmp_path), _slot(tmp_path, "lease2")
    _legacy_lease(slot1, "medium", "slot1", exclusive_class="rust-lib")
    blocked = [_seed_main_ticket(tmp_path, n, "medium", exclusive_class="rust-lib")
               for n in range(1, 6)]
    large = _seed_main_ticket(tmp_path, 6, "large")

    def sleep(_):
        pytest.fail("slot 2 sat idle behind the class-blocked waiters and the non-head large")

    _patch_lease_clock(module, monkeypatch, sleep, monotonic=lambda: 0)
    # run() owns these handlers in production; keep pytest's handlers here.
    monkeypatch.setattr(module.signal, "signal", lambda *args: None)
    for name, value in _env(tmp_path, MIMIR_HEAVY_TIER="medium", MIMIR_HEAVY_EXCLUSIVE_CLASS="",
                            MIMIR_HEAVY_MAIN_SLOTS="2", MIMIR_HEAVY_REPORT_FD="").items():
        monkeypatch.setenv(name, value)
    payload = ("from pathlib import Path; "
               f"assert Path({str(slot1)!r}).is_dir() and Path({str(slot2)!r}).is_dir()")
    assert module.run([sys.executable, "-c", payload]) == 0
    assert _tickets(_slot(tmp_path, "queue")) == [*blocked, large]
    metric = json.loads(_slot(tmp_path, "metrics").read_text())
    assert metric["backfill"] == [ticket.name for ticket in [*blocked, large]]


@pytest.mark.parametrize("head_metadata", [{"main_slots": 2}, {}], ids=["two-slot", "legacy"])
def test_mixed_slots_backfill_respects_each_waiters_capacity(
    tmp_path: Path, monkeypatch, head_metadata: dict[str, int],
) -> None:
    module = _helper()
    slot1, slot2, slot3 = _lease(tmp_path), _slot(tmp_path, "lease2"), _slot(tmp_path, "lease3")
    _legacy_lease(slot1, "medium", "slot1")
    _legacy_lease(slot2, "medium", "slot2")
    head = _seed_main_ticket(tmp_path, 1, "medium", **head_metadata)

    def two_slot_waits():
        assert not slot3.exists()
        raise module.Interrupted(signal.SIGTERM)

    with pytest.raises(module.Interrupted):
        with _admit_main(module, tmp_path, monkeypatch, "medium", on_wait=two_slot_waits):
            pytest.fail("a two-slot follower ran without a free slot in its range")

    with _admit_main(module, tmp_path, monkeypatch, "medium", slots=3) as medium:
        assert list(medium.held) == [slot3]
        assert medium.backfill == [head.name]
        assert _tickets(head.parent) == [head]
        assert json.loads((slot3 / "owner").read_text())["main_slots"] == 3


def test_mixed_slots_recheck_counts_reserved_slot_for_earlier_waiters(tmp_path: Path, monkeypatch) -> None:
    module = _helper()
    slot1, slot2, slot3 = _lease(tmp_path), _slot(tmp_path, "lease2"), _slot(tmp_path, "lease3")
    _legacy_lease(slot1, "medium", "slot1", exclusive_class="rust-lib")
    _legacy_lease(slot2, "medium", "slot2")
    head = _seed_main_ticket(tmp_path, 1, "medium", main_slots=2)
    earlier = _seed_main_ticket(tmp_path, 2, "medium", main_slots=3, exclusive_class="rust-lib")
    try_take = module.Lease.try_take
    class_freed = False

    def take(lease):
        nonlocal class_freed
        fd = try_take(lease)
        if fd is not None and lease.path == slot3 and not class_freed:
            # The prior class holder finishes, but slot 1 is occupied again.
            shutil.rmtree(slot1)
            _legacy_lease(slot1, "medium", "slot1")
            class_freed = True
        return fd

    def earlier_runs():
        assert class_freed and not slot3.exists()
        with monkeypatch.context() as patch:
            patch.setattr(module.Queue, "enqueue",
                          lambda _: (earlier, os.open(earlier, module._DIRECTORY_FLAGS)))
            with _admit_main(module, tmp_path, monkeypatch, "medium", slots=3,
                             exclusive_class="rust-lib") as medium:
                assert list(medium.held) == [slot3]
                assert medium.backfill == [head.name]

    monkeypatch.setattr(module.Lease, "try_take", take)
    with _admit_main(module, tmp_path, monkeypatch, "medium", slots=3, on_wait=earlier_runs) as later:
        assert list(later.held) == [slot3]
        assert _tickets(head.parent) == [head]


def test_mixed_slots_recheck_releases_higher_slot_when_large_takes_lower_slots(
    tmp_path: Path, monkeypatch,
) -> None:
    module = _helper()
    slot1, slot2, slot3 = _lease(tmp_path), _slot(tmp_path, "lease2"), _slot(tmp_path, "lease3")
    _legacy_lease(slot1, "medium", "slot1", exclusive_class="rust-lib")
    _legacy_lease(slot2, "medium", "slot2")
    head = _seed_main_ticket(tmp_path, 1, "medium", exclusive_class="rust-lib")
    large_ticket = _seed_main_ticket(tmp_path, 2, "large")
    try_take = module.Lease.try_take
    large_context = ExitStack()
    large_acquired = False

    def take(lease):
        nonlocal large_acquired
        if lease.path == slot3 and not large_acquired:
            # The medium just saw both lower slots held by mediums. Let the
            # running mediums and formerly blocked head finish before it claims slot 3.
            for path in (slot1, slot2, head):
                shutil.rmtree(path)
            with monkeypatch.context() as patch:
                patch.setattr(module.Queue, "enqueue",
                              lambda _: (large_ticket, os.open(large_ticket, module._DIRECTORY_FLAGS)))
                large = large_context.enter_context(_admit_main(module, tmp_path, monkeypatch, "large"))
                large_acquired = True
            assert set(large.held) == {slot1, slot2}
            assert not large_ticket.exists()
        return try_take(lease)

    def wait_for_large():
        assert large_acquired and not slot3.exists()
        assert _published_tier(slot1) == _published_tier(slot2) == "large"
        ticket, = _tickets(head.parent)
        assert json.loads((ticket / "owner").read_text())["main_slots"] == 3
        raise module.Interrupted(signal.SIGTERM)

    monkeypatch.setattr(module.Lease, "try_take", take)
    with large_context:
        with pytest.raises(module.Interrupted):
            with _admit_main(module, tmp_path, monkeypatch, "medium", slots=3, on_wait=wait_for_large):
                pytest.fail("a three-slot medium ran beside an admitted two-slot large")


def test_head_large_captures_freed_slots_before_later_mediums(tmp_path: Path, monkeypatch) -> None:
    module = _helper()
    slot1, slot2 = _lease(tmp_path), _slot(tmp_path, "lease2")
    _legacy_lease(slot1, "medium", "slot1")
    _legacy_lease(slot2, "medium", "slot2")
    capture_reasons = []
    polls = 0

    def stop_follower():
        raise module.Interrupted(signal.SIGTERM)

    def poll_large():
        nonlocal polls
        polls += 1
        if polls == 1:
            # Neither running job was pre-empted. Slot 2 becomes free first.
            assert _published_tier(slot1) == _published_tier(slot2) == "medium"
            shutil.rmtree(slot2)
            return
        assert polls == 2 and _published_tier(slot2) == "large"
        ticket, = _tickets(_slot(tmp_path, "queue"))
        reason = ticket / "wait_reason"
        capture_reasons.append(reason.read_text().strip() if reason.exists() else None)
        shutil.rmtree(slot1)
        # Let the medium poll before the head large can capture this second slot.
        with pytest.raises(module.Interrupted):
            with _admit_main(module, tmp_path, monkeypatch, "medium", on_wait=stop_follower):
                pytest.fail("a later medium took a slot reserved for the head large")
        assert not slot1.exists() and _published_tier(slot2) == "large"

    with _admit_main(module, tmp_path, monkeypatch, "large", on_wait=poll_large) as large:
        assert set(large.held) == {slot1, slot2}
        assert capture_reasons == ["large_capturing:1/2"]
        with pytest.raises(module.Interrupted):
            with _admit_main(module, tmp_path, monkeypatch, "medium", on_wait=stop_follower):
                pytest.fail("a medium ran beside the admitted large")
    with _admit_main(module, tmp_path, monkeypatch, "medium") as medium:
        assert list(medium.held) == [slot1]


def test_backfill_passes_a_non_head_large_but_not_an_earlier_runnable_medium(tmp_path: Path, monkeypatch) -> None:
    module = _helper()
    _legacy_lease(_lease(tmp_path), "medium", "slot1", exclusive_class="rust-lib")
    blocked = _seed_main_ticket(tmp_path, 1, "medium", exclusive_class="rust-lib")
    large = _seed_main_ticket(tmp_path, 2, "large")
    slot2 = _slot(tmp_path, "lease2")

    def non_head_large_waits():
        assert not slot2.exists(), "a large captured a slot before it reached the head"
        raise module.Interrupted(signal.SIGTERM)

    with pytest.raises(module.Interrupted):
        with _admit_main(module, tmp_path, monkeypatch, "large", on_wait=non_head_large_waits):
            pytest.fail("a non-head large ran")
    earlier = _seed_main_ticket(tmp_path, 3, "medium", exclusive_class="rust-other")

    def earlier_runs():
        assert not slot2.exists()
        # Give the earlier medium its own already-published ticket.
        with monkeypatch.context() as patch:
            patch.setattr(module.Queue, "enqueue",
                          lambda _: (earlier, os.open(earlier, module._DIRECTORY_FLAGS)))
            with _admit_main(module, tmp_path, monkeypatch, "medium", exclusive_class="rust-other") as medium:
                assert list(medium.held) == [slot2]

    with _admit_main(module, tmp_path, monkeypatch, "medium", on_wait=earlier_runs) as medium:
        assert list(medium.held) == [slot2]
        assert _tickets(_slot(tmp_path, "queue")) == [blocked, large]


def test_exclusive_class_backfill_never_admits_a_same_class_waiter(tmp_path: Path, monkeypatch) -> None:
    module = _helper()
    _legacy_lease(_lease(tmp_path), "medium", "slot1", exclusive_class="rust-lib")
    slot2 = _slot(tmp_path, "lease2")

    def same_class_waits():
        assert not slot2.exists()
        blocked, = _tickets(_slot(tmp_path, "queue"))
        assert (blocked / "wait_reason").read_text().strip() == "exclusive_class:rust-lib"
        _seed_main_ticket(tmp_path, 2, "large")
        with _admit_main(module, tmp_path, monkeypatch, "medium", exclusive_class="rust-other") as medium:
            assert list(medium.held) == [slot2]
            assert blocked.is_dir()
        raise module.Interrupted(signal.SIGTERM)

    with pytest.raises(module.Interrupted):
        with _admit_main(module, tmp_path, monkeypatch, "medium",
                         exclusive_class="rust-lib", on_wait=same_class_waits):
            pytest.fail("a second rust-lib job acquired a slot while the class was held")


@pytest.mark.parametrize("later_tier", ["medium", "large"])
def test_head_large_starts_with_both_slots_free_even_if_a_later_waiter_polls_first(
    tmp_path: Path, monkeypatch, later_tier: str,
) -> None:
    module = _helper()
    slot1, slot2 = _lease(tmp_path), _slot(tmp_path, "lease2")
    try_take = module.Lease.try_take
    delayed = None

    def take(lease):
        nonlocal delayed
        if delayed is None and lease.path == slot1:
            # A delayed enqueuer publishes its earlier ticket between the
            # later job's queue check and slot claim.
            delayed = _seed_main_ticket(tmp_path, 0, "large")
        return try_take(lease)

    def head_runs():
        assert delayed is not None and not slot1.exists() and not slot2.exists()
        with monkeypatch.context() as patch:
            patch.setattr(module.Queue, "enqueue",
                          lambda _: (delayed, os.open(delayed, module._DIRECTORY_FLAGS)))
            with _admit_main(module, tmp_path, monkeypatch, "large") as large:
                assert set(large.held) == {slot1, slot2}

    monkeypatch.setattr(module.Lease, "try_take", take)
    with _admit_main(module, tmp_path, monkeypatch, later_tier, on_wait=head_runs) as later:
        assert set(later.held) == ({slot1} if later_tier == "medium" else {slot1, slot2})
        assert delayed is not None and not delayed.exists(), "later job ran before the head large"


@pytest.mark.parametrize("slot", ["lease", "lease3"])
def test_exclusive_class_recovers_stale_holder(tmp_path: Path, slot: str) -> None:
    stale = _slot(tmp_path, slot)
    stale.mkdir()
    (stale / "heartbeat").write_text("1\n")
    (stale / "owner").write_text(json.dumps({"tier": "medium", "exclusive_class": "rust-lib"}))
    result = _run(tmp_path, "true", MIMIR_HEAVY_EXCLUSIVE_CLASS="rust-lib",
                  MIMIR_HEAVY_STALE_SECONDS="0.3", MIMIR_HEAVY_LOCK_TIMEOUT="4")
    assert result.returncode == 0, result
    assert f"retired stale lease {stale}" in result.stderr
    assert not stale.exists()
    metric = json.loads(_slot(tmp_path, "metrics").read_text())
    assert metric["wait_reason"] == "exclusive_class:rust-lib"


@pytest.mark.parametrize("unlink_fails", [False, True])
def test_exclusive_class_clears_marker_when_only_slots_block(tmp_path: Path, monkeypatch, unlink_fails) -> None:
    module = _helper()
    base = str(tmp_path / "heavy.lock")
    leases = [module.Lease(_slot(tmp_path, slot), 600) for slot in ("lease", "lease2")]
    fds = [lease.try_take() for lease in leases]
    module._hold(fds[0], "medium", "slot1", exclusive_class="rust-lib")
    module._hold(fds[1], "medium", "slot2")
    queue = _slot(tmp_path, "queue")
    observed = []
    removals = 0

    def unlink(name, *args, **kwargs):
        nonlocal removals
        if name == "wait_reason":
            removals += 1
            if unlink_fails and removals == 1:
                raise PermissionError("transient marker removal failure")
        return os.unlink(name, *args, **kwargs)

    def sleep(_):
        ticket, = _tickets(queue)
        observed.append((ticket, json.loads((ticket / "owner").read_text())["token"]))
        assert observed[-1] == observed[0]
        marker = ticket / "wait_reason"
        if len(observed) <= 2:
            assert marker.read_text().strip() == "exclusive_class:rust-lib"
            if len(observed) == 1:
                return  # Keep the class blocked for another poll of this ticket.
            # Simulate a legacy participant taking the holder's slot as it frees.
            module._release(leases[0].path, fds[0])
            os.close(fds[0])
            fds[0] = leases[0].try_take()
            module._hold(fds[0], "medium", "slot1")
        elif unlink_fails and len(observed) == 3:
            assert removals == 1 and marker.exists()
        else:
            assert len(observed) == (4 if unlink_fails else 3) and not marker.exists()
            assert removals == (2 if unlink_fails else 1)
            module._release(leases[0].path, fds[0])
            os.close(fds[0])
            fds[0] = None

    monkeypatch.setattr(module, "os", SimpleNamespace(**{**vars(os), "unlink": unlink}))
    _patch_lease_clock(module, monkeypatch, sleep)
    held = module.Heartbeat()
    try:
        module._acquire(base, "medium", 600, 1, held, exclusive_class="rust-lib")
        assert len(observed) == (4 if unlink_fails else 3)
        assert held.wait_reason == "exclusive_class:rust-lib"
    finally:
        remaining = list(held.held.items())
        remaining.extend((lease.path, fd) for lease, fd in zip(leases, fds) if fd is not None)
        for path, fd in remaining:
            module._release(path, fd)
            os.close(fd)


@pytest.mark.parametrize("helper_path", [
    SCRIPT.with_suffix(".py"),
    SCRIPT.parent.parent / "mimir" / "heavy_run" / "heavy_run.py",
], ids=["script", "packaged"])
def test_exclusive_class_waiter_does_not_attempt_slots(
    tmp_path: Path, monkeypatch, helper_path: Path,
) -> None:
    module = _helper(helper_path)
    base = str(tmp_path / "heavy.lock")
    slot1, slot2 = _lease(tmp_path), _slot(tmp_path, "lease2")
    holder_fd = module.Lease(slot1, 600).try_take()
    assert holder_fd is not None
    module._hold(holder_fd, "medium", "slot1", exclusive_class="rust-lib")
    assert not slot2.exists()
    queue = _slot(tmp_path, "queue")
    blocked_attempts: list[Path] = []
    polls = 0
    try_take = module.Lease.try_take

    def take(lease):
        # A failed attempt can create and drop a slot before the next poll.
        if holder_fd is not None:
            blocked_attempts.append(lease.path)
        return try_take(lease)

    def sleep(_):
        nonlocal polls, holder_fd
        polls += 1
        assert polls <= 3, "waiter did not acquire the lease after the holder released it"
        ticket, = _tickets(queue)
        assert (ticket / "wait_reason").read_text().strip() == "exclusive_class:rust-lib"
        if polls == 3:
            module._release(slot1, holder_fd)
            os.close(holder_fd)
            holder_fd = None

    monkeypatch.setattr(module.Lease, "try_take", take)
    _patch_lease_clock(module, monkeypatch, sleep)
    held = module.Heartbeat()
    try:
        module._acquire(base, "medium", 600, 1, held, exclusive_class="rust-lib")
        assert polls == 3
        assert list(held.held) == [slot1]
        assert not blocked_attempts, f"slot takes attempted while class was held: {blocked_attempts}"
    finally:
        if holder_fd is not None:
            module._release(slot1, holder_fd)
            os.close(holder_fd)
        for path, fd in held.held.items():
            module._release(path, fd)
            os.close(fd)


@pytest.mark.parametrize("published", [False, True], ids=["initializing", "same-class"])
def test_exclusive_class_rechecks_other_slots_after_reserving(tmp_path: Path, monkeypatch, published: bool) -> None:
    module = _helper()
    base = str(tmp_path / "heavy.lock")
    slot1, slot2 = _lease(tmp_path), _slot(tmp_path, "lease2")
    try_take = module.Lease.try_take
    injected = False

    def take(lease):
        nonlocal injected
        fd = try_take(lease)
        if lease.path == slot1 and not injected:
            injected = True
            # The other job won a slot after the first class probe. Its
            # reservation is already visible when this job goes to publish.
            other = try_take(module.Lease(slot2, 600))
            if published:
                module._hold(other, "medium", "slot2", exclusive_class="rust-lib")
            os.close(other)
        return fd

    def sleep(_):
        assert not slot1.exists()
        shutil.rmtree(slot2)

    monkeypatch.setattr(module.Lease, "try_take", take)
    _patch_lease_clock(module, monkeypatch, sleep)
    held = module.Heartbeat()
    try:
        module._acquire(base, "medium", 600, 1, held, exclusive_class="rust-lib")
        assert list(held.held) == [slot1]
        assert not slot2.exists()
        assert held.wait_reason == ("exclusive_class:rust-lib" if published else None)
    finally:
        for path, fd in held.held.items():
            module._release(path, fd)
            os.close(fd)


def test_exclusive_class_bypass_rechecks_priority_after_reserving(tmp_path: Path, monkeypatch) -> None:
    module = _helper()
    base = str(tmp_path / "heavy.lock")
    queue = module.Queue(base, 600)
    earlier, earlier_fd = queue.enqueue()
    module._hold(earlier_fd, "medium", "ticket", exclusive_class="rust-lib")
    slot1 = _lease(tmp_path)
    holder_fd = module.Lease(slot1, 600).try_take()
    module._hold(holder_fd, "medium", "slot1", exclusive_class="rust-lib")
    try_take = module.Lease.try_take

    def take(lease):
        nonlocal holder_fd
        if lease.path == slot1 and holder_fd is not None:
            # The class clears between the bypass check and taking the same slot.
            module._release(slot1, holder_fd)
            os.close(holder_fd)
            holder_fd = None
        return try_take(lease)

    def sleep(_):
        assert not slot1.exists() and not _slot(tmp_path, "lease2").exists()
        module._release(earlier, earlier_fd)

    monkeypatch.setattr(module.Lease, "try_take", take)
    _patch_lease_clock(module, monkeypatch, sleep)
    held = module.Heartbeat()
    try:
        module._acquire(base, "medium", 600, 1, held)
        assert not earlier.exists() and holder_fd is None
    finally:
        os.close(earlier_fd)
        if holder_fd is not None:
            os.close(holder_fd)
        for path, fd in held.held.items():
            module._release(path, fd)
            os.close(fd)


def test_small_lane_ignores_exclusive_class(tmp_path: Path, start) -> None:
    tagged = {"MIMIR_HEAVY_EXCLUSIVE_CLASS": "rust-lib"}
    medium, medium_in, medium_go = _hold_job(start, tmp_path, "medium", **tagged)
    _wait(medium_in.exists)
    small = [_hold_job(start, tmp_path, f"small-{i}", MIMIR_HEAVY_TIER="small", **tagged) for i in range(2)]
    _wait(lambda: all(entered.exists() for _, entered, _ in small), seconds=5)
    for slot in ("small.lease", "small.lease2"):
        assert "exclusive_class" not in json.loads((_slot(tmp_path, slot) / "owner").read_text())
    for child, _, release in [(medium, medium_in, medium_go), *small]:
        release.touch()
        assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0


@pytest.mark.parametrize("value", ["Rust-lib", "-rust", "rust_lib", "rust\n", "x" * 33])
def test_exclusive_class_validation_fails_closed(tmp_path: Path, value: str) -> None:
    marker = tmp_path / "ran"
    result = _run(tmp_path, "touch", str(marker), MIMIR_HEAVY_EXCLUSIVE_CLASS=value)
    assert result.returncode != 0
    assert "cannot use configured lease: MIMIR_HEAVY_EXCLUSIVE_CLASS" in result.stderr
    assert not marker.exists() and not _slot(tmp_path, "queue").exists()


@pytest.mark.parametrize("value, extra", [
    ("x" * 32, {}),
    ("not valid", {"MIMIR_HEAVY_LOCK_FILE": ""}),
    ("not valid", {"MIMIR_HEAVY_LOCK_FILE": "", "MIMIR_HEAVY_TIER": "small"}),
])
def test_exclusive_class_validation_limits(tmp_path: Path, value: str, extra: dict) -> None:
    assert _run(tmp_path, "true", MIMIR_HEAVY_EXCLUSIVE_CLASS=value, **extra).returncode == 0


def test_exclusive_class_ignores_malformed_owner_metadata() -> None:
    module = _helper()
    assert module._medium_class({"tier": "medium", "exclusive_class": 1}) is None


def test_three_main_slots_run_three_mediums_and_a_fourth_waits(tmp_path: Path, start) -> None:
    jobs = [_hold_job(start, tmp_path, f"m{i}", MIMIR_HEAVY_TIER="medium", MIMIR_HEAVY_MAIN_SLOTS="3")
            for i in range(4)]
    _wait(lambda: sum(entered.exists() for _, entered, _ in jobs) == 3)
    assert _slot(tmp_path, "lease3").is_dir()
    time.sleep(0.5)
    assert sum(entered.exists() for _, entered, _ in jobs) == 3  # the fourth still queues
    next(release for _, entered, release in jobs if entered.exists()).touch()
    _wait(lambda: all(entered.exists() for _, entered, _ in jobs))
    for child, _, release in jobs:
        release.touch()
        assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0


def test_two_slot_large_job_waits_for_a_third_slot_it_does_not_know(tmp_path: Path, start) -> None:
    """Mixed slot counts during a rollout must still give a large job the machine."""
    mediums = [_hold_job(start, tmp_path, f"m{i}", MIMIR_HEAVY_TIER="medium", MIMIR_HEAVY_MAIN_SLOTS="3")
               for i in range(3)]
    _wait(lambda: all(entered.exists() for _, entered, _ in mediums))
    slot3_pid = str(_slot_owner_pid(tmp_path, "lease3"))
    in_slot3 = [job for job in mediums if job[1].read_text() == slot3_pid]
    assert len(in_slot3) == 1
    large, large_in, large_go = _hold_job(start, tmp_path, "large", MIMIR_HEAVY_TIER="large")  # 2 slots
    for child, _, release in mediums:
        if (child, _, release) not in in_slot3:
            release.touch()
            assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    # The large job now holds slots 1 and 2 but must wait for slot 3 to drain.
    _wait(lambda: _slot(tmp_path, "lease2").is_dir() and _published_tier(_lease(tmp_path)) == "large")
    time.sleep(0.5)
    assert not large_in.exists(), "a 2-slot large job started beside a slot-3 medium"
    in_slot3[0][2].touch()
    assert in_slot3[0][0].wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    _wait(large_in.exists)
    large_go.touch()
    assert large.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0


def test_large_job_ages_out_a_dead_higher_slot_holder(tmp_path: Path) -> None:
    """A 2-slot large job waiting for slot 3 must still break a dead holder there.

    The slot-3 holder cannot use the immediate dead-owner path (a held slot, from
    an older record without a pid namespace), so only the heartbeat window can free
    it. The waiter must keep one probe per slot across polls; a fresh probe every
    round would see the slot for the first time forever (mimirbot review of #479).
    """
    slot3 = _slot(tmp_path, "lease3")
    slot3.mkdir()
    (slot3 / "owner").write_text(json.dumps({"tier": "medium", "role": "slot3"}))
    (slot3 / "heartbeat").write_text("1\n")  # never advances: its helper is gone
    ran = tmp_path / "ran"
    result = _run(tmp_path, "touch", str(ran), MIMIR_HEAVY_TIER="large",
                  MIMIR_HEAVY_STALE_SECONDS="1", MIMIR_HEAVY_LOCK_TIMEOUT="15")
    assert result.returncode == 0, result
    assert ran.exists() and not slot3.exists()


def test_medium_never_takes_a_higher_slot_beside_a_large_job(tmp_path: Path, start) -> None:
    large, large_in, large_go = _hold_job(start, tmp_path, "large", MIMIR_HEAVY_TIER="large")  # 2 slots
    _wait(large_in.exists)
    medium, medium_in, medium_go = _hold_job(start, tmp_path, "medium", MIMIR_HEAVY_TIER="medium",
                                             MIMIR_HEAVY_MAIN_SLOTS="3")
    time.sleep(1.0)
    assert not medium_in.exists() and not _slot(tmp_path, "lease3").exists()
    large_go.touch()
    assert large.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    _wait(medium_in.exists)
    medium_go.touch()
    assert medium.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0


@pytest.mark.parametrize("value", ["1", "9", "three", "-2"])
def test_main_slot_count_is_validated(tmp_path: Path, value: str) -> None:
    result = _run(tmp_path, "true", MIMIR_HEAVY_MAIN_SLOTS=value)
    assert result.returncode != 0
    assert "MIMIR_HEAVY_MAIN_SLOTS must be an integer from 2 to 8" in result.stderr


def test_large_job_reserving_only_a_higher_slot_still_promotes_new_small_jobs(
        tmp_path: Path, start) -> None:
    # Slots 1 and 2 are busy, so the waiting large job at the head reserves slot 3 first.
    mediums = [_hold_job(start, tmp_path, f"m{i}", MIMIR_HEAVY_TIER="medium", MIMIR_HEAVY_MAIN_SLOTS="3")
               for i in range(2)]
    _wait(lambda: all(entered.exists() for _, entered, _ in mediums))
    large, large_in, large_go = _hold_job(start, tmp_path, "large", MIMIR_HEAVY_TIER="large",
                                          MIMIR_HEAVY_MAIN_SLOTS="3")
    _wait(lambda: _published_tier(_slot(tmp_path, "lease3")) == "large")
    late = start("true", MIMIR_HEAVY_TIER="small", MIMIR_HEAVY_MAIN_SLOTS="3",
                 MIMIR_HEAVY_EXCLUSIVE_CLASS="rust-lib")
    _wait(lambda: len(_tickets(_slot(tmp_path, "queue"))) == 2)  # promoted into the main FIFO
    ticket = _tickets(_slot(tmp_path, "queue"))[1] / "owner"
    _wait(ticket.exists)
    assert "exclusive_class" not in json.loads(ticket.read_text())
    for child, _, release in mediums:
        release.touch()
        assert child.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    _wait(large_in.exists)
    large_go.touch()
    assert large.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
    assert late.wait(timeout=SUBPROCESS_HANG_GUARD_SECONDS) == 0
