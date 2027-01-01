"""Portable directory lease implementation; public entry point is heavy_run.sh.

The main pool (v2, 2026-11-21) has two slots.

* ``MIMIR_HEAVY_TIER=medium`` (the default, 2026-12-15) holds ONE slot. With
  ``MIMIR_HEAVY_MAIN_SLOTS`` (default 2, up to 8) medium jobs can run at once. Use it for verification, builds and tests whose
  timing is not being measured.
* ``MIMIR_HEAVY_TIER=large`` holds all main slots, then waits for running small
  jobs to finish. Use it for timing and benchmark runs that need a quiet machine.
* ``MIMIR_HEAVY_TIER=small`` has its own ``<file>.small.lease*`` slots and
  ``<file>.small.queue/``. Older helpers only look at the main-pool names. While a
  large job holds or reserves a main slot (a published owner record says so), a
  new small job queues in the main FIFO as medium instead, so it never runs beside
  the large job. It keeps the small execution profile (nice +10, tool limits, the
  Linux CPU quota where available) and loses only the small lane and its cap.
  Worklink's controller-owned holders stay in the small FIFO during a large job
  and register every memory-eligible waiter's priority against later large
  arrivals. The job service enforces the payload cap, and the relay limits the
  holder's lifetime.

Slots are the lease directories ``<file>.lease`` (slot 1, the v1 name) and
``<file>.lease2`` (slot 2). Tickets and slots use atomic mkdir, an owner token
for identity, a heartbeat counter for staleness, and per-generation breaker
claims. Device/inode numbers and filesystem timestamps are not portable.

``MIMIR_HEAVY_STALE_SECONDS`` (default 600) sets the unchanged-counter window.
The window is at least three heartbeat intervals, including the owner's interval
when advertised. Set it above expected heartbeat visibility delays and suspends.
A queue ticket whose owner record names this host, boot and pid namespace, and
whose pid no longer exists, is broken at once instead (2026-12-15): a waiter
killed while queued, e.g. a cancelled CI job, otherwise stalled the FIFO for the
whole window once its ticket reached the head. Held slots always keep the window:
a slot's payload runs in its own session and can outlive a killed helper. Owners elsewhere (other hosts or
containers), older owner records and pids we may not signal keep the window.
Older or unreadable owner records get the same counter grace period. Older
observers still use their original stale policy; update all participants to get
the new protection on every host.

Compatibility: a v1 helper knows only slot 1 and writes no ``tier`` in its owner
file. A slot-1 holder whose tier is missing or unreadable counts as large, and a
medium job may take slot 2 only while slot 1 is held by a medium job, so a v2
medium never starts beside a v1 holder. The reverse is NOT guaranteed: when the
slot-1 medium of a medium pair exits first, a waiting v1 helper (which never
looks at slot 2 or the queue) can take slot 1 and run beside the slot-2
medium. v2 large jobs are not affected; they wait for both slots. Use the
medium tier only once every participant on the lease runs this helper.

Each waiter takes a FIFO ticket in ``<file>.queue/``. A medium job can opt into
``MIMIR_HEAVY_EXCLUSIVE_CLASS``: jobs with the same class cannot share the main
pool. The guarantee requires class-aware helpers. A runnable medium can
backfill past mediums with a held class or no usable slot, and past non-head
large tickets; those tickets keep their positions. A large job cannot bypass
another ticket. At the head it cannot be passed: it captures slots as they free
and waits for the rest.
Ticket order is best-effort arrival order (see ``Queue``): a delayed enqueuer
can land ahead of an earlier waiter, and a waiter that loses the head gives
back any reserved slot, so the lease can be reordered but never wedged.

Keep this helper compatible with Python 3.9. heavy_run.sh launches it with
whatever ``python3`` is on PATH, and a non-interactive shell (ssh, cron) on
macOS gets the system ``/usr/bin/python3``, which is 3.9. A 3.10+ call that
fails mid-release leaves the lease held until stale-breaking clears it.
"""
from __future__ import annotations

from functools import lru_cache, partial
import errno
import json
import math
import os
import re
from pathlib import Path
import shlex
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
from typing import Callable, Iterator, Mapping
import uuid


_pending_signal: int | None = None

TIERS = ("medium", "large")
EXCLUSIVE_CLASS_ENV = "MIMIR_HEAVY_EXCLUSIVE_CLASS"
SMALL_CAP_EXIT = 125
SMALL_NICE = 10
_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_HOST_MEMORY_SOURCE = "macos-memory-pressure"
_HOST_MEMORY_MAX_AGE = 60
_HOST_MEMORY_REFRESH_S = 5
_HOST_MEMORY_MAX_BYTES = 1024
_MEMORY_WAIT_REASON = "host_memory"


class Interrupted(Exception):
    def __init__(self, signum: int):
        self.signum = signum


def _interrupt(signum: int, _frame: object) -> None:
    # Defer until ownership bookkeeping is complete: never interrupt
    # mkdir->open or Popen->child assignment.
    global _pending_signal
    _pending_signal = signum


def _check_signal() -> None:
    if _pending_signal is not None:
        raise Interrupted(_pending_signal)


def _positive_seconds(name: str, raw: str) -> float:
    try:
        value = float(raw)
    except ValueError:
        raise ValueError(f"{name} must be finite and positive") from None
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be finite and positive")
    return value


def _seconds(name: str, default: str) -> float:
    return _positive_seconds(name, os.environ.get(name, default))


def small_run_limit(environ: Mapping[str, str] | None = None) -> float:
    environ = os.environ if environ is None else environ
    name = "MIMIR_HEAVY_SMALL_MAX_S"
    return _positive_seconds(name, environ.get(name, "") or "900")


def small_slots(environ: Mapping[str, str]) -> int:
    name = "MIMIR_HEAVY_SMALL_SLOTS"
    try:
        slots = int(environ.get(name, "") or "2")
    except ValueError:
        slots = 0
    if slots < 1:
        raise ValueError(f"{name} must be a positive integer")
    return slots


def small_memory_minimum(environ: Mapping[str, str]) -> int:
    name = "MIMIR_HEAVY_SMALL_MIN_FREE_GIB"
    try:
        minimum = int(environ.get(name, "0") or "0")
    except ValueError:
        minimum = -1
    if minimum < 0:
        raise ValueError(f"{name} must be a nonnegative integer")
    return minimum


def validate_exclusive_class(value: str) -> str:
    """Validate a configured token without echoing an invalid value."""
    if not isinstance(value, str) or (value and re.fullmatch(r"[a-z0-9][a-z0-9-]{0,31}", value) is None):
        raise ValueError(f"{EXCLUSIVE_CLASS_ENV} must be empty or match [a-z0-9][a-z0-9-]{{0,31}}")
    return value


def _read_owner(fd: int) -> dict:
    try:
        record = json.loads(_read(fd, "owner") or "null")
    except (ValueError, RecursionError):
        return {}
    return record if isinstance(record, dict) else {}


def _identity(fd: int, owner: dict) -> str:
    generation_id = owner.get("token")
    if isinstance(generation_id, str) and generation_id:
        return "owner:" + generation_id
    # An old or initializing owner may have the same record and counter as
    # the previous generation. Give it a unique identity and its own window.
    # A symlink publishes the fallback token atomically at a fixed name;
    # its content is read with readlink and the link is never followed.
    try:
        generation_id = os.readlink("generation", dir_fd=fd)
    except FileNotFoundError:
        generation_id = uuid.uuid4().hex
        try:
            os.symlink(generation_id, "generation", dir_fd=fd)
        except FileExistsError:
            generation_id = os.readlink("generation", dir_fd=fd)
    return "legacy:" + generation_id


def _is_current(path: Path, identity: str) -> bool:
    try:
        fd = os.open(path, _DIRECTORY_FLAGS)
        try:
            return _identity(fd, _read_owner(fd)) == identity
        finally:
            os.close(fd)
    except FileNotFoundError:
        return False


def _write(fd: int, name: str, value: str) -> None:
    # Relative to the held generation, never accidentally update a newer lease.
    # Waiters running as other identities read the counter: 0644 whatever the umask.
    with open(os.open(name + ".tmp", os.O_WRONLY | os.O_CREAT | os.O_TRUNC,
                      0o644, dir_fd=fd), "w") as out:
        os.fchmod(out.fileno(), 0o644)
        out.write(value)
    os.rename(name + ".tmp", name, src_dir_fd=fd, dst_dir_fd=fd)


def _read(fd: int, name: str) -> str | None:
    try:
        with open(os.open(name, os.O_RDONLY, dir_fd=fd),
                  encoding="utf-8", errors="surrogateescape") as source:
            return source.read()
    except FileNotFoundError:
        return None


def _read_regular_file(path: str | Path, limit: int, *, dir_fd: int | None = None) -> bytes | None:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            return None
        with os.fdopen(fd, "rb", closefd=False) as source:
            return source.read(limit)
    finally:
        os.close(fd)


def _observation(fd: int, owner: dict) -> tuple[str, str | None]:
    return _identity(fd, owner), _read(fd, "heartbeat")


def _counter(heartbeat: str | None) -> int | None:
    try:
        return int(heartbeat) if heartbeat is not None else None
    except ValueError:
        return None


def _cleanup_warning(path: Path, exc: OSError) -> None:
    # Repr escapes control characters in configured paths; don't print arbitrary
    # exception text (which can also contain paths or embedded newlines).
    print(f"heavy_run: retired lease cleanup deferred for {str(path)!r} "
          f"(errno={exc.errno})", file=sys.stderr, flush=True)


def _remove_retired(retired: Path) -> None:
    try:
        shutil.rmtree(retired)
    except FileNotFoundError:
        pass  # Another sweeper already removed it.
    except OSError as exc:
        # A losing waiter can still mkdir through its old generation fd while
        # rmtree runs. The rename already settled ownership; deletion is only
        # housekeeping. Try once, then leave it for a later acquisition/release.
        _cleanup_warning(retired, exc)


def _sweep_retired(path: Path) -> None:
    prefix = path.name + ".retired-"
    try:
        with os.scandir(path.parent) as entries:
            for entry in entries:
                # Literal prefix, not a glob: configured names can contain glob
                # metacharacters. Never sweep the live lease or follow symlinks.
                if entry.name.startswith(prefix) and entry.is_dir(follow_symlinks=False):
                    _remove_retired(Path(entry.path))
    except OSError as exc:
        _cleanup_warning(path.parent, exc)


def _retire(path: Path) -> None:
    retired = path.with_name(path.name + ".retired-" + uuid.uuid4().hex)
    path.rename(retired)
    _remove_retired(retired)


def _unclaim(fd: int) -> None:
    try:
        os.rmdir("breaking", dir_fd=fd)
    except FileNotFoundError:
        pass  # Retired-generation cleanup is already in progress.


def _break_stale(path: Path, fd: int, observed: tuple[str, str | None]) -> bool:
    # Claim in the observed generation using the same name as older helpers.
    try:
        os.mkdir("breaking", dir_fd=fd)
    except (FileExistsError, FileNotFoundError):
        return False
    if not _is_current(path, observed[0]) or _read(fd, "heartbeat") != observed[1]:
        _unclaim(fd)
        return False
    try:
        _retire(path)
    except FileNotFoundError:
        _unclaim(fd)
        return False
    print(f"heavy_run: retired stale lease {path}", file=sys.stderr, flush=True)
    return True


def _release(path: Path, fd: int) -> None:
    _sweep_retired(path)
    try:
        identity = _identity(fd, _read_owner(fd))
    except FileNotFoundError:
        return  # Retired, with its owner and fallback token already removed.
    # Release and stale breaking arbitrate on the SAME generation. Otherwise a
    # resuming holder can release/reacquire between a breaker's check and rename.
    while _is_current(path, identity):
        try:
            os.mkdir("breaking", dir_fd=fd)
        except FileExistsError:
            time.sleep(0.01)
            continue
        except FileNotFoundError:
            return
        if _is_current(path, identity):
            _retire(path)
        else:
            _unclaim(fd)
        return


def _publish_generation(path: Path) -> None:
    """Create the generation already open to every participant identity.

    Participants are different uids (host user, mimir, worklink) without a
    shared group: a waiter must open the generation and a stale waiter must
    create its breaker claim inside it. A mode fixed after mkdir would expose a
    umask-restricted directory to concurrent waiters, so create it 0777 under a
    zero umask. This helper is single-threaded and its command has not started,
    so the temporary umask is observable by nothing else.
    """
    previous = os.umask(0)
    try:
        os.mkdir(path, 0o777)
    finally:
        os.umask(previous)


def _stale_window(stale: float, owner: dict) -> float:
    try:
        interval = float(owner.get("heartbeat_interval", 0))
    except (ValueError, TypeError, OverflowError):
        return stale
    window = 3 * interval
    return max(stale, window) if math.isfinite(window) else stale


class Lease:
    """One lease directory: non-blocking take, stale tracking, holder inspection."""

    def __init__(self, path: Path, stale: float):
        self.path = path
        self.stale = stale
        self._previous: tuple[str, int | None] | None = None
        self._unchanged_since = time.monotonic()
        self._window = stale

    def try_take(self) -> int | None:
        """Return an fd for a freshly created generation, or None if held."""
        try:
            _publish_generation(self.path)
        except FileExistsError:
            pass
        else:
            return os.open(self.path, _DIRECTORY_FLAGS)
        self.probe_stale()
        return None

    def probe_stale(self) -> None:
        """Observe a generation without trying to take it."""
        try:
            fd = os.open(self.path, _DIRECTORY_FLAGS)
        except FileNotFoundError:
            self._previous = None
            return
        try:
            owner = _read_owner(fd)
            observation = _observation(fd, owner)
            if owner.get("role") == "ticket" and _owner_process_gone(owner):
                # A provably dead waiter's ticket on this host: no need to wait out
                # the heartbeat window (a killed waiter used to stall the FIFO 10+ min).
                # Held slots keep the window: the payload runs in its own session and
                # can outlive a SIGKILLed helper, so helper death alone does not prove
                # the slot's workload has stopped.
                if _break_stale(self.path, fd, observation):
                    self._previous = None
                return
            identity, heartbeat = observation
            counter = _counter(heartbeat)
            now = time.monotonic()
            previous = self._previous
            if previous is None or identity != previous[0]:
                # Missing owner/heartbeat can mean mkdir won but has not yet
                # published its files. Start a full observation window anyway.
                self._window = _stale_window(self.stale, owner)
            elif counter is None or (previous[1] is not None and counter <= previous[1]):
                # A lagging view can also read backwards. Only progress
                # beyond the highest observed counter restarts the window.
                if now - self._unchanged_since >= self._window:
                    if _break_stale(self.path, fd, observation):
                        self._previous = None
                return
            self._previous = identity, counter
            self._unchanged_since = now
        except FileNotFoundError:
            self._previous = None  # The generation was retired during observation.
        finally:
            os.close(fd)

    def owner(self) -> dict | None:
        """None if absent; an empty dict if the record is unpublished or malformed."""
        try:
            fd = os.open(self.path, _DIRECTORY_FLAGS)
        except FileNotFoundError:
            return None
        try:
            return _read_owner(fd)
        finally:
            os.close(fd)

    def waiting_for_memory(self) -> bool:
        # Accept exactly the marker, optionally followed by one newline.
        marker = _MEMORY_WAIT_REASON.encode()
        try:
            fd = os.open(self.path, _DIRECTORY_FLAGS)
            try:
                reason = _read_regular_file("wait_reason", len(marker) + 2, dir_fd=fd)
                return reason in (marker, marker + b"\n")
            finally:
                os.close(fd)
        except OSError:
            return False

    def holder_tier(self) -> str | None:
        """None if free; the holder's tier if held. Unknown counts as large."""
        owner = self.owner()
        if owner is None:
            return None
        tier = owner.get("tier")
        return tier if tier in TIERS else "large"

    def published_tier(self) -> str | None:
        """The holder's tier once its owner record is published; None if free or not yet.

        ``try_take`` creates the slot before ``_hold`` publishes the owner, so a slot
        with no owner record is initializing, not a confirmed large holder. A
        published record without a known tier is a legacy whole-machine lease and
        counts as large.
        """
        owner = self.owner()
        if not owner:
            return None
        tier = owner.get("tier")
        return tier if tier in TIERS else "large"


@lru_cache(maxsize=1)
def _boot_id() -> str | None:
    try:
        if sys.platform == "darwin":
            return subprocess.check_output(
                ["/usr/sbin/sysctl", "-n", "kern.bootsessionuuid"],
                text=True, stderr=subprocess.DEVNULL, timeout=1,
            ).strip() or None
        return Path("/proc/sys/kernel/random/boot_id").read_text().strip() or None
    except (OSError, subprocess.SubprocessError):
        # The owner token is unique even without a boot ID; without one, a dead
        # owner is only detected by the ordinary stale window.
        return None


@lru_cache(maxsize=1)
def _pid_namespace() -> str | None:
    """Which pid space this helper's pids belong to.

    Containers in one VM share its boot ID but not their pids, so the boot ID
    alone cannot say that a recorded pid is comparable with ours. macOS has one
    pid space per boot.
    """
    if sys.platform == "darwin":
        return "darwin"
    try:
        return os.readlink("/proc/self/ns/pid")
    except OSError:
        return None


def _owner_process_gone(owner: dict) -> bool:
    """True only when the owner's process provably no longer exists.

    That needs the owner record to name this host, this boot and this pid
    namespace (recorded since 2026-12-15; older records never qualify), and the
    pid to be absent (ESRCH). A process we may not signal (another uid's) counts
    as alive. Pid reuse can only make a dead owner look alive, never the reverse,
    so anything uncertain stays with the ordinary heartbeat stale window.
    """
    pid = owner.get("pid")
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 1:
        return False
    namespace, boot = _pid_namespace(), _boot_id()
    if namespace is None or boot is None:
        return False
    if (owner.get("pid_namespace") != namespace or owner.get("boot_id") != boot
            or owner.get("host") != socket.gethostname()):
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except (OSError, OverflowError):
        # A pid we may not signal, or one outside the platform's pid_t range (a
        # malformed record): inconclusive, so it keeps the heartbeat window.
        return False
    return False


_LABEL_SAFE = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 ._:/#@+=,()-"
)
_LABEL_MAX = 120


def _owner_label() -> str | None:
    """An optional, display-only owner label from MIMIR_HEAVY_LABEL.

    Every participant reads the queue (operators list it to see who holds or waits),
    but several share one host and uid (e.g. one runner user serving several
    repositories), so host and pid alone cannot say which project a ticket is for.
    The value may come from CI, so it is reduced to a safe character set and capped;
    it never influences ordering, staleness or ownership.
    """
    return _display(os.environ.get("MIMIR_HEAVY_LABEL", ""))


def _display(raw: str) -> str | None:
    text = "".join(ch if ch in _LABEL_SAFE else "?" for ch in raw)[:_LABEL_MAX].strip()
    return text or None


def _command_summary(command: list[str]) -> str | None:
    """The launched program's name only, for the metrics log. Never any argument.

    The metrics file is shared and world-readable, and credentials can travel in any
    argument, so only the final path component of ``command[0]`` (what is passed to
    ``Popen``) is recorded. Wrappers are reported as themselves (``env``, ``sh``):
    parsing their options to find the "real" program would guess wrong for some
    option, so attribution beyond the program name is ``MIMIR_HEAVY_LABEL``'s job.
    """
    if not command:
        return None
    return _display(os.path.basename(command[0].rstrip("/")) or command[0])


def _hold(fd: int, tier: str, role: str, interval: float = 1, *,
          exclusive_class: str | None = None, main_slots: int | None = None,
          small_memory_min_gib: int | None = None) -> None:
    owner = {
        "token": uuid.uuid4().hex, "boot_id": _boot_id(),
        "host": socket.gethostname(), "pid": os.getpid(), "pid_namespace": _pid_namespace(),
        "start_time": time.time(),
        "timeout": os.environ.get("MIMIR_HEAVY_LOCK_TIMEOUT", "7200"),
        "tier": tier, "role": role, "heartbeat_interval": interval,
    }
    label = _owner_label()
    if label is not None:
        owner["label"] = label
    if exclusive_class is not None:
        owner["exclusive_class"] = exclusive_class
    if main_slots is not None:
        owner["main_slots"] = main_slots
    if small_memory_min_gib is not None:
        owner["small_memory_min_gib"] = small_memory_min_gib
    _write(fd, "owner", json.dumps(owner) + "\n")
    _write(fd, "heartbeat", "0\n")


def _medium_class(owner: dict) -> str | None:
    value = owner.get("exclusive_class")
    if owner.get("tier") == "medium" and isinstance(value, str) and value:
        return value
    return None


def _ticket_wait_reason(fd: int, reason: str | None) -> bool:
    try:
        if reason is None:
            os.unlink("wait_reason", dir_fd=fd)
        else:
            _write(fd, "wait_reason", reason + "\n")
    except FileNotFoundError:
        return reason is None  # An already absent marker is cleared.
    except OSError:
        return False  # Advisory; retry on the next poll without blocking admission.
    return True


class Heartbeat:
    def __init__(self) -> None:
        self.held: dict[Path, int] = {}
        self.counter = 0
        self.wait_reason: str | None = None
        self.backfill: list[str] = []
        self.fast_until: float | None = None

    def beat(self) -> None:
        self.counter += 1
        for fd in self.held.values():
            _write(fd, "heartbeat", f"{self.counter}\n")


def _waiting_rounds(interval: float, hb: Heartbeat) -> Iterator[None]:
    """Poll immediately, then back off without delaying heartbeats.

    The delay counts from the start of a poll, so a slow scan doesn't postpone the
    next one. A later wait of the same run doesn't start a new fast phase.
    """
    started = time.monotonic()
    if hb.fast_until is None:
        hb.fast_until = started + 2.0
    next_poll = started
    next_beat = started + interval
    while True:
        _check_signal()
        now = time.monotonic()
        if now >= next_beat:
            hb.beat()
            next_beat = time.monotonic() + interval
        if now >= next_poll:
            yield
            poll_delay = 0.1 if now < hb.fast_until else 1.0
            # Always pause between scans, also when one takes longer than the delay.
            next_poll = max(now + min(interval, poll_delay),
                            time.monotonic() + min(interval, 0.1))
        # Waking for a heartbeat alone does not need a queue or lease scan.
        wake_at = min(next_poll, next_beat)
        time.sleep(max(0.0, wake_at - time.monotonic()))


class Queue:
    """FIFO tickets (owner design, 2026-11-21).

    Each waiter creates a ticket directory ``<file>.queue/<n>`` (atomic mkdir,
    n = highest waiting ticket + 1) and heartbeats it like a lease. A job drops
    its ticket once it holds the slots it needs. A ticket whose heartbeat
    stops goes stale and is broken exactly like a lease. Medium waiters can
    backfill past blocked mediums and non-head large tickets.

    Numbering comes from a directory snapshot, so it is best-effort order, not
    a reservation: an enqueuer delayed between the snapshot and its mkdir can
    publish a number below a job that is already waiting. Safety does not rest
    on the order. A job that is not the head never keeps a reserved slot, so
    two waiting large jobs can never hold one slot each.
    """

    def __init__(self, base: str, stale: float):
        self.dir = Path(base + ".queue").absolute()
        self.stale = stale
        self._ahead: dict[Path, Lease] = {}

    def _ensure_dir(self) -> None:
        try:
            _publish_generation(self.dir)
        except FileExistsError:
            pass

    def _waiting(self) -> list[str]:
        try:
            return sorted(n for n in os.listdir(self.dir) if n.isdigit())
        except FileNotFoundError:
            return []

    def enqueue(self) -> tuple[Path, int]:
        self._ensure_dir()
        try:  # Housekeeping: remove broken (retired) tickets.
            for name in os.listdir(self.dir):
                if ".retired-" in name:
                    _remove_retired(self.dir / name)
        except OSError as exc:
            _cleanup_warning(self.dir, exc)
        while True:
            _check_signal()
            waiting = self._waiting()
            n = (int(waiting[-1]) + 1) if waiting else 1
            path = self.dir / f"{n:012d}"
            try:
                _publish_generation(path)
            except FileExistsError:
                continue  # Lost the race for that number: take the next one.
            except FileNotFoundError:
                self._ensure_dir()
                continue
            return path, os.open(path, _DIRECTORY_FLAGS)

    def at_head(self, mine: Path) -> bool:
        """True when no live ticket is ahead of ours. Breaks stale ones."""
        return self.turn(mine) is not None

    def _preceding(self, mine: Path) -> Iterator[Lease]:
        previous, self._ahead = self._ahead, {}
        for name in self._waiting():
            if name >= mine.name:
                break
            path = self.dir / name
            ahead = self._ahead[path] = previous.get(path) or Lease(path, self.stale)
            ahead.probe_stale()
            yield ahead

    def turn(self, mine: Path, can_bypass: Callable[[dict, bool], bool] | None = None) -> list[str] | None:
        """Return the ticket numbers passed, or None if an earlier ticket has priority."""
        bypassed = []
        for ahead in self._preceding(mine):
            if can_bypass is None:
                return None
            owner = ahead.owner() or {}
            if owner.get("tier") == "small":
                # Only large jobs honor focused priority tickets. A medium must
                # still see the first medium or large as the head of its queue.
                continue
            # If the record is missing, wait for the name to leave the queue.
            # An initializing ticket can belong to any tier or class.
            if not can_bypass(owner, not bypassed):
                return None
            bypassed.append(ahead.path.name)
        return bypassed

    def focused_small_turn(self, mine: Path, snapshot: Path) -> tuple[bool, bool]:
        """Return whether we're first in the small FIFO and whether it is blocked by memory ahead."""
        at_head = True
        highest_floor = 0
        marked_waiting = False
        # A published wait still counts if our snapshot is missing or skewed.
        # For unmarked waiters, check their floors even before they reach the head.
        for lease in self._preceding(mine):
            owner = lease.owner()
            if owner is None:
                continue
            at_head = False
            if lease.waiting_for_memory():
                marked_waiting = True
                continue
            floor = owner.get("small_memory_min_gib")
            if type(floor) is int and floor >= 0:
                highest_floor = max(highest_floor, floor)
        if marked_waiting:
            return False, True
        if highest_floor:
            free, _ = _read_host_memory(snapshot)
            if free is not None and free < highest_floor:
                return False, True
        return at_head, False


def _main_slot_number(base: str, name: str) -> int | None:
    """1 for ``<file>.lease``, k for ``<file>.lease<k>`` (k >= 2), else None."""
    match = re.fullmatch(re.escape(Path(base).name) + r"\.lease([2-9]|[1-9][0-9]+)?", name)
    if match is None:
        return None
    return int(match.group(1)) if match.group(1) else 1


def _main_slot_path(base: str, number: int) -> Path:
    return Path(base + (".lease" if number == 1 else f".lease{number}")).absolute()


def _other_main_slots(base: str, configured: int, stale: float) -> list[Lease]:
    """Live main slots numbered above ours: participants configured with more slots."""
    folder = Path(base).absolute().parent
    try:
        names = os.listdir(folder)
    except FileNotFoundError:
        return []
    numbers = sorted(n for n in (_main_slot_number(base, name) for name in names)
                     if n is not None and n > configured)
    return [Lease(_main_slot_path(base, n), stale) for n in numbers]


def _acquire(base: str, tier: str, stale: float, interval: float, hb: Heartbeat,
             slots: int = 2, *, exclusive_class: str | None = None) -> None:
    """Take one main slot (medium) or all of them (large), in eligible ticket order.

    ``slots`` (MIMIR_HEAVY_MAIN_SLOTS, default 2) may differ between participants
    during a rollout. A large job therefore also waits for every higher-numbered
    slot another participant holds, and a medium takes slot k > 1 only while every
    lower slot is held by a medium, so it never starts beside a large job.
    """
    stale = max(stale, 3 * interval)
    leases = [Lease(_main_slot_path(base, n), stale) for n in range(1, slots + 1)]
    for lease in leases:
        _sweep_retired(lease.path)
    # Transition: helpers started before the FIFO queue (2026-11-21) mark a
    # waiting large job with ``<file>.intent``. Honour it so they are not skipped.
    legacy_intent = Lease(Path(base + ".intent").absolute(), stale)
    # Stale detection needs the same probe across polls (as in _drain_small): a
    # fresh Lease each round would see every higher slot for the first time and
    # never age a dead holder that cannot use the immediate dead-owner path.
    other_probes: dict[Path, Lease] = {}
    queue = Queue(base, stale)
    ticket, tfd = queue.enqueue()
    hb.held[ticket] = tfd
    _hold(tfd, tier, "ticket", interval, exclusive_class=exclusive_class, main_slots=slots)
    _report("queued")
    wait_reason = None

    def record_wait(reason: str | None) -> None:
        nonlocal wait_reason
        if reason != wait_reason:
            if reason is not None:
                hb.wait_reason = reason
            if _ticket_wait_reason(tfd, reason):
                wait_reason = reason

    def class_blocked(name: str, *, reserved: Lease | None = None) -> bool:
        others = [other_probes.setdefault(lease.path, lease)
                  for lease in _other_main_slots(base, slots, stale)]
        for lease in leases + others:
            if lease is reserved:
                continue
            owner = lease.owner()
            if owner is None:
                continue
            same_class = _medium_class(owner) == name
            if same_class or (reserved is not None and not owner):
                lease.probe_stale()
                if same_class and reserved is not None:
                    record_wait(f"exclusive_class:{name}")
                return True
        return False

    def medium_has_slot(owner: dict, reserved: int | None) -> bool:
        limit = owner.get("main_slots")
        if type(limit) is not int or not 2 <= limit <= 8:
            limit = 2  # Older helpers do not advertise their count.
        for number in range(1, limit + 1):
            if number == reserved:
                return True  # This slot was free before we claimed it.
            lease = leases[number - 1] if number <= slots else Lease(_main_slot_path(base, number), stale)
            holder = lease.holder_tier()
            if holder is None:
                return True
            if holder != "medium":
                return False  # Higher slots are only usable alongside mediums.
        return False

    def can_bypass(owner: dict, at_head: bool, *, reserved: int | None = None) -> bool:
        earlier_tier = owner.get("tier")
        if earlier_tier == "large":
            return not at_head
        if earlier_tier != "medium":
            return False
        earlier_class = _medium_class(owner)
        return (
            (earlier_class is not None and class_blocked(earlier_class))
            or not medium_has_slot(owner, reserved)
        )

    def lower_slots_hold_mediums(number: int) -> bool:
        return all(lower.holder_tier() == "medium" for lower in leases[:number - 1])

    def drop(path: Path) -> None:
        fd = hb.held.pop(path)
        try:
            _release(path, fd)
        finally:
            os.close(fd)

    def take(number: int) -> bool:
        lease = leases[number - 1]
        fd = lease.try_take()
        if fd is None:
            return False
        hb.held[lease.path] = fd
        # Check again with our directory in place. Two racing claimants
        # (e.g. after a delayed enqueuer arrives with a lower ticket number)
        # cannot both miss the other: the second reservation sees either the
        # published class or the other's still-unpublished slot.
        if exclusive_class is not None and class_blocked(exclusive_class, reserved=lease):
            drop(lease.path)
            return False
        bypassed = []
        if tier == "medium":
            # A class may have freed, or a large may now be head of the queue.
            # Recheck even if we were head ourselves before claiming the slot.
            bypassed = queue.turn(ticket, partial(can_bypass, reserved=number))
            # A smaller large job may have taken the lower slots and dropped
            # its ticket before our higher reservation became visible to it.
            if bypassed is None or not lower_slots_hold_mediums(number):
                drop(lease.path)
                return False
        _hold(fd, tier, f"slot{number}", interval, exclusive_class=exclusive_class, main_slots=slots)
        hb.backfill = bypassed
        return True

    def give_back() -> None:
        # Only a large job keeps a slot before its command starts, and only as
        # the head of the queue. Its command has not started, so this is safe.
        for lease in reversed(leases):
            if lease.path in hb.held:
                drop(lease.path)

    bypass = can_bypass if tier == "medium" else None
    for _ in _waiting_rounds(interval, hb):
        class_wait = exclusive_class is not None and class_blocked(exclusive_class)
        if tier == "medium":
            record_wait(f"exclusive_class:{exclusive_class}" if class_wait else None)
        if class_wait or queue.turn(ticket, bypass) is None:
            # Ticket numbers come from a directory snapshot, so a delayed
            # enqueuer can publish a lower number ahead of this job. Holding a
            # slot while another job is head could form a cycle with it that
            # heartbeats keep alive, so give the reservation back.
            give_back()
        elif legacy_intent.path.exists():
            # A pre-queue large helper is waiting: it holds the intent and
            # takes slot 1 then slot 2. Holding either slot here could form a
            # cycle with it, so stand aside until it runs. A dead waiter's
            # intent expires through the stale probe.
            give_back()
            legacy_intent.probe_stale()
        elif tier == "large":
            for number, lease in enumerate(leases, 1):
                if lease.path not in hb.held:
                    take(number)
            if all(lease.path in hb.held for lease in leases):
                # Slots beyond our own count belong to participants configured
                # with more. Wait for them to drain; a medium cannot take one
                # while we hold slot 1, so this converges.
                others = [other_probes.setdefault(lease.path, lease)
                          for lease in _other_main_slots(base, slots, stale)]
                for other in others:
                    other.probe_stale()
                if not any(other.path.exists() for other in others):
                    if queue.at_head(ticket):
                        drop(ticket)
                        return
                    give_back()
        else:
            if take(1):
                drop(ticket)
                return
            # Slot k > 1 only beside mediums: a v1 or unknown lower holder
            # counts as large and must keep the machine to itself.
            for number in range(2, slots + 1):
                if lower_slots_hold_mediums(number):
                    if take(number):
                        drop(ticket)
                        return
                leases[number - 1].probe_stale()
        if tier == "large":
            captured = len(hb.held) - 1  # Exclude the queue ticket.
            record_wait(f"large_capturing:{captured}/{slots}" if captured else None)


def _large_active(base: str, stale: float, probes: dict[Path, Lease] | None = None) -> bool:
    """True while a large job holds a main slot: running, or reserving the machine.

    Only a published owner record counts. A main slot still being initialized is not
    evidence of a large job; promoting on it would move a small job out of its lane
    (and off its cap) for good while no large job exists. If that slot does turn out
    to be large, the large job waits for running small jobs before it starts. Every
    main slot counts, whatever slot count its holder was configured with.
    """
    folder = Path(base).absolute().parent
    try:
        names = os.listdir(folder)
    except FileNotFoundError:
        return False
    active = False
    previous = dict(probes) if probes is not None else {}
    if probes is not None:
        probes.clear()
    for name in names:
        number = _main_slot_number(base, name)
        if number is None:
            continue
        path = _main_slot_path(base, number)
        lease = previous.get(path) or Lease(path, stale)
        if lease.published_tier() == "large":
            if probes is None:
                return True
            # A later large cannot probe these slots while our ticket is ahead
            # of it, so the focused waiter also observes stale holders.
            probes[path] = lease
            lease.probe_stale()
            active = active or lease.path.exists()
    return active


def _small_leases(base: str, stale: float) -> list[Lease]:
    """Every live small-lane slot, whatever slot count its holder was configured with."""
    folder = Path(base).absolute().parent
    pattern = re.compile(re.escape(Path(base).name) + r"\.small\.lease\d*")
    try:
        names = sorted(n for n in os.listdir(folder) if pattern.fullmatch(n))
    except FileNotFoundError:
        return []
    return [Lease(folder / name, stale) for name in names]


def _drain_small(base: str, stale: float, interval: float, hb: Heartbeat) -> None:
    """A large job holds both main slots; wait for running small jobs to finish.

    Standalone small jobs promote to medium and focused steps stay queued while
    the large job holds the slots. Neither replenishes the running small jobs.
    Stale holders are broken exactly like main-pool leases.
    """
    stale = max(stale, 3 * interval)
    announced = False
    probes: dict[Path, Lease] = {}  # stale detection needs the same probe across polls
    for _ in _waiting_rounds(interval, hb):
        held = [probes.setdefault(lease.path, lease) for lease in _small_leases(base, stale)
                if lease.path.exists()]
        if not held:
            return
        if not announced:
            print(f"heavy_run: large job waiting for {len(held)} running small-lane job(s) "
                  "to finish", file=sys.stderr, flush=True)
            announced = True
        for lease in held:
            lease.probe_stale()


def _macos_free_gib() -> float:
    total = int(subprocess.check_output(["/usr/sbin/sysctl", "-n", "hw.memsize"],
                                        stderr=subprocess.DEVNULL, timeout=2))
    pressure = subprocess.check_output(["/usr/bin/memory_pressure"],
                                       stderr=subprocess.DEVNULL, timeout=2)
    match = re.search(rb"^System-wide memory free percentage:\s*([0-9]{1,3})%$",
                      pressure, re.MULTILINE)
    if not match or int(match[1]) > 100 or total <= 0:
        raise ValueError("invalid macOS memory reading")
    return total / (1024 ** 3) * int(match[1]) / 100


def _write_host_memory(path: Path, free_gib: float) -> None:
    record = {"time": time.time(), "free_gib": free_gib, "source": _HOST_MEMORY_SOURCE}
    # Use a private staging file on the same filesystem, even if two publishers
    # overlap during a restart. Other uids can read the snapshot after replacement.
    temporary = tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                            prefix=".heavy-hostmem-", delete=False)
    try:
        with temporary as out:
            json.dump(record, out)
            out.write("\n")
            os.fchmod(out.fileno(), 0o644)
        os.replace(temporary.name, path)
    finally:
        Path(temporary.name).unlink(missing_ok=True)


def _publish_host_memory() -> None:
    if sys.platform != "darwin":
        raise ValueError("host memory publisher requires the macOS host")
    base = os.environ.get("MIMIR_HEAVY_LOCK_FILE")
    if not base:
        raise ValueError("host memory publisher requires MIMIR_HEAVY_LOCK_FILE")
    path = Path(base + ".hostmem")
    warned = False
    while True:
        try:
            _write_host_memory(path, _macos_free_gib())
            warned = False
        except (OSError, ValueError, subprocess.SubprocessError):
            if not warned:
                print("heavy_run: cannot refresh host memory snapshot; retrying",
                      file=sys.stderr, flush=True)
                warned = True
        time.sleep(_HOST_MEMORY_REFRESH_S)


def _read_host_memory(path: Path) -> tuple[float | None, str]:
    try:
        data = _read_regular_file(path, _HOST_MEMORY_MAX_BYTES + 1)
        if data is None or len(data) > _HOST_MEMORY_MAX_BYTES:
            return None, "unreadable"
        record = json.loads(data)
        sample_time, free = record["time"], record["free_gib"]
        if (record["source"] != _HOST_MEMORY_SOURCE
                or type(sample_time) not in (int, float) or type(free) not in (int, float)
                or not 0 <= free < math.inf):
            return None, "invalid"
        # Use the publisher's wall-clock timestamp, not a bind-mount mtime.
        # Allow small host/VM clock skew, but never trust a far-future reading.
        if not -5 <= time.time() - sample_time <= _HOST_MEMORY_MAX_AGE:
            return None, "stale or clock-skewed"
    except FileNotFoundError:
        return None, "missing"
    except (OSError, KeyError, TypeError, ValueError, OverflowError, RecursionError):
        return None, "unreadable"
    return free, ""


class SmallMemoryGate:
    def __init__(self, base: str, minimum: int):
        self.path = Path(base + ".hostmem")
        self.minimum = minimum
        self.warned = False
        self.waited = False

    def blocked(self) -> bool:
        free, reason = _read_host_memory(self.path)
        if free is None:
            if not self.warned:
                print(f"heavy_run: host memory snapshot {reason}; allowing small-lane admission",
                      file=sys.stderr, flush=True)
                self.warned = True
            return False
        if free < self.minimum:
            self.waited = True
            return True
        return False


def _acquire_small(base: str, slots: int, stale: float, interval: float, hb: Heartbeat,
                   memory_gate: SmallMemoryGate | None = None, *, wait_for_large: bool = False) -> bool:
    """Take a small slot; return False to promote unless asked to stay in this lane."""
    stale = max(stale, 3 * interval)
    main = base
    base += ".small"
    leases = [Lease(Path(f"{base}.lease{number if number > 1 else ''}").absolute(), stale)
              for number in range(1, slots + 1)]
    for lease in leases:
        _sweep_retired(lease.path)
    queue = Queue(base, stale)
    ticket, tfd = queue.enqueue()
    hb.held[ticket] = tfd
    _hold(tfd, "small", "ticket", interval,
          small_memory_min_gib=memory_gate.minimum if memory_gate is not None else None)
    _report("queued")
    memory_blocked = False
    main_queue = Queue(main, stale) if wait_for_large else None
    snapshot = Path(main + ".hostmem")
    priority_ticket = None
    large_probes: dict[Path, Lease] = {}

    def drop(path: Path) -> None:
        fd = hb.held.pop(path)
        try:
            _release(path, fd)
        finally:
            os.close(fd)

    for _ in _waiting_rounds(interval, hb):
        if not wait_for_large and _large_active(main, stale):
            drop(ticket)
            return False
        if main_queue is None:
            at_head, blocked_ahead = queue.at_head(ticket), False
        else:
            at_head, blocked_ahead = queue.focused_small_turn(ticket, snapshot)
        blocked = (at_head or wait_for_large) and memory_gate is not None and memory_gate.blocked()
        if blocked != memory_blocked and _ticket_wait_reason(tfd, _MEMORY_WAIT_REASON if blocked else None):
            memory_blocked = blocked
        ready = at_head and not blocked
        if main_queue is not None:
            # Don't block the main queue if the small FIFO can't reach us while
            # memory is low. Rejoin it as soon as those memory gates clear.
            eligible = not (blocked or blocked_ahead)
            if eligible and priority_ticket is None:
                priority_ticket, fd = main_queue.enqueue()
                hb.held[priority_ticket] = fd
                _hold(fd, "small", "ticket", interval)
            elif not eligible and priority_ticket is not None:
                drop(priority_ticket)
                priority_ticket = None
            ready = ready and not _large_active(main, stale, large_probes)
        if ready:
            for number, lease in enumerate(leases, 1):
                fd = lease.try_take()
                if fd is None:
                    continue
                hb.held[lease.path] = fd
                _hold(fd, "small", f"slot{number}", interval)
                # Re-check after taking the slot: a large job that arrived meanwhile
                # either sees this slot and waits for it, or is seen here.
                if _large_active(main, stale):
                    drop(lease.path)
                    if wait_for_large:
                        break
                    drop(ticket)
                    return False
                drop(ticket)
                if priority_ticket is not None:
                    drop(priority_ticket)
                return True


PYTEST_OPTIONS_WITH_VALUE = {
    "-c", "-k", "-m", "-o", "-p", "-r", "-W", "--override-ini", "--rootdir", "--tb",
    "--maxfail", "--import-mode", "--ignore", "--ignore-glob", "--confcutdir",
    "--basetemp", "--junitxml", "--junit-xml", "--color", "--capture",
    "--log-format", "--log-cli-format", "--log-file-format",
}
_XDIST_OPTIONS_WITH_VALUE = {
    "--numprocesses", "--dist", "--tx", "--px", "--rsyncdir", "--rsyncignore",
    "--maxprocesses", "--max-worker-restart", "--maxschedchunk", "--testrunuid", "--ramp",
}
_XDIST_SWITCHES = {
    "-d", "-f", "--loadscope-reorder", "--no-loadscope-reorder", "--looponfail",
}


def pytest_command_index(argv: list[str]) -> int | None:
    """Find the pytest executable or module in a supported configured command."""
    if not argv:
        return None
    pytest = {"pytest", "py.test"}
    runner = Path(argv[0]).name
    if runner in pytest:
        return 0
    if runner == "uv" and argv[1:2] == ["run"]:
        return next((i for i, arg in enumerate(argv[2:], 2) if Path(arg).name in pytest), None)
    if re.fullmatch(r"python(?:3(?:\.\d+)?)?", runner):
        module_flag = 1
        while module_flag < len(argv) and re.fullmatch(r"-[bBdEiIOPqRsSuvx]+", argv[module_flag]):
            module_flag += 1
        if argv[module_flag:module_flag + 2] == ["-m", "pytest"]:
            return module_flag + 1
    return None


def _split_pytest_options(args: list[str], *, disable_xdist: bool) -> tuple[list[str], list[str]]:
    """Strip xdist execution options, and plugin loads when xdist is disabled."""
    kept = []
    options = iter(args)
    for arg in options:
        if arg == "--":
            return kept, [arg, *options]
        name, equals, _ = arg.partition("=")
        if name in _XDIST_OPTIONS_WITH_VALUE:
            if not equals:
                next(options, None)
        elif name in _XDIST_SWITCHES:
            continue
        elif combined := re.fullmatch(r"-([dfhlqsvx]+|[dfhlqsvx]*n.*)", arg):
            # Only no-operand switches can precede -n in a cluster. For
            # example, -kn2 is -k with an operand and must be kept as-is.
            switches, worker_option, workers = combined[1].partition("n")
            switches = switches.replace("d", "").replace("f", "")
            if switches:
                kept.append(f"-{switches}")
            if worker_option and not workers:
                next(options, None)
        elif disable_xdist and arg == "-p":
            plugin = next(options, None)
            if plugin is None:
                kept.append(arg)
            elif plugin.split(".", 1)[0] != "xdist":
                kept.extend((arg, plugin))
        elif disable_xdist and arg.startswith("-p") and arg[2:].lstrip("=").split(".", 1)[0] == "xdist":
            continue
        else:
            kept.append(arg)
            if arg in PYTEST_OPTIONS_WITH_VALUE and (value := next(options, None)) is not None:
                kept.append(value)
    return kept, []


def without_pytest_xdist(args: list[str], *, disable_xdist: bool = False) -> list[str]:
    """Remove xdist execution options, keeping explicit plugin loads by default."""
    options, tail = _split_pytest_options(args, disable_xdist=disable_xdist)
    return options + tail


def serial_pytest_addopts(addopts: str, *, disable_xdist: bool = False) -> str:
    options, tail = _split_pytest_options(shlex.split(addopts), disable_xdist=disable_xdist)
    options.extend(("-o", "addopts="))
    if disable_xdist:
        options.extend(("-p", "no:xdist"))
    return shlex.join(options + tail)


def _medium_cargo_jobs() -> int:
    raw = os.environ.get("MIMIR_HEAVY_MEDIUM_CARGO_JOBS", "8") or "8"
    try:
        cap = int(raw)
    except ValueError:
        raise ValueError("MIMIR_HEAVY_MEDIUM_CARGO_JOBS must be an integer from 1 to 256") from None
    if not 1 <= cap <= 256:
        raise ValueError("MIMIR_HEAVY_MEDIUM_CARGO_JOBS must be an integer from 1 to 256")
    return cap


def _medium_environment() -> dict[str, str]:
    """Cap cargo's compile parallelism for a medium job.

    A medium job shares the host with the other main slot and the small lane. Cargo
    defaults to one rustc per CPU and each rustc can hold several GB, so two uncapped
    builds push the host into swap and stall interactive work. A caller's own lower
    ``CARGO_BUILD_JOBS`` is kept; unset, higher, negative (CPUs minus N) or non-numeric
    values become the cap. An explicit ``-j`` on the command line still wins, and large
    jobs, which hold every main slot, are not capped.
    """
    cap = _medium_cargo_jobs()
    env = {**os.environ, "MIMIR_HEAVY_LOCK_HELD": "1"}
    try:
        requested = int(env.get("CARGO_BUILD_JOBS", ""))
    except ValueError:
        requested = 0
    env["CARGO_BUILD_JOBS"] = str(requested if 0 < requested < cap else cap)
    return env


def small_execution_environment(
    command: list[str], environ: Mapping[str, str], *, configured_step: bool = False,
) -> dict[str, str]:
    addopts = environ.get("PYTEST_ADDOPTS", "")
    if not configured_step:
        options = shlex.split(addopts)
        for index, token in enumerate(command):
            if Path(token).name not in ("pytest", "py.test"):
                continue
            args = command[index + 1:]
            if (without_pytest_xdist(options, disable_xdist=True) != options
                    or without_pytest_xdist(args, disable_xdist=True) != args):
                raise ValueError("small lane refuses pytest -n/xdist arguments; rerun as medium")
            break
    env = {
        **environ, "MIMIR_HEAVY_LOCK_HELD": "1",
        # Clear config addopts (e.g. -n auto). Configured steps can still use
        # xdist fixtures or invoke pytest through a wrapper with its own flags.
        "PYTEST_ADDOPTS": serial_pytest_addopts(addopts, disable_xdist=not configured_step),
    }
    for name in ("CARGO_BUILD_JOBS", "NEXTEST_TEST_THREADS", "UV_CONCURRENT_BUILDS"):
        try:
            requested = int(env.get(name, ""))
        except ValueError:
            requested = 0
        env[name] = str(requested if 0 < requested < 4 else 4)
    return env


def _small_cgroup() -> Path | None:
    """Create a four-CPU cgroup under an available delegated parent."""
    if sys.platform != "linux":
        return None
    try:
        membership = Path("/proc/self/cgroup").read_text().splitlines()
    except OSError:
        return None
    root = Path("/sys/fs/cgroup")
    delegated = os.environ.get("MIMIR_HEAVY_SMALL_CGROUP")
    for entry in membership:
        _, controllers, group = entry.split(":", 2)
        relative = Path(group.lstrip("/"))
        if ".." in relative.parts and (controllers or not delegated):
            continue  # Membership is outside this mount's cgroup namespace.
        if not controllers:  # cgroup v2
            parents = (Path(delegated) if delegated else root / relative,)
            limits = {"cpu.max": "400000 100000"}
        elif "cpu" in controllers.split(","):  # cgroup v1
            parents = tuple(root / mount / relative for mount in ("cpu", "cpu,cpuacct", "cpuacct,cpu"))
            limits = {"cpu.cfs_period_us": "100000", "cpu.cfs_quota_us": "400000"}
        else:
            continue
        for parent in parents:
            path = parent / f"mimir-small-{uuid.uuid4().hex}"
            try:
                path.mkdir()
            except OSError:
                continue
            try:
                for name, value in limits.items():
                    _write_cgroup(path / name, value)
            except OSError:
                _remove_cgroup(path)
            else:
                return path
    return None


def _write_cgroup(path: Path, value: str) -> None:
    # A missing controller knob must trigger fallback, not create a regular file.
    with open(os.open(path, os.O_WRONLY), "w") as control:
        control.write(value)


def _small_child(cgroup: Path | None) -> None:
    # Popen invokes this in the single-threaded helper's child, before exec
    # and before the command can spawn descendants outside the quota.
    os.nice(SMALL_NICE)
    if cgroup is not None:
        try:
            _write_cgroup(cgroup / "cgroup.procs", str(os.getpid()))
        except OSError:
            pass  # The host does not permit migration into the group.


def _remove_cgroup(path: Path) -> None:
    # SIGKILL and exit accounting can still be in flight for descendants.
    for _ in range(10):
        try:
            path.rmdir()
            return
        except FileNotFoundError:
            return
        except OSError as exc:
            if exc.errno != errno.EBUSY:
                break
        time.sleep(0.01)
    print(f"heavy_run: could not remove small-lane cgroup {str(path)!r}", file=sys.stderr)


def _signal_group(pgid: int, signum: int) -> bool:
    try:
        os.killpg(pgid, signum)
    except ProcessLookupError:
        return False
    except PermissionError:
        if sys.platform != "darwin":
            raise
        # macOS can return EPERM for a group containing only zombies.
        return False
    return True


def _small_grace(pgid: int, grace: float, interval: float, hb: Heartbeat) -> None:
    if not _signal_group(pgid, signal.SIGTERM):
        return
    deadline = time.monotonic() + grace
    next_beat = time.monotonic() + interval
    # Keep the group leader unreaped until SIGKILL, even if it exits on TERM.
    # Grandchildren may still be running, and the group ID must not be reused.
    while (remaining := deadline - time.monotonic()) > 0 and _pending_signal is None:
        time.sleep(min(remaining, interval, 0.1))
        if time.monotonic() >= next_beat:
            hb.beat()
            next_beat = time.monotonic() + interval


def _append_metrics(base: str, tier: str, wait_s: float, run_s: float | None,
                    cap_killed: bool, command: list[str], promoted: bool = False,
                    *, wait_reason: str | None = None, backfill: list[str] | None = None) -> None:
    path = base + ".metrics"
    record = {"time": time.time(), "tier": tier, "wait_s": wait_s,
              "run_s": run_s, "cap_killed": cap_killed}
    if promoted:
        record["promoted_from"] = "small"
    if wait_reason is not None:
        record["wait_reason"] = wait_reason
    if backfill:
        record["backfill"] = backfill
    # Display-only attribution so a slow or cap-killed job can be traced to its owner.
    for key, value in (("label", _owner_label()), ("cmd", _command_summary(command))):
        if value is not None:
            record[key] = value
    line = (json.dumps(record) + "\n").encode()
    try:
        # Participants may use different uids and restrictive umasks. One
        # append write per record keeps concurrent writers from interleaving.
        previous = os.umask(0)
        try:
            fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW
                         | os.O_NONBLOCK, 0o666)
        finally:
            os.umask(previous)
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise OSError(errno.EINVAL, "metrics must be a regular file")
            if os.write(fd, line) != len(line):
                raise OSError(errno.EIO, "short metrics write")
        finally:
            os.close(fd)
    except OSError as exc:
        print(f"heavy_run: metrics append failed for {path!r} (errno={exc.errno})",
              file=sys.stderr)


def _report(event: str) -> None:
    # Opt-in private controller pipe; never interpreted from worker stdout.
    if os.environ.get("MIMIR_HEAVY_REPORT_FD"):
        os.write(int(os.environ["MIMIR_HEAVY_REPORT_FD"]), (event + "\n").encode())


def _relay_run(command: list[str], tier: str, exclusive_class: str | None) -> int:
    """Worklink owns acquisition; the worker owns only command execution."""
    with socket.socket(socket.AF_UNIX) as connection:
        connection.connect(os.environ["WORKLINK_LEASE_SOCKET"])
        request = {"auth": os.environ["WORKLINK_LEASE_AUTH"], "tier": tier}
        # An explicit empty value clears the controller's default. Omit the
        # field for older relay servers when there is no request to override it.
        if exclusive_class is not None:
            request["exclusive_class"] = exclusive_class
        connection.sendall((json.dumps(request) + "\n").encode())
        with connection.makefile("rb") as source:
            if source.readline(64) != b"acquired\n":
                raise ValueError("controller refused heavy lease")
        child = None
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, _interrupt)
        try:
            child = subprocess.Popen(command, start_new_session=True,
                                     env={**os.environ, "MIMIR_HEAVY_LOCK_HELD": "1"})
            while True:
                _check_signal()
                try:
                    status = child.wait(timeout=0.1)
                    return status if status >= 0 else 128 - status
                except subprocess.TimeoutExpired:
                    pass
        except Interrupted as exc:
            return 128 + exc.signum
        finally:
            for sig in (signal.SIGINT, signal.SIGTERM):
                signal.signal(sig, signal.SIG_IGN)
            if child is not None:
                _signal_group(child.pid, signal.SIGKILL)
                child.wait()
            # Closing the connection releases only after the command is reaped.


def run(command: list[str], *, hold_small_lease: bool = False) -> int:
    tier = os.environ.get("MIMIR_HEAVY_TIER", "medium") or "medium"
    small = tier == "small"
    relay = os.environ.get("WORKLINK_LEASE_SOCKET")
    exclusive_class = os.environ.get(EXCLUSIVE_CLASS_ENV)
    if exclusive_class is not None and (relay or os.environ.get("MIMIR_HEAVY_LOCK_FILE")):
        validate_exclusive_class(exclusive_class)
    if relay:
        if small:
            raise ValueError("relayed small-lane jobs require a controller-configured test step")
        return _relay_run(command, tier, exclusive_class)
    main_class = (exclusive_class or None) if tier == "medium" else None
    base = (os.environ.get("MIMIR_HEAVY_LOCK_FILE", "") if small
            else os.environ["MIMIR_HEAVY_LOCK_FILE"])
    memory_gate = None
    if small:
        # Two small slots by default (the shared host runs two). A participant with a
        # lower count only uses the lower slots, so a mismatch never over-admits.
        slots = small_slots(os.environ)
        if base:
            minimum = small_memory_minimum(os.environ)
            if minimum:
                memory_gate = SmallMemoryGate(base, minimum)
        if hold_small_lease:
            env = dict(os.environ)
        else:
            cap = small_run_limit()
            grace = _seconds("MIMIR_HEAVY_SMALL_GRACE_S", "20")
            env = small_execution_environment(command, os.environ)
    elif tier == "medium":
        env = _medium_environment()
    elif tier in TIERS:
        env = {**os.environ, "MIMIR_HEAVY_LOCK_HELD": "1"}
    else:
        raise ValueError("MIMIR_HEAVY_TIER must be small, medium or large")
    # Main-pool slot count. Raise it only once every participant runs a helper that
    # knows about it: older helpers ignore slots beyond 2.
    try:
        main_slots = int(os.environ.get("MIMIR_HEAVY_MAIN_SLOTS", "2") or "2")
    except ValueError:
        raise ValueError("MIMIR_HEAVY_MAIN_SLOTS must be an integer from 2 to 8") from None
    if not 2 <= main_slots <= 8:
        raise ValueError("MIMIR_HEAVY_MAIN_SLOTS must be an integer from 2 to 8")
    stale = _seconds("MIMIR_HEAVY_STALE_SECONDS", "600")
    interval = _seconds("MIMIR_HEAVY_HEARTBEAT_SECONDS", "1")
    if interval >= stale:
        raise ValueError("heartbeat interval must be less than stale threshold")
    # Probe actual mkdir permission even when an existing lease means waiting.
    if base or not small:
        with tempfile.TemporaryDirectory(prefix=".heavy-probe-",
                                         dir=Path(base + ".lease").absolute().parent):
            pass

    hb = Heartbeat()
    child: subprocess.Popen | None = None
    handled = {signal.SIGINT, signal.SIGTERM}
    for sig in handled:
        signal.signal(sig, _interrupt)
    queued = time.monotonic()
    acquired = started = None
    cap_killed = False
    promoted = False
    # A relay's dummy child holds admission only. Worklink owns the payload's
    # clock and cleanup, and the relay bounds how long the holder can live.
    small_profile = small and not hold_small_lease
    cgroup = None
    try:
        if base or not small:
            if small and not _acquire_small(base, slots, stale, interval, hb, memory_gate,
                                            wait_for_large=hold_small_lease):
                # A large job holds the machine: wait for it in the main queue as
                # medium, uncapped, instead of running beside it (Jason, 2026-12-15).
                print("heavy_run: a large job holds the machine; this small-lane job "
                      "queues as medium and runs after it", file=sys.stderr, flush=True)
                tier, small, promoted = "medium", False, True
            if not small:
                _acquire(base, tier, stale, interval, hb, main_slots,
                         exclusive_class=main_class)
            if tier == "large":
                _drain_small(base, stale, interval, hb)
            acquired = time.monotonic()
            _report("acquired")
        _check_signal()
        if small_profile:
            # A promoted small job keeps its execution profile; only the cap is dropped.
            cgroup = _small_cgroup()
            started = time.monotonic()
            child = subprocess.Popen(command, start_new_session=True, env=env,
                                     preexec_fn=partial(_small_child, cgroup))
            deadline = started + cap
        else:
            started = time.monotonic()
            child = subprocess.Popen(command, start_new_session=True, env=env)
        next_heartbeat = time.monotonic() + interval
        while True:
            _check_signal()
            wait = min(interval, 0.1)
            if small and small_profile:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    cap_killed = True
                    _small_grace(child.pid, grace, interval, hb)
                    return SMALL_CAP_EXIT
                wait = min(wait, remaining)
            try:
                status = child.wait(timeout=wait)
                return status if status >= 0 else 128 - status
            except subprocess.TimeoutExpired:
                # For small jobs leave the leader unreaped on the cap path.
                if time.monotonic() >= next_heartbeat and (small or child.poll() is None):
                    hb.beat()
                    next_heartbeat = time.monotonic() + interval
    except Interrupted as exc:
        return 128 + exc.signum
    finally:
        finished = time.monotonic()
        # Repeated termination must not interrupt kill/wait/release ordering.
        for sig in handled:
            signal.signal(sig, signal.SIG_IGN)
        if child is not None:
            # Also clean up descendants left behind by an exited group leader.
            _signal_group(child.pid, signal.SIGKILL)
            child.wait()
        if cgroup is not None:
            _remove_cgroup(cgroup)
        # Release in reverse acquisition order: slot 2, then slot 1.
        for path in sorted(hb.held, key=lambda p: p.name, reverse=True):
            fd = hb.held[path]
            try:
                _release(path, fd)
            finally:
                os.close(fd)
        if base:
            wait_s = (acquired if acquired is not None else finished) - queued
            run_s = finished - started if child is not None else None
            wait_reason = (_MEMORY_WAIT_REASON if memory_gate is not None and memory_gate.waited
                           else hb.wait_reason)
            _append_metrics(base, tier, wait_s, run_s, cap_killed, command, promoted,
                            wait_reason=wait_reason, backfill=hb.backfill)
        if cap_killed:
            print(f"small-lane cap exceeded after {cap:g} s; rerun as medium; "
                  "a killed cargo/nextest run may leave the target dir inconsistent: "
                  "`cargo clean -p <pkg>` if you see link errors", file=sys.stderr)


if __name__ == "__main__":
    try:
        if sys.argv[1:] == ["--publish-host-memory"]:
            try:
                _publish_host_memory()
            except KeyboardInterrupt:
                sys.exit(130)
        elif sys.argv[1:] == ["--hold-small-lease"]:
            sys.exit(run([sys.executable, "-I", "-c", "import sys; sys.stdin.buffer.read()"], hold_small_lease=True))
        else:
            sys.exit(run(sys.argv[1:]))
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        print(f"heavy_run: cannot use configured lease: {exc}", file=sys.stderr)
        sys.exit(1)
