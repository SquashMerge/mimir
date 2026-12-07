"""Best-effort, controller-visible cgroup v2 memory exhaustion evidence."""

from __future__ import annotations

from pathlib import Path


# The controller's visible container root, not a worker-supplied path/counter.
MEMORY_EVENTS = Path("/sys/fs/cgroup/memory.events")
OOM_DIAGNOSTIC = (
    "Processes were killed by the kernel OOM killer during this run (container-wide). "
    "The counter does not identify this job's processes. If this run's own output shows "
    "no compiler or test error, memory exhaustion is the likely cause."
)
OOM_REMEDIATION = (
    "If this run's own output shows no compiler or test error, re-run once capacity "
    "frees or reduce parallelism; otherwise investigate the reported error."
)


def read_oom_kill() -> int | None:
    """Unknown on cgroup v1, missing counters, or inaccessible/malformed files."""
    try:
        for line in MEMORY_EVENTS.read_text().splitlines():
            fields = line.split()
            if fields and fields[0] == "oom_kill":
                if len(fields) != 2:
                    return None
                value = int(fields[1])
                return value if value >= 0 else None
    except (OSError, ValueError, UnicodeError):
        pass
    return None


def oom_kill_delta(before: int | None) -> int:
    after = read_oom_kill()
    return max(0, after - before) if before is not None and after is not None else 0


def oom_report(count: int, *, diagnostics: str = "") -> dict[str, object]:
    """Only host-observed positive deltas add result fields."""
    if not count:
        return {}
    combined = diagnostics if diagnostics.startswith(OOM_DIAGNOSTIC) else (
        OOM_DIAGNOSTIC + ("\n" + diagnostics if diagnostics else "")
    )
    return {
        "oom_killed": count,
        "diagnostics": combined,
        "summary": combined,
        "remediation_guidance": OOM_REMEDIATION,
    }
