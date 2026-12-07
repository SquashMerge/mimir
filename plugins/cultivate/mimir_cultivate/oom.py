"""Best-effort, controller-visible cgroup v2 memory exhaustion evidence."""

from __future__ import annotations

from pathlib import Path


# The controller's visible container root, not a worker-supplied path/counter.
MEMORY_EVENTS = Path("/sys/fs/cgroup/memory.events")
OOM_DIAGNOSTIC = (
    "Processes were killed by the kernel OOM killer during this run: container memory "
    "was exhausted. This is a platform/capacity failure, not a code failure. "
    "The counter is container-wide; it does not identify this job's processes."
)
OOM_REMEDIATION = "Re-run once capacity frees, or reduce parallelism."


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


def oom_report(count: int) -> dict[str, object]:
    """Only host-observed positive deltas add result fields."""
    if not count:
        return {}
    return {
        "oom_killed": count,
        "diagnostics": OOM_DIAGNOSTIC,
        "summary": OOM_DIAGNOSTIC,
        "remediation_guidance": OOM_REMEDIATION,
    }
