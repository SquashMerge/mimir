"""Planning information for Worklink builders."""
from __future__ import annotations

from datetime import UTC, datetime


def render_session_deadline(deadline_ms: int, *, now_s: float, label: str = "Session deadline") -> str:
    try:
        absolute = datetime.fromtimestamp(deadline_ms / 1000, UTC).isoformat(timespec="milliseconds")
    except (OverflowError, OSError, ValueError):
        absolute = f"{deadline_ms} ms since the Unix epoch"
    remaining = max(0, (deadline_ms - int(now_s * 1000)) // 1000)
    return f"{label}: {absolute} ({remaining} seconds remaining at this update)."
