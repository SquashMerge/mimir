"""Explicit leaf completion claims; a successful session exit is not a claim."""

from __future__ import annotations

from dataclasses import dataclass
import json

from .backends.base import last_nonempty_line


LEAF_BACKENDS = frozenset({"opencode", "claude_code"})
COMPLETION_MARKER = "WORKLINK_COMPLETE:"


@dataclass(frozen=True)
class BuilderCompletion:
    complete: bool = False
    acceptance_criteria: tuple[str, ...] = ()
    reason: str = "incomplete: builder ended without a completion signal"


def builder_completion(output: str) -> BuilderCompletion:
    """Read only the final line, never an echoed instruction or earlier claim."""
    line = (last_nonempty_line(output) or "").strip()
    if not line.startswith(COMPLETION_MARKER):
        return BuilderCompletion(reason=(
            "incomplete: builder ended without a completion signal; final output: " + line[:500]
        ))
    try:
        value = json.loads(line[len(COMPLETION_MARKER):])
    except (ValueError, RecursionError):
        return BuilderCompletion(reason="incomplete: invalid builder completion signal")
    if not isinstance(value, dict):
        return BuilderCompletion(reason="incomplete: invalid builder completion signal")
    criteria = value.get("acceptance_criteria")
    pending = value.get("pending_work")
    if (value.get("complete") is not True
            or not isinstance(criteria, list) or not criteria
            or any(not isinstance(item, str) or not item.strip() or len(item) > 2000 for item in criteria)
            or pending != []):
        return BuilderCompletion(reason="incomplete: builder reported pending work or incomplete acceptance criteria")
    return BuilderCompletion(True, tuple(criteria), "")
