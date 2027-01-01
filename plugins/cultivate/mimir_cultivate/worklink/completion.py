"""Explicit leaf completion claims; a successful session exit is not a claim."""

from __future__ import annotations

from dataclasses import dataclass
import json
import re

from .backends.base import last_nonempty_line
from .jobs import MAX_JOBS


LEAF_BACKENDS = frozenset({"opencode", "claude_code"})
COMPLETION_MARKER = "WORKLINK_COMPLETE:"


@dataclass(frozen=True)
class BuilderCompletion:
    complete: bool = False
    acceptance_criteria: tuple[str, ...] = ()
    reason: str = "incomplete: builder ended without a completion signal"
    pending_capped_step_ids: tuple[str, ...] = ()


def builder_completion(output: str) -> BuilderCompletion:
    """Read only the final line, never an echoed instruction or earlier claim."""
    line = (last_nonempty_line(output) or "").strip()
    if not line.startswith(COMPLETION_MARKER):
        return BuilderCompletion(reason=(
            "incomplete: builder ended without a completion signal; final output: " + line[:500]
        ))
    repeated_keys = False

    def read_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
        nonlocal repeated_keys
        result = dict(pairs)
        repeated_keys |= len(result) != len(pairs)
        return result

    try:
        value = json.loads(line[len(COMPLETION_MARKER):], object_pairs_hook=read_object)
    except (ValueError, RecursionError):
        return BuilderCompletion(reason="incomplete: invalid builder completion signal")
    if not isinstance(value, dict):
        return BuilderCompletion(reason="incomplete: invalid builder completion signal")
    incomplete = BuilderCompletion(reason="incomplete: builder reported pending work or incomplete acceptance criteria")
    criteria = value.get("acceptance_criteria")
    pending = value.get("pending_work")
    if (not isinstance(criteria, list) or not criteria
            or any(not isinstance(item, str) or not item.strip() or len(item) > 2000 for item in criteria)
            or pending != []):
        return incomplete
    if value.get("complete") is True:
        return BuilderCompletion(True, tuple(criteria), "")

    steps = value.get("pending_capped_step_ids")
    if (value.get("complete") is False and not repeated_keys
            and value.keys() == {"complete", "acceptance_criteria", "pending_work", "pending_capped_step_ids"}
            and isinstance(steps, list) and 0 < len(steps) <= MAX_JOBS
            and all(isinstance(step, str) and re.fullmatch(r"[1-9][0-9]?", step) for step in steps)
            and len(set(steps)) == len(steps)):
        return BuilderCompletion(
            reason="incomplete: builder reported capped configured steps",
            pending_capped_step_ids=tuple(steps),
        )
    return incomplete
