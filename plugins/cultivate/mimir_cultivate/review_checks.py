"""Fail-closed CI evidence for reviews bound to an immutable PR head."""

from __future__ import annotations

from collections.abc import Mapping

_PASSING = frozenset({"success", "neutral", "skipped"})


def approval_blocker(
    check_data: object, status_data: object, *, expected_head: str | None = None,
) -> str | None:
    """Return a reason approval must wait, or None if all head checks passed."""
    if not isinstance(check_data, Mapping) or not isinstance(status_data, Mapping):
        return "CI checks could not be read"
    if expected_head is not None and status_data.get("sha", expected_head) != expected_head:
        return "CI status head does not match the authorized head"
    checks = check_data.get("check_runs")
    total = check_data.get("total_count")
    statuses = status_data.get("statuses")
    if (
        not isinstance(checks, list) or not isinstance(statuses, list)
        or type(total) is not int or total != len(checks)
        or any(not isinstance(row, Mapping) for row in [*checks, *statuses])
        or ("total_count" in status_data and (
            type(status_data["total_count"]) is not int or status_data["total_count"] != len(statuses)
        ))
    ):
        return "CI checks could not be read completely"
    if not checks and not statuses:
        return "no CI checks or commit statuses exist on this head"
    blockers = []
    for row in checks:
        if expected_head is not None and row.get("head_sha", expected_head) != expected_head:
            return "CI check head does not match the authorized head"
        name, state, conclusion = row.get("name"), row.get("status"), row.get("conclusion")
        if not isinstance(name, str) or not name or not isinstance(state, str):
            return "CI check response is malformed"
        if state != "completed" or not isinstance(conclusion, str) or conclusion not in _PASSING:
            blockers.append(f"{name} ({conclusion if state == 'completed' and conclusion else state})")
    for row in statuses:
        if expected_head is not None and row.get("sha", expected_head) != expected_head:
            return "CI status head does not match the authorized head"
        name, state = row.get("context"), row.get("state")
        if not isinstance(name, str) or not name or not isinstance(state, str):
            return "CI status response is malformed"
        if state not in _PASSING:
            blockers.append(f"{name} ({state})")
    return "CI checks not green: " + ", ".join(blockers[:20]) if blockers else None
