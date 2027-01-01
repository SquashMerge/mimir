"""Fail-closed CI evidence for reviews bound to an immutable PR head."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from itertools import takewhile

# Shared with remediation CI. Required checks still need "success".
_PASSING = frozenset({"success", "neutral", "skipped"})
_FULL_SHA = re.compile(r"[0-9a-f]{40}", re.I | re.ASCII)
_ATTESTATION_HEADING = re.compile(r"\*\*Supervisor local-verify attestation\*\*(?: \([^)]+\)\.?)?", re.I)
_QUALIFIER_FIELD = re.compile(r"- \*\*(?:Batch )?qualifier:\*\* (.+)", re.I)
_QUALIFIER_SHA = re.compile(r"`([0-9a-f]{40})`(?:[,\. ].*)?$", re.I | re.ASCII)
_VERIFY_FIELD = re.compile(r"- \*\*Local verify:\*\* (.+)", re.I)
_VERIFY_PASSED = re.compile(
    r"`\./tools/verify` passed \(CARGO_INCREMENTAL=0, medium lease\)\.?"
    # The existing supervisor report declares that all verify lanes passed.
    r"|a fresh `\./tools/verify` on the host Mac \(CARGO_INCREMENTAL=0, medium lease\)\. "
    r"(?P<lanes>[1-9][0-9]*)/(?P=lanes) lanes \([^)]+\): "
    r"[0-9,]+ nextest passed, [0-9,]+ skipped\.(?: .*)?",
    re.ASCII,
)


def ci_pending_review_marker(repo: str, number: int, head: str, reviewer: str) -> str:
    """The line that marks a review of this head as waiting for CI alone."""
    identity = f"{repo.casefold()}:{number}:{head}:{reviewer.casefold()}"
    return "ci-pending:" + hashlib.sha256(identity.encode()).hexdigest()[:16]


def ci_pending_review_guidance(marker: str) -> str:
    return (
        f" If CI alone prevents approval and you submit COMMENTED, put {marker} on its own "
        "line in the review body. Do not include it for unresolved code findings or questions."
    )


@dataclass(frozen=True)
class LocalVerifyAttestation:
    qualifier: str
    comment_id: int

    def review_note(self) -> str:
        return f"ci-exception: starved-attested qualifier={self.qualifier} attestation={self.comment_id}"


@dataclass(frozen=True)
class StarvedCIReview:
    required_passing_checks: frozenset[str]
    queued_job_blocker: Callable[[Mapping], str | None]
    # A verified attestation or a content-free refusal. Reads are lazy so red
    # CI and missing platform passes never trigger an attestation lookup.
    attest: Callable[[], LocalVerifyAttestation | str]


@dataclass(frozen=True)
class ApprovalDecision:
    blocker: str | None = None
    attestation: LocalVerifyAttestation | None = None


def local_verify_qualifier(body: object) -> str | None:
    """Read an explicit success statement; forge identity and ancestry are separate."""
    if not isinstance(body, str):
        return None
    lines = body.strip("\r\n").splitlines()
    if not lines or not _ATTESTATION_HEADING.fullmatch(lines[0]):
        return None
    # Only the heading's own bullet list can attest. A sample or quotation
    # later in the comment cannot supply a missing field.
    fields = list(takewhile(lambda line: line.startswith("- "), (line for line in lines[1:] if line.strip())))
    qualifiers = [match[1] for line in fields if (match := _QUALIFIER_FIELD.fullmatch(line))]
    verifies = [match[1] for line in fields if (match := _VERIFY_FIELD.fullmatch(line))]
    if len(qualifiers) != 1 or len(verifies) != 1 or not _VERIFY_PASSED.fullmatch(verifies[0]):
        return None
    qualifier = _QUALIFIER_SHA.fullmatch(qualifiers[0])
    return qualifier[1].lower() if qualifier else None


def approval_blocker(
    check_data: object, status_data: object, *, expected_head: str | None = None,
    starved_ci: StarvedCIReview | None = None,
) -> str | None:
    """Return a reason approval must wait, or None if it may proceed."""
    return approval_decision(
        check_data, status_data, expected_head=expected_head, starved_ci=starved_ci,
    ).blocker


def approval_decision(
    check_data: object, status_data: object, *, expected_head: str | None = None,
    starved_ci: StarvedCIReview | None = None,
) -> ApprovalDecision:
    """Evaluate exact-head CI and retain any attestation used for approval."""
    if not isinstance(check_data, Mapping) or not isinstance(status_data, Mapping):
        return ApprovalDecision("CI checks could not be read")
    if starved_ci is not None and (
        not isinstance(expected_head, str) or not _FULL_SHA.fullmatch(expected_head)
    ):
        return ApprovalDecision("CI exception requires an exact head")
    head_default = expected_head if starved_ci is None else None
    if expected_head is not None and status_data.get("sha", head_default) != expected_head:
        return ApprovalDecision("CI status head does not match the authorized head")
    checks = check_data.get("check_runs")
    total = check_data.get("total_count")
    statuses = status_data.get("statuses")
    if (
        not isinstance(checks, list) or not isinstance(statuses, list)
        or type(total) is not int or total != len(checks)
        or any(not isinstance(row, Mapping) for row in [*checks, *statuses])
        or (starved_ci is not None and "total_count" not in status_data)
        or ("total_count" in status_data and (
            type(status_data["total_count"]) is not int or status_data["total_count"] != len(statuses)
        ))
    ):
        return ApprovalDecision("CI checks could not be read completely")
    if not checks and not statuses:
        return ApprovalDecision("no CI checks or commit statuses exist on this head")
    blockers = []
    pending = []
    passed = set()
    for row in checks:
        if expected_head is not None and row.get("head_sha", head_default) != expected_head:
            return ApprovalDecision("CI check head does not match the authorized head")
        name, state, conclusion = row.get("name"), row.get("status"), row.get("conclusion")
        if not isinstance(name, str) or not name or not isinstance(state, str):
            return ApprovalDecision("CI check response is malformed")
        if starved_ci is not None and state != "completed":
            pending.append(row)
            continue
        if state != "completed" or not isinstance(conclusion, str) or conclusion not in _PASSING:
            if starved_ci is not None:
                return ApprovalDecision("CI has a non-passing completed check")
            blockers.append(f"{name} ({conclusion if state == 'completed' and conclusion else state})")
        if starved_ci is not None and conclusion == "success":
            app = row.get("app")
            if isinstance(app, Mapping) and app.get("slug") == "github-actions":
                passed.add(name)
    for row in statuses:
        if expected_head is not None and row.get("sha", expected_head) != expected_head:
            return ApprovalDecision("CI status head does not match the authorized head")
        name, state = row.get("context"), row.get("state")
        if not isinstance(name, str) or not name or not isinstance(state, str):
            return ApprovalDecision("CI status response is malformed")
        if state not in _PASSING:
            if starved_ci is not None:
                return ApprovalDecision("CI has a non-passing commit status")
            blockers.append(f"{name} ({state})")
    if blockers:
        return ApprovalDecision("CI checks not green: " + ", ".join(blockers[:20]))
    if starved_ci is None or not pending:
        return ApprovalDecision()
    if not starved_ci.required_passing_checks <= passed:
        return ApprovalDecision("CI exception requires passing checks on every configured platform")
    for row in pending:
        if row["status"] != "queued" or row.get("conclusion") is not None:
            return ApprovalDecision("CI exception requires every unfinished check to be queued")
        if blocker := starved_ci.queued_job_blocker(row):
            return ApprovalDecision(blocker)
    attestation = starved_ci.attest()
    if isinstance(attestation, str):
        return ApprovalDecision(attestation)
    return ApprovalDecision(attestation=attestation)
