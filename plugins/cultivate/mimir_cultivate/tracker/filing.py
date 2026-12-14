"""Durable, content-free filing refusals shared by the tool and tracker poller."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Literal, NotRequired, TypedDict

from mimir.poller_tracker import FILING_REFUSAL_REASONS

from .evidence import evidence_transaction
from .record import ExternalRecord


class TaintSource(TypedDict):
    label: str
    integrity: str
    integrity_effect: str
    source_event: str
    source_tool: str | None
    inherited_from_session: bool


class FilingRefusal(TypedDict):
    status: Literal["refused"]
    adapter: str
    ref: str
    url: str
    reason: str
    recorded_at: str
    taint_source: NotRequired[list[TaintSource]]
    exhausted: NotRequired[bool]


def record_filing_refusal(
    home: Path, delivery_key: str, issue: ExternalRecord, reason: str,
    *, taint_source: list[TaintSource] | None = None,
) -> None:
    if reason not in FILING_REFUSAL_REASONS:
        raise ValueError("unknown tracker filing refusal")
    outcome = FilingRefusal(
        status="refused", adapter=issue.adapter, ref=issue.ref, url=issue.url,
        reason=reason, recorded_at=datetime.now(UTC).isoformat(),
    )
    if taint_source is not None:
        outcome["taint_source"] = taint_source
    with evidence_transaction(home) as data:
        # A model can call the tool multiple times without spending another
        # attempt. Prefer the taint diagnostic if the turn also hit validation.
        prior = data["filing_refusals"].setdefault(delivery_key, outcome)
        if reason == "tainted_turn" and prior["reason"] != reason and not prior.get("exhausted"):
            data["filing_refusals"][delivery_key] = outcome


def record_filing_exhaustion(home: Path, delivery_key: str) -> None:
    with evidence_transaction(home) as data:
        data["filing_refusals"][delivery_key]["exhausted"] = True


def deferral_comment(reason: str) -> str:
    return f"Filing deferred: {reason}; will retry"


def claim_deferral_comment(home: Path, issue: str, reason: str) -> bool:
    """Reserve the one permitted POST before calling an API with no idempotency key."""
    with evidence_transaction(home) as data:
        if issue in data["filing_comments"]:
            return False
        data["filing_comments"][issue] = reason
        return True
