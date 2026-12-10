"""Bounded, untrusted problem reports from OpenCode leaf builders."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
import fcntl
import json
import logging
import os
from pathlib import Path
import re

from mimir._atomic import atomic_write_json


CATEGORIES = ("environment", "tooling", "spec", "credential", "other")
MAX_TEXT_CHARS = 2000
# Bound sandbox storage, evidence and the sideband of the session observation RPC.
MAX_REPORTS = 8
MAX_REPORT_BYTES = MAX_REPORTS * (12 * MAX_TEXT_CHARS + 100)
MAX_ALERTS_PER_ATTEMPT = 3
MAX_ALERTS_PER_SCAN = 10
INBOX = "worklink-problems.json"
_log = logging.getLogger(__name__)


def _report(category: object, text: object) -> dict[str, str]:
    if (not isinstance(category, str) or category not in CATEGORIES
            or not isinstance(text, str) or len(text) > MAX_TEXT_CHARS or not text.strip()
            or any(not c.isprintable() and c not in "\n\t" for c in text)):
        raise ValueError("invalid builder problem report")
    return {"category": category, "text": text.strip()}


def _reports(payload: object) -> list[dict[str, str]]:
    if not isinstance(payload, list):
        return []
    reports = []
    for item in payload[:MAX_REPORTS]:
        if isinstance(item, dict) and set(item) == {"category", "text"}:
            try:
                reports.append(_report(item["category"], item["text"]))
            except ValueError:
                continue
    return reports


def _read_inbox(home: Path) -> list[dict[str, str]]:
    from .daemon_service import read_json

    try:
        return _reports(read_json(home / INBOX, uid=os.geteuid(), mode=0o600,
                                  bound=MAX_REPORT_BYTES))
    except FileNotFoundError:
        return []


def submit_report(home: Path, category: str, text: str) -> None:
    """Update the sandbox-local inbox without using the heavy-job service."""
    from .daemon_service import directory_fd

    report = _report(category, text)
    with directory_fd(home) as fd:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        reports = _read_inbox(home)
        if report in reports:
            return
        if len(reports) >= MAX_REPORTS:
            raise ValueError("builder report limit reached")
        atomic_write_json(home / INBOX, [*reports, report], indent=None)


def observe_reports(home: Path, redact: Callable[[str, int], str]) -> list[dict[str, str]]:
    """Project only validated, redacted report fields across the executor RPC."""
    try:
        return [
            {"category": report["category"],
             "text": redact(report["text"], 4 * MAX_TEXT_CHARS)[:MAX_TEXT_CHARS]}
            for report in _read_inbox(home)
        ]
    except (OSError, ValueError, RecursionError):
        # Unreadable or malformed inboxes cannot affect session lifecycle.
        return []


def evidence_root(home: Path) -> Path:
    return home / "state" / "worklink" / "evidence" / "builder-reports"


def _read_evidence(path: Path) -> list[dict[str, str]]:
    try:
        with path.open("rb") as stream:
            raw = stream.read(MAX_REPORT_BYTES + 1)
    except FileNotFoundError:
        return []
    if len(raw) > MAX_REPORT_BYTES:
        raise ValueError("builder report evidence exceeds its size bound")
    return _reports(json.loads(raw))


def record_reports(home: Path, issue: int, attempt: int, payload: object) -> None:
    """Keep each distinct report once, in first-observed order, across reattach."""
    incoming = _reports(payload)
    if not incoming:
        return
    root = evidence_root(home)
    root.mkdir(parents=True, exist_ok=True)
    path = root / f"{issue}-{attempt}.json"
    with path.with_suffix(".lock").open("a") as lock:
        # A concurrent observation can retry the same inbox on its next poll.
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        previous = _read_evidence(path)
        reports = list(previous)
        for report in incoming:
            if report not in reports and len(reports) < MAX_REPORTS:
                reports.append(report)
        if reports != previous:
            atomic_write_json(path, reports, indent=None)


async def forward_builder_reports(home: Path) -> None:
    """Send bounded notices from private controller evidence, independently of builds."""
    from mimir.tools.operator_alert import send_operator_notice

    remaining = MAX_ALERTS_PER_SCAN
    for path in sorted(evidence_root(home).glob("*.json")):
        match = re.fullmatch(r"([1-9][0-9]*)-([1-9][0-9]*)\.json", path.name)
        if match is None:
            continue
        issue, attempt = match.groups()
        try:
            reports = await asyncio.to_thread(_read_evidence, path)
            for index, report in enumerate(reports[:MAX_ALERTS_PER_ATTEMPT]):
                marker = path.with_suffix(f".notice-{index}")
                try:
                    # Reserve before exporting: a retry or restart must not
                    # duplicate a send whose delivery could not be confirmed.
                    with marker.open("xb"):
                        pass
                except FileExistsError:
                    continue
                notice = (
                    f"Worklink #{issue}, attempt {attempt} — untrusted builder report "
                    f"({report['category']})\n\n{report['text']}"
                )
                try:
                    async with asyncio.timeout(5):
                        delivered = await send_operator_notice(notice, integrity="untrusted")
                    if not delivered:
                        # False means there was no configured delivery attempt.
                        marker.unlink()
                        return
                except Exception:
                    _log.warning("Worklink builder notice delivery could not be confirmed")
                remaining -= 1
                if not remaining:
                    return
        except (OSError, ValueError, RecursionError):
            _log.warning("Worklink builder report evidence could not be forwarded")
