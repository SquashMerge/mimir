"""Deterministic prompt rendering for tracker poller turns.

The prompt is rendered twice, once by the poller and once by the attestor, and
the host accepts the item only when the two are byte-identical after redaction.
Rendering therefore depends only on the issue and the deployment's factory-epic
policy (passed to the poller too): authors appear as actor ids, never display
names, and both renders share fixed caps and a header-derived thread budget.
"""

from __future__ import annotations

import json
import re
from datetime import UTC
from importlib.resources import files
from typing import Mapping

from mimir.poller_tracker import safe_actor
from mimir.pollers import POLLER_PROMPT_CHARS, parse_poller_prompt_chars

from ..worklink.planning import EPIC_TEMPLATE_MARKDOWN, LEAF_TEMPLATE_MARKDOWN
from .thread import Comment, TrackerIssue

BEGIN_MARKER = "--- BEGIN ATTESTED TRACKER THREAD ---"
END_MARKER = "--- END ATTESTED TRACKER THREAD ---"
# Both poller and attestor use the shipped definition, never operator overrides
# or subprocess-supplied budgets. Share the host's validation and default.
_POLLER_DEFINITION = json.loads(
    files("mimir_cultivate").joinpath("defaults/skills/tracker-poller/pollers.json")
    .read_text(encoding="utf-8")
)
TRACKER_PROMPT_CHARS = parse_poller_prompt_chars(next(
    entry for entry in _POLLER_DEFINITION["pollers"] if entry["name"] == "tracker-poller"
).get("prompt_chars", POLLER_PROMPT_CHARS))
# The body ceiling is further reduced by the rendered header and comment reserve.
BODY_CHARS = TRACKER_PROMPT_CHARS
COMMENT_CHARS = 4000
COMMENT_RESERVE_CHARS = 2000
PROMPT_MARGIN_CHARS = 128
TITLE_CHARS = 200

_MARKER_RE = re.compile(r"--- (?:BEGIN|END) ATTESTED TRACKER THREAD ---")
_ACTOR_FALLBACK = "unknown"

_COMMON_RULES = (
    "Use only the tracker_file_work, tracker_comment and tracker_set_state tools for "
    "this issue. Never put internal tracker ids or work-queue ids in a comment."
)

TRIAGE_HEADER = f"""Tracker triage: {{adapter}} {{ref}} ({{url}})
External ref: {{external_ref}}

A trusted person assigned this tracker issue to you. Decide exactly one outcome:
1. No work is needed: reply with tracker_comment explaining why.
2. It needs clarification: ask on the issue with tracker_comment.
3. One leaf: call tracker_file_work with kind "leaf" and a description in this template.
{{epic_guidance}}
Acceptance criteria describe the change and its tests, never PR publication. Worklink
commits, pushes and opens the PR after its gate, and adds the tracker closing line
(`Closes #N` / `Fixes KEY`) itself. Put reviewer or PR-description requests from the
tracker issue in Worklink notes, or specify content for `.worklink-pr-body.md`, not
as acceptance checklist items.

{_COMMON_RULES}

Leaf template:
{LEAF_TEMPLATE_MARKDOWN}

Epic template:
{EPIC_TEMPLATE_MARKDOWN}"""

UPDATE_HEADER = f"""Tracker update: {{adapter}} {{ref}} ({{url}})
External ref: {{external_ref}}

The work for this tracker issue is already filed. Do not file new work. You may reply
once with tracker_comment if the new activity needs an answer.

{_COMMON_RULES}"""

_HEADERS = {"triage": TRIAGE_HEADER, "update": UPDATE_HEADER}


def _flat(text: str, limit: int) -> str:
    return " ".join(_MARKER_RE.sub("[marker removed]", text).split())[:limit]


def _truncation_marker(omitted: int) -> str:
    return f" [truncated: {omitted} more characters — ask the author to split it]"


def _text(text: str, limit: int) -> str:
    """Cap cleaned text, including the counted marker in the budget."""
    cleaned = _MARKER_RE.sub("[marker removed]", text).strip()
    if len(cleaned) <= limit:
        return cleaned
    # Reserve the largest possible count; trimming can only shorten the marker.
    marker = _truncation_marker(len(cleaned))
    if limit < len(marker):
        raise ValueError("Tracker prompt budget cannot fit a truncation marker")
    prefix = cleaned[:limit - len(marker)].rstrip()
    return prefix + _truncation_marker(len(cleaned) - len(prefix))


def _actor(actor_id: str | None) -> str:
    return safe_actor(actor_id) or _ACTOR_FALLBACK


def _stamp(comment: Comment) -> str:
    return comment.at.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _comment_block(comment: Comment, limit: int) -> str:
    header = f"Comment by {_actor(comment.author_id)} at {_stamp(comment)}:"
    return f"{header}\n{_text(comment.body, min(COMMENT_CHARS, limit - len(header) - 1))}"


def render_prompt(kind: str, issue: TrackerIssue, *, env: Mapping[str, str] | None = None) -> str:
    """Render the turn prompt for ``kind`` (``triage`` or ``update``)."""

    factory_epics = (env or {}).get("MIMIR_FACTORY_EPICS_ENABLED", "").strip().lower() not in {
        "0", "false", "no", "off",
    }
    epic_guidance = (
        '4. One epic: call tracker_file_work with kind "epic" and a description in this template.\n'
        "Never file child leaves; an epic is a single issue."
        if factory_epics else
        "Factory epics are disabled (MIMIR_FACTORY_EPICS_ENABLED / --no-factory-epics). "
        'File plain leaves with kind "leaf" instead, even for large issues; do not create '
        "worklink:epic issues or epic children."
    )
    header = _HEADERS[kind].format(
        adapter=issue.adapter,
        ref=issue.ref,
        url=issue.url,
        external_ref=f"{issue.adapter}:{issue.ref}",
        epic_guidance=epic_guidance,
    )
    # Count every framing newline as well as the rendered templates/identifiers.
    framing = "\n".join([header, "", BEGIN_MARKER, "", END_MARKER])
    thread_budget = TRACKER_PROMPT_CHARS - len(framing) - PROMPT_MARGIN_CHARS
    lead_header = "\n".join([
        f"Issue {issue.ref}: {_flat(issue.title, TITLE_CHARS)}",
        f"Opened by {_actor(issue.author_id)}",
        "",
        "",
    ])
    # This does not depend on comment count: new replies never displace the body.
    body_budget = min(BODY_CHARS, thread_budget - len(lead_header) - COMMENT_RESERVE_CHARS)
    lead = (lead_header + _text(issue.body, body_budget)).rstrip()

    comments = sorted(issue.comments, key=lambda c: (c.at, c.id))
    kept: list[str] = []
    used = len(lead)
    for comment in reversed(comments):
        omitted = len(comments) - len(kept) - 1
        reserve = len(f"[{omitted} earlier comments omitted]") + 2 if omitted else 0
        available = thread_budget - used - 2 - reserve
        block = _comment_block(comment, thread_budget)
        if len(block) > available:
            if kept:
                break
            # Even a long newest comment gets the fixed reserve, rather than
            # dropping it entirely. Older comments are omitted as whole blocks.
            block = _comment_block(comment, available)
        kept.append(block)
        used += 2 + len(block)
    kept.reverse()

    parts = [lead]
    if len(kept) < len(comments):
        parts.append(f"[{len(comments) - len(kept)} earlier comments omitted]")
    parts.extend(kept)
    thread = "\n\n".join(parts)
    return "\n".join([header, "", BEGIN_MARKER, thread, END_MARKER]).strip()
