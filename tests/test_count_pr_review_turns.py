from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys


def test_review_turn_counts_and_patterns(tmp_path):
    script = Path(__file__).resolve().parents[1] / "scripts" / "count_pr_review_turns.py"
    log = tmp_path / "events.jsonl"
    fields = {"repo": "owner/repo", "number": 42, "head_sha": "head"}
    opened = dict(fields, event_type="pr_opened")
    completed = dict(fields, event_type="pr_checks_completed")
    requested = dict(fields, event_type="pr_review_requested")
    rows = [
        {"items": [opened, opened]},  # Coalesced copies within one turn.
        {"items": [completed]},
        {"items": [dict(requested, head_sha="new")]},
        {"items": [dict(requested, repo="other/repo")]},
        {"items": [dict(requested, number=43, head_sha=None, new_head="head")]},
        {"items": [dict(requested, head_sha=None)]},
        {"items": [dict(fields, event_type="issue_comment")]},
        {"items": [completed], "type": "turn_failed"},
        {"items": [completed], "timestamp": "2026-12-10T00:00:00Z"},
        {"items": [completed], "timestamp": "2026-11-23T23:59:59Z"},
    ]
    log.write_text("".join(
        json.dumps({"type": "turn_completed", "timestamp": "2026-11-24T00:00:00Z", **row}) + "\n"
        for row in rows
    ) + "{")
    result = subprocess.run(
        [sys.executable, str(script), str(log), "--since", "2026-11-24", "--until", "2026-12-10"],
        check=True, capture_output=True, text=True,
    )
    assert result.stdout.splitlines() == [
        "5 review-trigger turns for 4 distinct PR heads",
        "Heads reviewed more than once: 1",
        "1 extra review turns (20.0%)",
        "     1  pr_checks_completed + pr_opened",
        "Skipped malformed lines: 1; review items without a PR head: 1",
    ]
