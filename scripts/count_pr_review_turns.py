#!/usr/bin/env python3
"""Compare per-head automatic review counts from Mimir's events.jsonl.

Example (UTC dates; --until is exclusive):
    python scripts/count_pr_review_turns.py logs/events.jsonl \
        --since 2026-11-24 --until 2026-12-10
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path


REVIEW_TRIGGERS = frozenset({
    "pr_opened", "pr_synchronize", "pr_review_requested", "pr_checks_completed",
    "pr_ci_starved_retry",
})


def utc_datetime(value: str) -> datetime:
    timestamp = datetime.fromisoformat(value)
    return timestamp.astimezone(timezone.utc) if timestamp.tzinfo else timestamp.replace(
        tzinfo=timezone.utc,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path, help="Path to events.jsonl")
    parser.add_argument("--since", type=utc_datetime, help="Inclusive ISO-8601 date or timestamp")
    parser.add_argument("--until", type=utc_datetime, help="Exclusive ISO-8601 date or timestamp")
    args = parser.parse_args()

    per_head: dict[tuple[str, int, str], list[str]] = defaultdict(list)
    malformed_lines = missing_head = 0
    with args.log.open(encoding="utf-8") as stream:
        for line in stream:
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                malformed_lines += 1
                continue
            if not isinstance(event, dict) or event.get("type") != "turn_completed":
                continue
            if args.since or args.until:
                try:
                    at = utc_datetime(event.get("timestamp", ""))
                except (TypeError, ValueError):
                    malformed_lines += 1
                    continue
                if (args.since and at < args.since) or (args.until and at >= args.until):
                    continue
            # batch_size=1 today. In a larger batch, count a turn once per
            # head and retain the distinct trigger types for that head.
            per_turn: dict[tuple[str, int, str], set[str]] = defaultdict(set)
            items = event.get("items")
            if not isinstance(items, list):
                continue
            for item in items:
                trigger = item.get("event_type") if isinstance(item, dict) else None
                if not isinstance(trigger, str) or trigger not in REVIEW_TRIGGERS:
                    continue
                repo = item.get("repo")
                number = item.get("number")
                head = item.get("head_sha") or item.get("new_head")
                if (
                    not isinstance(repo, str) or not repo or type(number) is not int
                    or number < 1 or not isinstance(head, str) or not head
                ):
                    missing_head += 1
                    continue
                per_turn[repo.casefold(), number, head].add(trigger)
            for key, triggers in per_turn.items():
                per_head[key].append(" + ".join(sorted(triggers)))

    turns = sum(map(len, per_head.values()))
    extra = turns - len(per_head)
    repeats = [triggers for triggers in per_head.values() if len(triggers) > 1]
    print(f"{turns} review-trigger turns for {len(per_head)} distinct PR heads")
    print(f"Heads reviewed more than once: {len(repeats)}")
    print(f"{extra} extra review turns ({extra / turns if turns else 0:.1%})")
    patterns = Counter(tuple(sorted(Counter(triggers).items())) for triggers in repeats)
    for pattern, count in sorted(patterns.items(), key=lambda row: (-row[1], row[0])):
        label = " + ".join(f"{name} ×{times}" if times > 1 else name for name, times in pattern)
        print(f"  {count:>4}  {label}")
    if malformed_lines or missing_head:
        print(f"Skipped malformed lines: {malformed_lines}; review items without a PR head: {missing_head}")


if __name__ == "__main__":
    main()
