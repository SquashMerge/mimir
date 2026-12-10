"""Summarize per-tier timings from a heavy-run lease metrics file."""
from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import sys
import time


def p95(values: list[float]) -> str:
    if not values:
        return "n/a"
    return f"{sorted(values)[math.ceil(0.95 * len(values)) - 1]:.2f}s"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lock", nargs="?", default=os.getenv("MIMIR_HEAVY_LOCK_FILE"),
                        help="lease base path (defaults to MIMIR_HEAVY_LOCK_FILE)")
    parser.add_argument("--days", type=int, help="look back this many days (default: all records)")
    args = parser.parse_args()
    if not args.lock:
        parser.error("supply the lease base path or set MIMIR_HEAVY_LOCK_FILE")
    if args.days is not None and args.days < 1:
        parser.error("--days must be positive")
    cutoff = time.time() - 86400 * args.days if args.days is not None else 0
    tiers = {tier: [] for tier in ("small", "medium", "large")}
    skipped = 0
    try:
        with Path(args.lock + ".metrics").open(encoding="utf-8", errors="replace") as source:
            for line in source:
                try:
                    job = json.loads(line)
                    jobs = tiers[job["tier"]]
                    timestamp, wait_s, run_s = job["time"], job["wait_s"], job["run_s"]
                    if timestamp >= cutoff and run_s is not None:
                        if not all(math.isfinite(value) and value >= 0 for value in (wait_s, run_s)):
                            raise ValueError("invalid duration")
                        jobs.append((wait_s, run_s, job["cap_killed"] is True))
                except (KeyError, TypeError, ValueError, OverflowError, RecursionError):
                    skipped += 1
    except OSError as exc:
        parser.exit(1, f"{exc}\n")
    if skipped:
        print(f"Skipped {skipped} malformed metrics record(s)", file=sys.stderr)
    for tier, jobs in tiers.items():
        waits = [wait for wait, _, _ in jobs]
        runs = [run for _, run, _ in jobs]
        print(f"{tier}: {len(jobs)} jobs, p95 wait {p95(waits)}, p95 run {p95(runs)}")
    small = tiers["small"]
    hits = sum(cap_killed for _, _, cap_killed in small)
    rate = f"{hits / len(small):.1%}" if small else "n/a"
    print(f"small cap-hit rate: {hits}/{len(small)} ({rate}); p95 wait target <120s")


if __name__ == "__main__":
    main()
