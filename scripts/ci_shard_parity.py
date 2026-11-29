#!/usr/bin/env python3
"""Stable file-hash pytest partitioning and fail-closed CI aggregate checks.

Load with ``python -m pytest -p scripts.ci_shard_parity --ci-shard N
--ci-shards 4 --ci-shard-manifests DIR``. Each xdist worker records the full
collection before partitioning and the selected IDs from the actual test run.
The aggregate compares every worker's manifest, not just collection counts.
Running this file as a CLI needs only the standard library.
"""

from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path


def shard_for(nodeid: str, shards: int) -> int:
    """Keep a file's fixtures together; never use Python's randomized hash()."""
    filename = nodeid.split("::", 1)[0]
    return int.from_bytes(hashlib.sha256(filename.encode()).digest(), "big") % shards + 1


def pytest_addoption(parser) -> None:
    group = parser.getgroup("ci-sharding")
    group.addoption("--ci-shard", type=int, required=True)
    group.addoption("--ci-shards", type=int, required=True)
    group.addoption("--ci-shard-manifests", type=Path, required=True)


def pytest_configure(config) -> None:
    # Keep pytest optional for the aggregate's stdlib-only CLI.
    import pytest

    shard = config.getoption("--ci-shard")
    shards = config.getoption("--ci-shards")
    if not 1 <= shard <= shards:
        raise pytest.UsageError("require 1 <= --ci-shard <= --ci-shards")

    class Partition:
        @pytest.hookimpl(wrapper=True, tryfirst=True)
        def pytest_collection_modifyitems(self, session, config, items):
            # Outermost wrapper: partition AFTER other selection hooks finish.
            result = yield
            full = sorted(item.nodeid for item in items)
            selected = [item for item in items if shard_for(item.nodeid, shards) == shard]
            deselected = [item for item in items if shard_for(item.nodeid, shards) != shard]
            items[:] = selected
            config.hook.pytest_deselected(items=deselected)
            directory = config.getoption("--ci-shard-manifests")
            directory.mkdir(parents=True, exist_ok=True)
            worker = getattr(config, "workerinput", {}).get("workerid", "master")
            (directory / f"shard-{shard}-{worker}.json").write_text(
                json.dumps({
                    "shard": shard, "shards": shards, "full": full,
                    "selected": sorted(item.nodeid for item in selected),
                }) + "\n",
                encoding="utf-8",
            )
            return result

    config.pluginmanager.register(Partition(), "ci-file-hash-partition")


def check_needs(needs: dict, core_job: str, shard_job: str) -> None:
    """Missing, skipped, cancelled and failed prerequisites must all fail."""
    if set(needs) != {core_job, shard_job}:
        raise ValueError("aggregate prerequisite jobs do not match the expected core and shards")
    if any(job.get("result") != "success" for job in needs.values()):
        raise ValueError("every core and shard job must succeed")


def check_parity(directory: Path, shards: int) -> tuple[int, list[int]]:
    """Require all shards, identical full selections, and exact disjoint union."""
    if shards < 1:
        raise ValueError("shards must be positive")
    full = None
    selections: dict[int, list[str]] = {}
    for path in sorted(directory.glob("*.json")):
        manifest = json.loads(path.read_text(encoding="utf-8"))
        shard = manifest["shard"]
        if type(shard) is not int or not 1 <= shard <= shards or manifest["shards"] != shards:
            raise ValueError(f"invalid shard metadata: {path.name}")
        collected, selected = manifest["full"], manifest["selected"]
        if not isinstance(collected, list) or not isinstance(selected, list):
            raise ValueError("test IDs must be lists")
        if not all(isinstance(nodeid, str) for nodeid in collected + selected):
            raise ValueError("test IDs must be strings")
        if full is None:
            full = collected
        if collected != full:
            raise ValueError("unsharded collections differ between workers or shards")
        if shard in selections and selections[shard] != selected:
            raise ValueError("workers disagree on shard selection")
        selections[shard] = selected
    if set(selections) != set(range(1, shards + 1)):
        raise ValueError("missing shard manifests")
    if not full or len(full) != len(set(full)):
        raise ValueError("unsharded collection is empty or contains duplicate IDs")
    combined = [nodeid for selected in selections.values() for nodeid in selected]
    if Counter(combined) != Counter(full):
        raise ValueError("shard union differs from unsharded collection (missing or duplicate IDs)")
    for shard, selected in selections.items():
        if not selected or any(shard_for(nodeid, shards) != shard for nodeid in selected):
            raise ValueError("empty shard or test assigned to the wrong shard")
    return len(full), [len(selections[shard]) for shard in range(1, shards + 1)]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    needs = commands.add_parser("needs")
    needs.add_argument("--core-job", required=True)
    needs.add_argument("--shard-job", required=True)
    parity = commands.add_parser("parity")
    parity.add_argument("directory", type=Path)
    parity.add_argument("--shards", type=int, required=True)
    args = parser.parse_args()
    try:
        if args.command == "needs":
            check_needs(json.loads(os.environ["NEEDS_JSON"]), args.core_job, args.shard_job)
        else:
            total, counts = check_parity(args.directory, args.shards)
            message = f"Shard parity: {total} unique test IDs; shard counts: {counts}"
            print(message)
            if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
                with open(summary, "a", encoding="utf-8") as stream:
                    stream.write(message + "\n")
    except (ValueError, KeyError, TypeError, OSError) as exc:
        parser.exit(1, f"CI aggregate failed: {exc}\n")


if __name__ == "__main__":
    main()
