"""Leaf/source binding shared by the controller and contained factory hosts."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import stat

from ..tracker.urls import issue_urls_equal


def valid_run_id(value: object) -> bool:
    return (isinstance(value, str)
            and re.fullmatch(r"[a-z0-9](?:[a-z0-9._-]*[a-z0-9])?", value) is not None
            and (not value.isdecimal() or not value.startswith("0")))


def bound_source_item(item: object, issue_id: int) -> bool:
    if (not isinstance(item, dict) or type(item.get("worklink_issue_id")) is not int
            or item["worklink_issue_id"] != issue_id):
        return False
    source = item.get("source")
    return (valid_run_id(item.get("run_id")) and isinstance(source, dict)
            and isinstance(source.get("url"), str)
            and re.fullmatch(r"https://[A-Za-z0-9._~:/?#@!$&'()*+,;=%-]+", source["url"]) is not None)


def feature_request_matches(text: str, issue_id: int, payload: str | None) -> bool:
    match = re.fullmatch(r"--autonomous --max-retries [0-9]+ (\S+)", text)
    if match is None:
        return False
    if payload is not None:
        try:
            item = json.loads(payload)
        except (ValueError, TypeError):
            return False
        if bound_source_item(item, issue_id):
            return issue_urls_equal(match[1], item["source"]["url"])
    return match[1] == f"chainlink-{issue_id}"


def admitted_source_run(
    checkout: Path, issue_id: int, attempt: int, run_id: str,
    source_reference: str | None = None,
) -> bool:
    """Read only the controller-owned mapping outside the worker-writable tree."""
    from .identities import get_identities

    if not valid_run_id(run_id):
        return False
    directory = fd = None
    try:
        directory = os.open(checkout.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        boundary = os.fstat(directory)
        if boundary.st_uid != get_identities().mimir_uid or boundary.st_mode & 0o022:
            return False
        fd = os.open("factory-source.json", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                     dir_fd=directory)
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != get_identities().mimir_uid
                or info.st_mode & 0o022 or info.st_size > 16384):
            return False
        item = json.loads(os.read(fd, 16385))
        return (item.get("issue_id") == issue_id and item.get("attempt") == attempt
                and item.get("run_id") == run_id and isinstance(item.get("source_reference"), str)
                and (source_reference is None or issue_urls_equal(item["source_reference"], source_reference)))
    except (OSError, ValueError, AttributeError):
        return False
    finally:
        if fd is not None:
            os.close(fd)
        if directory is not None:
            os.close(directory)


def factory_work_item_admitted(request: dict, item: object) -> bool:
    issue = request.get("issue")
    feature = request.get("request", {})
    if feature.get("kind") != "epic" or not isinstance(item, dict):
        return False
    if "source" not in item:
        return item.get("run_id") == f"chainlink-{issue}"
    return (bound_source_item(item, issue)
            and feature_request_matches(feature.get("text", ""), issue, json.dumps(item))
            and admitted_source_run(Path(request.get("path", "")), issue,
                request.get("attempt"), item["run_id"], item["source"]["url"]))


def resolve_source_main(argv: list[str]) -> int:
    """The installed worker interpreter owns repository command execution."""
    from .identities import get_identities
    from .backends.feature_factory import _resolve_repository_source
    import sys

    if (len(argv) != 2 or argv[0] != "--resolve-source"
            or os.geteuid() != get_identities().worklink_uid):
        print("factory source intake requires the worker identity", file=sys.stderr)
        return 1
    try:
        payload = _resolve_repository_source(Path.cwd(), argv[1])
    except Exception:
        print("factory source resolver failed", file=sys.stderr)
        return 1
    if payload is not None:
        print(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), end="")
    return 0


if __name__ == "__main__":
    import sys

    raise SystemExit(resolve_source_main(sys.argv[1:]))
