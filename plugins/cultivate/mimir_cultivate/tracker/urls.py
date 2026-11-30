"""GitHub issue URL validation and narrowly case-insensitive comparison."""

from __future__ import annotations

import re

from mimir.poller_tracker import safe_url

_GITHUB_ISSUE_URL = re.compile(
    r"https://github\.com/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)/issues/([1-9][0-9]*)"
)


def github_issue_url(url: object, ref: str) -> str | None:
    """Keep GitHub's spelling, but refuse redirects, transfers and other issues."""
    url = safe_url(url, ref)
    if url is None:
        return None
    match = _GITHUB_ISSUE_URL.fullmatch(url)
    repo, _, number = ref.partition("#")
    if (match is None or f"{match[1]}/{match[2]}".casefold() != repo.casefold()
            or match[3] != number):
        return None
    return url


def issue_urls_equal(left: str, right: str) -> bool:
    """Ignore only GitHub owner/repository casing; everything else stays exact."""
    if left == right:
        return True
    a = _GITHUB_ISSUE_URL.fullmatch(left)
    b = _GITHUB_ISSUE_URL.fullmatch(right)
    if a is None or b is None:
        return False
    return (a[1].casefold() == b[1].casefold()
            and a[2].casefold() == b[2].casefold()
            and a[3] == b[3])
