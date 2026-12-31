"""Bounded response bodies for conditional GitHub REST reads."""

from __future__ import annotations

import re
from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass
from sys import getsizeof
from threading import Lock
from urllib.parse import parse_qs, urlsplit

from .github_identity import credential_fingerprint

_ETAG = re.compile(r'(?:W/)?"[!#-~\x80-\xff]+"')
_NEXT_PAGE = re.compile(r';\s*rel="next"')
_Key = tuple[str, str, str]


@dataclass(frozen=True, slots=True)
class SavedResponse:
    etag: str
    raw: bytes
    content_type: str


@dataclass(frozen=True, slots=True)
class ConditionalGet:
    key: _Key
    saved: SavedResponse | None

    @property
    def etag(self) -> str | None:
        return self.saved.etag if self.saved is not None else None

    def revalidated(self, headers: Mapping[str, str]) -> SavedResponse | None:
        """Use only the snapshot whose validator was sent on this request."""
        saved = self.saved
        if saved is None:
            return None
        etag = headers.get("ETag")
        if etag is not None and etag.removeprefix("W/") != saved.etag.removeprefix("W/"):
            return None
        return saved


def _full_last_page(url: str, payload: dict | list, link: str) -> bool:
    if _NEXT_PAGE.search(link):
        return False
    params = parse_qs(urlsplit(url).query)
    if isinstance(payload, list):
        rows = (payload,)
    elif "per_page" in params or "page" in params or "total_count" in payload:
        # GitHub also wraps lists (e.g. check_runs, jobs, items) in an object.
        rows = payload.values()
    else:
        return False
    page_size = params.get("per_page", ["30"])[0]
    if not re.fullmatch(r"[1-9][0-9]{0,2}", page_size):
        return True
    size = min(int(page_size), 100)
    # A full last page can gain a next link without changing its body or ETag.
    return any(isinstance(batch, list) and len(batch) >= size for batch in rows)


class GitHubETagCache:
    """Keep immutable bytes, and never hold the lock over I/O or decoding."""

    def __init__(
        self, *, max_entries: int = 512, max_bytes: int = 16 * 1024**2, max_body_bytes: int = 256 * 1024,
    ) -> None:
        self._max_entries = max_entries
        self._max_bytes = max_bytes
        self._max_body_bytes = max_body_bytes
        self._lock = Lock()
        self._entries: OrderedDict[_Key, tuple[int, SavedResponse]] = OrderedDict()
        self._bytes = 0

    def begin(self, url: str, accept: str, authorization: str) -> ConditionalGet:
        key = (url, accept, credential_fingerprint(authorization))
        with self._lock:
            entry = self._entries.get(key)
            if entry is not None:
                self._entries.move_to_end(key)
        return ConditionalGet(key, entry[1] if entry is not None else None)

    def remember(
        self, get: ConditionalGet | None, status: int, headers: Mapping[str, str], raw: bytes, payload: object,
    ) -> None:
        """Record a direct, decoded 200, dropping any superseded validator."""
        if get is None or status != 200:
            return
        etag = headers.get("ETag", "")
        content_type = headers.get("Content-Type", "")
        size = sum(map(getsizeof, (*get.key, etag, raw, content_type)))
        # Cache JSON objects and arrays, leaving raw files, diffs and logs out.
        cacheable = (
            self._max_entries > 0 and size <= self._max_bytes and len(raw) <= self._max_body_bytes
            and _ETAG.fullmatch(etag) and isinstance(payload, (dict, list))
            and not _full_last_page(get.key[0], payload, headers.get("Link", ""))
        )
        with self._lock:
            previous = self._entries.pop(get.key, None)
            if previous is not None:
                self._bytes -= previous[0]
            if not cacheable:
                return
            while len(self._entries) >= self._max_entries or self._bytes + size > self._max_bytes:
                _, (evicted_size, _) = self._entries.popitem(last=False)
                self._bytes -= evicted_size
            self._entries[get.key] = size, SavedResponse(etag, raw, content_type)
            self._bytes += size


github_etag_cache = GitHubETagCache()
