from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest

from mimir.github_etags import GitHubETagCache

_URL = "https://api.github.com/test"
_ACCEPT = "application/vnd.github+json"
_AUTHORIZATION = "Bearer test-credential"


def _store(cache, url, tag, payload):
    view = cache.begin(url, _ACCEPT, _AUTHORIZATION)
    cache.remember(view, 200, {"ETag": tag}, json.dumps(payload).encode(), payload)


def test_etag_entry_cap_evicts_least_recently_used_key():
    cache = GitHubETagCache(max_entries=2)
    _store(cache, f"{_URL}/1", '"one"', {"id": 1})
    _store(cache, f"{_URL}/2", '"two"', {"id": 2})
    assert cache.begin(f"{_URL}/1", _ACCEPT, _AUTHORIZATION).etag == '"one"'
    _store(cache, f"{_URL}/3", '"three"', {"id": 3})
    assert cache.begin(f"{_URL}/1", _ACCEPT, _AUTHORIZATION).etag == '"one"'
    assert cache.begin(f"{_URL}/2", _ACCEPT, _AUTHORIZATION).etag is None
    assert cache.begin(f"{_URL}/3", _ACCEPT, _AUTHORIZATION).etag == '"three"'


def test_etag_byte_cap_evicts_entries_and_also_bounds_keys_and_metadata():
    cache = GitHubETagCache(max_entries=20, max_bytes=2000)
    _store(cache, f"{_URL}/1", '"one"', {"body": "a" * 1024})
    assert cache.begin(f"{_URL}/1", _ACCEPT, _AUTHORIZATION).etag == '"one"'
    _store(cache, f"{_URL}/2", '"two"', {"body": "b" * 1024})
    assert cache.begin(f"{_URL}/1", _ACCEPT, _AUTHORIZATION).etag is None
    assert cache.begin(f"{_URL}/2", _ACCEPT, _AUTHORIZATION).etag == '"two"'
    _store(cache, f"{_URL}/3", '"' + "c" * 2000 + '"', {"id": 3})
    assert cache.begin(f"{_URL}/3", _ACCEPT, _AUTHORIZATION).etag is None
    assert cache.begin(f"{_URL}/2", _ACCEPT, _AUTHORIZATION).etag == '"two"'


@pytest.mark.parametrize("etag,payload", [
    ('"large"', {"body": "a" * 1024}),
    ('"diff"', "diff --git a/foo b/foo"),
    ("", {"id": 1}),
    ('"one", "two"', {"id": 1}),
])
def test_etag_unusable_200_does_not_keep_a_superseded_validator(etag, payload):
    cache = GitHubETagCache(max_body_bytes=256)
    _store(cache, _URL, '"old"', {"id": 0})
    assert cache.begin(_URL, _ACCEPT, _AUTHORIZATION).etag == '"old"'
    _store(cache, _URL, etag, payload)
    assert cache.begin(_URL, _ACCEPT, _AUTHORIZATION).etag is None


def test_etag_key_does_not_keep_the_authorization_value():
    cache = GitHubETagCache()
    _store(cache, _URL, '"tag"', {"id": 1})
    assert "test-credential" not in repr(cache.begin(_URL, _ACCEPT, _AUTHORIZATION))


@pytest.mark.parametrize("status", [204, 302, 304, 403, 404, 503])
def test_only_a_200_can_replace_a_saved_etag(status):
    cache = GitHubETagCache()
    _store(cache, _URL, '"saved"', {"id": 1})
    request = cache.begin(_URL, _ACCEPT, _AUTHORIZATION)
    cache.remember(request, status, {"ETag": '"other"'}, b'{"id": 2}', {"id": 2})
    assert cache.begin(_URL, _ACCEPT, _AUTHORIZATION).etag == '"saved"'


def test_etag_full_last_page_discards_its_previous_validator():
    cache = GitHubETagCache()
    path = f"{_URL}?per_page=2"
    _store(cache, path, '"short"', [{"id": 1}])
    assert cache.begin(path, _ACCEPT, _AUTHORIZATION).etag == '"short"'
    _store(cache, path, '"full"', [{"id": 1}, {"id": 2}])
    assert cache.begin(path, _ACCEPT, _AUTHORIZATION).etag is None


@pytest.mark.parametrize("page_size", ["200", "invalid", "0"])
def test_etag_last_page_is_not_saved_when_github_picks_the_page_size(page_size):
    # GitHub returns at most 100 rows, and picks a size itself for an invalid one.
    cache = GitHubETagCache()
    path = f"{_URL}?per_page={page_size}"
    _store(cache, path, '"full"', [{"id": n} for n in range(100)])
    assert cache.begin(path, _ACCEPT, _AUTHORIZATION).etag is None


def test_etag_replacing_an_entry_frees_its_bytes():
    cache = GitHubETagCache(max_bytes=3000)
    _store(cache, f"{_URL}/kept", '"kept"', {"id": 0})
    for number in range(10):
        _store(cache, f"{_URL}/busy", f'"{number}"', {"body": "a" * 1024})
    assert cache.begin(f"{_URL}/kept", _ACCEPT, _AUTHORIZATION).etag == '"kept"'


def test_etag_full_wrapped_last_page_uses_githubs_default_page_size():
    cache = GitHubETagCache()
    _store(cache, _URL, '"full"', {"total_count": 30, "check_runs": [{"id": n} for n in range(30)]})
    assert cache.begin(_URL, _ACCEPT, _AUTHORIZATION).etag is None


def test_etag_304_uses_snapshot_sent_before_concurrent_replacement():
    cache = GitHubETagCache()
    _store(cache, _URL, '"before"', {"id": 1})
    sent, updated = Event(), Event()

    def read():
        request = cache.begin(_URL, _ACCEPT, _AUTHORIZATION)
        assert request.etag == '"before"'
        sent.set()
        assert updated.wait(5)
        assert request.revalidated({"ETag": '"after"'}) is None
        return request.revalidated({"ETag": '"before"'})

    with ThreadPoolExecutor(max_workers=1) as executor:
        pending = executor.submit(read)
        assert sent.wait(5)
        try:
            _store(cache, _URL, '"after"', {"id": 2})
        finally:
            updated.set()
        response = pending.result(timeout=5)
    assert response is not None and json.loads(response.raw) == {"id": 1}
    assert cache.begin(_URL, _ACCEPT, _AUTHORIZATION).etag == '"after"'
