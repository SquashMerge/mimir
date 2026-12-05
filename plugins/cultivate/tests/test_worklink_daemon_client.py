"""Bounded message projections; all inputs and transports are fixture-owned."""
from __future__ import annotations

import hashlib
import inspect
import json
import textwrap

import pytest

from mimir_cultivate.worklink import daemon_client
from mimir_cultivate.worklink.daemon_client import (
    DaemonClientError, MessageMetadata, OpenCodeDaemonClient, _MessageJSON,
)
from tests.worklink_daemon_fixtures import FakeOpenCodeDaemon, SyntheticFault


class Chunks:
    def __init__(self, raw, chunk_size=7):
        self.raw, self.chunk_size = raw, chunk_size

    async def iter_chunked(self, size):
        for offset in range(0, len(self.raw), self.chunk_size):
            yield self.raw[offset:offset + self.chunk_size]


def mutant(function, before, after):
    """Compile one guard mutation in memory; monkeypatch restores production."""
    source = textwrap.dedent(inspect.getsource(function))
    assert source.count(before) == 1
    namespace = dict(function.__globals__)
    exec(compile(source.replace(before, after), "<message-security-mutant>", "exec"), namespace)
    return namespace[function.__name__]


@pytest.mark.parametrize("chunk_size", [1, 7, 16384])
async def test_streaming_projection_discards_bodies_but_hashes_exact_message(chunk_size):
    message = {
        "id": "msg_1", "time": {"created": 1}, "type": "assistant",
        "content": [{"text": 'é😀\n"\\' * 1000}, *[{"text": "small"} for _ in range(1000)]],
    }
    encoded = json.dumps(message, ensure_ascii=False).encode()
    raw = b'{"data":[' + encoded + b'], "cursor":{"previous":null,"next":null}}'
    parser = _MessageJSON(Chunks(raw, chunk_size), 1024)
    page = await parser.read()
    projected = page["data"][0]
    assert isinstance(projected, MessageMetadata)
    assert projected == {key: message[key] for key in ("id", "time", "type")}
    assert projected.size == len(encoded)
    assert projected.sha256 == hashlib.sha256(encoded).hexdigest()
    assert parser.size == len(raw)
    assert parser.retained < 1024


@pytest.mark.parametrize("body", [
    b'"unterminated', b'"bad\\q"', b'"bad\\u12xz"', b'"control\x01"', b'"\xff"',
    b'[1,]', b'{"a":}', b'NaN', b'Infinity', b'true false',
    b'[' * 66 + b'0' + b']' * 66,
    b'1' * 1025,
])
async def test_discarded_body_still_requires_valid_json(body):
    raw = b'{"data":[{"id":"msg_1","type":"assistant","time":{"created":1},"content":' + body + b'}]}'
    with pytest.raises(DaemonClientError, match="invalid JSON"):
        await _MessageJSON(Chunks(raw), 1024).read()


@pytest.mark.parametrize("raw", [
    b'{"data":[]} trailing',
    b'{"data":[{"id":"msg_1","id":"msg_2"}]}',
    b'{"data":[1]}',
    b'{"data":',
    b'{"data"=[]}',
])
async def test_invalid_projection_document_fails_closed(raw):
    with pytest.raises(DaemonClientError, match="invalid JSON"):
        await _MessageJSON(Chunks(raw), 1024).read()


@pytest.mark.parametrize("bound", ["wire", "metadata"])
async def test_streaming_projection_bounds(bound, monkeypatch):
    raw = json.dumps({"data": [{"id": "msg_1", "type": "assistant",
        "content": "x" * 4096, "time": {"created": 1}}]}).encode()
    if bound == "wire":
        monkeypatch.setattr(daemon_client, "MAX_HISTORY_BYTES", len(raw) - 1)
        reason, limit = "session history exceeds bound", 1024
    else:
        reason, limit = "item too large", 8
    with pytest.raises(DaemonClientError, match=reason):
        await _MessageJSON(Chunks(raw), limit).read()


@pytest.mark.parametrize("fault", [
    SyntheticFault(status=401, body=b'{"data":[],"cursor":{"previous":null,"next":null}}'),
    SyntheticFault(body=b'{"data":[],"cursor":{"previous":null,"next":null}}', content_type="text/plain"),
    SyntheticFault(body=b'{"data":[],"cursor":{"next":17}}'),
])
async def test_message_projection_checks_transport_and_cursor(fault):
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        sid = (await client.create_session(directory="/fixture", model={
            "providerID": "openai", "id": "test"}, permissions=[]))["data"]["id"]
        daemon.faults[("GET", f"/api/session/{sid}/message")].append(fault)
        with pytest.raises(DaemonClientError):
            await client.messages(sid, metadata_only=True)


async def test_non_message_endpoint_keeps_one_mib_transport_bound():
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        daemon.faults[("GET", "/api/info")].append(SyntheticFault(
            body=json.dumps({"version": "x" * (2 * 1024 * 1024)}).encode()))
        with pytest.raises(DaemonClientError, match="item too large"):
            await client.info()


@pytest.mark.parametrize("method,before,after,case", [
    ("_peek", "if self.size > MAX_HISTORY_BYTES:", "if False:", "wire"),
    ("_charge", "if self.retained > self.bound:", "if False:", "metadata"),
    ("_value", "if depth > 64:", "if False:", "depth"),
    ("_value", "if key in result:", "if False:", "duplicate"),
    ("_value", "if len(parts) > 1024:", "if False:", "scalar"),
    ("_value", "parse_constant=_invalid_constant", "parse_constant=lambda _: None", "constant"),
    ("_expect", "if await self._peek() != expected:", "if False:", "delimiter"),
    ("_string", """if escape not in {'"', "\\\\", "/", "b", "f", "n", "r", "t", "u"}:""",
     "if False:", "escape"),
    ("_string", 'if await self._peek() not in set("0123456789abcdefABCDEF"):', "if False:", "unicode"),
    ("read", "if await self._peek():", "if False:", "trailing"),
])
async def test_projection_guard_mutations_are_killed(monkeypatch, method, before, after, case):
    monkeypatch.setattr(_MessageJSON, method, mutant(getattr(_MessageJSON, method), before, after))
    # Reuse the very same acceptance assertion; permissive production must make
    # it fail, rather than merely produce a different error diagnostic.
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        if case in {"wire", "metadata"}:
            await test_streaming_projection_bounds(case, monkeypatch)
        elif case in {"duplicate", "delimiter", "trailing"}:
            raw = {"duplicate": b'{"data":[{"id":"msg_1","id":"msg_2"}]}',
                   "delimiter": b'{"data"=[]}', "trailing": b'{"data":[]} trailing'}[case]
            await test_invalid_projection_document_fails_closed(raw)
        else:
            body = {"depth": b'[' * 66 + b'0' + b']' * 66, "scalar": b'1' * 1025,
                    "constant": b'NaN', "escape": b'"bad\\q"', "unicode": b'"bad\\u12xz"'}[case]
            await test_discarded_body_still_requires_valid_json(body)


@pytest.mark.parametrize("guard,fault", [
    ("if response.status != 200:", SyntheticFault(
        status=401, body=b'{"data":[],"cursor":{"previous":null,"next":null}}')),
    ('if response.content_type != "application/json":', SyntheticFault(
        body=b'{"data":[],"cursor":{"previous":null,"next":null}}', content_type="text/plain")),
])
async def test_projection_transport_guard_mutations_are_killed(monkeypatch, guard, fault):
    monkeypatch.setattr(OpenCodeDaemonClient, "_message_metadata", mutant(
        OpenCodeDaemonClient._message_metadata, guard, "if False:"))
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        await test_message_projection_checks_transport_and_cursor(fault)


async def test_non_message_transport_bound_mutation_is_killed(monkeypatch):
    monkeypatch.setattr(OpenCodeDaemonClient, "_read", mutant(OpenCodeDaemonClient._read,
        "if len(body) + len(chunk) > self._bound:", "if False:"))
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        await test_non_message_endpoint_keeps_one_mib_transport_bound()
