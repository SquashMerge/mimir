"""Offline credential reconciliation against the pinned credential wire contract."""
from __future__ import annotations

import argparse
import asyncio
import base64
import copy
import fcntl
import hashlib
import json
import os
from pathlib import Path
import threading
import time
from types import SimpleNamespace
import uuid

from aiohttp import web
import pytest

from mimir_cultivate import opencode
from mimir_cultivate.worklink import daemon_health, daemon_gate
from mimir_cultivate.worklink.daemon_service import RuntimePaths
from mimir_cultivate.worklink.identities import WorklinkIdentities
from tests.worklink_daemon_fixtures import FIXTURES, OpenCodeSchema


@pytest.fixture
def events(tmp_path, monkeypatch):
    from mimir import event_logger

    path = tmp_path / "events.jsonl"
    logger = event_logger.EventLogger(path, "codex-auth-test")
    monkeypatch.setattr(event_logger, "_logger", logger)

    def read():
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    return read


def jwt(exp):
    payload = base64.urlsafe_b64encode(json.dumps({"exp": exp}).encode()).decode().rstrip("=")
    return "synthetic." + payload + "." + uuid.uuid4().hex


@pytest.fixture
async def stores(tmp_path, monkeypatch, aiohttp_server, events):
    root = FIXTURES / "opencode_2_3_0"
    template = json.loads((root / "auth-export.json").read_text())[0]
    schema = OpenCodeSchema()
    fixture = SimpleNamespace(entries=[], writes=0, reads=0, locked=[], corrupt=None, validate_export=True)
    fixture.requests = []
    fixture.fail_method = None
    fixture.path = tmp_path / ".codex/auth.json"
    fixture.path.parent.mkdir(mode=0o700)
    fixture.lock = fixture.path.with_name("auth.json.lock")
    fixture.store = tmp_path / "daemon-store.json"
    fixture.password = "synthetic-" + "api-password"
    fixture.secret = "runtime-" + uuid.uuid4().hex + "-refresh"
    fixture.env = {"HOME": str(tmp_path)}
    fixture.document = {"auth_mode": "chatgpt", "OPENAI_API_KEY": None, "unknown": {"keep": True},
        "tokens": {"access_token": jwt(1900000000), "refresh_token": fixture.secret,
                   "id_token": "retain-id", "account_id": "synthetic-account",
                   "oauth_provenance": {"issuer": "https://auth.openai.com", "client_id": "retained"},
                   "login_owner_id": "retained-owner", "future": [1, 2]}, "last_refresh": "old"}

    def save(document=None):
        fixture.path.write_text(json.dumps(document or fixture.document))
        fixture.path.chmod(0o600)

    def credential(exp, **updates):
        entry = copy.deepcopy(template)
        entry["id"] = "fixture-" + uuid.uuid4().hex
        entry["value"].update(access=jwt(exp), refresh="rotated-" + fixture.secret, expires=exp * 1000)
        entry["value"].update(updates)
        return entry

    def lock_held():
        with fixture.lock.open("a+") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return True
            fcntl.flock(lock, fcntl.LOCK_UN)
            return False

    async def handle(request):
        expected = "Basic " + base64.b64encode(("opencode:" + fixture.password).encode()).decode()
        if request.headers.get("Authorization") != expected:
            return web.Response(status=401, text=fixture.secret)
        fixture.locked.append(lock_held())
        fixture.requests.append((request.method, request.match_info.get("id")))
        if request.method == fixture.fail_method:
            return web.Response(status=503, text=fixture.secret)
        if request.method == "GET":
            fixture.reads += 1
            if fixture.validate_export:
                for entry in fixture.entries:
                    schema.named("Credential.Entry", entry)
            return web.json_response({"data": fixture.entries})
        fixture.writes += 1
        if request.method == "DELETE":
            fixture.entries[:] = [e for e in fixture.entries if e["id"] != request.match_info["id"]]
            fixture.store.write_text(json.dumps(fixture.entries))
            return web.Response(status=204)
        payload = await request.json()
        schema.named("Credential.CreateInput", payload)
        for entry in fixture.entries:
            if entry["integrationID"] == payload["integrationID"]:
                entry["active"] = False
        entry = {"id": "created-" + uuid.uuid4().hex, "integrationID": payload["integrationID"],
                 "label": payload["label"], "active": payload["activate"], "value": payload["value"]}
        fixture.entries.append(entry)
        fixture.store.write_text(json.dumps(fixture.entries))
        returned = copy.deepcopy(entry)
        if fixture.corrupt:
            fixture.corrupt(returned)
        return web.json_response({"data": returned})

    app = web.Application()
    app.router.add_route("*", "/api/credential", handle)
    app.router.add_delete("/api/credential/{id}", handle)
    server = await aiohttp_server(app)
    paths = RuntimePaths(tmp_path / "daemon", tmp_path / "run")
    paths.controller_api.parent.mkdir(parents=True, mode=0o700)
    paths.controller_api.write_text(json.dumps({"version": 1, "url": str(server.make_url("/")).rstrip("/"),
        "username": "opencode", "password": fixture.password}))
    paths.controller_api.chmod(0o600)
    monkeypatch.setattr(daemon_health, "DAEMON_URL", str(server.make_url("/")).rstrip("/"))
    ids = WorklinkIdentities(os.getuid(), os.getuid() + 1, os.getgid())
    fixture.paths, fixture.ids = paths, ids
    fixture.save, fixture.credential, fixture.lock_held = save, credential, lock_held

    async def reconcile():
        return await asyncio.to_thread(opencode.reconcile_codex_auth, fixture.env, paths=paths, identities=ids)

    fixture.reconcile = reconcile
    save()
    return fixture


@pytest.fixture
def codex_command(stores, monkeypatch):
    from mimir_cultivate import commands
    from mimir_cultivate.worklink import daemon_service, identities

    monkeypatch.setenv("CODEX_HOME", str(stores.path.parent))
    monkeypatch.setattr(daemon_service, "RuntimePaths", lambda: stores.paths)
    monkeypatch.setattr(identities, "get_identities", lambda: stores.ids)
    parser = argparse.ArgumentParser(prog="mimir")
    commands.add_argparse(parser.add_subparsers())

    async def invoke(*args):
        parsed = parser.parse_args(["worklink", "codex-reconcile", *args])
        return await asyncio.to_thread(commands.dispatch, parsed, parser)

    return invoke


async def test_seed_supported_api_only_and_secret_nowhere_else(stores, tmp_path, caplog, capsys):
    s = stores
    assert await s.reconcile() == "seeded"
    assert len(s.entries) == 1 and s.entries[0]["active"]
    value = s.entries[0]["value"]
    assert value == {"type": "oauth", "methodID": "chatgpt-browser", "access": s.document["tokens"]["access_token"],
                     "refresh": s.secret, "expires": 0, "metadata": {"accountID": "synthetic-account"}}
    assert all(s.locked)
    assert s.secret not in caplog.text + str(capsys.readouterr())
    for path in tmp_path.rglob("*"):
        if path.is_file() and path not in {s.path, s.store}:
            assert s.secret.encode() not in path.read_bytes()
    assert not list(tmp_path.rglob("*.db"))
    assert not list(s.path.parent.glob(".auth-*"))


async def test_daemon_newer_preserves_provenance_owner_and_every_extra_key_under_lock(stores, monkeypatch):
    s = stores
    s.entries = [s.credential(1900000100)]
    before = s.path.read_bytes()
    inode = s.path.stat().st_ino
    atomic = opencode._atomic_auth_write

    def observed(path, document):
        assert s.lock_held(), "write-back must hold codex-plus's flock"
        assert path.read_bytes() == before
        atomic(path, document)

    monkeypatch.setattr(opencode, "_atomic_auth_write", observed)
    assert await s.reconcile() == "daemon_newer"
    after = json.loads(s.path.read_text())
    expected = copy.deepcopy(s.document)
    expected["tokens"].update(access_token=s.entries[0]["value"]["access"],
                              refresh_token=s.entries[0]["value"]["refresh"])
    expected["last_refresh"] = after["last_refresh"]
    assert after == expected
    assert after["last_refresh"] != "old"
    assert s.path.stat().st_mode & 0o777 == 0o600
    assert s.path.stat().st_ino != inode
    assert s.writes == 2 and all(s.locked)
    assert s.entries[0]["value"]["expires"] == 0


async def test_agent_newer_import_and_equal_no_write(stores):
    s = stores
    s.entries = [s.credential(1899999900)]
    original = s.path.read_bytes()
    old_id = s.entries[0]["id"]
    assert await s.reconcile() == "agent_newer"
    assert len(s.entries) == 1 and s.entries[0]["id"] != old_id
    assert s.entries[0]["value"]["access"] == s.document["tokens"]["access_token"]
    writes = s.writes
    assert await s.reconcile() == "equal"
    assert s.writes == writes
    assert s.path.read_bytes() == original


async def test_equal_expiry_legacy_credential_is_normalized(stores):
    stores.entries = [stores.credential(1900000000)]
    raw = stores.path.read_bytes()
    assert await stores.reconcile() == "agent_newer"
    assert stores.entries[0]["value"]["expires"] == 0
    assert stores.entries[0]["value"]["access"] == stores.document["tokens"]["access_token"]
    assert stores.path.read_bytes() == raw
    assert stores.writes == 2
    assert await stores.reconcile() == "equal"
    assert stores.writes == 2


@pytest.mark.parametrize("change", [
    lambda d: d.update(auth_mode="apikey"), lambda d: d.pop("auth_mode"),
    lambda d: d["tokens"].update(refresh_token=""),
    lambda d: d["tokens"].update(access_token="not-a-jwt"),
    lambda d: d["tokens"].update(account_id=None), lambda d: d.update(tokens=[]),
])
async def test_invalid_or_apikey_agent_never_seeds(stores, change):
    s = stores
    change(s.document)
    s.save()
    with pytest.raises(opencode.CodexReconcileError, match="codex login --device-auth"):
        await s.reconcile()
    assert s.reads == s.writes == 0


@pytest.mark.parametrize("exp", [0, -1, True, "1900000000"])
async def test_invalid_jwt_expiry_never_seeds(stores, exp):
    stores.document["tokens"]["access_token"] = jwt(exp)
    stores.save()
    with pytest.raises(opencode.CodexReconcileError, match="codex login"):
        await stores.reconcile()
    assert stores.writes == 0


@pytest.mark.parametrize("updates", [
    {"type": "key"}, {"methodID": "unrecognized"}, {"refresh": ""},
    {"access": "bad-jwt"}, {"metadata": {}}, {"expires": True},
])
async def test_invalid_daemon_credential_is_seeded(stores, updates):
    stores.entries = [stores.credential(1900000100, **updates)]
    if updates.get("type") == "key":
        stores.entries[0]["value"] = {"type": "key", "key": "synthetic-key"}
    if updates.get("expires") is True:
        # Explicit corrupt-response fault, outside the pinned server schema.
        stores.validate_export = False
    assert await stores.reconcile() == "seeded"
    assert len(stores.entries) == 1
    assert stores.entries[0]["value"]["access"] == stores.document["tokens"]["access_token"]


async def test_inactive_daemon_not_used_for_writeback_and_ambiguous_active_refused(stores):
    s = stores
    inactive = s.credential(1900000100)
    inactive["active"] = False
    s.entries = [inactive]
    assert await s.reconcile() == "seeded"
    assert json.loads(s.path.read_text()) == s.document
    s.entries.append(s.credential(1900000200))
    before = s.path.read_bytes()
    with pytest.raises(opencode.CodexReconcileError, match="ambiguous"):
        await s.reconcile()
    assert s.path.read_bytes() == before


async def test_other_integration_cannot_supply_codex_tokens(stores):
    entry = stores.credential(1900000100)
    entry["integrationID"] = "other"
    stores.entries = [entry]
    assert await stores.reconcile() == "seeded"
    assert stores.entries[0] == entry and entry["active"]
    assert json.loads(stores.path.read_text()) == stores.document


async def test_oversize_valid_agent_document_is_refused(stores):
    stores.document["padding"] = ""
    stores.document["padding"] = "x" * (65537 - len(json.dumps(stores.document).encode()))
    stores.save()
    assert stores.path.stat().st_size == 65537
    with pytest.raises(opencode.CodexReconcileError, match="codex login"):
        await stores.reconcile()
    assert stores.reads == stores.writes == 0


async def test_symlink_lock_is_refused_without_touching_target(stores, tmp_path):
    target = tmp_path / "foreign-lock"
    target.write_text("unchanged")
    stores.lock.symlink_to(target)
    with pytest.raises(opencode.CodexReconcileError):
        await stores.reconcile()
    assert target.read_text() == "unchanged" and stores.reads == 0


@pytest.mark.parametrize("raw", [None, "broken json", "[]", "x" * 65537])
async def test_missing_or_malformed_agent_login(stores, raw):
    if raw is None:
        stores.path.unlink()
    else:
        stores.path.write_text(raw)
    with pytest.raises(opencode.CodexReconcileError, match="codex login"):
        await stores.reconcile()
    assert stores.writes == 0


async def test_concurrent_codex_plus_refresh_waits_and_rereads(stores, monkeypatch):
    from langchain_codex_plus.codex_auth import _auth_file_lock

    s = stores
    s.entries = [s.credential(1900000100)]
    attempted = threading.Event()
    flock = fcntl.flock

    def observed(fd, operation):
        if operation == fcntl.LOCK_EX:
            attempted.set()
        return flock(fd, operation)

    with _auth_file_lock(s.path):
        monkeypatch.setattr(opencode.fcntl, "flock", observed)
        task = asyncio.create_task(s.reconcile())
        assert await asyncio.to_thread(attempted.wait, 5), "reconciler never attempted the flock"
        assert not task.done() and s.reads == 0
        # Codex-plus replaces the file while it owns the same flock. The
        # previously newer daemon must now lose to this fresh rotation.
        rotated = copy.deepcopy(s.document)
        rotated["tokens"].update(access_token=jwt(1900000200), refresh_token="codex-plus-" + s.secret)
        opencode._atomic_auth_write(s.path, rotated)
    assert await asyncio.wait_for(task, 10) == "agent_newer"
    assert s.entries[0]["value"]["access"] == rotated["tokens"]["access_token"]
    assert json.loads(s.path.read_text()) == rotated


@pytest.mark.parametrize("uid", ["getuid", "geteuid"])
async def test_only_mimir_uid_may_read_agent_login(stores, monkeypatch, uid):
    monkeypatch.setattr(opencode.os, uid, lambda: stores.ids.worklink_uid)
    with pytest.raises(opencode.CodexReconcileError, match="controller uid"):
        await stores.reconcile()
    assert not stores.reads and not stores.writes


@pytest.mark.parametrize("oauth_updates", [{}, {"access": "bad-jwt"}])
async def test_different_account_is_not_written_back(stores, events, oauth_updates):
    stores.entries = [stores.credential(1900000100, metadata={"accountID": "different"}, **oauth_updates)]
    entries = copy.deepcopy(stores.entries)
    before = stores.path.read_bytes()
    with pytest.raises(opencode.CodexAccountMismatch, match="accounts differ"):
        await stores.reconcile()
    assert stores.path.read_bytes() == before and stores.writes == 0
    assert stores.entries == entries
    assert events()[-1]["reason"] == "agent_opencode_account_mismatch"


async def test_codex_command_adopts_different_account(stores, codex_command, events, caplog, capsys):
    s = stores
    old = s.credential(1900000100, metadata={"accountID": "previous-account"})
    inactive = s.credential(1900000200, metadata={"accountID": "inactive-account"})
    inactive["active"] = False
    unrelated = s.credential(1900000300, metadata={"accountID": "other-provider"})
    unrelated["integrationID"] = "other"
    s.entries = [old, inactive, unrelated]
    before = s.path.read_bytes()

    assert await codex_command("--adopt-agent-account") == 0
    assert s.requests == [("GET", None), ("DELETE", old["id"]), ("POST", None)]
    assert all(s.locked)
    assert s.entries[:-1] == [inactive, unrelated]
    assert s.entries[-1]["active"] is True
    assert s.entries[-1]["value"] == {
        "type": "oauth", "methodID": "chatgpt-browser", "expires": 0,
        "metadata": {"accountID": s.document["tokens"]["account_id"]},
        "access": s.document["tokens"]["access_token"], "refresh": s.secret,
    }
    assert s.path.read_bytes() == before
    assert events()[-1]["outcome"] == "adopted"
    output = capsys.readouterr()
    old_fingerprint = hashlib.sha256(b"previous-account").hexdigest()[:10]
    inactive_fingerprint = hashlib.sha256(b"inactive-account").hexdigest()[:10]
    assert output.out.splitlines() == [
        f"OpenAI credential (active): account fingerprint {old_fingerprint}",
        f"OpenAI credential (inactive): account fingerprint {inactive_fingerprint}",
        "Replaced the active daemon credential with the agent's Codex login.",
    ]
    assert not output.err
    diagnostics = output.out + caplog.text + json.dumps(events())
    for entry in (old, inactive, unrelated, s.entries[-1]):
        value = entry["value"]
        for secret in (value["access"], value["access"].split(".")[1], value["refresh"],
                       value["metadata"]["accountID"], entry["id"], s.password):
            assert secret not in diagnostics


async def test_codex_command_matching_account_does_nothing(stores, codex_command, monkeypatch, capsys):
    import langchain_codex_plus as provider

    # A newer, non-normalized daemon token would write both stores during normal reconcile.
    now = int(time.time())
    stores.entries = [stores.credential(now + 120)]
    stores.document["tokens"]["access_token"] = jwt(now + 60)
    stores.save()
    monkeypatch.setattr(provider, "refresh_codex_auth_coordinated", lambda *a, **kw: pytest.fail(
        "a matching account must not trigger a refresh",
    ))
    entries = copy.deepcopy(stores.entries)
    before = stores.path.read_bytes()
    assert await codex_command("--adopt-agent-account") == 0
    assert stores.requests == [("GET", None)]
    assert stores.entries == entries and stores.path.read_bytes() == before
    assert "no changes made" in capsys.readouterr().out


@pytest.mark.parametrize("uid", ["getuid", "geteuid"])
async def test_codex_command_requires_controller_uid(stores, codex_command, monkeypatch, capsys, uid):
    stores.entries = [stores.credential(1900000100, metadata={"accountID": "different"})]
    monkeypatch.setattr(opencode.os, uid, lambda: stores.ids.worklink_uid)
    assert await codex_command("--adopt-agent-account") == 1
    output = capsys.readouterr()
    assert not output.out
    assert "requires the mimir controller uid" in output.err
    assert not stores.requests


@pytest.mark.parametrize("switch", [(), ("--adopt-agent",)])
async def test_codex_command_requires_explicit_adoption(stores, codex_command, switch):
    stores.entries = [stores.credential(1900000100, metadata={"accountID": "different"})]
    with pytest.raises(SystemExit) as exc:
        await codex_command(*switch)
    assert exc.value.code == 2
    assert not stores.requests


async def test_codex_command_requires_daemon_api(stores, codex_command, capsys):
    stores.paths.controller_api.unlink()
    assert await codex_command("--adopt-agent-account") == 1
    output = capsys.readouterr()
    assert not output.out
    assert "OpenCode credential API unavailable" in output.err
    assert not stores.requests


@pytest.mark.parametrize(("problem", "message"), [
    ("ambiguous", "ambiguous active"),
    ("unknown", "Cannot determine the active"),
    ("unsupported", "Cannot determine the active"),
    ("missing_id", "Cannot identify the active"),
    ("invalid_agent", "Agent Codex login missing or invalid"),
])
async def test_codex_command_refuses_unverified_adoption(stores, codex_command, capsys, problem, message):
    stores.entries = [stores.credential(1900000100, metadata={"accountID": "different"})]
    if problem == "ambiguous":
        stores.entries.append(stores.credential(1900000200))
    elif problem == "unknown":
        stores.entries[0]["value"]["metadata"] = {}
    elif problem == "unsupported":
        stores.entries[0]["value"]["methodID"] = "unsupported"
    elif problem == "missing_id":
        stores.entries[0].pop("id")
        stores.validate_export = False
    else:
        stores.document["tokens"]["account_id"] = None
        stores.save()
    assert await codex_command("--adopt-agent-account") == 1
    assert message in capsys.readouterr().err
    assert not stores.writes


@pytest.mark.parametrize("method", ["DELETE", "POST"])
async def test_codex_command_retry_after_api_failure(stores, codex_command, capsys, method):
    old = stores.credential(1900000100, metadata={"accountID": "different"})
    stores.entries = [old]
    stores.fail_method = method
    assert await codex_command("--adopt-agent-account") == 1
    output = capsys.readouterr()
    assert "OpenCode credential API unavailable" in output.err
    assert stores.secret not in output.out + output.err
    if method == "DELETE":
        assert stores.entries == [old]
        assert stores.requests == [("GET", None), ("DELETE", old["id"])]
    else:
        assert not stores.entries
    stores.fail_method = None
    assert await codex_command("--adopt-agent-account") == 0
    assert stores.entries[0]["value"]["metadata"] == {"accountID": "synthetic-account"}


@pytest.mark.parametrize("change", [
    lambda e: e.update(integrationID="other"), lambda e: e.update(active=False),
    lambda e: e.update(id=None), lambda e: e["value"].update(refresh="omitted"),
])
async def test_import_must_echo_complete_active_credential_before_removal(stores, change):
    stores.entries = [stores.credential(1899999900)]
    old_id = stores.entries[0]["id"]
    stores.corrupt = change
    with pytest.raises(opencode.CodexReconcileError, match="import verification"):
        await stores.reconcile()
    assert any(e["id"] == old_id for e in stores.entries)


async def test_wrong_password_has_no_payload_in_error(stores):
    payload = json.loads(stores.paths.controller_api.read_text())
    payload["password"] = "wrong"
    stores.paths.controller_api.write_text(json.dumps(payload))
    assert await stores.reconcile() == "skipped_daemon_unavailable"
    assert stores.writes == 0


def test_pinned_auth_export_import_contract():
    root = FIXTURES / "opencode_2_5_1"
    # Exported value shape is unchanged; historical export remains labelled.
    exported = json.loads((FIXTURES / "opencode_2_3_0/auth-export.json").read_text())
    result = json.loads((root / "auth-import-result.json").read_text())
    assert result == {"version": "2.5.1", "unauthenticated": 401, "import_stdout": "",
                      "create_status": 200, "replacement_method": "chatgpt-headless",
                      "replacement_status": 200, "remove_status": 204, "active_method_id": None}
    for entry in exported:
        OpenCodeSchema().named("Credential.Entry", entry)
    assert exported[0]["value"]["methodID"] == "chatgpt-browser"


@pytest.mark.parametrize("method", ["chatgpt-browser", "chatgpt-headless"])
@pytest.mark.parametrize("remaining", [60000, 0, -1000])
def test_sentinel_health_checks_real_jwt_expiry_and_method(method, remaining):
    now = 1900000000000
    value = {"type": "oauth", "methodID": method, "access": jwt((now + remaining) // 1000),
             "refresh": "synthetic-refresh", "expires": 0, "metadata": {"accountID": "synthetic-account"}}
    OpenCodeSchema().named("Credential.CreateInput", {"integrationID": "openai", "value": value,
                                                      "label": "agent Codex", "activate": True})
    result = daemon_health.classify_native(json.dumps(value), method, now=now)
    assert result.state == ("locally_unexpired" if remaining > 5000 else "expired_no_refresh")
    assert result.expires_at_ms == now + remaining
    assert daemon_health.classify_native(json.dumps(value), "other", now=now).state == "malformed"


@pytest.mark.parametrize("minute", [40, 55])
async def test_idle_refresh_and_concurrent_401_use_one_family(stores, monkeypatch, minute):
    """Real coordinated API + HTTP transport; no live login or provider calls."""
    import httpx
    import langchain_codex_plus as provider
    from langchain_codex_plus.codex_auth import load_codex_auth
    from urllib.parse import parse_qs
    from datetime import datetime, timezone

    s = stores
    issued = 1900000000
    clock = SimpleNamespace(seconds=issued + minute * 60)

    class Clock:
        @staticmethod
        def now(tz=None):
            return datetime.fromtimestamp(clock.seconds, tz=timezone.utc)

    monkeypatch.setattr(opencode, "datetime", Clock)
    s.document["tokens"]["access_token"] = jwt(issued + 3600)
    s.save()
    stale = load_codex_auth(s.path)
    rotated_access = jwt(issued + 7200)
    rotated_refresh = "next-" + s.secret
    requests = []
    waiting = threading.Event()
    agent = []
    original = provider.refresh_codex_auth_coordinated
    flock = fcntl.flock

    def observed(fd, operation):
        if threading.current_thread().name == "synthetic-agent-401" and operation & fcntl.LOCK_EX:
            waiting.set()
        return flock(fd, operation)

    monkeypatch.setattr(fcntl, "flock", observed)

    def transport(request):
        assert s.lock_held(), "provider HTTP refresh must hold auth.json.lock"
        assert s.entries[0]["value"]["expires"] == 0, "daemon must not refresh before rotation"
        fields = (json.loads(request.content) if "application/json" in request.headers.get("content-type", "")
                  else {key: values[0] for key, values in parse_qs(request.content.decode()).items()})
        assert fields["refresh_token"] == s.secret
        requests.append(fields)
        # The agent's reactive 401 path uses the same real coordinated API.
        # Start it while proactive HTTP owns the lock, not after completion.
        def unauthorized():
            try:
                agent.append(original(stale, path=s.path, http_client=client,
                                      refresh_reason="unauthorized_recovery"))
            except Exception as exc:
                agent.append(exc)
        thread = threading.Thread(target=unauthorized, name="synthetic-agent-401", daemon=True)
        s.agent_thread = thread
        thread.start()
        assert waiting.wait(5), "agent never attempted the contested flock"
        return httpx.Response(200, json={"access_token": rotated_access,
            "refresh_token": rotated_refresh, "id_token": "synthetic-next-id", "expires_in": 3600})

    with httpx.Client(transport=httpx.MockTransport(transport)) as client:
        def coordinated(auth, **kwargs):
            assert not s.lock_held(), "must not nest the provider's flock"
            try:
                return original(auth, http_client=client, **kwargs)
            except Exception as exc:
                raise AssertionError(f"synthetic coordinated API failed: {type(exc).__name__}: {exc}") from exc
        monkeypatch.setattr(provider, "refresh_codex_auth_coordinated", coordinated)
        assert await s.reconcile() == "refreshed"
        await asyncio.to_thread(s.agent_thread.join, 5)
        assert not s.agent_thread.is_alive()
    assert len(requests) == 1, "concurrent 401 must adopt, never spend the old refresh token"
    assert len(agent) == 1 and not isinstance(agent[0], Exception), repr(agent)
    assert agent[0].access_token == rotated_access
    current = json.loads(s.path.read_text())
    value = s.entries[0]["value"]
    assert value["access"] == current["tokens"]["access_token"] == rotated_access
    assert value["refresh"] == current["tokens"]["refresh_token"] == rotated_refresh
    assert value["expires"] == 0 and all(s.locked)
    assert opencode._jwt_exp(value["access"]) > issued + 3600
    # The idle daemon uses the propagated token even after the old JWT expires.
    clock.seconds = issued + 3601
    assert daemon_health.classify_native(json.dumps(value), value["methodID"],
                                         now=clock.seconds * 1000).state == "locally_unexpired"


async def test_refresh_not_before_margin_and_failure_is_sanitized(stores, monkeypatch):
    import langchain_codex_plus as provider
    from langchain_codex_plus.codex_auth import CodexAuthRefreshError
    from datetime import datetime, timezone

    s = stores
    now = int(datetime.now(timezone.utc).timestamp())
    s.document["tokens"]["access_token"] = jwt(now + opencode._CODEX_REFRESH_MARGIN_SECONDS + 60)
    s.save()
    calls = []

    def fail(*args, **kwargs):
        calls.append(kwargs)
        raise CodexAuthRefreshError(s.secret)

    monkeypatch.setattr(provider, "refresh_codex_auth_coordinated", fail)
    assert await s.reconcile() == "seeded"
    assert not calls
    s.entries.clear()
    s.document["tokens"]["access_token"] = jwt(now + 60)
    s.save()
    with pytest.raises(opencode.CodexReconcileError, match="coordinated Codex refresh unavailable") as error:
        await s.reconcile()
    assert s.secret not in str(error.value) and len(calls) == 1
    assert s.entries[0]["value"]["expires"] == 0


async def test_preflight_and_periodic_job_reconcile_on_controller(stores, monkeypatch):
    from mimir import worklink_daemon_activation as activation
    from mimir_cultivate import scheduler

    s = stores
    monkeypatch.setattr(activation, "resolve_activation", lambda env: SimpleNamespace(enabled=True))
    monkeypatch.setattr(daemon_health, "get_identities", lambda: s.ids)
    health = {"daemon_enabled": True, "daemon_state": "ready", "ok": False, "login_state": "missing"}

    def published(*args, **kwargs):
        if s.entries:
            return {**health, "ok": True, "login_state": "locally_unexpired"}
        return health

    monkeypatch.setattr(daemon_health, "daemon_health", published)
    from mimir_cultivate.worklink import identities
    monkeypatch.setattr(identities, "get_identities", lambda: s.ids)
    assert (await asyncio.to_thread(daemon_gate.prepare_daemon_health, s.env, paths=s.paths))["ok"]
    assert s.entries
    registered = {}
    fake_scheduler = SimpleNamespace(register_callable=lambda **kw: registered.update(kw) or True)
    monkeypatch.setenv("HOME", s.env["HOME"])
    original = opencode.reconcile_codex_auth
    monkeypatch.setattr(opencode, "reconcile_codex_auth", lambda env: original(env, paths=s.paths))
    assert scheduler.add_codex_reconcile_job(fake_scheduler)
    assert registered["default_cron"] == "*/15 * * * *"
    await registered["fn"]()
    assert s.reads == 2
    assert scheduler.add_codex_reconcile_job(fake_scheduler, "*/5 * * * *")
    assert registered["default_cron"] == "*/5 * * * *"


async def test_codex_gate_refuses_healthy_daemon_on_account_mismatch(stores, monkeypatch, events, capsys):
    from mimir import worklink_daemon_activation as activation
    from mimir_cultivate import server
    from mimir_cultivate.worklink import identities

    s = stores
    s.entries = [s.credential(1900000100, metadata={"accountID": "different"})]
    before = s.path.read_bytes()
    monkeypatch.setattr(activation, "resolve_activation", lambda env: SimpleNamespace(enabled=True))
    monkeypatch.setattr(identities, "get_identities", lambda: s.ids)
    monkeypatch.setattr(daemon_health, "daemon_health", lambda *a, **kw: {
        "daemon_enabled": True, "daemon_state": "ready", "ok": True, "login_state": "locally_unexpired",
    })
    health = await asyncio.to_thread(daemon_gate.prepare_daemon_health, s.env, paths=s.paths)
    assert health["ok"] is False
    assert health["login_state"] == "locally_unexpired"
    assert daemon_gate.workload_refusal(health) == "agent_opencode_account_mismatch"
    assert s.writes == 0 and s.path.read_bytes() == before
    assert events()[-1]["reason"] == "agent_opencode_account_mismatch"

    monkeypatch.setattr(daemon_gate, "wait_for_daemon", lambda env: health)
    assert daemon_gate.main() == 1
    assert "mimir worklink codex-reconcile --adopt-agent-account" in capsys.readouterr().err

    async def record(event_type, **payload):
        startup_events.append((event_type, payload))

    startup_events = []
    monkeypatch.setattr(server, "reattach_inflight_worklink_runs", lambda home: [])
    await server.reconcile_startup(s.path.parent, record)
    assert startup_events[0] == (
        "worklink_codex_reconcile_failed", {"reason": "agent_opencode_account_mismatch"},
    )


async def test_periodic_codex_reconcile_reports_account_mismatch_without_adopting(stores, monkeypatch, events):
    import importlib
    from mimir_cultivate import scheduler
    from mimir_cultivate.worklink import daemon_service, identities

    s = stores
    old = s.credential(1900000100, metadata={"accountID": "different"})
    s.entries = [old]
    before = s.path.read_bytes()
    monkeypatch.setenv("CODEX_HOME", str(s.path.parent))
    monkeypatch.setattr(daemon_service, "RuntimePaths", lambda: s.paths)
    monkeypatch.setattr(identities, "get_identities", lambda: s.ids)
    alerts = importlib.import_module("mimir.tools.operator_alert")
    notices = []

    async def send(text):
        notices.append(text)
        return True

    monkeypatch.setattr(alerts, "send_operator_notice", send)
    registered = {}
    scheduler.add_codex_reconcile_job(SimpleNamespace(
        register_callable=lambda **kw: registered.update(kw) or True,
    ))
    await registered["fn"]()
    await registered["fn"]()
    failures = [e["reason"] for e in events() if e["type"] == "worklink_codex_reconcile_failed"]
    assert failures == ["agent_opencode_account_mismatch"] * 2
    assert s.entries == [old] and s.writes == 0 and s.path.read_bytes() == before
    assert len(notices) == 1
    assert "mimir worklink codex-reconcile --adopt-agent-account" in notices[0]
    diagnostics = json.dumps(events()) + notices[0]
    for secret in (s.secret, old["value"]["access"], s.document["tokens"]["access_token"]):
        assert secret not in diagnostics


@pytest.mark.parametrize("valid_agent", [True, False])
async def test_setup_actual_probe_seeds_or_returns_existing_codex_login_guidance(stores, monkeypatch, valid_agent):
    from contextlib import redirect_stdout
    import io
    from mimir import worklink_daemon_activation as activation
    from mimir_cultivate import setup
    from mimir_cultivate.worklink import identities

    s = stores
    if not valid_agent:
        s.document["auth_mode"] = "apikey"
        s.save()
    monkeypatch.setattr(activation, "resolve_activation", lambda env: SimpleNamespace(enabled=True))
    monkeypatch.setattr(identities, "get_identities", lambda: s.ids)
    monkeypatch.setenv("HOME", s.env["HOME"])
    monkeypatch.setenv("MIMIR_MODEL_SPEC", "codex-plus:fixture")
    monkeypatch.delenv("CODEX_HOME", raising=False)
    monkeypatch.setattr(daemon_health, "daemon_health", lambda *a, **kw: {
        "daemon_enabled": True, "daemon_state": "ready", "ok": bool(s.entries),
        "login_state": "locally_unexpired" if s.entries else "missing"})
    wait = daemon_gate.wait_for_daemon
    monkeypatch.setattr(daemon_gate, "wait_for_daemon", lambda env: wait(env, paths=s.paths, timeout=0))

    def agent_exec(deploy, *argv):
        assert argv == ("python", "-c", setup._OPENCODE_DAEMON_PROBE)
        output = io.StringIO()
        with redirect_stdout(output):
            exec(compile(argv[-1], "<setup-probe>", "exec"), {})
        return output.getvalue()

    monkeypatch.setattr(setup, "_agent_exec", agent_exec)
    if valid_agent:
        await asyncio.to_thread(setup._verify_opencode_daemon, s.path.parent)
        assert s.entries and s.writes == 1
    else:
        with pytest.raises(setup.SetupError, match="codex agent login --device-auth"):
            await asyncio.to_thread(setup._verify_opencode_daemon, s.path.parent)
        assert not s.entries and s.writes == 0


async def test_reconcile_durable_outcomes(stores, events):
    s = stores
    await s.reconcile()
    await s.reconcile()
    s.entries = [s.credential(1900000100)]
    await s.reconcile()
    s.document["tokens"]["access_token"] = jwt(1900000200)
    s.save()
    await s.reconcile()
    s.path.unlink()
    with pytest.raises(opencode.CodexReconcileError):
        await s.reconcile()
    records = [e for e in events() if e["type"] == "worklink_codex_reconcile"]
    assert [e["outcome"] for e in records] == [
        "agent_newer", "unchanged", "daemon_newer", "agent_newer", "skipped_reconcile_error",
    ]
    assert records[-1]["error_code"] == "other"
    serialized = json.dumps(records)
    for secret in (s.secret, s.document["tokens"]["access_token"], s.password):
        assert secret not in serialized


@pytest.mark.parametrize("state", ["down", "idle", "unhealthy"])
async def test_job_refreshes_without_daemon(stores, monkeypatch, events, state):
    """A daemon-health gate around proactive refresh must kill this test."""
    from datetime import datetime, timezone
    import langchain_codex_plus as provider
    from langchain_codex_plus.codex_auth import load_codex_auth
    from mimir_cultivate import scheduler
    from mimir_cultivate.worklink import identities

    s = stores
    now = int(datetime.now(timezone.utc).timestamp())
    s.document["tokens"]["access_token"] = jwt(now + 60)
    s.save()
    s.paths.controller_api.unlink()
    monkeypatch.setattr(daemon_health, "daemon_health", lambda *a, **kw: {
        "daemon_enabled": True, "daemon_state": state, "ok": False,
    })
    monkeypatch.setattr(identities, "get_identities", lambda: s.ids)
    monkeypatch.setenv("HOME", s.env["HOME"])
    monkeypatch.delenv("CODEX_HOME", raising=False)
    original = opencode.reconcile_codex_auth
    monkeypatch.setattr(opencode, "reconcile_codex_auth", lambda env: original(env, paths=s.paths))
    calls = []

    def refresh(stale, *, path):
        assert path == s.path and not s.lock_held()
        assert stale.refresh_token == s.secret
        calls.append(stale)
        updated = copy.deepcopy(s.document)
        updated["tokens"].update(access_token=jwt(now + 3600), refresh_token="rotated")
        updated["last_refresh"] = "2026-11-22T16:15:00Z"
        opencode._atomic_auth_write(path, updated)
        return load_codex_auth(path)

    monkeypatch.setattr(provider, "refresh_codex_auth_coordinated", refresh)
    registered = {}
    scheduler.add_codex_reconcile_job(SimpleNamespace(
        register_callable=lambda **kw: registered.update(kw) or True,
    ))
    await registered["fn"]()
    assert len(calls) == 1
    assert json.loads(s.path.read_text())["last_refresh"] == "2026-11-22T16:15:00Z"
    assert not s.reads and not s.writes
    record = events()[-1]
    assert record["outcome"] == "refreshed"
    assert record["propagation"] == "skipped_daemon_unavailable"
    await registered["fn"]()
    assert events()[-1]["outcome"] == "skipped_daemon_unavailable"
    assert len(calls) == 1


async def test_fresh_login_replaces_seed_with_no_refresh_sentinel(stores, events):
    s = stores
    await s.reconcile()
    old = s.entries[0]["id"]
    s.document["tokens"].update(access_token=jwt(1900000300), refresh_token="fresh-login")
    s.document["last_refresh"] = "2026-11-22T16:27:00Z"
    s.save()
    assert await s.reconcile() == "agent_newer"
    assert s.entries[0]["id"] != old
    assert s.entries[0]["value"]["expires"] == 0
    assert s.entries[0]["value"]["refresh"] == "fresh-login"
    assert await s.reconcile() == "equal"


async def test_unavailable_daemon_does_not_bypass_login_validation(stores, monkeypatch, events):
    import langchain_codex_plus as provider

    stores.paths.controller_api.unlink()
    stores.document["auth_mode"] = "apikey"
    stores.save()
    calls = []
    monkeypatch.setattr(provider, "refresh_codex_auth_coordinated", lambda *a, **kw: calls.append(kw))
    with pytest.raises(opencode.CodexReconcileError):
        await stores.reconcile()
    assert not calls and not stores.reads and not stores.writes
    assert events()[-1]["outcome"] == "skipped_reconcile_error"


@pytest.mark.parametrize(("status", "body", "code"), [
    (401, {}, "http_401"), (400, {}, "other"),
    (400, {"error": "refresh_token_reused"}, "refresh_token_reused"),
    (400, {"error": "invalid_grant"}, "invalid_grant"),
    (503, {}, "other"), (0, {}, "network"),
])
async def test_refresh_failure_fixed_codes_and_once_per_login(
    stores, monkeypatch, events, status, body, code,
):
    import httpx
    import langchain_codex_plus as provider
    from langchain_codex_plus.codex_auth import (
        CodexAuthRefreshError, _classify_refresh_error,
    )
    from mimir.codex_auth_alerts import notify_codex_refresh_failure
    from mimir_cultivate import scheduler
    from mimir_cultivate.worklink import identities
    import importlib
    alerts = importlib.import_module("mimir.tools.operator_alert")
    from datetime import datetime, timezone

    s = stores
    now = int(datetime.now(timezone.utc).timestamp())
    s.document["tokens"]["access_token"] = jwt(now + 60)
    s.save()
    notices = []
    loop = asyncio.get_running_loop()

    async def send(channel, text, **kwargs):
        assert asyncio.get_running_loop() is loop, "delivery must use the server event loop"
        notices.append((channel, text))
        return SimpleNamespace(sent=True)

    monkeypatch.setattr(alerts, "_config", SimpleNamespace(operator_alert_channel="discord:operator"))
    monkeypatch.setattr(alerts, "_channel_registry", SimpleNamespace(send=send))
    if status:
        failure = _classify_refresh_error(status, body)
    else:
        failure = CodexAuthRefreshError("network details " + s.secret)
        failure.__cause__ = httpx.ConnectError(s.secret)

    def fail(*args, **kwargs):
        raise failure

    monkeypatch.setattr(provider, "refresh_codex_auth_coordinated", fail)
    monkeypatch.setenv("CODEX_HOME", str(s.path.parent))
    monkeypatch.setattr(identities, "get_identities", lambda: s.ids)
    original = opencode.reconcile_codex_auth
    monkeypatch.setattr(opencode, "reconcile_codex_auth", lambda env: original(env, paths=s.paths))
    registered = {}
    scheduler.add_codex_reconcile_job(SimpleNamespace(
        register_callable=lambda **kw: registered.update(kw) or True,
    ))
    for _ in range(2):
        await registered["fn"]()
        assert len(notices) == int(status in {400, 401})
        # Same reactive failure must share the scheduled job's durable dedupe.
        await notify_codex_refresh_failure(failure, path=s.path)
    records = events()
    runs = [e for e in records if e["type"] == "worklink_codex_reconcile"]
    failures = [e for e in records if e["type"] == "codex_auth_refresh_failed"]
    assert len(runs) == 2 and all(e["outcome"] == "refresh_failed" for e in runs)
    assert all(e["error_code"] == code for e in runs)
    permanent = status in {400, 401}
    assert len(notices) == len(failures) == int(permanent)
    if permanent:
        assert "docker exec -u mimir <container> codex login --device-auth" in notices[0][1]
        assert failures[0]["error_code"] == code
        s.document["last_refresh"] = "2026-11-22T16:27:00Z"
        s.save()
        # Reactive-only failure on a new login gets its own alert.
        await notify_codex_refresh_failure(failure, path=s.path)
        await notify_codex_refresh_failure(failure, path=s.path)
        assert len(notices) == 2
    assert s.secret not in json.dumps(events()) + str(notices)
    assert s.document["tokens"]["access_token"] not in json.dumps(events())
