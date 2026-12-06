"""Remediation volume, unavailable-attestation deferral and recovery boundaries."""
from __future__ import annotations

import hashlib
import io
import json
import sys
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from mimir import poller_recovery, pollers
from mimir.event_logger import init_logger
from mimir.models import AgentEvent


def _item(number=11, *, repo="acme/widget", base_ref="main"):
    return {
        "prompt": f"Remediate PR {number}", "repo": repo, "number": number,
        "event_type": "pr_mergeability_rebase",
        "url": f"https://github.com/{repo}/pull/{number}", "author": "mimir-bot",
        "head_repo": repo, "head_remote": "origin", "head_ref": f"worklink/{number}",
        "head_sha": "a" * 40, "base_ref": base_ref, "base_sha": "b" * 40,
        "delivery_key": f"{repo}:{number}:{base_ref}",
    }


def _live(item):
    return {
        "state": "open", "number": item["number"], "html_url": item["url"],
        "user": {"login": item["author"]},
        "head": {"ref": item["head_ref"], "sha": item["head_sha"],
                 "repo": {"full_name": item["repo"]}},
        # The PR-recorded base SHA need not be the live branch tip.
        "base": {"ref": item["base_ref"], "sha": "c" * 40},
    }


def _base(ref="main"):
    return {"ref": f"refs/heads/{ref}", "object": {"type": "commit", "sha": "b" * 40}}


def _response(payload, status=200):
    return nullcontext(SimpleNamespace(status=status, read=lambda: json.dumps(payload).encode()))


@pytest.mark.parametrize("kind", [
    "transport", "timeout", "malformed", "http", "slow", "healthy", "not-found",
])
def test_poller_attestation_budget_charges_only_failed_or_slow_reads(monkeypatch, kind):
    fire = pollers._GithubFireAttestation()
    calls = []
    clock = [0.0]

    def urlopen(request, *, timeout):
        calls.append(request.full_url)
        if kind == "transport":
            raise OSError("connection reset")
        if kind == "timeout":
            raise TimeoutError("timeout")
        if kind in {"http", "not-found"}:
            raise pollers.urllib.error.HTTPError(
                request.full_url, 404 if kind == "not-found" else 503,
                "unavailable", {}, io.BytesIO(b"{}"),
            )
        if kind == "malformed":
            return nullcontext(SimpleNamespace(status=200, read=lambda: b"invalid"))
        if kind == "slow":
            clock[0] += pollers.GITHUB_TRUST_SLOW_REQUEST_SECONDS
        return _response(_base())

    monkeypatch.setattr(pollers.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(pollers, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    total = pollers.GITHUB_TRUST_ATTEMPTS_PER_FIRE_TOTAL
    for _ in range(total + 3):
        result = pollers._github_attest_in_fire(
            fire, pollers._github_api_attestation, "repos/acme/widget/git/ref/heads/main", "",
        )
    if kind in {"healthy", "not-found"}:
        assert len(calls) == total + 3
        assert fire.attempts == 0
        assert result == ((404, {}) if kind == "not-found" else (200, _base()))
    else:
        assert len(calls) == total
        assert fire.attempts == total
        assert result is None
        assert pollers._github_attestation_failure.get() == "budget"


def test_framework_base_cache_is_scoped_by_repo_and_exact_ref_and_fire(monkeypatch):
    calls = []

    def api(endpoint, token):
        calls.append(endpoint)
        if "/pulls/" in endpoint:
            number = int(endpoint.rsplit("/", 1)[1])
            repo = endpoint.split("repos/")[1].split("/pulls/")[0]
            return 200, _live(_item(number, repo=repo, base_ref="main" if number < 13 else "Main"))
        ref = endpoint.rsplit("/", 1)[1]
        return 200, _base(ref)

    monkeypatch.setattr(pollers, "_github_api_attestation", api)
    for _ in range(2):
        fire = pollers._GithubFireAttestation()
        calls.clear()
        for item in (
            _item(), _item(12, repo="ACME/Widget"), _item(13, base_ref="Main"),
            _item(repo="other/widget"),
        ):
            assert pollers._github_attest_in_fire(
                fire, pollers._github_framework_trigger_is_trusted,
                item["repo"], item, "", "mimir-bot",
            ) is True
        assert len([call for call in calls if "/git/ref/" in call]) == 3
        # A cached PR/base read is not a cached verdict.
        item = {**_item(), "base_sha": "d" * 40}
        assert pollers._github_attest_in_fire(
            fire, pollers._github_framework_trigger_is_trusted,
            item["repo"], item, "", "mimir-bot",
        ) is False


@pytest.mark.parametrize("mismatch", ["closed", "author", "base", "head"])
def test_framework_genuine_untrusted_verdict_is_not_unavailable(monkeypatch, mismatch):
    item = _item()
    live = _live(item)
    if mismatch == "closed":
        live["state"] = "closed"
    elif mismatch == "author":
        live["user"]["login"] = "outsider"
    elif mismatch == "base":
        item["base_sha"] = "d" * 40
    else:
        item["head_sha"] = "d" * 40
    monkeypatch.setattr(
        pollers, "_github_api_attestation",
        lambda endpoint, token: (200, live if "/pulls/" in endpoint else _base()),
    )
    assert pollers._github_framework_trigger_is_trusted(
        item["repo"], item, "", "mimir-bot",
    ) is False


_BOUNDARY_MISMATCHES = [
    "event", "repo", "number", "characters", "closed", "live_number", "number_type",
    "live_author", "claimed_author", "live_head_repo", "claimed_head_repo",
    "head_remote", "head_ref", "head_sha", "base_ref", "url",
    "missing_base_ref", "tip_ref", "tip_type", "tip_sha", "base_sha",
]


@pytest.mark.parametrize("mismatch", _BOUNDARY_MISMATCHES)
def test_framework_trust_boundary_rejects_mismatched_live_input(monkeypatch, mismatch):
    item = _item()
    repo = item["repo"]
    live = _live(item)
    tip = _base()
    if mismatch == "event":
        item["event_type"] = "unknown"
    elif mismatch == "repo":
        repo = "acme/widget/extra"
    elif mismatch == "number":
        item["number"] = 0
    elif mismatch == "characters":
        repo = "acme$/widget"
    elif mismatch == "closed":
        live["state"] = "closed"
    elif mismatch == "live_number":
        live["number"] = 12
    elif mismatch == "number_type":
        live["number"] = 11.0
    elif mismatch == "live_author":
        live["user"]["login"] = "outsider"
    elif mismatch == "claimed_author":
        item["author"] = "outsider"
    elif mismatch == "live_head_repo":
        live["head"]["repo"]["full_name"] = "other/widget"
    elif mismatch == "claimed_head_repo":
        item["head_repo"] = "other/widget"
    elif mismatch in {"head_remote", "head_ref", "head_sha", "base_ref", "url", "base_sha"}:
        item[mismatch] = "mismatched"
    elif mismatch == "missing_base_ref":
        item["base_ref"] = live["base"]["ref"] = None
    elif mismatch == "tip_ref":
        tip["ref"] = "refs/heads/other"
    elif mismatch == "tip_type":
        tip["object"]["type"] = "tag"
    else:
        assert mismatch == "tip_sha"
        item["base_sha"] = tip["object"]["sha"] = "b" * 39
    monkeypatch.setattr(
        pollers, "_github_api_attestation",
        lambda endpoint, token: (200, live if "/pulls/" in endpoint else tip),
    )
    assert pollers._github_framework_trigger_is_trusted(repo, item, "", "mimir-bot") is False


async def test_framework_slow_volume_defers_extras_never_delivers_untrusted(tmp_path, monkeypatch):
    init_logger(tmp_path / "events.jsonl", session_id="slow-volume")
    items = [_item(number) for number in range(11, 19)]
    calls = []
    monkeypatch.setattr(pollers, "GITHUB_TRUST_SLOW_REQUEST_SECONDS", 0)

    def urlopen(request, *, timeout):
        endpoint = request.full_url.removeprefix("https://api.github.com/")
        calls.append(endpoint)
        payload = _live(_item(int(endpoint.rsplit("/", 1)[1]))) if "/pulls/" in endpoint else _base()
        return _response(payload)

    monkeypatch.setattr(pollers.urllib.request, "urlopen", urlopen)
    skill = tmp_path / "skill"
    skill.mkdir()
    (skill / "poller.py").write_text(
        f"import json\nfor item in {items!r}:\n    print(json.dumps(item))\n",
    )
    cfg = pollers.PollerConfig(
        name="slow-volume", command=f"{sys.executable} poller.py", cron="* * * * *",
        env={"MIMIR_GITHUB_SELF_LOGIN": "mimir-bot"}, skill_dir=skill,
        trust_source="github", batch_size=1,
    )
    delivered = []

    async def enqueue(event):
        delivered.append(event)
        return True

    assert await pollers.run_poller(cfg, enqueue=enqueue, home=tmp_path) == 5
    assert len(calls) == pollers.GITHUB_TRUST_ATTEMPTS_PER_FIRE_TOTAL
    assert calls.count("repos/acme/widget/git/ref/heads/main") == 1
    assert all(not event.ifc_labels.has_untrusted_active_ingest for event in delivered)
    entries = poller_recovery._load_state(cfg.resolved_persist_dir())["inflight"].values()
    assert sum(entry.get("pending_enqueue") is True for entry in entries) == 3
    assert len(list((cfg.resolved_persist_dir() / ".delivery-receipts").iterdir())) == 5


def test_framework_cached_inputs_remain_usable_after_budget_exhaustion(monkeypatch):
    fire = pollers._GithubFireAttestation()
    monkeypatch.setattr(pollers, "GITHUB_TRUST_ATTEMPTS_PER_FIRE_TOTAL", 2)
    monkeypatch.setattr(pollers, "GITHUB_TRUST_SLOW_REQUEST_SECONDS", 0)
    calls = []

    def urlopen(request, *, timeout):
        calls.append(request.full_url)
        return _response(_live(_item()) if "/pulls/" in request.full_url else _base())

    monkeypatch.setattr(pollers.urllib.request, "urlopen", urlopen)
    for item, expected in (
        (_item(), True), (_item(), True), ({**_item(), "base_sha": "d" * 40}, False),
    ):
        assert pollers._github_attest_in_fire(
            fire, pollers._github_framework_trigger_is_trusted,
            item["repo"], item, "", "mimir-bot",
        ) is expected
    assert fire.attempts == 2
    assert len(calls) == 2


async def test_framework_genuine_untrusted_delivery_and_recovery_stay_untrusted(tmp_path, monkeypatch):
    init_logger(tmp_path / "events.jsonl", session_id="untrusted-remediation")
    item = _item()
    live = _live(item)
    live["user"]["login"] = "outsider"
    monkeypatch.setattr(
        pollers, "_github_api_attestation",
        lambda endpoint, token: (200, live if "/pulls/" in endpoint else _base()),
    )
    skill = tmp_path / "skill"
    skill.mkdir()
    (skill / "poller.py").write_text(f"import json\nprint(json.dumps({item!r}))\n")
    cfg = pollers.PollerConfig(
        name="untrusted-remediation", command=f"{sys.executable} poller.py", cron="* * * * *",
        env={"MIMIR_GITHUB_SELF_LOGIN": "mimir-bot"}, skill_dir=skill, trust_source="github",
    )
    delivered = []

    async def enqueue(event):
        delivered.append(event)
        return True

    assert await pollers.run_poller(cfg, enqueue=enqueue, home=tmp_path) == 1
    [event] = delivered
    assert event.ifc_labels.has_untrusted_active_ingest
    persist = cfg.resolved_persist_dir()
    entry = poller_recovery._load_state(persist)["inflight"][event.source_id]
    restored = await poller_recovery._restore_event(
        entry, poller_name=cfg.name, channel_id=cfg.channel_id(),
        service_principal=event.service_principal, service_authority=event.service_authority,
        trust_source="github", github_token="", github_self_login="mimir-bot",
    )
    assert restored is not None
    assert restored.ifc_labels.has_untrusted_active_ingest


@pytest.mark.parametrize("failure", ["budget", "transport", "http", "malformed"])
@pytest.mark.parametrize("stage", ["pull", "base"])
@pytest.mark.parametrize("batch_size", [1, 2])
async def test_framework_unavailable_defers_without_receipt_then_retries(
    tmp_path, monkeypatch, failure, stage, batch_size,
):
    logs = tmp_path / "events.jsonl"
    init_logger(logs, session_id="attestation-budget")
    items = [_item(11), _item(12)][:batch_size]
    calls = []
    unavailable = True
    original_limit = pollers.GITHUB_TRUST_ATTEMPTS_PER_FIRE_TOTAL
    # For base-stage exhaustion, the first (slow) PR read uses the slot.
    if failure == "budget":
        monkeypatch.setattr(pollers, "GITHUB_TRUST_ATTEMPTS_PER_FIRE_TOTAL", int(stage == "base"))
        monkeypatch.setattr(pollers, "GITHUB_TRUST_SLOW_REQUEST_SECONDS", 0)

    def urlopen(request, *, timeout):
        endpoint = request.full_url.removeprefix("https://api.github.com/")
        calls.append(endpoint)
        is_pull = "/pulls/" in endpoint
        if unavailable and (is_pull == (stage == "pull")) and failure != "budget":
            if failure == "transport":
                raise OSError("private error text")
            if failure == "http":
                raise pollers.urllib.error.HTTPError(
                    request.full_url, 503, "private error text", {}, io.BytesIO(b"{}"),
                )
            return nullcontext(SimpleNamespace(status=200, read=lambda: b"bad json"))
        return _response(_live(_item(int(endpoint.rsplit("/", 1)[1]))) if is_pull else _base())

    monkeypatch.setattr(pollers.urllib.request, "urlopen", urlopen)
    skill = tmp_path / "skill"
    skill.mkdir()
    # Source only emits initially; subsequent delivery must come from recovery.
    (skill / "poller.py").write_text(
        "import json, os\nfrom pathlib import Path\n"
        "state = Path(os.environ['STATE_DIR']) / '.recovery.json'\n"
        "if not (json.loads(state.read_text()) if state.exists() else {}).get('inflight'):\n"
        f"    for item in {items!r}:\n        print(json.dumps(item))\n",
    )
    cfg = pollers.PollerConfig(
        name="budget-test", command=f"{sys.executable} poller.py", cron="* * * * *",
        env={"MIMIR_GITHUB_SELF_LOGIN": "mimir-bot"}, skill_dir=skill,
        trust_source="github", batch_size=batch_size,
    )
    delivered = []

    async def enqueue(event):
        delivered.append(event)
        return True

    assert await pollers.run_poller(cfg, enqueue=enqueue, home=tmp_path) == 0
    assert delivered == []
    persist = cfg.resolved_persist_dir()
    before = poller_recovery._load_state(persist)
    [source_id] = before["inflight"]
    entry = before["inflight"][source_id]
    assert entry["pending_enqueue"] is True
    assert entry["attempts"] == 0
    assert not (persist / ".delivery-receipts").exists()
    notices = [json.loads(line) for line in logs.read_text().splitlines()
               if json.loads(line)["type"] == "github_framework_attestation_unavailable"]
    assert notices
    expected_cause = {
        "budget": "budget", "transport": "transport",
        "http": "unexpected_status", "malformed": "malformed_payload",
    }[failure]
    assert {notice["cause"] for notice in notices} == {expected_cause}
    assert "private error text" not in json.dumps(notices)
    if failure == "budget":
        assert len(calls) == int(stage == "base")

    # The next fire starts fresh, re-attests and acknowledges exactly once.
    unavailable = False
    calls.clear()
    monkeypatch.setattr(pollers, "GITHUB_TRUST_ATTEMPTS_PER_FIRE_TOTAL", original_limit)
    monkeypatch.setattr(pollers, "GITHUB_TRUST_SLOW_REQUEST_SECONDS", 3600)
    await pollers.run_poller(cfg, enqueue=enqueue, home=tmp_path)
    assert len(calls) == batch_size + 1
    assert calls.count("repos/acme/widget/git/ref/heads/main") == 1
    [event] = delivered
    assert event.source_id == source_id
    assert not event.ifc_labels.has_untrusted_active_ingest
    assert all(source.integrity == "trusted" for source in event.ifc_labels.sources)
    saved = poller_recovery._load_state(persist)["inflight"][source_id]
    assert "pending_enqueue" not in saved
    assert saved["attempts"] == 0
    for item in items:
        digest = hashlib.sha256(item["delivery_key"].encode()).hexdigest()
        assert (persist / ".delivery-receipts" / digest).exists()


@pytest.mark.parametrize("path", ["pending", "failed", "transient", "unclean"])
@pytest.mark.parametrize("failure", ["transport", "budget"])
async def test_framework_recovery_unavailable_preserves_entry_and_cursor(
    tmp_path, monkeypatch, path, failure,
):
    init_logger(tmp_path / "diagnostics.jsonl", session_id="recovery-attestation")
    now = datetime.now(timezone.utc)
    old = (now - timedelta(minutes=2)).isoformat()
    outcome_at = (now - timedelta(minutes=1)).isoformat()
    event = AgentEvent(
        trigger="poller", channel_id="poller:budget-test", content="remediation",
        source_id="pending-remediation", source="poller", extra={"items": [_item()]},
    )
    await poller_recovery.stash_enqueued_event(
        tmp_path, event, enqueued_at=old, pending_enqueue=path == "pending",
    )
    state = poller_recovery._load_state(tmp_path)
    state["last_reconciled"] = old
    if path == "transient":
        state["inflight"][event.source_id]["transient_due_at"] = outcome_at
    poller_recovery._save_state(tmp_path, state)
    events = tmp_path / "outcomes.jsonl"
    record = {
        "type": "liveness_unclean_restart" if path == "unclean" else "turn_failed",
        "timestamp": outcome_at, "channel_id": event.channel_id, "source_id": event.source_id,
    }
    events.write_text(json.dumps(record) + "\n" if path in {"failed", "unclean"} else "")

    def unavailable(*args, **kwargs):
        raise TimeoutError("unavailable")

    monkeypatch.setattr(pollers.urllib.request, "urlopen", unavailable)
    delivered = []

    async def enqueue(event):
        delivered.append(event)
        return True

    for _ in range(2):
        fire = pollers._GithubFireAttestation(
            attempts=pollers.GITHUB_TRUST_ATTEMPTS_PER_FIRE_TOTAL if failure == "budget" else 0,
        )
        summary = await poller_recovery.reconcile_failed_turns(
            poller_name="budget-test", channel_id=event.channel_id,
            persist_dir=tmp_path, events_path=events, enqueue=enqueue,
            trust_source="github", github_self_login="mimir-bot",
            github_fire=fire,
        )
        assert summary["deferred"] == 1
        assert summary["reenqueued"] == summary["dropped"] == summary["gave_up"] == 0
        assert delivered == []
        saved = poller_recovery._load_state(tmp_path)
        assert saved["last_reconciled"] == old
        if path == "failed":
            assert saved["inflight"][event.source_id].pop("last_outcome_at") == outcome_at
            saved["inflight"][event.source_id].pop("quota_waiting", None)
        assert saved["inflight"] == state["inflight"]
    if failure == "budget":
        notices = [json.loads(line) for line in (tmp_path / "diagnostics.jsonl").read_text().splitlines()
                   if json.loads(line)["type"] == "github_framework_attestation_unavailable"]
        assert len(notices) == 2
        assert all(notice["cause"] == "budget" for notice in notices)
