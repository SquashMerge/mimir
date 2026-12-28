"""GitHub attestation budgets, deferral and recovery boundaries."""
from __future__ import annotations

import hashlib
import io
import json
import sys
import urllib.error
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
        "base": {"ref": item["base_ref"], "sha": "c" * 40},
    }


def _base(ref="main"):
    return {"ref": f"refs/heads/{ref}", "object": {"type": "commit", "sha": "b" * 40}}


def _response(payload, status=200):
    return nullcontext(SimpleNamespace(status=status, read=lambda: json.dumps(payload).encode()))


def _actor_item(event_type="pr_opened", number=11):
    path = "issues" if event_type in {"issue_opened", "issue_comment"} else "pull"
    fragment = {
        "issue_comment": "#issuecomment-101",
        "pr_review_comment": "#discussion_r102",
        "pr_review": "#pullrequestreview-103",
    }.get(event_type, "")
    return {
        "event_type": event_type, "repo": "acme/widget", "number": number,
        "url": f"https://github.com/acme/widget/{path}/{number}{fragment}",
        "previous_head": "a" * 40, "new_head": "b" * 40, "head_sha": "b" * 40,
        "requested_reviewer": "bot",
        "actor": "producer-claim", "author_is_trusted": True, "pr_author_is_trusted": True,
        "prompt": f"Private PR text for #{number}", "delivery_key": f"review-{number}",
    }


def _actor_response(event_type):
    user = {"login": "live-user"}
    if event_type == "pr_synchronize":
        return {"commits": [{"committer": user}]}
    if event_type == "pr_review_requested":
        return [{"event": "review_requested", "requested_reviewer": {"login": "bot"}, "actor": user}]
    return {"user": user, "head": {"sha": "b" * 40}}


def _actor_poller(tmp_path, items, *, batch_size=1):
    skill = tmp_path / "skill"
    skill.mkdir()
    # A cursor-based source does not emit the same event again on recovery.
    (skill / "poller.py").write_text(
        "import json, os\nfrom pathlib import Path\n"
        "cursor = Path(os.environ['STATE_DIR']) / 'cursor'\n"
        "if not cursor.exists():\n"
        f"    for item in {items!r}:\n        print(json.dumps(item))\n"
        "    cursor.touch()\n",
    )
    return pollers.PollerConfig(
        name="actor-attestation-test", command=f"{sys.executable} poller.py", cron="* * * * *",
        env={"GITHUB_TOKEN": "server-token"}, skill_dir=skill, trust_source="github",
        batch_size=batch_size,
    )


@pytest.mark.parametrize("event_type,failure,cause,trusted", [
    (event_type, "transport", "transport", True)
    for event_type in sorted(pollers._GITHUB_ACTOR_EVENT_TYPES)
] + [
    ("pr_opened", "timeout", "timeout", True),
    ("pr_opened", "wrapped-timeout", "timeout", True),
    ("pr_opened", 503, "http_503", True),
    ("pr_opened", 429, "http_429", False),
    ("pr_opened", 403, "http_403", True),
    ("pr_opened", 408, "http_408", True),
    ("pr_opened", "budget", "budget", True),
    ("pr_opened", "invalid-json", "malformed_payload", True),
    ("pr_opened", "invalid-utf8", "malformed_payload", True),
    ("pr_opened", "incomplete-read", "transport", True),
    ("pr_opened", "collaborator-check", "collaborator_timeout", True),
    ("pr_opened", "membership-check", "membership_transport", False),
])
async def test_unanswered_github_actor_attestation_waits_without_charging(
    tmp_path, monkeypatch, event_type, failure, cause, trusted,
):
    log_path = tmp_path / "events.jsonl"
    init_logger(log_path, session_id="actor-deferral")
    item = _actor_item(event_type)
    cfg = _actor_poller(tmp_path, [item])
    calls = []
    unavailable = True
    limit = pollers.GITHUB_TRUST_ATTEMPTS_PER_FIRE_TOTAL
    if failure == "budget":
        monkeypatch.setattr(pollers, "GITHUB_TRUST_ATTEMPTS_PER_FIRE_TOTAL", 0)

    def urlopen(request, *, timeout):
        assert request.get_header("Authorization") == "Bearer server-token"
        endpoint = request.full_url.removeprefix("https://api.github.com/")
        calls.append(endpoint)
        if "/collaborators/" in endpoint:
            assert endpoint == "repos/acme/widget/collaborators/live-user"
            if unavailable and failure == "collaborator-check":
                raise TimeoutError("private network error")
            return _response(None, 204 if trusted else 404)
        if "/memberships/" in endpoint:
            assert endpoint == "orgs/acme/memberships/live-user"
            if unavailable and failure == "membership-check":
                raise OSError("private network error")
            return _response(None, 404)
        if unavailable:
            private_error = f"server-token: {item['prompt']}"
            if failure == "transport":
                raise OSError(private_error)
            if failure == "timeout":
                raise TimeoutError(private_error)
            if failure == "wrapped-timeout":
                raise urllib.error.URLError(TimeoutError(private_error))
            if failure == "incomplete-read":
                raise pollers.http.client.IncompleteRead(private_error.encode())
            if isinstance(failure, int):
                raise urllib.error.HTTPError(
                    request.full_url, failure, private_error, {}, io.BytesIO(private_error.encode()),
                )
            if failure in {"invalid-json", "invalid-utf8"}:
                body = b"\xff" if failure == "invalid-utf8" else b"invalid"
                return nullcontext(SimpleNamespace(status=200, read=lambda: body))
        return _response(_actor_response(event_type))

    monkeypatch.setattr(pollers.urllib.request, "urlopen", urlopen)
    delivered = []

    async def enqueue(event):
        delivered.append(event)
        return True

    persist = cfg.resolved_persist_dir()
    started = []
    for _ in range(2):
        assert await pollers.run_poller(cfg, enqueue=enqueue, home=tmp_path) == 0
        assert delivered == []
        [source_id] = poller_recovery._load_state(persist)["inflight"]
        entry = poller_recovery._load_state(persist)["inflight"][source_id]
        assert entry["pending_enqueue"] is True
        assert entry["attempts"] == 0
        assert not (persist / ".delivery-receipts").exists()
        started.append(entry["unanswered_since"])
    assert started[0] == started[1]

    first_calls = {
        "budget": 0, "collaborator-check": 2, "membership-check": 3,
    }.get(failure, 1)
    assert len(calls) == 2 * first_calls
    notices = [record for record in map(json.loads, log_path.read_text().splitlines())
               if record["type"] == "github_actor_attestation_unavailable"]
    assert len(notices) == (1 if failure == "budget" else 2)
    assert {(row["repository"], row["number"], row["github_event_type"], row["cause"])
            for row in notices} == {("acme/widget", 11, event_type, cause)}
    assert "server-token" not in json.dumps(notices)
    assert "private network error" not in json.dumps(notices)
    assert item["prompt"] not in json.dumps(notices)

    unavailable = False
    calls.clear()
    monkeypatch.setattr(pollers, "GITHUB_TRUST_ATTEMPTS_PER_FIRE_TOTAL", limit)
    await pollers.run_poller(cfg, enqueue=enqueue, home=tmp_path)
    [event] = delivered
    assert event.source_id == source_id
    assert event.content == item["prompt"]
    [result] = event.extra["items"]
    assert result["actor"] == "live-user"
    assert result["author_is_trusted"] is trusted
    assert event.ifc_labels.has_untrusted_active_ingest is not trusted
    saved = poller_recovery._load_state(persist)["inflight"][source_id]
    assert "pending_enqueue" not in saved
    assert "unanswered_since" not in saved
    assert saved["attempts"] == 0
    assert len(calls) == (2 if trusted else 3)
    assert (persist / ".delivery-receipts" / hashlib.sha256(item["delivery_key"].encode()).hexdigest()).exists()


@pytest.mark.parametrize("status,payload,actor", [
    (404, {"user": {"login": "misleading"}}, None),
    (401, None, None),
    (204, None, None),
    (200, {"user": None}, None),
    (200, {"user": {"login": "outsider"}}, "outsider"),
])
async def test_github_actor_definitive_negative_delivers_without_deferral(
    tmp_path, monkeypatch, status, payload, actor,
):
    log_path = tmp_path / "events.jsonl"
    init_logger(log_path, session_id="actor-definitive")
    cfg = _actor_poller(tmp_path, [_actor_item()])
    calls = []

    def urlopen(request, *, timeout):
        endpoint = request.full_url.removeprefix("https://api.github.com/")
        calls.append(endpoint)
        if endpoint in {"repos/acme/widget/collaborators/outsider", "orgs/acme/memberships/outsider"}:
            return _response(None, 404)
        assert endpoint == "repos/acme/widget/issues/11"
        if status >= 400:
            raise urllib.error.HTTPError(
                request.full_url, status, "refused", {}, io.BytesIO(json.dumps(payload).encode()),
            )
        return _response(payload, status)

    monkeypatch.setattr(pollers.urllib.request, "urlopen", urlopen)
    delivered = []

    async def enqueue(event):
        delivered.append(event)
        return True

    assert await pollers.run_poller(cfg, enqueue=enqueue, home=tmp_path) == 1
    [event] = delivered
    [result] = event.extra["items"]
    assert result["actor"] == actor
    assert result["author_is_trusted"] is False
    assert event.ifc_labels.has_untrusted_active_ingest
    assert len(calls) == (3 if actor else 1)
    state = poller_recovery._load_state(cfg.resolved_persist_dir())
    assert "pending_enqueue" not in state["inflight"][event.source_id]
    assert "github_actor_attestation_unavailable" not in log_path.read_text()


async def test_github_actor_deferral_holds_mixed_batch(tmp_path, monkeypatch):
    log_path = tmp_path / "events.jsonl"
    init_logger(log_path, session_id="actor-mixed-batch")
    items = [_actor_item(number=11), _actor_item(number=12)]
    cfg = _actor_poller(tmp_path, items, batch_size=2)
    ready = False

    def api(endpoint, token):
        if endpoint == "repos/acme/widget/issues/12" and not ready:
            pollers._github_attestation_failure.set(items[1]["prompt"])
            return None
        if "/collaborators/" in endpoint:
            return 204, None
        return 200, _actor_response("pr_opened")

    monkeypatch.setattr(pollers, "_github_api_attestation", api)
    delivered = []

    async def enqueue(event):
        delivered.append(event)
        return True

    await pollers.run_poller(cfg, enqueue=enqueue, home=tmp_path)
    assert delivered == []
    [notice] = [row for row in map(json.loads, log_path.read_text().splitlines())
                if row["type"] == "github_actor_attestation_unavailable"]
    assert notice["cause"] == "transport"
    ready = True
    await pollers.run_poller(cfg, enqueue=enqueue, home=tmp_path)
    [event] = delivered
    assert all(item["prompt"] in event.content for item in items)
    assert [item["author_is_trusted"] for item in event.extra["items"]] == [True, True]
    assert not event.ifc_labels.has_untrusted_active_ingest


async def test_github_actor_recovery_rotates_past_budget_spenders_in_large_batch(
    tmp_path, monkeypatch,
):
    init_logger(tmp_path / "events.jsonl", session_id="actor-fairness")
    last = 53
    cfg = _actor_poller(tmp_path, [_actor_item(number=number) for number in range(1, last + 1)])
    ceiling = pollers.GITHUB_TRUST_ATTEMPTS_PER_FIRE_TOTAL
    calls = []

    def urlopen(request, *, timeout):
        endpoint = request.full_url.removeprefix("https://api.github.com/")
        if "/collaborators/" in endpoint:
            return _response(None, 204)
        number = int(endpoint.rsplit("/", 1)[1])
        calls.append(number)
        if number != last:
            raise TimeoutError()
        return _response(_actor_response("pr_opened"))

    monkeypatch.setattr(pollers.urllib.request, "urlopen", urlopen)
    delivered = []

    async def enqueue(event):
        delivered.append(event)
        return True

    await pollers.run_poller(cfg, enqueue=enqueue, home=tmp_path)
    assert calls == list(range(1, ceiling + 1))
    assert delivered == []
    assert len(poller_recovery._load_state(cfg.resolved_persist_dir())["inflight"]) == last

    # The early reads always time out. Each pending event must nevertheless
    # get a chance before any of those still-unanswered reads go round again.
    recovery_share = ceiling // 2
    tried_in_recovery = []
    for _ in range((last + recovery_share - 1) // recovery_share):
        calls.clear()
        await pollers.run_poller(cfg, enqueue=enqueue, home=tmp_path)
        assert sum(number != last for number in calls) <= recovery_share
        tried_in_recovery.extend(calls)
        if delivered:
            break
    assert tried_in_recovery[:last] == list(range(1, last + 1))
    [event] = delivered
    assert event.extra["items"][0]["number"] == last
    assert not event.ifc_labels.has_untrusted_active_ingest
    state = poller_recovery._load_state(cfg.resolved_persist_dir())
    assert all(entry["attempts"] == 0 for entry in state["inflight"].values())


@pytest.mark.parametrize("kind", ["transport", "timeout", "malformed", "http", "slow", "healthy"])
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
        if kind == "http":
            raise pollers.urllib.error.HTTPError(
                request.full_url, 503, "unavailable", {}, io.BytesIO(b"{}"),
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
    if kind == "healthy":
        assert len(calls) == total + 3
        assert fire.attempts == 0
        assert result == (200, _base())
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


@pytest.mark.parametrize("mismatch,stage,status", [
    (mismatch, None, None) for mismatch in ("closed", "author", "base", "head")
] + [
    ("http", stage, status)
    for stage in ("pull", "base") for status in (400, 401, 404, 410, 422)
])
def test_framework_genuine_untrusted_verdict_is_not_unavailable(
    monkeypatch, mismatch, stage, status,
):
    item = _item()
    live = _live(item)
    notices = []
    calls = []
    monkeypatch.setattr(pollers, "get_logger", lambda: SimpleNamespace(
        log_sync=lambda *args, **kwargs: notices.append((args, kwargs)),
    ))
    if mismatch == "closed":
        live["state"] = "closed"
    elif mismatch == "author":
        live["user"]["login"] = "outsider"
    elif mismatch == "base":
        item["base_sha"] = "d" * 40
    elif mismatch == "head":
        item["head_sha"] = "d" * 40

    def urlopen(request, *, timeout):
        is_pull = "/pulls/" in request.full_url
        calls.append("pull" if is_pull else "base")
        if mismatch == "http" and is_pull == (stage == "pull"):
            raise pollers.urllib.error.HTTPError(
                request.full_url, status, "client rejection", {}, io.BytesIO(b"{}"),
            )
        return _response(live if is_pull else _base())

    monkeypatch.setattr(pollers.urllib.request, "urlopen", urlopen)
    assert pollers._github_framework_trigger_is_trusted(
        item["repo"], item, "", "mimir-bot",
    ) is False
    assert notices == []
    if mismatch == "http":
        assert calls == (["pull"] if stage == "pull" else ["pull", "base"])


@pytest.mark.parametrize("failure", ["budget", "transport", "http", "rate_limit", "forbidden", "malformed"])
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
    # For base-stage budget exhaustion, the first (slow) PR read uses the slot.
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
            if failure in {"http", "rate_limit", "forbidden"}:
                raise pollers.urllib.error.HTTPError(
                    request.full_url, {"http": 503, "rate_limit": 429, "forbidden": 403}[failure],
                    "private error text", {}, io.BytesIO(b"{}"),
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
    assert entry["unanswered_since"]
    assert entry["attempts"] == 0
    assert not (persist / ".delivery-receipts").exists()
    notices = [json.loads(line) for line in logs.read_text().splitlines()
               if json.loads(line)["type"] == "github_framework_attestation_unavailable"]
    assert notices
    expected_cause = {
        "budget": "budget", "transport": "transport",
        "http": "unexpected_status", "rate_limit": "unexpected_status",
        "forbidden": "unexpected_status", "malformed": "malformed_payload",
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


@pytest.mark.parametrize("path", ["pending", "failed", "transient", "quota", "unclean"])
@pytest.mark.parametrize("queue_recovers_first", [False, True], ids=["expires", "reset"])
async def test_framework_recovery_unavailable_preserves_entry_and_cursor(
    tmp_path, monkeypatch, path, queue_recovers_first,
):
    diagnostics = tmp_path / "diagnostics.jsonl"
    init_logger(diagnostics, session_id="recovery-attestation")
    now = datetime.now(timezone.utc)
    clock = now
    monkeypatch.setattr(poller_recovery, "_utc_now", lambda: clock)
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
    if path in {"transient", "quota"}:
        state["inflight"][event.source_id]["transient_due_at"] = outcome_at
        if path == "quota":
            state["inflight"][event.source_id]["quota_waiting"] = True
    poller_recovery._save_state(tmp_path, state)
    events = tmp_path / "outcomes.jsonl"
    record = {
        "type": "liveness_unclean_restart" if path == "unclean" else "turn_failed",
        "timestamp": outcome_at, "channel_id": event.channel_id, "source_id": event.source_id,
    }
    events.write_text(json.dumps(record) + "\n" if path in {"failed", "unclean"} else "")
    unavailable = True
    offers = []

    def urlopen(request, *, timeout):
        if unavailable:
            raise TimeoutError("unavailable")
        return _response(_live(_item()) if "/pulls/" in request.full_url else _base())

    monkeypatch.setattr(pollers.urllib.request, "urlopen", urlopen)

    async def enqueue(event):
        offers.append(event)
        return False

    async def reconcile():
        return await poller_recovery.reconcile_failed_turns(
            poller_name="budget-test", channel_id=event.channel_id,
            persist_dir=tmp_path, events_path=events, enqueue=enqueue,
            trust_source="github", github_self_login="mimir-bot",
            max_defer_seconds=10 * 3600,
        )

    for elapsed in (0, 47):
        clock = now + timedelta(hours=elapsed)
        summary = await reconcile()
        assert summary["deferred"] == 1
        assert summary["reenqueued"] == summary["dropped"] == summary["gave_up"] == 0
        assert not offers
        saved = poller_recovery._load_state(tmp_path)
        assert saved["last_reconciled"] == old
        assert saved["inflight"][event.source_id].pop("unanswered_since") == now.isoformat()
        if path == "failed":
            assert saved["inflight"][event.source_id].pop("last_outcome_at") == outcome_at
            saved["inflight"][event.source_id].pop("quota_waiting", None)
        assert saved["inflight"] == state["inflight"]

    if queue_recovers_first:
        unavailable = False
        summary = await reconcile()
        assert summary["queue_full"] is True
        assert len(offers) == 1
        assert "unanswered_since" not in poller_recovery._load_state(tmp_path)["inflight"][event.source_id]
        clock = now + timedelta(hours=49)
        summary = await reconcile()
        assert summary["queue_full"] is True and summary["gave_up"] == 0
        assert len(offers) == 2
        unavailable = True
        await reconcile()
        [entry] = poller_recovery._load_state(tmp_path)["inflight"].values()
        assert entry["unanswered_since"] == clock.isoformat()
    else:
        clock = now + timedelta(hours=49)
        assert (await reconcile())["gave_up"] == 1
        assert (await reconcile())["gave_up"] == 0
        assert not offers and not poller_recovery._load_state(tmp_path)["inflight"]
        [notice] = [row for row in map(json.loads, diagnostics.read_text().splitlines())
                    if row["type"] == "poller_turn_gave_up"]
        assert notice["source_id"] == event.source_id
        assert "GitHub attestation remained unanswered" in notice["detail"]


async def test_fresh_framework_events_keep_read_budget_during_recovery(tmp_path, monkeypatch):
    init_logger(tmp_path / "events.jsonl", session_id="fresh-attestation")
    fresh = [
        _item(number) | {"event_type": event_type}
        for number, event_type in enumerate(sorted(pollers._GITHUB_FRAMEWORK_TRIGGER_EVENT_TYPES), 11)
    ]
    cfg = _actor_poller(tmp_path, fresh)
    cfg.env["MIMIR_GITHUB_SELF_LOGIN"] = "mimir-bot"
    persist = cfg.resolved_persist_dir()
    for number in range(1, 10):
        await poller_recovery.stash_enqueued_event(
            persist, AgentEvent(
                trigger="poller", channel_id=cfg.channel_id(), content="Waiting for GitHub",
                source_id=f"waiting-{number}", source="poller", extra={"items": [_actor_item(number=number)]},
            ), pending_enqueue=True,
        )
    backlog_reads = []
    delivered = []

    def urlopen(request, *, timeout):
        endpoint = request.full_url.removeprefix("https://api.github.com/")
        if "/issues/" in endpoint:
            backlog_reads.append(endpoint)
            raise TimeoutError()
        if "/pulls/" in endpoint:
            number = int(endpoint.rsplit("/", 1)[1])
            return _response(_live(next(item for item in fresh if item["number"] == number)))
        assert endpoint == "repos/acme/widget/git/ref/heads/main"
        return _response(_base())

    async def enqueue(event):
        delivered.extend(event.extra["items"])
        assert not event.ifc_labels.has_untrusted_active_ingest
        return True

    monkeypatch.setattr(pollers.urllib.request, "urlopen", urlopen)
    assert await pollers.run_poller(cfg, enqueue=enqueue, home=tmp_path) == len(fresh)
    assert len(backlog_reads) == pollers.GITHUB_TRUST_ATTEMPTS_PER_FIRE_TOTAL // 2
    assert [item["event_type"] for item in delivered] == [item["event_type"] for item in fresh]
