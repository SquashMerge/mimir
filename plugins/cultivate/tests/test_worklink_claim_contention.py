"""Clean contention is scheduling state, not permission to forgive real failures."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import fcntl
import os
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

from mimir_cultivate.worklink import dispatch_failures as failures
from mimir_cultivate.worklink.claims import ChainlinkClaims, ClaimResult, _ChainlinkContentionExhausted
from mimir_cultivate.worklink.orchestrator import WorklinkRunner


@pytest.mark.parametrize("retained", ["run", "dangling_run", "factory"])
def test_claim_contention_retained_state_is_not_deferred(tmp_path, monkeypatch, retained):
    from mimir_cultivate.worklink import orchestrator

    runner = WorklinkRunner(home=tmp_path, repo=tmp_path)
    if retained in {"run", "dangling_run"}:
        path = tmp_path / "state" / "worklink" / "runs" / "2307.json"
        path.parent.mkdir(parents=True)
        if retained == "run":
            path.write_text("unparseable retained recovery state")
        else:
            path.symlink_to(tmp_path / "missing")
    else:
        monkeypatch.setattr(orchestrator, "load_factory_records_for_issue", lambda *_: [object()])
    result = runner._defer_leaf_claim(
        2307, ClaimResult(False, reason="claim_contention_deferred"), autonomous=True,
    )
    assert result.status == "failed" and "retained" in result.reason
    assert not failures.load_failure_state(failures.dispatch_failure_state_dir(tmp_path)).get(
        "claim_contention_backoffs",
    )


@pytest.mark.parametrize("hold", [
    {}, None, {"retry_after": 123}, {"retry_after": "bad"},
    {"retry_after": "2026-12-03T16:20:00"},
])
def test_claim_contention_malformed_backoff_fails_closed(tmp_path, hold):
    state_dir = failures.dispatch_failure_state_dir(tmp_path)
    with failures.failure_state_transaction(state_dir) as state:
        state["claim_contention_backoffs"] = {"2307": hold}
    now = datetime(2026, 12, 3, 16, 20, tzinfo=UTC)
    # None in a mapping is corrupt too, not the same as an absent entry.
    assert failures.pending_failure_alerts(state_dir, now=now) == ({2307}, [])
    assert failures.autonomous_dispatch_block_reason(state_dir, 2307, now=now)


def test_claim_deferral_does_not_replace_real_incident(tmp_path):
    state_dir = failures.dispatch_failure_state_dir(tmp_path)
    now = datetime(2026, 12, 3, 16, 20, tzinfo=UTC)
    incident = failures.record_failure(
        state_dir, issue_id=2307, attempt=2, exit_status=1,
        error="retained checkout failed", log_path=None, now=now,
        work_path="retained-checkout",
    )
    failures.record_claim_contention_deferral(state_dir, 2307, now=now)
    failures.clear_claim_contention_deferrals(state_dir, 2307)
    assert failures.current_failure_record(state_dir, 2307) == incident
    assert failures.autonomous_dispatch_block_reason(state_dir, 2307, now=now + timedelta(days=1))
    assert failures.record_claim_contention_deferral(
        state_dir, 2307, now=now + timedelta(days=1),
    )["consecutive"] == 1


@pytest.mark.skipif(sys.platform != "linux", reason="Linux exposes flock owners in /proc/locks")
def test_claim_contention_identifies_local_mutex_holder(tmp_path):
    path = tmp_path / "state" / "worklink" / "chainlink-claim.lock"
    path.parent.mkdir(parents=True)
    with path.open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert ChainlinkClaims._contention_lock_holder(tmp_path) == (
            f"chainlink-claim.lock held by PID {os.getpid()}"
        )
    assert ChainlinkClaims._contention_lock_holder(tmp_path) is None


def test_claim_contention_during_publication_repair_is_not_deferred(tmp_path, monkeypatch):
    client = ChainlinkClaims(agent_id="worker", home_path=tmp_path)
    monkeypatch.setattr(client, "_issue_labels", lambda _: set())
    monkeypatch.setattr(client, "review_ready_evidence", lambda *_, **__: SimpleNamespace(
        path=tmp_path / "evidence.json", payload={"pr_url": "https://github.com/example/repo/pull/1"},
    ))

    def contended_repair(*_, **__):
        raise _ChainlinkContentionExhausted("chainlink contention exhausted")

    monkeypatch.setattr(client, "transition_issue", contended_repair)
    with pytest.raises(_ChainlinkContentionExhausted):
        client.claim_issue(2307)


def test_ordinary_admission_escalates_publication_repair_contention(tmp_path, monkeypatch):
    from mimir_cultivate.worklink import autonomy

    monkeypatch.delenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", raising=False)
    monkeypatch.delenv("MIMIR_WORKLINK_AGENT_ID", raising=False)
    client = ChainlinkClaims(
        agent_id="worker", home_path=tmp_path,
        runner=lambda argv: pytest.fail(f"unexpected tracker command: {argv}"),
    )
    monkeypatch.setattr(client, "_issue_labels", lambda *_, **__: set())
    monkeypatch.setattr(client, "review_ready_evidence", lambda *_, **__: SimpleNamespace(
        path=tmp_path / "evidence.json", payload={"pr_url": "https://github.com/example/repo/pull/1"},
    ))

    def contended_repair(*_, **__):
        raise _ChainlinkContentionExhausted("chainlink contention exhausted")

    monkeypatch.setattr(client, "transition_issue", contended_repair)
    # Partial label repair is an operator incident, not a protected self-refusal:
    # nothing was journaled, so no admission state is left to recover.
    with pytest.raises(_ChainlinkContentionExhausted):
        autonomy.claim_ordinary_issue(
            tmp_path, client, 2307, [], labels=[], issue_title="", cap=None,
            before_claim=lambda: pytest.fail("publication repair must precede admission"),
        )
    assert not autonomy._admission_retained(tmp_path, 2307)


def test_claim_refuses_mismatched_tracker_identity_before_chainlink(tmp_path, monkeypatch):
    agent = tmp_path / ".chainlink/agent.json"
    agent.parent.mkdir()
    agent.write_text(
        '{"agent_id": "cultivate-worklink", "machine_id": "test-machine", "description": ""}'
    )
    monkeypatch.setenv("MIMIR_WORKLINK_AGENT_ID", "mimir-worklink")
    claims = ChainlinkClaims(
        agent_id="worklink-process", home_path=tmp_path,
        runner=lambda argv: pytest.fail(f"mismatched identity reached Chainlink: {argv}"),
    )
    with pytest.raises(ValueError, match="Worklink agent identity mismatch"):
        claims.claim_issue(2307)
