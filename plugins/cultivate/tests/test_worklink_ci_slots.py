"""Local resource reservations are independent of issue ownership during CI."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
import inspect
import json
import os
from pathlib import Path
import subprocess
import textwrap

import pytest

from mimir_cultivate.worklink.autonomy import acquire_ordinary_ci_slot, check_concurrency, claim_ordinary_issue
from mimir_cultivate.worklink.ci_recovery import save_checkpoint
from mimir_cultivate.worklink.claims import ChainlinkClaims, ClaimRecord
from mimir_cultivate.worklink.control import worklink_status
from mimir_cultivate.worklink.evidence import WorklinkEvidence
from mimir_cultivate.worklink.run_state import (
    WorklinkRunState, ci_wait_states, load_run_state, local_phase_lock_ids,
    process_start_ticks, run_state_path, save_run_state,
)


LOCK_CLAIMANT = "tracker"


class Tracker:
    def __init__(self):
        self.locks = {}
        self.acquisitions = 0
        self.labels = {}
        self.comments = {}
        self.calls = []
        self.fail = None

    def __call__(self, args):
        command = args[1:3]
        self.calls.append(command)
        output = ""
        if command == self.fail:
            return subprocess.CompletedProcess(args, 1, "", "unavailable")
        if command == ["locks", "list"]:
            output = {"locks": self.locks}
        elif command == ["locks", "claim"]:
            issue = int(args[3])
            if issue in self.locks:
                output = "already hold"
            else:
                # Chainlink names each lock's claimant and acquisition time.
                self.acquisitions += 1
                self.locks[issue] = {"issue_id": issue, "agent_id": LOCK_CLAIMANT,
                                     "claimed_at": f"2026-01-01T00:00:00.{self.acquisitions:06d}+00:00"}
        elif command == ["locks", "release"]:
            self.locks.pop(int(args[3]), None)
        elif command == ["locks", "steal"]:
            pass
        elif command == ["issue", "show"]:
            issue = int(args[3])
            output = {"labels": sorted(self.labels.get(issue, set())),
                      "comments": self.comments.get(issue, [])}
        elif command == ["issue", "list"]:
            label = args[args.index("--label") + 1]
            output = [{"id": issue} for issue, labels in self.labels.items() if label in labels]
        elif command == ["issue", "label"]:
            self.labels.setdefault(int(args[3]), set()).add(args[4])
        elif command == ["issue", "unlabel"]:
            self.labels.setdefault(int(args[3]), set()).discard(args[4])
        elif command == ["issue", "comment"]:
            self.comments.setdefault(int(args[3]), []).append(args[4])
        else:
            pytest.fail(f"unexpected tracker command: {args}")
        return subprocess.CompletedProcess(
            args, 0, json.dumps(output) if isinstance(output, (dict, list)) else output, "",
        )


@pytest.fixture
def slots(tmp_path, monkeypatch):
    monkeypatch.setenv("MIMIR_WORKLINK_AGENT_ID", LOCK_CLAIMANT)
    (tmp_path / "worklink.yaml").write_text("defaults:\n  max_concurrent: 1\n")
    tracker = Tracker()
    now = datetime.now(UTC)
    claims = ChainlinkClaims(
        agent_id="controller", home_path=tmp_path, runner=tracker, clock=lambda: now, sleeper=lambda _: None,
    )
    return claims, tracker


def waiting(home: Path, claims: ChainlinkClaims, issue: int = 10, phase="ci_wait"):
    claim = claims.claim_issue(issue).record
    assert claim is not None
    state = WorklinkRunState(
        issue, claim.attempt, "opencode", "local_subprocess", "controller", str(os.getpid()),
        f"issue/{issue}-a1", "main", "main", str(home), "", None,
        claim.claimed_at.isoformat(), checkout=str(home / "checkout"),
        process_start_ticks=process_start_ticks(os.getpid()), phase=phase,
    )
    save_run_state(home, state)
    return claim, state


def park(home: Path, claims: ChainlinkClaims, claim: ClaimRecord, state: WorklinkRunState) -> None:
    """Park hosted CI as the producer does, binding the exact live reservation."""
    evidence = WorklinkEvidence(
        issue=state.issue_id, attempt=state.attempt, backend=state.backend, branch=state.branch,
        base_ref=state.base_ref, checkout=state.checkout, started_at=state.started_at,
        finished_at=state.started_at, files_changed=["fix.py"], diff_stat="1 file", commands=[],
        tests=None, pr_url=f"https://github.com/acme/widget/pull/{state.issue_id}", status="ci_waiting",
        builder_complete=True, gate_mode="ci", head_sha="a" * 40,
    )
    save_checkpoint(home, state, claim, evidence, protect_bound_leaf=True, claims=claims)


def test_ci_wait_slot_allows_second_claim_and_keeps_exclusivity(tmp_path, slots):
    claims, tracker = slots
    claim, state = waiting(tmp_path, claims)
    # A run-state phase alone is not authority to free the slot (#2379).
    assert check_concurrency(tmp_path, claims=claims).active == 1
    park(tmp_path, claims, claim, state)
    before = dict(tracker.locks)
    assert check_concurrency(tmp_path, claims=claims).active == 0
    assert claims.active_worklink_lock_count() == 0
    assert tracker.locks == before
    other = claims.claim_issue(20, max_active_locks=1, exclude_active_label="worklink:epic")
    assert other.claimed
    check = check_concurrency(tmp_path, claims=claims)
    assert not check.allowed and check.active == 1 and check.cap == 1
    duplicate = claims.claim_issue(10, tracker.comments[10])
    assert not duplicate.claimed and duplicate.reason == "ci_wait_recovery_required"
    assert load_run_state(tmp_path, 10) == state
    assert claims.next_attempt(tracker.comments[10]) == claim.attempt + 1


def test_ci_repair_slot_waits_at_cap_then_reserves_before_local_work(tmp_path, slots):
    claims, tracker = slots
    claim, _ = waiting(tmp_path, claims)
    assert claims.claim_issue(20, max_active_locks=1, exclude_active_label="worklink:epic").claimed
    assert not claims.try_acquire_ci_slot(claim, cap=1)
    assert load_run_state(tmp_path, 10).phase == "ci_slot_wait"
    # A fresh reader after a controller crash sees the same reservation state.
    recovered = ChainlinkClaims(agent_id="recovery", home_path=tmp_path, runner=tracker)
    assert recovered.active_worklink_lock_count(exclude_label="worklink:epic") == 1
    assert not recovered.try_acquire_ci_slot(claim, cap=1)
    assert claims.release_issue(20)
    assert recovered.try_acquire_ci_slot(claim, cap=1)
    assert load_run_state(tmp_path, 10).phase == "ci_repair"
    assert check_concurrency(tmp_path, claims=claims).active == 1
    assert not claims.claim_issue(30, max_active_locks=1, exclude_active_label="worklink:epic").claimed
    assert claims.next_attempt(tracker.comments[10]) == 2  # Re-entry did not spend a claim.


def test_ci_slot_waiters_follow_issue_id_dispatch_order(tmp_path, slots):
    claims, _ = slots
    first, _ = waiting(tmp_path, claims, 10, phase="ci_slot_wait")
    second, _ = waiting(tmp_path, claims, 20, phase="ci_slot_wait")
    assert not claims.try_acquire_ci_slot(second, cap=1)
    fresh = claims.claim_issue(30, max_active_locks=1, exclude_active_label="worklink:epic")
    assert not fresh.claimed and "earlier CI repair" in fresh.reason
    assert claims.try_acquire_ci_slot(first, cap=1)
    assert not claims.try_acquire_ci_slot(second, cap=1)
    claims.release_issue(10)
    assert claims.try_acquire_ci_slot(second, cap=1)


@pytest.mark.parametrize("phase,classification", [
    ("ci_wait", "ci-waiting"), ("ci_slot_wait", "slot-waiting"),
])
def test_ci_wait_slot_status(tmp_path, slots, phase, classification):
    claims, tracker = slots
    _, state = waiting(tmp_path, claims, phase=phase)
    row, = worklink_status(tmp_path, issue_ids=[10], runner=tracker)
    assert row.classification == classification
    assert row.state == state and row.label_in_progress and row.disagreement is None


@pytest.mark.parametrize("phase", ["ci_wait", "ci_slot_wait"])
def test_crashed_ci_wait_slot_retains_claim_and_ttl_recovery(tmp_path, slots, phase):
    claims, tracker = slots
    claim, state = waiting(tmp_path, claims)
    park(tmp_path, claims, claim, state)
    save_run_state(tmp_path, replace(state, handle_identifier="999999999", phase=phase))
    recovered = ChainlinkClaims(
        agent_id="reaper", home_path=tmp_path, runner=tracker,
        clock=lambda: claim.claimed_at + timedelta(seconds=61),
    )
    # A crash does not turn a remote waiter back into local load or lose its lock.
    assert check_concurrency(tmp_path, claims=recovered).active == 0
    assert not recovered.claim_issue(10).claimed
    assert 10 in tracker.locks
    row, = worklink_status(tmp_path, issue_ids=[10], runner=tracker)
    assert row.classification == "orphaned"
    assert recovered.reap_home(ttl=timedelta(seconds=120)).reaped == []
    assert 10 in tracker.locks
    reaped = recovered.reap_home(ttl=timedelta(seconds=60))
    assert reaped.reaped == []
    assert reaped.skipped["ci_wait_recovery_required"] == 1
    assert 10 in tracker.locks and "worklink:in-progress" in tracker.labels[10]
    assert recovered.reap_home(ttl=timedelta(seconds=60)).reaped == []
    assert load_run_state(tmp_path, 10) is not None  # Recovery/evidence pointer retained.
    assert check_concurrency(tmp_path, claims=recovered).active == 0


@pytest.mark.parametrize("bad", ["missing", "corrupt", "phase", "substrate", "issue"])
def test_ci_wait_slot_uncertain_state_counts_as_local(tmp_path, slots, bad):
    claims, _ = slots
    _, state = waiting(tmp_path, claims)
    path = run_state_path(tmp_path, 10)
    if bad == "missing":
        path.unlink()
    elif bad == "corrupt":
        path.write_text("{")
    else:
        changes = {"phase": {"phase": "future"}, "substrate": {"handle_substrate": "remote"},
                   "issue": {"issue_id": 99}}[bad]
        path.write_text(json.dumps(replace(state, **changes).to_json()))
    assert local_phase_lock_ids(tmp_path, {10}) == {10}
    assert not check_concurrency(tmp_path, claims=claims).allowed
    assert not claims.claim_issue(20, max_active_locks=1, exclude_active_label="worklink:epic").claimed


@pytest.mark.parametrize("bad", [
    "state", "attempt", "issue", "substrate", "phase", "lock",
    "comments", "foreign_comment", "agent", "claimed_at", "claim_attempt",
])
def test_ci_slot_admission_fails_closed_on_lost_ownership(tmp_path, slots, bad):
    claims, tracker = slots
    claim, state = waiting(tmp_path, claims)
    if bad == "state":
        run_state_path(tmp_path, 10).unlink()
    elif bad in {"attempt", "issue", "substrate", "phase"}:
        changes = {"attempt": {"attempt": 2}, "issue": {"issue_id": 99},
                   "substrate": {"handle_substrate": "remote"}, "phase": {"phase": "future"}}[bad]
        run_state_path(tmp_path, 10).write_text(json.dumps(replace(state, **changes).to_json()))
    elif bad == "lock":
        tracker.locks.clear()
    elif bad == "comments":
        tracker.comments.clear()
    elif bad == "foreign_comment":
        tracker.comments[10] = [replace(claim, issue_id=99).to_comment()]
    else:
        changes = {"agent": {"agent_id": "other"},
                   "claimed_at": {"claimed_at": claim.claimed_at + timedelta(seconds=1)},
                   "claim_attempt": {"attempt": 2}}[bad]
        tracker.comments[10] = [replace(claim, **changes).to_comment()]
    with pytest.raises(RuntimeError, match="CI slot admission lost"):
        claims.try_acquire_ci_slot(claim, cap=1)
    current = load_run_state(tmp_path, 10)
    assert current is None or current.phase == state.phase or bad == "phase"


@pytest.mark.parametrize("command", [["issue", "list"], ["issue", "show"]])
def test_ci_slot_admission_fails_closed_on_tracker_error(tmp_path, slots, command):
    claims, tracker = slots
    claim, _ = waiting(tmp_path, claims)
    tracker.fail = command
    with pytest.raises(RuntimeError):
        claims.try_acquire_ci_slot(claim, cap=1)
    assert load_run_state(tmp_path, 10).phase != "ci_repair"


def test_ci_slot_admission_waits_if_issue_lock_cannot_be_read(tmp_path, slots, caplog):
    claims, tracker = slots
    claim, state = waiting(tmp_path, claims)
    tracker.fail = ["locks", "list"]
    assert not claims.try_acquire_ci_slot(claim, cap=1)
    assert load_run_state(tmp_path, 10) == replace(state, phase="ci_slot_wait")
    assert tracker.labels[10] == {"worklink:in-progress"}
    assert "worklink_ci_slot_lock_table_unavailable" in caplog.text


def test_ci_slot_admission_raises_on_malformed_reconciliation_lock_table(tmp_path, slots):
    claims, tracker = slots
    claim, state = waiting(tmp_path, claims)
    park(tmp_path, claims, claim, state)
    lock_reads = 0

    def malformed_read(args):
        nonlocal lock_reads
        if args[1:3] == ["locks", "list"]:
            lock_reads += 1
            if lock_reads == 2:
                return subprocess.CompletedProcess(args, 0, "{", "")
        return tracker(args)

    claims.runner = malformed_read
    with pytest.raises(json.JSONDecodeError):
        acquire_ordinary_ci_slot(tmp_path, claims, claim, cap=1)
    assert lock_reads == 2  # Successful commands with corrupt data are not retried.
    assert load_run_state(tmp_path, 10) == state


def test_ci_slot_fresh_admission_releases_reservation_on_queue_read_error(tmp_path, slots):
    claims, tracker = slots
    waiting(tmp_path, claims, phase="ci_slot_wait")
    lock_reads = 0

    def fail_queue_read(args):
        nonlocal lock_reads
        if args[1:3] == ["locks", "list"]:
            lock_reads += 1
            if lock_reads >= 2:
                return subprocess.CompletedProcess(args, 1, "", "queue read unavailable")
        return tracker(args)

    claims.runner = fail_queue_read
    with pytest.raises(RuntimeError, match="queue read unavailable"):
        claims.claim_issue(20, max_active_locks=1, exclude_active_label="worklink:epic")
    assert set(tracker.locks) == {10}


def test_ci_slot_admission_rejects_another_issues_run_state(tmp_path, slots):
    claims, _ = slots
    claim, state = waiting(tmp_path, claims)
    corrupt = replace(state, issue_id=99)
    run_state_path(tmp_path, 10).write_text(json.dumps(corrupt.to_json()))
    with pytest.raises(RuntimeError, match="lost its exact claim or wait state"):
        acquire_ordinary_ci_slot(tmp_path, claims, claim, cap=1)
    assert load_run_state(tmp_path, 10) == corrupt


def test_lock_table_git_contention_keeps_preclaim_deferral(tmp_path, slots):
    claims, tracker = slots

    def contended_read(args):
        if args[1:3] == ["locks", "list"]:
            return subprocess.CompletedProcess(args, 1, "", "another git process seems to be running")
        return tracker(args)

    claims.runner = contended_read
    result = claim_ordinary_issue(
        tmp_path, claims, 10, [], labels=["worklink:ready"], issue_title="leaf", cap=1,
        before_claim=lambda: pytest.fail("a failed capacity read must not prepare the claim"),
    )
    assert not result.claimed and result.reason == "claim_contention_deferred"
    assert not tracker.locks and not tracker.comments


def test_ci_wait_slot_does_not_change_factory_concurrency(tmp_path, slots):
    claims, tracker = slots
    waiting(tmp_path, claims)
    tracker.labels[10].add("worklink:epic")
    assert claims.active_worklink_lock_count(label="worklink:epic") == 1
    assert check_concurrency(tmp_path, claims=claims).active == 0


def test_ci_wait_slot_without_home_counts_all_locks():
    assert local_phase_lock_ids(None, {10, 20}) == {10, 20}
    assert ci_wait_states(None, {10}) == {}
    with pytest.raises(RuntimeError, match="durable run state"):
        ChainlinkClaims(agent_id="test").try_acquire_ci_slot(
            ClaimRecord(10, 1, "test", datetime.now(UTC)), cap=1,
        )


def test_retained_ci_wait_slot_fences_fresh_claim_after_lock_loss(tmp_path, slots):
    claims, _ = slots
    _, state = waiting(tmp_path, claims)
    claims.release_issue(10)
    claims.clock = lambda: datetime.now(UTC) + timedelta(hours=1)
    result = claims.claim_issue(10)
    assert not result.claimed and result.reason == "ci_wait_recovery_required"
    assert load_run_state(tmp_path, 10) == state


def test_ci_wait_slot_new_reservation_cannot_use_stale_marker(tmp_path, slots):
    claims, _ = slots
    _, state = waiting(tmp_path, claims, phase="spawned")
    # Simulate a marker arriving between preflight and the final reservation.
    result = claims.claim_issue(
        20, max_active_locks=1, exclude_active_label="worklink:epic",
        before_claim=lambda: save_run_state(tmp_path, replace(state, issue_id=20, phase="ci_wait")),
    )
    assert not result.claimed and "concurrency cap" in result.reason


# Execute permissive variants in an isolated function namespace. Every case
# runs the *same* regression assertion against the mutant and requires that
# assertion to fail, rather than merely checking a source substring. Production
# files are never modified and monkeypatch restores the original between cases.
# Claim admission guards live in _claim_issue; regressions still enter through
# the public claim_issue wrapper so its contention handling remains exercised.
@pytest.mark.parametrize("subject,old,new,regression,bad", [
    ("local_phase_lock_ids", "lock_ids - set(ci_wait_states(home, lock_ids))", "lock_ids",
     "dispatch", None),
    ("ci_wait_states", "and state.issue_id == issue_id", "", "uncertain", "issue"),
    ("ci_wait_states", 'and state.handle_substrate == "controller"', "", "uncertain", "substrate"),
    ("ci_wait_states", 'and state.phase in {"ci_wait", "ci_slot_wait"}', "", "uncertain", "phase"),
    ("_try_acquire_ci_slot_locked", "or state.issue_id != record.issue_id", "", "ownership", "issue"),
    ("_try_acquire_ci_slot_locked", "or state.attempt != record.attempt", "", "ownership", "attempt"),
    ("_try_acquire_ci_slot_locked", 'or state.handle_substrate != "controller"', "", "ownership", "substrate"),
    ("_try_acquire_ci_slot_locked", 'or state.phase not in {"ci_wait", "ci_slot_wait"}', "", "ownership", "phase"),
    ("_try_acquire_ci_slot_locked", "if not self._lock_still_held_by(record):", "if False:", "ownership", "lock"),
    ("_try_acquire_ci_slot_locked", "candidate.issue_id == record.issue_id and ", "", "ownership", "foreign_comment"),
    ("_try_acquire_ci_slot_locked", "or latest.attempt != record.attempt", "", "ownership", "claim_attempt"),
    ("_try_acquire_ci_slot_locked", "or latest.agent_id != record.agent_id", "", "ownership", "agent"),
    ("_try_acquire_ci_slot_locked", "or latest.claimed_at != record.claimed_at", "", "ownership", "claimed_at"),
    ("_try_acquire_ci_slot_locked", "return False", "return True", "repair", None),
    ("_try_acquire_ci_slot_locked", "or self._earlier_ci_slot_waiter(record.issue_id)", "", "order", None),
    ("_claim_issue", "if issue_id in ci_wait_states(claim_home, {issue_id}):", "if False:", "retained", None),
    ("_claim_issue", "active_ids.add(issue_id)", "pass", "reservation", None),
    ("_claim_issue", "if active > max_active_locks:", "if False:", "reservation", None),
    ("_claim_issue", "if earlier_waiter:",
     "if False:", "fresh_order", None),
])
def test_ci_slot_guard_mutations_fail_regressions(tmp_path, slots, monkeypatch, subject, old, new, regression, bad):
    from mimir_cultivate.worklink import claims as claim_module, run_state

    owner = run_state if subject in {"local_phase_lock_ids", "ci_wait_states"} else ChainlinkClaims
    module = run_state if owner is run_state else claim_module
    original = getattr(owner, subject)
    source = textwrap.dedent(inspect.getsource(original))
    assert source.count(old) == 1
    namespace = dict(vars(module))
    exec(compile(source.replace(old, new), f"<ci-slot-mutant:{subject}>", "exec"), namespace)
    monkeypatch.setattr(owner, subject, namespace[subject])
    if subject == "local_phase_lock_ids":
        monkeypatch.setattr(claim_module, subject, namespace[subject])

    def assert_regression():
        if regression == "dispatch":
            test_ci_wait_slot_allows_second_claim_and_keeps_exclusivity(tmp_path, slots)
        elif regression == "uncertain":
            test_ci_wait_slot_uncertain_state_counts_as_local(tmp_path, slots, bad)
        elif regression == "ownership":
            test_ci_slot_admission_fails_closed_on_lost_ownership(tmp_path, slots, bad)
        elif regression == "repair":
            test_ci_repair_slot_waits_at_cap_then_reserves_before_local_work(tmp_path, slots)
        elif regression == "order":
            test_ci_slot_waiters_follow_issue_id_dispatch_order(tmp_path, slots)
        elif regression == "retained":
            test_retained_ci_wait_slot_fences_fresh_claim_after_lock_loss(tmp_path, slots)
        elif regression == "reservation":
            test_ci_wait_slot_new_reservation_cannot_use_stale_marker(tmp_path, slots)
        else:
            claims, _ = slots
            waiting(tmp_path, claims, phase="ci_slot_wait")
            fresh = claims.claim_issue(20, max_active_locks=1, exclude_active_label="worklink:epic")
            assert not fresh.claimed, "fresh dispatch jumped an earlier pending repair"

    with pytest.raises((AssertionError, pytest.fail.Exception)):
        assert_regression()
