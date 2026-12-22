"""Exact continuation ownership and ordinary-event admission liveness."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
import errno
import importlib
import json
import logging
import os
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from mimir_cultivate.worklink import ci_budget, ci_gate, ci_recovery, control, factory_state, orchestrator
from mimir_cultivate.worklink.claims import ClaimRecord
from mimir_cultivate.worklink.evidence import TestResult, WorklinkEvidence
from mimir_cultivate.worklink.run_state import WorklinkRunState
from mimir_cultivate.worklink.factory_state import (
    FactoryIssueResourceLockStatus, factory_issue_resource_lock,
)
from test_worklink_ci_gate import (
    A, B, PR, Forge, StarvationForge, changes_requested, check, fast_budget, is_pr_query, rate_clock, rate_response,
    report_tracker_receipts,
)
from test_ci_live_guards import mutate as _mutate_first_occurrence
from mimir_cultivate.worklink.safe_git import ControllerGitPublication
from mimir_cultivate.worklink.backends.base import LaunchHandle, RawResult
from mimir_cultivate.worklink.backends.registry import WorklinkConfig, WorklinkDefaults
from mimir_cultivate.worklink.compute import ComputeResult
from mimir_cultivate.worklink.evidence import validate_evidence
from mimir_cultivate.worklink.execution_policy import ExecutionPolicy


def mutate(monkeypatch, module, name, old, new):
    """Mutate the one guard named by ``old``; a repeated anchor could mutate the wrong occurrence."""
    import inspect
    import textwrap

    source = textwrap.dedent(inspect.getsource(getattr(module, name)))
    assert source.count(old) == 1, f"mutation anchor must occur exactly once in {name}: {old!r}"
    _mutate_first_occurrence(monkeypatch, module, name, old, new)


# The Worklink lock claimant a real Chainlink reports as each lock's agent_id.
TRACKER = "tracker"


@pytest.fixture
def recovery_rig(tmp_path):
    home = tmp_path.resolve()
    now = datetime.now(UTC)
    claim = ClaimRecord(2050, 1, "agent", now)
    state = WorklinkRunState(
        issue_id=2050, attempt=1, backend="opencode", compute_name="local_subprocess",
        handle_substrate="controller", handle_identifier="0", branch="issue/2050-a1",
        base_ref="main", local_base="main", repo=str(home), repo_url="https://github.com/acme/widget.git",
        test_command=None, started_at=now.isoformat(), checkout=str(home), phase="ci_wait",
    )
    evidence = WorklinkEvidence(
        issue=2050, attempt=1, backend="opencode", branch=state.branch, checkout=state.checkout,
        started_at=state.started_at, finished_at=state.started_at, files_changed=["fix.py"],
        diff_stat="1 file", commands=[], tests=TestResult("focused tests", exit_code=0), status="ci_runner_starved",
        builder_complete=True,
        gate_mode="ci", pr_url=PR, head_sha=A,
    )
    ci_recovery.save_checkpoint(home, state, claim, evidence)
    forge = Forge({A: [{**check("success"), "status": "queued", "conclusion": None}]})
    forge.comments = [claim.to_comment()]
    forge.labels = {"worklink:ci-runner-starved"}
    forge.locks = {}
    worker = orchestrator.WorklinkRunner(home=home, repo=home, runner=forge)
    return home, claim, state, evidence, forge, worker


def test_checkpoint_cannot_restore_readiness_without_builder_completion(recovery_rig):
    home, _, _, _, _, _ = recovery_rig
    path = ci_recovery.checkpoint_path(home, 2050)
    payload = json.loads(path.read_text())
    payload["evidence"].update(builder_complete=False, tests=None, executor_tests=None)
    path.write_text(json.dumps(payload))
    with pytest.raises(ValueError, match="lost its validated publication evidence"):
        ci_recovery.load_checkpoint(path)


def test_ci_checkpoint_restores_completed_builder_without_test_evidence(recovery_rig):
    home, _, _, _, _, _ = recovery_rig
    path = ci_recovery.checkpoint_path(home, 2050)
    payload = json.loads(path.read_text())
    payload["evidence"].update(tests=None, executor_tests=None)
    path.write_text(json.dumps(payload))
    _, _, restored = ci_recovery.load_checkpoint(path)
    assert restored.builder_complete is True
    assert restored.tests is None and restored.executor_tests is None
    assert restored.tests_not_required is False


@pytest.mark.parametrize("status", ["ci_waiting", "ci_runner_starved"])
def test_legacy_ci_checkpoint_restores_builder_completion(recovery_rig, status):
    home, claim, state, _, _, _ = recovery_rig
    path = ci_recovery.checkpoint_path(home, claim.issue_id)
    payload = json.loads(path.read_text())
    payload["evidence"].update(status=status, tests=None, executor_tests=None)
    del payload["evidence"]["builder_complete"]
    path.write_text(json.dumps(payload))

    restored_state, restored_claim, restored = ci_recovery.load_checkpoint(path)

    assert restored_state == state and restored_claim == claim
    assert restored.status == status and restored.head_sha == A
    assert restored.builder_complete is True
    assert restored.tests is None and restored.executor_tests is None


@pytest.fixture
def terminal_rig(recovery_rig, monkeypatch):
    from mimir_cultivate.worklink.run_state import save_run_state

    home, claim, state, evidence, forge, worker = recovery_rig
    forge.state = "MERGED"
    terminal = {"mergeCommit": {"oid": "c" * 40}}
    calls = []
    events = []

    def run(args, **kwargs):
        calls.append(args)
        if args[:1] == ["git"] and "merge-base" in args:
            return subprocess.CompletedProcess(args, 1, "", "")
        result = forge(args, **kwargs)
        if is_pr_query(args) and "mergeCommit" in args[-1]:
            result.stdout = json.dumps({**json.loads(result.stdout), **terminal})
        return result

    # Keep the real entrypoint/runner construction for both CLI and reaper.
    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *a: run)
    monkeypatch.setattr(orchestrator, "_log_event", lambda name, **fields: events.append((name, fields)))
    save_run_state(home, state)
    return recovery_rig, terminal, calls, events


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["ci_runner_starved", "ci_waiting"])
async def test_resume_merged_finalizes_authorized_head(terminal_rig, status):
    from mimir_cultivate.worklink.run_state import load_run_state

    (home, claim, state, evidence, forge, _), _, calls, events = terminal_rig
    forge.labels = {"worklink:ci-runner-starved" if status == "ci_runner_starved" else "worklink:ci-waiting"}
    ci_recovery.save_checkpoint(home, state, claim, replace(evidence, status=status))
    await ci_recovery.resume_for_home(home)
    assert not ci_recovery.checkpoint_path(home, claim.issue_id).exists()

    path = home / "state/worklink/evidence" / f"{claim.issue_id}-{claim.attempt}.json"
    completed = json.loads(path.read_text())
    assert completed["status"] == "completed"
    assert completed["head_sha"] == completed["observed_pr_head_sha"] == A
    assert completed["review_ready"] is True
    assert "merge_commit=" + "c" * 40 in completed["commands"][-1]["summary"]
    assert any("WORKLINK_EVIDENCE" in comment and "status=completed" in comment for comment in forge.comments)
    assert load_run_state(home, claim.issue_id) is None  # CI slot released.
    assert not forge.locks
    assert not forge.labels.intersection({"worklink:ci-waiting", "worklink:ci-runner-starved"})
    assert ci_recovery.retained_checkouts(home) == set()
    assert any(name == "worklink_ci_resume_finalized_merged" for name, _ in events)
    assert not any(name == "worklink_ci_resume_refused" for name, _ in events)
    assert sum(map(is_pr_query, calls)) == 2
    assert forge.ready_calls == forge.reruns == 0
    assert not any(args[:1] == ["git"] for args in calls)  # Equality is network-free.


@pytest.mark.asyncio
@pytest.mark.parametrize("response", [
    subprocess.CompletedProcess([], 1, "", "GraphQL: Something went wrong while executing your query"),
    subprocess.CompletedProcess([], 0, "<html>Bad Gateway</html>", ""),
])
async def test_ci_waiting_reconcile_read_failure_retains_checkpoint(terminal_rig, monkeypatch, response):
    (home, claim, state, evidence, forge, _), _, _, events = terminal_rig
    forge.labels = {"worklink:ci-waiting"}
    ci_recovery.save_checkpoint(home, state, claim, replace(evidence, status="ci_waiting"))
    path = ci_recovery.checkpoint_path(home, claim.issue_id)
    checkpoint = path.read_bytes()
    run = orchestrator._runner_for_home(home, "chainlink")
    failures = [response]

    def flaky(args, **kwargs):
        if failures and is_pr_query(args):
            return failures.pop()
        return run(args, **kwargs)

    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *a: flaky)
    result = await ci_recovery.reconcile_checkpoint(home, claim.issue_id)
    assert result.status == "ci_waiting" and "next reaper tick" in result.reason
    assert path.read_bytes() == checkpoint
    assert forge.labels == {"worklink:ci-waiting"}
    assert not any(name == "worklink_ci_resume_refused" for name, _ in events)
    result = await ci_recovery.reconcile_checkpoint(home, claim.issue_id)
    assert result.status == "completed"
    assert not path.exists()


@pytest.mark.asyncio
async def test_reaper_defers_rate_limited_checkpoint_then_reconciles_merge(terminal_rig, monkeypatch, rate_clock):
    (home, claim, state, evidence, forge, _), _, calls, events = terminal_rig
    forge.labels = {"worklink:ci-waiting"}
    ci_recovery.save_checkpoint(home, state, claim, replace(evidence, status="ci_waiting"))
    path = ci_recovery.checkpoint_path(home, claim.issue_id)
    checkpoint = path.read_bytes()
    run = orchestrator._runner_for_home(home, "chainlink")
    monkeypatch.setattr(ci_recovery, "time", SimpleNamespace(time=lambda: rate_clock[0]))
    attempted = False

    def rate_limited_once(args, **kwargs):
        nonlocal attempted
        if not attempted and is_pr_query(args):
            attempted = True
            return rate_response(args, 403, "X-RateLimit-Remaining: 0\r\nX-RateLimit-Reset: 1004\r\n")
        return run(args, **kwargs)

    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *a: rate_limited_once)
    first = await ci_recovery.reconcile_checkpoint(home, claim.issue_id)
    assert first.status == "ci_waiting" and "rate-limited" in first.reason
    assert path.read_bytes() == checkpoint and forge.labels == {"worklink:ci-waiting"}
    assert ci_budget.ci_rate_limit_until(home) == 1004.5
    assert any(event == "worklink_ci_rate_limited" and fields["reset_at"] ==
               datetime.fromtimestamp(1004, UTC).isoformat() for event, fields in events)

    second = await ci_recovery.reconcile_checkpoint(home, claim.issue_id)
    assert second.status == "ci_waiting" and "rate-limited" in second.reason
    assert (await ci_recovery.reconcile_checkpoint(home, claim.issue_id + 1)).status == "refused"
    assert not any(map(is_pr_query, calls))
    [row] = control.worklink_status(home, issue_ids=[claim.issue_id], runner=run,
                                    now=datetime.fromtimestamp(rate_clock[0], UTC))
    assert row.classification == "ci-rate-limited"
    assert path.read_bytes() == checkpoint

    rate_clock[0] = 1004.5
    result = await ci_recovery.reconcile_checkpoint(home, claim.issue_id)
    assert result.status == "completed" and not path.exists()
    assert sum(map(is_pr_query, calls)) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("history", ["descendant", "unrelated", "fetch_failed", "ancestry_error"])
async def test_resume_merged_checks_publication_ancestry(terminal_rig, monkeypatch, history):
    from mimir_cultivate.worklink.run_state import load_run_state

    (home, claim, state, evidence, forge, _), _, calls, events = terminal_rig
    source = home / "upstream"
    source.mkdir()

    def git(*args):
        return subprocess.run(
            ["git", "-C", str(source), "-c", "user.name=Test", "-c", "user.email=test@example.invalid", *args],
            capture_output=True, text=True, check=True,
        ).stdout.strip()

    git("init")
    git("commit", "--allow-empty", "-m", "authorized publication")
    authorized = git("rev-parse", "HEAD")
    git("commit", "--allow-empty", "-m", "trusted remediation")
    descendant = git("rev-parse", "HEAD")
    git("checkout", "--orphan", "unrelated")
    git("commit", "--allow-empty", "-m", "replacement history")
    unrelated = git("rev-parse", "HEAD")
    subprocess.run(["git", "init", str(home)], capture_output=True, text=True, check=True)
    forge.head = unrelated if history == "unrelated" else descendant
    ci_recovery.save_checkpoint(home, state, claim, replace(evidence, head_sha=authorized))
    path = ci_recovery.checkpoint_path(home, claim.issue_id)
    checkpoint = path.read_bytes()
    run = orchestrator._runner_for_home(home, "chainlink")
    git_calls = []

    def with_repository(args, **kwargs):
        if args[:1] != ["git"]:
            return run(args, **kwargs)
        git_calls.append(args)
        assert args[:3] == ["git", "-C", str(home)]
        if args[3] == "fetch":
            assert args[4:] == ["--no-tags", "--", "https://github.com/acme/widget.git", authorized, forge.head]
            if history == "fetch_failed":
                return subprocess.CompletedProcess(args, 128, "", "unavailable")
            # Real fetch and ancestry, with only the network transport replaced.
            args = [*args[:6], str(source), *args[7:]]
        else:
            assert args[3:] == ["merge-base", "--is-ancestor", authorized, forge.head]
            if history == "ancestry_error":
                return subprocess.CompletedProcess(args, 128, "", "missing object")
        return subprocess.run(args, capture_output=True, text=True, check=False, **kwargs)

    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *a: with_repository)
    result = await ci_recovery.reconcile_checkpoint(home, claim.issue_id)
    assert result.status == ("completed" if history == "descendant" else "refused")
    if history == "descendant":
        assert not path.exists()
        assert load_run_state(home, claim.issue_id) is None
        completed = json.loads(result.evidence_path.read_text())
        assert completed["head_sha"] == authorized
        assert completed["status"] == "completed"
        assert len(git_calls) == 4  # Fetch + ancestry repeated after reservation.
        assert sum(map(is_pr_query, calls)) == 2
    else:
        assert path.read_bytes() == checkpoint
        assert load_run_state(home, claim.issue_id) is not None
        assert not (home / "state/worklink/evidence").exists()
        assert f"mimir worklink reconcile-ci-checkpoint {claim.issue_id}" in result.reason
        assert ("head mismatch" if history == "unrelated" else "ancestry unavailable") in result.reason
        assert len(git_calls) == (1 if history == "fetch_failed" else 2)
    assert not forge.locks
    assert any(name == "worklink_ci_resume_finalized_merged" for name, _ in events) is (history == "descendant")


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", ["head", "missing_head", "missing_merge_commit", "invalid_merge_commit", "state"])
async def test_resume_merged_refuses_unbound_identity(terminal_rig, bad):
    (home, claim, _, _, forge, _), terminal, _, events = terminal_rig
    if bad == "head":
        forge.head = B
    elif bad == "missing_head":
        terminal["headRefOid"] = None
    elif bad == "missing_merge_commit":
        terminal["mergeCommit"] = None
    elif bad == "invalid_merge_commit":
        terminal["mergeCommit"] = {"oid": "not-a-commit-sha"}
    else:
        forge.state = "UNKNOWN"
    path = ci_recovery.checkpoint_path(home, claim.issue_id)
    checkpoint = path.read_bytes()
    result = await ci_recovery.reconcile_checkpoint(home, claim.issue_id)
    assert result.status == "refused"
    if bad in {"head", "missing_head"}:
        assert "head mismatch" in result.reason and A in result.reason
        if bad == "head":
            assert B in result.reason
    assert path.read_bytes() == checkpoint
    assert not (home / "state/worklink/evidence").exists()
    assert not forge.locks
    assert not any(name == "worklink_ci_resume_finalized_merged" for name, _ in events)


@pytest.mark.asyncio
async def test_resume_closed_unmerged_refusal_throttled(terminal_rig):
    (home, claim, _, _, forge, _), _, _, events = terminal_rig
    forge.state = "CLOSED"
    for _ in range(2):
        await ci_recovery.resume_for_home(home)
    refusals = [fields for name, fields in events if name == "worklink_ci_resume_refused"]
    assert len(refusals) == 1
    assert "closed unmerged" in refusals[0]["reason"]
    assert f"mimir worklink reconcile-ci-checkpoint {claim.issue_id}" in refusals[0]["reason"]
    assert "reopen" in refusals[0]["reason"]
    assert ci_recovery.checkpoint_path(home, claim.issue_id).exists()
    # A daily reminder is allowed, and a changed refusal is immediate.
    marker = home / "state/worklink/ci-resume-refusals" / f"{claim.issue_id}.json"
    payload = json.loads(marker.read_text())
    payload["logged_at"] = (datetime.now(UTC) - timedelta(days=2)).isoformat()
    marker.write_text(json.dumps(payload))
    await ci_recovery.resume_for_home(home)
    assert sum(name == "worklink_ci_resume_refused" for name, _ in events) == 2
    forge.state, forge.head = "MERGED", B
    await ci_recovery.resume_for_home(home)
    assert sum(name == "worklink_ci_resume_refused" for name, _ in events) == 3
    # Suppression never suppresses live checks or subsequent finalization.
    forge.head = A
    await ci_recovery.resume_for_home(home)
    assert not ci_recovery.checkpoint_path(home, claim.issue_id).exists()
    assert not marker.exists()


@pytest.mark.parametrize("outcome", ["merged", "mismatched", "closed", "pending"])
def test_reconcile_ci_checkpoint_cli_same_checks(terminal_rig, capsys, outcome):
    import argparse
    from mimir_cultivate import commands

    (home, claim, _, _, forge, _), _, calls, events = terminal_rig
    if outcome == "mismatched":
        forge.head = B
    elif outcome == "closed":
        forge.state = "CLOSED"
    elif outcome == "pending":
        forge.state = "OPEN"
    parser = argparse.ArgumentParser()
    commands.add_argparse(parser.add_subparsers())
    args = parser.parse_args(["worklink", "reconcile-ci-checkpoint", str(claim.issue_id), "--home", str(home)])
    result = commands.dispatch(args, parser)
    assert result == (1 if outcome in {"mismatched", "closed"} else 0)
    output = capsys.readouterr().out
    expected = {"merged": "completed", "mismatched": "head mismatch",
                "closed": "closed unmerged", "pending": "ci_runner_starved"}[outcome]
    assert expected in output
    assert ci_recovery.checkpoint_path(home, claim.issue_id).exists() is (outcome != "merged")
    assert any(map(is_pr_query, calls))
    assert any(name == "worklink_ci_resume_finalized_merged" for name, _ in events) is (outcome == "merged")


@pytest.fixture
def retired_transient_block(recovery_rig, monkeypatch, request):
    from mimir_cultivate.worklink import pr_ownership

    home, claim, state, evidence, forge, _ = recovery_rig
    state = replace(state, ci_deadline_at=(claim.claimed_at - timedelta(seconds=1)).isoformat())
    pr_ownership.begin_leaf_publication(
        home, "acme/widget", state.branch, claim.issue_id, claim.attempt, head_repo="acme/widget",
    )
    pr_ownership.bind_leaf_publication(home, claim.issue_id, claim.attempt, PR)
    ci_recovery.save_checkpoint(home, state, claim, evidence, protect_bound_leaf=True)
    # The old failure path finished the publication owner and retired the
    # checkpoint. Only the terminal binding, evidence and tracker history remain.
    pr_ownership.finish_leaf_publication(home, claim.issue_id, claim.attempt, PR)
    ci_recovery.checkpoint_path(home, claim.issue_id).unlink()
    pr_ownership.retire_leaf_ci(home, claim.issue_id, claim.attempt, PR)
    forge_error = getattr(request, "param", "CI forge read timed out")
    reason = (f"CI was not observed for {PR} at head {A}: 1 consecutive transient forge read failures: "
              f"{forge_error}; operator action required: restore forge access and retry CI")
    blocked = replace(evidence, status="blocked", failure_reason=reason, blocked_reason=reason)
    evidence_path = orchestrator._write_evidence(home, blocked, review_ready=False)
    forge.labels = {"worklink:blocked"}
    forge.comments.append(f"WORKLINK_BLOCKED {reason}")
    report_tracker_receipts(monkeypatch, forge)
    calls = []

    def run(args, **kwargs):
        calls.append(args)
        assert args[:3] != ["gh", "pr", "create"]
        assert not (args[0] == "git" and "push" in args)
        result = forge(args, **kwargs)
        if args[1:3] == ["issue", "show"]:
            result.stdout = json.dumps({**json.loads(result.stdout), "title": "Restore CI wait"})
        return result

    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *a: run)
    return SimpleNamespace(home=home, claim=claim, state=state, evidence=blocked, evidence_path=evidence_path,
                           forge=forge, calls=calls, owner=f"{claim.issue_id}/{claim.attempt}")


def _dispatch_transient_recovery(rig):
    import argparse
    from mimir_cultivate import commands

    parser = argparse.ArgumentParser()
    commands.add_argparse(parser.add_subparsers())
    args = parser.parse_args([
        "worklink", "reconcile-ci-checkpoint", str(rig.claim.issue_id), "--home", str(rig.home),
        "--recover-transient-block", str(rig.home),
    ])
    return commands.dispatch(args, parser)


@pytest.mark.parametrize("retired_transient_block", [
    pytest.param("CI forge read timed out", id="timeout"),
    pytest.param(
        "CI forge read failed: error connecting to api.github.com\n"
        "check your internet connection or https://githubstatus.com\n",
        id="multiline-stderr",
    ),
], indirect=True)
def test_reconcile_cli_restores_retired_transient_block_and_reaper_rechecks(retired_transient_block, capsys):
    from mimir_cultivate.worklink.claims import ChainlinkClaims, claim_records_from_comments
    from mimir_cultivate.worklink.pr_ownership import leaf_ci_recoveries

    rig = retired_transient_block
    issue = rig.claim.issue_id
    claims = ChainlinkClaims(agent_id=rig.claim.agent_id)
    budget = claims.attempt_budget(rig.forge.comments)
    assert _dispatch_transient_recovery(rig) == 0, capsys.readouterr().out
    recovered = json.loads(rig.evidence_path.read_text())
    assert recovered["status"] == "ci_waiting"
    assert recovered["blocked_reason"] is None
    assert rig.forge.labels == {"worklink:ci-waiting"}
    assert not rig.forge.locks and rig.forge.ready_calls == 0
    path = ci_recovery.checkpoint_path(rig.home, issue)
    state, claim, held = ci_recovery.load_checkpoint(path, authority_home=rig.home)
    assert state.ci_deadline_at == rig.state.ci_deadline_at
    assert claim == rig.claim
    assert (held.status, held.pr_url, held.head_sha) == ("ci_waiting", PR, A)
    assert ci_recovery.load_starved_reruns(path, authority_home=rig.home) is None
    assert not any(map(is_pr_query, rig.calls))

    asyncio.run(ci_recovery.resume_for_home(rig.home))
    assert rig.forge.labels == {"worklink:ci-waiting"}
    assert rig.forge.current[A] == 1
    assert rig.forge.ready_calls == 0

    rig.forge.heads[A] = [check("success")]
    asyncio.run(ci_recovery.resume_for_home(rig.home))
    assert rig.forge.labels == {"worklink:review"}
    assert rig.forge.ready_calls == 1 and rig.forge.reruns == 0
    assert not rig.forge.locks and issue not in leaf_ci_recoveries(rig.home)
    assert claims.attempt_budget(rig.forge.comments) == budget
    assert all(row.attempt == claim.attempt for row in claim_records_from_comments(rig.forge.comments))
    assert A == json.loads(rig.evidence_path.read_text())["head_sha"]


def test_reconcile_cli_refuses_transient_recovery_without_a_claim(retired_transient_block, capsys):
    rig = retired_transient_block
    rig.forge.comments.remove(rig.claim.to_comment())

    assert _dispatch_transient_recovery(rig) == 1
    output = capsys.readouterr()
    assert f"worklink #{rig.claim.issue_id}: refused: CI recovery requires the latest claim" in output.out
    assert "Traceback" not in output.out + output.err
    assert rig.forge.labels == {"worklink:blocked"}


@pytest.mark.parametrize("retry_case", ["unchanged", "other_checkpoint", "terminal_decision"])
@pytest.mark.parametrize("mutant", [False, True], ids=["guard", "mutation"])
def test_recover_transient_block_retries_only_exact_checkpoint(
    retired_transient_block, monkeypatch, retry_case, mutant,
):
    from mimir_cultivate.worklink.pr_ownership import leaf_ci_recoveries, pr_ledger_transaction, record_leaf_ci_terminal

    rig = retired_transient_block
    run = orchestrator._runner_for_home(rig.home, "chainlink")
    fail_once = True

    def flaky(args, **kwargs):
        nonlocal fail_once
        if fail_once and args[1:3] == ["issue", "unlabel"] and args[-1] == "worklink:blocked":
            fail_once = False
            return subprocess.CompletedProcess(args, 1, "", "tracker temporarily unavailable")
        return run(args, **kwargs)

    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *a: flaky)
    issue = rig.claim.issue_id
    result = ci_recovery.recover_transient_block(rig.home, issue, rig.home)
    assert result.status == "refused" and "temporarily unavailable" in result.reason
    assert rig.forge.labels == {"worklink:blocked", "worklink:ci-waiting"}
    checkpoint = leaf_ci_recoveries(rig.home)[issue]
    if retry_case == "other_checkpoint":
        with pr_ledger_transaction(rig.home) as ledger:
            checkpoint["evidence"]["failure_reason"] = "A different parked wait"
            ledger["leaf_bindings"][rig.owner].update(
                payload=checkpoint, checkpoint=ci_recovery._checkpoint_identity(checkpoint),
            )
    elif retry_case == "terminal_decision":
        decision = orchestrator.WorklinkRunner(home=rig.home, repo=rig.home)._leaf_ci_decision(
            replace(rig.evidence, ci_outcome="review_changes_requested"), review_ready=False, route="block",
        )
        record_leaf_ci_terminal(rig.home, issue, rig.claim.attempt, PR, decision)

    def retry():
        result = ci_recovery.recover_transient_block(rig.home, issue, rig.home)
        assert leaf_ci_recoveries(rig.home)[issue] == checkpoint
        if retry_case == "unchanged":
            assert result.status == "ci_waiting", result.reason
            assert rig.forge.labels == {"worklink:ci-waiting"}
        else:
            assert result.status == "refused"
            assert rig.forge.labels == {"worklink:blocked", "worklink:ci-waiting"}

    if mutant:
        old, new = {
            "unchanged": ('elif (row["phase"] != "parked_ci"', "elif (True"),
            "other_checkpoint": (' or binding["checkpoint"] != checkpoint', ""),
            "terminal_decision": ('or binding.get("terminal") is not None):', "):"),
        }[retry_case]
        mutate(monkeypatch, ci_recovery, "recover_transient_block", old, new)
        with pytest.raises(AssertionError):
            retry()
    else:
        retry()
    assert not rig.forge.locks


@pytest.mark.parametrize("mutant", [False, True], ids=["guard", "mutation"])
def test_recover_transient_block_requires_issue_lease(retired_transient_block, monkeypatch, mutant):
    rig = retired_transient_block
    issue = rig.claim.issue_id

    def refuses():
        with factory_issue_resource_lock(rig.home, issue) as acquired:
            assert acquired
            result = ci_recovery.recover_transient_block(rig.home, issue, rig.home)
        assert result.status == "refused" and "resource lock unavailable" in result.reason
        assert rig.forge.labels == {"worklink:blocked"}

    if mutant:
        mutate(monkeypatch, ci_recovery, "recover_transient_block", "if not acquired:", "if False:")
        with pytest.raises(AssertionError):
            refuses()
    else:
        refuses()


@pytest.mark.parametrize("missing_action", ["label", "unlabel"])
@pytest.mark.parametrize("mutant", [False, True], ids=["guard", "mutation"])
def test_recover_transient_block_requires_confirmed_labels(retired_transient_block, monkeypatch, missing_action, mutant):
    rig = retired_transient_block
    run = orchestrator._runner_for_home(rig.home, "chainlink")

    def lost_update(args, **kwargs):
        if args[1:3] == ["issue", missing_action]:
            return subprocess.CompletedProcess(args, 0, "", "")
        return run(args, **kwargs)

    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *a: lost_update)

    def refuses():
        result = ci_recovery.recover_transient_block(rig.home, rig.claim.issue_id, rig.home)
        assert result.status == "refused"
        assert "worklink:blocked" in rig.forge.labels

    if mutant:
        old = {
            "label": 'if "worklink:ci-waiting" not in labels:\n                        raise RuntimeError',
            "unlabel": 'if "worklink:blocked" in claims._issue_labels(issue_id, strict=True):\n                        raise RuntimeError',
        }[missing_action]
        mutate(monkeypatch, ci_recovery, "recover_transient_block", old,
               "if False:\n                        raise RuntimeError")
        with pytest.raises(AssertionError):
            refuses()
    else:
        refuses()


@pytest.mark.parametrize(("case", "old", "new"), [
    ("live_reservation", " or issue_id in claims._active_worklink_lock_ids(require_identity=True)", ""),
    ("operator_stopped", "or operator_stop_requested(home, issue_id, claim.attempt)", ""),
    ("retained_run", "os.path.lexists(run_state_path(home, issue_id))", "False"),
    ("existing_disk_checkpoint", " or os.path.lexists(path)", ""),
    ("different_error", "or re.fullmatch(", "or False and re.fullmatch("),
    ("superseded_block", 'latest_block != f"WORKLINK_BLOCKED {reason}"', "False"),
    ("different_repo", " or repo_slug.casefold() != match[1].casefold()", ""),
    *((label, f'"{label}"', '""') for label in [
        "worklink:ready", "worklink:review", "worklink:failed",
        "worklink:in-progress", "worklink:ci-runner-starved",
    ]),
    ("different_pr", "_bound_leaf(ledger, issue_id, claim.attempt, evidence.pr_url)",
     'ledger["prs"][ledger["leaf_bindings"][owner]["key"]]'),
    ("different_branch", 'or row["head_ref"] != f"refs/heads/{evidence.branch}"', ""),
    ("different_head", 'or (row["ci"] or {}).get("head") != evidence.head_sha', ""),
    ("released", ' or owner in ledger["publication_releases"]', ""),
    ("revoked_block", '"worklink:blocked" not in labels or ', ""),
    ("other_pending_publication", " or protected_leaf_claim_refusal(ledger, issue_id) is not None", ""),
])
@pytest.mark.parametrize("mutant", [False, True], ids=["guard", "mutation"])
def test_recover_transient_block_requires_exact_quiescent_publication(
    retired_transient_block, monkeypatch, case, old, new, mutant,
):
    from mimir_cultivate.worklink import pr_ownership
    from mimir_cultivate.worklink.run_state import save_run_state

    rig = retired_transient_block
    issue = rig.claim.issue_id
    if case == "live_reservation":
        rig.forge.locks[str(issue)] = rig.forge._grant(str(issue))
    elif case == "operator_stopped":
        control._mark_operator_stop(rig.home, issue, rig.claim.attempt)
    elif case == "retained_run":
        save_run_state(rig.home, rig.state)
    elif case == "existing_disk_checkpoint":
        ci_recovery.save_checkpoint(rig.home, rig.state, rig.claim, replace(
            rig.evidence, status="ci_waiting", failure_reason=None, blocked_reason=None,
        ))
    elif case in {"different_error", "different_pr", "different_branch", "different_head"}:
        changes = {
            "different_error": ("blocked", "a non-transient CI error"),
            "different_pr": ("pr_url", "https://github.com/acme/widget/pull/2"),
            "different_branch": ("branch", "some-other-branch"),
            "different_head": ("head_sha", B),
        }
        field, value = changes[case]
        reason = rig.evidence.blocked_reason
        if case != "different_branch":
            reason = value if case == "different_error" else reason.replace(getattr(rig.evidence, field), value)
        blocked = replace(rig.evidence, blocked_reason=reason, failure_reason=reason)
        if case != "different_error":
            blocked = replace(blocked, **{field: value})
        orchestrator._write_evidence(rig.home, blocked, review_ready=False)
        rig.forge.comments.append(f"WORKLINK_BLOCKED {reason}")
    elif case == "superseded_block":
        rig.forge.comments.append("WORKLINK_BLOCKED operator revoked CI continuation")
    elif case == "different_repo":
        run = orchestrator._runner_for_home(rig.home, "chainlink")

        def other_repo(args, **kwargs):
            if args[-1] == "remote.origin.url":
                return subprocess.CompletedProcess(args, 0, "https://github.com/acme/other.git", "")
            return run(args, **kwargs)

        monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *a: other_repo)
    elif case.startswith("worklink:"):
        rig.forge.labels.add(case)
    elif case == "released":
        with pr_ownership.pr_ledger_transaction(rig.home) as ledger:
            pr_ownership.commit_publication_release(ledger, {
                "issue_id": issue, "attempt": rig.claim.attempt, "pr_url": PR,
                "reason": "operator released publication", "released_at": rig.state.started_at,
                "from_ci_wait": False,
            }, checkpoint_payload=None)
            release = ledger["publication_releases"][rig.owner]
        ci_recovery.complete_operator_release(rig.home, release)
    elif case == "revoked_block":
        rig.forge.labels.remove("worklink:blocked")
    elif case == "other_pending_publication":
        pr_ownership.begin_leaf_publication(
            rig.home, "acme/widget", f"issue/{issue}-a2", issue, 2, head_repo="acme/widget",
        )

    labels = rig.forge.labels.copy()
    ledger = pr_ownership.read_pr_ledger(rig.home)

    def refuses():
        result = ci_recovery.recover_transient_block(rig.home, issue, rig.home)
        assert result.status == "refused"
        assert rig.forge.labels == labels
        assert pr_ownership.read_pr_ledger(rig.home) == ledger

    if mutant:
        mutate(monkeypatch, ci_recovery, "recover_transient_block", old, new)
        with pytest.raises(AssertionError):
            refuses()
    else:
        refuses()


@pytest.mark.asyncio
async def test_resume_merged_refusal_regression_mutant(terminal_rig, monkeypatch):
    mutate(monkeypatch, ci_recovery, "merged_checkpoint_commit",
           'if data["state"] == "CLOSED":', 'if data["state"] in {"CLOSED", "MERGED"}:')
    with pytest.raises(AssertionError):
        await test_resume_merged_finalizes_authorized_head(terminal_rig, "ci_waiting")


@pytest.mark.asyncio
@pytest.mark.parametrize("bad,old", [
    ("head", 'data.get("headRefOid") != evidence.head_sha'),
    ("missing_head", 'data.get("headRefOid") != evidence.head_sha'),
    # A missing commit returns None under the mutant, which also means the PR
    # has not merged. A malformed OID exercises the permissive merged path.
    ("invalid_merge_commit", 'not isinstance(sha, str) or _SHA.fullmatch(sha) is None'),
    ("state", 'not isinstance(data, dict) or data.get("state") not in {"OPEN", "CLOSED", "MERGED"}'),
])
async def test_resume_merged_identity_guard_mutants(terminal_rig, monkeypatch, bad, old):
    mutate(monkeypatch, ci_recovery, "merged_checkpoint_commit", old, "False")
    with pytest.raises(AssertionError):
        await test_resume_merged_refuses_unbound_identity(terminal_rig, bad)


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["head", "state", "commit"])
async def test_resume_merged_rechecks_after_reservation(terminal_rig, monkeypatch, change):
    (home, claim, _, _, forge, _), terminal, _, events = terminal_rig
    run = orchestrator._runner_for_home(home, "chainlink")

    def changed(args, **kwargs):
        result = run(args, **kwargs)
        if args[1:3] == ["locks", "claim"]:
            if change == "head":
                forge.head = B
            elif change == "state":
                forge.state = "OPEN"
            else:
                terminal["mergeCommit"] = {"oid": "d" * 40}
        return result

    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *a: changed)
    await ci_recovery.resume_for_home(home)
    assert ci_recovery.checkpoint_path(home, claim.issue_id).exists()
    assert not (home / "state/worklink/evidence").exists()
    assert not forge.locks
    assert not any(name == "worklink_ci_resume_finalized_merged" for name, _ in events)


@pytest.mark.asyncio
async def test_resume_merged_live_recheck_mutant(terminal_rig, monkeypatch):
    mutate(monkeypatch, orchestrator.WorklinkRunner, "resume_starved_ci",
           "await asyncio.to_thread(merged_checkpoint_commit, ci_runner, evidence, self.repo) != merged_sha", "False")
    with pytest.raises(AssertionError):
        await test_resume_merged_rechecks_after_reservation(terminal_rig, monkeypatch, "head")


@pytest.mark.asyncio
async def test_resume_merged_retains_checkpoint_until_release_confirmed(terminal_rig, monkeypatch):
    from mimir_cultivate.worklink.claims import ChainlinkClaims
    from mimir_cultivate.worklink.run_state import load_run_state

    (home, claim, _, _, forge, _), _, _, events = terminal_rig
    with monkeypatch.context() as patch:
        patch.setattr(ChainlinkClaims, "release_issue", lambda *a: False)
        result = await ci_recovery.reconcile_checkpoint(home, claim.issue_id)
    assert result.status == "refused" and "release unconfirmed" in result.reason
    assert ci_recovery.checkpoint_path(home, claim.issue_id).exists()
    assert load_run_state(home, claim.issue_id) is not None
    assert not any(name == "worklink_ci_resume_finalized_merged" for name, _ in events)
    assert "worklink:ci-runner-starved" in forge.labels


@pytest.mark.asyncio
async def test_resume_merged_release_guard_mutant(terminal_rig, monkeypatch):
    mutate(monkeypatch, orchestrator.WorklinkRunner, "resume_starved_ci",
           "if not terminal_release():", "if False:")
    with pytest.raises(AssertionError):
        await test_resume_merged_retains_checkpoint_until_release_confirmed(terminal_rig, monkeypatch)


@pytest.mark.asyncio
async def test_resume_merged_partial_label_failure_does_not_strand_checkpoint(terminal_rig, monkeypatch):
    from mimir_cultivate.worklink.claims import ChainlinkClaims

    (home, claim, _, _, forge, _), _, _, events = terminal_rig

    def transition(*args, **kwargs):
        forge.labels.clear()
        raise RuntimeError("label write unavailable")

    monkeypatch.setattr(ChainlinkClaims, "transition_issue", transition)
    result = await ci_recovery.reconcile_checkpoint(home, claim.issue_id)
    assert result.status == "completed" and "label write unavailable" in result.reason
    assert not ci_recovery.checkpoint_path(home, claim.issue_id).exists()
    assert not forge.locks
    assert not any(name == "worklink_ci_resume_refused" for name, _ in events)


@pytest.mark.asyncio
async def test_resume_merged_allows_normal_checkout_cleanup(terminal_rig, monkeypatch):
    from contextlib import contextmanager
    from types import SimpleNamespace
    from mimir_cultivate.worklink import autonomy

    (home, _, _, _, _, _), _, _, _ = terminal_rig
    await test_resume_merged_finalizes_authorized_head(terminal_rig, "ci_waiting")

    @contextmanager
    def interlock(*args, **kwargs):
        yield True

    monkeypatch.setattr(autonomy, "factory_checkout_interlock", interlock)
    monkeypatch.setattr(autonomy, "list_factory_records", lambda *a, **kw: SimpleNamespace(records=[], failures=[]))
    monkeypatch.setattr(autonomy, "_report_reclaimed_attempt", lambda *a: False)
    monkeypatch.setattr(autonomy, "_prune_preserved_for_closed_issues", lambda *a, **kw: None)
    monkeypatch.setattr(autonomy, "prune_attempt_checkouts",
        lambda repo, **kw: [] if kw["is_active"](home) else [home])
    assert autonomy.prune_stale_attempt_checkouts_for_home(home, repo=home) == [home]


@pytest.mark.asyncio
async def test_reaper_corrupt_checkpoint_does_not_block_merged_sibling(terminal_rig):
    (home, claim, _, _, _, _), _, _, events = terminal_rig
    corrupt = ci_recovery.checkpoint_path(home, claim.issue_id).with_name("bad-name.json")
    corrupt.write_text("{")
    await ci_recovery.resume_for_home(home)
    assert not ci_recovery.checkpoint_path(home, claim.issue_id).exists()
    assert corrupt.exists()
    assert sum(name == "worklink_ci_resume_refused" for name, _ in events) == 1
    assert any(name == "worklink_ci_resume_finalized_merged" for name, _ in events)


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["attempt", "agent_id", "claimed_at", "repo", "labels", "retained_attempt"])
async def test_resume_exact_authority_refusal(recovery_rig, field):
    home, claim, state, evidence, forge, worker = recovery_rig
    if field in {"attempt", "agent_id", "claimed_at"}:
        changed = {"attempt": 2, "agent_id": "another", "claimed_at": claim.claimed_at + timedelta(seconds=1)}[field]
        forge.comments = [replace(claim, **{field: changed}).to_comment()]
    elif field == "repo":
        worker = replace(worker, repo=home / "other")
    elif field == "retained_attempt":
        from mimir_cultivate.worklink.run_state import save_run_state

        save_run_state(home, replace(state, attempt=2, handle_identifier="no-process"))
    else:
        forge.labels = set()
    result = await worker.resume_starved_ci(claim.issue_id)
    assert result.status == "refused" and "operator action required" in result.reason
    assert ci_recovery.checkpoint_path(home, claim.issue_id).exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("field,expression", [
    ("attempt", "latest.attempt"),
    ("agent_id", "latest.agent_id"),
    ("claimed_at", "latest.claimed_at"),
    ("repo", "Path(state.repo).resolve() != self.repo.resolve()"),
    ("labels", "not labels.intersection(waiting_labels)"),
    ("retained_attempt", "retained.attempt != claim.attempt"),
])
async def test_resume_exact_authority_mutants(recovery_rig, monkeypatch, field, expression):
    if field in {"attempt", "agent_id", "claimed_at"}:
        mutate(monkeypatch, ci_recovery, "same_ci_claim", expression, f"claim.{field}")
    else:
        mutate(monkeypatch, orchestrator.WorklinkRunner, "resume_starved_ci", expression, "False")
    with pytest.raises(AssertionError):
        await test_resume_exact_authority_refusal(recovery_rig, field)


async def private_publication_cycle(tmp_path, monkeypatch, fault=None, *, park_first=False):
    fast_budget(monkeypatch)
    """Real private commits + reaper + real repair commit, no live forge or builder."""
    home = tmp_path.resolve()
    checkout = home / "checkout"
    remote = home / "remote.git"

    def git(*args, path=checkout):
        return subprocess.run(["git", "-C", str(path), *args],
                              capture_output=True, text=True, check=True, timeout=30).stdout.strip()

    git("init", "--bare", "-q", str(remote), path=home)
    git("init", "-q", "-b", "main", str(checkout), path=home)
    git("config", "user.name", "Original Controller")
    git("config", "user.email", "controller@example.test")
    git("config", "commit.gpgsign", "false")
    git("remote", "add", "origin", "https://github.com/acme/widget.git")
    (checkout / "fix.py").write_text("base\n")
    git("add", "fix.py")
    git("commit", "-qm", "base")
    base = git("rev-parse", "HEAD")
    branch = "issue/2050-a1"
    git("switch", "-qc", branch)
    fd = os.open(checkout, os.O_RDONLY | os.O_DIRECTORY)
    try:
        publication = ControllerGitPublication.capture(
            fd, checkout, branch, home / "state/worklink/publication",
        )
    finally:
        os.close(fd)
    (checkout / "fix.py").write_text("published leaf\n")
    if not park_first:
        publication.run("add", "fix.py", check=True)
        publication.run("commit", "-qm", "published leaf", check=True)
        publication.run("push", str(remote), f"HEAD:refs/heads/{branch}", check=True)
    published = publication.run("rev-parse", "HEAD", check=True).stdout.strip()
    now = datetime.now(UTC)
    claim = ClaimRecord(2050, 1, "agent", now)
    state = WorklinkRunState(
        issue_id=2050, attempt=1, backend="opencode", compute_name="local_subprocess",
        handle_substrate="controller", handle_identifier="0", branch=branch,
        base_ref="main", local_base="main", repo=str(checkout),
        repo_url="https://github.com/acme/widget.git", test_command=None,
        started_at=now.isoformat(), checkout=str(checkout), phase="ci_wait",
    )
    evidence = WorklinkEvidence(
        issue=2050, attempt=1, backend="opencode", branch=branch, checkout=str(checkout),
        started_at=state.started_at, finished_at=state.started_at, files_changed=["fix.py"],
        diff_stat="1 file", commands=[], tests=TestResult("focused tests", exit_code=0), status="ci_waiting",
        builder_complete=True,
        gate_mode="ci", pr_url=PR, head_sha=published,
        ci_repair_rounds=1 if fault == "budget" else 0,
    )
    metadata = publication.metadata_path

    forge = Forge({published: [check("success" if fault in {"green_missing", "legacy_checkpoint"} else "failure")]})
    forge.head = published
    forge.comments = [claim.to_comment()]
    forge.labels = {"worklink:ci-waiting"}
    forge.locks = {}
    prompts, pushed, events = [], [], []
    initial_publications = []
    opened = []
    # Protected leaves bind reservations to the exact tracker receipt, so the
    # fake tracker reports what Chainlink does: the configured claimant and a
    # fresh stamp per acquired lock.
    monkeypatch.setenv("MIMIR_WORKLINK_AGENT_ID", TRACKER)
    reservations = iter(range(1, 1000))

    def runner(args, **kwargs):
        if args[:2] == ["git", "-C"]:
            return subprocess.run(args, capture_output=True, text=True, timeout=30)
        result = forge(args, **kwargs)
        if args[1:3] == ["locks", "claim"] and "already hold" not in result.stdout:
            forge.locks[args[3]].update(agent_id=TRACKER, claimed_at=f"reservation-{next(reservations)}")
        return result

    @dataclass(frozen=True)
    class Spec:
        repo_url: str = state.repo_url
        base_ref: str = "main"
        timeout_s: int = 5
        backend_config: dict | None = None
        factory_credential_settings: tuple = ()
        builder_lease_credit: bool = False
        execution: ExecutionPolicy = ExecutionPolicy()

    class Backend:
        name = "opencode"

        def work_spec(self, order, **kwargs):
            if "CI repair round" in order.prompt:
                prompts.append(order.prompt)
            return Spec(backend_config={"test_env": {}})

        async def interpret(self, order, result):
            return RawResult(0, None, "success", None, builder_complete=True)

    class Compute:
        async def launch(self, spec):
            assert prompts and published in forge.heads
            assert fault is None, "unauthorized repair launched"
            (checkout / "fix.py").write_text("repaired leaf\n")
            return LaunchHandle("local_subprocess", "42")

        async def wait(self, handle, timeout):
            return ComputeResult(0, "", "")

        async def cleanup(self, handle):
            pass

    async def observe(**kwargs):
        return validate_evidence(replace(
            evidence, status="completed", pr_url=None, head_sha=None,
        ))

    def push(*args, **kwargs):
        pub = kwargs["publication"]
        assert pub.metadata_path == metadata
        assert pub.user_name == "Original Controller"
        head = pub.run("rev-parse", "HEAD", check=True).stdout.strip()
        if park_first and not initial_publications:
            # First publication is real, but GitHub is a deterministic pending
            # check until wait_for_ci reaches its actual timeout branch.
            pub.run("push", str(remote), f"HEAD:refs/heads/{branch}", check=True)
            initial_publications.append(head)
            forge.head = head
            forge.heads[head] = [{**check(None), "status": "in_progress", "head_sha": head}]
            forge.current[head] = 0
            return
        assert pub.run("rev-parse", "HEAD^", check=True).stdout.strip() == published
        pub.run("push", str(remote), f"HEAD:refs/heads/{branch}", check=True)
        pushed.append(head)
        forge.head = head
        forge.heads[head] = [{**check("success"), "head_sha": head}]
        forge.current[head] = 0

    monkeypatch.setattr(ci_gate, "capture_job_log", lambda *a, **kw: (b"fixture failure", ""))
    monkeypatch.setattr(orchestrator, "observe_evidence", observe)
    monkeypatch.setattr(orchestrator, "_git_push", push)
    monkeypatch.setattr(orchestrator, "_persist_run_state", lambda *a, **kw: None)
    monkeypatch.setattr(orchestrator, "_cleanup_checkout_after_transition", lambda *a, **kw: None)
    monkeypatch.setattr(orchestrator.ChainlinkIssueReader, "read",
                        lambda *a: orchestrator.IssueContext(2050, "Fix", "body", set()))
    monkeypatch.setattr(orchestrator, "_log_event", lambda name, **kw: events.append((name, kw)))
    monkeypatch.setattr(WorklinkConfig, "load", lambda *a: WorklinkConfig(
        defaults=WorklinkDefaults(max_ci_repair_rounds=1, ci_wait_timeout_s=1),
    ))
    if fault == "late_missing":
        snapshot = ci_gate._snapshot
        snapshots = []

        def newly_red(*args, **kwargs):
            snapshots.append(True)
            if len(snapshots) == 1:
                return ci_gate.CIResult("green", "initial green observation")
            return snapshot(*args, **kwargs)

        monkeypatch.setattr(ci_gate, "_snapshot", newly_red)
    late_faults = []
    if fault in {"race", "late_head"}:
        # The change lands once the shared arbiter admits the repair to a local
        # slot: after the red observation, before the post-admission re-read.
        acquire = orchestrator.acquire_ordinary_ci_slot

        def recovered(*args, **kwargs):
            result = acquire(*args, **kwargs)
            if result and not late_faults:
                late_faults.append(fault)
                if fault == "race":
                    forge.heads[published] = [{**check("success"), "head_sha": published}]
                else:
                    (metadata / "git/refs/heads" / branch).write_text(base + "\n")
            return result

        monkeypatch.setattr(orchestrator, "acquire_ordinary_ci_slot", recovered)
    worker = orchestrator.WorklinkRunner(home=home, repo=checkout, runner=runner,
        registry=SimpleNamespace(get=lambda name: Backend(), get_compute=lambda name: Compute()))
    monkeypatch.setattr(orchestrator, "WorklinkRunner", lambda **kw: worker)
    if park_first:
        from mimir_cultivate.worklink.claims import ChainlinkClaims
        from mimir_cultivate.worklink.orchestrator import WorkOrder

        issue = orchestrator.IssueContext(2050, "Fix", "body", set())
        claims = ChainlinkClaims(agent_id=claim.agent_id, runner=runner, home_path=home)
        forge.locks["2050"] = {"issue_id": 2050, "agent_id": TRACKER, "claimed_at": "reservation-0"}
        lease = orchestrator.CheckoutLease(
            2050, 1, checkout, checkout, branch, "main", local_base="main",
            isolated_checkout=True, worker_authorized=True,
        )

        def open_pr(*args, **kwargs):
            opened.append(kwargs.get("draft"))
            return PR

        monkeypatch.setattr(orchestrator, "_open_pr", open_pr)
        # No save_checkpoint or wait_for_ci doubles: the initial builder's
        # working edit is committed/published by _finalize, pending CI times
        # out, and only the production park path can persist the capture.
        try:
            parked = await worker._finalize(
                issue=issue, claims=claims, claim_record=claim, attempt=1,
                config=WorklinkConfig.load(home / "worklink.yaml"),
                backend=Backend(), compute=Compute(), compute_result=ComputeResult(0, "", ""),
                order=WorkOrder(issue_id=2050, checkout=checkout, prompt="fix", rules=None, timeout_s=5),
                lease=lease, spec=Spec(backend_config={"test_env": {}}), started=now,
                test_cmd=None, root_dirty_before=(), runner=runner, publication=publication,
                terminal_release=orchestrator._TerminalClaimRelease(
                    claims, home=home, issue_id=2050, attempt=1,
                ), gate_mode="ci",
            )
            assert parked.status == "ci_waiting", parked.reason
            assert "CI wait timed out" in parked.reason
            assert opened == [True] and len(initial_publications) == 1
            published = initial_publications[0]
            assert not prompts and not pushed and not forge.ready
            assert "worklink:ci-waiting" in forge.labels and not forge.locks
            path = ci_recovery.checkpoint_path(home, 2050)
            saved = json.loads(path.read_text())
            assert saved["publication"]["metadata_path"] == str(metadata)
            assert saved["evidence"]["head_sha"] == published
            state, saved_claim, evidence = ci_recovery.load_checkpoint(path)
            assert saved_claim == claim and state.phase == "ci_wait"
            assert publication.preserve_metadata
        finally:
            publication.close()
        # A later ordinary reaper observes red CI, not the pending snapshot
        # that caused parking. It must reuse this exact private publication.
        forge.heads[published] = [{**check("failure"), "head_sha": published}]
        forge.current[published] = 0
    else:
        ci_recovery.save_checkpoint(home, state, claim, evidence, publication=publication)
        if fault == "head":
            publication.run("commit", "--allow-empty", "-qm", "unauthorized move", check=True)
        publication.close()
    assert metadata.is_dir(), "parking must retain the original private publication"
    assert git("rev-parse", "HEAD") == base != published
    assert git("status", "--short") == "M fix.py"
    # Resume must not recapture trusted settings from the current checkout.
    git("config", "user.name", "Changed Checkout")
    if fault in {"missing", "green_missing", "late_missing"}:
        path = ci_recovery.checkpoint_path(home, 2050)
        data = json.loads(path.read_text())
        data.pop("publication")
        path.write_text(json.dumps(data))
    elif fault == "legacy_checkpoint":
        path = ci_recovery.checkpoint_path(home, 2050)
        data = json.loads(path.read_text())
        data["evidence"].update(tests=None, executor_tests=None)
        del data["evidence"]["builder_complete"]
        path.write_text(json.dumps(data))
    elif fault == "corrupt":
        (metadata / "git/HEAD").write_text("corrupt\n")
    elif fault == "corrupt_index":
        (metadata / "index").write_bytes(b"corrupt index")
    elif fault == "missing_metadata":
        metadata.rename(metadata.with_name(metadata.name + "-old"))
    elif fault == "replaced":
        metadata.rename(metadata.with_name(metadata.name + "-old"))
        metadata.mkdir(mode=0o700)
    await ci_recovery.resume_for_home(home)
    if fault in {"race", "late_head"}:
        assert late_faults == [fault], "the late fault was never injected after CI-slot admission"
    resumed = [fields for name, fields in events if name == "worklink_ci_resume"]
    refused = [fields for name, fields in events if name == "worklink_ci_resume_refused"]
    refusal_case = fault in {"head", "missing", "missing_metadata", "corrupt", "corrupt_index", "replaced"}
    if refusal_case:
        assert not resumed, events
        assert len(refused) == 1, events
        result = refused[0]
        assert result["checkpoint"] == ci_recovery.checkpoint_path(home, 2050).name
    else:
        assert not refused, events
        assert len(resumed) == 1, events
        result = resumed[0]
    if refusal_case:
        assert "operator action required" in result["reason"]
        if fault == "head":
            assert "checkout head changed" in result["reason"]
        else:
            assert "publication re-attachment failed" in result["reason"]
            assert "restore the original publication and its CI checkpoint" in result["reason"]
        if fault == "missing":
            assert "mimir worklink reconcile-ci-checkpoint 2050" in result["reason"]
            assert "trusted backup" in result["reason"]
            assert "never recapture the shared checkout HEAD" in result["reason"]
        assert ci_recovery.checkpoint_path(home, 2050).exists()
        assert not prompts and not pushed
    elif fault in {"late_head", "late_missing"}:
        assert result["status"] == "blocked", result
        assert ("checkout head changed" if fault == "late_head" else
                "controller-private publication capture is missing") in result["reason"]
        assert not prompts and not pushed
    else:
        assert result["status"] == ("blocked" if fault == "budget" else "completed"), result
        assert len(prompts) == len(pushed) == (0 if fault else 1)
        assert not ci_recovery.checkpoint_path(home, 2050).exists()
        if fault == "legacy_checkpoint":
            assert forge.ready and forge.ready_calls == 1
            final = json.loads((home / "state/worklink/evidence/2050-1.json").read_text())
            assert final["head_sha"] == published and final["builder_complete"] is True
            assert final["tests"] is None and final["executor_tests"] is None
        if not fault:
            assert git("rev-parse", f"refs/heads/{branch}", path=remote) == pushed[0]
            assert git("rev-parse", "HEAD") == base
            final = json.loads((home / "state/worklink/evidence/2050-1.json").read_text())
            assert final["head_sha"] == pushed[0] and final["ci_repair_rounds"] == 1
            assert not metadata.exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", [
    None, "head", "late_head", "missing", "missing_metadata", "late_missing",
    "corrupt", "corrupt_index", "replaced", "green_missing", "budget", "race",
])
async def test_reaper_private_publication_cycle(tmp_path, monkeypatch, fault):
    await private_publication_cycle(tmp_path, monkeypatch, fault)


@pytest.mark.asyncio
async def test_reaper_legacy_ci_checkpoint_becomes_review_ready(tmp_path, monkeypatch):
    await private_publication_cycle(tmp_path, monkeypatch, "legacy_checkpoint")


@pytest.mark.asyncio
async def test_reaper_private_publication_real_timeout_cycle(tmp_path, monkeypatch):
    await private_publication_cycle(tmp_path, monkeypatch, park_first=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("method,old,new,fault", [
    ("resume_starved_ci",
     'publication.run("rev-parse", "HEAD", check=True).stdout.strip()',
     'runner(["git", "-C", str(lease.path), "rev-parse", "HEAD"]).stdout.strip()', None),
    ("_finalize", 'local_head = publication.run("rev-parse", "HEAD")',
     'local_head = runner(["git", "-C", str(lease.path), "rev-parse", "HEAD"])', None),
    ("resume_starved_ci",
     'publication.run("rev-parse", "HEAD", check=True).stdout.strip() != evidence.head_sha',
     "False", "head"),
    ("_finalize", "local_head.returncode != 0 or local_head.stdout.strip() != sha",
     "False", "late_head"),
])
async def test_private_publication_head_mutants(tmp_path, monkeypatch, method, old, new, fault):
    mutate(monkeypatch, orchestrator.WorklinkRunner, method, old, new)
    with pytest.raises(AssertionError):
        await private_publication_cycle(tmp_path, monkeypatch, fault)


@pytest.mark.asyncio
async def test_private_publication_no_fallback_mutant(tmp_path, monkeypatch):
    mutate(monkeypatch, orchestrator.WorklinkRunner, "resume_starved_ci",
           'if _restart_state is not None or live.outcome in {"red", "conflicting"}:', "if False:")
    with pytest.raises(AssertionError):
        await private_publication_cycle(tmp_path, monkeypatch, "missing")


@pytest.mark.asyncio
async def test_private_publication_missing_at_effect_mutant(tmp_path, monkeypatch):
    mutate(monkeypatch, orchestrator.WorklinkRunner, "_finalize",
           "if publication is None:", "if False:")
    with pytest.raises((AssertionError, AttributeError)):
        await private_publication_cycle(tmp_path, monkeypatch, "late_missing")


@pytest.fixture(params=["parked", "restart"])
def ci_resource_lock_recovery(recovery_rig, monkeypatch, request):
    from mimir_cultivate.worklink.run_state import save_run_state

    home, claim, state, _, forge, _ = recovery_rig
    if request.param == "restart":
        save_run_state(home, replace(state, handle_identifier="dead-controller",
                                     ci_deadline_at=(datetime.now(UTC) + timedelta(minutes=1)).isoformat()))

        async def reattach(worker, issue_id, *, autonomous):
            assert worker.home == home and issue_id == claim.issue_id and autonomous
            with factory_issue_resource_lock(home, issue_id) as acquired:
                assert not acquired  # Reattach still runs under the issue lease.
            return orchestrator.WorklinkRunResult(issue_id, claim.attempt, "ci_waiting")

        monkeypatch.setattr(orchestrator.WorklinkRunner, "_reattach_under_issue_lock", reattach)

    events = []
    calls = []

    def run(args, **kwargs):
        calls.append(args)
        return forge(args, **kwargs)

    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *a: run)
    monkeypatch.setattr(orchestrator, "_log_event", lambda name, **fields: events.append((name, fields)))
    operator_alert = importlib.import_module("mimir.tools.operator_alert")
    send = AsyncMock(return_value=SimpleNamespace(sent=True))
    monkeypatch.setattr(operator_alert, "_config", SimpleNamespace(operator_alert_channel="slack-operator"))
    monkeypatch.setattr(operator_alert, "_channel_registry", SimpleNamespace(send=send))
    return home, claim, calls, events, send, request.param


@pytest.mark.asyncio
async def test_resource_lock_busy_then_next_tick_succeeds(ci_resource_lock_recovery, caplog):
    home, claim, calls, events, send, entry = ci_resource_lock_recovery
    path = ci_recovery.checkpoint_path(home, claim.issue_id)
    checkpoint = path.read_bytes()
    lock = path.parent.parent / f"factory-issue-{claim.issue_id}.lock"
    with factory_issue_resource_lock(home, claim.issue_id) as acquired:
        assert acquired
    holder = await asyncio.create_subprocess_exec(
        sys.executable, "-c",
        "import fcntl, sys\n"
        "with open(sys.argv[1], 'r+b') as lock:\n"
        "    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
        "    print('locked', flush=True)\n"
        "    sys.stdin.read()\n",
        str(lock), stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
    )
    try:
        assert await asyncio.wait_for(holder.stdout.readline(), timeout=10) == b"locked\n"
        with caplog.at_level(logging.INFO, logger=ci_recovery.__name__):
            result = await ci_recovery.reconcile_checkpoint(home, claim.issue_id)
        assert result.status == "ci_waiting" and "next reaper tick" in result.reason
        assert "operator action required" not in result.reason
        assert events == [
            ("worklink_ci_resume_deferred", {"issue_id": claim.issue_id, "reason": "continuation_owned"}),
        ]
        assert any(record.levelno == logging.INFO and "CI continuation already owned" in record.message
                   for record in caplog.records)
        assert not calls and path.read_bytes() == checkpoint
        send.assert_not_awaited()
    finally:
        holder.stdin.close()
        await asyncio.wait_for(holder.wait(), timeout=10)

    result = await ci_recovery.reconcile_checkpoint(home, claim.issue_id)
    assert result.status == ("ci_runner_starved" if entry == "parked" else "ci_waiting")
    assert result.resource_lock_status is None


@pytest.mark.asyncio
async def test_resource_lock_contention_classification_mutant(ci_resource_lock_recovery, monkeypatch, caplog):
    _mutate_resource_lock(monkeypatch, "status = FactoryIssueResourceLockStatus.HELD",
                          "status = FactoryIssueResourceLockStatus.UNSAFE")
    with pytest.raises(AssertionError):
        await test_resource_lock_busy_then_next_tick_succeeds(ci_resource_lock_recovery, caplog)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["mode", "owner", "symlink", "directory-chain", "flock-error"])
async def test_ci_resume_unsafe_resource_lock_notifies(ci_resource_lock_recovery, monkeypatch, kind):
    home, claim, calls, events, send, _ = ci_resource_lock_recovery
    path = ci_recovery.checkpoint_path(home, claim.issue_id)
    checkpoint = path.read_bytes()
    _unsafe_resource_lock(home, claim.issue_id, monkeypatch, kind)

    result = await ci_recovery.reconcile_checkpoint(home, claim.issue_id)
    assert result.status == "refused"
    assert result.resource_lock_status is FactoryIssueResourceLockStatus.UNSAFE
    assert "operator action required" in result.reason
    send.assert_awaited_once_with("slack-operator", f"Worklink #{claim.issue_id}: {result.reason}", final=True)
    await ci_recovery.resume_for_home(home)
    assert send.await_count == 1  # Each reaper tick does not send another alert.
    assert [name for name, _ in events] == ["worklink_ci_resume_refused"]
    assert events[0][1]["reason"] == result.reason
    assert not calls and path.read_bytes() == checkpoint
    assert not (home / "state/worklink/ci-resume-refusals").exists()


@pytest.mark.asyncio
async def test_ci_resume_resource_lock_admission_mutant(ci_resource_lock_recovery, monkeypatch):
    method = "resume_starved_ci" if ci_resource_lock_recovery[-1] == "parked" else "reattach"
    mutate(monkeypatch, orchestrator.WorklinkRunner, method,
           "if lock_status is not FactoryIssueResourceLockStatus.ACQUIRED:", "if False:")
    with pytest.raises(AssertionError):
        await test_ci_resume_unsafe_resource_lock_notifies(ci_resource_lock_recovery, monkeypatch, "mode")


@pytest.mark.asyncio
async def test_ci_resume_retries_undelivered_resource_lock_notice(ci_resource_lock_recovery, caplog):
    home, claim, _, _, send, _ = ci_resource_lock_recovery
    lock = home / "state/worklink" / f"factory-issue-{claim.issue_id}.lock"
    lock.touch(mode=0o644)
    lock.chmod(0o644)
    send.side_effect = [SimpleNamespace(sent=False), SimpleNamespace(sent=True)]

    await ci_recovery.resume_for_home(home)
    assert "operator action required" in caplog.text
    await ci_recovery.resume_for_home(home)
    assert send.await_count == 2


@pytest.mark.asyncio
async def test_reaper_ci_state_change_waits_and_retries_next_tick(recovery_rig, monkeypatch):
    home, claim, _, _, _, worker = recovery_rig
    path = ci_recovery.checkpoint_path(home, claim.issue_id)
    checkpoint = path.read_bytes()
    resume = worker.resume_starved_ci
    calls = []
    events = []

    async def changing_ci(self, issue_id):
        assert self.home == home and self.repo == home
        assert self.agent_id == claim.agent_id
        calls.append(issue_id)
        if len(calls) == 1:
            raise ci_gate._CIStateChanged("checks changed during live read")
        return await resume(issue_id)

    monkeypatch.setattr(orchestrator.WorklinkRunner, "resume_starved_ci", changing_ci)
    monkeypatch.setattr(orchestrator, "_log_event", lambda name, **fields: events.append((name, fields)))

    await ci_recovery.resume_for_home(home)
    assert calls == [claim.issue_id]
    assert path.read_bytes() == checkpoint
    assert [name for name, _ in events] == ["worklink_ci_resume_wait"]
    assert events[0][1]["checkpoint"] == path.name
    assert "next reaper tick" in events[0][1]["reason"]
    assert "operator action required" not in events[0][1]["reason"]

    # A later invocation must find the same checkpoint and reach real recovery,
    # not strand the continuation in the operator-refusal branch.
    events.clear()
    await ci_recovery.resume_for_home(home)
    assert calls == [claim.issue_id, claim.issue_id]
    assert path.read_bytes() == checkpoint
    resumed = [fields for name, fields in events if name == "worklink_ci_resume"]
    assert len(resumed) == 1
    assert resumed[0]["issue_id"] == claim.issue_id
    assert resumed[0]["attempt"] == claim.attempt
    assert resumed[0]["status"] == "ci_runner_starved"
    assert not any(name == "worklink_ci_resume_refused" for name, _ in events)


def test_legacy_starvation_adopted_without_new_head(recovery_rig):
    home, claim, _, evidence, forge, _ = recovery_rig
    from mimir._atomic import atomic_write_json
    from mimir_cultivate.worklink.claims import ChainlinkClaims
    path = ci_recovery.checkpoint_path(home, claim.issue_id)
    path.unlink()
    evidence_path = home / "state/worklink/evidence" / f"{claim.issue_id}-{claim.attempt}.json"
    evidence_path.parent.mkdir()
    payload = orchestrator._evidence_json(evidence)
    del payload["builder_complete"]
    payload.update(tests=None, executor_tests=None)
    atomic_write_json(evidence_path, payload)
    claims = ChainlinkClaims(agent_id=claim.agent_id, home_path=home, runner=forge)
    claims._list_issue_ids = lambda label: [claim.issue_id]
    ci_recovery.adopt_legacy_starved(home, repo=home, claims=claims)
    state, restored_claim, restored = ci_recovery.load_checkpoint(path)
    assert restored.head_sha == A and restored_claim == claim
    assert restored.builder_complete is True
    assert restored.tests is None and restored.executor_tests is None
    assert ci_recovery.retained_checkouts(home) == {home}


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["ci_waiting", "ci_runner_starved"])
@pytest.mark.parametrize("review_head", [A, B], ids=["published-head", "older-head"])
async def test_parked_ci_yields_only_to_changes_requested_at_head(recovery_rig, monkeypatch, status, review_head):
    from mimir_cultivate.worklink.pr_ownership import remediation_ownership_refusal, review_handoff_at

    home, claim, state, evidence, forge, worker = recovery_rig
    forge.reviews = [changes_requested(review_head)]
    forge.labels = {"worklink:ci-waiting" if status == "ci_waiting" else "worklink:ci-runner-starved"}
    ci_recovery.save_checkpoint(home, state, claim, replace(evidence, status=status))
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setattr(ci_gate, "_github_author_is_trusted", lambda *a, **kw: True)
    assert remediation_ownership_refusal("acme/widget", 1)

    result = await worker.resume_starved_ci(claim.issue_id)

    assert not forge.locks and not forge.ready_calls and not forge.reruns
    path = ci_recovery.checkpoint_path(home, claim.issue_id)
    if review_head == A:
        assert result.status == "review_changes_requested"
        assert json.loads(result.evidence_path.read_text())["ci_outcome"] == result.status
        assert forge.labels == {"worklink:blocked"}
        assert not path.exists()
        assert remediation_ownership_refusal("acme/widget", 1) is None
        assert review_handoff_at("acme/widget", 1, A) is not None
        assert review_handoff_at("acme/widget", 1, B) is None
    else:
        assert result.status == status and path.exists()
        assert remediation_ownership_refusal("acme/widget", 1)


@pytest.mark.asyncio
async def test_review_handoff_rechecks_head_after_reservation(recovery_rig, monkeypatch):
    home, claim, _, _, forge, worker = recovery_rig
    forge.reviews = [changes_requested()]
    monkeypatch.setattr(ci_gate, "_github_author_is_trusted", lambda *a, **kw: True)

    def move_after_claim(args, **kwargs):
        result = forge(args, **kwargs)
        if args[1:3] == ["locks", "claim"]:
            forge.head = B
        return result

    worker = replace(worker, runner=move_after_claim)
    with pytest.raises(ci_gate._CIStateChanged, match="head changed"):
        await worker.resume_starved_ci(claim.issue_id)
    assert ci_recovery.checkpoint_path(home, claim.issue_id).exists()
    assert not forge.locks and forge.labels == {"worklink:ci-runner-starved"}


@pytest.mark.asyncio
async def test_review_handoff_reservation_head_mutant(recovery_rig, monkeypatch):
    mutate(monkeypatch, orchestrator.WorklinkRunner, "resume_starved_ci",
           'if live_pr["headRefOid"] != evidence.head_sha:', "if False:")
    with pytest.raises(pytest.fail.Exception):
        await test_review_handoff_rechecks_head_after_reservation(recovery_rig, monkeypatch)


@pytest.mark.asyncio
@pytest.mark.parametrize("mutant", [False, True])
async def test_ci_terminal_retry_binds_checkpoint_head(recovery_rig, monkeypatch, mutant):
    home, claim, _, evidence, forge, worker = recovery_rig
    forge.labels = {"worklink:blocked"}
    orchestrator._write_evidence(home, replace(
        evidence, status="blocked", head_sha=B, ci_outcome="review_changes_requested",
        blocked_reason="Changes requested on another head",
    ), review_ready=False)
    if mutant:
        mutate(monkeypatch, orchestrator.WorklinkRunner, "resume_starved_ci",
               'recorded.get("pr_url"), recorded.get("head_sha")',
               'recorded.get("pr_url"), evidence.head_sha')

    result = await worker.resume_starved_ci(claim.issue_id)
    assert result.status == ("review_changes_requested" if mutant else "refused")
    assert ci_recovery.checkpoint_path(home, claim.issue_id).exists() is not mutant


@pytest.mark.asyncio
async def test_ci_handoff_keeps_fence_until_blocked_label_applies(recovery_rig, monkeypatch):
    from mimir_cultivate.worklink.pr_ownership import remediation_ownership_refusal

    home, claim, _, _, forge, worker = recovery_rig
    forge.reviews = [changes_requested()]
    monkeypatch.setattr(ci_gate, "_github_author_is_trusted", lambda *a, **kw: True)
    monkeypatch.setenv("MIMIR_HOME", str(home))

    def lose_label_write(args, **kwargs):
        if args[1:3] == ["issue", "label"] and args[-1] == "worklink:blocked":
            return subprocess.CompletedProcess(args, 0, "", "")
        return forge(args, **kwargs)

    result = await replace(worker, runner=lose_label_write).resume_starved_ci(claim.issue_id)
    assert result.status == "ci_waiting"
    assert remediation_ownership_refusal("acme/widget", 1)
    assert not forge.locks
    result = await worker.resume_starved_ci(claim.issue_id)
    assert result.status == "review_changes_requested"
    assert forge.labels == {"worklink:blocked"}
    assert remediation_ownership_refusal("acme/widget", 1) is None


@pytest.mark.asyncio
async def test_ci_handoff_requires_label_transition_mutant(recovery_rig, monkeypatch):
    mutate(monkeypatch, ci_recovery, "block_ci_redispatch",
           'if "worklink:blocked" not in labels or labels.intersection(active):', "if False:")
    with pytest.raises(AssertionError):
        await test_ci_handoff_keeps_fence_until_blocked_label_applies(recovery_rig, monkeypatch)


@pytest.mark.asyncio
@pytest.mark.parametrize("legacy", [False, True])
async def test_starved_reaper_cancelled_macos_leg(recovery_rig, legacy):
    home, claim, state, evidence, forge, worker = recovery_rig
    starved = StarvationForge(forge.heads)
    starved.comments, starved.labels, starved.locks = forge.comments, forge.labels, forge.locks
    starved.mixed = True  # A queued Linux sibling must not hide a completed cancellation.
    starved.job_metadata = {"steps": [{"name": "setup", "status": "completed", "conclusion": "success"}]}
    worker = replace(worker, runner=starved)
    (home / "worklink.yaml").write_text("defaults:\n  ci_starved_reruns: 1\n")
    ci_recovery.save_checkpoint(
        home, state, claim, replace(evidence, failure_reason="old cached queued 9679s"),
        starved_reruns=None if legacy else ci_gate.StarvedReruns(),
    )
    result = await worker.resume_starved_ci(claim.issue_id)
    assert "starved macos (run 56, cancelled" in result.reason and "9679s" not in result.reason
    checkpoint = ci_recovery.checkpoint_path(home, claim.issue_id)
    if not legacy:
        assert starved.posts == [100] and checkpoint.exists()
        assert ci_recovery.load_starved_reruns(checkpoint).counts == {"starved macos": 1}
        # A fresh reaper invocation sees a new cancelled job but no new allowance.
        result = await replace(worker).resume_starved_ci(claim.issue_id)
        assert starved.posts == [100]
    else:
        assert not starved.posts
    assert result.status == "ci_starved_exhausted"
    terminal = json.loads(result.evidence_path.read_text())
    assert ["starved macos", "cancelled"] in terminal["ci_checks"]
    assert not checkpoint.exists() and starved.labels == {"worklink:blocked"}


@pytest.mark.asyncio
async def test_starved_reaper_cancelled_state_mutant(recovery_rig, monkeypatch):
    mutate(monkeypatch, ci_gate, "_snapshot", "if recover_cancelled or _runner_starved", "if _runner_starved")
    with pytest.raises(AssertionError):
        await test_starved_reaper_cancelled_macos_leg(recovery_rig, legacy=False)


@pytest.fixture
def operator_ci_release(recovery_rig, monkeypatch):
    import argparse
    from mimir_cultivate import commands
    from mimir_cultivate.worklink import autonomy, control

    home, claim, _, evidence, forge, _ = recovery_rig
    evidence_path = orchestrator._write_evidence(home, evidence, review_ready=False)
    pr = {
        "number": 1, "html_url": PR, "state": "open", "merged": False,
        "base": {"repo": {"full_name": "acme/widget"}, "ref": "main"},
    }

    def run(args):
        if args == ["gh", "api", "repos/acme/widget/pulls/1"]:
            return subprocess.CompletedProcess(args, 0, json.dumps(pr), "")
        return forge(args)

    monkeypatch.setattr(control, "_runner", lambda *a: run)
    monkeypatch.setattr(autonomy, "chainlink_bin", lambda: "chainlink")
    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *a: forge)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    parser = argparse.ArgumentParser()
    commands.add_argparse(parser.add_subparsers())

    def release(*flags, attempt=claim.attempt):
        args = parser.parse_args(["worklink", "release-publication", str(claim.issue_id),
            "--attempt", str(attempt), "--reason", "Set aside hosted CI", "--home", str(home), *flags])
        return commands.dispatch(args, parser)

    return evidence_path, pr, release


@pytest.mark.asyncio
@pytest.mark.parametrize("interrupted", [False, True])
async def test_operator_ci_release_is_not_reparked(recovery_rig, operator_ci_release, monkeypatch, interrupted):
    from pathlib import Path
    from mimir_cultivate.worklink.claims import ChainlinkClaims
    from mimir_cultivate.worklink.pr_ownership import remediation_ownership_refusal
    from mimir_cultivate.worklink.publication_release import publication_is_released

    home, claim, _, _, forge, _ = recovery_rig
    evidence_path, _, release = operator_ci_release
    checkpoint = ci_recovery.checkpoint_path(home, claim.issue_id)
    assert release() == 1
    with factory_issue_resource_lock(home, claim.issue_id) as acquired:
        assert acquired
        assert release("--from-ci-wait") == 1
    assert checkpoint.exists() and remediation_ownership_refusal("acme/widget", 1)
    original_unlink = Path.unlink

    def fail_unlink(path, *args, **kwargs):
        if path == checkpoint:
            raise OSError("interrupted after release marker")
        return original_unlink(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        if interrupted:
            patch.setattr(Path, "unlink", fail_unlink)
        assert release("--from-ci-wait") == 0
    assert forge.labels == {"worklink:blocked"}
    assert checkpoint.exists() is interrupted
    assert publication_is_released(home, evidence_path, PR)
    assert remediation_ownership_refusal("acme/widget", 1) is None

    await ci_recovery.resume_for_home(home)
    assert not checkpoint.exists()
    # Even if legacy discovery sees an old starvation label, the committed release wins.
    forge.labels.add("worklink:ci-runner-starved")
    claims = ChainlinkClaims(agent_id=claim.agent_id, home_path=home, runner=forge)
    monkeypatch.setattr(claims, "_list_issue_ids", lambda label: [claim.issue_id])
    ci_recovery.adopt_legacy_starved(home, repo=home, claims=claims)
    assert not checkpoint.exists()


@pytest.mark.parametrize("mismatch", ["attempt", "latest", "merged", "retained_attempt", "retained_session"])
def test_operator_ci_release_refuses_unbound_publication(recovery_rig, operator_ci_release, mismatch):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger
    from mimir_cultivate.worklink.publication_release import publication_is_released
    from mimir_cultivate.worklink.run_state import save_run_state

    home, claim, state, evidence, forge, _ = recovery_rig
    evidence_path, pr, release = operator_ci_release
    if mismatch == "latest":
        forge.comments.append(replace(claim, attempt=2).to_comment())
    if mismatch == "merged":
        pr.update(state="closed", merged=True, merged_at="2026-12-08T00:00:00Z", merge_commit_sha=B)
    if mismatch == "retained_attempt":
        save_run_state(home, replace(state, attempt=2, handle_identifier="no-process"))
    if mismatch == "retained_session":
        state = replace(state, handle_identifier="no-process", opencode_session_id="ses_retained", launch_generation="g1")
        save_run_state(home, state)
        ci_recovery.save_checkpoint(home, state, claim, evidence)
    assert release("--from-ci-wait", attempt=2 if mismatch == "attempt" else 1) == 1
    assert ci_recovery.checkpoint_path(home, claim.issue_id).exists()
    assert not publication_is_released(home, evidence_path, PR)
    assert forge.labels == {"worklink:ci-runner-starved"}
    # The protected ledger is the release commit point; a refusal neither
    # commits a release there nor announces one on the tracker.
    assert read_pr_ledger(home)["publication_releases"] == {}
    assert not any(comment.startswith("WORKLINK_PUBLICATION_RELEASED") for comment in forge.comments)


# Each guard refuses before the tracker release audit and the ledger commit.
# The downstream backstops refuse too late: ledger validation rejects a
# mismatched attempt after the audit is sent, and release completion rejects
# a stale claim or retained worker after the release is committed.
@pytest.mark.parametrize("mismatch,guard,permissive", [
    ("attempt", "if claim.attempt != args.attempt:", "if False:"),
    ("latest", "if not same_ci_claim(latest_ci_claim(claims, args.issue_id), claim):", "if False:"),
    ("merged", "if snapshot.merged:", "if False:"),
    ("retained_attempt", "retained != expected or ", ""),
    ("retained_session", " or retained.opencode_session_id is not None", ""),
])
def test_operator_ci_release_authority_mutants(recovery_rig, operator_ci_release, monkeypatch, mismatch, guard, permissive):
    from mimir_cultivate import commands

    mutate(monkeypatch, commands, "_release_publication", guard, permissive)
    with pytest.raises(AssertionError):
        test_operator_ci_release_refuses_unbound_publication(recovery_rig, operator_ci_release, mismatch)


@pytest.mark.asyncio
async def test_operator_ci_release_requires_issue_lease_mutant(recovery_rig, operator_ci_release, monkeypatch):
    from mimir_cultivate import commands

    mutate(monkeypatch, commands, "_release_publication", "if not acquired:", "if False:")
    with pytest.raises(AssertionError):
        await test_operator_ci_release_is_not_reparked(recovery_rig, operator_ci_release, monkeypatch, False)


@pytest.mark.asyncio
async def test_operator_ci_release_legacy_adoption_mutant(recovery_rig, operator_ci_release, monkeypatch):
    # The committed release now lives in the protected ledger, not the marker.
    mutate(monkeypatch, ci_recovery, "adopt_legacy_starved",
           "if publication_is_verified_released(read_pr_ledger(home), issue_id, claim.attempt, evidence.pr_url):",
           "if False:")
    with pytest.raises(AssertionError):
        await test_operator_ci_release_is_not_reparked(recovery_rig, operator_ci_release, monkeypatch, False)


def test_parked_ci_keeps_pr_ownership_without_run_pointer(recovery_rig, monkeypatch):
    from mimir_cultivate.worklink.pr_ownership import remediation_ownership_refusal
    home, _, _, _, _, _ = recovery_rig
    monkeypatch.setenv("MIMIR_HOME", str(home))
    refusal = remediation_ownership_refusal("acme/widget", 1)
    assert "parked CI continuation" in refusal
    assert remediation_ownership_refusal("acme/widget", 2) is None


def test_retired_ci_checkpoint_does_not_mask_others(recovery_rig, monkeypatch):
    from mimir_cultivate.worklink.pr_ownership import remediation_ownership_refusal

    home, claim, state, evidence, _, _ = recovery_rig
    monkeypatch.setenv("MIMIR_HOME", str(home))
    retired_id = claim.issue_id + 1
    retired_branch = f"issue/{retired_id}-a1"
    retired = ci_recovery.checkpoint_path(home, retired_id)
    ci_recovery.save_checkpoint(
        home, replace(state, issue_id=retired_id, branch=retired_branch), replace(claim, issue_id=retired_id),
        replace(evidence, issue=retired_id, branch=retired_branch, pr_url="https://github.com/acme/widget/pull/2"),
    )
    still_parked = ci_recovery.checkpoint_path(home, claim.issue_id)
    load_checkpoint = ci_recovery.load_checkpoint
    visited = []

    def retire_on_read(path):
        visited.append(path)
        if path == retired:
            path.unlink()
        return load_checkpoint(path)

    monkeypatch.setattr(ci_recovery, "load_checkpoint", retire_on_read)
    assert remediation_ownership_refusal("acme/widget", 3) is None
    assert set(visited) == {retired, still_parked}
    assert not retired.exists() and still_parked.exists()
    assert "parked CI continuation" in remediation_ownership_refusal("acme/widget", 1)


def test_parked_ci_ownership_mutant(recovery_rig, monkeypatch):
    from mimir_cultivate.worklink import pr_ownership
    # Without a protected ledger owner, the compatibility check defers to the
    # legacy scan of parked checkpoints.
    mutate(monkeypatch, pr_ownership, "_legacy_ownership_refusal",
        'for path in (home / "state" / "worklink" / "ci-starved").glob("*.json"):',
        "for path in []:")
    with pytest.raises((AssertionError, TypeError)):
        test_parked_ci_keeps_pr_ownership_without_run_pointer(recovery_rig, monkeypatch)


@pytest.mark.parametrize("field,value", [
    ("issue", 2051), ("attempt", 2), ("branch", "other"), ("checkout", "/other"),
    ("backend", "other"), ("ci_repair_rounds", -1), ("head_sha", "not-a-head"),
    ("status", "completed"), ("gate_mode", "local"), ("diff_observed", False),
])
def test_checkpoint_integrity_refuses(recovery_rig, field, value):
    home, claim, _, _, _, _ = recovery_rig
    path = ci_recovery.checkpoint_path(home, claim.issue_id)
    data = json.loads(path.read_text())
    if field == "gate_mode":
        # A CI publication may also have a passing quick gate. Removing the
        # CI-family boundary must not turn that into local-gate authority.
        from dataclasses import asdict
        from mimir_cultivate.worklink.evidence import TestResult
        data["evidence"]["tests"] = asdict(TestResult("true", exit_code=0))
    data["evidence"][field] = value
    path.write_text(json.dumps(data))
    with pytest.raises(ValueError):
        ci_recovery.load_checkpoint(path)


@pytest.mark.parametrize("guard,field,value", [
    ("identity", "issue", 2051), ("identity", "attempt", 2),
    ("identity", "branch", "other"), ("identity", "checkout", "/other"),
    ("identity", "backend", "other"), ("identity", "ci_repair_rounds", -1),
    ("identity", "head_sha", "not-a-head"), ("identity", "status", "completed"),
    ("identity", "gate_mode", "local"), ("publication", "diff_observed", False),
])
def test_checkpoint_fail_closed_mutants(recovery_rig, monkeypatch, guard, field, value):
    import ast
    import inspect
    # load_checkpoint and the protected-payload readers share this parser.
    name = "_parse_checkpoint"
    tree = ast.parse(inspect.getsource(getattr(ci_recovery, name)))
    diagnostic = "CI checkpoint identity mismatch" if guard == "identity" else "CI checkpoint lost its validated publication evidence"
    guards = [
        node for node in ast.walk(tree)
        if isinstance(node, ast.If) and any(
            isinstance(child, ast.Constant) and child.value == diagnostic
            for statement in node.body for child in ast.walk(statement)
        )
    ]
    assert len(guards) == 1, f"expected exactly one {diagnostic!r} guard in {name}"
    guards[0].test = ast.Constant(False)
    namespace = dict(vars(ci_recovery))
    exec(compile(ast.fix_missing_locations(tree), "<checkpoint-guard-mutant>", "exec"), namespace)
    monkeypatch.setattr(ci_recovery, name, namespace[name])
    with pytest.raises(pytest.fail.Exception):
        test_checkpoint_integrity_refuses(recovery_rig, field, value)


@pytest.mark.parametrize("component", ["home", "state", "worklink"])
@pytest.mark.parametrize("during_mkdir", [False, True], ids=["existing", "mkdir-race"])
def test_ci_resource_lock_refuses_symlink_components(tmp_path, monkeypatch, component, during_mkdir):
    home = tmp_path.resolve() / "home"
    target = tmp_path.resolve() / "target"
    target.mkdir(mode=0o700)
    components = [home, home / "state", home / "state/worklink"]
    link = components[["home", "state", "worklink"].index(component)]
    link.parent.mkdir(parents=True, exist_ok=True)
    mkdir_races = []
    if during_mkdir:
        real_mkdir = os.mkdir

        def raced_mkdir(path, mode=0o777, *, dir_fd=None):
            if path == link.name and dir_fd is not None:
                # The component was absent at open; a sibling creator installs
                # a symlink before mkdir. The second open must still refuse it.
                os.symlink(str(target), path, dir_fd=dir_fd)
                mkdir_races.append(path)
                raise FileExistsError(path)
            return real_mkdir(path, mode, dir_fd=dir_fd)

        monkeypatch.setattr(os, "mkdir", raced_mkdir)
    else:
        link.symlink_to(target, target_is_directory=True)

    with factory_state.factory_issue_resource_lock_status(home, 2050) as status:
        assert status is FactoryIssueResourceLockStatus.UNSAFE
    assert link.is_symlink()
    assert list(target.iterdir()) == []
    assert mkdir_races == ([link.name] if during_mkdir else [])


def test_ci_resource_lock_creates_missing_components_beside_symlink(tmp_path):
    root = tmp_path.resolve()
    target = root / "target"
    target.mkdir(mode=0o700)
    (root / "sibling").symlink_to(target, target_is_directory=True)
    home = root / "home"
    assert not home.exists()
    with factory_issue_resource_lock(home, 2050) as acquired:
        assert acquired is True
        lock = home / "state/worklink/factory-issue-2050.lock"
        assert lock.is_file() and not lock.is_symlink()
    assert list(target.iterdir()) == []
    # Created directories and the lock remain usable on subsequent acquisition.
    with factory_issue_resource_lock(home, 2050) as acquired:
        assert acquired is True


def _unsafe_resource_lock(home, issue_id, monkeypatch, kind):
    lock = home / "state/worklink" / f"factory-issue-{issue_id}.lock"
    if kind == "directory-chain":
        target = lock.parent.with_name("worklink-target")
        lock.parent.rename(target)
        lock.parent.symlink_to(target, target_is_directory=True)
        return
    if kind == "type":
        os.mkfifo(lock, 0o600)
        lock.chmod(0o600)
        return
    lock.touch(mode=0o600)
    lock.chmod(0o600)
    if kind == "mode":
        lock.chmod(0o644)
    elif kind == "hardlink":
        os.link(lock, lock.with_suffix(".link"))
    elif kind == "symlink":
        target = lock.with_suffix(".target")
        lock.rename(target)
        lock.symlink_to(target)
    elif kind == "flock-error":
        real = factory_state.fcntl.flock
        lock_inode = lock.stat().st_ino

        def flock(fd, operation):
            if os.fstat(fd).st_ino == lock_inode:
                raise OSError(errno.EIO, "cannot lock")
            return real(fd, operation)

        monkeypatch.setattr(factory_state.fcntl, "flock", flock)
    elif kind == "owner":
        real = factory_state.os.fstat
        lock_inode = lock.stat().st_ino

        def fstat(fd):
            value = real(fd)
            if value.st_ino != lock_inode:
                return value
            return SimpleNamespace(**{
                **{key: getattr(value, key) for key in dir(value) if key.startswith("st_")},
                "st_uid": value.st_uid + 1,
            })
        monkeypatch.setattr(factory_state.os, "fstat", fstat)


@pytest.mark.parametrize("kind", ["mode", "hardlink", "owner", "type", "symlink", "flock-error"])
def test_ci_resource_lock_integrity(recovery_rig, monkeypatch, kind):
    home, claim, _, _, _, _ = recovery_rig
    _unsafe_resource_lock(home, claim.issue_id, monkeypatch, kind)
    with factory_state.factory_issue_resource_lock_status(home, claim.issue_id) as status:
        assert status is FactoryIssueResourceLockStatus.UNSAFE
    with factory_issue_resource_lock(home, claim.issue_id) as acquired:
        assert acquired is False


def _mutate_resource_lock(monkeypatch, guard, permissive):
    import inspect

    name = "factory_issue_resource_lock_status"
    source = inspect.getsource(getattr(factory_state, name))
    assert source.count(guard) == 1, f"mutation anchor must occur exactly once in {name}: {guard!r}"
    namespace = dict(vars(factory_state))
    exec(compile(source.replace(guard, permissive, 1), "<ci-resource-lock-mutant>", "exec"), namespace)
    monkeypatch.setattr(factory_state, name, namespace[name])
    monkeypatch.setattr(orchestrator, name, namespace[name])


@pytest.mark.parametrize("kind,guard,permissive", [
    ("mode", "status = FactoryIssueResourceLockStatus.UNSAFE", "status = FactoryIssueResourceLockStatus.ACQUIRED"),
    ("mode", "and stat.S_IMODE(value.st_mode) == 0o600", ""),
    ("hardlink", "and value.st_nlink == 1", ""),
    ("owner", "and value.st_uid == os.geteuid()", ""),
    ("type", "stat.S_ISREG(value.st_mode)", "True"),
    ("symlink", "os.O_CREAT | os.O_NOFOLLOW", "os.O_CREAT"),
    ("flock-error", "exc.errno in {errno.EAGAIN, errno.EWOULDBLOCK}", "True"),
])
def test_ci_resource_lock_integrity_mutants(recovery_rig, monkeypatch, kind, guard, permissive):
    _mutate_resource_lock(monkeypatch, guard, permissive)
    with pytest.raises(AssertionError):
        test_ci_resource_lock_integrity(recovery_rig, monkeypatch, kind)


def test_ci_resource_lock_directory_nofollow_mutant(tmp_path, monkeypatch):
    _mutate_resource_lock(monkeypatch, "os.O_DIRECTORY | os.O_NOFOLLOW", "os.O_DIRECTORY")
    with pytest.raises(AssertionError):
        test_ci_resource_lock_refuses_symlink_components(tmp_path, monkeypatch, "worklink", True)


@pytest.mark.parametrize("corrupt", [False, True])
def test_pruner_retains_parked_checkout(recovery_rig, monkeypatch, corrupt):
    from contextlib import contextmanager
    from types import SimpleNamespace
    from mimir_cultivate.worklink import autonomy
    home, claim, _, _, _, _ = recovery_rig
    if corrupt:
        ci_recovery.checkpoint_path(home, claim.issue_id).write_text("{")
    @contextmanager
    def interlock(*args, **kwargs):
        yield True
    # This test owns the pruning interlock; its subject is the CI retention
    # decision, not factory checkout recovery or deployment directory access.
    monkeypatch.setattr(autonomy, "factory_checkout_interlock", interlock)
    monkeypatch.setattr(autonomy, "list_factory_records", lambda *a, **kw: SimpleNamespace(records=[], failures=[]))
    monkeypatch.setattr(autonomy, "_report_reclaimed_attempt", lambda *a: False)
    probes = []
    def prune(repo, **kwargs):
        probes.append(True)
        return [] if kwargs["is_active"](home) else [home]
    monkeypatch.setattr(autonomy, "prune_attempt_checkouts", prune)
    assert autonomy.prune_stale_attempt_checkouts_for_home(home, repo=home) == []
    assert len(probes) == (0 if corrupt else 1)


@pytest.mark.parametrize("corrupt", [False, True])
def test_pruner_ci_retention_mutants(recovery_rig, monkeypatch, corrupt):
    from mimir_cultivate.worklink import autonomy
    if corrupt:
        old, new = "return []  # Unreadable ownership cannot authorize pruning.", "pass"
    else:
        old = "retained_run_paths.update(retained_checkouts(home))"
        new = "retained_checkouts(home)  # Ignore parked ownership."
    mutate(monkeypatch, autonomy, "prune_stale_attempt_checkouts_for_home", old, new)
    # The mutant must share the test-owned pruner/interlock globals.
    from types import FunctionType
    compiled = autonomy.prune_stale_attempt_checkouts_for_home
    mutant = FunctionType(compiled.__code__, vars(autonomy))
    mutant.__kwdefaults__ = compiled.__kwdefaults__
    monkeypatch.setattr(autonomy, "prune_stale_attempt_checkouts_for_home", mutant)
    with pytest.raises(AssertionError):
        test_pruner_retains_parked_checkout(recovery_rig, monkeypatch, corrupt)
