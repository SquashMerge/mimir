"""Exact continuation ownership and ordinary-event admission liveness."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
import json
import os
import subprocess

import pytest

from mimir_cultivate.worklink import ci_gate, ci_recovery, orchestrator
from mimir_cultivate.worklink.claims import ClaimRecord
from mimir_cultivate.worklink.evidence import WorklinkEvidence
from mimir_cultivate.worklink.run_state import WorklinkRunState
from mimir_cultivate.worklink.factory_state import factory_issue_resource_lock
from test_worklink_ci_gate import A, B, PR, Forge, check
from test_ci_live_guards import mutate


@pytest.fixture
def recovery_rig(tmp_path, monkeypatch):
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
        diff_stat="1 file", commands=[], tests=None, status="ci_runner_starved",
        gate_mode="ci", pr_url=PR, head_sha=A,
    )
    ci_recovery.save_checkpoint(home, state, claim, evidence)
    forge = Forge({A: [check("success")]})
    forge.comments = [claim.to_comment()]
    forge.labels = {"worklink:ci-runner-starved"}
    forge.locks = {}
    worker = orchestrator.WorklinkRunner(home=home, repo=home, runner=forge)
    monkeypatch.setattr(ci_gate, "_snapshot", lambda *a, **kw: ci_gate.CIResult("pending", "checks queued"))
    return home, claim, state, evidence, forge, worker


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
        if args[:3] == ["gh", "pr", "view"] and "mergeCommit" in args[-1]:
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
    assert sum(args[:3] == ["gh", "pr", "view"] for args in calls) == 2
    assert forge.ready_calls == forge.reruns == 0
    assert not any(args[:1] == ["git"] for args in calls)  # Equality is network-free.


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
        assert sum(args[:3] == ["gh", "pr", "view"] for args in calls) == 2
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
@pytest.mark.parametrize("bad", ["head", "missing_head", "merge_commit", "state"])
async def test_resume_merged_refuses_unbound_identity(terminal_rig, bad):
    (home, claim, _, _, forge, _), terminal, _, events = terminal_rig
    if bad == "head":
        forge.head = B
    elif bad == "missing_head":
        terminal["headRefOid"] = None
    elif bad == "merge_commit":
        terminal["mergeCommit"] = None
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
    assert any(args[:3] == ["gh", "pr", "view"] for args in calls)
    assert any(name == "worklink_ci_resume_finalized_merged" for name, _ in events) is (outcome == "merged")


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
    ("merge_commit", 'not isinstance(sha, str) or _SHA.fullmatch(sha) is None'),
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
           "await asyncio.to_thread(merged_checkpoint_commit, runner, evidence, self.repo) != merged_sha", "False")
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
@pytest.mark.parametrize("field", ["attempt", "agent_id", "claimed_at", "repo", "labels"])
async def test_resume_exact_authority_refusal(recovery_rig, field):
    home, claim, state, evidence, forge, worker = recovery_rig
    if field in {"attempt", "agent_id", "claimed_at"}:
        changed = {"attempt": 2, "agent_id": "another", "claimed_at": claim.claimed_at + timedelta(seconds=1)}[field]
        forge.comments = [replace(claim, **{field: changed}).to_comment()]
    elif field == "repo":
        worker = replace(worker, repo=home / "other")
    else:
        forge.labels = set()
    result = await worker.resume_starved_ci(claim.issue_id)
    assert result.status == "refused" and "operator action required" in result.reason
    assert ci_recovery.checkpoint_path(home, claim.issue_id).exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("field,expression", [
    ("attempt", "latest.attempt != claim.attempt"),
    ("agent_id", "latest.agent_id != claim.agent_id"),
    ("claimed_at", "latest.claimed_at != claim.claimed_at"),
    ("repo", "Path(state.repo).resolve() != self.repo.resolve()"),
    ("labels", 'not labels.intersection({"worklink:ci-runner-starved", "worklink:ci-waiting"})'),
])
async def test_resume_exact_authority_mutants(recovery_rig, monkeypatch, field, expression):
    mutate(monkeypatch, orchestrator.WorklinkRunner, "resume_starved_ci", expression, "False")
    with pytest.raises(AssertionError):
        await test_resume_exact_authority_refusal(recovery_rig, field)


@pytest.mark.asyncio
async def test_resource_lock_busy_then_next_tick_succeeds(recovery_rig):
    home, claim, _, _, _, worker = recovery_rig
    with factory_issue_resource_lock(home, claim.issue_id) as acquired:
        assert acquired
        result = await worker.resume_starved_ci(claim.issue_id)
        assert result.status == "refused" and "next reaper tick" in result.reason
    result = await worker.resume_starved_ci(claim.issue_id)
    assert result.status == "ci_runner_starved" and "next reaper tick" in result.reason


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
    atomic_write_json(evidence_path, orchestrator._evidence_json(evidence))
    claims = ChainlinkClaims(agent_id=claim.agent_id, home_path=home, runner=forge)
    claims._list_issue_ids = lambda label: [claim.issue_id]
    ci_recovery.adopt_legacy_starved(home, repo=home, claims=claims)
    state, restored_claim, restored = ci_recovery.load_checkpoint(path)
    assert restored.head_sha == A and restored_claim == claim
    assert ci_recovery.retained_checkouts(home) == {home}


def test_parked_ci_keeps_pr_ownership_without_run_pointer(recovery_rig, monkeypatch):
    from mimir_cultivate.worklink.pr_ownership import remediation_ownership_refusal
    home, _, _, _, _, _ = recovery_rig
    monkeypatch.setenv("MIMIR_HOME", str(home))
    refusal = remediation_ownership_refusal("acme/widget", 1)
    assert "parked CI continuation" in refusal
    assert remediation_ownership_refusal("acme/widget", 2) is None


def test_parked_ci_ownership_mutant(recovery_rig, monkeypatch):
    from mimir_cultivate.worklink import pr_ownership
    mutate(monkeypatch, pr_ownership, "remediation_ownership_refusal",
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
    tree = ast.parse(inspect.getsource(ci_recovery.load_checkpoint))
    diagnostic = "CI checkpoint identity mismatch" if guard == "identity" else "CI checkpoint lost its validated publication evidence"
    for node in ast.walk(tree):
        if isinstance(node, ast.If) and any(
            isinstance(child, ast.Constant) and child.value == diagnostic
            for statement in node.body for child in ast.walk(statement)
        ):
            node.test = ast.Constant(False)
            break
    else:
        pytest.fail("checkpoint guard not found")
    namespace = dict(vars(ci_recovery))
    exec(compile(ast.fix_missing_locations(tree), "<checkpoint-guard-mutant>", "exec"), namespace)
    monkeypatch.setattr(ci_recovery, "load_checkpoint", namespace["load_checkpoint"])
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

    with factory_issue_resource_lock(home, 2050) as acquired:
        assert acquired is False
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


@pytest.mark.parametrize("kind", ["mode", "hardlink", "owner", "symlink"])
def test_ci_resource_lock_integrity(recovery_rig, monkeypatch, kind):
    from types import SimpleNamespace
    from mimir_cultivate.worklink import factory_state
    home, claim, _, _, _, _ = recovery_rig
    lock = home / "state/worklink" / f"factory-issue-{claim.issue_id}.lock"
    lock.write_text("")
    lock.chmod(0o600)
    if kind == "mode":
        lock.chmod(0o644)
    elif kind == "hardlink":
        os.link(lock, lock.with_suffix(".link"))
    elif kind == "symlink":
        target = lock.with_suffix(".target")
        lock.rename(target)
        lock.symlink_to(target)
    else:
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
    with factory_state.factory_issue_resource_lock(home, claim.issue_id) as acquired:
        assert not acquired


@pytest.mark.parametrize("kind", ["mode", "hardlink", "owner"])
def test_ci_resource_lock_integrity_mutants(recovery_rig, monkeypatch, kind):
    import inspect
    from mimir_cultivate.worklink import factory_state
    source = inspect.getsource(factory_state.factory_issue_resource_lock)
    start = source.index("            if (\n")
    end = source.index("            ):", start) + len("            ):")
    source = source[:start] + "            if True:" + source[end:]
    namespace = dict(vars(factory_state))
    exec(compile(source, "<unsafe-ci-resource-lock>", "exec"), namespace)
    monkeypatch.setattr(factory_state, "factory_issue_resource_lock", namespace["factory_issue_resource_lock"])
    with pytest.raises(AssertionError):
        test_ci_resource_lock_integrity(recovery_rig, monkeypatch, kind)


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
