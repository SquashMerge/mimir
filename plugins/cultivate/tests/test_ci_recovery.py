"""Exact continuation ownership and ordinary-event admission liveness."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
import json
import os
import subprocess
from types import SimpleNamespace

import pytest

from mimir_cultivate.worklink import ci_gate, ci_recovery, orchestrator
from mimir_cultivate.worklink.claims import ClaimRecord
from mimir_cultivate.worklink.evidence import WorklinkEvidence
from mimir_cultivate.worklink.run_state import WorklinkRunState
from mimir_cultivate.worklink.factory_state import factory_issue_resource_lock
from test_worklink_ci_gate import A, PR, Forge, check
from test_ci_live_guards import mutate
from mimir_cultivate.worklink.safe_git import ControllerGitPublication
from mimir_cultivate.worklink.backends.base import LaunchHandle, RawResult
from mimir_cultivate.worklink.backends.registry import WorklinkConfig, WorklinkDefaults
from mimir_cultivate.worklink.compute import ComputeResult
from mimir_cultivate.worklink.evidence import validate_evidence
from mimir_cultivate.worklink.execution_policy import ExecutionPolicy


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


async def private_publication_cycle(tmp_path, monkeypatch, fault=None, *, park_first=False):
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
        diff_stat="1 file", commands=[], tests=None, status="ci_waiting",
        gate_mode="ci", pr_url=PR, head_sha=published,
        ci_repair_rounds=1 if fault == "budget" else 0,
    )
    metadata = publication.metadata_path

    forge = Forge({published: [check("success" if fault == "green_missing" else "failure")]})
    forge.head = published
    forge.comments = [claim.to_comment()]
    forge.labels = {"worklink:ci-waiting"}
    forge.locks = {}
    prompts, pushed, events = [], [], []
    initial_publications = []
    opened = []

    def runner(args, **kwargs):
        if args[:2] == ["git", "-C"]:
            return subprocess.run(args, capture_output=True, text=True, timeout=30)
        return forge(args, **kwargs)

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
            return RawResult(0, None, "success", None)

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
    if fault in {"race", "late_head"}:
        from mimir_cultivate.worklink.claims import ChainlinkClaims
        acquire = ChainlinkClaims.try_acquire_ci_slot

        def recovered(self, *args, **kwargs):
            result = acquire(self, *args, **kwargs)
            if fault == "race":
                forge.heads[published] = [{**check("success"), "head_sha": published}]
            else:
                (metadata / "git/refs/heads" / branch).write_text(base + "\n")
            return result

        monkeypatch.setattr(ChainlinkClaims, "try_acquire_ci_slot", recovered)
    worker = orchestrator.WorklinkRunner(home=home, repo=checkout, runner=runner,
        registry=SimpleNamespace(get=lambda name: Backend(), get_compute=lambda name: Compute()))
    monkeypatch.setattr(orchestrator, "WorklinkRunner", lambda **kw: worker)
    if park_first:
        from mimir_cultivate.worklink.claims import ChainlinkClaims
        from mimir_cultivate.worklink.orchestrator import WorkOrder

        issue = orchestrator.IssueContext(2050, "Fix", "body", set())
        claims = ChainlinkClaims(agent_id=claim.agent_id, runner=runner, home_path=home)
        forge.locks["2050"] = {"issue_id": 2050}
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
    resumed = [fields for name, fields in events if name == "worklink_ci_resume"]
    assert len(resumed) == 1, events
    result = resumed[0]
    if fault in {"head", "missing", "missing_metadata", "corrupt", "corrupt_index", "replaced"}:
        assert result["status"] == "refused", result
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
           'if live.outcome in {"red", "conflicting"}:', "if False:")
    with pytest.raises(AssertionError):
        await private_publication_cycle(tmp_path, monkeypatch, "missing")


@pytest.mark.asyncio
async def test_private_publication_missing_at_effect_mutant(tmp_path, monkeypatch):
    mutate(monkeypatch, orchestrator.WorklinkRunner, "_finalize",
           "if publication is None:", "if False:")
    with pytest.raises((AssertionError, AttributeError)):
        await private_publication_cycle(tmp_path, monkeypatch, "late_missing")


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
