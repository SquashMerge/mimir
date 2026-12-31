from __future__ import annotations

import ast
import inspect
import json
import multiprocessing
from contextlib import nullcontext
import os
import re
import shlex
import shutil
import subprocess
import sys
import threading
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Sequence

import pytest
import asyncio
from importlib.metadata import PackageNotFoundError, version

from tests.timing import SUBPROCESS_HANG_GUARD_SECONDS

pytestmark = pytest.mark.usefixtures("authorized_fake_backend_gate")


@pytest.fixture(autouse=True)
def attempt_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(tmp_path / ".worklink"))
    # Chainlink's lock owner, which TrackerLocks reports for each held lock.
    monkeypatch.setenv("MIMIR_WORKLINK_AGENT_ID", TRACKER_LOCK_CLAIMANT)
    # These controller-flow tests supply fake compute/daemon outcomes. Native
    # health admission is exercised with real status files in daemon health tests.
    from mimir_cultivate.worklink import daemon_health
    monkeypatch.setattr(daemon_health, "daemon_health", lambda env: {"ok": True})

try:
    version("mimir-cultivate")
except PackageNotFoundError:
    pytest.skip("Worklink publishing requires installed Cultivate", allow_module_level=True)

from mimir.event_logger import _reset_logger_for_tests, init_logger
from mimir_cultivate.forge import GitHubIdentityVerificationError
from mimir_cultivate.worklink.backends.base import Caps, RawResult, WorkOrder
from mimir_cultivate.worklink.compute import ComputeCaps, ComputeResult, LaunchHandle, WorkSpec
from mimir_cultivate.worklink.evidence import EvidenceValidation, TestResult, WorklinkEvidence, _gate_tmp_directory
from mimir_cultivate.worklink.backends.registry import BackendRegistry, WorklinkConfig, WorklinkDefaults
from mimir_cultivate.worklink.claims import ChainlinkClaims, ClaimRecord, ClaimResult, claim_records_from_comments
from mimir_cultivate.worklink.checkout import CheckoutLease
from mimir_cultivate.worklink.detached_dispatch import FactoryRecoveryIdentity
from mimir_cultivate.worklink.backends.feature_factory import (
    FactoryContractError,
    FactoryStatus,
    FeatureFactoryBackend,
    parse_factory_status,
)
from mimir_cultivate.worklink.factory_state import (
    FactoryRecordError,
    FactoryRunRecord,
    archive_factory_record,
    factory_checkout_interlock,
    factory_issue_resource_lock,
    load_factory_record,
    load_factory_records_for_issue,
    save_factory_record,
)
from mimir_cultivate.worklink.run_state import WorklinkRunState, load_run_state, save_run_state
from mimir_cultivate.worklink.orchestrator import (
    IssueContext,
    LeafValidationError,
    WorklinkError,
    WorklinkRunResult,
    WorklinkRunner,
    _PR_BODY_SECTION_MAX_BYTES,
    _demote_template_invalid_ready_leaf,
    _epic_prompt,
    _epic_run_timeout_s,
    _epic_stale_heartbeat_s,
    _factory_transcript_snapshot,
    _read_checkout_git_identity,
    _read_factory_publishing_identity,
    _read_pr_body_section,
    _resolve_factory_github_credential,
    read_work_item,
    render_decomposition_prompt,
    render_work_item,
    render_work_order,
    run_worklink,
    run_worklink_epic,
    run_worklink_reattach,
    validate_leaf,
)


@pytest.mark.parametrize("pruning", [False, True])
def test_factory_checkout_interlock_cross_process(tmp_path: Path, pruning: bool) -> None:
    script = """
import json, sys
from pathlib import Path
from mimir_cultivate.worklink.factory_state import factory_checkout_interlock
results = []
for pruning in (False, True):
    with factory_checkout_interlock(Path(sys.argv[1]), pruning=pruning) as acquired:
        results.append(acquired)
print(json.dumps(results))
"""
    with factory_checkout_interlock(tmp_path, pruning=pruning) as acquired:
        assert acquired
        lock = tmp_path / "state" / "worklink" / "factory-checkouts.lock"
        inode = lock.stat().st_ino
        child = subprocess.run(
            [sys.executable, "-c", script, str(tmp_path)],
            capture_output=True, text=True, check=True, timeout=SUBPROCESS_HANG_GUARD_SECONDS,
        )
        assert json.loads(child.stdout) == [not pruning, False]
        with factory_checkout_interlock(tmp_path / "other", pruning=True) as other:
            assert other
    with factory_checkout_interlock(tmp_path, pruning=True) as acquired:
        assert acquired
        assert lock.stat().st_ino == inode


@pytest.mark.parametrize("unsafe", ["ancestor", "symlink", "directory", "fifo", "hardlink"])
def test_factory_checkout_interlock_fails_closed(tmp_path: Path, unsafe: str) -> None:
    state = tmp_path / "state"
    target = tmp_path / "target"
    target.mkdir()
    if unsafe == "ancestor":
        state.symlink_to(target, target_is_directory=True)
    else:
        directory = state / "worklink"
        directory.mkdir(parents=True)
        lock = directory / "factory-checkouts.lock"
        if unsafe == "symlink":
            lock.symlink_to(target / "lock")
        elif unsafe == "directory":
            lock.mkdir()
        elif unsafe == "fifo":
            os.mkfifo(lock)
        else:
            lock.touch()
            os.link(lock, target / "lock")
    with factory_checkout_interlock(tmp_path, pruning=True) as acquired:
        assert not acquired
    assert not (target / "worklink").exists()


@pytest.mark.parametrize("cancel", [False, True])
def test_factory_run_interlock_refuses_busy_and_releases_on_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cancel: bool,
) -> None:
    calls = []

    async def run_locked(self: WorklinkRunner, issue_id: int, *, autonomous: bool):
        calls.append(issue_id)
        with factory_checkout_interlock(tmp_path, pruning=True) as acquired:
            assert not acquired
        if cancel:
            raise asyncio.CancelledError
        raise RuntimeError("controller failure")

    monkeypatch.setattr(WorklinkRunner, "_run_factory_070_locked", run_locked)
    runner = WorklinkRunner(home=tmp_path, repo=tmp_path)
    with factory_checkout_interlock(tmp_path, pruning=True) as acquired:
        assert acquired
        result = asyncio.run(runner._run_factory_070(700, autonomous=False))
        assert result.status == "refused"
        assert calls == []
    with pytest.raises(asyncio.CancelledError if cancel else RuntimeError):
        asyncio.run(runner._run_factory_070(700, autonomous=False))
    assert calls == [700]
    with factory_checkout_interlock(tmp_path, pruning=True) as acquired:
        assert acquired


def test_factory_run_resource_lock_is_outer_to_claim_and_held_to_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[int] = []

    async def run_locked(self: WorklinkRunner, issue_id: int, *, autonomous: bool):
        calls.append(issue_id)
        with factory_issue_resource_lock(tmp_path, issue_id) as acquired:
            assert acquired is False
        return WorklinkRunResult(issue_id, 1, "failed")

    monkeypatch.setattr(WorklinkRunner, "_run_factory_070_locked", run_locked)
    runner = WorklinkRunner(home=tmp_path, repo=tmp_path)
    with factory_issue_resource_lock(tmp_path, 700) as acquired:
        assert acquired
        result = asyncio.run(runner._run_factory_070(700, autonomous=False))
        assert result.status == "refused"
        assert result.reason == "factory issue resource lock unavailable"
        assert calls == []
    result = asyncio.run(runner._run_factory_070(700, autonomous=False))
    assert result.status == "failed"
    assert calls == [700]
    with factory_issue_resource_lock(tmp_path, 700) as acquired:
        assert acquired


@pytest.mark.parametrize("value", [None, "invalid", "0", "-1"])
def test_factory_timeout_defaults_and_falls_back_to_twelve_hours(
    monkeypatch: pytest.MonkeyPatch, value: str | None
) -> None:
    if value is None:
        monkeypatch.delenv("MIMIR_FACTORY_RUN_TIMEOUT_S", raising=False)
    else:
        monkeypatch.setenv("MIMIR_FACTORY_RUN_TIMEOUT_S", value)
    assert _epic_run_timeout_s() == 43200.0


@pytest.mark.parametrize("value", [None, "invalid", "0", "-1"])
def test_factory_stale_diagnostic_defaults_and_falls_back_to_fifteen_minutes(
    monkeypatch: pytest.MonkeyPatch, value: str | None
) -> None:
    if value is None:
        monkeypatch.delenv("MIMIR_FACTORY_STALE_HEARTBEAT_S", raising=False)
    else:
        monkeypatch.setenv("MIMIR_FACTORY_STALE_HEARTBEAT_S", value)
    assert _epic_stale_heartbeat_s() == 900.0


def test_run_worklink_epic_records_unhandled_failure_at_sync_boundary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    recorded: list[dict[str, object]] = []

    async def fail(self: WorklinkRunner, issue_id: int, *, autonomous: bool = False):
        with factory_checkout_interlock(tmp_path, pruning=True) as checkout_acquired:
            assert checkout_acquired is False
        with factory_issue_resource_lock(tmp_path, issue_id) as resource_acquired:
            assert resource_acquired is False
        raise RuntimeError("factory crashed")

    monkeypatch.setattr(WorklinkRunner, "run_epic", fail)
    monkeypatch.setattr(
        orchestrator,
        "_record_run_failure",
        lambda **fields: recorded.append(fields),
    )

    with pytest.raises(RuntimeError, match="factory crashed"):
        run_worklink_epic(home=tmp_path, repo=tmp_path, issue_id=1395, autonomous=True)

    assert len(recorded) == 1
    assert recorded[0]["home"] == tmp_path
    assert recorded[0]["issue_id"] == 1395
    assert recorded[0]["attempt"] is None
    assert recorded[0]["exit_status"] == 1
    assert recorded[0]["autonomous"] is True
    assert isinstance(recorded[0]["error"], RuntimeError)
    with factory_issue_resource_lock(tmp_path, 1395) as acquired:
        assert acquired


def test_run_worklink_epic_records_interrupt_before_releasing_resource_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    recorded: list[dict[str, object]] = []

    async def interrupt(self: WorklinkRunner, issue_id: int, *, autonomous: bool = False):
        raise KeyboardInterrupt

    def record(**fields: object) -> None:
        with factory_issue_resource_lock(tmp_path, 1395) as acquired:
            assert acquired is False
        recorded.append(fields)

    monkeypatch.setattr(WorklinkRunner, "run_epic", interrupt)
    monkeypatch.setattr(orchestrator, "_record_run_failure", record)
    with pytest.raises(KeyboardInterrupt):
        run_worklink_epic(home=tmp_path, repo=tmp_path, issue_id=1395, autonomous=True)
    assert len(recorded) == 1
    with factory_issue_resource_lock(tmp_path, 1395) as acquired:
        assert acquired


def test_finalize_primary_incident_survives_secondary_transition_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.dispatch_failures import dispatch_failure_state_dir, load_failure_state

    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    _, runner = _orchestrator_runner(repo, worktree)
    config = WorklinkConfig(
        defaults=WorklinkDefaults(allow_autonomous_local_subprocess=True)
    )
    registry = _launching_registry(config)
    registry.register(FakeBackend(status="backend_error"))

    def secondary_failure(self: ChainlinkClaims, *args: object, **kwargs: object) -> None:
        raise RuntimeError("secondary label routing failure")

    monkeypatch.setattr(WorklinkConfig, "load", lambda *_: config)
    monkeypatch.setattr(orchestrator, "BackendRegistry", lambda *_: registry)
    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *_: runner)
    monkeypatch.setattr(ChainlinkClaims, "transition_issue", secondary_failure)

    with pytest.raises(RuntimeError, match="secondary label routing failure"):
        run_worklink(
            home=tmp_path,
            repo=repo,
            issue_id=441,
            backend="fake",
            test_command="echo ok",
            autonomous=True,
        )

    incident = load_failure_state(dispatch_failure_state_dir(tmp_path))["issues"]["441"]
    assert incident["terminal_error"] != "RuntimeError: secondary label routing failure"
    assert incident["attempt"] == 1
    assert incident["preserved_ref"] == "issue/441-a1"
    assert incident["work_path"] == str(worktree)


class FakeCompute:
    name = "fake_compute"

    def __init__(self, *, shared_filesystem: bool = False) -> None:
        self.shared_filesystem = shared_filesystem
        self.specs: list[WorkSpec] = []
        self.cleaned: list[LaunchHandle] = []

    def capabilities(self) -> ComputeCaps:
        return ComputeCaps(self.shared_filesystem, False, True, False)

    async def launch(self, spec: WorkSpec) -> LaunchHandle:
        self.specs.append(spec)
        return LaunchHandle(self.name, f"job-{len(self.specs)}")

    async def wait(self, handle: LaunchHandle, timeout_s: int) -> ComputeResult:
        return ComputeResult(exit_code=0, stdout="ok", stderr="")

    async def logs(self, handle: LaunchHandle) -> str:
        return ""

    async def cancel(self, handle: LaunchHandle) -> None:
        return None

    async def cleanup(self, handle: LaunchHandle) -> None:
        self.cleaned.append(handle)


def _launching_registry(config: WorklinkConfig | None = None) -> BackendRegistry:
    """A registry whose builder compute launches a fake worker.

    Protected admission (``mark_ordinary_launch``/``commit_ordinary_worker``)
    lets an attempt finish and publish only after its worker handoff is
    committed. FakeBackend's spec has no argv, so the real ``local_subprocess``
    substrate refuses to launch it, and a refused launch now waits for
    admission recovery instead of reaching the backend as a ``launch_error``.
    """
    config = config or WorklinkConfig()
    registry = BackendRegistry(replace(config, defaults=replace(config.defaults, compute_backend="fake_compute")))
    registry.register_compute(FakeCompute(shared_filesystem=True))
    return registry


class SlowTestCompute(FakeCompute):
    async def wait(self, handle: LaunchHandle, timeout_s: int) -> ComputeResult:
        await asyncio.sleep(0)
        return ComputeResult(exit_code=0, stdout="tests ok", stderr="")


class FakeBackend:
    name = "fake"

    def __init__(
        self,
        status: str = "success",
        *,
        write_change: bool = True,
        pr_body_section: str | None = None,
    ) -> None:
        self.status = status
        self.write_change = write_change
        self.pr_body_section = pr_body_section
        self.orders: list[WorkOrder] = []

    def capabilities(self) -> Caps:
        return Caps("fake", False, False, False, None)

    def work_spec(
        self,
        order: WorkOrder,
        *,
        attempt: int,
        repo_url: str,
        base_ref: str,
        branch: str,
        test_command: str,
    ) -> WorkSpec:
        return WorkSpec(
            issue_id=order.issue_id,
            attempt=attempt,
            repo_url=repo_url,
            base_ref=base_ref,
            branch=branch,
            prompt=order.prompt,
            rules=order.rules,
            test_command=test_command,
            backend=self.name,
            timeout_s=order.timeout_s,
            env=order.env,
            local_checkout=order.checkout,
            execution=self.capabilities().execution,
        )

    async def interpret(self, order: WorkOrder, result: object) -> RawResult:
        self.orders.append(order)
        if self.write_change:
            (order.checkout / "changed.txt").write_text("hello\n", encoding="utf-8")
        if self.pr_body_section is not None:
            (order.checkout / ".worklink-pr-body.md").write_text(
                self.pr_body_section, encoding="utf-8"
            )
        return RawResult(
            0 if self.status == "success" else 1,
            order.transcript_root / "fake.json",
            self.status,
            None,
        )


@pytest.mark.parametrize("diagnostic", [False, True])
def test_orchestrator_passes_configured_compute_backend_to_tool_backend(
    tmp_path: Path, diagnostic: bool,
) -> None:
    from mimir_cultivate.worklink.evidence import _run_compute_gate_command

    class ComputeWithGate(FakeCompute):
        async def _launch_contained(self, spec: WorkSpec, argv: tuple[str, ...]) -> LaunchHandle:
            self.gate_spec = spec
            assert argv == tuple(spec.local_argv)
            return LaunchHandle(self.name, "gate")

    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    compute = ComputeWithGate(shared_filesystem=True)
    calls: list[Sequence[str] | str] = []

    @with_chainlink_tracker
    def runner(
        args: Sequence[str] | str, **_: object
    ) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        checkout_result = _isolated_checkout_result(args, repo, worktree)
        if checkout_result is not None:
            return checkout_result
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "441"]:
            return cp(args, stdout=ISSUE_JSON)
        if isinstance(args, list) and args[:3] == ["chainlink", "locks", "claim"]:
            return cp(args)
        if isinstance(args, list) and args[:3] == ["chainlink", "locks", "release"]:
            return cp(args)
        if isinstance(args, list) and args[:3] == ["chainlink", "issue", "comment"]:
            return cp(args)
        if isinstance(args, list) and args[:3] == ["chainlink", "issue", "close"]:
            return cp(args)
        if isinstance(args, list) and args[:3] == ["chainlink", "issue", "label"]:
            return cp(args)
        if isinstance(args, list) and args[:3] == ["chainlink", "issue", "unlabel"]:
            return cp(args)
        if isinstance(args, list) and args[:4] == ["git", "-C", str(repo), "config"]:
            return cp(args, stdout="git@github.com:jasoncarreira/mimir.git\n")
        if isinstance(args, list) and args[3:] == [
            "diff", "--cached", "--name-only", "-z", "--diff-filter=ACMRTUXB"
        ]:
            return cp(args, stdout=b"changed.txt\0")
        if isinstance(args, list) and args[3:5] == ["cat-file", "blob"]:
            return cp(args, stdout=b"clean content\n")
        if isinstance(args, list) and args[:4] == ["git", "-C", str(worktree), "diff"]:
            if "--cached" in args and "--quiet" in args:
                return cp(args, returncode=1)
            return cp(args, stdout=" changed.txt\n")
        if isinstance(args, list) and args[:4] == ["git", "-C", str(worktree), "status"]:
            if "-z" in args:
                return cp(args, stdout="?? changed.txt\0" if not any(
                    isinstance(call, list) and "commit" in call for call in calls
                ) else "")
            return cp(args)
        if args == "echo ok":
            return cp(args, stdout="ok\n")
        if isinstance(args, list) and args[:3] == ["gh", "pr", "create"]:
            return cp(args, stdout="https://github.com/jasoncarreira/mimir/pull/999\n")
        return cp(args)

    class ComputeAwareBackend(FakeBackend):
        def work_spec(
            self,
            order: WorkOrder,
            *,
            attempt: int,
            repo_url: str,
            base_ref: str,
            branch: str,
            test_command: str,
        ) -> WorkSpec:
            return WorkSpec(
                issue_id=order.issue_id,
                attempt=attempt,
                repo_url=repo_url,
                base_ref=base_ref,
                branch=branch,
                prompt=order.prompt,
                rules=order.rules,
                test_command=test_command,
                backend=self.name,
                timeout_s=order.timeout_s,
                env=order.env,
                backend_config={"bin": "fake-tool", "args": []},
                local_checkout=order.checkout,
            )

        async def interpret(self, order: WorkOrder, result: object) -> RawResult:
            self.orders.append(order)
            assert isinstance(result, ComputeResult)
            (order.checkout / "changed.txt").write_text(result.stdout + "\n", encoding="utf-8")
            return RawResult(result.exit_code, order.transcript_root / "fake.json", "success", None)


    backend = ComputeAwareBackend(status="success")
    registry = BackendRegistry(WorklinkConfig(defaults=WorklinkDefaults(compute_backend="fake_compute")))
    registry.register(backend)
    registry.register_compute(compute)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "completed", (result.reason, calls)
    assert compute.specs
    assert compute.specs[0].issue_id == 441
    assert compute.specs[0].attempt == 1
    assert compute.specs[0].branch == "issue/441-a1"
    assert compute.specs[0].repo_url == "git@github.com:jasoncarreira/mimir.git"
    assert compute.specs[0].base_ref == "main"
    assert compute.specs[0].test_command == "echo ok"
    assert compute.specs[0].local_checkout == worktree
    assert compute.specs[0].env["MIMIR_HOME"] == str(tmp_path)
    # Inspect the actual orchestrator launch, not a WorkSpec constructed with
    # credit already enabled: removing its production on-switch must fail here.
    assert len(compute.specs) == 1
    builder_spec = compute.specs[0]
    assert builder_spec.builder_lease_credit is True
    assert compute.cleaned == [LaunchHandle("fake_compute", "job-1")]

    # Feed that same enabled builder spec through the production gate-spec
    # constructor. Gates and diagnostic commands must explicitly clear credit,
    # rather than accidentally inheriting it from the originating builder.
    gate_result = asyncio.run(_run_compute_gate_command(
        "echo ok", checkout=worktree, work_spec=builder_spec,
        compute=compute, diagnostic=diagnostic,
    ))
    assert gate_result.exit_code == 0
    assert compute.gate_spec.builder_lease_credit is False
    assert compute.gate_spec.local_argv == ("/bin/sh", "-c", "echo ok")
    assert compute.cleaned[-1] == LaunchHandle("fake_compute", "gate")


def test_stuck_cancellation_stops_heartbeat_and_releases_claim(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    import mimir_cultivate.worklink.worker_exec as worker_exec

    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    repo.mkdir()
    heartbeat_task: asyncio.Task[None] | None = None
    heartbeat_started = asyncio.Event()
    releases: list[int] = []
    transitions: list[dict[str, object]] = []
    claim = ClaimRecord(441, 1, "agent", datetime.now(UTC))

    class StuckCompute(FakeCompute):
        async def wait(self, handle: LaunchHandle, timeout_s: int) -> ComputeResult:
            await heartbeat_started.wait()
            await asyncio.to_thread(worker_exec._terminate_process_group_pid, 4321, 0)
            raise AssertionError("unreapable cancellation unexpectedly converged")

    compute_backend = StuckCompute(shared_filesystem=True)
    registry = BackendRegistry(
        WorklinkConfig(defaults=WorklinkDefaults(compute_backend="fake_compute"))
    )
    registry.register(FakeBackend())
    registry.register_compute(compute_backend)

    # The claim goes through the tracker: protected admission binds the
    # reservation identity Chainlink reports, which a stubbed claim never makes.
    @with_chainlink_tracker
    def runner(
        args: Sequence[str] | str, **_kwargs: object
    ) -> subprocess.CompletedProcess[str]:
        checkout_result = _isolated_checkout_result(args, repo, worktree)
        if checkout_result is not None:
            return checkout_result
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "441"]:
            return cp(args, stdout=ISSUE_JSON)
        if isinstance(args, list) and args[:4] == ["git", "-C", str(repo), "config"]:
            return cp(args, stdout="git@github.com:jasoncarreira/mimir.git\n")
        return cp(args)

    def heartbeat_issue(self, record: ClaimRecord) -> ClaimRecord:
        nonlocal heartbeat_task
        heartbeat_task = asyncio.current_task()
        heartbeat_started.set()
        return record

    monkeypatch.setattr(orchestrator.ChainlinkClaims, "heartbeat_issue", heartbeat_issue)
    monkeypatch.setattr(
        orchestrator.ChainlinkClaims,
        "release_issue",
        lambda self, issue_id: (releases.append(issue_id) or True),
    )
    monkeypatch.setattr(
        orchestrator.ChainlinkClaims,
        "transition_issue",
        lambda self, *args, **kwargs: transitions.append(kwargs),
    )
    monkeypatch.setattr(
        worker_exec, "_wait_process_group", lambda _process_group, _deadline: False
    )
    monkeypatch.setattr(
        worker_exec, "_process_group_has_live_members", lambda _process_group: True
    )
    monkeypatch.setattr(worker_exec.os, "killpg", lambda *_args: None)

    async def exercise() -> object:
        result = await WorklinkRunner(
            home=tmp_path,
            repo=repo,
            runner=runner,
            registry=registry,
            agent_id="agent",
        ).run(441, backend_name="fake", test_command="echo ok")
        assert heartbeat_task is not None
        assert heartbeat_task.done()
        assert heartbeat_task.cancelled()
        return result

    result = asyncio.run(exercise())

    assert result.status == "failed"
    assert result.reason and "still has live members after SIGKILL" in result.reason
    assert releases == [claim.issue_id]
    assert transitions[-1]["status"] == "failed"
    assert compute_backend.cleaned == [LaunchHandle("fake_compute", "job-1")]


def cp(
    args: Sequence[str] | str,
    returncode: int = 0,
    stdout: str | bytes = "",
    stderr: str | bytes = "",
) -> subprocess.CompletedProcess:
    if (isinstance(args, list) and args[:2] == ["git", "-C"]
            and args[3:] == ["ls-files", "-z"] and returncode == 0):
        # A successful fake Git listing also supplies inspectable base metadata.
        (Path(args[2]) / ".git").mkdir(parents=True, exist_ok=True)
    return subprocess.CompletedProcess(args, returncode, stdout=stdout, stderr=stderr)


_FAKE_CHECKOUT_BASE = "b" * 40
_FAKE_CHECKOUT_HEAD = "a" * 40
_FAKE_CHECKOUT_BLOB = "d" * 40


def _fake_clean_history(*args):
    if args == ("rev-parse", "--is-shallow-repository"):
        return b"false\n"
    if "rev-list" in args:
        oid = _FAKE_CHECKOUT_BLOB if "--objects" in args else args[args.index("rev-list") + 1]
        return f"{oid}\n".encode()
    if args[:2] == ("cat-file", "commit"):
        return f"tree {'e' * 40}\nparent {_FAKE_CHECKOUT_BASE}\n\nWorklink test commit\n".encode()
    if args[0] == "diff-tree":
        return f":000000 100644 {'0' * 40} {_FAKE_CHECKOUT_BLOB} A\0changed.txt\0".encode()
    assert args[:2] == ("cat-file", "blob"), args
    return b"clean content\n"


def _isolated_checkout_result(
    args: Sequence[str] | str, repo: Path, checkout: Path
) -> subprocess.CompletedProcess[str] | None:
    # The checkout factory requires a real, owner-verifiable base directory even
    # though this helper mocks all of its Git contents and clone operations.
    repo.mkdir(parents=True, exist_ok=True)
    if not isinstance(args, list):
        return None
    if args[:4] == ["git", "clone", "--local", "--quiet"]:
        checkout.mkdir(parents=True, exist_ok=True)
        (checkout / ".git" / "objects" / "info").mkdir(parents=True)
        return cp(args)
    if args[:5] == ["git", "-C", str(repo), "rev-parse", "--verify"]:
        return cp(args, stdout=f"{_FAKE_CHECKOUT_BASE}\n")
    if args == ["git", "-C", str(checkout), "rev-parse", "--verify", "HEAD^{commit}"]:
        return cp(args, stdout=f"{_FAKE_CHECKOUT_HEAD}\n")
    if args[:4] == ["git", "-C", str(checkout), "--no-replace-objects"]:
        return cp(args, stdout=_fake_clean_history(*args[4:]))
    if args in (
        ["git", "-C", str(repo), "remote", "get-url", "--push", "origin"],
        ["git", "-C", str(checkout), "remote", "get-url", "--push", "origin"],
    ):
        return cp(args, stdout="git@github.com:jasoncarreira/mimir.git\n")
    if args == ["git", "-C", str(checkout), "rev-parse", "--show-toplevel"]:
        return cp(args, stdout=f"{checkout}\n")
    if args == ["git", "-C", str(checkout), "rev-parse", "--absolute-git-dir"]:
        return cp(args, stdout=f"{checkout / '.git'}\n")
    return None


# The tracker identity Chainlink records on the locks it grants (configured by
# the autouse fixture). It equals Worklink's default claim owner, so claim
# comments keep their historical agent id.
TRACKER_LOCK_CLAIMANT = "mimir-worklink"


class TrackerLocks:
    """Chainlink's lock table, as ``chainlink locks list --json`` reports it.

    Real Chainlink names the claimant and acquisition time of every held lock,
    and ordinary admission binds its reservation to that identity before any
    lifecycle write (``claim_lock_identity``). Each acquisition gets a fresh
    ``claimed_at``, so a replacement reservation is distinguishable.
    """

    def __init__(self, claimant: str = TRACKER_LOCK_CLAIMANT) -> None:
        self.claimant = claimant
        self.table: dict[str, dict[str, Any]] = {}
        self.acquisitions = 0

    def acquire(self, issue: str | int) -> None:
        self.acquisitions += 1
        self.table[str(issue)] = {
            "issue_id": int(issue),
            "agent_id": self.claimant,
            "claimed_at": f"2026-01-01T00:00:00.{self.acquisitions:06d}+00:00",
        }

    def release(self, issue: str | int) -> None:
        self.table.pop(str(issue), None)

    def listing(self, args: Sequence[str]) -> subprocess.CompletedProcess:
        return cp(args, stdout=json.dumps({"locks": self.table}))


def _show_posted_comments(
    result: subprocess.CompletedProcess, posted: Sequence[str],
) -> subprocess.CompletedProcess:
    """Add comments the tracker accepted to an ``issue show --json`` reply.

    A comment the reply already carries is not repeated.
    """
    try:
        issue = json.loads(result.stdout)
    except (TypeError, ValueError):
        return result
    if not isinstance(issue, dict) or not isinstance(issue.get("comments", []), list):
        return result
    shown = issue.get("comments", [])
    texts = {
        item if isinstance(item, str) else item.get("content") or item.get("body")
        for item in shown if isinstance(item, (str, dict))
    }
    missing = [text for text in posted if text not in texts]
    if not missing:
        return result
    issue["comments"] = [*shown, *missing]
    return cp(result.args, stdout=json.dumps(issue), stderr=result.stderr)


def with_chainlink_tracker(runner: Any, locks: TrackerLocks | None = None) -> Any:
    """Give a fake runner what real Chainlink reports back, without changing its answers.

    Ordinary admission re-reads the tracker before launch: the acquired lock's
    identity (``locks list --json``) and the claim comment it posted
    (``issue show --json``). The fake still receives every call first, so its
    recorded calls and any failure it injects are unchanged. A successful
    claim, steal or release it acknowledges is mirrored in a lock table that
    answers a listing the fake does not model itself (an empty successful
    reply), and a comment it accepts appears in its later ``issue show``
    replies.
    """
    table = locks if locks is not None else TrackerLocks()
    comments: dict[str, list[str]] = {}

    def run(args: Any, *rest: Any, **kwargs: Any) -> subprocess.CompletedProcess:
        result = runner(args, *rest, **kwargs)
        if not (isinstance(args, list) and len(args) >= 3) or result.returncode != 0:
            return result
        if args[1:3] == ["issue", "comment"] and len(args) >= 5:
            comments.setdefault(args[3], []).append(args[-1])
            return result
        if args[1:3] == ["issue", "show"] and len(args) >= 4:
            return _show_posted_comments(result, comments.get(args[3], []))
        if args[1] != "locks":
            return result
        verb = args[2]
        if verb == "list":
            return result if (result.stdout or "").strip() else table.listing(args)
        if len(args) < 4:
            return result
        reply = f"{result.stdout or ''}{result.stderr or ''}".lower()
        if verb == "steal" or (verb == "claim" and not ("already hold" in reply and args[3] in table.table)):
            table.acquire(args[3])
        elif verb == "release":
            table.release(args[3])
        return result

    run.locks = table  # type: ignore[attr-defined]
    run.comments = comments  # type: ignore[attr-defined]
    return run


ISSUE_JSON = '''{
  "id": 441,
  "title": "worklink slice",
  "description": "Acceptance criteria:\\n- [ ] do it\\n- [ ] echo ok\\n\\nReview criteria:\\n- reviewer checks it\\n\\nWorklink notes:\\n- Scope: test fixture\\n- Out of scope: unrelated work\\n- Suggested test command: echo ok",
  "labels": ["worklink", "worklink:ready"],
  "parent_id": 380,
  "comments": []
}'''


def test_work_item_json_is_stable_safe_and_preserves_untrusted_body() -> None:
    body = 'path\\to\\file\n"breakout": true\nclosing brace: }'
    issue = IssueContext(1339, "Emit a work item", body, {"worklink:ready"})

    first = render_work_item(issue)
    second = render_work_item(issue)

    assert first == second
    assert not first.endswith("\n")
    assert json.loads(first) == {
        "run_id": "chainlink-1339",
        "title": "Emit a work item",
        "body": body,
    }
    assert re.fullmatch(r"[a-z0-9](?:[a-z0-9._-]*[a-z0-9])?", json.loads(first)["run_id"])


def test_read_work_item_only_reads_chainlink_and_is_byte_identical() -> None:
    calls: list[Sequence[str] | str] = []

    def runner(args: Sequence[str] | str) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        return cp(args, stdout=ISSUE_JSON)

    first = read_work_item(441, runner=runner)
    second = read_work_item(441, runner=runner)

    assert first == second
    assert calls == [
        ["chainlink", "issue", "show", "441", "--json"],
        ["chainlink", "issue", "show", "441", "--json"],
    ]


@pytest.mark.parametrize(
    "issue",
    [
        IssueContext(0, "title", "", set()),
        IssueContext(1, "   ", "", set()),
    ],
)
def test_work_item_rejects_invalid_required_fields(issue: IssueContext) -> None:
    with pytest.raises(WorklinkError):
        render_work_item(issue)


def test_read_work_item_missing_issue_fails_without_payload() -> None:
    def runner(args: Sequence[str] | str) -> subprocess.CompletedProcess[str]:
        return cp(args, returncode=1, stderr="issue not found")

    with pytest.raises(WorklinkError, match="issue not found"):
        read_work_item(999, runner=runner)


def test_malformed_epic_work_item_fails_before_claim_or_sandbox(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    repo = tmp_path / "repo"
    calls: list[Sequence[str] | str] = []
    epic_json = ISSUE_JSON.replace('"id": 441', '"id": 700').replace(
        '"labels": ["worklink", "worklink:ready"]',
        '"labels": ["worklink", "worklink:ready", "worklink:epic"]',
    )

    def runner(args: Sequence[str] | str, **_: object) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "700"]:
            return cp(args, stdout=epic_json)
        if isinstance(args, list) and args[:4] == ["git", "-C", str(repo), "config"]:
            return cp(args, stdout="git@github.com:owner/repo.git\n")
        return cp(args)

    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *_: runner)

    monkeypatch.setattr(FeatureFactoryBackend, "admit", lambda self: Path(self.entrypoint))
    monkeypatch.setattr(orchestrator, "render_work_item", lambda issue: '{"run_id":7}')

    with pytest.raises(WorklinkError, match="invalid run_id"):
        asyncio.run(WorklinkRunner(home=tmp_path, repo=repo, runner=runner).run_epic(700))

    assert not any(
        isinstance(call, list) and call[:3] == ["chainlink", "locks", "claim"]
        for call in calls
    )
    assert not (tmp_path / "state" / "worklink" / "factory-runs").exists()
    assert not (repo.parent / ".worklink").exists()


def test_factory_launch_binding_rejects_argv_controller_disagreement(tmp_path: Path) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    spec = WorkSpec(
        issue_id=700,
        attempt=1,
        repo_url="https://github.com/owner/repo.git",
        base_ref="main",
        branch="feature/chainlink-700",
        prompt="",
        rules=None,
        test_command="pytest",
        backend="feature_factory",
        timeout_s=30,
        backend_config={"run_id": "chainlink-700"},
        local_checkout=tmp_path,
        local_argv=("opencode", "run", " --autonomous chainlink-701"),
    )

    with pytest.raises(WorklinkError, match="does not match the supervised run_id"):
        orchestrator._require_factory_launch_binding(spec, "chainlink-700", "mimir-carreira")


def test_factory_launch_binding_requires_the_resolved_publishing_identity(
    tmp_path: Path,
) -> None:
    """A launch that lost the publishing identity must refuse, not publish.

    The factory child compares its declared identity against ``gh api /user`` at
    Gate 1. If the variable is dropped between the controller and the child, the
    driver silently falls back to the sandbox's ``.factory.json`` and parks naming
    the FILE's identity -- which reads as a misconfiguration rather than a stripped
    variable, and sent one investigation the wrong way already.
    """
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.backends.feature_factory import FACTORY_PUBLISHING_IDENTITY_ENV
    from mimir_cultivate.worklink.backends.base import SessionRequest

    def _spec(env: dict[str, str]) -> WorkSpec:
        return WorkSpec(
            issue_id=700,
            attempt=1,
            repo_url="https://github.com/owner/repo.git",
            base_ref="main",
            branch="feature/chainlink-700",
            prompt="",
            rules=None,
            test_command="pytest",
            backend="feature_factory",
            timeout_s=30,
            env=env,
            backend_config={"run_id": "chainlink-700", "publishing_identity": env.get(FACTORY_PUBLISHING_IDENTITY_ENV)},
            local_checkout=tmp_path,
            session_request=SessionRequest("epic", {"providerID": "openai", "id": "test"},
                                           "--autonomous --max-retries 5 chainlink-700"),
        )

    with pytest.raises(WorklinkError, match="publishing identity"):
        orchestrator._require_factory_launch_binding(_spec({}), "chainlink-700", "mimir-carreira")

    # A stale or mismatched value is refused too -- publishing as the wrong account
    # is the failure this guard exists to prevent.
    with pytest.raises(WorklinkError, match="publishing identity"):
        orchestrator._require_factory_launch_binding(
            _spec({FACTORY_PUBLISHING_IDENTITY_ENV: "jasoncarreira"}),
            "chainlink-700",
            "mimir-carreira",
        )

    orchestrator._require_factory_launch_binding(
        _spec({FACTORY_PUBLISHING_IDENTITY_ENV: "mimir-carreira"}),
        "chainlink-700",
        "mimir-carreira",
    )


def test_preclaim_registry_crash_emits_scrubbed_failure_event(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    _reset_logger_for_tests()
    events = tmp_path / "logs" / "events.jsonl"
    logger = init_logger(events, session_id="test-worklink")

    def runner(args: Sequence[str] | str, **_: object) -> subprocess.CompletedProcess[str]:
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "441"]:
            return cp(args, stdout=ISSUE_JSON)
        return cp(args)

    class CrashingRegistry:
        def __init__(self, _config: WorklinkConfig) -> None:
            raise ValueError("unknown Worklink backend config: codex password=hunter2")

    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *_: runner)
    monkeypatch.setattr(orchestrator, "BackendRegistry", CrashingRegistry)

    with pytest.raises(ValueError, match="unknown Worklink backend config"):
        run_worklink(home=tmp_path, repo=tmp_path, issue_id=441, autonomous=True)

    logger.flush_sync()
    records = [json.loads(line) for line in events.read_text(encoding="utf-8").splitlines()]
    failure = next(record for record in records if record["type"] == "worklink_run_failed")
    assert failure["issue_id"] == 441
    assert failure["attempt"] is None
    assert failure["attempt_consumed"] is False
    assert failure["exit_status"] == 1
    assert failure["terminal_error"] == (
        "ValueError: unknown Worklink backend config: codex password=[REDACTED]"
    )
    assert "hunter2" not in events.read_text(encoding="utf-8")
    _reset_logger_for_tests()


def test_run_failure_records_descriptive_message_for_bare_timeout(tmp_path: Path) -> None:
    from mimir_cultivate.worklink.dispatch_failures import (
        dispatch_failure_state_dir,
        load_failure_state,
    )
    from mimir_cultivate.worklink.orchestrator import _record_run_failure

    _record_run_failure(
        home=tmp_path, issue_id=441, attempt=1, error=TimeoutError(),
        exit_status=124, autonomous=True,
    )

    incident = load_failure_state(dispatch_failure_state_dir(tmp_path))["issues"]["441"]
    assert incident["active"] is True
    assert incident["terminal_error"] == "TimeoutError: Worklink operation exceeded its deadline"


def test_preclaim_multiline_git_contention_does_not_persist_backoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.dispatch_failures import load_failure_state

    state_dir = tmp_path / "state" / "pollers" / "worklink-ready-queue"
    ambient_state_dir = tmp_path / "ambient-state"

    async def contended_preclaim(self: WorklinkRunner, issue_id: int, **_: object):
        raise RuntimeError(
            "fatal: Unable to create '/repo/.git/index.lock': File exists.\n"
            "Another git process seems to be running in this repository."
        )

    monkeypatch.setenv("STATE_DIR", str(ambient_state_dir))
    monkeypatch.setattr(WorklinkRunner, "run", contended_preclaim)

    with pytest.raises(RuntimeError, match="Unable to create"):
        run_worklink(home=tmp_path, repo=tmp_path, issue_id=441, autonomous=True)

    assert load_failure_state(state_dir)["issues"] == {}
    assert not ambient_state_dir.exists()


def test_postclaim_failure_emits_same_failure_event(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.dispatch_failures import load_failure_state

    _reset_logger_for_tests()
    events = tmp_path / "logs" / "events.jsonl"
    state_dir = tmp_path / "state" / "pollers" / "worklink-ready-queue"
    ambient_state_dir = tmp_path / "ambient-state"
    logger = init_logger(events, session_id="test-worklink")

    async def failed_after_claim(self: WorklinkRunner, issue_id: int, **_: object):
        return orchestrator.WorklinkRunResult(
            issue_id,
            2,
            "failed",
            reason="backend exploded api_key=super-secret",
            checkout=tmp_path / "retained-checkout",
            branch="issue/441-a2",
            preserved_ref="origin/feature/chainlink-441",
        )

    monkeypatch.setattr(WorklinkRunner, "run", failed_after_claim)
    monkeypatch.setenv("STATE_DIR", str(ambient_state_dir))
    result = run_worklink(home=tmp_path, repo=tmp_path, issue_id=441, autonomous=True)

    assert result.status == "failed"
    logger.flush_sync()
    records = [json.loads(line) for line in events.read_text(encoding="utf-8").splitlines()]
    failure = next(record for record in records if record["type"] == "worklink_run_failed")
    assert failure["attempt"] == 2
    assert failure["attempt_consumed"] is True
    assert failure["terminal_error"] == "backend exploded api_key=[REDACTED]"
    entry = load_failure_state(state_dir)["issues"]["441"]
    assert entry["attempt"] == 2
    assert entry["terminal_error"] == "backend exploded api_key=[REDACTED]"
    assert entry["preserved_ref"] == "origin/feature/chainlink-441"
    assert entry["work_path"] == str(tmp_path / "retained-checkout")
    from mimir_cultivate.worklink.dispatch_failures import pending_failure_alerts

    _, alerts = pending_failure_alerts(state_dir)
    assert alerts[0]["preserved_ref"] == "origin/feature/chainlink-441"
    assert not ambient_state_dir.exists()
    _reset_logger_for_tests()


def test_preclaim_failure_does_not_trigger_ready_scan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Termination guard: a no-slot preclaim failure must not redispatch itself."""
    import mimir.poller_triggers as poller_triggers
    import mimir_cultivate.worklink.orchestrator as orchestrator

    async def preclaim_failure(self: WorklinkRunner, issue_id: int, **_: object):
        return orchestrator.WorklinkRunResult(issue_id, None, "failed", reason="bad config")

    signals: list[str] = []
    monkeypatch.setattr(WorklinkRunner, "run", preclaim_failure)
    monkeypatch.setattr(
        poller_triggers,
        "notify_poller",
        lambda home, poller, *, reason: signals.append(reason) or True,
    )

    result = run_worklink(home=tmp_path, repo=tmp_path, issue_id=441, autonomous=True)

    assert result.status == "failed"
    assert signals == []


def test_non_autonomous_failure_does_not_persist_dispatch_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    async def failed_after_claim(self: WorklinkRunner, issue_id: int, **_: object):
        return orchestrator.WorklinkRunResult(issue_id, 2, "failed", reason="backend exploded")

    monkeypatch.setattr(WorklinkRunner, "run", failed_after_claim)
    monkeypatch.setenv("STATE_DIR", str(tmp_path / "ambient-state"))

    result = run_worklink(home=tmp_path, repo=tmp_path, issue_id=441, autonomous=False)

    assert result.status == "failed"
    assert not (tmp_path / "state" / "pollers" / "worklink-ready-queue").exists()
    assert not (tmp_path / "ambient-state").exists()


def test_manual_success_clears_autonomous_failure_ledger(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.dispatch_failures import load_failure_state, record_failure

    state_dir = tmp_path / "state" / "pollers" / "worklink-ready-queue"
    record_failure(
        state_dir,
        issue_id=441,
        attempt=None,
        exit_status=1,
        error="ValueError: persistent config failure",
        log_path=None,
    )

    async def successful_manual_run(self: WorklinkRunner, issue_id: int, **_: object):
        return orchestrator.WorklinkRunResult(issue_id, 2, "completed")

    monkeypatch.setenv("STATE_DIR", str(tmp_path / "ambient-state"))
    monkeypatch.setattr(WorklinkRunner, "run", successful_manual_run)

    result = run_worklink(home=tmp_path, repo=tmp_path, issue_id=441, autonomous=False)

    assert result.status == "completed"
    assert load_failure_state(state_dir)["issues"]["441"]["active"] is False
    assert not (tmp_path / "ambient-state").exists()


@pytest.mark.parametrize("epic", [False, True], ids=["leaf", "factory"])
@pytest.mark.parametrize(
    ("reason", "status"),
    [
        ("duplicate_run_live", "refused"),
        ("claim_contention_exhausted", "refused"),
        ("lifecycle_state_incompatible", "refused"),
        ("review_ready_evidence_exists", "refused"),
        ("publication_intent_exists", "refused"),
        ("concurrency cap reached (1/1 active claims)", "refused"),
        ("concurrency cap reached (4/3 active claims)", "refused"),
        ("lock service unavailable", "failed"),
        ("claim guard failed", "failed"),
        (None, "failed"),
    ],
)
def test_claim_refusal_dispatch_failure_accounting(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    epic: bool,
    reason: str | None,
    status: str,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.dispatch_failures import (
        dispatch_failure_state_dir,
        load_failure_state,
        pending_failure_alerts,
    )

    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    issue = json.loads(ISSUE_JSON)
    if epic:
        issue["labels"].append("worklink:epic")
        repo.mkdir(parents=True, exist_ok=True)
        (repo / ".factory.json").write_text(json.dumps({
            "resolve": 'printf %s "$MIMIR_WORK_ITEM_JSON"', "verify": "true",
        }))
    calls, runner = _orchestrator_runner(repo, worktree, issue_json=json.dumps(issue))
    config = WorklinkConfig(
        defaults=WorklinkDefaults(allow_autonomous_local_subprocess=True)
    )
    registry = BackendRegistry(config)
    backend = FakeBackend()
    registry.register(backend)
    claim_calls: list[int] = []
    events: list[tuple[str, dict[str, object]]] = []

    def refuse_claim(self: ChainlinkClaims, issue_id: int, *args: object, **kwargs: object):
        claim_calls.append(issue_id)
        return ClaimResult(False, reason=reason)

    monkeypatch.setattr(WorklinkConfig, "load", lambda *_: config)
    monkeypatch.setattr(orchestrator, "BackendRegistry", lambda *_: registry)
    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *_: runner)
    monkeypatch.setattr(FeatureFactoryBackend, "admit", lambda self: Path(self.entrypoint))
    monkeypatch.setattr(ChainlinkClaims, "claim_issue", refuse_claim)
    monkeypatch.setattr(
        orchestrator, "_log_event", lambda name, **fields: events.append((name, fields))
    )
    state_dir = dispatch_failure_state_dir(tmp_path)
    for consecutive in (1, 2, 3):
        if epic:
            result = run_worklink_epic(home=tmp_path, repo=repo, issue_id=441, autonomous=True)
        else:
            result = run_worklink(
                home=tmp_path, repo=repo, issue_id=441, backend="fake", autonomous=True
            )
        expected_status = status if consecutive == 1 or status == "refused" else "refused"
        assert result.status == expected_status
        if expected_status == "failed" or status == "refused":
            assert result.reason == (reason or "claim_failed")
        else:
            assert "unresolved Worklink incident" in (result.reason or "")
        assert result.attempt is None
        assert claim_calls == [441] * (consecutive if status == "refused" else 1)
        issues = load_failure_state(state_dir)["issues"]
        if status == "refused":
            assert issues == {}
            assert pending_failure_alerts(state_dir) == (set(), [])
            assert not any(name == "worklink_run_failed" for name, _ in events)
        else:
            entry = issues["441"]
            assert entry["active"] is True
            assert entry["consecutive"] == 1
            assert entry["attempt"] is None
            assert entry["attempt_consumed"] is False
            assert entry["terminal_error"] == (reason or "claim_failed")
            backed_off, alerts = pending_failure_alerts(
                state_dir, now=datetime.fromisoformat(entry["failed_at"])
            )
            assert backed_off == {441}
            assert len(alerts) == 1
            assert alerts[0]["issue_id"] == 441
            assert "signal" not in alerts[0]
            assert alerts[0]["prompt"].startswith("Worklink incident for issue 441")
            assert alerts[0]["delivery_key"].startswith("worklink-run-failure:441:")
            assert alerts[0]["terminal_error"] == entry["terminal_error"]
            assert sum(name == "worklink_run_failed" for name, _ in events) == 1

    assert backend.orders == []
    assert not worktree.exists()
    assert load_run_state(tmp_path, 441) is None
    assert not (tmp_path / "state" / "worklink" / "factory-runs").exists()
    assert not any(
        isinstance(call, list) and call[:3] == ["chainlink", "issue", "comment"]
        for call in calls
    )


@pytest.fixture
def claim_contention_rig(tmp_path, monkeypatch):
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink import dispatch_failures

    now = [datetime(2026, 12, 3, 16, 20, tzinfo=UTC)]

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now[0]

    monkeypatch.setattr(dispatch_failures, "datetime", Clock)
    repo = tmp_path / "repo"
    worktree = tmp_path / ".worklink" / "repo" / "441-1"
    calls, base_runner = _orchestrator_runner(repo, worktree, track_claims=True)
    config = WorklinkConfig(defaults=WorklinkDefaults(allow_autonomous_local_subprocess=True))
    registry = _launching_registry(config)
    backend = FakeBackend()
    registry.register(backend)
    contention = {"operation": ["locks", "claim"]}
    claim_commands = []
    events = []

    class ContendedClaims(ChainlinkClaims):
        def __init__(self, **kwargs):
            original = kwargs.pop("runner")

            def runner(args):
                claim_commands.append(list(args))
                if list(args[1:3]) == contention["operation"]:
                    return cp(
                        args, returncode=128,
                        stderr="fatal: Another git process seems to be running in this repository.",
                    )
                return original(args)

            super().__init__(
                **kwargs, runner=runner, contention_max_attempts=2,
                sleeper=lambda _: None, clock=lambda: now[0],
            )

    monkeypatch.setattr(orchestrator, "ChainlinkClaims", ContendedClaims)
    monkeypatch.setattr(WorklinkConfig, "load", lambda *_: config)
    monkeypatch.setattr(orchestrator, "BackendRegistry", lambda *_: registry)
    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *_: base_runner)
    monkeypatch.setattr(orchestrator, "_log_event", lambda name, **kw: events.append((name, kw)))

    def run():
        return run_worklink(
            home=tmp_path, repo=repo, issue_id=441, backend="fake",
            autonomous=True, test_command="echo ok",
        )

    return SimpleNamespace(
        run=run, now=now, contention=contention, calls=calls,
        commands=claim_commands, events=events, backend=backend, worktree=worktree,
        state_dir=dispatch_failures.dispatch_failure_state_dir(tmp_path),
    )


@pytest.mark.parametrize("operation", [["locks", "claim"], ["issue", "show"]])
def test_claim_contention_deferred_then_next_tick_claims(
    tmp_path, claim_contention_rig, operation,
):
    from mimir_cultivate.worklink.dispatch_failures import (
        autonomous_dispatch_block_reason, load_failure_state, pending_failure_alerts,
    )

    rig = claim_contention_rig
    rig.contention["operation"] = operation
    result = rig.run()
    assert result.status == "refused" and result.reason == "claim_contention_deferred"
    assert result.attempt is None
    assert load_failure_state(rig.state_dir)["issues"] == {}
    assert pending_failure_alerts(rig.state_dir, now=rig.now[0]) == ({441}, [])
    assert autonomous_dispatch_block_reason(rig.state_dir, 441, now=rig.now[0])
    assert load_run_state(tmp_path, 441) is None
    assert not rig.worktree.exists()
    assert rig.backend.orders == []
    assert not any(command[1:3] in (
        ["issue", "label"], ["issue", "unlabel"], ["issue", "comment"],
    ) for command in rig.commands)
    assert any(name == "claim_contention_deferred" for name, _ in rig.events)
    command_count = len(rig.commands)
    assert rig.run().status == "refused"  # No hot loop during backoff.
    assert len(rig.commands) == command_count

    rig.now[0] += timedelta(minutes=1)
    rig.contention["operation"] = None
    assert pending_failure_alerts(rig.state_dir, now=rig.now[0]) == (set(), [])
    assert autonomous_dispatch_block_reason(rig.state_dir, 441, now=rig.now[0]) is None
    result = rig.run()
    assert result.status == "completed" and result.attempt == 1
    assert any(name == "worklink_claimed" for name, _ in rig.events)
    assert load_failure_state(rig.state_dir)["claim_contention_backoffs"] == {}
    assert load_failure_state(rig.state_dir)["issues"] == {}


@pytest.mark.parametrize("holder", [None, "chainlink-claim.lock held by PID 12345"])
def test_persistent_claim_contention_warns_then_escalates(claim_contention_rig, monkeypatch, holder):
    from mimir_cultivate.worklink.dispatch_failures import (
        CLAIM_CONTENTION_WARNING_AFTER, MAX_CONSECUTIVE_CLAIM_DEFERRALS,
        autonomous_dispatch_block_reason, load_failure_state, pending_failure_alerts,
    )

    rig = claim_contention_rig
    monkeypatch.setattr(
        ChainlinkClaims, "_contention_lock_holder",
        staticmethod(lambda _: holder),
    )
    for count in range(1, MAX_CONSECUTIVE_CLAIM_DEFERRALS + 1):
        result = rig.run()
        warnings = [kw for name, kw in rig.events if name == "claim_contention_warning"]
        assert bool(warnings) == (count >= CLAIM_CONTENTION_WARNING_AFTER)
        state = load_failure_state(rig.state_dir)
        assert state["claim_contention_backoffs"]["441"]["consecutive"] == count
        if count < MAX_CONSECUTIVE_CLAIM_DEFERRALS:
            assert result.status == "refused"
            assert state["issues"] == {}
            assert pending_failure_alerts(rig.state_dir, now=rig.now[0]) == ({441}, [])
        else:
            assert result.status == "failed"
            entry = state["issues"]["441"]
            assert entry["active"] and entry["failure_kind"] == "operator_required"
            assert entry["attempt_consumed"] is False
            assert (holder or "stuck lock holder could not be identified") in entry["terminal_error"]
            assert len(pending_failure_alerts(rig.state_dir, now=rig.now[0])[1]) == 1
        rig.now[0] += timedelta(minutes=1)
    assert "unresolved Worklink incident" in autonomous_dispatch_block_reason(
        rig.state_dir, 441, now=rig.now[0],
    )


def test_claim_finalization_contention_keeps_operator_incident(claim_contention_rig):
    from mimir_cultivate.worklink.dispatch_failures import load_failure_state

    rig = claim_contention_rig
    rig.contention["operation"] = ["issue", "label"]
    with pytest.raises(RuntimeError, match="chainlink contention exhausted"):
        rig.run()
    state = load_failure_state(rig.state_dir)
    assert state["issues"]["441"]["failure_kind"] == "operator_required"
    assert state["issues"]["441"]["active"]
    assert not state.get("claim_contention_backoffs")
    assert not any(name == "claim_contention_deferred" for name, _ in rig.events)


def test_leaf_dispatch_failure_clears_ledger_only_after_success(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.dispatch_failures import (
        dispatch_failure_state_dir,
        load_failure_state,
        pending_failure_alerts,
    )

    state_dir = dispatch_failure_state_dir(tmp_path)

    async def failed_leaf(self: WorklinkRunner, issue_id: int, **_: object):
        return orchestrator.WorklinkRunResult(
            issue_id, 2, "failed", reason="backend process exited without evidence"
        )

    monkeypatch.setattr(WorklinkRunner, "run", failed_leaf)
    result = run_worklink(home=tmp_path, repo=tmp_path, issue_id=701, autonomous=True)

    assert result.status == "failed"
    failed_entry = load_failure_state(state_dir)["issues"]["701"]
    now = datetime.fromisoformat(failed_entry["failed_at"])
    backed_off, alerts = pending_failure_alerts(state_dir, now=now)
    assert backed_off == {701}
    assert [alert["issue_id"] for alert in alerts] == [701]

    async def blocked_leaf(self: WorklinkRunner, issue_id: int, **_: object):
        return orchestrator.WorklinkRunResult(issue_id, 3, "blocked")

    monkeypatch.setattr(WorklinkRunner, "run", blocked_leaf)
    run_worklink(home=tmp_path, repo=tmp_path, issue_id=701, autonomous=True)
    run_worklink(home=tmp_path, repo=tmp_path, issue_id=701, autonomous=True)

    parked_entry = load_failure_state(state_dir)["issues"]["701"]
    assert parked_entry["active"] is True
    assert parked_entry["consecutive"] == failed_entry["consecutive"] == 1
    assert parked_entry["retry_after"] == failed_entry["retry_after"]
    assert parked_entry["notified_signatures"] == failed_entry["notified_signatures"]
    assert parked_entry["occurrence_id"] == failed_entry["occurrence_id"]
    backed_off, alerts = pending_failure_alerts(state_dir, now=now)
    assert backed_off == {701}
    assert [alert["issue_id"] for alert in alerts] == [701]

    async def completed_leaf(self: WorklinkRunner, issue_id: int, **_: object):
        return orchestrator.WorklinkRunResult(issue_id, 4, "completed")

    monkeypatch.setattr(WorklinkRunner, "run", completed_leaf)
    run_worklink(home=tmp_path, repo=tmp_path, issue_id=701, autonomous=False)
    entry = load_failure_state(state_dir)["issues"]["701"]
    assert entry["active"] is False


def test_epic_dispatch_failure_clears_ledger_only_after_success(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.dispatch_failures import (
        dispatch_failure_state_dir,
        load_failure_state,
        pending_failure_alerts,
    )

    async def failed_epic(self: WorklinkRunner, issue_id: int, **_: object):
        return orchestrator.WorklinkRunResult(
            issue_id, 2, "failed", reason="retained factory record cannot be bound"
        )

    monkeypatch.setattr(WorklinkRunner, "run_epic", failed_epic)
    result = run_worklink_epic(home=tmp_path, repo=tmp_path, issue_id=700, autonomous=True)

    assert result.status == "failed"
    state_dir = dispatch_failure_state_dir(tmp_path)
    failed_entry = load_failure_state(state_dir)["issues"]["700"]
    now = datetime.fromisoformat(failed_entry["failed_at"])
    backed_off, alerts = pending_failure_alerts(state_dir, now=now)
    assert backed_off == {700}
    assert [alert["issue_id"] for alert in alerts] == [700]

    async def parked_epic(self: WorklinkRunner, issue_id: int, **_: object):
        return orchestrator.WorklinkRunResult(issue_id, 3, "needs-human")

    monkeypatch.setattr(WorklinkRunner, "run_epic", parked_epic)
    run_worklink_epic(home=tmp_path, repo=tmp_path, issue_id=700, autonomous=False)
    entry = load_failure_state(dispatch_failure_state_dir(tmp_path))["issues"]["700"]
    assert entry["active"] is True

    async def completed_epic(self: WorklinkRunner, issue_id: int, **_: object):
        return orchestrator.WorklinkRunResult(issue_id, 4, "review_ready")

    monkeypatch.setattr(WorklinkRunner, "run_epic", completed_epic)
    run_worklink_epic(home=tmp_path, repo=tmp_path, issue_id=700, autonomous=False)
    entry = load_failure_state(dispatch_failure_state_dir(tmp_path))["issues"]["700"]
    assert entry["active"] is False


def test_unparseable_retained_factory_record_incident_names_path_and_archive_command(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mimir_cultivate.worklink.dispatch_failures import dispatch_failure_state_dir, load_failure_state

    sandbox = tmp_path / "chainlink-700"
    retained = FactoryRunRecord(
        run_id="chainlink-700",
        issue_id=700,
        attempt=1,
        repository="owner/repo",
        base_ref="main",
        branch="feature/chainlink-700",
        launcher="/opt/factory/bin/factory.js",
        sandbox=str(sandbox),
        session="session-1",
        handle=None,
        status=replace(
            _factory_lifecycle_status(sandbox, status="terminal"),
            run_id="chainlink-700",
        ),
        observed_at="2026-09-23T00:00:00+00:00",
        controller_phase="terminal",
    )
    path = save_factory_record(tmp_path, retained)
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload["status"]["slices"] = [
        {"id": "factory-070-migration", "status": "completed", "attempts": 1}
    ]
    path.write_text(json.dumps(payload), encoding="utf-8")

    async def dispatch(self: WorklinkRunner, issue_id: int, **kwargs: object) -> WorklinkRunResult:
        load_factory_records_for_issue(self.home, issue_id)
        raise AssertionError("unreachable")

    monkeypatch.setattr(WorklinkRunner, "run_epic", dispatch)

    with pytest.raises(FactoryRecordError, match="slices.extra_attempts missing"):
        run_worklink_epic(home=tmp_path, repo=tmp_path, issue_id=700, autonomous=True)

    incident = load_failure_state(dispatch_failure_state_dir(tmp_path))["issues"]["700"]
    assert incident["failure_kind"] == "operator_required"
    assert str(path) in incident["terminal_error"]
    assert "mimir worklink archive-factory-run 700" in incident["terminal_error"]


def test_validate_leaf_refuses_missing_planner_template() -> None:
    issue = IssueContext(1, "vague", "please do thing", set())

    with pytest.raises(LeafValidationError, match="Acceptance criteria"):
        validate_leaf(issue)


def test_validate_leaf_checks_epic_target_without_requiring_leaf_template() -> None:
    validate_leaf(IssueContext(1, "epic", "build the thing", {"worklink:epic"}))

    issue = IssueContext(
        1,
        "epic",
        "Worklink notes:\n- Target branch:\n- Target branch: feature/acp",
        {"worklink:epic"},
    )
    with pytest.raises(LeafValidationError, match="multiple Target branch bullets"):
        validate_leaf(issue)


def test_dry_run_prints_rendered_work_order_without_mutations(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    pytest.importorskip("mimir_cultivate")
    from mimir_cultivate.worklink.backends.registry import BackendRegistry, WorklinkConfig
    from mimir_cultivate.worklink.orchestrator import WorklinkRunner

    calls: list[Sequence[str] | str] = []

    def runner(args: Sequence[str] | str) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "441"]:
            return cp(args, stdout=ISSUE_JSON)
        if isinstance(args, list) and args[:4] == ["git", "-C", str(tmp_path / "repo"), "config"]:
            return cp(args, stdout="git@github.com:jasoncarreira/mimir.git\n")
        return cp(args)

    backend = FakeBackend()
    registry = BackendRegistry(WorklinkConfig())
    registry.register(backend)
    result = asyncio.run(
        WorklinkRunner(
            home=tmp_path, repo=tmp_path / "repo", runner=runner, registry=registry
        ).run(441, backend_name="fake", dry_run=True)
    )

    out = capsys.readouterr().out
    assert result.dry_run is True
    assert "worklink slice" in out
    assert "Acceptance criteria" in out
    assert str(tmp_path / ".worklink" / "repo" / "441-DRYRUN") in out
    # The work order teaches backends how to signal a design-level block.
    assert "WORKLINK_BLOCKED:" in out
    assert not any(isinstance(call, list) and call[:2] == ["chainlink", "locks"] for call in calls)
    assert backend.orders == []


def test_bundled_work_order_requires_discriminating_fail_closed_mutation_test() -> None:
    issue = IssueContext(1460, "pin fail-closed guards", "Acceptance criteria", {"worklink:ready"})
    template = Path(__file__).parent.parent / "plugins/cultivate/mimir_cultivate/prompt_templates/worklink-order.md"

    prompt = render_work_order(
        issue,
        template_path=template,
        backend_name="opencode",
        test_command="uv run pytest -q",
    )

    assert "security-relevant guard whose permissive alternative changes behaviour" in prompt
    assert "change a deny `return False` to `return True`" in prompt
    assert "change an integrity default to trusted" in prompt
    assert "delete an `and <equality>` clause from a boundary condition" in prompt
    assert "confirm a test fails" in prompt
    assert "Restore the guard before running the gate command below" in prompt
    assert "provably unreachable or semantically equivalent" in prompt
    assert "explain why the mutation cannot discriminate instead of inventing a fixture" in prompt


def test_default_work_order_and_epic_prompt_omit_tracker_identity() -> None:
    issue = IssueContext(2064, "Improve builder prompts", "Build the feature", {"worklink:ready"}, parent_id=1912)
    template = Path(__file__).parent.parent / "plugins/cultivate/mimir_cultivate/prompt_templates/worklink-order.md"
    order = render_work_order(
        issue, template_path=template, backend_name="opencode", test_command="uv run pytest -q",
    )
    epic = _epic_prompt(issue)

    assert order.startswith("You are executing this Worklink issue.\n")
    assert "Title: Improve builder prompts" in order
    assert "Parent:" not in order
    assert epic == "Improve builder prompts\n\nBuild the feature"
    for prompt in (order, epic):
        assert "#2064" not in prompt and "chainlink 2064" not in prompt.lower()


def test_work_order_displays_configured_builder_ci_and_factory_budgets(monkeypatch) -> None:
    from mimir_cultivate.worklink.backends.registry import WorklinkDefaults

    monkeypatch.setenv("MIMIR_FACTORY_RUN_TIMEOUT_S", "12345")
    issue = IssueContext(2064, "Improve builder prompts", "Build the feature", {"worklink:ready"})
    template = Path(__file__).parent.parent / "plugins/cultivate/mimir_cultivate/prompt_templates/worklink-order.md"
    order = render_work_order(
        issue, template_path=template, backend_name="opencode", test_command="pytest", gate_mode="ci",
        defaults=WorklinkDefaults(timeout_s=321, ci_wait_timeout_s=432),
    )
    assert "Base builder budget: 321 seconds" in order
    assert "CI-wait budget: 432 seconds per published head" in order
    assert "Factory run budget: 12345 seconds for an epic" in order


def test_custom_work_order_can_still_use_issue_and_parent_ids(tmp_path: Path) -> None:
    template = tmp_path / "custom-order.md"
    template.write_text("Issue #{issue_id}; Parent: {parent_id}", encoding="utf-8")
    issue = IssueContext(2064, "Custom", "", set(), parent_id=1912)
    order = render_work_order(
        issue, template_path=template, backend_name="opencode", test_command="pytest",
    )
    assert order.startswith("Issue #2064; Parent: 1912\n\n")
    assert "Base builder budget: 1800 seconds" in order
    assert "CI-wait budget: not applicable to a local gate" in order


def _base_fetch_command(repo: Path, base: str) -> list[str]:
    return [
        "git", "-C", str(repo), "-c", "maintenance.autoDetach=false", "-c", "gc.autoDetach=false",
        "fetch", "origin", base,
    ]


def _orchestrator_runner(
    repo: Path,
    worktree: Path,
    *,
    files_stdout: str = "changed.txt\n",
    dirty_after_commit: bool = False,
    cleanup_returncode: int = 0,
    release_returncode: int = 0,
    issue_json: str = ISSUE_JSON,
    fetch_failure_base: str | None = None,
    track_claims: bool = False,
):
    calls: list[Sequence[str] | str] = []
    commit_seen = False
    # Ordinary admission binds the exact reservation identity and re-reads the
    # claim comment it posted before launch; CI repair admission re-reads issue
    # exclusivity and claim ownership. ``track_claims`` additionally answers a
    # re-claim of a held lock with Chainlink's "already hold".
    locks = TrackerLocks()
    claim_comments: list[str] = []

    def runner(
        args: Sequence[str] | str,
        *,
        cwd: Path | None = None,
        text: bool = True,
        timeout: float = 1800,
    ) -> subprocess.CompletedProcess:
        nonlocal commit_seen
        calls.append(args)
        checkout_result = _isolated_checkout_result(args, repo, worktree)
        if checkout_result is not None:
            return checkout_result
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "441"]:
            data = json.loads(issue_json)
            data["comments"] = [*data.get("comments", []), *claim_comments]
            return cp(args, stdout=json.dumps(data))
        if args == ["chainlink", "locks", "list", "--json"]:
            return locks.listing(args)
        if isinstance(args, list) and args[:3] == ["chainlink", "locks", "claim"]:
            if track_claims and args[3] in locks.table:
                return cp(args, stdout="already hold")
            locks.acquire(args[3])
            return cp(args)
        if isinstance(args, list) and args[:3] == ["chainlink", "locks", "release"]:
            if release_returncode == 0:
                locks.release(args[3])
            return cp(
                args,
                returncode=release_returncode,
                stderr="release denied\n" if release_returncode else "",
            )
        if isinstance(args, list) and args[:3] == ["chainlink", "issue", "comment"]:
            claim_comments.append(args[-1])
            return cp(args)
        if isinstance(args, list) and args[:3] == ["chainlink", "issue", "close"]:
            return cp(args)
        if isinstance(args, list) and args[:3] == ["chainlink", "issue", "label"]:
            return cp(args)
        if isinstance(args, list) and args[:3] == ["chainlink", "issue", "unlabel"]:
            return cp(args)
        if isinstance(args, list) and args[:4] == ["git", "-C", str(repo), "config"]:
            return cp(args, stdout="git@github.com:jasoncarreira/mimir.git\n")
        if (
            fetch_failure_base is not None
            and args == _base_fetch_command(repo, fetch_failure_base)
        ):
            return cp(args, returncode=128, stderr=f"fatal: couldn't find remote ref {fetch_failure_base}\n")
        if isinstance(args, list) and args[3:] == [
            "diff", "--cached", "--name-only", "-z", "--diff-filter=ACMRTUXB"
        ]:
            paths = files_stdout.rstrip("\n").encode() + (b"\0" if files_stdout else b"")
            return cp(args, stdout=paths)
        if isinstance(args, list) and args[3:5] == ["cat-file", "blob"]:
            return cp(args, stdout=b"clean content\n")
        if (
            isinstance(args, list)
            and args[:4] == ["git", "-C", str(worktree), "diff"]
            and "--name-only" in args
        ):
            return cp(args, stdout=files_stdout)
        if (
            isinstance(args, list)
            and args[:4] == ["git", "-C", str(worktree), "diff"]
            and "--stat" in args
        ):
            return cp(args, stdout=" changed.txt | 1 +\n" if files_stdout else "")
        if isinstance(args, list) and args[:4] == ["git", "-C", str(worktree), "status"]:
            if commit_seen:
                return cp(args, stdout="?? generated.log\n" if dirty_after_commit else "")
            return cp(args, stdout="?? changed.txt\n" if files_stdout else "")
        if args == "echo ok":
            return cp(args, stdout="ok\n")
        if isinstance(args, list) and args[:4] == ["git", "-C", str(worktree), "add"]:
            return cp(args)
        # `--quiet` uses the exit code to signal staged changes.
        if isinstance(args, list) and args[:6] == ["git", "-C", str(worktree), "diff", "--cached", "--quiet"]:
            return cp(args, returncode=1 if files_stdout else 0)
        if isinstance(args, list) and args[:4] == ["git", "-C", str(worktree), "commit"]:
            commit_seen = True
            return cp(args, stdout="[issue/441-a1 abc123] worklink\n")
        # #518: the attempt branch is pushed from the checkout that owns it
        # (lease.path == worktree here), not the parent repo.
        if isinstance(args, list) and args[:3] == ["git", "-C", str(worktree)] and args[3] == "push":
            return cp(args)
        if isinstance(args, list) and args[:3] == ["gh", "pr", "create"]:
            return cp(args, stdout="https://github.com/jasoncarreira/mimir/pull/999\n")
        if isinstance(args, list) and args[:5] == ["git", "-C", str(repo), "worktree", "remove"]:
            return cp(
                args,
                returncode=cleanup_returncode,
                stderr="worktree cleanup failed\n" if cleanup_returncode else "",
            )
        return cp(args)

    runner.locks = locks  # type: ignore[attr-defined]
    return calls, runner


@pytest.mark.parametrize("outcome", ["success", "backend_failure", "gate_failure", "publish_failure"])
@pytest.mark.parametrize("recover", [False, True])
def test_selected_test_env_survives_state_evidence_and_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outcome: str, recover: bool
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.run_state import WorklinkRunState, save_run_state

    selected = {"PYTEST_ADDOPTS": "-n 2"}
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, base_runner = _orchestrator_runner(repo, worktree)
    states: list[WorklinkRunState] = []

    def runner(args: Sequence[str] | str, **kwargs: Any) -> subprocess.CompletedProcess:
        result = base_runner(args, **kwargs)
        if outcome == "gate_failure" and args == "echo ok":
            return cp(args, returncode=1, stderr="gate failed")
        if outcome == "publish_failure" and isinstance(args, list) and args[:3] == ["gh", "pr", "create"]:
            return cp(args, returncode=1, stderr="publication failed")
        return result

    class SelectedBackend(FakeBackend):
        def work_spec(self, *args: Any, **kwargs: Any) -> WorkSpec:
            return replace(
                super().work_spec(*args, **kwargs),
                backend_config={
                    "test_env": {"PYTEST_ADDOPTS": "-n 4"} if recover else selected,
                    "private_option": "must-not-be-recorded",
                },
            )

    class PersistentCompute(FakeCompute):
        def capabilities(self) -> ComputeCaps:
            return ComputeCaps(True, False, True, True)

    def save(home: Path, state: WorklinkRunState) -> Path:
        path = save_run_state(home, state)
        restored = load_run_state(home, state.issue_id)
        assert restored == state
        if state.phase == "spawned":
            states.append(restored)
        assert "private_option" not in path.read_text(encoding="utf-8")
        return path

    monkeypatch.setattr(orchestrator, "save_run_state", save)
    original_observe = orchestrator.observe_evidence

    async def observe(**kwargs: Any) -> EvidenceValidation:
        # Exercise the gate-handle replacement as well as initial worker state.
        kwargs["on_gate_launch"](LaunchHandle("fake_compute", "gate-job"))
        kwargs["on_gate_launch"] = None
        return await original_observe(**kwargs)

    monkeypatch.setattr(orchestrator, "observe_evidence", observe)
    backend = SelectedBackend(status="failed" if outcome == "backend_failure" else "success")
    registry = BackendRegistry(WorklinkConfig(defaults=WorklinkDefaults(compute_backend="fake_compute")))
    registry.register(backend)
    registry.register_compute(PersistentCompute())
    controller = WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry)
    if recover:
        worktree.mkdir(parents=True)
        save_run_state(tmp_path, WorklinkRunState(
            issue_id=441, attempt=1, backend="fake", compute_name="fake_compute",
            handle_substrate="fake_compute", handle_identifier="original-job",
            branch="issue/441-a1", base_ref="main", local_base=_FAKE_CHECKOUT_BASE, repo=str(repo),
            repo_url="git@github.com:jasoncarreira/mimir.git", test_command="echo ok",
            started_at=datetime.now(UTC).isoformat(), test_env=selected,
        ))
        monkeypatch.setattr(ChainlinkClaims, "review_ready_evidence", lambda *_: None)
        monkeypatch.setattr(ChainlinkClaims, "_issue_has_label", lambda *_: True)
        monkeypatch.setattr(orchestrator, "_create_observation_worktree", lambda *a, **kw: CheckoutLease(
            issue_id=441, attempt=1, repo=repo, path=worktree, branch="issue/441-a1",
            base_ref=kw["base"], local_base=kw["local_base"], isolated_checkout=True,
        ))
        monkeypatch.setattr(orchestrator, "_remove_observation_worktree", lambda *a, **kw: None)
        result = asyncio.run(controller.reattach(441))
    else:
        result = asyncio.run(controller.run(441, backend_name="fake", test_command="echo ok"))

    expected_status = {"success": "completed", "publish_failure": "blocked"}.get(outcome, "failed")
    assert result.status == expected_status, result.reason
    assert states and all(state.test_env == selected for state in states)
    assert states[-1].handle_identifier == "gate-job"
    payload = json.loads(result.evidence_path.read_text(encoding="utf-8"))
    assert payload["test_env"] == selected
    assert "must-not-be-recorded" not in json.dumps(payload)
    comments = [
        args[-1] for args in calls
        if isinstance(args, list) and args[:3] == ["chainlink", "issue", "comment"]
        and args[-1].startswith("WORKLINK_EVIDENCE ")
    ]
    assert comments
    assert all(f"test_env={json.dumps(selected, sort_keys=True)}" in text for text in comments)
    assert all("private_option" not in text for text in comments)

    for version in (1, 2):
        old = states[0].to_json()
        old.pop("test_env")
        old["version"] = version
        restored = WorklinkRunState.from_json(old)
        assert restored.test_env == {}
        assert restored.to_json()["test_env"] == {}


@pytest.mark.parametrize("stop", ["complete", "cancel", "error"])
@pytest.mark.parametrize("recover", [False, True])
@pytest.mark.parametrize("gate_round", [1, 2])
def test_gate_heartbeat_prevents_reaping_and_stops_with_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stop: str, recover: bool, gate_round: int
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.run_state import WorklinkRunState, save_run_state

    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, base_runner = _orchestrator_runner(repo, worktree)
    now = datetime.now(UTC)
    ttl = timedelta(seconds=3600)
    comments: list[str] = []
    held = True
    beats: list[asyncio.Task] = []
    gate_entered = asyncio.Event()
    finish_gate = asyncio.Event()
    observations = 0

    def runner(args: Sequence[str] | str, **kwargs: Any) -> subprocess.CompletedProcess:
        nonlocal held
        if isinstance(args, list):
            if args[:3] == ["chainlink", "issue", "comment"]:
                comments.append(args[-1])
            if args[:3] == ["chainlink", "locks", "steal"]:
                held = False
            if args[:3] == ["chainlink", "locks", "release"]:
                # Model a dead controller that cannot release its lock. The real
                # reaper must still reclaim it after the heartbeat stops.
                if stop != "complete":
                    return cp(args, returncode=1, stderr="release unavailable")
                held = False
        return base_runner(args, **kwargs)

    original_heartbeat = ChainlinkClaims.heartbeat_issue

    def heartbeat(self: ChainlinkClaims, record: ClaimRecord) -> ClaimRecord:
        self.clock = lambda: now
        beats.append(asyncio.current_task())
        return original_heartbeat(self, record)

    monkeypatch.setattr(ChainlinkClaims, "heartbeat_issue", heartbeat)
    monkeypatch.setattr(orchestrator, "_CLAIM_HEARTBEAT_INTERVAL_S", 0)
    original_observe = orchestrator.observe_evidence

    async def observe(**kwargs: Any) -> EvidenceValidation:
        nonlocal observations
        observations += 1
        if observations == gate_round:
            gate_entered.set()
            await finish_gate.wait()
            if stop == "error":
                raise RuntimeError("gate died")
        return await original_observe(**kwargs)

    monkeypatch.setattr(orchestrator, "observe_evidence", observe)
    reaper = ChainlinkClaims(agent_id="reaper", runner=runner, clock=lambda: now)
    monkeypatch.setattr(reaper, "_lock_still_held_by", lambda _: held)
    monkeypatch.setattr(reaper, "_issue_has_label", lambda _, label, **kw: label == "worklink:in-progress")
    monkeypatch.setattr(reaper, "_list_issue_ids", lambda _: [441])
    monkeypatch.setattr(reaper, "_active_worklink_lock_ids", lambda **kw: [441] if held else [])
    monkeypatch.setattr(reaper, "_issue_comments", lambda _: comments)
    registry = BackendRegistry(WorklinkConfig(defaults=WorklinkDefaults(
        compute_backend="fake_compute", timeout_s=1800, reaper_ttl_s=3600,
    )))
    registry.register(FakeBackend())

    class PersistentCompute(SlowTestCompute):
        def capabilities(self) -> ComputeCaps:
            return ComputeCaps(True, False, True, True)

    registry.register_compute(PersistentCompute(shared_filesystem=True))
    controller = WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry)
    if recover:
        worktree.mkdir(parents=True)
        save_run_state(tmp_path, WorklinkRunState(
            issue_id=441, attempt=1, backend="fake", compute_name="fake_compute",
            handle_substrate="fake_compute", handle_identifier="original-job",
            branch="issue/441-a1", base_ref="main", local_base=_FAKE_CHECKOUT_BASE, repo=str(repo),
            repo_url="git@github.com:jasoncarreira/mimir.git", test_command="echo ok",
            started_at=now.isoformat(),
        ))
        monkeypatch.setattr(ChainlinkClaims, "review_ready_evidence", lambda *_: None)
        monkeypatch.setattr(ChainlinkClaims, "_issue_has_label", lambda *_: True)
        monkeypatch.setattr(orchestrator, "_create_observation_worktree", lambda *a, **kw: CheckoutLease(
            issue_id=441, attempt=1, repo=repo, path=worktree, branch="issue/441-a1",
            base_ref=kw["base"], local_base=kw["local_base"], isolated_checkout=True,
        ))
        monkeypatch.setattr(orchestrator, "_remove_observation_worktree", lambda *a, **kw: None)

    async def exercise() -> None:
        nonlocal now
        task = asyncio.create_task(
            controller.reattach(441) if recover else
            controller.run(441, backend_name="fake", test_command="echo ok")
        )
        try:
            await asyncio.wait_for(gate_entered.wait(), timeout=5)
            gate_start = now
            # Advance a virtual clock while allowing the actual heartbeat task
            # to run. The gate stays alive for longer than the configured TTL.
            for _ in range(5):
                now += timedelta(seconds=900)
                await asyncio.sleep(0)
                await asyncio.sleep(0)
                assert claim_records_from_comments(comments)
                assert not reaper.reap_home(ttl=ttl).reaped
                assert held
            assert now - gate_start > ttl
            if stop == "cancel":
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            else:
                finish_gate.set()
                result = await task
                assert result.status == ("completed" if stop == "complete" else "failed")
            assert beats and all(beat.done() for beat in beats)
            count = len(beats)
            now += ttl + timedelta(seconds=1)
            await asyncio.sleep(0)
            assert len(beats) == count
            if stop != "complete":
                assert held
                assert reaper.reap_home(ttl=ttl).reaped
                assert not held
            else:
                assert observations == 2
                assert not held
                assert len([args for args in calls if args[:3] == ["gh", "pr", "create"]]) == 1
        finally:
            if not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

    asyncio.run(exercise())


@pytest.mark.parametrize("failed_observation", [1, 2])
def test_diagnostic_rerun_pass_does_not_push_or_open_pr(tmp_path, monkeypatch, failed_observation):
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.evidence import validate_evidence

    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, runner = _orchestrator_runner(repo, worktree)
    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())
    original_observe = orchestrator.observe_evidence
    observations = 0

    async def observed(**kwargs):
        nonlocal observations
        observations += 1
        validation = await original_observe(**kwargs)
        if observations == failed_observation:
            initial = TestResult("pytest -n 6", 1, failed_tests=("test_gate.py::test_parallel",))
            tests = replace(
                initial, initial_run=initial,
                rerun=TestResult("pytest -n 0 -- test_gate.py::test_parallel", 0),
                flaky_tests=initial.failed_tests,
            )
            return validate_evidence(replace(validation.evidence, tests=tests))
        return validation

    monkeypatch.setattr(orchestrator, "observe_evidence", observed)
    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )
    assert observations == failed_observation
    assert result.status == "failed"
    assert result.review_ready is False
    assert result.pr_url is None
    assert not any(isinstance(call, list) and call[:3] == ["gh", "pr", "create"] for call in calls)
    assert not any(isinstance(call, list) and call[0] == "git" and "push" in call for call in calls)


@pytest.mark.parametrize("later_exit_code", [0, 1])
def test_gate_flakes_survive_second_observation_without_masking_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, later_exit_code: int
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.evidence import validate_evidence

    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, runner = _orchestrator_runner(repo, worktree)
    (tmp_path / "worklink.yaml").write_text(
        "defaults:\n  gate_rerun_max_failures: 3\n", encoding="utf-8"
    )
    registry = BackendRegistry(WorklinkConfig(defaults=WorklinkDefaults(compute_backend="fake_compute")))
    registry.register(FakeBackend())
    registry.register_compute(FakeCompute(shared_filesystem=True))
    original_observe = orchestrator.observe_evidence
    observations: list[int] = []
    events: list[tuple[str, dict[str, object]]] = []
    flaky = "tests/test_gate.py::test_flaky"
    failed = "tests/test_gate.py::test_later_failure"
    initial = TestResult("echo ok", 1, "first failure", failed_tests=(flaky,))
    rerun = TestResult("echo ok", 0, "rerun passed")

    async def observed(**kwargs: Any) -> EvidenceValidation:
        observations.append(kwargs["gate_rerun_max_failures"])
        validation = await original_observe(**kwargs)
        tests = (
            TestResult("echo ok", 0, "flaky", flaky_tests=(flaky,), initial_run=initial, rerun=rerun)
            if len(observations) == 1
            else TestResult(
                "echo ok", later_exit_code, "later result",
                failed_tests=(failed,) if later_exit_code else (),
            )
        )
        return validate_evidence(replace(validation.evidence, tests=tests))

    monkeypatch.setattr(orchestrator, "observe_evidence", observed)
    monkeypatch.setattr(orchestrator, "_log_event", lambda event, **kw: events.append((event, kw)))
    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )
    assert observations == [3, 3]
    assert result.review_ready is (later_exit_code == 0)
    assert bool(result.pr_url) is (later_exit_code == 0)
    evidence = json.loads(result.evidence_path.read_text(encoding="utf-8"))
    assert evidence["tests"]["exit_code"] == later_exit_code
    assert evidence["tests"]["flaky_tests"] == [flaky]
    assert evidence["tests"]["failed_tests"] == ([failed] if later_exit_code else [])
    assert evidence["tests"]["initial_run"]["summary"] == "first failure"
    assert evidence["tests"]["rerun"]["summary"] == "rerun passed"
    assert [(event, kw["flaky_tests"]) for event, kw in events if event == "worklink_gate_flaky_tests"] == [
        ("worklink_gate_flaky_tests", [flaky])
    ]
    comment = next(
        args[-1] for args in calls
        if isinstance(args, list) and args[:3] == ["chainlink", "issue", "comment"]
        and args[-1].startswith("WORKLINK_EVIDENCE ")
    )
    assert f"flaky_tests={json.dumps([flaky])}" in comment
    assert f"failed_tests={json.dumps([failed] if later_exit_code else [])}" in comment
    if later_exit_code == 0:
        pr_call = next(call for call in calls if isinstance(call, list) and call[:3] == ["gh", "pr", "create"])
        body = pr_call[pr_call.index("--body") + 1]
        assert "- Tests: `echo ok` → 0" in body
        assert "- Original gate: `echo ok` → 1" in body
        assert "- Diagnostic rerun (serial, failed nodes only): `echo ok` → 0" in body
        assert f'flaky_tests (passed in isolation; not proof of flakiness): ["{flaky}"]' in body


@pytest.mark.parametrize("has_tests", [True, False])
def test_evidence_comment_and_flake_event_scrub_node_ids(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, has_tests: bool
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    secret = "ghp_" + "a" * 36
    node = f"tests/test_gate.py::test_token[{secret}]"
    validation = _completion_validation(tmp_path)
    evidence = replace(
        validation.evidence,
        tests=TestResult("pytest", 0, failed_tests=(node,), flaky_tests=(node,)) if has_tests else None,
    )
    comments: list[str] = []
    events: list[dict[str, object]] = []
    claims = SimpleNamespace(_run=lambda *args: comments.append(args[-1]))
    monkeypatch.setattr(orchestrator, "_log_event", lambda event, **kw: events.append(kw))
    orchestrator._comment_evidence(claims, evidence, validation, tmp_path / "evidence.json")
    orchestrator._log_gate_flaky_tests(evidence)
    assert secret not in comments[0]
    assert secret not in json.dumps(events)
    if has_tests:
        assert "tests/test_gate.py::test_token[" in comments[0]
        assert len(events[0]["flaky_tests"]) == 1
    else:
        assert "failed_tests=[] flaky_tests=[]" in comments[0]
        assert events == []


def test_worklink_rereads_issue_comments_before_claiming(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-2"
    calls: list[Sequence[str] | str] = []

    issue_with_prior_claim = ISSUE_JSON.replace(
        '"comments": []',
        '"comments": [{"content": "WORKLINK_CLAIM {\\"agent_id\\": \\"mimir-worklink\\", \\"attempt\\": 1, \\"claimed_at\\": \\"2026-06-12T12:04:29+00:00\\", \\"heartbeat_at\\": null, \\"issue_id\\": 441}"}]',
    )

    @with_chainlink_tracker
    def runner(args: Sequence[str] | str, *, cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        checkout_result = _isolated_checkout_result(args, repo, worktree)
        if checkout_result is not None:
            return checkout_result
        show_count = sum(
            1
            for call in calls
            if isinstance(call, list) and call[:4] == ["chainlink", "issue", "show", "441"]
        )
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "441"]:
            return cp(args, stdout=ISSUE_JSON if show_count == 1 else issue_with_prior_claim)
        if isinstance(args, list) and args[:3] == ["chainlink", "locks", "claim"]:
            return cp(args)
        if isinstance(args, list) and args[:3] == ["chainlink", "locks", "release"]:
            return cp(args)
        if isinstance(args, list) and args[:3] == ["chainlink", "issue", "comment"]:
            return cp(args)
        if isinstance(args, list) and args[:3] == ["chainlink", "issue", "close"]:
            return cp(args)
        if isinstance(args, list) and args[:3] == ["chainlink", "issue", "label"]:
            return cp(args)
        if isinstance(args, list) and args[:3] == ["chainlink", "issue", "unlabel"]:
            return cp(args)
        if isinstance(args, list) and args[:4] == ["git", "-C", str(repo), "config"]:
            return cp(args, stdout="git@github.com:jasoncarreira/mimir.git\n")
        if isinstance(args, list) and args[:4] == ["git", "-C", str(worktree), "diff"]:
            return cp(args, stdout=" changed.txt\n")
        if isinstance(args, list) and args[:4] == ["git", "-C", str(worktree), "status"]:
            return cp(args)
        if args == "echo ok":
            return cp(args, stdout="ok\n")
        return cp(args)

    backend = FakeBackend(status="success", write_change=False)
    registry = _launching_registry(WorklinkConfig())
    registry.register(backend)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.attempt == 2
    assert result.branch == "issue/441-a2"
    assert ["git", "clone", "--local", "--quiet", str(repo), str(worktree)] in calls
    assert ["git", "-C", str(worktree), "checkout", "-B", "issue/441-a2", _FAKE_CHECKOUT_BASE] in calls


@pytest.mark.parametrize("live_tree", [False, True])
def test_executor_restart_reconcile_controls_fresh_admission(tmp_path, monkeypatch, live_tree):
    import socket
    import uuid
    from mimir_cultivate.worklink import control, worker_client, worker_exec

    repo = tmp_path / "repo"
    worktree = tmp_path / ".worklink/repo/441-1"
    calls, runner = _orchestrator_runner(repo, worktree)
    state = WorklinkRunState(
        issue_id=441, attempt=1, backend="claude_code", compute_name="local_subprocess",
        handle_substrate="local_subprocess", handle_identifier=str(uuid.uuid4()),
        shim_pid=4321, process_start_ticks=99, executor_instance_id=str(uuid.uuid4()),
        branch="issue/441-a1", base_ref="main", local_base="main", repo=str(repo),
        repo_url="", test_command=None, started_at=datetime.now(UTC).isoformat())
    save_run_state(tmp_path, state)
    monkeypatch.setattr(control, "process_is_alive", lambda _: False)
    monkeypatch.setattr(worker_exec, "_jobs", {})
    monkeypatch.setattr(worker_exec, "_exited", set())
    monkeypatch.setattr(worker_exec, "_launching", set())
    monkeypatch.setattr(worker_exec, "EXECUTOR_INSTANCE_ID", str(uuid.uuid4()))
    monkeypatch.setattr(worker_exec, "_leaf_tree_verified_dead", lambda *args: not live_tree)
    threads = []

    def connect(*args):
        client, server = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        client.settimeout(5)
        thread = threading.Thread(target=worker_exec.handle_connection, args=(server,))
        threads.append(thread)
        thread.start()
        return client

    monkeypatch.setattr(worker_client.WorkerClient, "_connect", connect)
    try:
        control.reconcile_run_states(tmp_path, runner=runner)
        registry = _launching_registry(WorklinkConfig())
        registry.register(FakeBackend())
        result = asyncio.run(
            WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
                441, backend_name="fake", test_command="echo ok"))
        assert result.status == ("refused" if live_tree else "completed"), result.reason
        if live_tree:
            assert load_run_state(tmp_path, 441) == state
            assert not any(isinstance(args, list) and args[:3] == ["chainlink", "locks", "claim"] for args in calls)
        else:
            assert ["chainlink", "locks", "claim", "441"] in calls
            assert load_run_state(tmp_path, 441) is None
    finally:
        for thread in threads:
            thread.join(timeout=10)
            assert not thread.is_alive()


def test_worklink_runner_happy_path_fake_backend(tmp_path: Path) -> None:
    _reset_logger_for_tests()
    events = tmp_path / "logs" / "events.jsonl"
    logger = init_logger(events, session_id="test-worklink")
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, runner = _orchestrator_runner(repo, worktree)

    backend = FakeBackend()
    registry = _launching_registry(WorklinkConfig())
    registry.register(backend)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "completed", result.reason
    assert result.review_ready is True
    assert result.pr_url == "https://github.com/jasoncarreira/mimir/pull/999"
    assert (tmp_path / "state" / "worklink" / "evidence" / "441-1.json").is_file()
    evidence = json.loads(
        (tmp_path / "state" / "worklink" / "evidence" / "441-1.json").read_text(
            encoding="utf-8"
        )
    )
    assert evidence["base_ref"] == "main"
    assert evidence["test_env"] == {}
    assert ["git", "-C", str(worktree), "commit", "-m", (
            "worklink slice\n\n"
        "Generated-By: Cultivate Worklink (fake, unknown)\n"
    )] in calls
    assert ["chainlink", "locks", "release", "441"] in calls
    # #518: the attempt branch is pushed from the checkout that owns it (lease.path),
    # never from the parent repo — the isolated-checkout shape has the branch only
    # inside lease.path, so a parent-repo push fails "src refspec ... does not match".
    assert ["git", "-C", str(worktree), "push", "--no-follow-tags", "--recurse-submodules=no", "origin",
            f"{_FAKE_CHECKOUT_HEAD}^{{commit}}:refs/heads/issue/441-a1"] in calls
    assert not any(
        isinstance(c, list) and c[:3] == ["git", "-C", str(repo)] and len(c) > 3 and c[3] == "push"
        for c in calls
    )
    # Default base: checkout cut from main, PR targets main explicitly.
    assert _base_fetch_command(repo, "main") in calls
    assert ["git", "clone", "--local", "--quiet", str(repo), str(worktree)] in calls
    assert ["git", "-C", str(worktree), "checkout", "-B", "issue/441-a1", _FAKE_CHECKOUT_BASE] in calls
    pr_calls = [c for c in calls if isinstance(c, list) and c[:3] == ["gh", "pr", "create"]]
    assert pr_calls and pr_calls[0][pr_calls[0].index("--base") + 1] == "main"
    logger.flush_sync()
    body = events.read_text(encoding="utf-8")
    assert "worklink_claimed" in body
    assert "worklink_evidence" in body
    assert "worklink_transition" in body
    _reset_logger_for_tests()


@pytest.mark.parametrize("factory", [False, True])
def test_worker_writable_base_refuses_before_claim(tmp_path: Path, factory: bool) -> None:
    repo = tmp_path / "repo"
    (repo / ".git").mkdir(parents=True)
    (repo / ".git/HEAD").write_text("ref: refs/heads/main\n")
    (repo / ".git/HEAD").chmod(0o666)
    worktree = tmp_path / ".worklink/repo/441-1"
    issue_json = ISSUE_JSON.replace('"worklink:ready"', '"worklink:ready", "worklink:epic"') if factory else ISSUE_JSON
    calls, runner = _orchestrator_runner(repo, worktree, issue_json=issue_json)
    registry = BackendRegistry(WorklinkConfig())
    registry.register(FakeBackend())
    worker = WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry)
    result = asyncio.run(worker._run_factory_070_locked(441, autonomous=False) if factory else
                         worker.run(441, backend_name="fake", test_command="echo ok"))
    assert result.status == "refused", result.reason
    assert result.attempt is None
    assert "1 worker-writable path(s): '.git/HEAD'" in result.reason
    assert not any(isinstance(call, list) and call[:3] == ["chainlink", "locks", "claim"] for call in calls)
    assert not any(isinstance(call, list) and call[:2] == ["git", "clone"] for call in calls)
    assert not (tmp_path / "state/worklink/runs/441.json").exists()


@pytest.mark.parametrize("entrypoint", [run_worklink, run_worklink_epic, run_worklink_reattach])
def test_executor_entrypoints_set_umask_before_initialization(entrypoint) -> None:
    function = ast.parse(inspect.getsource(entrypoint)).body[0]
    statements = function.body
    if isinstance(statements[0], ast.Expr) and isinstance(statements[0].value, ast.Constant):
        statements = statements[1:]
    call = statements[0].value
    assert ast.unparse(call.func) == "os.umask"
    assert ast.literal_eval(call.args[0]) == 0o022


def test_leaf_run_requests_tracker_transitions_at_both_points(tmp_path: Path) -> None:
    record = "External: linear:ENG-1 https://linear.app/a/issue/ENG-1"
    (tmp_path / "worklink.yaml").write_text(
        "tracker:\n  adapters:\n    linear:\n      transitions:\n"
        "        build_started: In Progress\n        pr_opened: In Review\n",
        encoding="utf-8",
    )
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    issue_json = ISSUE_JSON.replace(
        "Suggested test command: echo ok", f"Suggested test command: echo ok\\n\\n{record}"
    )
    calls, runner = _orchestrator_runner(repo, worktree, issue_json=issue_json)
    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "completed", result.reason
    from mimir_cultivate.tracker.evidence import read_evidence

    transitions = read_evidence(tmp_path)["items"]["linear:ENG-1"]["transitions"]
    assert {event: row["state"] for event, row in transitions.items()} == {
        "build_started": "In Progress", "pr_opened": "In Review",
    }
    pr_call = next(c for c in calls if isinstance(c, list) and c[:3] == ["gh", "pr", "create"])
    assert pr_call[pr_call.index("--body") + 1].startswith("Fixes ENG-1\n\n")


def test_epic_run_requests_tracker_transitions_in_order(tmp_path, monkeypatch) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    requested: list[str] = []
    monkeypatch.setattr(
        orchestrator, "request_transition",
        lambda home, description, event, **kw: requested.append(event) or True,
    )

    async def verify(**kwargs):
        requested.append("verified")
        return tmp_path / "evidence.json", "https://github.com/owner/repo/pull/42"

    monkeypatch.setattr(orchestrator, "_verify_factory_completion", verify)

    async def terminal(_supervisor, **kwargs):
        current = kwargs["factory_record"]
        kwargs["factory_record"] = current.observed(
            replace(
                _factory_lifecycle_status(Path(current.sandbox), status="completed"),
                run_id=current.run_id, branch=current.branch, lock_session=current.opencode_session_id,
            ),
            datetime.now(UTC).isoformat(),
        )
        kwargs.pop("autonomous")
        requested.append("supervised")
        return await _supervisor._finish_factory_070(**kwargs)

    result, _, _, _ = _run_factory_preflight_case(
        tmp_path, monkeypatch, credentials={"GITHUB_TOKEN": "github-token"},
        outcome="completed", terminal=terminal,
    )
    assert result.status == "review_ready", result.reason
    assert requested == ["build_started", "supervised", "verified", "pr_opened"]


def test_leaf_run_commit_subject_and_pr_title_carry_no_chainlink_id(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    issue_json = ISSUE_JSON.replace("worklink slice", "worklink task 441 slice")
    calls, runner = _orchestrator_runner(repo, worktree, issue_json=issue_json)
    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "completed", result.reason
    commit = next(
        c for c in calls
        if isinstance(c, list) and c[:4] == ["git", "-C", str(worktree), "commit"]
    )
    subject = commit[commit.index("-m") + 1].splitlines()[0]
    pr_call = next(c for c in calls if isinstance(c, list) and c[:3] == ["gh", "pr", "create"])
    title = pr_call[pr_call.index("--title") + 1]
    for text in (subject, title):
        assert "441" not in text
        assert text.startswith("worklink ") and text.endswith(" slice")


def _lifecycle_leaf_home(tmp_path: Path) -> tuple[Path, Path, str]:
    (tmp_path / "worklink.yaml").write_text(
        "tracker:\n  adapters:\n    linear:\n      transitions:\n"
        "        build_started: In Progress\n        pr_opened: In Review\n",
        encoding="utf-8",
    )
    repo = tmp_path / "repo"
    record = "External: linear:ENG-1 https://linear.app/a/issue/ENG-1"
    issue_json = ISSUE_JSON.replace(
        "Suggested test command: echo ok", f"Suggested test command: echo ok\\n\\n{record}"
    )
    return repo, repo.parent / ".worklink" / repo.name / "441-1", issue_json


def test_leaf_pr_create_failure_requests_no_pr_opened(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    requested: list[str] = []
    monkeypatch.setattr(
        orchestrator, "request_transition",
        lambda home, description, event, **kw: requested.append(event) or True,
    )
    repo, worktree, issue_json = _lifecycle_leaf_home(tmp_path)
    _, base_runner = _orchestrator_runner(repo, worktree, issue_json=issue_json)

    def runner(args: Sequence[str] | str, **kwargs: Any) -> subprocess.CompletedProcess:
        if isinstance(args, list) and args[:3] == ["gh", "pr", "create"]:
            return cp(args, returncode=1, stderr="publication failed")
        return base_runner(args, **kwargs)

    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())
    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.pr_url is None
    assert requested == ["build_started"]


@pytest.mark.parametrize(
    "claim",
    [ClaimResult(False, attempts_exhausted=True), ClaimResult(False, reason="lock held")],
)
@pytest.mark.parametrize("epic", [False, True])
def test_refused_claim_requests_no_build_started(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, claim: ClaimResult, epic: bool
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    requested: list[str] = []
    monkeypatch.setattr(
        orchestrator, "request_transition",
        lambda home, description, event, **kw: requested.append(event) or True,
    )
    monkeypatch.setattr(FeatureFactoryBackend, "admit", lambda self: Path(self.entrypoint))
    monkeypatch.setattr(orchestrator.ChainlinkClaims, "claim_issue", lambda *a, **k: claim)
    repo, worktree, issue_json = _lifecycle_leaf_home(tmp_path)
    issue = json.loads(issue_json)
    if epic:
        issue["labels"].append("worklink:epic")
    _, runner = _orchestrator_runner(repo, worktree, issue_json=json.dumps(issue))
    registry = BackendRegistry(WorklinkConfig())
    registry.register(FakeBackend())
    wl = WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry)

    if epic:
        result = asyncio.run(wl.run_epic(441))
    else:
        result = asyncio.run(wl.run(441, backend_name="fake", test_command="echo ok"))

    assert result.status in {"blocked", "refused", "failed"}
    assert result.attempt is None
    assert requested == []


def test_leaf_run_has_no_factory_next(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    _, runner = _orchestrator_runner(repo, worktree)
    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "completed"
    assert result.next is None


def test_push_failure_blocks_build_and_reports_publication_step(tmp_path: Path) -> None:
    _reset_logger_for_tests()
    events = tmp_path / "logs" / "events.jsonl"
    logger = init_logger(events, session_id="test-worklink-push-failure")
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, base_runner = _orchestrator_runner(repo, worktree)

    def runner(
        args: Sequence[str] | str,
        *,
        cwd: Path | None = None,
        text: bool = True,
        timeout: float = 1800,
    ) -> subprocess.CompletedProcess:
        if (
            isinstance(args, list)
            and args[:4] == ["git", "-C", str(worktree), "push"]
        ):
            calls.append(args)
            return cp(args, returncode=128, stderr="remote rejected publication\n")
        return base_runner(args, cwd=cwd, text=text, timeout=timeout)

    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "blocked"
    assert result.review_ready is False
    assert result.pr_url is None
    assert result.reason == "publication push failed: remote rejected publication"
    evidence = json.loads(
        (tmp_path / "state" / "worklink" / "evidence" / "441-1.json").read_text(
            encoding="utf-8"
        )
    )
    assert evidence["status"] == "blocked"
    assert evidence["blocked_reason"] == result.reason
    assert evidence["head_sha"] is None
    assert ["chainlink", "issue", "label", "441", "worklink:blocked"] in calls
    assert ["chainlink", "issue", "label", "441", "worklink:ready"] not in calls
    logger.flush_sync()
    records = [json.loads(line) for line in events.read_text(encoding="utf-8").splitlines()]
    failure = next(record for record in records if record["type"] == "worklink_publication_failed")
    assert failure["step"] == "push"
    assert failure["error"] == "remote rejected publication"
    _reset_logger_for_tests()


# A leaf attempt's verified head, as the fake checkout reports it for publication.
LEAF_HEAD_SHA = "c0ffee" * 6 + "c0ff"


class ProviderPullRequests:
    """GitHub's record of leaf PRs, shared by every controller process.

    A successful ``gh pr create`` records its PR before replying. Protected
    recovery observes PRs only through the authenticated pulls API, answered
    here as GitHub would, so recovery can adopt (never duplicate) a PR whose
    creator died, and a request that created nothing shows no PR.
    """

    login = "worklink-bot"

    def __init__(self, path: Path) -> None:
        self.path = path

    def created(self) -> list[dict[str, Any]]:
        try:
            lines = self.path.read_text(encoding="utf-8").splitlines()
        except FileNotFoundError:
            return []
        return [json.loads(line) for line in lines]

    def record(self, args: Sequence[str], reply: str) -> None:
        url = reply.strip().splitlines()[-1]
        pr = {
            "number": int(url.rsplit("/", 1)[1]),
            "repo": args[args.index("--repo") + 1] if "--repo" in args else "jasoncarreira/mimir",
            "head": args[args.index("--head") + 1],
            "base": args[args.index("--base") + 1],
        }
        with self.path.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(pr) + "\n")

    def answer(self, args: Any) -> subprocess.CompletedProcess | None:
        from urllib.parse import parse_qs, urlsplit

        if not isinstance(args, list) or args[:2] != ["gh", "api"]:
            return None
        if args[2] == "user":
            return cp(args, stdout=json.dumps({"login": self.login}))
        endpoint = urlsplit(args[2])
        if not endpoint.path.endswith("/pulls") or "head" not in parse_qs(endpoint.query):
            return None
        repo = endpoint.path.removeprefix("repos/").removesuffix("/pulls")
        branch = parse_qs(endpoint.query)["head"][0].split(":", 1)[1]
        pulls = [{
            "number": pr["number"], "state": "open", "user": {"login": self.login},
            "head": {"repo": {"full_name": pr["repo"]}, "ref": pr["head"], "sha": LEAF_HEAD_SHA},
            "base": {"repo": {"full_name": pr["repo"]}, "ref": pr["base"]},
        } for pr in self.created() if (pr["repo"], pr["head"]) == (repo, branch)]
        return cp(args, stdout=json.dumps([pulls]))


def _admission_effects(calls: Sequence[Any]) -> list[list[str]]:
    """Tracker mutations and checkout creation; reads are not admission effects."""
    return [call for call in calls if isinstance(call, list) and call[:3] in [
        ["chainlink", "locks", "claim"], ["chainlink", "locks", "steal"], ["chainlink", "locks", "release"],
        ["chainlink", "issue", "label"], ["chainlink", "issue", "unlabel"], ["chainlink", "issue", "comment"],
        ["git", "clone", "--local"],
    ]]


@pytest.mark.parametrize("fenced", [True, False], ids=["fenced", "negative-control"])
@pytest.mark.parametrize("crash", [False, True], ids=["live", "process-death"])
def test_publication_replacement_interleaving(tmp_path: Path, monkeypatch, fenced, crash) -> None:
    """A distinct controller tries admission after remote creation, before evidence.

    The fake tracker models the reaper's stolen/released lock and ready label;
    neither heartbeat nor claim ownership is used as the publication guarantee.
    Both controllers share one tracker history (the original's real claim) but
    not its locks. Disabling only the new fence -- the protected pending open,
    its marker and the provider-open lock -- reproduces two PRs through the
    real pipeline. With the fence, a live original's in-flight request refuses
    the replacement, and a dead original's request is adopted exactly once.
    """
    import errno
    import mimir_cultivate.worklink.orchestrator as module
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    if not fenced:
        class UnfencedPublication:
            """The publication interface without marker, protected open or open lock."""

            completed = False

            def open_pr(self, home, repository, branch, issue_id, attempt, create, **kwargs):
                return create(lambda body_digest: None)

        monkeypatch.setattr(
            module, "_leaf_publication",
            lambda *args, **kwargs: nullcontext(UnfencedPublication()),
        )
    ctx = multiprocessing.get_context("fork")
    published = ctx.Event()
    finish = ctx.Event()
    publications = ctx.Value("i", 0)
    results = ctx.Queue()
    repo = tmp_path / "repo"
    provider = ProviderPullRequests(tmp_path / "provider-pulls.jsonl")
    tracker = tmp_path / "tracker-comments.json"
    tracker.write_text("[]")
    marker = tmp_path / "state/worklink/publications/441.json"
    pr_url = "https://github.com/jasoncarreira/mimir/pull/999"

    def share_comment(text: str) -> None:
        staged = tracker.with_suffix(".tmp")
        staged.write_text(json.dumps([*json.loads(tracker.read_text()), text]))
        os.replace(staged, tracker)

    def run_attempt(attempt):
        issue = json.loads(ISSUE_JSON)
        if attempt == 2:
            # The replacement reads every comment the original posted (its
            # claim and heartbeats) but none of the original's locks.
            issue["comments"] = json.loads(tracker.read_text())
        worktree = repo.parent / ".worklink" / repo.name / f"441-{attempt}"
        calls, base_runner = _orchestrator_runner(repo, worktree, issue_json=json.dumps(issue))

        def runner(args, **kwargs):
            if isinstance(args, list):
                answer = provider.answer(args)
                if answer is not None:
                    calls.append(args)
                    return answer
                if args == ["git", "-C", str(worktree), "rev-parse", "--verify", "HEAD^{commit}"]:
                    return cp(args, stdout=f"{LEAF_HEAD_SHA}\n")
                if args[:3] == ["gh", "pr", "create"]:
                    with publications.get_lock():
                        publications.value += 1
                    created = base_runner(args, **kwargs)
                    provider.record(args, created.stdout)
                    if attempt == 1:
                        published.set()
                        assert finish.wait(30), "replacement never finished"
                    return created
                if attempt == 1 and args[:4] == ["chainlink", "issue", "comment", "441"]:
                    share_comment(args[-1])
            return base_runner(args, **kwargs)

        registry = _launching_registry(WorklinkConfig())
        registry.register(FakeBackend())
        # Exercise publication's independent fence with the controller-liveness
        # lease bypassed: a reliable live-controller lock must not be what makes
        # this test (or its negative control) discriminate.
        result = asyncio.run(WorklinkRunner(
            home=tmp_path, repo=repo, runner=runner, registry=registry,
        )._run_under_issue_lock(441, backend_name="fake", test_command="echo ok"))
        if attempt == 1:
            assert ["chainlink", "locks", "claim", "441"] in calls
            assert result.attempt == 1
        return result, calls, worktree

    def original():
        results.put(run_attempt(1)[0].status)

    process = ctx.Process(target=original)
    process.start()
    try:
        assert published.wait(30), "original never published"
        evidence = tmp_path / "state/worklink/evidence/441-1.json"
        assert not json.loads(evidence.read_text())["pr_url"]
        # Model loss of disposable run metadata as well as the stolen claim.
        # Admission must refuse independently of reliable liveness.
        module.clear_run_state(tmp_path, 441)
        if crash:
            process.terminate()
            process.join(10)
            assert not process.is_alive()
        replacement, calls, worktree = run_attempt(2)
        if not fenced:
            # Without the fence the replacement is admitted and publishes again.
            assert replacement.status == "completed", replacement.reason
            assert replacement.attempt == 2
            assert ["chainlink", "locks", "claim", "441"] in calls
            assert publications.value == 2
        else:
            # The fence never admits a replacement attempt or a second PR.
            assert publications.value == 1
            assert replacement.attempt == 1
            assert ["chainlink", "locks", "claim", "441"] not in calls
            assert not any(isinstance(call, list) and call[:3] == ["git", "clone", "--local"] for call in calls)
            assert not worktree.exists()
            assert not (tmp_path / "state/worklink/evidence/441-2.json").exists()
            if crash:
                # The dead original's request is observed at the provider and
                # its PR adopted for the original attempt; the fence retires.
                assert replacement.status == "completed", replacement.reason
                assert replacement.pr_url == pr_url
                assert json.loads(evidence.read_text())["pr_url"] == pr_url
                assert not marker.exists()
                assert read_pr_ledger(tmp_path)["pending_leaves"] == {}
            else:
                # The live original's in-flight request holds the provider-open
                # lock: the replacement is refused before any tracker access.
                assert replacement.status == "refused"
                assert os.strerror(errno.EAGAIN) in replacement.reason
                assert replacement.checkout is None
                assert not any(
                    isinstance(call, list) and (
                        call[:2] == ["chainlink", "locks"]
                        or call[:3] in [
                            ["chainlink", "issue", "label"],
                            ["chainlink", "issue", "unlabel"],
                            ["chainlink", "issue", "comment"],
                        ]
                    ) for call in calls
                )
                assert marker.exists()
        if not crash:
            finish.set()
            process.join(10)
            assert process.exitcode == 0
            assert results.get(timeout=5) == "completed"
            assert publications.value == (1 if fenced else 2)
            if fenced:
                # Completed evidence takes over: the original retires its fence.
                assert json.loads(evidence.read_text())["pr_url"] == pr_url
                assert not marker.exists()
                assert read_pr_ledger(tmp_path)["pending_leaves"] == {}
    finally:
        if not crash:
            finish.set()
        process.join(10)
        if process.is_alive():
            process.terminate()
            process.join(10)
        results.close()


@pytest.mark.parametrize("failure", [
    "push", "pr", "intent", "intent-sync", "existing-intent", "evidence-read",
    "evidence-list", "corrupt-evidence", "invalid-json", "completed-evidence",
])
def test_publication_fence_failures_and_retry(tmp_path: Path, monkeypatch, failure) -> None:
    """The fence holds from preparation; exact recovery, not the failed run, retires it.

    A failure before the provider request leaves a ``prepared`` protected open
    (and its marker, once written) that the next run's recovery retires before
    admitting a fresh attempt. After the request, the open stays fenced until
    the provider's answer is observed: an observed PR is adopted for the
    original attempt, never duplicated; a request with no observed PR stays
    fenced. Evidence-scan failures precede preparation and leave no fence.
    """
    import mimir_cultivate.worklink.orchestrator as module
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, base_runner = _orchestrator_runner(repo, worktree)
    provider = ProviderPullRequests(tmp_path / "provider-pulls.jsonl")
    pr_url = "https://github.com/jasoncarreira/mimir/pull/999"
    publications = []
    fail = True
    original_read = Path.read_text
    original_iterdir = Path.iterdir
    original_fsync = os.fsync
    original_link = os.link
    original_write = module._write_evidence
    fence_scan = module._leaf_publication.__wrapped__.__code__

    def link(source, target, *args, **kwargs):
        # The marker's exclusive creation: link a complete file into place.
        if fail and failure == "intent" and Path(target).parent.name == "publications":
            raise PermissionError("intent storage unavailable")
        return original_link(source, target, *args, **kwargs)

    def read_path(path, *args, **kwargs):
        if fail and path.name == "441-0.json":
            if failure == "evidence-read":
                raise PermissionError("evidence storage unavailable")
            if failure == "corrupt-evidence":
                return "{}"
            if failure == "invalid-json":
                return "{"
        return original_read(path, *args, **kwargs)

    def list_paths(path):
        # Only the fence's own scan of every attempt's evidence.
        if (fail and failure == "evidence-list" and path.name == "evidence"
                and sys._getframe(1).f_code is fence_scan):
            raise PermissionError("evidence listing unavailable")
        return original_iterdir(path)

    failed_syncs = []

    def sync(fd):
        # Exactly the linked marker's durability sync fails. A continuing
        # outage would also fail this attempt's own failure routing and leave
        # the fake gate's handle (not a valid worker pointer) behind, which
        # refuses the retry for a reason unrelated to the fence.
        if fail and failure == "intent-sync" and intent.exists() and not failed_syncs:
            failed_syncs.append(fd)
            raise OSError("intent sync unavailable")
        return original_fsync(fd)

    def write_evidence(home, evidence, **kwargs):
        if fail and failure == "completed-evidence" and evidence.pr_url:
            raise OSError("completed evidence unavailable")
        return original_write(home, evidence, **kwargs)

    monkeypatch.setattr(os, "link", link)
    monkeypatch.setattr(Path, "read_text", read_path)
    monkeypatch.setattr(Path, "iterdir", list_paths)
    monkeypatch.setattr(os, "fsync", sync)
    monkeypatch.setattr(module, "_write_evidence", write_evidence)
    evidence_dir = tmp_path / "state/worklink/evidence"
    evidence_dir.mkdir(parents=True)
    (evidence_dir / "441-0.json").write_text('{"status":"failed"}')
    intent = tmp_path / "state/worklink/publications/441.json"
    if failure == "existing-intent":
        intent.parent.mkdir(parents=True)
        intent.write_text("{corrupt intent")

    def runner(args, **kwargs):
        if isinstance(args, list):
            answer = provider.answer(args)
            if answer is not None:
                calls.append(args)
                return answer
            if args == ["git", "-C", str(worktree), "rev-parse", "--verify", "HEAD^{commit}"]:
                return cp(args, stdout=f"{LEAF_HEAD_SHA}\n")
            if args[:3] == ["gh", "pr", "create"]:
                publications.append(args)
                if fail and failure == "pr":
                    return cp(args, returncode=1, stderr="ambiguous remote failure")
                created = base_runner(args, **kwargs)
                provider.record(args, created.stdout)
                return created
            if fail and failure == "push" and args[3:4] == ["push"]:
                return cp(args, returncode=1, stderr="push rejected")
        return base_runner(args, **kwargs)

    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())
    orchestrator = WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry)
    result = asyncio.run(orchestrator.run(441, backend_name="fake", test_command="echo ok"))
    if failure == "existing-intent":
        assert result.status == "refused"
        assert result.reason == "publication_intent_exists"
        assert result.attempt is None
        assert result.checkout is None
        assert not worktree.exists()
        assert not (evidence_dir / "441-1.json").exists()
        assert not any(
            isinstance(call, list) and (
                call[:2] == ["chainlink", "locks"]
                or call[:3] in [
                    ["chainlink", "issue", "label"],
                    ["chainlink", "issue", "unlabel"],
                    ["chainlink", "issue", "comment"],
                    ["git", "clone", "--local"],
                ]
            ) for call in calls
        )
    else:
        assert result.status in {"blocked", "failed"}
    assert len(publications) == (1 if failure in {"pr", "completed-evidence"} else 0)
    # The fence exists from preparation, before the push; evidence-scan
    # failures precede preparation. A failed run never retires its own fence.
    prepared = failure in {"push", "intent", "intent-sync"}
    assert intent.exists() == (failure in {"push", "pr", "intent-sync", "completed-evidence", "existing-intent"})
    ledger = read_pr_ledger(tmp_path)
    stage = (ledger["pending_leaves"].get("441/1") or {}).get("open_stage")
    assert stage == ("prepared" if prepared else "sending" if failure == "pr" else None)
    assert ("441/1" in ledger["leaf_bindings"]) == (failure == "completed-evidence")
    assert len(failed_syncs) == (failure == "intent-sync")
    fail = False
    # One tracker: the retry reads the claim history the first run posted.
    issue = json.loads(ISSUE_JSON)
    issue["comments"] = [
        call[-1] for call in calls
        if isinstance(call, list) and call[:4] == ["chainlink", "issue", "comment", "441"]
    ]
    next_attempt = 1 if failure == "existing-intent" else 2
    worktree = worktree.with_name(f"441-{next_attempt}")
    calls, base_runner = _orchestrator_runner(repo, worktree, issue_json=json.dumps(issue))
    retried = asyncio.run(orchestrator.run(441, backend_name="fake", test_command="echo ok"))
    ledger = read_pr_ledger(tmp_path)
    if failure in {"existing-intent", "pr"}:
        assert retried.status == "refused"
        assert not worktree.exists()
        assert retried.checkout is None
        assert "worklink:ready" in issue["labels"]
        assert not (evidence_dir / f"441-{next_attempt}.json").exists()
        assert not _admission_effects(calls)
        assert intent.exists()
        if failure == "existing-intent":
            # An unknown marker with no protected open still fences as before.
            assert retried.reason == "publication_intent_exists"
            assert retried.attempt is None
            assert not any(isinstance(call, list) and call[:2] == ["chainlink", "locks"] for call in calls)
        else:
            # The provider shows no PR for the ambiguous request, which is not
            # proof that none will appear: the original attempt stays fenced.
            assert retried.reason == "provider effect is unresolved; keep leaf publication fenced"
            assert retried.attempt == 1
            assert ledger["pending_leaves"]["441/1"]["open_stage"] == "sending"
    elif failure == "completed-evidence":
        # Recovery observes the provider's PR and completes the ORIGINAL attempt.
        assert retried.status == "completed", retried.reason
        assert retried.attempt == 1
        assert retried.pr_url == pr_url
        assert json.loads((evidence_dir / "441-1.json").read_text())["pr_url"] == pr_url
        assert ["chainlink", "locks", "claim", "441"] not in calls
        assert not any(isinstance(call, list) and call[:3] == ["git", "clone", "--local"] for call in calls)
        assert not worktree.exists()
        assert not (evidence_dir / f"441-{next_attempt}.json").exists()
        assert not intent.exists()
        assert ledger["pending_leaves"] == {}
    else:
        # Nothing reached the provider: recovery retires any prepared open and
        # its marker, then admits the next attempt, which publishes once.
        assert retried.status == "completed", retried.reason
        assert retried.attempt == next_attempt
        assert ["chainlink", "locks", "claim", "441"] in calls
        assert not intent.exists()
        assert ledger["pending_leaves"] == {}
    assert len(publications) == (0 if failure == "existing-intent" else 1)
    if failure in {"pr", "existing-intent"}:
        # Operator reconciliation: the creator and its children have stopped,
        # and GitHub confirms this deliberately rejected request created no PR.
        # A nonzero CLI exit alone was NOT enough to authorize this retry.
        calls, base_runner = _orchestrator_runner(
            repo, worktree, issue_json=json.dumps(issue),
        )
        if failure == "pr":
            # The protected pending open, not the marker, fences a sent request,
            # so deleting the marker no longer releases it (#2379 D1): the
            # operator's no-PR release verifies GitHub lists no PR in any state
            # for the request's branch, then discards the open and its marker.
            from mimir.cli import main
            from mimir_cultivate.worklink import autonomy, control

            monkeypatch.setattr(control, "_runner", lambda *_: runner)
            monkeypatch.setattr(autonomy, "chainlink_bin", lambda: "chainlink")
            with pytest.raises(SystemExit) as released:
                main(["worklink", "release-publication", "441", "--attempt", "1", "--no-pr",
                      "--reason", "GitHub lists no PR for the rejected request", "--home", str(tmp_path)])
            assert released.value.code == 0
            assert not intent.exists()
            assert read_pr_ledger(tmp_path)["pending_leaves"] == {}
            [audit] = [call[-1] for call in calls if isinstance(call, list)
                       and call[:4] == ["chainlink", "issue", "comment", "441"]]
            record = json.loads(audit.removeprefix("WORKLINK_PUBLICATION_RELEASED "))
            assert (record["attempt"], record["pr_url"], record["no_pr"]) == (1, None, True)
        else:
            # An unknown marker with no protected open: removing that exact
            # file remains the operator remedy.
            intent.unlink()
        reconciled = asyncio.run(orchestrator.run(
            441, backend_name="fake", test_command="echo ok",
        ))
        assert reconciled.status == "completed", reconciled.reason
        assert reconciled.attempt == next_attempt
        assert ["chainlink", "locks", "claim", "441"] in calls
        assert ["git", "clone", "--local", "--quiet", str(repo), str(worktree)] in calls
        assert len(publications) == (2 if failure == "pr" else 1)


def test_publication_fence_accepts_missing_evidence_directory(tmp_path: Path) -> None:
    from mimir_cultivate.worklink.orchestrator import _leaf_publication

    evidence_dir = tmp_path / "state/worklink/evidence"
    assert not evidence_dir.exists()
    with _leaf_publication(tmp_path, 441, 1):
        assert evidence_dir.is_dir()
        assert (tmp_path / "state/worklink/publications/441.json").is_file()
    assert not (tmp_path / "state/worklink/publications/441.json").exists()


def test_first_publication_creates_evidence_directory(tmp_path: Path) -> None:
    """A fresh home must publish on attempt one, without seeded evidence."""
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, runner = _orchestrator_runner(repo, worktree)
    evidence_dir = tmp_path / "state/worklink/evidence"
    assert not evidence_dir.exists()
    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())
    result = asyncio.run(WorklinkRunner(
        home=tmp_path, repo=repo, runner=runner, registry=registry,
    ).run(441, backend_name="fake", test_command="echo ok"))
    assert result.status == "completed", result.reason
    assert sum(c[:3] == ["gh", "pr", "create"] for c in calls if isinstance(c, list)) == 1
    evidence = json.loads((evidence_dir / "441-1.json").read_text())
    assert evidence["status"] == "completed"
    assert evidence["pr_url"] == result.pr_url
    assert result.pr_url
    assert not (tmp_path / "state/worklink/publications/441.json").exists()


def test_publication_fence_reads_older_completed_evidence(tmp_path: Path) -> None:
    """Late replacement passes latest-only admission, but cannot publish."""
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-3"
    issue = json.loads(ISSUE_JSON)
    issue["comments"] = [ClaimRecord(
        441, 2, "replacement", datetime(2020, 1, 1, tzinfo=UTC),
    ).to_comment()]
    calls, runner = _orchestrator_runner(repo, worktree, issue_json=json.dumps(issue))
    evidence_dir = tmp_path / "state/worklink/evidence"
    evidence_dir.mkdir(parents=True)
    (evidence_dir / "441-1.json").write_text(json.dumps({
        "status": "completed", "pr_url": "https://github.com/jasoncarreira/mimir/pull/999",
    }))
    (evidence_dir / "441-2.json").write_text('{"status":"failed"}')
    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())
    result = asyncio.run(WorklinkRunner(
        home=tmp_path, repo=repo, runner=runner, registry=registry,
    ).run(441, backend_name="fake", test_command="echo ok"))
    assert ["chainlink", "locks", "claim", "441"] in calls
    assert result.status == "blocked"
    assert "publication already recorded" in result.reason
    assert not any(c[:3] == ["gh", "pr", "create"] for c in calls if isinstance(c, list))


def test_publication_fence_allows_archived_closed_unmerged_pr(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, runner = _orchestrator_runner(repo, worktree)
    evidence_dir = tmp_path / "state/worklink/evidence"
    evidence_dir.mkdir(parents=True)
    (evidence_dir / "441-0.json.closed-unmerged").write_text(json.dumps({
        "status": "completed", "pr_url": "https://github.com/jasoncarreira/mimir/pull/998",
    }))
    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())
    result = asyncio.run(WorklinkRunner(
        home=tmp_path, repo=repo, runner=runner, registry=registry,
    ).run(441, backend_name="fake", test_command="echo ok"))
    assert result.status == "completed"
    assert sum(c[:3] == ["gh", "pr", "create"] for c in calls if isinstance(c, list)) == 1


def test_post_pr_comment_failure_does_not_demote_completed_run(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, base_runner = _orchestrator_runner(repo, worktree)
    pr_opened = False

    def runner(
        args: Sequence[str] | str,
        *,
        cwd: Path | None = None,
        text: bool = True,
        timeout: float = 1800,
    ) -> subprocess.CompletedProcess:
        nonlocal pr_opened
        if isinstance(args, list) and args[:3] == ["gh", "pr", "create"]:
            pr_opened = True
        if (
            pr_opened
            and isinstance(args, list)
            and args[:3] == ["chainlink", "issue", "comment"]
            and args[-1].startswith("WORKLINK_EVIDENCE ")
        ):
            calls.append(args)
            return cp(args, returncode=1, stderr="temporary Chainlink failure")
        return base_runner(args, cwd=cwd, text=text, timeout=timeout)

    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "completed"
    assert result.review_ready is True
    assert result.pr_url == "https://github.com/jasoncarreira/mimir/pull/999"
    assert result.reason == (
        "post-publication bookkeeping failed: evidence comment: temporary Chainlink failure"
    )
    assert ["chainlink", "issue", "label", "441", "worklink:review"] in calls
    assert ["chainlink", "issue", "label", "441", "worklink:failed"] not in calls
    assert ["chainlink", "issue", "label", "441", "worklink:ready"] not in calls
    evidence = json.loads(
        (tmp_path / "state" / "worklink" / "evidence" / "441-1.json").read_text(
            encoding="utf-8"
        )
    )
    assert evidence["status"] == "completed"
    assert evidence["pr_url"] == result.pr_url


def test_report_cleanup_failure_cannot_skip_lock_release_or_state_clear(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, runner = _orchestrator_runner(repo, worktree)
    report_dir = tmp_path / "executor-report"
    report_dir.mkdir()
    monkeypatch.setattr(
        "mimir_cultivate.worklink.orchestrator._make_executor_report_dir",
        lambda issue_id, attempt, *, worker_uid_drop=False: report_dir,
    )

    def deny_report_removal(path: Path) -> None:
        if path == report_dir:
            raise PermissionError("executor-owned report is not removable")

    monkeypatch.setattr(
        "mimir_cultivate.worklink.orchestrator.rmtree_missing_ok",
        deny_report_removal,
    )
    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "completed"
    assert ["chainlink", "locks", "release", "441"] in calls
    assert load_run_state(tmp_path, 441) is None


@pytest.mark.parametrize(
    ("outcome", "expected"),
    [
        ("success", "completed"), ("gate_failure", "failed"),
        ("blocked", "blocked"), ("failed", "failed"),
        ("backend_exception", "failed"), ("finalize_exception", "failed"),
        ("timeout", "failed"), ("stop", "stopped"),
        ("cancel", "cancelled"),
    ],
)
def test_attempt_removes_executor_basetemp_on_every_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest,
    outcome: str, expected: str,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orch

    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, base_runner = _orchestrator_runner(repo, worktree)
    report = tmp_path / "executor-report"
    basetemp = _gate_tmp_directory(report)
    request.addfinalizer(lambda: shutil.rmtree(basetemp) if basetemp.is_dir() else None)
    monkeypatch.setattr(orch, "_make_executor_report_dir", lambda *a, **kw: report)

    class PytestCompute(FakeCompute):
        async def wait(self, handle: LaunchHandle, timeout_s: int) -> ComputeResult:
            options = shlex.split(self.specs[0].env["PYTEST_ADDOPTS"])
            path = Path(next(opt.split("=", 1)[1] for opt in options if opt.startswith("--basetemp=")))
            assert path == basetemp
            path.mkdir()
            (path / "popen-gw0").mkdir()
            (path / "popen-gw0" / "worker.txt").write_text("pytest data")
            report.mkdir(exist_ok=True)
            (report / "junit.xml").write_text(
                '<testsuite tests="1" failures="0" errors="0" skipped="0" />'
            )
            if outcome == "backend_exception":
                raise RuntimeError("backend wait failed")
            if outcome == "cancel":
                raise asyncio.CancelledError()
            return ComputeResult(
                exit_code=124 if outcome in {"timeout", "stop"} else 0,
                stdout="ok", stderr="",
            )

    class PytestBackend(FakeBackend):
        async def interpret(self, order: WorkOrder, result: object) -> RawResult:
            if outcome == "finalize_exception":
                raise RuntimeError("finalize failed")
            if outcome == "blocked":
                return RawResult(0, order.transcript_root / "fake.json", "blocked", None,
                                 blocked_reason="waiting for operator")
            if outcome == "failed":
                return RawResult(1, order.transcript_root / "fake.json", "failed", "build failed")
            if outcome == "timeout":
                return RawResult(124, order.transcript_root / "fake.json", "failed", "timed out")
            return await super().interpret(order, result)

    def runner(args: Sequence[str] | str, **kwargs: Any) -> subprocess.CompletedProcess:
        if isinstance(args, str) and "pytest -q" in args:
            return cp(args, returncode=1 if outcome == "gate_failure" else 0,
                      stdout="gate failed" if outcome == "gate_failure" else "ok")
        return base_runner(args, **kwargs)

    if outcome == "stop":
        monkeypatch.setattr(orch, "operator_stop_requested", lambda *a: True)
    registry = BackendRegistry(WorklinkConfig())
    registry.register(PytestBackend())
    compute = PytestCompute(shared_filesystem=True)
    registry.select_compute = lambda **kw: compute
    run = WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
        441, backend_name="fake", test_command="pytest -q"
    )
    if outcome == "cancel":
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(run)
    else:
        result = asyncio.run(run)
        assert result.status == expected
    assert compute.specs
    if outcome != "cancel":
        assert ["chainlink", "locks", "release", "441"] in calls
    assert not basetemp.exists()
    assert not report.exists()


@pytest.mark.parametrize("leaf", ["symlink", "file"])
def test_attempt_refuses_unsafe_executor_basetemp_leaf(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, leaf: str,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orch

    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    _, runner = _orchestrator_runner(repo, worktree)
    report = tmp_path / "executor-report"
    basetemp = _gate_tmp_directory(report)
    target = tmp_path / "untouched"
    target.mkdir()
    (target / "sentinel").write_text("safe")
    if leaf == "symlink":
        basetemp.symlink_to(target, target_is_directory=True)
    else:
        basetemp.write_text("not a directory")
    monkeypatch.setattr(orch, "_make_executor_report_dir", lambda *a, **kw: report)
    events: list[dict[str, Any]] = []
    monkeypatch.setattr(orch, "_log_event", lambda event, **kw: events.append({"event": event, **kw}))
    removed: list[Path] = []
    original_remove = orch.rmtree_missing_ok

    def remove(path: Path) -> None:
        removed.append(path)
        original_remove(path)

    monkeypatch.setattr(orch, "rmtree_missing_ok", remove)
    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())
    try:
        result = asyncio.run(WorklinkRunner(
            home=tmp_path, repo=repo, runner=runner, registry=registry,
        ).run(441, backend_name="fake", test_command="pytest -q"))
        assert result.status == "completed"
        assert basetemp.is_symlink() if leaf == "symlink" else basetemp.is_file()
        assert (target / "sentinel").read_text() == "safe"
        assert basetemp not in removed
        assert any(e.get("cleanup") == "executor_basetemp" for e in events)
    finally:
        basetemp.unlink()


@pytest.mark.parametrize("cleanup_failure", [False, True])
def test_worker_attempt_removes_private_basetemp_via_worker_command(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest,
    cleanup_failure: bool,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orch
    from mimir_cultivate.worklink.compute import LocalSubprocessComputeBackend

    repo = tmp_path / "repo"
    checkout = repo.parent / ".worklink" / repo.name / "441-1"
    checkout.mkdir(parents=True)
    calls, runner = _orchestrator_runner(repo, checkout)
    report = tmp_path / "executor-report"
    report.mkdir()
    basetemp = _gate_tmp_directory(report)
    request.addfinalizer(lambda: shutil.rmtree(basetemp) if basetemp.is_dir() else None)
    worker_commands: list[WorkSpec] = []
    events: list[dict[str, Any]] = []
    monkeypatch.setattr(orch, "_log_event", lambda event, **kw: events.append({"event": event, **kw}))
    monkeypatch.setattr(orch, "_make_executor_report_dir", lambda *a, **kw: report)
    original_remove = orch.rmtree_missing_ok

    def controller_remove(path: Path) -> None:
        assert path != basetemp, "private basetemp must be removed by the worker"
        original_remove(path)

    monkeypatch.setattr(orch, "rmtree_missing_ok", controller_remove)
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    monkeypatch.setattr(orch, "get_identities", lambda: SimpleNamespace(worklink_uid=4242))
    monkeypatch.setattr(orch, "_create_backend_checkout", lambda *a, **kw: CheckoutLease(
        441, 1, repo, checkout, "issue/441-a1", "main", isolated_checkout=True,
    ))
    monkeypatch.setattr(orch.ControllerGitPublication, "capture", lambda *a, **kw: SimpleNamespace(close=lambda: None))

    class WorkerCompute(FakeCompute):
        name = "opencode_daemon"

        async def launch(self, spec: WorkSpec) -> LaunchHandle:
            if spec.local_argv and spec.local_argv[0] == "/bin/sh":
                worker_commands.append(spec)
            handle = await super().launch(spec)
            if spec.local_argv is None:
                # The builder is a daemon session: its committed run state must
                # carry a valid session identity and launch generation.
                sid = f"ses_fixture_{len(self.specs)}"
                return LaunchHandle(self.name, sid, opencode_session_id=sid, launch_generation="generation")
            return handle

        async def _launch_contained(self, spec: WorkSpec, argv: tuple[str, ...]) -> LaunchHandle:
            # Cultivate runs gate commands through the contained launcher.
            assert argv == tuple(spec.local_argv)
            return await self.launch(spec)

        async def wait(self, handle: LaunchHandle, timeout_s: int) -> ComputeResult:
            spec = self.specs[-1]
            if spec in worker_commands:
                if cleanup_failure:
                    return ComputeResult(1, "", "cleanup denied")
                child = subprocess.run(spec.local_argv, cwd=checkout, capture_output=True, text=True)
                return ComputeResult(child.returncode, child.stdout, child.stderr)
            options = shlex.split(spec.env["PYTEST_ADDOPTS"])
            assert Path(next(o.split("=", 1)[1] for o in options if o.startswith("--basetemp="))) == basetemp
            basetemp.mkdir(mode=0o700)
            (basetemp / "popen-gw0").mkdir()
            return ComputeResult(1, "", "build failed")

    class WorkerBackend(FakeBackend):
        name = "opencode"

        def capabilities(self):
            from mimir_cultivate.worklink.execution_policy import OPENCODE_LEAF
            return Caps("coding-cli", False, False, False, "opencode", OPENCODE_LEAF)

        async def invoke_with_startup_retry(self, invoke: Any, **kwargs: Any) -> ComputeResult:
            return await invoke()

        async def interpret(self, order: WorkOrder, result: ComputeResult) -> RawResult:
            return RawResult(1, order.transcript_root / "fake.json", "failed", "build failed")

    bound = WorkerCompute(shared_filesystem=True)

    def daemon_compute(*, report_home=None):
        assert report_home is None or report_home == tmp_path
        return bound

    monkeypatch.setattr("mimir_cultivate.worklink.compute.OpenCodeDaemonComputeBackend", daemon_compute)
    monkeypatch.setattr(orch, "OpenCodeBackend", WorkerBackend)
    monkeypatch.setattr(LocalSubprocessComputeBackend, "for_path_checkout", classmethod(lambda cls, uid: bound))
    registry = BackendRegistry(WorklinkConfig())
    registry.register(WorkerBackend())
    registry.select_compute = lambda **kw: LocalSubprocessComputeBackend()
    result = asyncio.run(WorklinkRunner(
        home=tmp_path, repo=repo, runner=runner, registry=registry,
    ).run(441, backend_name="opencode", test_command="pytest -q"))

    assert result.status == "failed"
    assert ["chainlink", "locks", "release", "441"] in calls
    assert len(worker_commands) == 1
    assert worker_commands[0].local_argv[:2] == ("/bin/sh", "-c")
    assert str(basetemp) in worker_commands[0].local_argv[2]
    assert basetemp.exists() is cleanup_failure
    assert any(e.get("cleanup") == "executor_basetemp" for e in events) is cleanup_failure


@pytest.mark.parametrize("leaf", ["directory", "missing", "symlink", "file"])
def test_configured_executor_scratch_cleanup_delegates_private_parent_checks(tmp_path, monkeypatch, leaf):
    from dataclasses import replace
    from mimir_cultivate.worklink import identities
    import mimir_cultivate.worklink.orchestrator as orch

    root = tmp_path / "scratch"
    root.mkdir(mode=0o700)
    worker = replace(identities.get_identities(), worklink_uid=os.getuid())
    monkeypatch.setattr(identities, "get_identities", lambda: worker)
    monkeypatch.setenv("MIMIR_WORKLINK_GATE_TMPDIR", str(root))
    reports = tmp_path / "reports"
    tree = orch._gate_tmp_directory(reports)
    outside = tmp_path / "untouched"
    outside.mkdir()
    (outside / "sentinel").write_text("safe")
    if leaf == "directory":
        tree.mkdir()
        (tree / "pytest").mkdir()
        (tree / "tempfile").write_text("scratch")
    elif leaf == "symlink":
        tree.symlink_to(outside, target_is_directory=True)
    elif leaf == "file":
        tree.write_text("not a directory")
    original = Path.lstat

    def private_lstat(path, *args, **kwargs):
        if path == tree:
            raise PermissionError("worker-only scratch parent")
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "lstat", private_lstat)
    commands = []
    events = []

    async def worker_command(command, **kwargs):
        commands.append(command)
        child = subprocess.run(command, shell=True, capture_output=True, text=True)
        return ComputeResult(child.returncode, child.stdout, child.stderr)

    monkeypatch.setattr(orch, "_run_compute_gate", worker_command)
    monkeypatch.setattr(orch, "_log_event", lambda event, **kwargs: events.append(kwargs))
    asyncio.run(orch._remove_executor_basetemp_best_effort(
        reports, worker_uid_drop=True, compute=object(), spec=WorkSpec(
            2142, 1, "url", "main", "branch", "prompt", None, "pytest", "opencode", 30,
        ), checkout=tmp_path, issue_id=2142, attempt=1,
    ))
    assert len(commands) == 1
    assert (outside / "sentinel").read_text() == "safe"
    if leaf in {"symlink", "file"}:
        assert os.path.islink(tree) if leaf == "symlink" else tree.is_file()
        assert events and events[0]["error"] == "worker executor basetemp cleanup failed"
    else:
        assert not tree.exists()
        assert events == []


@pytest.mark.parametrize("interruption", [asyncio.CancelledError, KeyboardInterrupt, SystemExit])
@pytest.mark.parametrize("via_cli", [False, True])
def test_interrupted_claim_is_reapable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, interruption: type[BaseException],
    via_cli: bool,
) -> None:
    if via_cli:
        import importlib.util

        if {"cultivate", "all"}.intersection(os.environ.get("MIMIR_PLUGINS", "").split(",")):
            assert importlib.util.find_spec("mimir_cultivate") is not None
        pytest.importorskip("mimir_cultivate")
        pytest.importorskip("mimir_cultivate.commands")
        import mimir_cultivate.worklink.orchestrator as orchestrator
        from mimir_cultivate.worklink.backends.registry import BackendRegistry, WorklinkConfig, WorklinkDefaults
        from mimir_cultivate.worklink.claims import ChainlinkClaims
        from mimir_cultivate.worklink.run_state import load_run_state
        WorklinkRunner = orchestrator.WorklinkRunner
        monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    else:
        import mimir_cultivate.worklink.orchestrator as orchestrator
        from mimir_cultivate.worklink.backends.registry import BackendRegistry, WorklinkConfig, WorklinkDefaults
        from mimir_cultivate.worklink.claims import ChainlinkClaims
        from mimir_cultivate.worklink.run_state import load_run_state
        WorklinkRunner = orchestrator.WorklinkRunner
    from mimir.cli import main

    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, base_runner = _orchestrator_runner(repo, worktree)
    labels = {"worklink", "worklink:ready"}
    held = False
    locks = TrackerLocks()
    events: list[tuple[str, dict[str, Any]]] = []
    error = interruption("operator interrupted")

    def runner(args, **kwargs):
        nonlocal held
        if isinstance(args, list) and args[:2] == ["chainlink", "locks"]:
            if args[2] == "claim":
                held = True
                locks.acquire(args[3])
            elif args[2] == "release":
                held = False
                locks.release(args[3])
            elif args[2] == "list":
                return locks.listing(args)
        if isinstance(args, list) and args[:2] == ["chainlink", "issue"]:
            if args[2] == "label":
                labels.add(args[4])
            elif args[2] == "unlabel":
                labels.discard(args[4])
            elif args[2] == "show":
                # The base tracker carries the posted comments; labels are modeled here.
                issue = json.loads(base_runner(args, **kwargs).stdout)
                issue["labels"] = sorted(labels)
                return cp(args, stdout=json.dumps(issue))
        return base_runner(args, **kwargs)

    class InterruptedCompute(FakeCompute):
        async def launch(self, spec):
            assert held and "worklink:in-progress" in labels
            assert load_run_state(tmp_path, 441) is not None
            raise error

    registry = BackendRegistry(
        WorklinkConfig(defaults=WorklinkDefaults(compute_backend="fake_compute"))
    )
    registry.register(FakeBackend())
    registry.register_compute(InterruptedCompute())
    monkeypatch.setattr(orchestrator, "_log_event", lambda event, **fields: events.append((event, fields)))

    async def invoke():
        # Catch inside the root coroutine so asyncio does not special-case KeyboardInterrupt.
        with pytest.raises(interruption) as caught:
            await WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
                441, backend_name="fake", test_command="echo ok"
            )
        assert caught.value is error

    if via_cli:
        # Own the dispatch binding where the CLI looks it up, even when an
        # earlier import captured another caller's replacement.
        from mimir_cultivate import commands

        monkeypatch.setattr(commands, "run_worklink", run_worklink)
        monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *_: runner)
        monkeypatch.setattr(orchestrator, "BackendRegistry", lambda _: registry)
        with pytest.raises(interruption) as caught:
            main([
                "worklink", "run", "441", "--home", str(tmp_path), "--repo", str(repo),
                "--backend", "fake", "--test-command", "echo ok",
            ])
        assert caught.value is error
    else:
        asyncio.run(invoke())

    assert not ("worklink:in-progress" in labels and not held)
    assert load_run_state(tmp_path, 441) is not None
    event_name = "worklink_run_failed" if via_cli else "worklink_run_interrupted"
    failure = next(fields for event, fields in events if event == event_name)
    assert failure["issue_id"] == 441
    assert failure["attempt"] == 1
    records = claim_records_from_comments(
        call[4] for call in calls
        if isinstance(call, list) and call[:3] == ["chainlink", "issue", "comment"]
    )
    assert len(records) == 1
    claims = ChainlinkClaims(
        agent_id="reaper", runner=runner,
        clock=lambda: datetime.now(UTC) + timedelta(days=1),
    )
    assert claims.reap_stale_claims(records, ttl=timedelta(minutes=1)).reaped == records
    assert not held
    assert "worklink:in-progress" not in labels
    assert "worklink:ready" in labels


@pytest.mark.parametrize("interruption", [asyncio.CancelledError, KeyboardInterrupt, SystemExit])
def test_interrupted_claim_owns_preexisting_cli_dispatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, interruption: type[BaseException],
) -> None:
    from mimir_cultivate import commands

    def unrelated_dispatch(**kwargs):
        pytest.fail("interrupted-claim test used pre-existing CLI dispatch")

    monkeypatch.setattr(commands, "run_worklink", unrelated_dispatch)
    with monkeypatch.context() as owned:
        test_interrupted_claim_is_reapable(tmp_path, owned, interruption, via_cli=True)
    assert commands.run_worklink is unrelated_dispatch


@pytest.mark.parametrize("failure_step", ["unlabel", "label"])
@pytest.mark.parametrize("release_first", [False, True], ids=["fixed", "legacy-negative-control"])
def test_published_transition_failure_is_reaped_to_review(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure_step: str, release_first: bool,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink import control
    from mimir_cultivate.worklink.ci_recovery import resume_for_home
    from mimir_cultivate.worklink.claims import _ChainlinkContentionExhausted
    from mimir_cultivate.worklink.control import reconcile_run_states
    from mimir_cultivate.worklink.pr_ownership import bound_leaf_settlements

    repo = tmp_path / "repo"
    checkout = repo.parent / ".worklink" / repo.name / "441-1"
    calls, base_runner = _orchestrator_runner(repo, checkout)
    labels = {"worklink", "worklink:ready"}
    comments: list[str] = []
    held = False
    locks = TrackerLocks()
    published = False
    fail_transition = True

    def runner(args, **kwargs):
        nonlocal held, published
        if isinstance(args, list):
            if args[:3] == ["gh", "pr", "create"]:
                published = True
            if args[:2] == ["chainlink", "locks"]:
                if args[2] in {"claim", "steal"}:
                    held = True
                    locks.acquire(args[3])
                elif args[2] == "release":
                    held = False
                    locks.release(args[3])
                elif args[2] == "list":
                    return locks.listing(args)
            if args[:2] == ["chainlink", "issue"]:
                if published and fail_transition and args[2] == failure_step:
                    calls.append(args)
                    if failure_step == "unlabel":
                        # Exhaustion raises even for transition's check=False unlabels.
                        raise _ChainlinkContentionExhausted("contention exhausted")
                    return cp(args, returncode=1, stderr="label add failed")
                if args[2] == "label":
                    labels.add(args[4])
                elif args[2] == "unlabel":
                    labels.discard(args[4])
                elif args[2] == "comment":
                    comments.append(args[4])
                elif args[2] == "show":
                    issue = json.loads(ISSUE_JSON)
                    issue.update(labels=sorted(labels), comments=comments)
                    return cp(args, stdout=json.dumps(issue))
                elif args[2] == "list":
                    return cp(args, stdout=json.dumps(
                        [{"id": 441}] if args[args.index("--label") + 1] in labels else []
                    ))
        return base_runner(args, **kwargs)

    if release_first:
        original_transition = ChainlinkClaims.transition_issue

        def legacy_transition(self, issue_id, **kwargs):
            if published:
                # Reproduce the old finalizer's actual destructive operation,
                # before the same failing Chainlink mutation as the fixed case.
                assert orchestrator._release_issue_and_clear_run_state(
                    self, home=tmp_path, issue_id=issue_id, attempt=1,
                )
            return original_transition(self, issue_id, **kwargs)

        monkeypatch.setattr(ChainlinkClaims, "transition_issue", legacy_transition)

    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())
    result = asyncio.run(WorklinkRunner(
        home=tmp_path, repo=repo, runner=runner, registry=registry,
    ).run(441, backend_name="fake", test_command="echo ok"))
    assert result.status == "completed"
    assert result.pr_url
    assert "issue transition" in result.reason
    evidence = json.loads(result.evidence_path.read_text())
    assert evidence["pr_url"] == result.pr_url
    assert "worklink:review" not in labels
    assert ("worklink:in-progress" in labels) == (failure_step == "unlabel")
    assert held is not release_first
    retained = load_run_state(tmp_path, 441)
    if release_first:
        # The legacy finalizer released the lock and cleared the pointer first.
        assert retained is None
    else:
        # The recorded protected terminal decision keeps the publication's own
        # controller pointer (never a worker handle) until its settlement replays.
        assert retained is not None
        assert (retained.attempt, retained.phase, retained.handle_substrate) == (1, "claiming", "controller")
        assert retained.opencode_session_id is None and retained.shim_pid is None
        assert 441 in bound_leaf_settlements(tmp_path)
    expected_alive = [] if retained is None else [retained]
    labels_before = labels.copy()
    assert reconcile_run_states(tmp_path, runner=runner, git_runner=runner) == expected_alive
    assert labels == labels_before
    assert held is not release_first
    # A controller restart leaves the pointer's PID dead. Startup orphan
    # reconciliation must still neither release, relabel nor clear it.
    with monkeypatch.context() as restarted:
        restarted.setattr(control, "process_is_alive", lambda state: False)
        assert reconcile_run_states(tmp_path, runner=runner, git_runner=runner) == expected_alive
    assert labels == labels_before
    assert held is not release_first
    assert load_run_state(tmp_path, 441) == retained

    claims = ChainlinkClaims(
        agent_id="reaper", home_path=tmp_path, runner=runner, max_attempts=1,
        clock=lambda: datetime.now(UTC) + timedelta(days=1),
    )
    history = claim_records_from_comments(comments)
    # The controller gate now yields to the finalization heartbeat. Its comment
    # refreshes the SAME claim; it is not a second admission or a reaper record.
    # Keep the exact single-admission guard and validate every refresh rather
    # than weakening the history length assertion to allow arbitrary records.
    admissions = [record for record in history if record.heartbeat_at is None]
    assert len(admissions) == 1
    admission = admissions[0]
    heartbeats = [record for record in history if record.heartbeat_at is not None]
    assert heartbeats
    assert all(replace(record, heartbeat_at=None) == admission for record in heartbeats)
    assert all(record.heartbeat_at >= admission.claimed_at for record in heartbeats)
    assert claims.attempts_used(comments) == 1
    # reap_home selects the latest liveness anchor, not every historical comment.
    records = [max(heartbeats, key=lambda record: record.heartbeat_at)]
    if release_first:
        fail_transition = False
        assert claims.reap_home(ttl=timedelta(minutes=1)).reaped == []
        assert claims.reap_stale_claims(records, ttl=timedelta(minutes=1)).skipped == {
            "lock_not_held": 1,
        }
        assert "worklink:review" not in labels
        return

    # The live claim is not recoverable yet, even with completed evidence.
    claims.clock = lambda: datetime.now(UTC)
    assert claims.reap_home(ttl=timedelta(minutes=1)).reaped == []
    assert held
    claims.clock = lambda: datetime.now(UTC) + timedelta(days=1)
    # A second transition failure during recovery must also retain discovery.
    with pytest.raises(RuntimeError):
        claims.reap_home(ttl=timedelta(minutes=1))
    assert held
    fail_transition = False
    assert claims.reap_home(ttl=timedelta(minutes=1)).reaped == records
    assert labels == {"worklink", "worklink:review"}
    assert not held
    # The reaper never read the retained pointer. CI recovery replays the
    # protected settlement against the routed issue and retires it.
    assert load_run_state(tmp_path, 441) == retained
    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *args, **kwargs: runner)
    asyncio.run(resume_for_home(tmp_path))
    assert load_run_state(tmp_path, 441) is None
    assert 441 not in bound_leaf_settlements(tmp_path)
    assert labels == {"worklink", "worklink:review"}
    assert not held
    assert reconcile_run_states(tmp_path, runner=runner, git_runner=runner) == []
    assert labels == {"worklink", "worklink:review"}
    assert sum(isinstance(c, list) and c[:3] == ["gh", "pr", "create"] for c in calls) == 1
    assert calls.index(["chainlink", "issue", "label", "441", "worklink:review"]) < calls.index(
        ["chainlink", "locks", "release", "441"]
    )


def test_bounded_timeout_routes_failure_before_releasing_lock(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    (tmp_path / "worklink.yaml").write_text(
        "defaults:\n  timeout_s: 1\n  reaper_ttl_s: 2\n",
        encoding="utf-8",
    )
    calls, base_runner = _orchestrator_runner(repo, worktree)
    held_locks = TrackerLocks()

    def runner(
        args: Sequence[str] | str,
        *,
        cwd: Path | None = None,
        text: bool = True,
    ) -> subprocess.CompletedProcess:
        if isinstance(args, list) and args[:3] == ["chainlink", "locks", "claim"]:
            calls.append(args)
            held_locks.acquire(args[3])
            return cp(args)
        if isinstance(args, list) and args[:3] == ["chainlink", "locks", "release"]:
            calls.append(args)
            held_locks.release(args[3])
            return cp(args)
        if args == ["chainlink", "locks", "list", "--json"]:
            return held_locks.listing(args)
        return base_runner(args, cwd=cwd, text=text)

    class TimeoutCompute(FakeCompute):
        async def wait(self, handle: LaunchHandle, timeout_s: int) -> ComputeResult:
            await asyncio.sleep(timeout_s)
            return ComputeResult(
                exit_code=-9,
                stdout="",
                stderr="build timed out",
                timed_out=True,
            )

    class TimeoutBackend(FakeBackend):
        async def interpret(self, order: WorkOrder, result: object) -> RawResult:
            assert isinstance(result, ComputeResult)
            assert result.timed_out is True
            return RawResult(-9, order.transcript_root / "timeout.json", "timeout", "build timed out")

    compute = TimeoutCompute(shared_filesystem=True)
    registry = BackendRegistry(
        WorklinkConfig(defaults=WorklinkDefaults(compute_backend="fake_compute"))
    )
    registry.register(TimeoutBackend())
    registry.register_compute(compute)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "failed"
    claims = ChainlinkClaims(agent_id="test", runner=lambda args: runner(args))
    assert claims.active_worklink_lock_count() == 0
    release = ["chainlink", "locks", "release", "441"]
    route = ["chainlink", "issue", "unlabel", "441", "worklink:in-progress"]
    # Routing must retain the reservation: a failed transition then remains
    # discoverable by the stale-lock reaper instead of becoming unlocked work.
    assert calls.index(route) < calls.index(release)
    assert load_run_state(tmp_path, 441) is None


@pytest.mark.parametrize("cause,wait_s,prior_releases,recurrence,snapshot_fails,expected", [
    ("base_budget", 0, 0, False, False, "failed"),
    ("credited_extension", 4.99, 0, False, False, "failed"),
    ("credited_extension", 5, 0, False, False, "lease_wait"),
    ("daemon_ceiling", 3.1, 0, False, False, "lease_wait"),
    ("credited_extension", 9, 2, False, False, "failed"),
    ("credited_extension", 7, 1, True, False, "failed"),
    pytest.param("credited_extension", 5, 0, False, True, "failed", id="snapshot-error"),
])
def test_builder_lease_timeout_classification_and_release_closure(
    tmp_path, monkeypatch, cause, wait_s, prior_releases, recurrence, snapshot_fails, expected,
):
    import mimir_cultivate.worklink.orchestrator as orch
    import mimir_cultivate.worklink.preserved as preservation
    from mimir_cultivate.worklink.claims import LEASE_WAIT_PREFIX, SHUTDOWN_ABORT_PREFIX, ShutdownAbortRecord
    from mimir_cultivate.worklink.dispatch_failures import (
        autonomous_dispatch_block_reason, dispatch_failure_state_dir, error_signature,
        load_failure_state, pending_failure_alerts, prior_builder_lease_hold, record_lease_wait_backoff,
    )
    from mimir_cultivate.worklink.lease_wait import BuilderTimeout
    from mimir_cultivate.worklink.preserved import preserved_ref

    checkout = tmp_path / "checkout"
    checkout.mkdir()
    calls, base_runner = _orchestrator_runner(tmp_path / "repo", checkout)
    comments = []
    for attempt in range(1, prior_releases + 1):
        prior = ClaimRecord(441, attempt, "agent", datetime.now(UTC))
        hold = ShutdownAbortRecord(441, attempt, "agent", prior.claimed_at, datetime.now(UTC))
        comments += [prior.to_comment(), LEASE_WAIT_PREFIX + hold.to_comment().removeprefix(SHUTDOWN_ABORT_PREFIX)]
    attempt = prior_releases + 1
    state_dir = dispatch_failure_state_dir(tmp_path)
    signature = error_signature(f"builder lease wait timeout:{cause}")
    if recurrence:
        record_lease_wait_backoff(
            state_dir, 441, attempt - 1, error="same cause with different elapsed time",
            signature=signature, preserved_ref=preserved_ref(441, attempt - 1),
        )
    claim = ClaimRecord(441, attempt, "agent", datetime.now(UTC))
    comments.append(claim.to_comment())

    def runner(args, **kwargs):
        if isinstance(args, list) and args[:3] == ["chainlink", "issue", "comment"]:
            comments.append(args[-1])
        return base_runner(args, **kwargs)

    events = []
    monkeypatch.setattr(orch, "_log_event", lambda event, **fields: events.append((event, fields)))
    claims = ChainlinkClaims(chainlink_bin="chainlink", agent_id="agent", runner=runner, home_path=tmp_path)
    monkeypatch.setattr(claims, "_issue_comments", lambda *_, **__: list(comments))
    ref = preserved_ref(441, attempt)
    if snapshot_fails:
        (checkout / "changed.txt").write_text("unpublished builder work", encoding="utf-8")

        def fail_snapshot(*args, **kwargs):
            raise OSError("snapshot storage temporarily unavailable")

        monkeypatch.setattr(preservation, "_checkout_git", fail_snapshot)
    else:
        monkeypatch.setattr(preservation, "load_preservation_state", lambda *_: {"status": "preserved"})
        monkeypatch.setattr(WorklinkRunner, "_preserve_unpublished_attempt", lambda *_: None)
    terminal = orch._TerminalClaimRelease(claims, tmp_path, 441, attempt)
    backend = FakeBackend(write_change=not snapshot_fails)
    order = WorkOrder(441, checkout, "build", None, 1, transcript_root=tmp_path / "transcripts")
    spec = backend.work_spec(order, attempt=attempt, repo_url="", base_ref="main",
                             branch="issue/441", test_command="echo ok")
    lease = CheckoutLease(441, attempt, tmp_path / "repo", checkout, "issue/441", "main", isolated_checkout=True)
    credited_s = min(wait_s, 3) if cause == "daemon_ceiling" else wait_s
    timeout = BuilderTimeout(cause, 10, credited_s, wait_s - credited_s)
    if snapshot_fails:
        assert timeout.lease_driven  # Same timeout as the successful snapshot control.
    result = asyncio.run(WorklinkRunner(home=tmp_path, repo=tmp_path / "repo", runner=runner)._finalize(
        issue=IssueContext(441, "Build", "Criteria", set()), claims=claims, claim_record=claim,
        attempt=attempt, config=WorklinkConfig(), backend=backend, compute=FakeCompute(),
        compute_result=ComputeResult(124, "", "", timed_out=True, lease_wait_s=wait_s,
                                     lease_extension_s=credited_s, run_duration_s=10, builder_timeout=timeout),
        order=order, lease=lease, spec=spec, started=datetime.now(UTC), test_cmd="echo ok",
        root_dirty_before=(), runner=runner, terminal_release=terminal, autonomous=True,
    ))
    assert result.status == expected
    state = load_failure_state(state_dir)
    ledger = (state["issues"]["441"] if expected == "failed" else state["lease_wait_backoffs"]["441"])
    assert ledger["attempt_consumed"] is (expected == "failed")
    assert ledger["active"] is (expected == "failed")
    assert claims.attempts_used(comments) == (0 if expected == "lease_wait" else 1)
    release = ["chainlink", "locks", "release", "441"]
    route = ["chainlink", "issue", "unlabel", "441", "worklink:in-progress"]
    assert calls.index(route) < calls.index(release)
    assert load_run_state(tmp_path, 441) is None
    assert result.evidence_path is not None
    evidence = json.loads(result.evidence_path.read_text())
    assert evidence["builder_lease_wait_s"] == wait_s
    failed, = [fields for event, fields in events if event == "worklink_run_failed"]
    for key in ("timeout_cause", "elapsed_s", "lease_wait_credited_s", "lease_wait_uncredited_s"):
        assert evidence[key] == failed[key] == getattr(timeout, key)
    assert evidence["failure_reason"] == failed["terminal_error"] == str(timeout)
    assert failed["failure_kind"] == ledger["failure_kind"]
    assert failed["attempt_consumed"] == ledger["attempt_consumed"]
    if snapshot_fails:
        snapshot = preservation.load_preservation_state(tmp_path, 441, attempt)
        assert snapshot["status"] == "retry_pending"
        assert "snapshot storage temporarily unavailable" in snapshot["error"]
        assert snapshot["ref"] is None
        assert not any(comment.startswith(LEASE_WAIT_PREFIX) for comment in comments)
        assert prior_builder_lease_hold(state_dir, 441, attempt + 1) == {}
        assert result.incident_recorded
        assert ledger["work_path"] == str(checkout)
        assert (checkout / "changed.txt").read_text(encoding="utf-8") == "unpublished builder work"
    if expected == "lease_wait":
        assert ledger["failure_kind"] == "lease_wait_timeout"
        assert pending_failure_alerts(state_dir)[1] == []
        retry_at = datetime.fromisoformat(ledger["retry_after"])
        assert autonomous_dispatch_block_reason(state_dir, 441, now=retry_at - timedelta(seconds=1))
        assert autonomous_dispatch_block_reason(state_dir, 441, now=retry_at) is None
        assert prior_builder_lease_hold(state_dir, 441, attempt + 1)["preserved_ref"] == ref
        assert prior_builder_lease_hold(state_dir, 441, attempt + 2) == {}
        assert failed["preserved_ref"] == ref
        assert not result.incident_recorded
    else:
        assert ledger["failure_kind"] == "operator_required"
        assert ["chainlink", "issue", "label", "441", "worklink:blocked"] in calls
        assert ["chainlink", "issue", "label", "441", "worklink:ready"] not in calls


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [
    "never-admitted", "create-timeout", "unverified-create", "observe-timeout", "unverified-observe", "provider-error",
])
async def test_leaf_session_admission_retry_budget(tmp_path, monkeypatch, failure):
    from mimir_cultivate.worklink import compute, orchestrator as orch
    from mimir_cultivate.worklink.backends.base import SessionError, SessionNotAdmittedError, SessionOutcome
    from mimir_cultivate.worklink.claims import SESSION_NOT_ADMITTED_PREFIX
    from mimir_cultivate.worklink.dispatch_failures import (
        autonomous_dispatch_block_reason, dispatch_failure_state_dir, failure_state_transaction,
        load_failure_state, pending_failure_alerts,
    )

    repo, checkout = tmp_path / "repo", tmp_path / "checkout"
    checkout.mkdir()
    calls, runner = _orchestrator_runner(repo, checkout, files_stdout="", track_claims=True)
    (tmp_path / "worklink.yaml").write_text(
        "defaults:\n  max_claim_attempts: 1\n  allow_autonomous_local_subprocess: true\n")
    monkeypatch.setenv("MIMIR_MODEL_SPEC", "openai:gpt-test")
    monkeypatch.setattr(orch, "_cultivate_selected", lambda: False)
    monkeypatch.setattr(orch, "_create_backend_checkout", lambda *args, attempt, **kwargs:
                        CheckoutLease(441, attempt, repo, checkout, f"issue/441-a{attempt}", "main",
                                      isolated_checkout=True))
    monkeypatch.setattr(orch.WorklinkRunner, "_preserve_unpublished_attempt", lambda *args: None)
    monkeypatch.setattr(orch, "_sweep_retained_attempts", lambda *args, **kwargs: None)
    monkeypatch.setattr(compute, "_heavy_lock_environment", lambda: {})
    monkeypatch.setattr(orch, "_request_tracker_transition", lambda *args, **kwargs: None)
    events = []
    monkeypatch.setattr(orch, "_log_event", lambda event, **fields: events.append((event, fields)))

    launches, observations = [], []
    message = ("OpenCode leaf session never admitted after 180.000s "
               "(admission_state=created, execution_state=pending, last_seq=0, input_id=None)")
    if failure in {"create-timeout", "unverified-create"}:
        message = "OpenCode leaf session never admitted: OpenCode session helper timed out under load"
    if failure in {"observe-timeout", "unverified-observe"}:
        message = "OpenCode session helper timed out under load; observation retries exhausted after 3 timeouts"

    class Client:
        async def session_create(self, request, **kwargs):
            assert request.kind == "leaf"
            sid = f"ses_fixture_{len(launches) + 1}"
            handle = LaunchHandle("opencode_daemon", sid, opencode_session_id=sid, launch_generation="generation")
            launches.append(handle)
            if failure in {"create-timeout", "unverified-create"}:
                raise SessionNotAdmittedError(uncertain=False, handle=handle, reason=message)
            return handle

        async def session_observe(self, handle):
            observations.append(handle)
            # A provider's error type alone cannot grant admission credit.
            error = SessionError("session_not_admitted", message)
            state = "not_admitted" if failure == "never-admitted" else "failed"
            if failure in {"observe-timeout", "unverified-observe"}:
                return SessionOutcome(handle.identifier, "incomplete", error=SessionError(
                    "session_observe_helper_timeout", message))
            return SessionOutcome(handle.identifier, state, error=error)

        async def session_cancel(self, handle):
            if failure in {"unverified-create", "unverified-observe"}:
                raise RuntimeError("no cancellation witness")

        async def session_release(self, handle):
            assert failure not in {"unverified-create", "unverified-observe"}

    daemon_compute = compute.OpenCodeDaemonComputeBackend(client=Client())
    monkeypatch.setattr(compute, "OpenCodeDaemonComputeBackend", lambda **kwargs: daemon_compute)
    claims = ChainlinkClaims(chainlink_bin="chainlink", agent_id="agent", runner=runner, home_path=tmp_path,
                             max_attempts=1)
    state_dir = dispatch_failure_state_dir(tmp_path)

    async def run():
        return await WorklinkRunner(home=tmp_path, repo=repo, runner=runner, agent_id="agent").run(
            441, backend_name="opencode", test_command="echo ok", autonomous=True)

    expected_retries = 2 if failure in {"never-admitted", "create-timeout"} else 0
    for index in range(expected_retries + 1):
        result = await run()
        attempt = index + 1
        deferred = index < expected_retries
        assert result.status == ("refused" if deferred else "failed"), result.reason
        assert result.attempt == len(launches) == attempt
        assert message in json.loads(result.evidence_path.read_text())["failure_reason"]
        ledger = load_failure_state(state_dir)["issues"]["441"]
        assert message in ledger["terminal_error"]
        assert ledger["failure_kind"] == ("session_not_admitted" if deferred else "operator_required")
        assert ledger["attempt_consumed"] == (not deferred)
        failure_event = [fields for event, fields in events if event == "worklink_run_failed"][-1]
        assert failure_event["attempt_consumed"] == (not deferred)
        comments = claims._issue_comments(441, strict=True)
        assert claims.attempts_used(comments) == (0 if deferred else 1)
        assert sum(comment.startswith(SESSION_NOT_ADMITTED_PREFIX) for comment in comments) == min(
            attempt, expected_retries)
        assert (load_run_state(tmp_path, 441) is not None) == (failure in {"unverified-create", "unverified-observe"})
        if deferred:
            assert ["chainlink", "issue", "label", "441", "worklink:ready"] in calls
            retry_at = datetime.fromisoformat(ledger["retry_after"])
            assert 441 in pending_failure_alerts(state_dir, now=retry_at - timedelta(seconds=1))[0]
            assert pending_failure_alerts(state_dir, now=retry_at - timedelta(seconds=1))[1] == []
            assert autonomous_dispatch_block_reason(state_dir, 441, now=retry_at) is None
            assert (await run()).attempt is None
            with failure_state_transaction(state_dir) as state:
                state["issues"]["441"]["retry_after"] = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
        else:
            assert ["chainlink", "issue", "label", "441", "worklink:blocked"] in calls
    assert observations == ([] if failure in {"create-timeout", "unverified-create"} else launches)


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", [
    "retired", "live", "unreadable", "cancel-unverified", "release-unverified", "ledger-self-heal",
    "known-session", "continuation", "continuation-unreadable",
    "helper-timeout", "socket-timeout", "unrelated-refusal", "stopped",
    "changed-at-handoff", "no-lock-at-handoff",
])
async def test_leaf_uncertain_admission_timeout(tmp_path, monkeypatch, scenario):
    from mimir_cultivate.worklink import autonomy, daemon_gate, identities, orchestrator as orch
    from mimir_cultivate.worklink.control import _mark_operator_stop
    from mimir_cultivate.worklink.dispatch_failures import (
        dispatch_failure_state_dir, failure_state_transaction, load_failure_state, pending_failure_alerts,
        record_failure,
    )
    from mimir_cultivate.worklink.worker_client import WorkerClient

    repo, checkout = tmp_path / "repo", tmp_path / "checkout"
    checkout.mkdir()
    calls, tracker = _orchestrator_runner(repo, checkout, files_stdout="", track_claims=True)
    (tmp_path / "worklink.yaml").write_text(
        "defaults:\n  max_claim_attempts: 1\n  allow_autonomous_local_subprocess: true\n")
    monkeypatch.setenv("MIMIR_MODEL_SPEC", "openai:gpt-test")
    monkeypatch.setattr(orch, "_cultivate_selected", lambda: False)
    monkeypatch.setattr(orch, "_create_backend_checkout", lambda *args, attempt, **kwargs:
                        CheckoutLease(441, attempt, repo, checkout, f"issue/441-a{attempt}", "main",
                                      isolated_checkout=True))
    preserved = []

    def preserve(self, claims, lease, *args):
        preserved.append((lease.issue_id, lease.attempt, lease.path))

    monkeypatch.setattr(orch.WorklinkRunner, "_preserve_unpublished_attempt", preserve)
    events = []
    monkeypatch.setattr(orch, "_log_event", lambda name, **fields: events.append(name))
    monkeypatch.setattr(orch, "_sweep_retained_attempts", lambda *args, **kwargs: None)
    monkeypatch.setattr(daemon_gate, "prepare_daemon_health",
                        lambda env: {"ok": True, "launch_generation": "fixture-generation"})
    monkeypatch.setattr(identities, "get_identities", lambda: SimpleNamespace(worklink_uid=os.getuid()))
    if scenario == "changed-at-handoff":
        monkeypatch.setattr(orch, "_require_admission_timeout_lock",
                            lambda *args: {"agent_id": TRACKER_LOCK_CLAIMANT, "claimed_at": "different-lock"})
    if scenario == "no-lock-at-handoff":
        monkeypatch.setattr(orch, "claim_lock_identity", lambda *args: None)

    labels = {"worklink:ready"}
    effects = []
    creates = probes = 0
    healthy = False
    unreadable = scenario in {"unreadable", "continuation-unreadable", "ledger-self-heal", "stopped"}
    continuation = scenario in {"continuation", "continuation-unreadable"}
    needs_recheck = unreadable or scenario in {"cancel-unverified", "release-unverified"}
    live = scenario in {"live", "known-session"} or (needs_recheck or continuation) and scenario != "stopped"
    session_id = "ses_timeout"
    extra_comment = None
    comment_after_cleanup = None
    fail_tracker_release = False

    def runner(args, **kwargs):
        if args == ["chainlink", "locks", "release", "441"] and fail_tracker_release:
            return cp(args, returncode=1, stderr="release denied")
        result = tracker(args, **kwargs)
        if args[:4] == ["chainlink", "issue", "show", "441"]:
            data = json.loads(result.stdout)
            data["labels"] = ["worklink", *sorted(labels)]
            if extra_comment:
                data["comments"].append(extra_comment)
            return cp(args, stdout=json.dumps(data))
        if args[:4] == ["chainlink", "issue", "label", "441"]:
            labels.add(args[-1])
            effects.append(args[-1])
        if args[:4] == ["chainlink", "issue", "unlabel", "441"]:
            labels.discard(args[-1])
        if args == ["chainlink", "locks", "release", "441"]:
            effects.append("locks_release")
        return result

    class Executor:
        def sendmsg(self, buffers, ancillary):
            self.request = json.loads(buffers[0])

        def recv(self, limit):
            nonlocal creates, probes, live, extra_comment
            request = self.request
            assert (request["issue"], request["path"], request["generation"]) == (
                441, str(checkout), "fixture-generation")
            operation, sid = request["op"], request.get("opencode_session_id")
            effects.append(operation)
            if operation == "session_create":
                creates += 1
                probes = 0
                if scenario == "retired":
                    live = True
                if continuation and creates == 1:
                    response = {"opencode_session_id": "ses_initial"}
                elif scenario == "unrelated-refusal":
                    response = {"admission_state": "refused"}
                elif scenario == "socket-timeout":
                    raise TimeoutError("create RPC reply lost")
                else:
                    response = {"session_timeout": "helper" if scenario == "helper-timeout" else "create"}
            elif operation == "session_observe" and sid is None:
                probes += 1
                if probes == 1 and scenario == "retired":
                    response = {"admission_state": "retained", "opencode_session_id": session_id,
                                "retained_admission_state": "admitted"}
                elif (probes == 1 and scenario != "known-session") or (unreadable and not healthy):
                    # A reply whose record cannot be trusted. Real recovery must
                    # keep the lock instead of interpreting it as absence.
                    response = {"admission_state": "absent", "unexpected_field": True}
                elif live:
                    response = {"admission_state": "retained", "opencode_session_id": session_id,
                                "retained_admission_state": "dispatching"}
                else:
                    response = {"admission_state": "absent"}
            elif operation == "session_observe":
                assert sid == "ses_initial"
                response = {"opencode_session_id": sid, "execution_state": "succeeded", "cancellation_state": "none"}
            elif operation == "session_cancel":
                assert sid in {"ses_initial", session_id}
                response = {"cancellation_state": "unverified" if scenario == "cancel-unverified" and not healthy
                            else "verified"}
            else:
                assert operation == "session_release" and sid in {"ses_initial", session_id}
                released = scenario != "release-unverified" or healthy
                if scenario == "retired":
                    # The helper retires it, but the acknowledgement is lost.
                    live = False
                    raise TimeoutError("release RPC reply lost")
                if released and sid == session_id:
                    live = False
                    extra_comment = comment_after_cleanup
                response = {"released": released}
            return json.dumps(response).encode()

        def close(self):
            pass

    monkeypatch.setattr(WorkerClient, "_connect", lambda *args: Executor())
    claims = ChainlinkClaims(agent_id="agent", runner=runner, home_path=tmp_path, max_attempts=1)
    state_dir = dispatch_failure_state_dir(tmp_path)

    def controller(repository=repo):
        return WorklinkRunner(home=tmp_path, repo=repository, runner=runner, agent_id="agent")

    async def recheck(repository=repo):
        return await controller(repository).reattach(441, autonomous=True, admission_timeout_only=True)

    async def run():
        return await controller().run(441, backend_name="opencode", autonomous=True)

    # The timeout credit is independent of the existing two-credit limit for
    # certain SessionNotAdmittedError refusals.
    for attempt in range(1, 4 if scenario == "retired" else 2):
        effects.clear()
        preserved.clear()
        events.clear()
        result = await run()
        if scenario in {"changed-at-handoff", "no-lock-at-handoff"}:
            assert result.reason == "protected_admission_recovery_required"
            assert load_run_state(tmp_path, 441).phase == "claiming"
            assert labels == {"worklink:in-progress"} and "441" in tracker.locks.table
            assert not load_failure_state(state_dir)["issues"]
            return
        assert result.attempt == attempt, result.reason
        ledger = load_failure_state(state_dir)["issues"]["441"]
        actual_charge = claims.attempts_used(claims._issue_comments(441, strict=True))
        if scenario in {"unrelated-refusal", "socket-timeout"}:
            assert result.status == "failed"
            assert ledger["failure_kind"] == "operator_required"
            assert ledger["attempt_consumed"] and actual_charge == 1
            assert "worklink:blocked" in effects
            before = list(effects)
            assert (await recheck()).reason == "no pending session admission timeout"
            assert effects == before
            return

        assert ledger["failure_kind"] == "session_not_admitted"
        assert ledger["active"] is ledger["attempt_consumed"] is False
        assert result.status == "refused", result.reason
        message = ("OpenCode session helper timed out under load" if scenario == "helper-timeout"
                   else "OpenCode session creation timed out inside the helper")
        assert message in ledger["terminal_error"]
        assert actual_charge == 0
        assert pending_failure_alerts(state_dir)[1] == []
        assert "worklink:blocked" not in effects

        if needs_recheck:
            assert preserved == []
            assert labels == {"worklink:in-progress"}
            assert "441" in tracker.locks.table
            assert "locks_release" not in effects
            retained = load_run_state(tmp_path, 441)
            assert retained.phase == "admission_timeout"
            fresh = await run()
            assert fresh.status == "refused" and fresh.attempt is None
            assert creates == attempt + int(continuation)
            # An expired heartbeat is not evidence that the daemon session ended.
            claims.clock = lambda: datetime.now(UTC) + timedelta(days=1)
            assert not autonomy.reap_stale_claims_for_home(tmp_path, claims=claims).reaped
            assert "worklink:blocked" not in effects
            assert "441" in tracker.locks.table
            for _ in range(2):
                pending = await recheck()
                assert pending.reason == "session admission timeout recovery pending; next poll rechecks"
                assert "locks_release" not in effects
                current = load_failure_state(state_dir)["issues"]["441"]
                assert current["retry_after"] == ledger["retry_after"]
                assert current["occurrence_id"] == ledger["occurrence_id"]
                assert events.count("worklink_run_failed") == 1
                assert preserved == []
            healthy = True
            if scenario == "unreadable":
                # Recheck must use the same repository, claim and reservation.
                # Prove each rejection before any daemon or tracker mutation.
                claim = claim_records_from_comments(claims._issue_comments(441, strict=True))[-1]
                assert claims.attempts_used([replace(claim, agent_id="another-agent").to_comment()]) == 1
                before = list(effects)
                await recheck(tmp_path / "other-repo")
                path = orch.run_state_path(tmp_path, 441)
                path.write_text(json.dumps(replace(retained, issue_id=442).to_json()))
                assert (await recheck()).reason == "retained timeout belongs to another issue"
                path.write_text(json.dumps(retained.to_json()))
                extra_comment = replace(claim, attempt=attempt + 1).to_comment()
                await recheck()
                another_claim = replace(claim, agent_id="another-agent",
                                        claimed_at=claim.claimed_at + timedelta(seconds=1))
                extra_comment = another_claim.to_comment()
                await recheck()
                extra_comment = None
                original_lock = tracker.locks.table["441"].copy()
                tracker.locks.acquire("441")
                await recheck()
                tracker.locks.table["441"] = original_lock
                assert effects == before
                comment_after_cleanup = another_claim.to_comment()
                assert (await recheck()).reason == pending.reason
                assert effects[-1] == "session_release" and labels == {"worklink:in-progress"}
                comment_after_cleanup = extra_comment = None
                fail_tracker_release = True
                assert (await recheck()).reason == pending.reason
                assert load_run_state(tmp_path, 441) is not None and "441" in tracker.locks.table
                # The release-only reaper path has no incident callback.
                assert labels == {"worklink:ready"}
                assert not autonomy.reap_stale_claims_for_home(tmp_path, claims=claims).reaped
                assert ["chainlink", "locks", "steal", "441"] not in calls
                fail_tracker_release = False
            if scenario == "ledger-self-heal":
                incident = record_failure(
                    state_dir, issue_id=441, attempt=attempt, exit_status=1,
                    error="interrupted admission timeout recovery", log_path=None, failure_kind="operator_required",
                )
                assert incident["active"] is True
                assert [alert["issue_id"] for alert in pending_failure_alerts(state_dir)[1]] == [441]
            if scenario == "stopped":
                _mark_operator_stop(tmp_path, 441, attempt)
            result = await recheck()
            if scenario == "ledger-self-heal":
                healed = load_failure_state(state_dir)["issues"]["441"]
                assert healed["attempt"] == attempt
                assert healed["failure_kind"] == "session_not_admitted"
                assert healed["active"] is healed["attempt_consumed"] is False
                assert pending_failure_alerts(state_dir)[1] == []
        else:
            assert preserved == [(441, attempt, checkout)]

        if scenario == "stopped":
            assert result.status == "stopped"
            assert not labels and not tracker.locks.table
            assert load_run_state(tmp_path, 441) is None
            return
        assert result.reason == "session_not_admitted"
        assert labels == {"worklink:ready"}
        assert "worklink:blocked" not in effects
        assert load_run_state(tmp_path, 441) is None
        assert not tracker.locks.table
        assert creates == attempt + int(continuation)
        assert not live
        if needs_recheck or continuation or scenario in {"retired", "live", "known-session"}:
            assert effects.index("session_cancel") < effects.index("session_release") < effects.index("worklink:ready")
        if scenario == "retired":
            assert probes == 2 and effects[-4:] == ["session_release", "session_observe", "worklink:ready", "locks_release"]
        if scenario == "known-session":
            assert probes == 1
        assert effects.index("worklink:ready") < effects.index("locks_release")
        if scenario == "unreadable":
            # Simulate a TTL reaper which read the lock and in-progress label
            # before timeout recovery settled them and removed its pointer.
            def stale_runner(args, **kwargs):
                if args == ["chainlink", "locks", "list", "--json"]:
                    return cp(args, stdout=json.dumps({"locks": {"441": original_lock}}))
                result = runner(args, **kwargs)
                if args[:4] == ["chainlink", "issue", "show", "441"]:
                    data = json.loads(result.stdout)
                    data["labels"] = ["worklink", "worklink:in-progress"]
                    return cp(args, stdout=json.dumps(data))
                return result

            claims.runner = stale_runner
            assert not autonomy.reap_stale_claims_for_home(tmp_path, claims=claims).reaped
            assert load_failure_state(state_dir)["issues"]["441"]["failure_kind"] == "session_not_admitted"
            assert "worklink:blocked" not in effects
        with failure_state_transaction(state_dir) as state:
            state["issues"]["441"]["retry_after"] = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()


def test_session_admission_retry_refuses_ambiguous_claim(tmp_path):
    from mimir_cultivate.worklink.orchestrator import _session_admission_retry_marker

    first = ClaimRecord(441, 1, "first", datetime.now(UTC))
    other = replace(first, agent_id="other")
    payload = json.loads(ISSUE_JSON)
    payload["comments"] = [first.to_comment(), other.to_comment()]
    _, runner = _orchestrator_runner(tmp_path, tmp_path, issue_json=json.dumps(payload))
    claims = ChainlinkClaims(chainlink_bin="chainlink", agent_id="first", runner=runner)
    assert _session_admission_retry_marker(claims, 441, 1) is None


@pytest.mark.skipif(sys.platform != "linux", reason="Linux factory executor uses SOCK_SEQPACKET")
@pytest.mark.parametrize("worker_state,deadline,exit_code", [
    pytest.param("exited", True, 0, id="exited-timeout"),
    pytest.param("live", True, -15, id="live-timeout"),
    pytest.param("exited", False, 7, id="exited-failure"),
    pytest.param("exited", False, 0, id="exited-success"),
])
def test_deadline_before_worker_collection_records_timeout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    worker_state: str, deadline: bool, exit_code: int,
) -> None:
    """Real executor/client/compute race, with terminal delivery held by a barrier."""
    import socket
    import time
    from mimir_cultivate.worklink import compute, worker_client, worker_exec

    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    (tmp_path / "worklink.yaml").write_text(
        "defaults:\n  timeout_s: 37\n  reaper_ttl_s: 74\n", encoding="utf-8",
    )
    calls, runner = _orchestrator_runner(repo, worktree)
    preservation = _record_preservation(monkeypatch)
    events: list[tuple[str, dict]] = []
    monkeypatch.setattr("mimir_cultivate.worklink.orchestrator._log_event",
                        lambda name, **fields: events.append((name, fields)))
    ready = threading.Event()
    release = threading.Event()
    threads: list[threading.Thread] = []
    cancellations: list[str] = []
    identifiers: list[str] = []
    processes: list[worker_exec._FactoryProcess] = []
    results: list[ComputeResult] = []
    monkeypatch.setattr(worker_exec, "HOME_ROOT", tmp_path / "worker-homes")
    worker_exec.HOME_ROOT.mkdir()
    monkeypatch.setattr(worker_exec, "_open_path_checkout",
                        lambda request: os.open(request["path"], os.O_RDONLY | os.O_DIRECTORY))
    monkeypatch.setattr(worker_exec.os, "chown", lambda *args: None)

    def drop(checkout_fd):
        os.setsid()
        os.fchdir(checkout_fd)

    # Only privileged launch boundaries are replaced. Process exit, job tracking,
    # wire cancellation, terminal collection and deadline handling remain real.
    monkeypatch.setattr(worker_exec, "_drop_worker", drop)
    monitor = worker_exec._wait_with_output_limits
    cleanup_home = worker_exec._cleanup_home
    cancel = worker_exec._handle_cancel

    def wait(proc, *args):
        assert isinstance(proc, worker_exec._FactoryProcess)
        processes.append(proc)
        if worker_state == "live":
            # The contained policy now supervises this leaf. Let its real
            # monitor run during cancellation; stop() waits for that monitor's
            # ECHILD proof rather than reaping Popen directly.
            deadline_at = time.monotonic() + 10
            while not (worktree / "changed.txt").exists():
                assert time.monotonic() < deadline_at, "payload did not enter its live state"
                time.sleep(0.01)
            ready.set()
        return monitor(proc, *args)

    def cleanup(home):
        if worker_state == "exited":
            identifier = home.name
            with worker_exec._jobs_lock:
                assert identifier not in worker_exec._jobs
            assert processes[0].returncode == exit_code
            ready.set()
            assert release.wait(10), "controller did not cancel the reaped worker"
        cleanup_home(home)

    def handle_cancel(connection, request, fds):
        cancellations.append(request["id"])
        try:
            cancel(connection, request, fds)
        finally:
            release.set()

    def connect(self, timeout_s=None):
        local, remote = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        if timeout_s is not None:
            local.settimeout(timeout_s)
        thread = threading.Thread(target=worker_exec.handle_connection, args=(remote,))
        threads.append(thread)
        thread.start()
        return local

    monkeypatch.setattr(worker_exec, "_wait_with_output_limits", wait)
    monkeypatch.setattr(worker_exec, "_cleanup_home", cleanup)
    monkeypatch.setattr(worker_exec, "_handle_cancel", handle_cancel)
    monkeypatch.setattr(worker_client.WorkerClient, "_connect", connect)

    class DeadlineCompute(compute.LocalSubprocessComputeBackend):
        async def launch(self, spec):
            script = "from pathlib import Path; Path('changed.txt').write_text('work done\\n'); "
            script += (
                "import signal; signal.pause()" if worker_state == "live"
                else f"raise SystemExit({exit_code})"
            )
            handle = await self._launch_contained(spec, (sys.executable, "-c", script))
            identifiers.append(handle.identifier)
            return handle

        async def wait(self, handle, timeout_s):
            assert timeout_s == 37
            assert await asyncio.to_thread(ready.wait, 10), "executor did not reach the race window"
            # Expire the actual compute wait only after the executor reaches the
            # controlled state. No startup latency or sleep orders this race.
            if not deadline:
                release.set()
            result = await super().wait(handle, 0 if deadline else timeout_s)
            results.append(result)
            return result

    class ResultBackend(FakeBackend):
        def work_spec(self, *args, **kwargs):
            return replace(super().work_spec(*args, **kwargs), env={})

        async def interpret(self, order, result):
            assert result.launch_error is None
            return RawResult(
                result.exit_code, order.transcript_root / "worker.json",
                "failed" if result.exit_code else "success",
                f"worker exited {result.exit_code}" if result.exit_code else None,
            )

    substrate = DeadlineCompute.for_path_checkout(os.getuid())
    registry = BackendRegistry(WorklinkConfig())
    registry.register(ResultBackend())
    registry.register_compute(substrate)
    try:
        result = asyncio.run(
            WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
                441, backend_name="fake", test_command="echo ok",
            )
        )
        assert len(results) == 1 and results[0].timed_out is deadline
        assert results[0].exit_code == exit_code
        assert len(cancellations) == int(deadline)
        if not deadline and exit_code == 0:
            assert result.status == "completed" and result.pr_url
            assert [step for step, _ in preservation] == ["close"]
            return
        assert result.status == "failed", (result, events)
        failure = next(fields for name, fields in events if name == "worklink_run_failed")
        if deadline:
            assert failure["timeout_cause"] == "base_budget"
            assert failure["elapsed_s"] > 0
            assert failure["lease_wait_credited_s"] == failure["lease_wait_uncredited_s"] == 0
            assert result.reason.startswith("Worklink builder deadline exceeded: base_budget;")
        else:
            assert result.reason == "worker exited 7"
        transition = next(fields for name, fields in events if name == "worklink_transition")
        assert failure["terminal_error"] == transition["reason"] == result.reason
        assert any(
            isinstance(call, list) and call[:4] == ["chainlink", "issue", "comment", "441"]
            and call[4].endswith(result.reason)
            for call in calls
        )
        assert not result.pr_url
        assert [step for step, _ in preservation] == ["preserve", "close"]
        assert preservation[0][1]["reason"] == result.reason
        preserved = next(fields for name, fields in events if name == "worklink_attempt_preserved")
        assert preserved["ref"] == "refs/worklink/441/1"
    finally:
        release.set()
        for proc in processes:
            if not proc.done.is_set():
                worker_exec._terminate_process_group(proc)
        for thread in threads:
            thread.join(10)
            assert not thread.is_alive()
        with worker_exec._jobs_lock:
            for identifier in identifiers:
                worker_exec._exited.discard(identifier)


def test_end_of_run_release_contention_clears_within_retry_budget(tmp_path: Path) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    calls, sleeps = [], []

    def runner(args):
        calls.append(list(args))
        return subprocess.CompletedProcess(
            args, 128 if len(calls) < 3 else 0, "",
            "Another git process seems to be running" if len(calls) < 3 else "",
        )

    claims = ChainlinkClaims(agent_id="worker", home_path=tmp_path, runner=runner, sleeper=sleeps.append)
    state = tmp_path / "state/worklink/runs/2152.json"
    state.parent.mkdir(parents=True)
    state.write_text("{}")
    assert orchestrator._release_issue_and_clear_run_state(claims, home=tmp_path, issue_id=2152, attempt=1)
    assert calls == [["chainlink", "locks", "release", "2152"]] * 3
    assert sleeps == [0.1, 0.2]
    assert not state.exists()


@pytest.mark.parametrize("operation", ["run", "reattach"])
def test_leaf_controller_refuses_busy_issue_lock(tmp_path, monkeypatch, operation):
    from mimir_cultivate.worklink.factory_state import factory_issue_resource_lock

    async def forbidden(*args, **kwargs):
        pytest.fail("busy controller lease admitted another run")

    monkeypatch.setattr(WorklinkRunner, "_run_under_issue_lock" if operation == "run"
                        else "_reattach_under_issue_lock", forbidden)
    with factory_issue_resource_lock(tmp_path, 2152) as acquired:
        assert acquired
        result = asyncio.run(getattr(WorklinkRunner(home=tmp_path, repo=tmp_path), operation)(2152))
    assert result.status == "refused" and result.reason == "issue resource lock unavailable"


@pytest.mark.parametrize("operation", ["run", "reattach"])
def test_leaf_controller_holds_issue_lock_before_run_state(tmp_path, monkeypatch, operation):
    monkeypatch.setenv("MIMIR_WORKLINK_AGENT_ID", "mimir-worklink")
    claims = ChainlinkClaims(
        agent_id="poller", home_path=tmp_path,
        runner=lambda args: subprocess.CompletedProcess(args, 0, json.dumps({
            "locks": {"2152": {"agent_id": "mimir-worklink"}},
        }), "") if args[1:3] == ["locks", "list"] else pytest.fail("released live controller"),
    )

    async def body(self, issue_id, **kwargs):
        assert not (tmp_path / "state/worklink/runs/2152.json").exists()
        assert claims.reconcile_orphan_locks() == []
        return WorklinkRunResult(issue_id, None, "refused")

    monkeypatch.setattr(WorklinkRunner, "_run_under_issue_lock" if operation == "run"
                        else "_reattach_under_issue_lock", body)
    asyncio.run(getattr(WorklinkRunner(home=tmp_path, repo=tmp_path), operation)(2152))


def test_published_failed_lock_release_is_logged_without_orphan_run_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A routed, published leaf whose release fails keeps a protected pointer.

    The pointer belongs to the leaf's protected terminal settlement, not to an
    orphaned worker: startup orphan reconciliation leaves it alone even after
    a controller restart, and CI recovery retires it once Chainlink releases.
    """
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink import control
    from mimir_cultivate.worklink.ci_recovery import resume_for_home
    from mimir_cultivate.worklink.control import reconcile_run_states
    from mimir_cultivate.worklink.pr_ownership import bound_leaf_settlements

    _reset_logger_for_tests()
    events = tmp_path / "logs" / "events.jsonl"
    logger = init_logger(events, session_id="test-worklink")
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, base_runner = _orchestrator_runner(repo, worktree)
    release_fails = True

    def runner(args, **kwargs):
        if release_fails and isinstance(args, list) and args[:3] == ["chainlink", "locks", "release"]:
            calls.append(args)
            return cp(args, returncode=1, stderr="release denied\n")
        return base_runner(args, **kwargs)

    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "failed"
    assert result.reason == "terminal recovery incomplete: Chainlink lock release failed"
    retained = load_run_state(tmp_path, 441)
    assert retained is not None
    assert (retained.attempt, retained.phase, retained.handle_substrate) == (1, "claiming", "controller")
    assert retained.opencode_session_id is None and retained.shim_pid is None
    assert 441 in bound_leaf_settlements(tmp_path)
    assert ["chainlink", "issue", "label", "441", "worklink:review"] in calls
    logger.flush_sync()
    records = [json.loads(line) for line in events.read_text(encoding="utf-8").splitlines()]
    failure = next(
        record
        for record in records
        if record["type"] == "worklink_cleanup_failed"
        and record["cleanup"] == "lock_release"
    )
    assert failure["issue_id"] == 441
    assert failure["attempt"] == 1
    assert failure["error"] == "Chainlink did not confirm lock release"
    recovery = next(
        record for record in records if record["type"] == "worklink_terminal_recovery_failed"
    )
    assert recovery["lock_released"] is False
    assert recovery["label_transition_applied"] is True
    assert recovery["state_retained"] is True
    # After a controller restart the pointer's PID is dead; it is still not an
    # orphan to release, relabel or clear.
    reconciled_from = len(calls)
    with monkeypatch.context() as restarted:
        restarted.setattr(control, "process_is_alive", lambda state: False)
        assert reconcile_run_states(tmp_path, runner=runner, git_runner=runner) == [retained]
    assert not any(
        isinstance(call, list) and call[:1] == ["chainlink"] and call[1:3] != ["locks", "list"]
        and call[1:3] != ["issue", "show"]
        for call in calls[reconciled_from:]
    )
    assert load_run_state(tmp_path, 441) == retained
    assert "441" in base_runner.locks.table
    # Once Chainlink confirms the release, CI recovery's settlement replay
    # releases the exact reservation and retires the pointer.
    release_fails = False
    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *args, **kwargs: runner)
    asyncio.run(resume_for_home(tmp_path))
    assert ["chainlink", "locks", "release", "441"] in calls[reconciled_from:]
    assert "441" not in base_runner.locks.table
    assert load_run_state(tmp_path, 441) is None
    assert 441 not in bound_leaf_settlements(tmp_path)
    assert sum(isinstance(c, list) and c[:3] == ["gh", "pr", "create"] for c in calls) == 1
    _reset_logger_for_tests()


@pytest.mark.parametrize("ledger", ["readable", "unreadable"])
def test_startup_orphan_reconcile_keeps_publication_pointer_it_cannot_prove_unowned(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ledger: str,
) -> None:
    """Only a pending protected settlement, or an unreadable ledger, exempts a pointer.

    Dead worker pointers stay the process-only reaper's to retire, and so does a
    dead controller publication pointer that the readable ledger shows no
    settlement for (e.g. a crashed, never-bound publication).
    """
    from mimir_cultivate.worklink import control, pr_ownership

    def pointer(issue_id: int, substrate: str) -> WorklinkRunState:
        return WorklinkRunState(
            issue_id=issue_id, attempt=1, backend="fake", compute_name="local_subprocess",
            handle_substrate=substrate, handle_identifier="999999", branch=f"issue/{issue_id}-a1",
            base_ref="main", local_base="main", repo=str(tmp_path / "repo"), repo_url="",
            test_command=None, started_at="2026-01-01T00:00:00+00:00",
            phase="claiming" if substrate == "controller" else "spawned",
        )

    publication, worker = pointer(441, "controller"), pointer(442, "local_subprocess")
    save_run_state(tmp_path, publication)
    save_run_state(tmp_path, worker)
    if ledger == "unreadable":
        def unreadable(home: Path) -> dict:
            raise pr_ownership.PRControlError("invalid PR control ledger")

        monkeypatch.setattr(pr_ownership, "bound_leaf_settlements", unreadable)
    monkeypatch.setattr(control, "process_is_alive", lambda state: False)
    calls: list[list[str]] = []
    events: list[tuple[str, dict]] = []

    def run(args):
        calls.append(list(args))
        return cp(args, stdout=json.dumps({"labels": []}))

    remaining = control.reconcile_run_states(
        tmp_path, runner=run, git_runner=run,
        event_logger=lambda event, **payload: events.append((event, payload)),
    )
    assert load_run_state(tmp_path, 442) is None
    assert ["chainlink", "locks", "release", "442"] in calls
    if ledger == "unreadable":
        assert remaining == [publication]
        assert load_run_state(tmp_path, 441) == publication
        assert not any(call[:1] == ["chainlink"] and call[3:4] == ["441"] for call in calls)
        assert ("worklink_run_state_reconcile_failed", {
            "reason": "protected leaf settlements unavailable: invalid PR control ledger",
        }) in events
    else:
        assert remaining == []
        assert load_run_state(tmp_path, 441) is None
        assert ["chainlink", "locks", "release", "441"] in calls


def test_confirmed_autonomous_release_triggers_ready_scan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir.poller_triggers as poller_triggers

    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    (tmp_path / "worklink.yaml").write_text(
        "defaults:\n  allow_autonomous_local_subprocess: true\n",
        encoding="utf-8",
    )
    _, runner = _orchestrator_runner(repo, worktree)
    signals: list[tuple[Path, str, str]] = []
    monkeypatch.setattr(
        poller_triggers,
        "notify_poller",
        lambda home, poller, *, reason: signals.append((home, poller, reason)) or True,
    )
    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok", autonomous=True
        )
    )

    assert result.status == "completed"
    assert signals == [
        (tmp_path, "worklink-ready-queue", "worklink_slot_released")
    ]


def test_unconfirmed_autonomous_release_does_not_trigger_ready_scan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir.poller_triggers as poller_triggers

    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    (tmp_path / "worklink.yaml").write_text(
        "defaults:\n  allow_autonomous_local_subprocess: true\n",
        encoding="utf-8",
    )
    _, runner = _orchestrator_runner(repo, worktree, release_returncode=1)
    signals: list[str] = []
    monkeypatch.setattr(
        poller_triggers,
        "notify_poller",
        lambda home, poller, *, reason: signals.append(reason) or True,
    )
    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok", autonomous=True
        )
    )

    assert result.status == "failed"
    assert result.reason == "terminal recovery incomplete: Chainlink lock release failed"
    assert signals == []


def test_sync_leaf_failed_result_keeps_primary_incident_when_release_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir.poller_triggers as poller_triggers
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.dispatch_failures import dispatch_failure_state_dir, load_failure_state

    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, runner = _orchestrator_runner(repo, worktree, release_returncode=1)
    config = WorklinkConfig(
        defaults=WorklinkDefaults(allow_autonomous_local_subprocess=True)
    )
    registry = _launching_registry(config)
    registry.register(FakeBackend(status="backend_error"))
    writes: list[dict[str, Any]] = []
    ready_signals: list[str] = []
    real_record = orchestrator._record_run_failure

    def record_once(**fields: Any) -> dict[str, Any] | None:
        incident = real_record(**fields)
        assert incident is not None
        writes.append(dict(incident))
        return incident

    monkeypatch.setattr(WorklinkConfig, "load", lambda *_: config)
    monkeypatch.setattr(orchestrator, "BackendRegistry", lambda *_: registry)
    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *_: runner)
    monkeypatch.setattr(orchestrator, "_record_run_failure", record_once)
    monkeypatch.setattr(
        poller_triggers,
        "notify_poller",
        lambda home, poller, *, reason: ready_signals.append(reason) or True,
    )

    result = run_worklink(
        home=tmp_path,
        repo=repo,
        issue_id=441,
        backend="fake",
        test_command="echo ok",
        autonomous=True,
    )

    assert result.status == "failed"
    assert result.incident_recorded is True
    assert result.reason == "terminal recovery incomplete: Chainlink lock release failed"
    assert len(writes) == 1
    [primary] = writes
    retained = load_run_state(tmp_path, 441)
    assert retained is not None
    current = load_failure_state(dispatch_failure_state_dir(tmp_path))["issues"]["441"]
    assert current["signature"] == primary["signature"]
    assert current["occurrence_id"] == primary["occurrence_id"]
    assert current["terminal_error"] == primary["terminal_error"]
    assert current["preserved_ref"] == "issue/441-a1"
    assert current["work_path"] == str(worktree)
    assert "terminal recovery incomplete" not in current["terminal_error"]
    assert ready_signals == []
    assert ["chainlink", "locks", "release", "441"] in calls


def test_claimed_blocked_leaf_releases_slot_and_triggers_ready_scan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir.poller_triggers as poller_triggers
    import mimir_cultivate.worklink.orchestrator as orchestrator

    repo = tmp_path / "repo"
    checkout = tmp_path / "unsafe-worktree"
    (tmp_path / "worklink.yaml").write_text(
        "defaults:\n  allow_autonomous_local_subprocess: true\n",
        encoding="utf-8",
    )
    calls, runner = _orchestrator_runner(repo, checkout)
    monkeypatch.setattr(
        orchestrator,
        "_create_backend_checkout",
        lambda *args, **kwargs: CheckoutLease(
            issue_id=441,
            attempt=1,
            repo=repo,
            path=checkout,
            branch="issue/441-a1",
            base_ref="main",
            isolated_checkout=False,
        ),
    )
    signals: list[str] = []
    monkeypatch.setattr(
        poller_triggers,
        "notify_poller",
        lambda home, poller, *, reason: signals.append(reason) or True,
    )
    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok", autonomous=True
        )
    )

    assert result.status == "blocked"
    assert result.attempt == 1
    assert ["chainlink", "locks", "release", "441"] in calls
    assert signals == ["worklink_slot_released"]


def test_release_notification_is_suppressed_when_state_clear_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir.poller_triggers as poller_triggers
    import mimir_cultivate.worklink.orchestrator as orchestrator

    events: list[str] = []
    monkeypatch.setattr(
        poller_triggers,
        "notify_poller",
        lambda home, poller, *, reason: events.append(reason) or True,
    )
    monkeypatch.setattr(
        orchestrator,
        "clear_run_state",
        lambda home, issue_id: (
            events.append("clear_run_state"),
            (_ for _ in ()).throw(OSError("state clear failed")),
        )[-1],
    )

    class Claims:
        def release_issue(self, issue_id: int) -> bool:
            events.append("release_issue")
            return True

    with pytest.raises(OSError, match="state clear failed"):
        orchestrator._release_issue_and_clear_run_state(
            Claims(), home=tmp_path, issue_id=441, attempt=1, trigger_ready_scan=True
        )

    assert events == ["release_issue", "clear_run_state"]


def test_worklink_pr_body_includes_build_section_and_intact_evidence(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, runner = _orchestrator_runner(repo, worktree)
    section = (
        "Mechanism: `.worklink-pr-body.md`, a designated checkout file. "
        "It keeps PR publication under harness control while letting the build report findings."
    )
    backend = FakeBackend(pr_body_section=section)
    registry = _launching_registry(WorklinkConfig())
    registry.register(backend)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "completed"
    pr_call = next(
        call for call in calls if isinstance(call, list) and call[:3] == ["gh", "pr", "create"]
    )
    body = pr_call[pr_call.index("--body") + 1]
    assert "chainlink" not in body.lower() and "441-1" not in body
    assert f"Build summary:\n\n{section}\n\n" in body
    gate_id = re.search(r"(?<=Gate run: `)[0-9a-f]{32}(?=`)", body)
    assert gate_id is not None
    assert body.replace(gate_id.group(), "gate-77").endswith(
        "Worklink evidence:\n"
        "- Base: `main`\n"
        "- Files changed: 1\n"
        "- Tests: `echo ok` → 0\n"
        "- Gate run: `gate-77`\n"
        "\nGenerated by Cultivate Worklink (fake, unknown).\n"
    )
    assert not (worktree / ".worklink-pr-body.md").exists()


def test_worklink_pr_body_without_build_section_is_unchanged(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, runner = _orchestrator_runner(repo, worktree)
    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "completed"
    pr_call = next(
        call for call in calls if isinstance(call, list) and call[:3] == ["gh", "pr", "create"]
    )
    body = pr_call[pr_call.index("--body") + 1]
    gate_id = re.search(r"(?<=Gate run: `)[0-9a-f]{32}(?=`)", body)
    assert gate_id is not None
    assert body.replace(gate_id.group(), "gate-77") == (
        "Worklink evidence:\n"
        "- Base: `main`\n"
        "- Files changed: 1\n"
        "- Tests: `echo ok` → 0\n"
        "- Gate run: `gate-77`\n"
        "\nGenerated by Cultivate Worklink (fake, unknown).\n"
    )


def test_rendering_preserves_github_closing_keywords(
    tmp_path: Path,
) -> None:
    # GitHub's supported set is documented at:
    # https://docs.github.com/en/issues/tracking-your-work-with-issues/using-issues/linking-a-pull-request-to-an-issue
    keywords = (
        "close",
        "closes",
        "closed",
        "fix",
        "fixes",
        "fixed",
        "resolve",
        "resolves",
        "resolved",
    )
    description = "\n".join(
        f"{keyword.upper()}: #{number}"
        for number, keyword in enumerate(keywords, 1)
    )
    description += "\nFixes octo-org/octo-repo#100"
    issue = IssueContext(441, "render safely", description, {"worklink:ready"})
    template = tmp_path / "order.md"
    template.write_text("{description}", encoding="utf-8")

    rendered = (
        render_work_order(
            issue,
            template_path=template,
            backend_name="fake",
            test_command="echo ok",
        ),
        _epic_prompt(issue),
    )
    for text in rendered:
        for number, keyword in enumerate(keywords, 1):
            assert f"{keyword.upper()}: #{number}" in text
        assert "Fixes octo-org/octo-repo#100" in text


def test_pr_build_summary_preserves_github_closing_reference(tmp_path: Path) -> None:
    section_path = tmp_path / ".worklink-pr-body.md"
    section_path.write_text(
        "Closes #1327\nFixes octo-org/octo-repo#100",
        encoding="utf-8",
    )

    section = _read_pr_body_section(tmp_path)

    assert section == "Closes #1327\nFixes octo-org/octo-repo#100"


def test_pr_body_section_is_scrubbed_and_visibly_truncated(tmp_path: Path) -> None:
    section_path = tmp_path / ".worklink-pr-body.md"
    section_path.write_text(
        "Token: ghp_supersecret\nWorklink evidence:\nunsafe\x00text\n"
        + "x" * _PR_BODY_SECTION_MAX_BYTES,
        encoding="utf-8",
    )

    section = _read_pr_body_section(tmp_path)

    assert section is not None
    assert "ghp_supersecret" not in section
    assert "[REDACTED]" in section
    assert "\x00" not in section
    assert "\nWorklink evidence:\n" not in section
    assert section.endswith("[Build summary truncated by Worklink.]")
    assert len(section.encode("utf-8")) <= _PR_BODY_SECTION_MAX_BYTES
    assert not section_path.exists()


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="FIFOs are unavailable")
def test_pr_body_section_rejects_fifo_without_blocking(tmp_path: Path) -> None:
    section_path = tmp_path / ".worklink-pr-body.md"
    os.mkfifo(section_path)

    assert _read_pr_body_section(tmp_path) is None
    assert not section_path.exists()


def test_pr_body_section_rejects_directory_without_raising(tmp_path: Path) -> None:
    section_path = tmp_path / ".worklink-pr-body.md"
    section_path.mkdir()

    assert _read_pr_body_section(tmp_path) is None
    assert section_path.is_dir()


def test_backend_failure_with_zero_exit_still_names_its_reason(tmp_path: Path) -> None:
    """A backend-reported failure carries its reason even when the process exits 0.

    Chainlink #1152: ``failure_reason`` keyed off ``raw.exit_code != 0`` alone, so
    a backend that judged the run failed while the executor exited cleanly
    produced status=failed with reason=null — and validate_evidence had to
    synthesize "reported failure without a reason" (#1108/#1349). The status and
    the reason were reading different inputs and disagreeing.
    """
    _reset_logger_for_tests()
    events = tmp_path / "logs" / "events.jsonl"
    init_logger(events, session_id="test-worklink-zero-exit-failure")
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    _calls, runner = _orchestrator_runner(repo, worktree, files_stdout="")
    backend_reason = "backend judged the run failed while the executor exited cleanly"

    class QuietFailureBackend(FakeBackend):
        async def interpret(self, order: WorkOrder, result: object) -> RawResult:
            return RawResult(
                0,
                order.transcript_root / "opencode-quiet.json",
                "failed",
                backend_reason,
            )

    registry = _launching_registry(WorklinkConfig())
    registry.register(QuietFailureBackend(write_change=False))

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "failed"
    evidence = json.loads(
        (tmp_path / "state" / "worklink" / "evidence" / "441-1.json").read_text(
            encoding="utf-8"
        )
    )
    assert evidence["failure_reason"] == backend_reason
    assert "without a reason" not in (evidence["failure_reason"] or "")
    # The exit code still decides the test-gate message; only the reason changed.
    assert evidence["tests"]["skipped_reason"] != (
        "executor exited nonzero before the test gate"
    )


def test_zero_exit_executor_and_failed_gate_record_structured_reason_and_divergence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Regression for #1330: the executor passes, but Worklink's gate fails."""
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, base_runner = _orchestrator_runner(repo, worktree)
    executor_report_dir = tmp_path / "executor-report"

    def make_executor_report_dir(
        issue: int, attempt: int, *, worker_uid_drop: bool = False
    ) -> Path:
        executor_report_dir.mkdir()
        return executor_report_dir

    monkeypatch.setattr(
        "mimir_cultivate.worklink.orchestrator._make_executor_report_dir",
        make_executor_report_dir,
    )

    def write_report(report_dir: Path, *, total: int, failed: tuple[str, ...]) -> None:
        report_dir.mkdir(parents=True, exist_ok=True)
        (report_dir / "junit.xml").write_text(
            '<testsuites><testsuite tests="{}" failures="{}" errors="0" skipped="0" />'
            "</testsuites>".format(total, len(failed)),
            encoding="utf-8",
        )
        cache = report_dir / "cache" / "v" / "cache"
        cache.mkdir(parents=True, exist_ok=True)
        (cache / "lastfailed").write_text(
            json.dumps({node_id: True for node_id in failed}),
            encoding="utf-8",
        )

    class PassingExecutorBackend(FakeBackend):
        async def interpret(self, order: WorkOrder, result: object) -> RawResult:
            (order.checkout / "changed.txt").write_text("hello\n", encoding="utf-8")
            write_report(
                executor_report_dir,
                total=9906,
                failed=(),
            )
            return RawResult(0, order.transcript_root / "fake.json", "success", None)

    failed_nodes = (
        "tests/test_alpha.py::test_environment_boundary",
        "tests/test_beta.py::test_gate_uses_clean_state",
    )

    def runner(
        args: Sequence[str] | str,
        *,
        cwd: Path | None = None,
        text: bool = True,
        timeout: float = 1800,
    ) -> subprocess.CompletedProcess:
        if isinstance(args, str) and args.endswith("pytest -q"):
            assignment = shlex.split(args)[0]
            addopts = shlex.split(assignment.partition("=")[2])
            junit = Path(
                next(
                    option.split("=", 1)[1]
                    for option in addopts
                    if option.startswith("--junitxml=")
                )
            )
            cache_dir = Path(
                next(
                    option.split("=", 1)[1]
                    for option in addopts
                    if option.startswith("cache_dir=")
                )
            )
            write_report(junit.parent, total=9908, failed=failed_nodes)
            assert cache_dir == junit.parent / "cache"
            return cp(args, returncode=1, stdout="gate failed without prose identifiers\n")
        return base_runner(args, cwd=cwd, text=text, timeout=timeout)

    registry = _launching_registry(WorklinkConfig())
    registry.register(PassingExecutorBackend())

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="pytest -q"
        )
    )

    assert result.status == "failed"
    evidence = json.loads(
        (tmp_path / "state" / "worklink" / "evidence" / "441-1.json").read_text(
            encoding="utf-8"
        )
    )
    assert evidence["tests"]["failed_tests"] == list(failed_nodes)
    assert evidence["tests"]["counts"] == {
        "errors": 0,
        "failed": 2,
        "passed": 9906,
        "skipped": 0,
        "total": 9908,
    }
    assert evidence["executor_tests"]["counts"]["passed"] == 9906
    assert evidence["gate_result_diverged"] is True
    assert all(node_id in evidence["failure_reason"] for node_id in failed_nodes)
    assert "2 failed" in evidence["failure_reason"]
    assert "gate failed without prose identifiers" not in evidence["failure_reason"]


def test_executor_crash_publishes_only_scrubbed_bounded_failure_reason(tmp_path: Path) -> None:
    _reset_logger_for_tests()
    events = tmp_path / "logs" / "events.jsonl"
    logger = init_logger(events, session_id="test-worklink-crash")
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, runner = _orchestrator_runner(repo, worktree, files_stdout="")
    unsafe_reason = "ignored earlier line\nprovider token=top-secret " + ("x" * 1200)

    class CrashBackend(FakeBackend):
        def work_spec(self, *args: Any, **kwargs: Any) -> WorkSpec:
            spec = super().work_spec(*args, **kwargs)
            return replace(spec, backend_config={"model": "openai/gpt-5.6-sol"})

        async def interpret(self, order: WorkOrder, result: object) -> RawResult:
            return RawResult(
                1,
                order.transcript_root / "opencode-crash.json",
                "failed",
                unsafe_reason,
            )

    registry = _launching_registry(WorklinkConfig())
    registry.register(CrashBackend(write_change=False))

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "failed"
    assert result.reason is not None
    assert result.reason.startswith("provider token=[REDACTED] ")
    assert len(result.reason) == 1000
    assert "top-secret" not in result.reason
    assert "echo ok" not in calls
    evidence = json.loads(
        (tmp_path / "state" / "worklink" / "evidence" / "441-1.json").read_text(
            encoding="utf-8"
        )
    )
    assert evidence["model"] == "openai/gpt-5.6-sol"
    assert evidence["failure_reason"] == result.reason
    assert evidence["tests"]["skipped_reason"] == "executor exited nonzero before the test gate"
    logger.flush_sync()
    records = [json.loads(line) for line in events.read_text(encoding="utf-8").splitlines()]
    evidence_event = next(record for record in records if record["type"] == "worklink_evidence")
    assert evidence_event["model"] == "openai/gpt-5.6-sol"
    assert evidence_event["failure_reason"] == result.reason
    published_comments = [
        call[-1]
        for call in calls
        if isinstance(call, list) and call[:3] == ["chainlink", "issue", "comment"]
    ]
    assert any(result.reason in comment for comment in published_comments)
    assert any("executor exited nonzero before the test gate" in comment for comment in published_comments)
    assert "top-secret" not in json.dumps(evidence)
    assert "top-secret" not in json.dumps(records)
    assert "top-secret" not in "\n".join(published_comments)
    _reset_logger_for_tests()


def test_worklink_runner_retries_transient_claim_contention(tmp_path: Path) -> None:
    _reset_logger_for_tests()
    events = tmp_path / "logs" / "events.jsonl"
    logger = init_logger(events, session_id="test-worklink-contention")
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    _, base_runner = _orchestrator_runner(repo, worktree)
    claim_calls = 0

    def runner(
        args: Sequence[str] | str,
        *,
        cwd: Path | None = None,
        text: bool = True,
        timeout: float = 1800,
    ) -> subprocess.CompletedProcess:
        nonlocal claim_calls
        if isinstance(args, list) and args[:3] == ["chainlink", "locks", "claim"]:
            claim_calls += 1
            if claim_calls == 1:
                return cp(
                    args,
                    returncode=128,
                    stderr=(
                        "fatal: Unable to create '/mimir-home/.git/worktrees/"
                        "-locks-cache/index.lock': File exists."
                    ),
                )
        return base_runner(args, cwd=cwd, text=text, timeout=timeout)

    backend = FakeBackend()
    registry = _launching_registry(WorklinkConfig())
    registry.register(backend)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "completed"
    assert result.attempt == 1
    assert claim_calls == 2
    logger.flush_sync()
    records = [json.loads(line) for line in events.read_text(encoding="utf-8").splitlines()]
    contention = [record for record in records if record["type"] == "worklink_claim_contention"]
    assert [record["outcome"] for record in contention] == ["retrying", "succeeded"]
    assert all(record["resource"] == "chainlink_locks_worktree" for record in contention)
    _reset_logger_for_tests()


def test_isolated_checkout_cleanup_does_not_use_git_worktree_remove(
    tmp_path: Path,
) -> None:
    _reset_logger_for_tests()
    events = tmp_path / "logs" / "events.jsonl"
    init_logger(events, session_id="test-worklink")
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, runner = _orchestrator_runner(repo, worktree, cleanup_returncode=128)

    backend = FakeBackend()
    registry = _launching_registry(WorklinkConfig())
    registry.register(backend)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "completed"
    assert result.review_ready is True
    assert result.pr_url == "https://github.com/jasoncarreira/mimir/pull/999"
    assert result.reason is None
    assert ["chainlink", "issue", "label", "441", "worklink:review"] in calls
    assert ["chainlink", "issue", "label", "441", "worklink:failed"] not in calls
    assert ["chainlink", "issue", "label", "441", "worklink:ready"] not in calls
    assert not any(
        isinstance(call, list) and "worktree" in call and "remove" in call for call in calls
    )
    _reset_logger_for_tests()



def test_worklink_runner_cuts_worktree_and_pr_from_configured_base(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    # worklink.yaml in the home points Worklink at a long-running feature branch.
    (tmp_path / "worklink.yaml").write_text(
        "defaults:\n  base_branch: integration/worklink\n"
    )
    calls, runner = _orchestrator_runner(repo, worktree)
    backend = FakeBackend()
    registry = _launching_registry(WorklinkConfig())
    registry.register(backend)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "completed"
    # Checkout is cut from the configured base, not main.
    fetch = _base_fetch_command(repo, "integration/worklink")
    clone = ["git", "clone", "--local", "--quiet", str(repo), str(worktree)]
    assert calls.index(fetch) < calls.index(clone)
    assert ["git", "-C", str(worktree), "checkout", "-B", "issue/441-a1", _FAKE_CHECKOUT_BASE] in calls
    # And the PR targets that base (the feature-branch / stacking model).
    pr_calls = [c for c in calls if isinstance(c, list) and c[:3] == ["gh", "pr", "create"]]
    assert pr_calls
    assert pr_calls[0][pr_calls[0].index("--base") + 1] == "integration/worklink"


def test_leaf_target_branch_selects_checkout_pr_work_spec_and_evidence(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    issue_json = ISSUE_JSON.replace(
        "- Suggested test command: echo ok",
        "- Target branch: feature/acp\\n- Suggested test command: echo ok",
    )
    calls, runner = _orchestrator_runner(repo, worktree, issue_json=issue_json)
    compute = FakeCompute(shared_filesystem=True)
    backend = FakeBackend()
    registry = BackendRegistry(
        WorklinkConfig(defaults=WorklinkDefaults(compute_backend="fake_compute"))
    )
    registry.register(backend)
    registry.register_compute(compute)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "completed"
    assert _base_fetch_command(repo, "feature/acp") in calls
    assert compute.specs[0].base_ref == "feature/acp"
    pr_call = next(call for call in calls if isinstance(call, list) and call[:3] == ["gh", "pr", "create"])
    assert pr_call[pr_call.index("--base") + 1] == "feature/acp"
    evidence = json.loads(result.evidence_path.read_text(encoding="utf-8"))
    assert evidence["base_ref"] == "feature/acp"


def test_unknown_leaf_target_branch_fails_without_falling_back_to_main(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    issue_json = ISSUE_JSON.replace(
        "- Suggested test command: echo ok",
        "- Target branch: feature/does-not-exist\\n- Suggested test command: echo ok",
    )
    calls, runner = _orchestrator_runner(
        repo,
        worktree,
        issue_json=issue_json,
        fetch_failure_base="feature/does-not-exist",
    )
    backend = FakeBackend()
    registry = _launching_registry(WorklinkConfig())
    registry.register(backend)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "failed"
    assert result.reason == "base repo fetch failed for origin/feature/does-not-exist"
    assert backend.orders == []
    assert not any(
        isinstance(c, list) and c[:3] == ["git", "-C", str(repo)] and c[-3:] == ["fetch", "origin", "main"]
        for c in calls
    )


def test_worklink_runner_uses_repository_base_over_deployment_default(tmp_path: Path) -> None:
    from mimir.plugins.core import policy_scope
    from mimir.plugins.manager import load_plugins

    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    (tmp_path / "worklink.yaml").write_text(
        "defaults:\n  base_branch: deployment-default\nrepository: jasoncarreira/mimir\n",
        encoding="utf-8",
    )
    (tmp_path / "repositories.yaml").write_text(
        f"""
repositories:
  - slug: jasoncarreira/mimir
    root: {repo}
    mode: rw
    origin: https://github.com/jasoncarreira/mimir.git
    base_branch: repository-base
    test_command: echo repository-tests
""".strip(),
        encoding="utf-8",
    )
    calls, runner = _orchestrator_runner(repo, worktree)
    backend = FakeBackend()
    registry = _launching_registry(WorklinkConfig())
    registry.register(backend)

    pytest.importorskip("mimir_cultivate")
    with policy_scope(load_plugins(enable="cultivate").policy):
        result = asyncio.run(
            WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
                441, backend_name="fake"
            )
        )

    assert result.status == "completed"
    assert _base_fetch_command(repo, "repository-base") in calls
    pr_calls = [call for call in calls if isinstance(call, list) and call[:3] == ["gh", "pr", "create"]]
    assert pr_calls[0][pr_calls[0].index("--base") + 1] == "repository-base"
    assert "echo repository-tests" in backend.orders[0].prompt


def test_worklink_run_base_override_beats_config(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    # Config says one base; the per-run override must win for both worktree + PR.
    (tmp_path / "worklink.yaml").write_text("defaults:\n  base_branch: develop\n")
    calls, runner = _orchestrator_runner(repo, worktree)
    backend = FakeBackend()
    registry = _launching_registry(WorklinkConfig())
    registry.register(backend)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok", base_branch="release/2.0"
        )
    )

    assert result.status == "completed"
    assert _base_fetch_command(repo, "release/2.0") in calls
    assert ["git", "clone", "--local", "--quiet", str(repo), str(worktree)] in calls
    assert ["git", "-C", str(worktree), "checkout", "-B", "issue/441-a1", _FAKE_CHECKOUT_BASE] in calls
    assert not any(
        isinstance(c, list) and c[:5] == ["git", "-C", str(repo), "worktree", "add"] and c[-1] == "develop"
        for c in calls
    )
    pr_calls = [c for c in calls if isinstance(c, list) and c[:3] == ["gh", "pr", "create"]]
    assert pr_calls and pr_calls[0][pr_calls[0].index("--base") + 1] == "release/2.0"


def test_worklink_disabled_base_fetch_fails_before_backend_dispatch(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    (tmp_path / "worklink.yaml").write_text("defaults:\n  base_fetch: false\n")
    calls, runner = _orchestrator_runner(repo, worktree)
    backend = FakeBackend()
    registry = _launching_registry(WorklinkConfig())
    registry.register(backend)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "failed"
    assert result.reason == "base repo fetch is disabled; refusing to build on an unverified base"
    assert backend.orders == []
    assert not any(
        isinstance(c, list) and c[:3] == ["git", "-C", str(repo)] and c[-3:-1] == ["fetch", "origin"]
        for c in calls
    )
    assert not any(
        isinstance(c, list) and c[:5] == ["git", "-C", str(repo), "worktree", "add"]
        for c in calls
    )




def test_backend_blocked_result_routes_leaf_to_blocked_with_reason(tmp_path: Path, monkeypatch) -> None:
    from mimir_cultivate.worklink import dispatch_failures

    attempted = []
    original = dispatch_failures.record_leaf_transition

    def record(*args, **kwargs):
        attempted.append(kwargs["kind"])
        return original(*args, **kwargs)

    monkeypatch.setattr(dispatch_failures, "record_leaf_transition", record)
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, runner = _orchestrator_runner(repo, worktree)

    class BlockingBackend(FakeBackend):
        async def interpret(self, order: WorkOrder, result: object) -> RawResult:
            self.orders.append(order)
            return RawResult(
                1,
                order.transcript_root / "fake.json",
                "blocked",
                "planner gave contradictory acceptance criteria",
                "planner gave contradictory acceptance criteria",
            )

    backend = BlockingBackend(write_change=False)
    registry = _launching_registry(WorklinkConfig())
    registry.register(backend)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "blocked"
    assert result.review_ready is False
    assert ["chainlink", "issue", "label", "441", "worklink:blocked"] in calls
    assert [
        "chainlink",
        "issue",
        "comment",
        "441",
        "WORKLINK_BLOCKED planner gave contradictory acceptance criteria",
    ] in calls
    assert not any(isinstance(call, list) and call[:3] == ["gh", "pr", "create"] for call in calls)
    evidence = (tmp_path / "state" / "worklink" / "evidence" / "441-1.json").read_text(
        encoding="utf-8"
    )
    assert '"status": "blocked"' in evidence
    assert "planner gave contradictory acceptance criteria" in evidence
    entries = list(dispatch_failures.load_failure_state(
        dispatch_failures.dispatch_failure_state_dir(tmp_path)
    )["factory_transitions"].values())
    assert attempted == ["leaf_blocked"]
    assert len(entries) == 1
    assert entries[0]["kind"] == "leaf_blocked"
    assert entries[0]["reason"] == "planner gave contradictory acceptance criteria"
    assert entries[0]["evidence_path"] == str(result.evidence_path)
    assert entries[0]["transcript_path"]
    assert entries[0]["checkout"] == str(result.checkout)
    assert entries[0]["branch"] == result.branch


def test_leaf_blocked_ledger_failure_keeps_transition_and_result(tmp_path, monkeypatch):
    from mimir_cultivate.worklink import dispatch_failures

    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, runner = _orchestrator_runner(repo, worktree)

    class BlockingBackend(FakeBackend):
        async def interpret(self, order, result):
            return RawResult(1, order.transcript_root / "fake.json", "blocked", "needs spec repair", "needs spec repair")

    registry = _launching_registry(WorklinkConfig())
    registry.register(BlockingBackend(write_change=False))
    attempts = []

    def fail(*args, **kwargs):
        attempts.append(kwargs["kind"])
        raise OSError("ledger unavailable")

    monkeypatch.setattr(dispatch_failures, "record_leaf_transition", fail)
    result = asyncio.run(WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
        441, backend_name="fake", test_command="echo ok",
    ))
    assert attempts == ["leaf_blocked"]
    assert result.status == "blocked" and result.reason == "needs spec repair"
    assert ["chainlink", "issue", "label", "441", "worklink:blocked"] in calls
    assert ["chainlink", "locks", "release", "441"] in calls



def test_worklink_runner_backend_nonzero_transitions_failed_without_pr(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, runner = _orchestrator_runner(repo, worktree)
    backend = FakeBackend(status="backend_error")
    registry = _launching_registry(WorklinkConfig())
    registry.register(backend)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "failed"
    assert result.review_ready is False
    assert not any(
        isinstance(call, list) and call[:3] == ["gh", "pr", "create"]
        for call in calls
    )
    assert ["chainlink", "issue", "label", "441", "worklink:ready"] in calls
    assert ["chainlink", "locks", "release", "441"] in calls


@pytest.mark.parametrize("failure_kind", ["result", "exception", "interruption"])
def test_leaf_incident_write_failure_preserves_claim_and_retained_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure_kind: str,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, runner = _orchestrator_runner(repo, worktree)

    class FailingBackend(FakeBackend):
        async def interpret(self, order: WorkOrder, result: object) -> RawResult:
            if failure_kind == "exception":
                raise RuntimeError("interpret exploded")
            if failure_kind == "interruption":
                raise KeyboardInterrupt("operator stop")
            return await super().interpret(order, result)

    config = WorklinkConfig(
        defaults=WorklinkDefaults(allow_autonomous_local_subprocess=True)
    )
    registry = _launching_registry(config)
    registry.register(FailingBackend(status="backend_error"))
    writes: list[int] = []

    def disk_failure(**kwargs: object) -> None:
        writes.append(int(kwargs["issue_id"]))
        raise OSError("disk full")

    monkeypatch.setattr(WorklinkConfig, "load", lambda *_: config)
    monkeypatch.setattr(orchestrator, "_record_run_failure", disk_failure)

    run = WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
        441,
        backend_name="fake",
        test_command="echo ok",
        autonomous=True,
    )
    if failure_kind == "interruption":
        with pytest.raises(KeyboardInterrupt, match="operator stop"):
            asyncio.run(run)
    else:
        with pytest.raises(OSError, match="disk full"):
            asyncio.run(run)

    assert writes == [441]
    assert load_run_state(tmp_path, 441) is not None
    assert not any(
        isinstance(call, list) and call[1:3] == ["locks", "release"]
        for call in calls
    )
    assert not any(
        isinstance(call, list)
        and (
            call[1:3] == ["issue", "label"]
            and call[-1] in {"worklink:ready", "worklink:blocked", "worklink:review"}
            or call[1:3] == ["issue", "unlabel"]
            and call[-1] == "worklink:in-progress"
        )
        for call in calls
    )


@pytest.mark.parametrize("failure_kind", ["result", "exception", "base-exception"])
def test_leaf_failure_is_durable_before_release_and_blocks_concurrent_core_admission(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure_kind: str,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    _, runner = _orchestrator_runner(repo, worktree)

    class FailingBackend(FakeBackend):
        async def interpret(self, order: WorkOrder, result: object) -> RawResult:
            if failure_kind == "exception":
                raise RuntimeError("interpret exploded")
            if failure_kind == "base-exception":
                raise KeyboardInterrupt("operator stop")
            return await super().interpret(order, result)

    config = WorklinkConfig(
        defaults=WorklinkDefaults(allow_autonomous_local_subprocess=True)
    )
    registry = _launching_registry(config)
    registry.register(FailingBackend(status="backend_error"))
    order_seen: list[str] = []
    real_record = orchestrator._record_run_failure

    def record_and_probe(**kwargs: object) -> dict[str, Any] | None:
        incident = real_record(**kwargs)
        order_seen.append("incident")
        concurrent: list[WorklinkRunResult] = []
        thread = threading.Thread(
            target=lambda: concurrent.append(
                run_worklink(
                    home=tmp_path, repo=repo, issue_id=441, autonomous=True
                )
            )
        )
        thread.start()
        thread.join(timeout=5)
        assert not thread.is_alive()
        [refused] = concurrent
        assert refused.status == "refused"
        assert refused.attempt is None
        return incident

    def release_after_incident(self: ChainlinkClaims, issue_id: int) -> bool:
        assert order_seen == ["incident"]
        order_seen.append("release")
        return True

    monkeypatch.setattr(WorklinkConfig, "load", lambda *_: config)
    monkeypatch.setattr(orchestrator, "_record_run_failure", record_and_probe)
    monkeypatch.setattr(ChainlinkClaims, "release_issue", release_after_incident)

    invocation = WorklinkRunner(
        home=tmp_path, repo=repo, runner=runner, registry=registry
    ).run(
        441,
        backend_name="fake",
        test_command="echo ok",
        autonomous=True,
    )
    if failure_kind == "base-exception":
        with pytest.raises(KeyboardInterrupt, match="operator stop"):
            asyncio.run(invocation)
        assert order_seen == ["incident"]
    else:
        result = asyncio.run(invocation)
        assert result.status == "failed"
        assert order_seen == ["incident", "release"]


def test_part_a_backend_exception_failed_transition_reports_not_applied(tmp_path: Path) -> None:
    _reset_logger_for_tests()
    events_path = tmp_path / "logs" / "events.jsonl"
    logger = init_logger(events_path, session_id="test-worklink")
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, base_runner = _orchestrator_runner(repo, worktree)

    def runner(
        args: Sequence[str] | str,
        *,
        cwd: Path | None = None,
        text: bool = True,
    ) -> subprocess.CompletedProcess:
        if isinstance(args, list) and args == [
            "chainlink", "issue", "label", "441", "worklink:ready"
        ]:
            calls.append(args)
            return cp(args, returncode=1, stderr="label add failed")
        return base_runner(args, cwd=cwd, text=text)

    class ExplodingBackend(FakeBackend):
        async def interpret(self, order: WorkOrder, result: object) -> RawResult:
            raise RuntimeError("interpret exploded")

    registry = _launching_registry(WorklinkConfig())
    registry.register(ExplodingBackend())

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "failed"
    logger.flush_sync()
    records = [json.loads(line) for line in events_path.read_text(encoding="utf-8").splitlines()]
    transition = [record for record in records if record["type"] == "worklink_transition"][-1]
    assert transition["status"] == "failed"
    assert transition["review_ready"] is False
    assert transition["pr_url"] is None
    assert transition["reason"] == "interpret exploded"
    assert transition["transition_applied"] is False
    assert transition["error"] == "label add failed"
    _reset_logger_for_tests()


def test_base_fetch_dns_retry_proceeds_to_backend(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir_cultivate.worklink.checkout as checkout

    repo = tmp_path / "repo"
    worktree = tmp_path / ".worklink" / repo.name / "441-1"
    _, base_runner = _orchestrator_runner(repo, worktree)
    fetches = []
    delays = []
    monkeypatch.setattr(checkout.time, "sleep", delays.append)

    def runner(args: Sequence[str] | str, **kwargs: Any) -> subprocess.CompletedProcess:
        if args == _base_fetch_command(repo, "main"):
            fetches.append(args)
            if len(fetches) == 1:
                return cp(args, returncode=128, stderr="fatal: Could not resolve host: github.com")
        return base_runner(args, **kwargs)

    backend = FakeBackend()
    registry = _launching_registry(WorklinkConfig())
    registry.register(backend)
    result = asyncio.run(WorklinkRunner(
        home=tmp_path, repo=repo, runner=runner, registry=registry,
    ).run(441, backend_name="fake", test_command="echo ok"))
    assert result.status == "completed", result.reason
    assert len(backend.orders) == 1
    assert len(fetches) == 2
    assert delays == [10]


@pytest.mark.parametrize("retry_after", ["valid", None, "invalid", "2026-11-26T00:00:00"])
def test_base_fetch_transient_backoff_is_inactive_but_fail_closed(
    tmp_path: Path, retry_after: str | None,
) -> None:
    from mimir_cultivate.worklink.dispatch_failures import (
        autonomous_dispatch_block_reason, current_failure_identity,
        failure_state_transaction, pending_failure_alerts, record_failure,
    )

    now = datetime(2026, 11, 26, tzinfo=UTC)
    entry = record_failure(
        tmp_path, issue_id=441, attempt=1, exit_status=1,
        error="base fetch transient", log_path=None, work_started=False,
        failure_kind="base_fetch_transient", now=now,
    )
    assert entry["active"] is False
    assert entry["attempt_consumed"] is False
    assert current_failure_identity(tmp_path, 441) is None
    if retry_after != "valid":
        with failure_state_transaction(tmp_path) as state:
            state["issues"]["441"]["retry_after"] = retry_after
        assert autonomous_dispatch_block_reason(tmp_path, 441, now=now + timedelta(days=1))
        assert pending_failure_alerts(tmp_path, now=now + timedelta(days=1)) == ({441}, [])
    else:
        expiry = now + timedelta(minutes=5)
        assert entry["retry_after"] == expiry.isoformat()
        assert autonomous_dispatch_block_reason(tmp_path, 441, now=expiry - timedelta(seconds=1))
        assert pending_failure_alerts(tmp_path, now=expiry - timedelta(seconds=1)) == ({441}, [])
        assert autonomous_dispatch_block_reason(tmp_path, 441, now=expiry) is None
        assert pending_failure_alerts(tmp_path, now=expiry) == (set(), [])


@pytest.mark.parametrize("failure", [
    "ref_lock", "fresh_lock", "stale_lock", "network", "unknown",
    "auth", "missing_ref", "after_checkout", "after_checkout_network", "credit_write",
])
def test_base_fetch_contention_defers_without_consuming_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str,
) -> None:
    import mimir_cultivate.worklink.checkout as checkout
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.claims import BASE_FETCH_DEFERRED_PREFIX
    from mimir_cultivate.worklink.dispatch_failures import (
        autonomous_dispatch_block_reason, dispatch_failure_state_dir, load_failure_state, pending_failure_alerts,
    )
    import mimir_cultivate.worklink.dispatch_failures as dispatch_failures

    clock = datetime.now(UTC)

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock

    monkeypatch.setattr(dispatch_failures, "datetime", Clock)

    _reset_logger_for_tests()
    logger = init_logger(tmp_path / "events.jsonl", session_id="base-fetch")
    repo = tmp_path / "repo"
    worktree = tmp_path / ".worklink" / repo.name / "441-1"
    calls, base_runner = _orchestrator_runner(repo, worktree)
    comments: list[str] = []
    fetches: list[Sequence[str]] = []
    delays = []
    labels = {"worklink:ready"}
    monkeypatch.setattr(checkout.time, "sleep", delays.append)
    config = WorklinkConfig(defaults=WorklinkDefaults(allow_autonomous_local_subprocess=True))
    monkeypatch.setattr(WorklinkConfig, "load", lambda *_: config)
    ref_lock = repo / ".git" / "refs" / "remotes" / "origin" / "main.lock"
    if failure in {"fresh_lock", "stale_lock"}:
        ref_lock.parent.mkdir(parents=True, exist_ok=True)
        ref_lock.write_text("external lock")
        monkeypatch.setattr(checkout.time, "time", lambda: 2000.0)
        timestamp = 1000 if failure == "stale_lock" else 1999
        os.utime(ref_lock, (timestamp, timestamp))

    def runner(args: Sequence[str] | str, **kwargs: Any) -> subprocess.CompletedProcess:
        if isinstance(args, list):
            if args[:5] == ["git", "-C", str(repo), "rev-parse", "--git-path"]:
                return cp(args, stdout=str(ref_lock))
            if args[:4] == ["chainlink", "issue", "show", "441"]:
                calls.append(args)
                issue = json.loads(ISSUE_JSON)
                issue["comments"] = [{"body": comment} for comment in comments]
                issue["labels"] = sorted(labels)
                return cp(args, stdout=json.dumps(issue))
            if args == _base_fetch_command(repo, "main"):
                calls.append(args)
                fetches.append(args)
                if failure not in {"after_checkout", "after_checkout_network"}:
                    return cp(args, returncode=1, stderr=(
                        "fatal: Could not resolve host: github.com" if failure == "network" else
                        "network down" if failure == "unknown" else
                        "fatal: The requested URL returned error: 403" if failure == "auth" else
                        "fatal: couldn't find remote ref main" if failure == "missing_ref" else
                        "error: cannot lock ref 'refs/remotes/origin/main': is at abc but expected def"
                    ))
            if args[:3] == ["chainlink", "issue", "comment"]:
                if args[-1].startswith(BASE_FETCH_DEFERRED_PREFIX) and failure == "credit_write":
                    calls.append(args)
                    return cp(args, returncode=1, stderr="credit persistence failed")
                comments.append(args[-1])
            if args[:3] == ["chainlink", "issue", "label"]:
                labels.add(args[-1])
            if args[:3] == ["chainlink", "issue", "unlabel"]:
                labels.discard(args[-1])
        return base_runner(args, **kwargs)

    class Backend(FakeBackend):
        async def interpret(self, order: WorkOrder, result: object) -> RawResult:
            # A similarly typed exception after checkout must NOT grant credit.
            if failure == "after_checkout_network":
                raise checkout.BaseFetchTransientError("backend failure, not prework")
            raise checkout.BaseFetchContentionError("backend failure, not prework")

    registry = BackendRegistry(config)
    registry.register(Backend())
    compute = FakeCompute(shared_filesystem=True)
    registry.register_compute(compute)
    registry.select_compute = lambda **_: compute
    claims = ChainlinkClaims(agent_id="test", runner=runner, home_path=tmp_path)
    try:
        # Two free deferrals, then an active incident stops automatic dispatch.
        # Explicit operator retries still charge the remaining attempt budget.
        capped = failure in {"ref_lock", "network"}
        for ordinal in range(1, 6 if capped else 2):
            result = asyncio.run(WorklinkRunner(
                home=tmp_path, repo=repo, runner=runner, registry=registry,
            ).run(441, backend_name="fake", test_command="echo ok", autonomous=ordinal <= 3))
            assert result.attempt == ordinal, result.reason
            incident = load_failure_state(dispatch_failure_state_dir(tmp_path))["issues"]["441"]
            if failure in {"unknown", "auth", "missing_ref", "after_checkout", "after_checkout_network", "stale_lock"} or (capped and ordinal > 2):
                assert result.status == "failed"
                assert incident["attempt_consumed"] is True
                assert incident["active"] is True
                assert incident["failure_kind"] == "operator_required"
                assert pending_failure_alerts(dispatch_failure_state_dir(tmp_path))[1]
                assert claims.attempts_used(comments) == (ordinal - 2 if capped else 1)
                if not capped:
                    assert not any(c.startswith(BASE_FETCH_DEFERRED_PREFIX) for c in comments)
                    if failure == "stale_lock":
                        assert str(ref_lock) in incident["terminal_error"]
                        assert "stale base fetch ref lock" in result.reason
                        assert ref_lock.read_text() == "external lock"
                    break
                assert sum(c.startswith(BASE_FETCH_DEFERRED_PREFIX) for c in comments) == 2
                assert labels == {"worklink:blocked"}
                if ordinal == 3:
                    comments_before = list(comments)
                    fetch_count_before = len(fetches)
                    blocked = asyncio.run(WorklinkRunner(
                        home=tmp_path, repo=repo, runner=runner, registry=registry,
                    ).run(441, backend_name="fake", test_command="echo ok", autonomous=True))
                    assert blocked.status == "refused"
                    assert blocked.attempt is None
                    assert "unresolved Worklink incident" in blocked.reason
                    assert comments == comments_before
                    assert len(fetches) == fetch_count_before
                continue
            assert result.status == "refused"
            assert incident["attempt_consumed"] is False
            assert incident["active"] is False
            if failure == "credit_write":
                # No durable budget credit means no rearm or lock release.
                assert load_run_state(tmp_path, 441) is not None
                assert "worklink:in-progress" in labels
                assert not any(isinstance(c, list) and c[:3] == ["chainlink", "locks", "release"] for c in calls)
                break
            assert labels == {"worklink:ready"}
            assert claims.attempts_used(comments) == 0
            assert claims.next_attempt(comments) == ordinal + 1
            assert load_run_state(tmp_path, 441) is None
            if failure == "network":
                state_dir = dispatch_failure_state_dir(tmp_path)
                assert incident["failure_kind"] == "base_fetch_transient"
                assert pending_failure_alerts(state_dir) == ({441}, [])
                comments_before = list(comments)
                fetch_count_before = len(fetches)
                blocked = asyncio.run(WorklinkRunner(
                    home=tmp_path, repo=repo, runner=runner, registry=registry,
                ).run(441, backend_name="fake", test_command="echo ok", autonomous=True))
                assert blocked.status == "refused"
                assert blocked.attempt is None
                assert "backoff" in blocked.reason
                assert comments == comments_before
                assert len(fetches) == fetch_count_before
                clock += timedelta(minutes=6)
                assert pending_failure_alerts(state_dir) == (set(), [])
            assert autonomous_dispatch_block_reason(dispatch_failure_state_dir(tmp_path), 441) is None
        if failure not in {"after_checkout", "after_checkout_network"}:
            assert compute.specs == []
        assert len(fetches) == (
            20 if failure == "network" else
            1 if failure in {"unknown", "auth", "missing_ref", "after_checkout", "after_checkout_network"} else
            3 * (5 if failure == "ref_lock" else 1)
        )
        if failure == "fresh_lock":
            assert ref_lock.read_text() == "external lock"
        if capped:
            assert delays == ([10, 20, 30] if failure == "network" else [0.1, 0.2]) * 5
            assert sum(isinstance(c, list) and c[:3] == ["chainlink", "locks", "release"] for c in calls) == 5
            assert claims.claim_issue(441, comments).attempts_exhausted
            logger.flush_sync()
            events = [json.loads(line) for line in (tmp_path / "events.jsonl").read_text().splitlines()]
            assert [e["attempt_consumed"] for e in events if e["type"] == "worklink_run_failed"] == [False, False, True, True, True]
            assert [e["status"] for e in events if e["type"] == "worklink_transition"] == ["refused", "refused", "failed", "failed", "failed"]
    finally:
        _reset_logger_for_tests()


def test_no_pr_blocked_failed_transition_still_emits_and_propagates(tmp_path: Path) -> None:
    _reset_logger_for_tests()
    events_path = tmp_path / "logs" / "events.jsonl"
    logger = init_logger(events_path, session_id="test-worklink")
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, base_runner = _orchestrator_runner(repo, worktree)

    def runner(
        args: Sequence[str] | str,
        *,
        cwd: Path | None = None,
        text: bool = True,
    ) -> subprocess.CompletedProcess:
        if isinstance(args, list) and args == [
            "chainlink", "issue", "label", "441", "worklink:blocked"
        ]:
            calls.append(args)
            return cp(args, returncode=1, stderr="label add failed")
        return base_runner(args, cwd=cwd, text=text)

    class BlockingBackend(FakeBackend):
        async def interpret(self, order: WorkOrder, result: object) -> RawResult:
            self.orders.append(order)
            return RawResult(
                1,
                order.transcript_root / "fake.json",
                "blocked",
                "planner gave contradictory acceptance criteria",
                "planner gave contradictory acceptance criteria",
            )

    registry = _launching_registry(WorklinkConfig())
    registry.register(BlockingBackend(write_change=False))

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    # The completion-path exception reaches the runner's failure handler instead
    # of returning ``blocked``, so run_worklink records a failure rather than
    # clearing the failure ledger through _record_run_success.
    assert result.status == "failed"
    assert result.reason == "label add failed"
    assert not any(
        isinstance(call, list) and call[:3] == ["gh", "pr", "create"] for call in calls
    )
    logger.flush_sync()
    records = [json.loads(line) for line in events_path.read_text(encoding="utf-8").splitlines()]
    transitions = [record for record in records if record["type"] == "worklink_transition"]
    assert len(transitions) == 2
    blocked_transition, failure_transition = transitions
    assert blocked_transition["status"] == "blocked"
    assert blocked_transition["review_ready"] is False
    assert blocked_transition["pr_url"] is None
    assert blocked_transition["transition_applied"] is False
    assert blocked_transition["error"] == "label add failed"
    assert failure_transition["status"] == "failed"
    assert failure_transition["reason"] == "label add failed"
    assert failure_transition["transition_applied"] is True
    _reset_logger_for_tests()


def test_published_completion_failed_transition_still_emits_not_applied(tmp_path: Path) -> None:
    _reset_logger_for_tests()
    events_path = tmp_path / "logs" / "events.jsonl"
    logger = init_logger(events_path, session_id="test-worklink")
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, base_runner = _orchestrator_runner(repo, worktree)

    def runner(
        args: Sequence[str] | str,
        *,
        cwd: Path | None = None,
        text: bool = True,
        timeout: float = 1800,
    ) -> subprocess.CompletedProcess:
        if isinstance(args, list) and args == [
            "chainlink", "issue", "label", "441", "worklink:review"
        ]:
            calls.append(args)
            return cp(args, returncode=1, stderr="label add failed")
        return base_runner(args, cwd=cwd, text=text, timeout=timeout)

    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "completed"
    assert result.pr_url == "https://github.com/jasoncarreira/mimir/pull/999"
    logger.flush_sync()
    records = [json.loads(line) for line in events_path.read_text(encoding="utf-8").splitlines()]
    transitions = [record for record in records if record["type"] == "worklink_transition"]
    assert len(transitions) == 1
    transition = transitions[0]
    assert transition["status"] == "completed"
    assert transition["review_ready"] is True
    assert transition["pr_url"] == result.pr_url
    assert transition["transition_applied"] is False
    assert transition["error"] == "label add failed"
    _reset_logger_for_tests()


def test_worklink_runner_timeout_transitions_failed_without_pr(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, runner = _orchestrator_runner(repo, worktree)
    backend = FakeBackend(status="timeout")
    registry = _launching_registry(WorklinkConfig())
    registry.register(backend)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "failed"
    assert not any(
        isinstance(call, list) and call[:3] == ["gh", "pr", "create"]
        for call in calls
    )
    assert ["chainlink", "issue", "label", "441", "worklink:ready"] in calls


@pytest.mark.parametrize("timeout_kind", ["none", "run", "lease"])
def test_gate_timeout_blocks_instead_of_retrying(tmp_path: Path, monkeypatch, timeout_kind: str) -> None:
    timed_out = timeout_kind != "none"
    if timeout_kind == "lease":
        from mimir_cultivate.worklink import evidence

        async def lease_expired(*args, **kwargs):
            return ComputeResult(124, "", "lease wait expired", lease_wait_timed_out=True)

        monkeypatch.setattr(evidence, "_run_gate_with_lease", lease_expired)
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    (tmp_path / "worklink.yaml").write_text(
        "defaults:\n  allow_autonomous_local_subprocess: true\n",
        encoding="utf-8",
    )
    calls, base_runner = _orchestrator_runner(repo, worktree)

    def runner(args, **kwargs):
        if isinstance(args, str):
            calls.append(args)
            if timed_out:
                raise subprocess.TimeoutExpired(args, kwargs["timeout"], output=b"gate stalled")
            return cp(args, returncode=1, stdout="assertion failed\n")
        return base_runner(args, **kwargs)

    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())
    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok", autonomous=True,
        )
    )

    assert result.attempt == 1
    assert result.status == ("blocked" if timed_out else "failed")
    assert not result.review_ready
    assert result.pr_url is None
    assert ["chainlink", "issue", "label", "441", "worklink:blocked"] in calls
    assert ["chainlink", "issue", "label", "441", "worklink:ready"] not in calls
    assert ["chainlink", "locks", "release", "441"] in calls
    assert not any(isinstance(call, list) and call[:3] == ["gh", "pr", "create"] for call in calls)
    evidence = json.loads(result.evidence_path.read_text(encoding="utf-8"))
    assert evidence["tests"]["timed_out"] is (timeout_kind == "run")
    assert evidence["tests"]["lease_wait_timed_out"] is (timeout_kind == "lease")
    reason = {"run": "gate_timed_out", "lease": "gate_lease_wait_timeout", "none": "tests_failed"}[timeout_kind]
    assert any(
        isinstance(call, list) and call[:3] == ["chainlink", "issue", "comment"]
        and reason in call[-1] for call in calls
    )
    if not timed_out:
        from mimir_cultivate.worklink.dispatch_failures import dispatch_failure_state_dir, load_failure_state

        incident = load_failure_state(dispatch_failure_state_dir(tmp_path))["issues"]["441"]
        assert incident["failure_kind"] == "tests_failed"


def test_worklink_runner_dirty_after_commit_fails_before_push(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, runner = _orchestrator_runner(repo, worktree, dirty_after_commit=True)
    backend = FakeBackend()
    registry = _launching_registry(WorklinkConfig())
    registry.register(backend)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )

    assert result.status == "blocked"
    assert result.reason == "publication commit failed: checkout still dirty after Worklink commit"
    assert not any(
        isinstance(call, list)
        and call[:3] == ["git", "-C", str(repo)]
        and call[3] == "push"
        for call in calls
    )
    assert ["chainlink", "issue", "label", "441", "worklink:blocked"] in calls
    assert ["chainlink", "issue", "label", "441", "worklink:ready"] not in calls

STRICT_ISSUE_JSON = '''{
  "id": 443,
  "title": "strict worklink leaf",
  "description": "Acceptance criteria:\\n- [ ] implement it\\n- [ ] uv run pytest -q tests/test_worklink_orchestrator.py\\n\\nReview criteria:\\n- reviewer verifies scope\\n\\nWorklink notes:\\n- Scope: mimir/worklink\\n- Out of scope: docs-only cleanup\\n- Suggested test command: uv run pytest -q tests/test_worklink_orchestrator.py",
  "labels": ["worklink", "worklink:ready"],
  "parent_id": 380,
  "comments": []
}'''


INVALID_STRICT_ISSUE_JSON = (
    '{\n'
    '  "id": 443,\n'
    '  "title": "strict malformed worklink leaf",\n'
    '  "description": "Acceptance criteria:\\nplain bullet without checklist\\n\\nReview criteria:\\n- reviewer verifies scope",\n'
    '  "labels": ["worklink", "worklink:ready"],\n'
    '  "parent_id": 380,\n'
    '  "created_at": "2026-06-18T11:58:52Z",\n'
    '  "comments": []\n'
    '}'
)


@pytest.mark.parametrize("ledger_failure", [False, True])
def test_worklink_runner_demotes_template_invalid_ready_leaf_before_claim(
    tmp_path: Path, monkeypatch, ledger_failure: bool,
) -> None:
    from mimir_cultivate.worklink import dispatch_failures
    if ledger_failure:
        def fail(*args, **kwargs):
            raise OSError("ledger unavailable")
        monkeypatch.setattr(dispatch_failures, "record_leaf_transition", fail)
    repo = tmp_path / "repo"
    calls: list[Sequence[str] | str] = []

    def runner(args: Sequence[str] | str, *, cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "443"]:
            return cp(args, stdout=INVALID_STRICT_ISSUE_JSON)
        if isinstance(args, list) and args[:3] in (
            ["chainlink", "issue", "unlabel"],
            ["chainlink", "issue", "label"],
            ["chainlink", "issue", "comment"],
        ):
            return cp(args)
        raise AssertionError(f"unexpected call after validation failure: {args}")

    registry = BackendRegistry(WorklinkConfig())
    registry.register(FakeBackend())

    with pytest.raises(LeafValidationError, match="acceptance checklist item"):
        asyncio.run(
            WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
                443, backend_name="fake", test_command="echo ok"
            )
        )

    assert ["chainlink", "issue", "unlabel", "443", "worklink:ready"] in calls
    assert ["chainlink", "issue", "label", "443", "worklink:blocked"] in calls
    comments = [
        call
        for call in calls
        if isinstance(call, list) and call[:4] == ["chainlink", "issue", "comment", "443"]
    ]
    assert comments and "acceptance checklist item" in comments[0][4]
    # The invalid leaf is removed from the ready queue before any worker claim,
    # so the poller cannot redispatch this same lowest-id leaf forever.
    assert not any(
        isinstance(call, list) and call[:3] == ["chainlink", "locks", "claim"]
        for call in calls
    )
    from mimir_cultivate.worklink.dispatch_failures import dispatch_failure_state_dir, load_failure_state
    notices = list(load_failure_state(dispatch_failure_state_dir(tmp_path)).get("factory_transitions", {}).values())
    if ledger_failure:
        assert notices == []
    else:
        assert len(notices) == 1 and notices[0]["kind"] == "leaf_template_invalid"
        assert notices[0]["attempt"] == 0 and "acceptance checklist item" in notices[0]["reason"]


def test_worklink_runner_does_not_demote_epic_brief_for_leaf_template(tmp_path: Path) -> None:
    issue = IssueContext(
        774,
        "epic brief",
        "Build integrated epic mode as the default routing path.",
        {"worklink:ready", "worklink:epic"},
        created_at=datetime(2026, 6, 18, tzinfo=UTC),
    )
    calls: list[Sequence[str] | str] = []

    def runner(args: Sequence[str] | str, *, cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        return cp(args)

    validate_leaf(issue)
    _demote_template_invalid_ready_leaf(
        issue,
        reason="issue missing planner template: Acceptance criteria",
        runner=runner,
        chainlink_bin="chainlink",
    )

    assert calls == []


def test_worklink_runner_dry_run_reports_template_error_without_demoting(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    calls: list[Sequence[str] | str] = []

    def runner(args: Sequence[str] | str, *, cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "443"]:
            return cp(args, stdout=INVALID_STRICT_ISSUE_JSON)
        raise AssertionError(f"dry-run must not mutate after validation failure: {args}")

    registry = BackendRegistry(WorklinkConfig())
    registry.register(FakeBackend())

    with pytest.raises(LeafValidationError, match="acceptance checklist item"):
        asyncio.run(
            WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
                443, backend_name="fake", test_command="echo ok", dry_run=True
            )
        )

    assert calls == [["chainlink", "issue", "show", "443", "--json"]]


def test_validate_leaf_requires_worklink_notes_template_for_new_issues() -> None:
    issue = IssueContext(
        443,
        "new loose leaf",
        "Acceptance criteria:\n- [ ] do it\n\nReview criteria: reviewer checks it",
        {"worklink"},
    )

    with pytest.raises(LeafValidationError, match="Worklink notes"):
        validate_leaf(issue)


def test_validate_leaf_warns_for_legacy_leaves_without_orphaning_them() -> None:
    issue = IssueContext(
        445,
        "legacy queued leaf",
        "Acceptance criteria:\n- [ ] do it\n\nReview criteria: reviewer checks it",
        {"worklink"},
        created_at=datetime(2026, 6, 11, tzinfo=UTC),
    )

    with pytest.warns(RuntimeWarning, match="legacy pre-contract leaf"):
        validate_leaf(issue)


def test_planner_prompt_renders_single_leaf_template_constant() -> None:
    from mimir.prompt_templates import bundled_defaults
    from mimir_cultivate.worklink.planning import LEAF_TEMPLATE_MARKDOWN

    root = Path(__file__).parent.parent
    prompt_path = root / "plugins/cultivate/mimir_cultivate/prompt_templates/decompose.md"
    prompt = prompt_path.read_text(encoding="utf-8")
    rendered = render_decomposition_prompt(
        template_path=prompt_path,
        parent_id=380,
        title="parent",
        labels="worklink",
        priority="normal",
        description="parent body",
    )

    assert "{leaf_template}" in prompt
    assert LEAF_TEMPLATE_MARKDOWN not in prompt
    assert LEAF_TEMPLATE_MARKDOWN in rendered
    assert "chainlink issue subissue 380" in rendered
    assert "decompose.md" not in bundled_defaults()
    assert "worklink-order.md" not in bundled_defaults()


def test_cultivate_planner_template_is_provider_owned() -> None:
    planning = pytest.importorskip("mimir_cultivate.worklink.planning")
    from mimir_cultivate.worklink.planning import LEAF_TEMPLATE_MARKDOWN

    root = Path(__file__).parent.parent
    plugin = root / "plugins/cultivate/mimir_cultivate/prompt_templates/decompose.md"
    assert not (root / "mimir/prompt_templates/decompose.md").exists()
    assert planning.LEAF_TEMPLATE_MARKDOWN == LEAF_TEMPLATE_MARKDOWN
    rendered = planning.render_decompose_prompt(plugin.read_text(encoding="utf-8"))
    assert LEAF_TEMPLATE_MARKDOWN in rendered and "{leaf_template}" not in rendered


def test_skill_embeds_single_leaf_template_constant() -> None:
    from mimir_cultivate.worklink.planning import LEAF_TEMPLATE_MARKDOWN

    root = Path(__file__).parent.parent
    skill = (root / "plugins/cultivate/mimir_cultivate/defaults/skills" / "chainlink-orchestrator" / "SKILL.md").read_text(
        encoding="utf-8"
    )

    assert LEAF_TEMPLATE_MARKDOWN in skill


def test_chainlink_orchestrator_skill_points_to_packaged_planner_prompt() -> None:
    from importlib.resources import files

    root = Path(__file__).parent.parent
    skill = (root / "plugins/cultivate/mimir_cultivate/defaults/skills" / "chainlink-orchestrator" / "SKILL.md").read_text(
        encoding="utf-8"
    )
    match = re.search(r"planner prompt at `([^`]+)`", skill)
    assert match is not None
    path = Path(match.group(1))
    assert path.parts[:2] == ("mimir_cultivate", "prompt_templates")
    assert files("mimir_cultivate").joinpath(*path.parts[1:]).is_file()
    assert 'importlib.resources.files("mimir_cultivate").joinpath("prompt_templates/decompose.md")' in skill


def test_chainlink_orchestrator_passes_controller_environment_overrides() -> None:
    root = Path(__file__).parent.parent
    manifest = json.loads(
        (
            root
            / "plugins/cultivate/mimir_cultivate/defaults/skills"
            / "chainlink-orchestrator"
            / "pollers.json"
        ).read_text(encoding="utf-8")
    )

    pass_env = manifest["pollers"][0]["pass_env"]
    assert "MIMIR_FACTORY_PUBLISHING_IDENTITY" in pass_env
    assert "FACTORY_PUBLISHING_IDENTITY" in pass_env
    # Plugin selection reaches the worker without selecting the declined contained
    # checkout barrier (#1434). This protects the source repo, not credentials
    # (virtiofs ownership remains tracked in #1435) or sibling runs.
    assert "MIMIR_PLUGINS" in pass_env
    assert "MIMIR_CODING_ENABLED" not in pass_env


def test_worklink_ignores_planner_suggested_test_command_by_default(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[Sequence[str] | str] = []

    issue_json = STRICT_ISSUE_JSON.replace(
        "- Suggested test command: uv run pytest -q tests/test_worklink_orchestrator.py",
        "- Suggested test command: echo planner-controlled; touch /tmp/owned",
    )

    def runner(args: Sequence[str] | str) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "443"]:
            return cp(args, stdout=issue_json)
        if isinstance(args, list) and args[:4] == ["git", "-C", str(tmp_path / "repo"), "config"]:
            return cp(args, stdout="git@github.com:jasoncarreira/mimir.git\n")
        return cp(args)

    (tmp_path / "worklink.yaml").write_text("defaults:\n  test_command: echo safe\n", encoding="utf-8")
    backend = FakeBackend()
    registry = BackendRegistry(WorklinkConfig())
    registry.register(backend)

    result = asyncio.run(
        WorklinkRunner(
            home=tmp_path, repo=tmp_path / "repo", runner=runner, registry=registry
        ).run(443, backend_name="fake", dry_run=True)
    )

    out = capsys.readouterr().out
    assert result.dry_run is True
    assert "echo planner-controlled; touch /tmp/owned" in out
    assert "NOT done until the gate command below passes" in out
    assert "  echo safe" in out


def test_decompose_prompt_teaches_chainlink_block_argument_order() -> None:
    prompt = (Path(__file__).parent.parent / "plugins/cultivate/mimir_cultivate/prompt_templates/decompose.md").read_text(
        encoding="utf-8"
    )

    assert "chainlink issue block <ID-that-is-blocked> <BLOCKER>" in prompt
    assert "blocked issue id comes first" in prompt
    assert "chainlink issue block <blocker> <blocked>" not in prompt



def test_worklink_prompt_keeps_planner_suggestion_advisory(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[Sequence[str] | str] = []

    issue_json = STRICT_ISSUE_JSON.replace(
        "- Suggested test command: uv run pytest -q tests/test_worklink_orchestrator.py",
        "- Suggested test command: `cd /workspace/mimir && pytest -q tests/test_identities.py`",
    )

    def runner(args: Sequence[str] | str) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "443"]:
            return cp(args, stdout=issue_json)
        if isinstance(args, list) and args[:4] == ["git", "-C", str(tmp_path / "repo"), "config"]:
            return cp(args, stdout="git@github.com:jasoncarreira/mimir.git\n")
        return cp(args)

    (tmp_path / "worklink.yaml").write_text("defaults:\n  test_command: echo safe\n", encoding="utf-8")
    backend = FakeBackend()
    registry = BackendRegistry(WorklinkConfig())
    registry.register(backend)

    result = asyncio.run(
        WorklinkRunner(
            home=tmp_path, repo=tmp_path / "repo", runner=runner, registry=registry
        ).run(443, backend_name="fake", dry_run=True)
    )

    out = capsys.readouterr().out
    assert result.dry_run is True
    assert "NOT done until the gate command below passes" in out
    assert "Treat it as advisory only" in out
    assert "  echo safe" in out
    assert "  cd /workspace/mimir && pytest -q tests/test_identities.py" not in out

@pytest.mark.parametrize("backend_name", ["feature_factory", "opencode", "dummy"])
@pytest.mark.parametrize("worker_eligible", [False, True])
def test_registered_backends_use_isolated_checkout_by_default(
    backend_name: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, worker_eligible: bool,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    registry = BackendRegistry(WorklinkConfig())
    if backend_name == "dummy":
        registry.register(FakeBackend())
        backend_name = "fake"
    backend = registry.get(backend_name)
    lease = CheckoutLease(
        issue_id=517,
        attempt=2,
        repo=tmp_path,
        path=tmp_path / "checkout",
        branch="issue/517-a2",
        base_ref="main",
        isolated_checkout=True,
    )
    calls: list[tuple[Path, dict[str, object]]] = []

    def create_checkout(repo: Path, **kwargs: object) -> CheckoutLease:
        calls.append((repo, kwargs))
        return lease

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    monkeypatch.setattr(orchestrator, "create_isolated_checkout", create_checkout)

    result = orchestrator._create_backend_checkout(
        tmp_path,
        issue_id=517,
        attempt=2,
        base="main",
        backend=backend,
        runner=runner,
        worker_eligible=worker_eligible,
    )

    assert result is lease
    assert calls == [
        (
            tmp_path,
            {
                "issue_id": 517,
                "attempt": 2,
                "base": "main",
                "checkout_branch": "main" if backend_name == "feature_factory" else None,
                "base_fetch": True,
                "event_logger": None,
                "runner": runner,
                "worker_eligible": worker_eligible,
                "factory_worker": worker_eligible and backend_name == "feature_factory",
            },
        )
    ]


def test_factory_checkout_has_three_way_target_branch_agreement_without_detached_head(
    tmp_path: Path,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "-q", "--bare", str(origin)], check=True)
    repo = tmp_path / "repo"
    subprocess.run(["git", "clone", "-q", str(origin), str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@example.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True)
    (repo / "seed.txt").write_text("seed\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "seed.txt"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "seed"], check=True)
    subprocess.run(["git", "-C", str(repo), "push", "-q", "origin", "HEAD:main"], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "checkout", "-q", "-b", "feature/acp"], check=True
    )
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-q", "--allow-empty", "-m", "feature"],
        check=True,
    )
    subprocess.run(
        ["git", "-C", str(repo), "push", "-q", "origin", "feature/acp"], check=True
    )

    lease = orchestrator._create_backend_checkout(
        repo,
        issue_id=1483,
        attempt=1,
        base="feature/acp",
        backend=FeatureFactoryBackend(),
        runner=lambda args: subprocess.run(
            args, capture_output=True, text=True, check=False
        ),
    )
    symbolic = subprocess.run(
        ["git", "-C", str(lease.path), "symbolic-ref", "--quiet", "--short", "HEAD"],
        capture_output=True,
        text=True,
        check=False,
    )
    sandbox = lease.path / ".factory-sandboxes" / "chainlink-1483"
    status = parse_factory_status(
        {
            "run_id": "chainlink-1483",
            "valid": True,
            "sandbox_path": str(sandbox),
            "status": "running",
            "mode": "autonomous",
            "branch": "feature/chainlink-1483",
            "pr_base": symbolic.stdout.strip(),
            "pr_draft": False,
            "lock": "fresh",
            "dead_lock": False,
        }
    )
    record = FactoryRunRecord(
        run_id="chainlink-1483",
        issue_id=1483,
        attempt=1,
        repository="owner/repo",
        base_ref="feature/acp",
        branch="feature/chainlink-1483",
        launcher="/opt/factory/bin/factory.js",
        sandbox=str(sandbox),
        session=None,
        handle=None,
        status=None,
        observed_at=None,
        controller_phase="running",
    )

    assert symbolic.returncode == 0, "factory placement must never leave a detached HEAD"
    assert status.pr_base == symbolic.stdout.strip() == record.base_ref
    assert lease.branch == record.base_ref
    orchestrator._require_factory_status(status, record)


def test_concurrent_opencode_checkouts_do_not_share_parent_git_project(tmp_path: Path) -> None:
    """#1019: linked attempts share the parent's git project, making a sibling
    reachable to OpenCode's repo-wide search before external_directory applies.

    Exercise the real backend checkout route twice: each OpenCode attempt must be
    a standalone repository, so neither the sibling nor parent repo is under its
    git toplevel/common directory while the full base history remains readable.
    """
    from mimir_cultivate.worklink.orchestrator import _create_backend_checkout

    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "-q", "--bare", str(origin)], check=True)
    repo = tmp_path / "repo"
    subprocess.run(["git", "clone", "-q", str(origin), str(repo)], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "config", "user.email", "t@example.com"], check=True
    )
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True)
    (repo / "shared.txt").write_text("base\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "shared.txt"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "base"], check=True)
    subprocess.run(["git", "-C", str(repo), "push", "-q", "origin", "HEAD:main"], check=True)

    leases = [
        _create_backend_checkout(
            repo,
            issue_id=issue,
            attempt=1,
            base="main",
            backend=BackendRegistry(WorklinkConfig()).get("opencode"),
            runner=lambda args: subprocess.run(args, capture_output=True, text=True, check=False),
        )
        for issue in (1018, 1014)
    ]

    assert all(lease.isolated_checkout for lease in leases)
    assert not any(lease.path.is_relative_to(repo) for lease in leases)
    assert leases[0].path.parent == leases[1].path.parent
    for lease, sibling in ((leases[0], leases[1]), (leases[1], leases[0])):
        top = subprocess.run(
            ["git", "-C", str(lease.path), "rev-parse", "--show-toplevel"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        common = subprocess.run(
            ["git", "-C", str(lease.path), "rev-parse", "--git-common-dir"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        history = subprocess.run(
            ["git", "-C", str(lease.path), "rev-list", "--count", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        assert Path(top).resolve() == lease.path.resolve()
        assert (lease.path / common).resolve().is_relative_to(lease.path.resolve())
        assert not sibling.path.resolve().is_relative_to(Path(top).resolve())
        assert history == "1"
        assert subprocess.run(
            ["git", "-C", str(lease.path), "remote", "get-url", "origin"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip() == str(origin)


def test_outside_checkout_detection_marks_root_leak_failed(tmp_path: Path) -> None:
    from mimir_cultivate.worklink.orchestrator import _with_outside_checkout_detection

    validation = EvidenceValidation(
        status="failed",
        review_ready=False,
        reasons=("completed_empty_diff",),
        evidence=WorklinkEvidence(
            issue=517,
            attempt=1,
            backend="codex",
            branch="issue/517-a1",
            checkout=str(tmp_path / ".worklink" / "517-1"),
            started_at="2026-06-16T20:00:00+00:00",
            finished_at="2026-06-16T20:05:00+00:00",
            files_changed=[],
            diff_stat="",
            commands=[],
            tests=None,
            pr_url=None,
            status="failed",
        ),
    )

    def runner(args: Sequence[str] | str, *, cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(args, 0, stdout=" M mimir/identities.py\n?? scratch.txt\n", stderr="")

    result = _with_outside_checkout_detection(
        validation,
        issue=517,
        attempt=1,
        root=tmp_path,
        checkout=tmp_path / ".worklink" / "517-1",
        runner=runner,
    )

    assert result.status == "failed"
    assert result.review_ready is False
    assert "completed_empty_diff" in result.reasons
    assert any(reason.startswith("backend_wrote_outside_checkout:") for reason in result.reasons)


@pytest.mark.parametrize("files_changed", [[], ["legitimate.py"]], ids=["empty-diff", "legitimate-diff"])
@pytest.mark.parametrize("root_state", ["escaped", "clean", "inside", "preexisting"])
def test_outside_checkout_detection_is_independent_of_attempt_diff(
    tmp_path: Path, files_changed: list[str], root_state: str,
) -> None:
    from mimir_cultivate.worklink.orchestrator import _with_outside_checkout_detection

    checkout = tmp_path / "attempt"
    status = "completed" if files_changed else "failed"
    reasons = () if files_changed else ("completed_empty_diff",)
    validation = EvidenceValidation(
        status=status,
        review_ready=bool(files_changed),
        reasons=reasons,
        evidence=WorklinkEvidence(
            issue=517, attempt=1, backend="codex", branch="issue/517-a1",
            checkout=str(checkout), started_at="2026-06-16T20:00:00+00:00",
            finished_at="2026-06-16T20:05:00+00:00", files_changed=files_changed,
            diff_stat="", commands=[], tests=None, pr_url=None, status=status,
        ),
    )
    output = {
        "escaped": " M leaked.py\n",
        "clean": "",
        "inside": " M attempt/legitimate.py\n",
        "preexisting": " M operator.py\n",
    }[root_state]
    calls: list[list[str]] = []

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        return subprocess.CompletedProcess(args, 0, stdout=output if args[3] == "status" else "", stderr="")

    result = _with_outside_checkout_detection(
        validation, issue=517, attempt=1, root=tmp_path, checkout=checkout,
        runner=runner, root_dirty_before=("operator.py",),
    )

    assert calls[0] == [
        "git", "-C", str(tmp_path), "status", "--porcelain=v1", "--untracked-files=all",
    ]
    if root_state == "escaped":
        assert result.status == "failed"
        assert result.review_ready is False
        assert result.evidence.status == "failed"
        assert result.evidence.files_changed == files_changed
        assert result.reasons == (*reasons, (
            "backend_wrote_outside_checkout: leaked.py "
            "(quarantined to git stash 'worklink-leak-517-a1' in the repo root)"
        ))
        assert calls[1:] == [[
            "git", "-C", str(tmp_path), "stash", "push", "--include-untracked",
            "-m", "worklink-leak-517-a1", "--", "leaked.py",
        ]]
    else:
        assert result is validation
        assert len(calls) == 1


def test_outside_checkout_leak_is_quarantined_recoverably(tmp_path: Path) -> None:
    from mimir_cultivate.worklink.orchestrator import _dirty_paths, _with_outside_checkout_detection

    def git(*args: str) -> str:
        out = subprocess.run(
            ["git", "-C", str(tmp_path), *args], capture_output=True, text=True, check=True
        )
        return out.stdout.strip()

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        return subprocess.run(list(args), capture_output=True, text=True, check=False)

    git("init", "-q")
    git("config", "user.email", "t@e.com")
    git("config", "user.name", "t")
    (tmp_path / "keep.txt").write_text("orig\n")
    (tmp_path / "mod.py").write_text("v1\n")
    git("add", "-A")
    git("commit", "-q", "-m", "base")

    # Pre-existing, unrelated operator dirt that MUST survive quarantine.
    (tmp_path / "keep.txt").write_text("operator-work\n")
    root_dirty_before = _dirty_paths(tmp_path, runner=runner)
    assert root_dirty_before == ["keep.txt"]

    # The leak: codex wrote into the repo root (a new file + a tracked edit) while
    # the attempt diff is empty. The isolated checkout lives OUTSIDE the repo.
    (tmp_path / "leaked.py").write_text("escaped\n")
    (tmp_path / "mod.py").write_text("v1\nCODEX\n")
    worktree = tmp_path.parent / ".worklink" / tmp_path.name / "517-1"

    validation = EvidenceValidation(
        status="failed",
        review_ready=False,
        reasons=("completed_empty_diff",),
        evidence=WorklinkEvidence(
            issue=517, attempt=1, backend="codex", branch="issue/517-a1",
            checkout=str(worktree), started_at="2026-06-16T20:00:00+00:00",
            finished_at="2026-06-16T20:05:00+00:00", files_changed=[], diff_stat="",
            commands=[], tests=None, pr_url=None, status="failed",
        ),
    )

    result = _with_outside_checkout_detection(
        validation, issue=517, attempt=1, root=tmp_path, checkout=worktree,
        runner=runner, root_dirty_before=root_dirty_before,
    )

    assert result.status == "failed"
    assert any(r.startswith("backend_wrote_outside_checkout:") for r in result.reasons)
    assert any("worklink-leak-517-a1" in r for r in result.reasons)

    # The leaked paths are gone from the working tree; pre-existing dirt survives.
    assert not (tmp_path / "leaked.py").exists()
    assert (tmp_path / "mod.py").read_text() == "v1\n"
    assert (tmp_path / "keep.txt").read_text() == "operator-work\n"
    # ...and the leak is recoverable, not destroyed.
    assert "worklink-leak-517-a1" in git("stash", "list")


# ─── chainlink #517: fail loud on unsafe codex/compute combo ──────────


class _CodexNamedBackend(FakeBackend):
    name = "codex"



from mimir_cultivate.worklink.compute import LaunchHandle as _LaunchHandle


@pytest.mark.parametrize(
    ("target_bullets", "error"),
    [
        pytest.param("- Target branch:", "invalid Worklink target branch", id="malformed"),
        pytest.param(
            "- Target branch: feature/one\n- Target branch: feature/two",
            "multiple Target branch bullets",
            id="multiple",
        ),
    ],
)
def test_run_epic_refuses_invalid_target_branch_before_dispatch(
    tmp_path: Path,
    target_bullets: str,
    error: str,
) -> None:
    epic_json = json.dumps(
        {
            "id": 701,
            "title": "invalid target",
            "description": f"Worklink notes:\n{target_bullets}",
            "labels": ["worklink", "worklink:epic", "worklink:ready"],
            "comments": [],
        }
    )
    calls: list[list[str]] = []

    def runner(args: Sequence[str] | str, **_: object) -> subprocess.CompletedProcess[str]:
        assert isinstance(args, list)
        calls.append(args)
        if args[:4] == ["chainlink", "issue", "show", "701"]:
            return cp(args, stdout=epic_json)
        return cp(args)

    with pytest.raises(LeafValidationError, match=error):
        asyncio.run(WorklinkRunner(home=tmp_path, repo=tmp_path, runner=runner).run_epic(701))

    assert not any(call[1:3] == ["locks", "claim"] for call in calls)


def test_run_epic_refuses_nonexistent_target_branch_before_claim_or_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    repo = tmp_path / "repo"
    repo.mkdir()
    epic_json = json.dumps(
        {
            "id": 701,
            "title": "missing target",
            "description": (
                "Worklink notes:\n- Target branch: feature/does-not-exist"
            ),
            "labels": ["worklink", "worklink:epic", "worklink:ready"],
            "comments": [],
        }
    )
    calls: list[list[str]] = []
    events: list[tuple[str, dict[str, object]]] = []

    def runner(args: Sequence[str] | str, **_: object) -> subprocess.CompletedProcess[str]:
        assert isinstance(args, list)
        calls.append(args)
        if args[:4] == ["chainlink", "issue", "show", "701"]:
            return cp(args, stdout=epic_json)
        if args[:4] == ["git", "-C", str(repo), "config"]:
            return cp(args, stdout="git@github.com:owner/repo.git\n")
        if "ls-remote" in args:
            return cp(args, returncode=2)
        return cp(args)

    def unexpected_checkout(*args: object, **kwargs: object) -> object:
        raise AssertionError("checkout creation reached for a nonexistent base")

    monkeypatch.setattr(FeatureFactoryBackend, "admit", lambda self: Path(self.entrypoint))
    monkeypatch.setattr(orchestrator, "_create_backend_checkout", unexpected_checkout)
    monkeypatch.setattr(
        orchestrator,
        "_log_event",
        lambda name, **fields: events.append((name, fields)),
    )

    result = asyncio.run(WorklinkRunner(home=tmp_path, repo=repo, runner=runner).run_epic(701))

    assert result.status == "refused"
    assert result.reason == "base branch does not exist in origin: feature/does-not-exist"
    assert events == [
        (
            "worklink_epic_refused",
            {
                "issue_id": 701,
                "reason": "base branch does not exist in origin: feature/does-not-exist",
            },
        )
    ]
    assert not any(call[1:3] == ["locks", "claim"] for call in calls)


def test_run_epic_non_epic_issue_emits_refusal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    issue_json = json.dumps(
        {
            "id": 701,
            "title": "leaf",
            "description": "build",
            "labels": ["worklink", "worklink:ready"],
            "comments": [],
        }
    )
    events: list[tuple[str, dict[str, object]]] = []

    def runner(args: Sequence[str] | str, **_: object) -> subprocess.CompletedProcess[str]:
        return cp(args, stdout=issue_json)

    monkeypatch.setattr(
        orchestrator,
        "_log_event",
        lambda name, **fields: events.append((name, fields)),
    )

    result = asyncio.run(WorklinkRunner(home=tmp_path, repo=tmp_path, runner=runner).run_epic(701))

    assert result.reason == "not an epic issue"
    assert events == [
        ("worklink_epic_refused", {"issue_id": 701, "reason": "not an epic issue"})
    ]


def test_run_epic_autonomy_refusal_emits_leaf_event_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    repo = tmp_path / "repo"
    repo.mkdir()
    epic_json = json.dumps(
        {
            "id": 701,
            "title": "epic",
            "description": "build",
            "labels": ["worklink", "worklink:epic", "worklink:ready"],
            "comments": [],
        }
    )
    events: list[tuple[str, dict[str, object]]] = []

    def runner(args: Sequence[str] | str, **_: object) -> subprocess.CompletedProcess[str]:
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "701"]:
            return cp(args, stdout=epic_json)
        if isinstance(args, list) and args[:4] == ["git", "-C", str(repo), "config"]:
            return cp(args, stdout="git@github.com:owner/repo.git\n")
        return cp(args)

    monkeypatch.setattr(
        orchestrator,
        "_log_event",
        lambda name, **fields: events.append((name, fields)),
    )

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner).run_epic(701, autonomous=True)
    )

    assert result.status == "refused"
    assert events == [
        (
            "worklink_autonomous_refused",
            {
                "issue_id": 701,
                "compute_backend": "opencode_daemon",
                "reason": result.reason,
            },
        )
    ]


@pytest.mark.parametrize(
    ("claim", "event_name", "reason"),
    [
        (ClaimResult(False, attempts_exhausted=True), "worklink_attempts_exhausted", "attempts_exhausted"),
        (ClaimResult(False, reason="lock held"), "worklink_claim_failed", "lock held"),
    ],
)
def test_run_epic_claim_refusals_emit_leaf_event_names(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    claim: ClaimResult,
    event_name: str,
    reason: str,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / ".factory.json").write_text(json.dumps({
        "resolve": 'printf %s "$MIMIR_WORK_ITEM_JSON"', "verify": "true",
    }))
    epic_json = json.dumps(
        {
            "id": 701,
            "title": "epic",
            "description": "build",
            "labels": ["worklink", "worklink:epic", "worklink:ready"],
            "comments": [],
        }
    )
    events: list[tuple[str, dict[str, object]]] = []

    def runner(args: Sequence[str] | str, **_: object) -> subprocess.CompletedProcess[str]:
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "701"]:
            return cp(args, stdout=epic_json)
        if isinstance(args, list) and args[:4] == ["git", "-C", str(repo), "config"]:
            return cp(args, stdout="git@github.com:owner/repo.git\n")
        return cp(args)

    monkeypatch.setattr(FeatureFactoryBackend, "admit", lambda self: Path(self.entrypoint))
    monkeypatch.setattr(orchestrator.ChainlinkClaims, "claim_issue", lambda *args, **kwargs: claim)
    monkeypatch.setattr(
        orchestrator,
        "_log_event",
        lambda name, **fields: events.append((name, fields)),
    )

    result = asyncio.run(WorklinkRunner(home=tmp_path, repo=repo, runner=runner).run_epic(701))

    assert result.reason == reason
    assert events == [(event_name, {"issue_id": 701, "reason": reason})]


def test_run_epic_reports_target_branch_lookup_failure_without_stderr(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    epic_json = json.dumps(
        {
            "id": 701,
            "title": "unreachable target",
            "description": "Worklink notes:\n- Target branch: feature/acp",
            "labels": ["worklink", "worklink:epic", "worklink:ready"],
            "comments": [],
        }
    )
    secret_stderr = "fatal: credential github-secret rejected"

    def runner(args: Sequence[str] | str, **_: object) -> subprocess.CompletedProcess[str]:
        assert isinstance(args, list)
        if args[:4] == ["chainlink", "issue", "show", "701"]:
            return cp(args, stdout=epic_json)
        if args[:4] == ["git", "-C", str(repo), "config"]:
            return cp(args, stdout="git@github.com:owner/repo.git\n")
        if "ls-remote" in args:
            return cp(args, returncode=128, stderr=secret_stderr)
        return cp(args)

    monkeypatch.setattr(FeatureFactoryBackend, "admit", lambda self: Path(self.entrypoint))

    result = asyncio.run(WorklinkRunner(home=tmp_path, repo=repo, runner=runner).run_epic(701))

    assert result.status == "refused"
    assert result.reason == (
        "base branch lookup failed for origin: feature/acp "
        "(git ls-remote exit code 128)"
    )
    assert secret_stderr not in result.reason


def test_run_epic_refuses_review_state_before_claim_or_factory_launch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / ".factory.json").write_text(json.dumps({
        "resolve": 'printf %s "$MIMIR_WORK_ITEM_JSON"', "verify": "true",
    }))
    epic_json = json.dumps(
        {
            "id": 701,
            "title": "already under review",
            "description": "build the thing",
            "labels": ["worklink", "worklink:epic", "worklink:review", "worklink:ready"],
            "parent_id": None,
            "comments": [],
        }
    )
    calls: list[list[str]] = []

    def runner(args: Sequence[str] | str, **_: object) -> subprocess.CompletedProcess[str]:
        if isinstance(args, list):
            calls.append(args)
            if args[:4] == ["chainlink", "issue", "show", "701"]:
                return cp(args, stdout=epic_json)
            if args[:4] == ["git", "-C", str(repo), "config"]:
                return cp(args, stdout="git@github.com:jasoncarreira/mimir.git\n")
        return cp(args)

    monkeypatch.setattr(
        "mimir_cultivate.worklink.backends.feature_factory.FeatureFactoryBackend.admit",
        lambda self: Path(self.entrypoint),
    )
    registry = BackendRegistry(WorklinkConfig())

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run_epic(701)
    )

    assert result.status == "refused"
    assert result.reason == "lifecycle_state_incompatible"
    assert not any(call[1:3] == ["locks", "claim"] for call in calls)
    assert not (repo / ".worklink").exists()


def test_checkout_git_identity_reads_both_effective_values_with_fixed_argv(
    tmp_path: Path,
) -> None:
    calls: list[Sequence[str] | str] = []

    def runner(args: Sequence[str] | str, **_: object) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        if isinstance(args, list) and args[-1] == "user.name":
            return cp(args, stdout=" Factory Author \n")
        return cp(args, stdout=" factory@example.com \n")

    assert _read_checkout_git_identity(tmp_path, runner) == (
        "Factory Author",
        "factory@example.com",
    )
    assert calls == [
        ["git", "-C", str(tmp_path), "config", "--get", "user.name"],
        ["git", "-C", str(tmp_path), "config", "--get", "user.email"],
    ]


@pytest.mark.parametrize(
    ("results", "expected"),
    [
        ({"user.name": cp([], 1), "user.email": cp([], 1)}, "missing user.name, user.email"),
        ({"user.name": cp([], stdout=" \n"), "user.email": cp([], stdout="a@b.test\n")}, "missing user.name"),
        (
            {"user.name": cp([], 128), "user.email": cp([], 1)},
            "missing user.email; failed user.name (git exit 128)",
        ),
    ],
)
def test_checkout_git_identity_collects_all_failures_before_refusing(
    tmp_path: Path,
    results: dict[str, subprocess.CompletedProcess[str]],
    expected: str,
) -> None:
    calls: list[str] = []

    def runner(args: Sequence[str] | str, **_: object) -> subprocess.CompletedProcess[str]:
        assert isinstance(args, list)
        key = args[-1]
        calls.append(key)
        result = results[key]
        return cp(args, result.returncode, result.stdout, result.stderr)

    with pytest.raises(RuntimeError, match=re.escape(expected)):
        _read_checkout_git_identity(tmp_path, runner)

    assert calls == ["user.name", "user.email"]


@pytest.mark.parametrize("configured", [False, True])
@pytest.mark.parametrize(
    "payload",
    [
        {"publishing_identity": " factory-owner "},
        {"publishing_identity": ""},
        {"publishing_identity": 7},
        {"bootstrap": "token=should-not-leak"},
    ],
)
def test_factory_publishing_identity_is_read_only_and_nonblank(
    tmp_path: Path, payload: dict[str, object], configured: bool,
) -> None:
    declaration = tmp_path / ".factory.json"
    declaration.write_text(json.dumps(payload), encoding="utf-8")
    before = declaration.read_bytes()

    environ = {"GITHUB_TOKEN": "fixture-token"}
    if configured:
        environ["MIMIR_FACTORY_PUBLISHING_IDENTITY"] = " env-owner "
    original = dict(environ)
    if "publishing_identity" in payload or not configured:
        message = "legacy" if "publishing_identity" in payload else "requires MIMIR_FACTORY_PUBLISHING_IDENTITY"
        with pytest.raises(RuntimeError, match=message) as exc:
            _read_factory_publishing_identity(tmp_path, environ)
        assert "should-not-leak" not in str(exc.value)
    else:
        assert _read_factory_publishing_identity(tmp_path, environ) == (
            "env-owner", "environment variable MIMIR_FACTORY_PUBLISHING_IDENTITY")

    assert declaration.read_bytes() == before
    assert environ == original


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        ("{not-json token=should-not-leak", "declaration is invalid"),
        ("[]", "declaration is invalid"),
    ],
)
def test_factory_publishing_identity_errors_are_secret_safe(
    tmp_path: Path, content: str, expected: str
) -> None:
    (tmp_path / ".factory.json").write_text(content, encoding="utf-8")

    with pytest.raises(RuntimeError, match=expected) as exc:
        _read_factory_publishing_identity(tmp_path, {})

    assert "should-not-leak" not in str(exc.value)


def test_factory_publishing_identity_missing_declaration_is_secret_safe(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError) as exc:
        _read_factory_publishing_identity(tmp_path, {})

    assert str(exc.value) == "factory publishing identity declaration is unreadable"


def test_factory_publishing_identity_uses_environment_without_repository_fallback(
    tmp_path: Path,
) -> None:
    (tmp_path / ".factory.json").write_text("{}")
    assert _read_factory_publishing_identity(
        tmp_path, {"GITHUB_TOKEN": "fixture-token", "MIMIR_FACTORY_PUBLISHING_IDENTITY": " deployment-owner "}
    ) == (
        "deployment-owner",
        "environment variable MIMIR_FACTORY_PUBLISHING_IDENTITY",
    )


@pytest.mark.parametrize("value", ["", "   ", 7, None, "owner\nspoof", "owner\x00spoof"])
def test_factory_publishing_identity_invalid_environment_override_fails_closed(
    tmp_path: Path, value: object
) -> None:
    (tmp_path / ".factory.json").write_text(
        "{}", encoding="utf-8"
    )

    with pytest.raises(RuntimeError, match="MIMIR_FACTORY_PUBLISHING_IDENTITY"):
        _read_factory_publishing_identity(
            tmp_path, {"GITHUB_TOKEN": "fixture-token", "MIMIR_FACTORY_PUBLISHING_IDENTITY": value}
        )


@pytest.mark.parametrize(
    ("environ", "expected"),
    [
        ({"GITHUB_TOKEN": "github-token"}, "github-token"),
        ({"GH_TOKEN": "same-token", "GITHUB_TOKEN": "same-token"}, "same-token"),
        ({"GITHUB_TOKEN": " github-token "}, "github-token"),
        ({"GH_TOKEN": " github-token ", "GITHUB_TOKEN": " github-token "}, "github-token"),
    ],
)
def test_factory_github_credential_inherits_process_token_and_normalizes_aliases(
    environ: dict[str, str], expected: str
) -> None:
    token, child = _resolve_factory_github_credential(environ)

    assert token == expected
    assert child == {"GH_TOKEN": expected, "GITHUB_TOKEN": expected}


@pytest.mark.parametrize(
    "environ",
    [
        {"GH_TOKEN": " ", "GITHUB_TOKEN": ""},
        {},
        {"GH_TOKEN": "gh-token-only"},
    ],
)
def test_factory_github_credential_requires_the_process_token(environ: dict[str, str]) -> None:
    with pytest.raises(RuntimeError) as exc:
        _resolve_factory_github_credential(environ)

    assert str(exc.value) == "factory publication requires GITHUB_TOKEN"
    assert "gh-token-only" not in str(exc.value)


def test_factory_github_credential_refuses_conflicting_aliases_without_values() -> None:
    with pytest.raises(RuntimeError) as exc:
        _resolve_factory_github_credential(
            {"GH_TOKEN": "gh-secret", "GITHUB_TOKEN": "github-secret"}
        )

    message = str(exc.value)
    assert "GH_TOKEN" in message
    assert "GITHUB_TOKEN" in message
    assert "gh-secret" not in message
    assert "github-secret" not in message


def test_inherited_credential_clears_a_prebound_identity_memo(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The preflight must not collide with a memo an earlier forge call bound.

    `verify_identity` memoizes `(login, fingerprint)` process-wide and refuses a
    fingerprint change before it ever reaches `/user`. Selecting `GH_TOKEN` while
    the rest of the process was bound to `GITHUB_TOKEN` therefore failed the
    preflight even when both credentials belonged to the declared publisher.
    Inheriting the process credential removes the second fingerprint entirely.
    """
    from mimir_cultivate import forge as github_module

    token, child = _resolve_factory_github_credential(
        {"GITHUB_TOKEN": "process-token", "GH_TOKEN": "process-token"}
    )
    assert child == {"GH_TOKEN": "process-token", "GITHUB_TOKEN": "process-token"}

    from mimir import github_identity as core_identity

    monkeypatch.setattr(
        core_identity,
        "_verified_identity",
        ("factory-owner", github_module._credential_fingerprint("process-token")),
    )

    def unexpected_request(*args: object, **kwargs: object) -> object:
        raise AssertionError("a bound memo must answer without re-querying /user")

    monkeypatch.setattr(github_module.GitHubForgeClient, "_request", unexpected_request)

    assert (
        github_module.GitHubForgeClient(token=token).verify_identity("factory-owner")
        == "factory-owner"
    )

    # The other half of the pair: a second credential is what the memo refuses,
    # so this test fails if the guard it is protecting against stops existing.
    with pytest.raises(RuntimeError, match="does not match active credential"):
        github_module.GitHubForgeClient(token="a-second-token").verify_identity("factory-owner")


def _stub_factory_launch_identity(monkeypatch: pytest.MonkeyPatch) -> None:
    """Resolve the launch identity offline: the recovery tests own the launch, not GitHub."""
    import mimir_cultivate.worklink.orchestrator as orchestrator

    class Forge:
        def __init__(self, *, token: str) -> None:
            assert token == "factory-token"

        def verify_identity(self, login: str) -> str:
            assert login == "factory-owner"
            return login

    monkeypatch.setattr(
        orchestrator, "_read_checkout_git_identity",
        lambda checkout, runner: ("Factory Bot", "factory@example.invalid"),
    )
    monkeypatch.setattr(
        orchestrator, "_read_factory_publishing_identity",
        lambda repo, environ=None: ("factory-owner", "environment variable MIMIR_FACTORY_PUBLISHING_IDENTITY"),
    )
    monkeypatch.setattr(
        orchestrator, "_resolve_factory_github_credential",
        lambda environ: ("factory-token", {"GH_TOKEN": "factory-token"}),
    )
    monkeypatch.setattr(orchestrator, "GitHubForgeClient", Forge)


def test_epic_launch_order_carries_the_builder_model(tmp_path, monkeypatch):
    from mimir_cultivate.worklink import orchestrator as orch

    _stub_factory_launch_identity(monkeypatch)
    models = {"MIMIR_MODEL_SPEC": "claude-code:sonnet", "MIMIR_WORKLINK_MODEL_SPEC": "codex-plus:gpt-builders"}
    monkeypatch.setattr(orch, "_prior_attempts", lambda *a: None)
    runner = SimpleNamespace(repo=tmp_path, home=tmp_path)
    order, _ = orch.WorklinkRunner._factory_launch_order(
        runner, issue=IssueContext(441, "title", "body", set()), checkout=tmp_path, work_item_json="{}",
        runner=None, environ=models)
    assert models.items() <= order.env.items()


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", [
    "timeout", "created", "created-initial", "budget", "admitted-failure", "timeout-after-dispatch",
    "unverified-admission-outcome", "unverified-cancel", "unverified-recovery", "missing-record", "unverified-record", "occupied-lock",
    "unexpected-sandbox", "outside-boundary", "symlinked-sandbox-parent",
    "hold-at-claim", "manual-deferral",
])
async def test_epic_session_admission_retry(tmp_path, monkeypatch, scenario):
    from mimir_cultivate.worklink import daemon_gate, identities, orchestrator as orch
    from mimir_cultivate.worklink.claims import MAX_SESSION_ADMISSION_DEFERRALS, SESSION_NOT_ADMITTED_PREFIX
    from mimir_cultivate.worklink.compute import OpenCodeDaemonComputeBackend
    from mimir_cultivate.worklink.dispatch_failures import (
        INFRASTRUCTURE_DEFERRAL_BACKOFF_MINUTES, current_failure_record, dispatch_failure_state_dir,
        failure_state_transaction, load_failure_state, pending_failure_alerts,
    )
    from mimir_cultivate.worklink.factory_state import (
        FACTORY_ADMISSION_DEFERRED, factory_record_path, retained_factory_record_for_attempt,
    )
    from mimir_cultivate.worklink.worker_client import WorkerClient

    issue_id, run_id, repository = 441, "chainlink-441", "jasoncarreira/mimir"
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / ".factory.json").write_text(json.dumps({"resolve": 'echo "$MIMIR_WORK_ITEM_JSON"'}))
    checkout = tmp_path / ".worklink" / "repo" / "441-1" / "checkout"
    checkout.mkdir(parents=True)
    sandbox, branch = checkout / ".factory-sandboxes" / run_id, f"feature/{run_id}"
    old_sid, generation = "ses_parked", "fixture-generation"
    parked = scenario in {"created", "occupied-lock", "unverified-record"}
    retained_created = parked or scenario in {"created-initial", "unverified-cancel"}
    resume_refusals = {
        "unverified-record": "requires verified OpenCode quiescence",
        "occupied-lock": "occupied run lock",
        "unexpected-sandbox": "sandbox appeared after deferred admission",
        "outside-boundary": "no private checkout boundary",
        "symlinked-sandbox-parent": "no private checkout boundary",
    }
    prior = ClaimRecord(issue_id, 1, "agent", datetime.now(UTC) - timedelta(hours=1))
    budget = 2 if parked else 1
    (tmp_path / "worklink.yaml").write_text(
        f"defaults:\n  max_claim_attempts: {budget}\n  allow_autonomous_local_subprocess: true\n"
    )
    issue = json.loads(ISSUE_JSON)
    issue["labels"].append("worklink:epic")
    if parked:
        issue["comments"].append(prior.to_comment())
    calls, tracker = _orchestrator_runner(repo, checkout, issue_json=json.dumps(issue), track_claims=True)

    def runner(args, **kwargs):
        if isinstance(args, list) and args[:2] == ["git", "-C"] and args[2] != str(repo):
            path = Path(args[2])
            values = {
                ("rev-parse", "--show-toplevel"): str(path),
                ("rev-parse", "--absolute-git-dir"): str(path / ".git"),
                ("rev-parse", "--verify", "main"): "a" * 40,
                ("rev-parse", "HEAD"): "a" * 40,
                ("branch", "--show-current"): branch if path == sandbox else "main",
                ("config", "--get", "remote.origin.url"): f"https://github.com/{repository}.git",
            }
            if tuple(args[3:]) in values:
                return cp(args, stdout=values[tuple(args[3:])] + "\n")
        return tracker(args, **kwargs)

    checkout_attempts = []

    def create_checkout(*args, attempt, **kwargs):
        checkout_attempts.append(attempt)
        return CheckoutLease(issue_id, attempt, repo, checkout, "main", "main", isolated_checkout=True)

    monkeypatch.setattr(orch, "_create_backend_checkout", create_checkout)
    monkeypatch.setattr(orch, "_factory_git_runner", lambda runner: runner)
    monkeypatch.setattr(orch, "_git_credential_settings", lambda *_: ())
    monkeypatch.setattr(orch, "assert_base_repo_not_worker_writable", lambda *args, **kwargs: None)
    monkeypatch.setattr(orch, "_sweep_retained_attempts", lambda *args, **kwargs: None)
    monkeypatch.setattr(orch, "_request_tracker_transition", lambda *args, **kwargs: None)
    monkeypatch.setattr(orch, "_preserve_failed_factory_run", lambda **kwargs: (None, None))
    monkeypatch.setattr(WorklinkRunner, "_preserve_factory_attempt", lambda *args: None)
    if scenario == "missing-record":
        write_evidence = orch._write_factory_host_evidence

        def lose_record(home, record, status, error):
            write_evidence(home, record, status, error)
            factory_record_path(home, record.run_id).unlink()

        monkeypatch.setattr(orch, "_write_factory_host_evidence", lose_record)
    monkeypatch.setattr(FeatureFactoryBackend, "admit", lambda self: Path(self.entrypoint))
    monkeypatch.setattr(WorkerClient, "ensure_factory_sandbox_owner", lambda *args, **kwargs: None)
    monkeypatch.setattr(identities, "get_identities", lambda: SimpleNamespace(worklink_uid=os.getuid()))
    monkeypatch.setattr(daemon_gate, "prepare_daemon_health", lambda env: {"ok": True, "launch_generation": generation})
    _stub_factory_launch_identity(monkeypatch)
    monkeypatch.setenv("MIMIR_MODEL_SPEC", "codex-plus:gpt-test")
    monkeypatch.setattr(BackendRegistry, "select_compute", lambda *args, **kwargs: OpenCodeDaemonComputeBackend())
    events = []
    monkeypatch.setattr(orch, "_log_event", lambda event, **fields: events.append((event, fields)))

    park_status = FactoryStatus(
        run_id, True, str(sandbox), status="needs-human", mode="autonomous", branch=branch,
        pr_base="main", pr_draft=False, lock="absent", dead_lock=False, next="gate:pre_pr", next_present=True,
        park_snapshot=str(tmp_path / "park"), terminal_result={"status": "needs-human", "reason": "prior park"},
    )
    live_status = park_status if parked else None

    def status(self, *args, **kwargs):
        assert kwargs["sandbox"] == sandbox
        if observes_checkpoint:
            return FactoryStatus(run_id, False, str(sandbox))
        assert live_status is not None, "the next driver must initialize an absent sandbox"
        return live_status

    def factory_lock(self, *args, **kwargs):
        pytest.fail("a deferred driver cannot release or steal a factory lock")

    monkeypatch.setattr(FeatureFactoryBackend, "status", status)
    monkeypatch.setattr(FeatureFactoryBackend, "lock", factory_lock)
    monkeypatch.setattr(FeatureFactoryBackend, "heartbeat", lambda *args, **kwargs: None)
    if parked:
        sandbox.mkdir(parents=True)
        saved_work = sandbox / "retained-work"
        saved_work.write_text("retained")
        save_factory_record(tmp_path, FactoryRunRecord(
            run_id, issue_id, 1, repository, "main", branch, str(BackendRegistry().get("feature_factory").entrypoint),
            str(sandbox), old_sid, LaunchHandle("opencode_daemon", old_sid, opencode_session_id=old_sid,
                                               launch_generation=generation),
            park_status, prior.claimed_at.isoformat(), "parked", children_reaped=True,
            session_checkout=str(checkout), opencode_session_id=old_sid,
        ))

    operations = []
    creates = 0
    start_fails = scenario == "admitted-failure"
    observes_checkpoint = scenario in {"timeout-after-dispatch", "unverified-admission-outcome"}

    class Executor:
        def sendmsg(self, buffers, ancillary):
            self.request = json.loads(buffers[0])

        def recv(self, limit):
            nonlocal creates, live_status
            request = self.request
            assert (request["path"], request["issue"], request["attempt"]) == (str(checkout), issue_id, 1)
            assert request["generation"] == generation
            operation, sid = request["op"], request.get("opencode_session_id")
            operations.append((operation, sid))
            if operation == "session_create":
                assert request["request"]["kind"] == "epic"
                assert json.loads(request["pass_env"]["MIMIR_WORK_ITEM_JSON"])["run_id"] == run_id
                creates += 1
                if scenario == "budget" or (creates == 1 and not start_fails):
                    response = ({"error": "lost create response"} if retained_created and scenario != "unverified-cancel"
                                else {"session_timeout": "create"})
                else:
                    sandbox.mkdir(parents=True, exist_ok=True)
                    live_status = replace(park_status, status="running" if start_fails else "blocked",
                                          lock="fresh" if start_fails else "absent",
                                          lock_session="ses_admitted" if start_fails else None)
                    response = {"opencode_session_id": "ses_admitted"}
            elif operation == "session_observe" and sid is None:
                if retained_created or observes_checkpoint:
                    response = {"admission_state": "retained", "opencode_session_id": "ses_checkpoint",
                                "retained_admission_state": "dispatching" if observes_checkpoint else "created"}
                elif scenario == "unverified-recovery":
                    response = {"admission_state": "absent", "unexpected_field": True}
                else:
                    response = {"admission_state": "absent"}
            elif operation == "session_rearm":
                assert sid == old_sid
                response = {"recovery": "fresh"}
            elif operation == "session_observe":
                if observes_checkpoint:
                    assert sid == "ses_checkpoint"
                    unverified_admission = scenario == "unverified-admission-outcome"
                    return json.dumps({
                        "opencode_session_id": sid, "cancellation_state": "none",
                        "execution_state": "not_admitted" if unverified_admission else "failed",
                        "error_detail": {"type": "session_not_admitted" if unverified_admission else "provider.auth",
                                         "message": "provider failed after admission"},
                    }).encode()
                assert sid == "ses_admitted"
                response = {"opencode_session_id": sid, "cancellation_state": "none",
                            "execution_state": "failed" if start_fails else "succeeded"}
                if start_fails:
                    # An admitted provider can use the same error name, but has no admission credit.
                    response["error_detail"] = {"type": "session_not_admitted", "message": "provider failed after admission"}
            elif operation == "session_cancel":
                response = {"cancellation_state": "unverified" if scenario == "unverified-cancel" else "verified"}
            else:
                assert operation == "session_release"
                response = {"released": True}
            return json.dumps(response).encode()

        def close(self):
            pass

    monkeypatch.setattr(WorkerClient, "_connect", lambda *args: Executor())
    claims = ChainlinkClaims(agent_id="agent", runner=runner, home_path=tmp_path, max_attempts=budget)
    state_dir = dispatch_failure_state_dir(tmp_path)

    async def run(*, autonomous=True):
        controller = WorklinkRunner(home=tmp_path, repo=repo, runner=runner, agent_id="agent")
        return await controller.run_epic(issue_id, autonomous=autonomous)

    def set_retry_after(when):
        with failure_state_transaction(state_dir) as state:
            state["issues"][str(issue_id)]["retry_after"] = when.isoformat()

    fails_initially = start_fails or observes_checkpoint or scenario in {
        "unverified-cancel", "unverified-recovery", "missing-record",
    }
    retries = 0 if fails_initially else MAX_SESSION_ADMISSION_DEFERRALS if scenario == "budget" else 1
    for index in range(retries + 1):
        result = await run(autonomous=not (scenario == "manual-deferral" and index == 0))
        if index == 1 and scenario in resume_refusals:
            assert result.status in {"blocked", "failed"}, result.reason
            assert resume_refusals[scenario] in result.reason
            assert creates == 1
            break
        deferred = index < retries
        expected = "refused" if deferred else "failed" if fails_initially or scenario == "budget" else "blocked"
        assert result.status == expected, result.reason
        retained = load_factory_record(tmp_path, run_id)
        if scenario == "missing-record":
            assert retained is None
        else:
            assert (retained.attempt, retained.sandbox, retained.session_checkout) == (1, str(sandbox), str(checkout))
        comments = claims._issue_comments(issue_id, strict=True)
        assert claims.next_attempt(comments) == index + (3 if parked else 2)
        assert sum(comment.startswith(SESSION_NOT_ADMITTED_PREFIX) for comment in comments) == min(index + 1, retries)
        assert claims.attempts_used(comments) == int(parked) + int(not deferred)
        assert checkout_attempts == ([] if parked else [1])
        assert not any(call[:3] == ["chainlink", "locks", "steal"] for call in calls)
        if scenario in {"unverified-cancel", "unverified-recovery"}:
            assert not retained.children_reaped
            assert retained.opencode_session_id == ("ses_checkpoint" if scenario == "unverified-cancel" else None)
            assert ["chainlink", "locks", "release", "441"] not in calls
        else:
            assert retained is None or retained.children_reaped
            assert ["chainlink", "locks", "release", "441"] in calls
        if not deferred and not fails_initially and scenario != "budget":
            assert result.attempt == retained.attempt
            assert retained.opencode_session_id == "ses_admitted"
            assert retained.controller_error is None
            assert pending_failure_alerts(state_dir)[1] == []
            assert [op for op, _ in operations].count("session_rearm") == int(parked)
            break
        assert result.attempt == index + (2 if parked else 1), result.reason
        ledger = load_failure_state(state_dir)["issues"]["441"]
        assert ledger["active"] is ledger["attempt_consumed"] is (not deferred)
        failed = [fields for event, fields in events if event == "worklink_run_failed"][-1]
        assert failed["attempt_consumed"] is (not deferred)
        detail = "OpenCode session creation timed out inside the helper"
        if start_fails or observes_checkpoint:
            detail = "provider failed after admission"
        elif retained_created and scenario != "unverified-cancel":
            detail = "OpenCode epic session never admitted"
        assert detail in ledger["terminal_error"]
        if not deferred:
            assert ledger["failure_kind"] == "operator_required"
            assert retained is None or retained.controller_phase == "failed"
            assert pending_failure_alerts(state_dir)[1]
            continue
        assert ledger["failure_kind"] == "session_not_admitted"
        assert failed["failure_kind"] == "session_not_admitted"
        if scenario == "manual-deferral":
            # Manual admission failures still report the persisted dispatch hold,
            # but must not create an active operator incident.
            assert result.incident_recorded
            assert current_failure_record(state_dir, issue_id) is None
        assert ["chainlink", "issue", "label", "441", "worklink:ready"] in calls
        assert retained.controller_phase == FACTORY_ADMISSION_DEFERRED
        assert retained.status == (park_status if parked else None)
        assert retained_factory_record_for_attempt(checkout.parent, [retained]) == retained
        if retained_created:
            assert retained.opencode_session_id == "ses_checkpoint"
            assert operations[-2:] == [("session_cancel", "ses_checkpoint"), ("session_release", "ses_checkpoint")]
        if parked:
            assert retained.observed_at == prior.claimed_at.isoformat()
            assert saved_work.read_text() == "retained"
        retry_at = datetime.fromisoformat(ledger["retry_after"])
        assert retry_at - datetime.fromisoformat(ledger["failed_at"]) == timedelta(minutes=INFRASTRUCTURE_DEFERRAL_BACKOFF_MINUTES)
        assert pending_failure_alerts(state_dir, now=retry_at - timedelta(seconds=1)) == ({issue_id}, [])
        operations_before_retry = list(operations)
        held = await run()
        assert held.status == "refused" and held.attempt is None and "session admission backoff" in held.reason
        assert operations == operations_before_retry
        assert claims._issue_comments(issue_id, strict=True) == comments
        set_retry_after(datetime.now(UTC) - timedelta(seconds=1))
        if scenario == "hold-at-claim":
            # Preflight sees an expired hold; a concurrent update reopens it
            # just before the real callback under the claim lock.
            claim_issue = ChainlinkClaims.claim_issue

            def claim_with_new_hold(self, *args, before_claim, **kwargs):
                def before_claim_with_hold():
                    set_retry_after(retry_at)
                    with pytest.raises(orch._AutonomousAdmissionRefused, match="session admission backoff") as refused:
                        before_claim()
                    raise refused.value

                return claim_issue(self, *args, before_claim=before_claim_with_hold, **kwargs)

            claim_count = calls.count(["chainlink", "locks", "claim", str(issue_id)])
            with monkeypatch.context() as patch:
                patch.setattr(ChainlinkClaims, "claim_issue", claim_with_new_hold)
                held_at_claim = await run()
            assert held_at_claim.status == "refused" and held_at_claim.attempt is None
            assert "session admission backoff" in held_at_claim.reason
            assert calls.count(["chainlink", "locks", "claim", str(issue_id)]) == claim_count
            assert operations == operations_before_retry
            assert claims._issue_comments(issue_id, strict=True) == comments
            assert load_factory_record(tmp_path, run_id) == retained
            set_retry_after(datetime.now(UTC) - timedelta(seconds=1))
        if scenario == "unverified-record":
            save_factory_record(tmp_path, replace(retained, children_reaped=False))
        elif scenario == "occupied-lock":
            live_status = replace(park_status, lock="fresh", lock_session=retained.session)
        elif scenario == "unexpected-sandbox":
            sandbox.mkdir(parents=True)
        elif scenario == "outside-boundary":
            outside = tmp_path / "outside"
            outside.mkdir()
            save_factory_record(tmp_path, replace(retained, session_checkout=str(outside),
                                                  sandbox=str(outside / ".factory-sandboxes" / run_id)))
        elif scenario == "symlinked-sandbox-parent":
            sandbox.parent.symlink_to(tmp_path, target_is_directory=True)


def _assert_fresh_driver_launch(spec: WorkSpec, operator_checkout: Path, run_id: str) -> None:
    """A fresh-session relaunch must look like the initial launch to /feature intake."""
    from mimir_cultivate.worklink.backends.feature_factory import FACTORY_PUBLISHING_IDENTITY_ENV

    argv = spec.local_argv
    assert argv is not None and "--session" not in argv
    assert argv[argv.index("--dir") + 1] == str(operator_checkout)
    assert spec.local_checkout == operator_checkout
    assert json.loads(spec.env["MIMIR_WORK_ITEM_JSON"])["run_id"] == run_id
    assert spec.env[FACTORY_PUBLISHING_IDENTITY_ENV] == "factory-owner"
    assert spec.env["GH_TOKEN"] == "factory-token"
    assert spec.env["GIT_AUTHOR_EMAIL"] == spec.env["GIT_COMMITTER_EMAIL"] == "factory@example.invalid"


def _configure_opencode_oauth(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
    monkeypatch.delenv("XDG_DATA_HOME", raising=False)
    monkeypatch.setenv("MIMIR_MODEL_SPEC", "codex-plus:gpt-5.6-luna")
    auth = tmp_path / ".local" / "share" / "opencode" / "auth.json"
    auth.parent.mkdir(parents=True, exist_ok=True)
    auth.write_text(
        json.dumps({"openai": {"type": "oauth", "refresh": "subscription"}}),
        encoding="utf-8",
    )
    from tests.opencode_fixtures import seed_codex_subscription
    seed_codex_subscription(tmp_path)


def _run_factory_preflight_case(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    identity_results: dict[str, subprocess.CompletedProcess[str]] | None = None,
    credentials: dict[str, str] | None = None,
    publishing_identity: object = "factory-owner",
    publishing_identity_override: str | None = None,
    verify: Any = None,
    autonomous: bool = False,
    outcome: str | None = None,
    release_signals: list[str] | None = None,
    checkout_calls: list[dict[str, Any]] | None = None,
    sandbox_gid: int | None = None,
    release_confirmed: bool = True,
    terminal: Any = None,
    on_release: Callable[[], None] | None = None,
    claim_calls: list[int] | None = None,
    launch_calls: list[WorkSpec] | None = None,
    sync_entrypoint: bool = False,
    compute_launch: Any = None,
    factory_resolver: str = 'printf %s "$MIMIR_WORK_ITEM_JSON"',
    source_description: str = "",
    intake_calls: list | None = None,
    prepare_post_merge: Callable[[Path, Path], None] | None = None,
) -> tuple[object, list[WorkSpec], list[str], list[list[str]]]:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    _install_source_control_fixture(monkeypatch, intake_calls)

    # The checkout and launch are mocked. Keep real chmod/chown local to the
    # test user's group instead of requiring deployment accounts or privileges.
    monkeypatch.setattr(
        orchestrator, "get_identities",
        lambda: SimpleNamespace(worklink_gid=os.getgid() if sandbox_gid is None else sandbox_gid),
    )
    _configure_opencode_oauth(tmp_path, monkeypatch)
    if autonomous:
        (tmp_path / "worklink.yaml").write_text(
            "defaults:\n  allow_autonomous_local_subprocess: true\n",
            encoding="utf-8",
        )
    repo = tmp_path / "repo"
    repo.mkdir()
    checkout = tmp_path / "factory-checkout"
    checkout.mkdir()
    (repo / ".factory.json").write_text(
        json.dumps({"bootstrap": "uv sync", "resolve": factory_resolver, "verify": "true"}),
        encoding="utf-8",
    )
    epic = json.dumps(
        {
            "id": 700,
            "title": "epic",
            "description": "build" + source_description,
            "labels": ["worklink", "worklink:epic", "worklink:ready"],
            "comments": [],
        }
    )
    commands: list[list[str]] = []
    post_merge_prepared = False
    defaults = {
        "user.name": cp([], stdout="Factory Author\n"),
        "user.email": cp([], stdout="factory@example.com\n"),
    }
    configured_results = identity_results or defaults

    def runner(args: Sequence[str] | str, **_: object) -> subprocess.CompletedProcess[str]:
        if isinstance(args, list):
            commands.append(args)
            if args[:4] == ["chainlink", "issue", "show", "700"]:
                return cp(args, stdout=epic)
            if args[:4] == ["git", "-C", str(repo), "config"]:
                return cp(args, stdout="git@github.com:owner/repo.git\n")
            # Keep preflight stubbed: the real repository is created by supervise.
            if post_merge_prepared and args[:3] == ["git", "-C", str(repo)]:
                return _real_git_runner(args)
            if args[:5] == ["git", "-C", str(checkout), "config", "--get"]:
                result = configured_results[args[-1]]
                return cp(args, result.returncode, result.stdout, result.stderr)
            if args == ["gh", "api", "repos/owner/repo/pulls/42"]:
                return cp(args, stdout=json.dumps({"title": "Build", "body": "Done."}))
        return cp(args)

    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *_: runner)

    claim = ClaimRecord(700, 1, "agent", datetime.now(UTC))
    lease = CheckoutLease(
        issue_id=700,
        attempt=1,
        repo=repo,
        path=checkout,
        branch="issue/700-a1",
        base_ref="main",
        local_base="origin/main",
        isolated_checkout=True,
    )
    launched: list[WorkSpec] = []

    async def launch(self: object, spec: WorkSpec) -> LaunchHandle:
        launched.append(spec)
        if launch_calls is not None:
            launch_calls.append(spec)
        if compute_launch is not None:
            return await compute_launch(self, spec)
        if outcome is None:
            raise RuntimeError("launch reached")
        return LaunchHandle("opencode_daemon", "ses_fixture", opencode_session_id="ses_fixture",
                            launch_generation="fixture-generation")

    verified_tokens: list[str] = []

    class Client:
        def __init__(self, *, token: str) -> None:
            self.token = token
            verified_tokens.append(token)

        def verify_identity(self, declared: str) -> str:
            if verify is not None:
                return verify(self.token, declared)
            return declared

    monkeypatch.delenv("GH_TOKEN", raising=False)
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    monkeypatch.delenv("MIMIR_FACTORY_PUBLISHING_IDENTITY", raising=False)
    if isinstance(publishing_identity, str):
        monkeypatch.setenv("MIMIR_FACTORY_PUBLISHING_IDENTITY", publishing_identity)
    if publishing_identity_override is not None:
        monkeypatch.setenv("MIMIR_FACTORY_PUBLISHING_IDENTITY", publishing_identity_override)
    for key, value in (credentials or {}).items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(FeatureFactoryBackend, "admit", lambda self: Path(self.entrypoint))
    from mimir_cultivate.worklink import daemon_health
    monkeypatch.setattr(daemon_health, "daemon_health", lambda env: {"ok": True, "launch_generation": "fixture"})
    def initialize(self, *args, **kwargs):
        pytest.fail("controller must not initialize the driver's run")
    monkeypatch.setattr(FeatureFactoryBackend, "initialize", initialize)
    def claim_issue(self: object, *args: object, **kwargs: object) -> ClaimResult:
        before_claim = kwargs.get("before_claim")
        if callable(before_claim):
            before_claim()
        if claim_calls is not None:
            claim_calls.append(claim.attempt)
        return ClaimResult(True, claim)

    monkeypatch.setattr(orchestrator.ChainlinkClaims, "claim_issue", claim_issue)
    monkeypatch.setattr(
        orchestrator.ChainlinkClaims, "transition_issue", lambda *args, **kwargs: None
    )
    monkeypatch.setattr(
        orchestrator.ChainlinkClaims,
        "release_issue",
        lambda *args, **kwargs: (
            on_release() if on_release is not None else None
        )
        or release_confirmed,
    )

    def create_checkout(*args: object, **kwargs: Any) -> CheckoutLease:
        (checkout / ".factory.json").write_bytes((repo / ".factory.json").read_bytes())
        if checkout_calls is not None:
            checkout_calls.append(kwargs)
        return lease

    monkeypatch.setattr(orchestrator, "_create_backend_checkout", create_checkout)
    monkeypatch.setattr(orchestrator, "GitHubForgeClient", Client)
    from mimir_cultivate.worklink.compute import OpenCodeDaemonComputeBackend
    monkeypatch.setattr(OpenCodeDaemonComputeBackend, "launch", launch)
    if outcome is not None:
        async def supervise(*args: object, **kwargs: object) -> object:
            nonlocal post_merge_prepared
            current = kwargs["factory_record"]
            current = replace(current, children_reaped=True)
            kwargs["factory_record"] = current
            save_factory_record(tmp_path, current)
            if terminal is not None:
                return await terminal(_supervisor=args[0], **kwargs)
            if outcome == "post_merge_refusal":
                current = kwargs["factory_record"]
                assert isinstance(current, FactoryRunRecord)
                sandbox = Path(current.sandbox)
                sandbox.mkdir(parents=True, exist_ok=True)
                if prepare_post_merge is not None:
                    prepare_post_merge(repo, sandbox)
                    post_merge_prepared = True
                status = parse_factory_status({
                    "run_id": current.run_id,
                    "issue_key": str(current.issue_id),
                    "valid": True,
                    "sandbox_path": current.sandbox,
                    "status": "running",
                    "mode": "autonomous",
                    "branch": current.branch,
                    "pr_base": current.base_ref,
                    "pr_draft": False,
                    "lock": "fresh",
                    "dead_lock": False,
                    "lock_session": current.opencode_session_id,
                    "gates": {
                        "pre_pr": {
                            "status": "running", "at": None, "artifact": None,
                            "reviewed_head": None,
                        },
                    },
                    "steps": [{"agent": "implementation", "status": "completed", "attempts": 1}],
                    "slices": [{
                        "id": "implementation", "status": "merged", "attempts": 1,
                        "extra_attempts": 0, "retry_limit": 5,
                    }],
                    "validator": None,
                    "pr_url": None,
                    "terminal_result": None,
                    "next": "gate:pre_pr",
                })
                save_factory_record(
                    tmp_path,
                    replace(
                        current,
                        status=status,
                        session=current.opencode_session_id,
                        controller_phase="terminal",
                    ),
                )
                raise WorklinkError("factory status field validator is malformed")
            return orchestrator.WorklinkRunResult(700, 1, outcome)

        monkeypatch.setattr(WorklinkRunner, "_supervise_factory_070", supervise)
        import mimir.poller_triggers as poller_triggers

        monkeypatch.setattr(
            poller_triggers,
            "notify_poller",
            lambda home, poller, *, reason: (
                release_signals.append(reason) if release_signals is not None else None
            )
            or True,
        )
    if sync_entrypoint:
        result = run_worklink_epic(
            home=tmp_path,
            repo=repo,
            issue_id=700,
            autonomous=autonomous,
        )
    else:
        result = asyncio.run(
            WorklinkRunner(home=tmp_path, repo=repo, runner=runner, agent_id="agent").run_epic(
                700, autonomous=autonomous
            )
        )
    return result, launched, verified_tokens, commands


_SOURCE_URL = "https://github.com/SquashMerge/trellis/issues/989"
_SOURCE_DESCRIPTION = f"\nExternal: github_issues:squashmerge/trellis#989 {_SOURCE_URL}"


def _install_source_control_fixture(monkeypatch, calls=None):
    """Own the worker transport, while actually executing the fixture resolver."""
    from mimir_cultivate.worklink import worker_client
    from mimir_cultivate.contained_execution import worker_python_argv
    from mimir_cultivate.worklink.backends.feature_factory import _resolve_repository_source
    original = worker_client.run_factory_control
    calls = [] if calls is None else calls
    def control(checkout, argv, **kwargs):
        if not kwargs.get("resolve_source"):
            return original(checkout, argv, **kwargs)
        assert argv[:-1] == worker_python_argv(
            "mimir_cultivate.worklink.factory_intake", "--resolve-source")
        assert "MIMIR_WORK_ITEM_JSON" not in kwargs["env"]
        calls.append((checkout, argv, kwargs))
        try:
            payload = _resolve_repository_source(checkout, argv[-1])
        except Exception:
            return subprocess.CompletedProcess(argv, 1, b"", b"fixture resolver failed")
        return subprocess.CompletedProcess(argv, 0,
            json.dumps(payload).encode() if payload is not None else b"", b"")
    monkeypatch.setattr(worker_client, "run_factory_control", control)
    return calls


def _source_resolver_fixture(tmp_path, monkeypatch, *, passthrough=False):
    """A gh-shaped resolver that cannot recognize a Chainlink run id."""
    binary = tmp_path / "resolver-bin"
    binary.mkdir()
    gh = binary / "gh"
    gh.write_text(
        "#!/bin/sh\n"
        '[ "$*" = "issue view 989 --json number,title,body,url" ] || exit 9\n'
        "printf '%s' " + shlex.quote(json.dumps({
            "run_id": "989", "number": 989, "title": "Original source title",
            "body": "Original requirements, not the triaged build copy.", "url": _SOURCE_URL,
        })) + "\n"
    )
    gh.chmod(0o755)
    monkeypatch.setenv("PATH", str(binary) + os.pathsep + os.environ["PATH"])
    # Inherited Worklink input must not short-circuit original-source intake.
    monkeypatch.setenv("MIMIR_WORK_ITEM_JSON", '{"run_id":"chainlink-700","title":"stale","body":"stale"}')
    prefix = '[ -n "$MIMIR_WORK_ITEM_JSON" ] && { printf %s "$MIMIR_WORK_ITEM_JSON"; exit 0; }; ' if passthrough else ""
    return prefix + (
        'case "$FACTORY_INPUT" in '
        'https://github.com/SquashMerge/trellis/issues/*) n=${FACTORY_INPUT##*/};; '
        '989|"#989") n=989;; *) exit 0;; esac; '
        'gh issue view "$n" --json number,title,body,url'
    )


@pytest.mark.parametrize("passthrough", [False, True], ids=["trellis", "mimir"])
def test_factory_source_resolve_original_requirements_and_mapped_identity(
    tmp_path, monkeypatch, passthrough,
):
    from mimir_cultivate.worklink import orchestrator
    from mimir_cultivate.worklink.control import archive_worklink_factory_records
    resolver = _source_resolver_fixture(tmp_path, monkeypatch, passthrough=passthrough)
    intakes = []
    result, specs, _, _ = _run_factory_preflight_case(
        tmp_path, monkeypatch, credentials={"GITHUB_TOKEN": "github-token"},
        factory_resolver=resolver, source_description=_SOURCE_DESCRIPTION,
        outcome="needs-human",
        intake_calls=intakes,
    )
    assert result.status == "needs-human", result.reason
    assert len(specs) == 1
    assert len(intakes) == 1
    spec = specs[0]
    assert spec.session_request.text.split()[-1] == _SOURCE_URL
    assert spec.backend_config["run_id"] == "989"
    orchestrator._require_factory_launch_binding(spec, "989", spec.backend_config["publishing_identity"], _SOURCE_URL)
    with pytest.raises(WorklinkError, match="run_id"):
        orchestrator._require_factory_launch_binding(spec, "989",
            spec.backend_config["publishing_identity"], _SOURCE_URL + "/different")
    item = json.loads(spec.env["MIMIR_WORK_ITEM_JSON"])
    assert item["run_id"] == "989"
    assert item["title"] == "Original source title"
    assert item["body"] == "Original requirements, not the triaged build copy."
    assert item["source"] == {
        "adapter": "github_issues", "ref": "squashmerge/trellis#989", "url": _SOURCE_URL,
    }
    # Simulate the driver's ordinary resolver intake with its launch env.
    env = {**os.environ, **spec.env, "FACTORY_INPUT": spec.session_request.text.split()[-1]}
    resolved = subprocess.run(["sh", "-c", resolver], env=env, capture_output=True, check=True)
    assert json.loads(resolved.stdout)["body"] == item["body"]
    record, = load_factory_records_for_issue(tmp_path, 700)
    assert (record.issue_id, record.run_id, record.source_reference) == (700, "989", _SOURCE_URL)
    orchestrator._write_factory_host_evidence(tmp_path, record, "needs-human")
    evidence = json.loads((tmp_path / "state/worklink/evidence/700-1.json").read_text())
    assert (evidence["issue"], evidence["factory_run_id"], evidence["source_reference"]) == (700, "989", _SOURCE_URL)
    events = []
    archived = archive_worklink_factory_records(tmp_path, 700,
        event_logger=lambda name, **fields: events.append((name, fields)))
    assert [path.name for path in archived] == ["989-attempt-1.json"]
    assert events[0][1]["run_id"] == "989"
    assert not load_factory_records_for_issue(tmp_path, 700)


def test_factory_source_resolve_duplicate_active_leaf_refused_before_launch(tmp_path, monkeypatch):
    resolver = _source_resolver_fixture(tmp_path, monkeypatch)
    mapped = FactoryRunRecord(
        run_id="989", issue_id=699, attempt=1, repository="owner/repo", base_ref="main",
        branch="feature/989", launcher="/opt/factory/bin/factory.js",
        sandbox=str(tmp_path / ".factory-sandboxes/989"), session=None, handle=None,
        status=None, observed_at=None, controller_phase="running", source_reference=_SOURCE_URL,
    )
    save_factory_record(tmp_path, mapped)
    claims = []
    result, specs, _, _ = _run_factory_preflight_case(
        tmp_path, monkeypatch, credentials={"GITHUB_TOKEN": "github-token"}, factory_resolver=resolver,
        source_description=_SOURCE_DESCRIPTION, claim_calls=claims,
    )
    assert result.status == "blocked" and "active leaf 699" in result.reason, result.reason
    assert claims == [1] and specs == []
    assert load_factory_record(tmp_path, "989") == mapped
    with pytest.raises(FactoryRecordError, match="active leaf 699"):
        save_factory_record(tmp_path, replace(mapped, issue_id=700))


def test_factory_source_resolve_different_references_cannot_replace_active_run(tmp_path, monkeypatch):
    mapped = FactoryRunRecord(
        run_id="989", issue_id=699, attempt=1, repository="owner/repo", base_ref="main",
        branch="feature/989", launcher="/opt/factory/bin/factory.js",
        sandbox=str(tmp_path / ".factory-sandboxes/989"), session=None, handle=None,
        status=None, observed_at=None, controller_phase="running", source_reference=_SOURCE_URL,
    )
    save_factory_record(tmp_path, mapped)
    resolver = "printf %s " + shlex.quote(json.dumps({
        "run_id": "989", "title": "Other source", "body": "Different reference, same factory ID",
    }))
    claims = []
    result, specs, _, _ = _run_factory_preflight_case(
        tmp_path, monkeypatch, credentials={"GITHUB_TOKEN": "github-token"},
        factory_resolver=resolver,
        source_description=_SOURCE_DESCRIPTION.replace("#989", "#990").replace("/989", "/990"),
        claim_calls=claims,
    )
    assert result.status == "blocked" and "active leaf 699" in result.reason
    assert claims == [1] and specs == []
    assert load_factory_record(tmp_path, "989") == mapped


@pytest.mark.parametrize("passthrough", [False, True])
def test_factory_chainlink_only_resolve_admission_before_claim(tmp_path, monkeypatch, passthrough):
    from mimir_cultivate.worklink import orchestrator
    events = []
    monkeypatch.setattr(orchestrator, "_log_event",
        lambda name, **fields: events.append((name, fields)))
    claims = []
    result, specs, _, _ = _run_factory_preflight_case(
        tmp_path, monkeypatch, credentials={"GITHUB_TOKEN": "github-token"},
        factory_resolver='printf %s "$MIMIR_WORK_ITEM_JSON"' if passthrough else "exit 0",
        claim_calls=claims, outcome="needs-human",
    )
    if passthrough:
        assert result.status == "needs-human" and claims == [1], result.reason
        assert specs[0].session_request.text.endswith("chainlink-700")
        assert json.loads(specs[0].env["MIMIR_WORK_ITEM_JSON"])["body"] == "build"
    else:
        assert result.status == "refused" and claims == [] and specs == []
        assert "leaf 700" in result.reason, result.reason
        assert "add an external source issue" in result.reason
        assert "MIMIR_WORK_ITEM_JSON passthrough" in result.reason
        assert any(name == "worklink_factory_requirements_unavailable" for name, _ in events)
        from mimir_cultivate.worklink.dispatch_failures import dispatch_failure_state_dir, load_failure_state
        incident = load_failure_state(dispatch_failure_state_dir(tmp_path))["issues"]["700"]
        assert incident["attempt_consumed"] is False
        assert "MIMIR_WORK_ITEM_JSON passthrough" in incident["terminal_error"]


def test_factory_source_resolve_no_payload_parks_with_remedy(tmp_path, monkeypatch):
    from mimir_cultivate.worklink import orchestrator
    transitions = []
    async def finish(_supervisor, **kwargs):
        kwargs.pop("autonomous", None)
        record = kwargs["factory_record"]
        status = replace(_factory_lifecycle_status(Path(record.sandbox), status="needs-human",
            lock="absent", session=None, park_snapshot="snapshot"),
            run_id=record.run_id, branch=record.branch, next="gate:story")
        kwargs["factory_record"] = replace(record, status=status)
        kwargs["claims"].transition_issue = lambda *args, **fields: transitions.append(fields)
        return await _supervisor._finish_factory_070(**kwargs)
    result, specs, _, _ = _run_factory_preflight_case(
        tmp_path, monkeypatch, credentials={"GITHUB_TOKEN": "github-token"},
        factory_resolver="exit 0", source_description=_SOURCE_DESCRIPTION,
        outcome="needs-human", terminal=finish,
    )
    assert specs[0].session_request.text.endswith(_SOURCE_URL)
    assert result.status == "needs-human", result.reason
    expected = (
        f"the repository resolver returned no requirements for {_SOURCE_URL}; "
        "check that the resolver accepts that reference form"
    )
    from mimir_cultivate.worklink.dispatch_failures import dispatch_failure_state_dir, load_failure_state
    incident, = load_failure_state(dispatch_failure_state_dir(tmp_path))["factory_transitions"].values()
    assert incident["kind"] == "factory_needs_human"
    for message in (result.reason, transitions[0]["reason"], incident["reason"]):
        assert expected in message
        assert "add an external source issue" not in message
        assert "MIMIR_WORK_ITEM_JSON passthrough" not in message


@pytest.mark.parametrize("autonomous", [False, True])
@pytest.mark.parametrize("launched", [False, True])
def test_factory_start_prompt_at_durable_launch(tmp_path, monkeypatch, autonomous, launched):
    from mimir_cultivate.worklink.dispatch_failures import dispatch_failure_state_dir, load_failure_state

    def entries():
        return list(load_failure_state(dispatch_failure_state_dir(tmp_path)).get(
            "factory_transitions", {}
        ).values())

    async def terminal(**kwargs):
        assert load_factory_record(tmp_path, "chainlink-700").handle is not None
        assert [entry["kind"] for entry in entries()] == (["factory_start"] if autonomous else [])
        return WorklinkRunResult(700, 1, "blocked")

    result, _, _, _ = _run_factory_preflight_case(
        tmp_path, monkeypatch, credentials={"GITHUB_TOKEN": "github-token"},
        autonomous=autonomous, outcome="blocked" if launched else None, terminal=terminal,
    )
    assert result.status == ("blocked" if launched else "failed")
    assert [entry["kind"] for entry in entries()] == (
        ["factory_start"] if autonomous and launched else []
    )
    if autonomous and launched:
        assert entries()[0]["issue_title"] == "epic"
        assert entries()[0]["issue_id"] == 700
        assert entries()[0]["attempt"] == 1
        assert entries()[0]["run_id"] == "chainlink-700"


@pytest.mark.parametrize("autonomous", [False, True])
@pytest.mark.parametrize("ending", ["completed", "blocked", "partial", "needs-human", "failure", "release-failure"])
def test_factory_success_prompt_only_after_success(tmp_path, monkeypatch, autonomous, ending):
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.dispatch_failures import dispatch_failure_state_dir, load_failure_state

    pr_url = "https://github.com/owner/repo/pull/42"

    async def verify(**kwargs):
        if ending == "failure":
            raise WorklinkError("completion verification failed")
        return tmp_path / "evidence.json", pr_url

    monkeypatch.setattr(orchestrator, "_verify_factory_completion", verify)

    async def terminal(_supervisor, **kwargs):
        current = kwargs["factory_record"]
        status = ending if ending in {"blocked", "partial", "needs-human"} else "completed"
        kwargs["factory_record"] = current.observed(
            replace(
                _factory_lifecycle_status(Path(current.sandbox), status=status),
                run_id=current.run_id, branch=current.branch, lock_session=current.opencode_session_id,
            ),
            datetime.now(UTC).isoformat(),
        )
        kwargs.pop("autonomous")
        return await _supervisor._finish_factory_070(**kwargs)

    def on_release():
        entries = load_failure_state(dispatch_failure_state_dir(tmp_path)).get("factory_transitions", {})
        assert not any(entry["kind"] == "factory_success" for entry in entries.values())

    result, _, _, _ = _run_factory_preflight_case(
        tmp_path, monkeypatch, credentials={"GITHUB_TOKEN": "github-token"},
        autonomous=autonomous, outcome=ending, terminal=terminal,
        release_confirmed=ending != "release-failure", on_release=on_release,
    )
    assert result.status == ({"completed": "review_ready", "failure": "failed", "release-failure": "failed"}.get(ending, ending)), result.reason
    entries = list(load_failure_state(dispatch_failure_state_dir(tmp_path)).get("factory_transitions", {}).values())
    stop_kind = {"blocked": "factory_blocked", "partial": "factory_partial",
                 "needs-human": "factory_needs_human"}.get(ending)
    assert [entry["kind"] for entry in entries] == (
        ["factory_start", "factory_success"] if autonomous and ending == "completed"
        else (["factory_start"] if autonomous else []) + ([stop_kind] if stop_kind else [])
    )
    if autonomous and ending == "completed":
        assert entries[1] == {
            "kind": "factory_success", "issue_id": 700, "issue_title": "epic", "run_id": "chainlink-700",
            "attempt": 1, "pr_url": pr_url, "notified": False,
            "delivery_key": "worklink-factory_success:700:chainlink-700:1",
        }


@pytest.mark.parametrize("failed_kind", ["factory_start", "factory_success"])
def test_factory_milestone_write_failure_preserves_result(tmp_path, monkeypatch, failed_kind):
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink import dispatch_failures

    cleaned = []
    logged = []
    attempted = []
    expected = WorklinkRunResult(700, 1, "review_ready", pr_url="https://github.com/owner/repo/pull/42")
    record = dispatch_failures.record_factory_transition

    async def cleanup(compute, handle):
        cleaned.append(handle)

    def fail(state_dir, **kwargs):
        attempted.append(kwargs["kind"])
        if kwargs["kind"] == failed_kind:
            raise OSError("transition write failed")
        return record(state_dir, **kwargs)

    async def terminal(**kwargs):
        assert not cleaned
        assert load_factory_record(tmp_path, "chainlink-700").handle is not None
        return expected

    monkeypatch.setattr(dispatch_failures, "record_factory_transition", fail)
    monkeypatch.setattr(orchestrator, "_cancel_and_cleanup_factory_handle", cleanup)
    monkeypatch.setattr(orchestrator, "_log_event", lambda event, **kw: logged.append((event, kw)))
    result, launched, _, _ = _run_factory_preflight_case(
        tmp_path, monkeypatch, credentials={"GITHUB_TOKEN": "github-token"},
        autonomous=True, outcome="completed", terminal=terminal,
    )
    assert len(launched) == 1
    assert cleaned == []
    assert result is expected
    assert attempted == ["factory_start", "factory_success"]
    failures = [kw for event, kw in logged if event == "worklink_factory_milestone_write_failed"]
    assert len(failures) == 1
    assert failures[0]["kind"] == failed_kind
    assert "transition write failed" in failures[0]["error"]


@pytest.mark.parametrize("release_confirmed", [False, True])
@pytest.mark.parametrize("completion", ["completed", "exception", "cancelled"])
def test_factory_launch_requires_confirmed_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    release_confirmed: bool, completion: str,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    signals: list[str] = []
    clears: list[tuple[Path, int]] = []
    transitions: list[dict[str, Any]] = []
    expected = orchestrator.WorklinkRunResult(
        700, 1, "completed", checkout=tmp_path / "sandbox",
        branch="feature/chainlink-700", pr_url="https://github.com/owner/repo/pull/7",
        reason="factory completed", preserved_ref="refs/heads/preserved",
    )

    async def terminal(**kwargs: Any) -> object:
        monkeypatch.setattr(
            kwargs["claims"], "transition_issue",
            lambda *args, **values: transitions.append(values),
        )
        if completion == "cancelled":
            raise asyncio.CancelledError
        if completion == "exception":
            raise WorklinkError("factory refused")
        kwargs["claims"].transition_issue(700, status="completed", review_ready=True)
        return expected

    monkeypatch.setattr(
        orchestrator, "clear_run_state", lambda home, issue_id: clears.append((home, issue_id))
    )
    kwargs = dict(
        credentials={"GITHUB_TOKEN": "github-token"}, autonomous=True,
        outcome="completed", release_signals=signals,
        release_confirmed=release_confirmed, terminal=terminal,
    )
    if completion == "cancelled":
        with pytest.raises(asyncio.CancelledError):
            _run_factory_preflight_case(tmp_path, monkeypatch, **kwargs)
        assert transitions == []
    else:
        result, launched, _, _ = _run_factory_preflight_case(tmp_path, monkeypatch, **kwargs)
        assert len(launched) == 1
        original_reason = "factory completed" if completion == "completed" else "factory refused"
        reason = original_reason
        if not release_confirmed:
            reason += "; terminal recovery incomplete: Chainlink lock release failed"
        assert result.reason == reason
        if completion == "completed":
            assert result == replace(
                expected, status="completed" if release_confirmed else "failed", reason=reason
            )
            assert transitions == [{"status": "completed", "review_ready": True}]
        else:
            assert result.status == "failed"
            assert len(transitions) == 1
            assert transitions[0]["reason"] == original_reason
    assert clears == (
        [(tmp_path, 700)]
        if release_confirmed and completion != "cancelled"
        else []
    )
    assert signals == (
        ["worklink_slot_released"]
        if release_confirmed and completion != "cancelled"
        else []
    )


@pytest.mark.parametrize("interrupted", [False, True], ids=["failure", "interruption"])
def test_factory_incident_write_failure_preserves_retained_run_without_rearm(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, interrupted: bool,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    writes: list[int] = []
    signals: list[str] = []

    def disk_failure(**kwargs: object) -> None:
        writes.append(int(kwargs["issue_id"]))
        raise OSError("disk full")

    async def terminal(**kwargs: object) -> object:
        if interrupted:
            raise asyncio.CancelledError
        raise WorklinkError("factory supervision failed")

    monkeypatch.setattr(orchestrator, "_record_run_failure", disk_failure)
    kwargs = dict(
        credentials={"GITHUB_TOKEN": "github-token"},
        autonomous=True,
        outcome="completed",
        release_signals=signals,
        release_confirmed=True,
        terminal=terminal,
    )
    if interrupted:
        with pytest.raises(asyncio.CancelledError):
            _run_factory_preflight_case(tmp_path, monkeypatch, **kwargs)
    else:
        with pytest.raises(OSError, match="disk full"):
            _run_factory_preflight_case(tmp_path, monkeypatch, **kwargs)

    retained = load_factory_record(tmp_path, "chainlink-700")
    assert retained is not None
    assert retained.issue_id == 700
    assert writes == [700]
    assert signals == []


@pytest.mark.parametrize("interrupted", [False, True], ids=["failure", "interruption"])
def test_factory_failure_is_durable_before_release_and_blocks_concurrent_core_admission(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, interrupted: bool,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    order_seen: list[str] = []
    claim_calls: list[int] = []
    checkout_calls: list[dict[str, Any]] = []
    launch_calls: list[WorkSpec] = []
    admission_home = tmp_path / "concurrent-home"
    real_record = orchestrator._record_run_failure

    def record_and_probe(**kwargs: object) -> dict[str, Any] | None:
        incident = real_record(**kwargs)
        real_record(**{**kwargs, "home": admission_home})
        order_seen.append("incident")
        before = (len(claim_calls), len(checkout_calls), len(launch_calls))
        concurrent: list[WorklinkRunResult] = []
        thread = threading.Thread(
            target=lambda: concurrent.append(
                run_worklink_epic(
                    home=admission_home,
                    repo=tmp_path / "repo",
                    issue_id=700,
                    autonomous=True,
                )
            )
        )
        thread.start()
        thread.join(timeout=5)
        assert not thread.is_alive()
        [refused] = concurrent
        assert refused.status == "refused"
        assert refused.attempt is None
        assert (len(claim_calls), len(checkout_calls), len(launch_calls)) == before
        return incident

    def release_after_incident() -> None:
        assert order_seen == ["incident"]
        order_seen.append("release")

    async def terminal(**kwargs: object) -> object:
        if interrupted:
            raise asyncio.CancelledError
        raise WorklinkError("factory supervision failed")

    monkeypatch.setattr(orchestrator, "_record_run_failure", record_and_probe)
    kwargs = dict(
        credentials={"GITHUB_TOKEN": "github-token"},
        autonomous=True,
        outcome="completed",
        release_confirmed=True,
        terminal=terminal,
        on_release=release_after_incident,
        claim_calls=claim_calls,
        checkout_calls=checkout_calls,
        launch_calls=launch_calls,
    )
    if interrupted:
        with pytest.raises(asyncio.CancelledError):
            _run_factory_preflight_case(tmp_path, monkeypatch, **kwargs)
        assert order_seen == ["incident"]
    else:
        result, _, _, _ = _run_factory_preflight_case(
            tmp_path, monkeypatch, **kwargs
        )
        assert result.status == "failed"
        assert order_seen == ["incident", "release"]


def test_factory_initial_launch_delegates_operator_checkout_permissions_to_executor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import stat
    import mimir_cultivate.worklink.orchestrator as orchestrator

    checkout_calls: list[dict[str, Any]] = []
    ownership: list[tuple[Path, int, int]] = []
    monkeypatch.setattr(
        orchestrator.os, "chown", lambda path, uid, gid: ownership.append((path, uid, gid))
    )
    result, launched, _, _ = _run_factory_preflight_case(
        tmp_path,
        monkeypatch,
        credentials={"GITHUB_TOKEN": "github-token"},
        outcome="needs-human",
        checkout_calls=checkout_calls,
        sandbox_gid=12345,
    )

    assert result.status == "needs-human"
    assert len(launched) == 1
    assert len(checkout_calls) == 1
    assert checkout_calls[0]["worker_eligible"] is True
    assert ownership == []
    assert launched[0].local_checkout == tmp_path / "factory-checkout"
    assert launched[0].session_request.kind == "epic"


@pytest.mark.parametrize("coding", ["0", "1"])
def test_factory_controller_chown_is_not_a_daemon_admission_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, coding: str,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    if coding == "1":
        pytest.importorskip("mimir_cultivate")
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate" if coding == "1" else "")

    def denied(*args):
        raise PermissionError("group change denied")

    monkeypatch.setattr(orchestrator.os, "chown", denied)
    result, launched, _, _ = _run_factory_preflight_case(
        tmp_path, monkeypatch, credentials={"GITHUB_TOKEN": "github-token"},
        outcome="needs-human",
    )
    assert result.status == "needs-human"
    assert len(launched) == 1 and launched[0].session_request.kind == "epic"


def test_factory_missing_worker_identity_is_actionable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    def missing():
        raise KeyError("mimir account missing")

    monkeypatch.setattr(orchestrator, "get_identities", missing)
    with pytest.raises(WorklinkError, match="configured worker identities"):
        orchestrator._prepare_factory_sandbox_permissions(tmp_path, worker_uid_drop=True)


def test_factory_non_worker_permissions_are_untouched(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    def unexpected(*args):
        raise AssertionError("non-worker path must not resolve identities or change ownership")

    tmp_path.chmod(0o700)
    before = tmp_path.stat()
    monkeypatch.setattr(orchestrator, "get_identities", unexpected)
    monkeypatch.setattr(orchestrator.os, "chown", unexpected)
    monkeypatch.setattr(orchestrator.os, "chmod", unexpected)
    orchestrator._prepare_factory_sandbox_permissions(tmp_path, worker_uid_drop=False)
    after = tmp_path.stat()
    assert (after.st_mode, after.st_gid) == (before.st_mode, before.st_gid)


def test_post_merge_factory_failure_pushes_branch_before_record_becomes_failed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    pushed: list[str] = []

    class Publication:
        def __enter__(self) -> Publication:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def push_with_secret_check(self) -> None:
            current = load_factory_record(tmp_path, "chainlink-700")
            assert current is not None
            assert current.controller_phase == "terminal"
            pushed.append(current.branch)

    def capture(
        checkout_fd: int,
        trusted_repo: Path,
        branch: str,
        metadata_root: Path,
    ) -> Publication:
        assert checkout_fd >= 0
        assert trusted_repo == tmp_path / "repo"
        assert branch == "feature/chainlink-700"
        assert metadata_root == tmp_path / "state" / "worklink" / "publication"
        return Publication()

    monkeypatch.setattr(orchestrator.ControllerGitPublication, "capture", capture)
    local: list[tuple[str, str]] = []
    # #2114: the pushed feature branch holds only merged slices; the local
    # snapshot of the whole sandbox is still taken as the next attempt's record.
    monkeypatch.setattr(
        orchestrator.WorklinkRunner, "_preserve_factory_attempt",
        lambda self, claims, record, reason, runner: local.append((record.run_id, reason)),
    )
    result, _, _, _ = _run_factory_preflight_case(
        tmp_path,
        monkeypatch,
        credentials={"GITHUB_TOKEN": "github-token"},
        outcome="post_merge_refusal",
    )

    assert local == [("chainlink-700", "factory status field validator is malformed")]
    assert pushed == ["feature/chainlink-700"]
    assert result.status == "failed"
    assert result.preserved_ref == "origin/feature/chainlink-700"
    assert result.preservation_error is None
    assert result.reason == (
        "factory status field validator is malformed; completed work preserved at "
        "origin/feature/chainlink-700"
    )
    failed = load_factory_record(tmp_path, "chainlink-700")
    assert failed is not None
    assert failed.controller_phase == "failed"
    assert failed.controller_error == result.reason
    archived = archive_factory_record(tmp_path, failed)
    archived_record = FactoryRunRecord.from_json(
        json.loads(archived.read_text(encoding="utf-8"))
    )
    assert archived_record.controller_error == result.reason


def test_post_merge_factory_preservation_failure_keeps_original_refusal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    def refuse_capture(*args: object, **kwargs: object) -> object:
        raise OSError("credential helper unavailable")

    monkeypatch.setattr(orchestrator.ControllerGitPublication, "capture", refuse_capture)
    result, _, _, _ = _run_factory_preflight_case(
        tmp_path,
        monkeypatch,
        credentials={"GITHUB_TOKEN": "github-token"},
        outcome="post_merge_refusal",
    )

    assert result.status == "failed"
    assert result.preserved_ref is None
    assert result.preservation_error == "credential helper unavailable"
    assert result.reason == (
        "factory status field validator is malformed; completed work preservation failed: "
        "credential helper unavailable"
    )
    failed = load_factory_record(tmp_path, "chainlink-700")
    assert failed is not None
    assert failed.controller_error == result.reason


@pytest.mark.parametrize(("case", "expected"), [
    ("file", "the secret check refused changes in `data.txt`"),
    ("removed", "the secret check refused changes in `data.txt`"),
    ("message", "the secret check refused a commit message or other commit metadata"),
    ("name", "the secret check refused a new or renamed file name (file name withheld)"),
    ("quoted-name", "the secret check refused a new or renamed file name (file name withheld)"),
    ("unreadable", "could not complete the secret check (commit history)"),
    ("rejected", "factory branch push failed"),
    ("clean", None),
])
def test_preserve_failed_factory_secret_history_and_operator_notice(tmp_path, monkeypatch, case, expected):
    from mimir_cultivate.worklink import dispatch_failures, orchestrator, safe_git

    # As in the preflight fixture, the controller and worker share the test uid.
    monkeypatch.setattr(orchestrator, "assert_base_repo_not_worker_writable", lambda *a, **kw: None)
    remote = tmp_path / "forge.git"
    token = "ghp_" + "FactoryPreservationFixture" * 2
    name = token + ".txt"
    if case == "quoted-name":
        # Git quotes a tab in a name as "\\t". This value counts only where no
        # letter comes before it, so the quoted name alone looks harmless.
        token = "AI" + "za" + "Quoted_" * 5
        name = f"\t{token}.txt"
    message = "unpublished subject that must not appear"
    ids = {}
    pushes = []

    def git(cwd, *args, check=True):
        return subprocess.run(
            ["git", "-C", str(cwd), "-c", "user.name=Test", "-c", "user.email=test@example.test",
             "-c", "commit.gpgsign=false", *args],
            text=True, capture_output=True, check=check, timeout=15,
        )

    def prepare(trusted, sandbox):
        git(tmp_path, "init", "-q", "--bare", str(remote))
        git(trusted, "init", "-q", "-b", "main")
        # The worker starts from a local clone, and its work is present on the
        # local source. The controller must check the captured push URL instead.
        git(trusted, "remote", "add", "origin", str(trusted))
        git(trusted, "remote", "set-url", "--push", "origin", str(remote))
        git(sandbox, "init", "-q", "-b", "feature/chainlink-700")
        git(sandbox, "commit", "-qm", "published " + token, "--allow-empty")
        git(sandbox, "push", str(remote), "HEAD:refs/heads/main")
        git(sandbox, "push", str(trusted), "HEAD:refs/remotes/origin/main")
        path = sandbox / (name if case in {"name", "quoted-name"} else "data.txt")
        path.write_text(token if case in {"file", "removed"} else "clean data")
        git(sandbox, "add", "--", path.name)
        git(sandbox, "commit", "-qm", message + (" " + token if case == "message" else ""))
        ids["original"] = git(sandbox, "rev-parse", "HEAD").stdout.strip()
        if case in {"removed", "unreadable"}:
            git(sandbox, "rm", "data.txt")
            git(sandbox, "commit", "-qm", "remove the file")
            if case == "unreadable":
                missing = ids["original"]
                (sandbox / ".git" / "objects" / missing[:2] / missing[2:]).unlink()
        ids["candidate"] = git(sandbox, "rev-parse", "HEAD").stdout.strip()
        if case != "unreadable":
            git(sandbox, "push", str(trusted), "HEAD:refs/heads/source-copy")
        if case == "name":
            # The local snapshot summary also includes paths it could not stage.
            path.unlink()
            os.mkfifo(path)
        if case == "rejected":
            hook = remote / "hooks" / "pre-receive"
            hook.parent.mkdir(exist_ok=True)
            hook.write_text(f"#!/bin/sh\necho {token}\nexit 1\n")
            hook.chmod(0o755)
        if case == "clean":
            ids["other"] = git(sandbox, "commit-tree", "HEAD^{tree}", "-m", token).stdout.strip()

    real_run = safe_git.ControllerGitPublication.run

    def observe_push(self, *args, **kwargs):
        if "push" in args and str(remote) in args:
            pushes.append(args)
            if case == "clean":
                real_run(self, "update-ref", "HEAD", ids["other"], check=True)
                real_run(self, "update-ref", f"refs/heads/{ids['candidate']}", ids["other"], check=True)
        completed = real_run(self, *args, **kwargs)
        if case == "clean" and "ls-remote" in args:
            completed.stderr = b"Warning: Permanently added 'forge' to the list of known hosts."
        return completed

    monkeypatch.setattr(safe_git.ControllerGitPublication, "run", observe_push)

    result, _, _, commands = _run_factory_preflight_case(
        tmp_path, monkeypatch, credentials={"GITHUB_TOKEN": "github-token"}, autonomous=True,
        outcome="post_merge_refusal", prepare_post_merge=prepare,
    )
    assert result.status == "failed", result.reason
    assert result.checkout.is_dir()
    assert git(result.checkout, "rev-parse", "HEAD").stdout.strip() == ids["candidate"]
    record = load_factory_record(tmp_path, "chainlink-700")
    assert record is not None and record.controller_error == result.reason
    ref = "refs/heads/feature/chainlink-700"
    if expected is None:
        assert result.preserved_ref == "origin/feature/chainlink-700"
        assert result.preservation_error is None
        assert git(remote, "rev-parse", ref).stdout.strip() == ids["candidate"]
        assert git(remote, "cat-file", "-e", ids["other"], check=False).returncode != 0
        assert len(pushes) == 1
    else:
        assert len(pushes) == (case == "rejected")
        assert result.preserved_ref is None
        reason = expected if case == "rejected" else expected + "; factory sandbox and local commits retained"
        assert result.preservation_error == reason
        assert git(remote, "show-ref", "--verify", ref, check=False).returncode != 0
        for oid in set(ids.values()):
            assert git(remote, "cat-file", "-e", f"{oid}^{{commit}}", check=False).returncode != 0
        _, alerts = dispatch_failures.pending_failure_alerts(dispatch_failures.dispatch_failure_state_dir(tmp_path))
        [alert] = alerts
        assert reason in alert["prompt"]
        assert str(result.checkout) in alert["prompt"]
        if case in {"name", "quoted-name"}:
            assert any("WORKLINK_PRESERVED issue=700" in cmd[-1] for cmd in commands)
        for output in (result.reason, json.dumps(alert), json.dumps(commands)):
            assert all(value not in output for value in (token, name, message))


@pytest.mark.parametrize("already_published", [False, True])
def test_factory_failure_preservation_skips_runs_without_unpublished_merged_work(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    already_published: bool,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    record = _completion_record(sandbox)
    assert record.status is not None
    status = replace(
        record.status,
        pr_url=(
            "https://github.com/owner/repo/pull/42" if already_published else None
        ),
        slices=(
            record.status.slices
            if already_published
            else ({
                "id": "implementation", "status": "ready", "attempts": 0,
                "extra_attempts": 0, "retry_limit": 5,
            },)
        ),
    )
    record = replace(record, status=status)

    def unexpected(*args: object, **kwargs: object) -> object:
        raise AssertionError("publication capture must not run")

    monkeypatch.setattr(orchestrator.ControllerGitPublication, "capture", unexpected)

    assert orchestrator._preserve_failed_factory_run(
        home=tmp_path,
        trusted_repo=tmp_path,
        record=record,
    ) == (None, None)


@pytest.mark.parametrize("outcome", ["partial", "needs-human"])
def test_autonomous_epic_slot_release_triggers_ready_scan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outcome: str
) -> None:
    signals: list[str] = []

    result, _, _, _ = _run_factory_preflight_case(
        tmp_path,
        monkeypatch,
        credentials={"GITHUB_TOKEN": "github-token"},
        autonomous=True,
        outcome=outcome,
        release_signals=signals,
    )

    assert result.status == outcome
    assert signals == ["worklink_slot_released"]


@pytest.mark.parametrize(
    ("credentials", "selected"),
    [
        ({"GITHUB_TOKEN": "github-token"}, "github-token"),
        ({"GH_TOKEN": "same-token", "GITHUB_TOKEN": "same-token"}, "same-token"),
    ],
)
def test_factory_dispatch_verifies_process_token_and_normalizes_child_aliases(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    credentials: dict[str, str],
    selected: str,
) -> None:
    settings = (("credential.https://github.com.helper", "!trusted-controller-helper"),)

    def capture(repo):
        assert repo == tmp_path / "repo"
        return settings

    monkeypatch.setattr("mimir_cultivate.worklink.orchestrator._git_credential_settings", capture)
    result, launched, verified_tokens, commands = _run_factory_preflight_case(
        tmp_path, monkeypatch, credentials=credentials
    )

    assert result.reason == "launch reached"
    assert verified_tokens == [selected]
    assert len(launched) == 1
    assert launched[0].factory_credential_settings == (*settings, ("user.name", "Factory Author"),
                                                     ("user.email", "factory@example.com"))
    assert "GH_TOKEN" not in launched[0].env
    assert "GITHUB_TOKEN" not in launched[0].env
    assert json.loads(launched[0].env["MIMIR_WORK_ITEM_JSON"]) == {
        "run_id": "chainlink-700",
        "title": "epic",
        "body": "build",
    }
    assert not any(key.startswith("GIT_") for key in launched[0].env)
    assert launched[0].branch == "feature/chainlink-700"
    assert launched[0].local_checkout == tmp_path / "factory-checkout"
    checkout_configs = [
        command
        for command in commands
        if command[:4] == ["git", "-C", str(tmp_path / "factory-checkout"), "config"]
    ]
    assert checkout_configs == [
        ["git", "-C", str(tmp_path / "factory-checkout"), "config", "--get", "user.name"],
        ["git", "-C", str(tmp_path / "factory-checkout"), "config", "--get", "user.email"],
    ]


def test_factory_dispatched_environment_sets_real_commit_author_and_committer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    result, launched, _, _ = _run_factory_preflight_case(
        tmp_path, monkeypatch, credentials={"GITHUB_TOKEN": "github-token"}
    )
    checkout = tmp_path / "factory-checkout"
    subprocess.run(["git", "-C", str(checkout), "init", "-q"], check=True)
    (checkout / "change.txt").write_text("factory change\n", encoding="utf-8")
    from mimir_cultivate.worklink.daemon_sessions import session_environment
    worker_home = tmp_path / "worker-home"
    worker_home.mkdir()
    child_env = session_environment(dict(launched[0].env), home=worker_home,
        git_settings=launched[0].factory_credential_settings, credentials={})
    subprocess.run(["git", "-C", str(checkout), "add", "change.txt"], check=True, env=child_env)
    subprocess.run(
        ["git", "-C", str(checkout), "commit", "-q", "-m", "factory commit"],
        check=True,
        env=child_env,
    )

    identity = subprocess.run(
        ["git", "-C", str(checkout), "show", "-s", "--format=%an <%ae>%n%cn <%ce>", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
        env=child_env,
    ).stdout.strip()
    assert result.reason == "launch reached"
    assert identity == "Factory Author <factory@example.com>\nFactory Author <factory@example.com>"
    for key in ("user.name", "user.email"):
        local = subprocess.run(
            ["git", "-C", str(checkout), "config", "--local", "--get", key],
            capture_output=True,
            text=True,
            check=False,
        )
        assert local.returncode == 1


@pytest.mark.parametrize(
    ("identity_results", "missing"),
    [
        (
            {"user.name": cp([], 1), "user.email": cp([], stdout="factory@example.com\n")},
            "user.name",
        ),
        (
            {"user.name": cp([], stdout="Factory Author\n"), "user.email": cp([], 1)},
            "user.email",
        ),
        ({"user.name": cp([], 1), "user.email": cp([], 1)}, "user.name, user.email"),
    ],
)
def test_missing_checkout_git_identity_prevents_factory_launch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    identity_results: dict[str, subprocess.CompletedProcess[str]],
    missing: str,
) -> None:
    result, launched, verified_tokens, commands = _run_factory_preflight_case(
        tmp_path,
        monkeypatch,
        identity_results=identity_results,
        credentials={"GITHUB_TOKEN": "unused-token"},
    )

    assert result.reason is not None
    assert f"missing {missing}" in result.reason
    assert launched == []
    assert verified_tokens == []
    identity_commands = [command for command in commands if command[-1:] in [["user.name"], ["user.email"]]]
    assert identity_commands == [
        ["git", "-C", str(tmp_path / "factory-checkout"), "config", "--get", "user.name"],
        ["git", "-C", str(tmp_path / "factory-checkout"), "config", "--get", "user.email"],
    ]


def test_missing_factory_github_credential_prevents_launch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    result, launched, verified_tokens, _ = _run_factory_preflight_case(tmp_path, monkeypatch)

    assert result.reason == "factory publication requires GITHUB_TOKEN"
    assert launched == []
    assert verified_tokens == []


def test_missing_factory_publishing_identity_prevents_launch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    result, launched, verified_tokens, _ = _run_factory_preflight_case(
        tmp_path,
        monkeypatch,
        credentials={"GITHUB_TOKEN": "unused-token"},
        publishing_identity=" ",
    )

    assert result.reason == "invalid MIMIR_FACTORY_PUBLISHING_IDENTITY"
    assert launched == []
    assert verified_tokens == []


def test_blank_factory_publishing_identity_override_prevents_launch_without_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    result, launched, verified_tokens, _ = _run_factory_preflight_case(
        tmp_path,
        monkeypatch,
        credentials={"GITHUB_TOKEN": "unused-token"},
        publishing_identity="file-owner",
        publishing_identity_override=" ",
    )

    assert result.reason == "invalid MIMIR_FACTORY_PUBLISHING_IDENTITY"
    assert launched == []
    assert verified_tokens == []


def test_factory_identity_override_mismatch_refuses_with_selected_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def mismatch(_token: str, declared: str) -> str:
        raise GitHubIdentityVerificationError(
            f"github identity mismatch: authenticated as token-owner, declared as {declared}",
            declared_login=declared,
            authenticated_login="token-owner",
        )

    result, launched, _, _ = _run_factory_preflight_case(
        tmp_path,
        monkeypatch,
        credentials={"GITHUB_TOKEN": "secret-token"},
        publishing_identity="file-owner",
        publishing_identity_override="deployment-owner",
        verify=mismatch,
    )

    assert result.reason == (
        "github identity mismatch: authenticated as token-owner, declared as deployment-owner; "
        "selected identity deployment-owner from environment variable "
        "MIMIR_FACTORY_PUBLISHING_IDENTITY"
    )
    assert launched == []
    assert "secret-token" not in result.reason


def test_factory_identity_cache_mismatch_preserves_diagnosis_and_adds_selected_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def cache_mismatch(_token: str, declared: str) -> str:
        raise GitHubIdentityVerificationError(
            "github identity verification cache does not match active credential",
            declared_login=declared,
            authenticated_login="cached-owner",
        )

    result, launched, _, _ = _run_factory_preflight_case(
        tmp_path,
        monkeypatch,
        credentials={"GITHUB_TOKEN": "secret-token"},
        publishing_identity="file-owner",
        publishing_identity_override="deployment-owner",
        verify=cache_mismatch,
    )

    assert result.reason == (
        "github identity verification cache does not match active credential; "
        "selected identity deployment-owner from environment variable "
        "MIMIR_FACTORY_PUBLISHING_IDENTITY"
    )
    assert launched == []
    assert "cached-owner" not in result.reason
    assert "secret-token" not in result.reason


def test_conflicting_factory_tokens_refuse_dispatch_before_any_verification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two different credentials are an operator ambiguity, not a precedence question.

    Nothing is verified: preferring one silently is how publication proceeds under
    the wrong identity, which is what `publishing_identity` exists to catch.
    """
    result, launched, verified_tokens, _ = _run_factory_preflight_case(
        tmp_path,
        monkeypatch,
        credentials={"GH_TOKEN": "gh-secret", "GITHUB_TOKEN": "github-secret"},
    )

    assert result.reason is not None
    assert "GH_TOKEN" in result.reason
    assert "GITHUB_TOKEN" in result.reason
    assert launched == []
    assert verified_tokens == []
    assert "gh-secret" not in result.reason
    assert "github-secret" not in result.reason


@pytest.mark.parametrize(
    ("description", "expected_base"),
    [
        pytest.param("build", "main", id="configured-default"),
        pytest.param(
            "build\n\nWorklink notes:\n- Target branch: feature/acp",
            "feature/acp",
            id="declared-target",
        ),
    ],
)
def test_factory_new_run_uses_resolved_base_for_single_checkout_placement(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    description: str,
    expected_base: str,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    # Placement uses a synthetic checkout owned by the test process.
    monkeypatch.setattr(
        orchestrator, "get_identities", lambda: SimpleNamespace(worklink_gid=os.getgid())
    )
    _configure_opencode_oauth(tmp_path, monkeypatch)
    repo = tmp_path / "repo"
    repo.mkdir()
    epic = json.dumps(
        {
            "id": 700,
            "title": "epic",
            "description": description,
            "labels": ["worklink", "worklink:epic", "worklink:ready"],
            "comments": [],
        }
    )
    placement_calls: list[tuple[Path, dict[str, object]]] = []
    preflight_events: list[str] = []
    worklink_events: list[tuple[str, dict[str, object]]] = []
    claim = ClaimRecord(700, 1, "agent", datetime.now(UTC))
    lease = CheckoutLease(
        issue_id=700,
        attempt=1,
        repo=repo,
        path=tmp_path / "factory-checkout",
        branch="issue/700-a1",
        base_ref=expected_base,
        local_base=f"origin/{expected_base}",
        isolated_checkout=True,
    )
    declaration = repo / ".factory.json"
    declaration.write_text(
        json.dumps({"bootstrap": "uv sync", "resolve": 'printf %s "$MIMIR_WORK_ITEM_JSON"', "verify": "true"}),
        encoding="utf-8",
    )
    declaration_before = declaration.read_bytes()
    lease.path.mkdir()
    sandbox_declaration = lease.path / ".factory.json"
    sandbox_declaration.write_text(
        json.dumps({"bootstrap": "sandbox-specific-bootstrap"}), encoding="utf-8"
    )
    sandbox_declaration_before = sandbox_declaration.read_bytes()

    def runner(args: Sequence[str] | str, **_: object) -> subprocess.CompletedProcess[str]:
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "700"]:
            return cp(args, stdout=epic)
        if isinstance(args, list) and args[:4] == ["git", "-C", str(repo), "config"]:
            return cp(args, stdout="git@github.com:owner/repo.git\n")
        if args == ["git", "-C", str(lease.path), "config", "--get", "user.name"]:
            return cp(args, stdout="Factory Author\n")
        if args == ["git", "-C", str(lease.path), "config", "--get", "user.email"]:
            return cp(args, stdout="factory@example.com\n")
        return cp(args)

    def place(checkout_repo: Path, **kwargs: object) -> CheckoutLease:
        preflight_events.append("checkout")
        placement_calls.append((checkout_repo, kwargs))
        return lease

    async def stop_after_placement(self: object, spec: WorkSpec) -> LaunchHandle:
        preflight_events.append("launch")
        assert spec.branch == "feature/chainlink-700"
        assert spec.local_checkout == lease.path
        assert spec.session_request.kind == "epic" and spec.local_argv is None
        assert spec.env == {
            "MIMIR_WORK_ITEM_JSON": json.dumps(
                {"body": description, "run_id": "chainlink-700", "title": "epic"},
                ensure_ascii=False,
                separators=(",", ":"),
                sort_keys=True,
            ),
        }
        raise RuntimeError("stop after placement")

    original_read_git_identity = orchestrator._read_checkout_git_identity
    original_read_publishing_identity = orchestrator._read_factory_publishing_identity
    original_resolve_credential = orchestrator._resolve_factory_github_credential

    def read_git_identity(checkout: Path, command_runner: object) -> tuple[str, str]:
        preflight_events.append("git-identity")
        return original_read_git_identity(checkout, command_runner)

    def read_publishing_identity(checkout_repo: Path, environ=None) -> tuple[str, str]:
        preflight_events.append("publishing-identity")
        return original_read_publishing_identity(checkout_repo, os.environ if environ is None else environ)

    def resolve_credential(environ: object) -> tuple[str, dict[str, str]]:
        preflight_events.append("credential")
        return original_resolve_credential(environ)

    class VerifiedClient:
        def __init__(self, *, token: str) -> None:
            assert token == "selected-token"

        def verify_identity(self, declared: str) -> str:
            preflight_events.append("verify")
            assert declared == "factory-owner"
            return declared

    monkeypatch.delenv("GH_TOKEN", raising=False)
    monkeypatch.setenv("GITHUB_TOKEN", " selected-token ")
    monkeypatch.setenv("MIMIR_FACTORY_PUBLISHING_IDENTITY", "factory-owner")
    from mimir_cultivate.worklink import daemon_health
    from mimir_cultivate.worklink.compute import OpenCodeDaemonComputeBackend
    monkeypatch.setattr(daemon_health, "daemon_health", lambda env: {"ok": True})
    def initialize(self, run_id, **kwargs):
        pytest.fail("controller must not initialize the driver's run")
    monkeypatch.setattr(FeatureFactoryBackend, "initialize", initialize)
    monkeypatch.setattr(FeatureFactoryBackend, "admit", lambda self: Path(self.entrypoint))
    monkeypatch.setattr(
        orchestrator.ChainlinkClaims,
        "claim_issue",
        lambda self, *args, **kwargs: ClaimResult(True, claim),
    )
    monkeypatch.setattr(
        orchestrator.ChainlinkClaims, "transition_issue", lambda *args, **kwargs: None
    )
    monkeypatch.setattr(
        orchestrator.ChainlinkClaims, "release_issue", lambda *args, **kwargs: True
    )
    monkeypatch.setattr(orchestrator, "_create_backend_checkout", place)
    monkeypatch.setattr(orchestrator, "_read_checkout_git_identity", read_git_identity)
    monkeypatch.setattr(orchestrator, "_read_factory_publishing_identity", read_publishing_identity)
    monkeypatch.setattr(orchestrator, "_resolve_factory_github_credential", resolve_credential)
    monkeypatch.setattr(orchestrator, "GitHubForgeClient", VerifiedClient)
    monkeypatch.setattr(
        OpenCodeDaemonComputeBackend, "launch", stop_after_placement
    )
    monkeypatch.setattr(
        orchestrator,
        "_log_event",
        lambda name, **fields: worklink_events.append((name, fields)),
    )

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, agent_id="agent").run_epic(700)
    )

    assert result.status == "failed"
    assert result.reason == "stop after placement"
    assert len(placement_calls) == 1
    checkout_repo, kwargs = placement_calls[0]
    assert checkout_repo == repo
    assert kwargs["issue_id"] == 700
    assert kwargs["attempt"] == 1
    assert kwargs["base"] == expected_base
    assert isinstance(kwargs["backend"], FeatureFactoryBackend)
    assert preflight_events == [
        "checkout",
        "git-identity",
        "publishing-identity",
        "credential",
        "verify",
        "launch",
    ]
    assert worklink_events[-1] == (
        "worklink_transition",
        {
            "issue_id": 700,
            "attempt": 1,
            "status": "failed",
            "review_ready": False,
            "pr_url": None,
            "reason": "stop after placement",
        },
    )
    assert declaration.read_bytes() == declaration_before
    assert sandbox_declaration.read_bytes() == sandbox_declaration_before


@pytest.mark.parametrize("release_confirmed", [False, True])
@pytest.mark.parametrize("claim_confirmed", [False, True])
def test_factory_identity_preflight_is_not_repeated_for_retained_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, release_confirmed: bool,
    claim_confirmed: bool,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    repo = tmp_path / "repo"
    repo.mkdir()
    epic = json.dumps(
        {
            "id": 700,
            "title": "epic",
            "description": "build",
            "labels": ["worklink", "worklink:epic", "worklink:ready"],
            "comments": [],
        }
    )

    def runner(args: Sequence[str] | str, **_: object) -> subprocess.CompletedProcess[str]:
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "700"]:
            return cp(args, stdout=epic)
        if isinstance(args, list) and args[:4] == ["git", "-C", str(repo), "config"]:
            return cp(args, stdout="git@github.com:owner/repo.git\n")
        if isinstance(args, list) and args[-2:] == ["rev-parse", "--show-toplevel"]:
            return cp(args, stdout=f"{tmp_path / 'sandbox'}\n")
        if isinstance(args, list) and args[-2:] == ["rev-parse", "--absolute-git-dir"]:
            return cp(args, stdout=f"{tmp_path / 'sandbox' / '.git'}\n")
        if isinstance(args, list) and args[-3:] == ["config", "--get", "remote.origin.url"]:
            return cp(args, stdout="git@github.com:owner/repo.git\n")
        if isinstance(args, list) and args[-2:] == ["branch", "--show-current"]:
            return cp(args, stdout="epic/700\n")
        if isinstance(args, list) and "rev-parse" in args:
            return cp(args, stdout="a" * 40 + "\n")
        return cp(args)

    claim = ClaimRecord(700, 1, "agent", datetime.now(UTC))
    retained = FactoryRunRecord(
        run_id="700",
        issue_id=700,
        attempt=1,
        repository="owner/repo",
        base_ref="main",
        branch="epic/700",
        launcher="/opt/factory/bin/factory.js",
        sandbox=str(tmp_path / "sandbox"),
        session="session-1",
        handle=None,
        status=None,
        observed_at=None,
        controller_phase="running",
    )
    (tmp_path / "sandbox").mkdir()
    save_factory_record(tmp_path, retained)

    expected = orchestrator.WorklinkRunResult(
        700, 1, "completed", checkout=Path(retained.sandbox), branch=retained.branch,
        pr_url="https://github.com/owner/repo/pull/7", reason="recovered completion",
    )
    transitions: list[dict[str, object]] = []
    clears: list[int] = []
    signals: list[Path] = []
    (tmp_path / "worklink.yaml").write_text(
        "defaults:\n  allow_autonomous_local_subprocess: true\n", encoding="utf-8"
    )

    record_path = tmp_path / "state" / "worklink" / "factory-runs" / "700.json"
    original_bytes = record_path.read_bytes()

    async def recover(self: object, **kwargs: object) -> object:
        assert claim_confirmed
        refreshed = kwargs["retained"]
        assert refreshed == replace(retained, status=live, observed_at=refreshed.observed_at)
        assert record_path.read_bytes() == original_bytes
        assert refreshed.status == live
        kwargs["claims"].transition_issue(700, status="completed", review_ready=True)
        return expected

    def unexpected(*args: object, **kwargs: object) -> object:
        raise AssertionError("new-run identity preflight reached during recovery")

    monkeypatch.setattr(FeatureFactoryBackend, "admit", lambda self: Path(retained.launcher))
    live = _factory_lifecycle_status(
        tmp_path / "sandbox", status="completed",
    )
    monkeypatch.setattr(FeatureFactoryBackend, "status", lambda self, *args, **kwargs: live)

    def claim_issue(self: object, *args: object, **kwargs: object) -> ClaimResult:
        kwargs["before_claim"]()
        assert record_path.read_bytes() == original_bytes
        return ClaimResult(True, claim) if claim_confirmed else ClaimResult(False, reason="locked")

    monkeypatch.setattr(orchestrator.ChainlinkClaims, "claim_issue", claim_issue)
    monkeypatch.setattr(
        orchestrator.ChainlinkClaims, "release_issue", lambda *args, **kwargs: release_confirmed
    )
    monkeypatch.setattr(
        orchestrator.ChainlinkClaims, "transition_issue",
        lambda *args, **kwargs: transitions.append(kwargs),
    )
    monkeypatch.setattr(
        orchestrator, "clear_run_state", lambda home, issue_id: clears.append(issue_id)
    )
    monkeypatch.setattr(
        orchestrator, "_trigger_ready_scan_after_release", lambda home: signals.append(home)
    )
    monkeypatch.setattr(WorklinkRunner, "_recover_factory_070", recover)
    monkeypatch.setattr(orchestrator, "_read_checkout_git_identity", unexpected)
    monkeypatch.setattr(orchestrator, "_read_factory_publishing_identity", unexpected)
    monkeypatch.setattr(orchestrator, "_resolve_factory_github_credential", unexpected)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, agent_id="agent").run_epic(
            700, autonomous=True
        )
    )

    if not claim_confirmed:
        assert result.reason == "locked"
        assert record_path.read_bytes() == original_bytes
        assert transitions == clears == signals == []
        return
    assert result == (expected if release_confirmed else replace(
        expected, status="failed",
        reason="recovered completion; terminal recovery incomplete: Chainlink lock release failed",
    ))
    assert transitions == [{"status": "completed", "review_ready": True}]
    assert clears == ([700] if release_confirmed else [])
    assert signals == ([tmp_path] if release_confirmed else [])


@pytest.mark.parametrize("refusal", [
    "live_driver", "unverified_driver", "unreadable", "runtime_error", "os_error",
    "foreign_fresh", "foreign_stale", "run_id", "sandbox_path", "branch", "snapshot",
    "nonresumable_status", "probe_runtime_error", "probe_os_error",
])
def test_retained_running_factory_precondition_does_not_consume_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, refusal: str,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.dispatch_failures import (
        dispatch_failure_state_dir,
        load_failure_state,
        pending_failure_alerts,
    )

    repo = tmp_path / "repo"
    repo.mkdir()
    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    (sandbox / ".git").mkdir()
    epic = json.dumps({
        "id": 700,
        "title": "epic",
        "description": "build",
        "labels": ["worklink", "worklink:epic", "worklink:ready"],
        "comments": [],
    })
    retained = _factory_lifecycle_record(
        sandbox, LaunchHandle("local_subprocess", "999999999", 1)
    ).observed(
        _factory_lifecycle_status(sandbox, status="running"),
        datetime.now(UTC).isoformat(),
    )
    save_factory_record(tmp_path, retained)

    def runner(args: Sequence[str] | str, **_: object) -> subprocess.CompletedProcess[str]:
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "700"]:
            return cp(args, stdout=epic)
        if isinstance(args, list) and args[:4] == ["git", "-C", str(repo), "config"]:
            return cp(args, stdout="git@github.com:owner/repo.git\n")
        if isinstance(args, list) and args[:3] == ["git", "-C", str(sandbox)]:
            if refusal in {"probe_runtime_error", "probe_os_error"}:
                error = RuntimeError if refusal == "probe_runtime_error" else OSError
                raise error("checkout probe unavailable")
            operation = args[3:]
            if operation == ["rev-parse", "--show-toplevel"]:
                return cp(args, stdout=f"{sandbox}\n")
            if operation == ["rev-parse", "--absolute-git-dir"]:
                return cp(args, stdout=f"{sandbox / '.git'}\n")
            if operation == ["config", "--get", "remote.origin.url"]:
                return cp(args, stdout="git@github.com:owner/repo.git\n")
            if operation == ["branch", "--show-current"]:
                return cp(args, stdout=f"{retained.branch}\n")
            if operation in (["rev-parse", "--verify", "main"], ["rev-parse", "HEAD"]):
                return cp(args, stdout="a" * 40 + "\n")
        return cp(args)

    allocations = 0
    transitions: list[dict[str, object]] = []

    def claim_issue(self: ChainlinkClaims, *args: object, **kwargs: object) -> ClaimResult:
        nonlocal allocations
        kwargs["before_claim"]()
        allocations += 1
        return ClaimResult(
            True,
            ClaimRecord(700, allocations + 1, "agent", datetime.now(UTC)),
        )

    retained = replace(retained, controller_error="retained diagnostic: do not erase")
    save_factory_record(tmp_path, retained)
    record_path = tmp_path / "state" / "worklink" / "factory-runs" / "700.json"
    original_bytes = record_path.read_bytes()
    saves = []
    real_save = orchestrator.save_factory_record

    def save_spy(*args):
        saves.append(args)
        return real_save(*args)

    monkeypatch.setattr(orchestrator, "save_factory_record", save_spy)
    monkeypatch.setattr(FeatureFactoryBackend, "admit", lambda self: Path(retained.launcher))

    def live_status(self: object, *args: object, **kwargs: object) -> Any:
        errors = {"unreadable": FactoryContractError, "runtime_error": RuntimeError, "os_error": OSError}
        if refusal in errors:
            raise errors[refusal]("factory status unavailable")
        live = _factory_lifecycle_status(
            sandbox,
            status=(
                "failed" if refusal == "nonresumable_status" else
                "running" if refusal in {"live_driver", "unverified_driver"} else "needs-human"
            ),
            park_snapshot=None if refusal == "snapshot" else str(sandbox / ".factory" / ".parked" / "700"),
        )
        if refusal.startswith("foreign_"):
            live = replace(live, lock=refusal.split("_")[1], lock_session="session-foreign")
        if refusal in {"run_id", "sandbox_path", "branch"}:
            live = replace(live, **{refusal: "701" if refusal == "run_id" else str(sandbox / "other") if refusal == "sandbox_path" else "epic/other"})
        return live

    monkeypatch.setattr(FeatureFactoryBackend, "status", live_status)
    monkeypatch.setattr(orchestrator, "factory_process_is_alive", lambda record: refusal == "live_driver")
    monkeypatch.setattr(orchestrator, "factory_process_is_verified_dead", lambda record: refusal != "unverified_driver")
    monkeypatch.setattr(
        WorklinkConfig,
        "load",
        lambda *_: WorklinkConfig(
            defaults=WorklinkDefaults(allow_autonomous_local_subprocess=True)
        ),
    )
    monkeypatch.setattr(orchestrator.ChainlinkClaims, "claim_issue", claim_issue)
    monkeypatch.setattr(
        orchestrator.ChainlinkClaims,
        "transition_issue",
        lambda self, *args, **kwargs: transitions.append(kwargs),
    )

    results = [
        asyncio.run(
            WorklinkRunner(
                home=tmp_path, repo=repo, runner=runner, agent_id="agent"
            ).run_epic(700, autonomous=True)
        )
        for _ in range(3)
    ]

    reason = {
        "live_driver": "factory recovery refuses a live retained process",
        "unverified_driver": "factory recovery cannot verify the retained process is dead",
        "unreadable": "factory status is unavailable: factory status unavailable",
        "runtime_error": "factory status is unavailable: factory status unavailable",
        "os_error": "factory status is unavailable: factory status unavailable",
        "foreign_fresh": "factory recovery lock owner changed",
        "foreign_stale": "factory recovery lock owner changed",
        "run_id": "factory status run id mismatch",
        "sandbox_path": "factory status sandbox mismatch",
        "branch": "factory status branch mismatch",
        "snapshot": "legacy factory host requires operator parking and fresh daemon recovery",
        "nonresumable_status": "factory recovery status is not resumable",
        "probe_runtime_error": "checkout probe unavailable",
        "probe_os_error": "checkout probe unavailable",
    }[refusal]
    assert allocations == 0
    assert [result.status for result in results] == ["blocked"] * 3
    assert all(result.reason is not None and reason in result.reason for result in results)
    if refusal.startswith("probe_"):
        assert all("factory status is unavailable" not in result.reason for result in results)
    assert len(transitions) == 3
    assert all(reason in str(transition["reason"]) for transition in transitions)
    incident = load_failure_state(dispatch_failure_state_dir(tmp_path))["issues"]["700"]
    assert incident["active"] is False
    assert incident["attempt_consumed"] is False
    assert reason in incident["terminal_error"]
    assert pending_failure_alerts(dispatch_failure_state_dir(tmp_path)) == (set(), [])
    assert saves == []
    assert record_path.read_bytes() == original_bytes
    assert load_factory_record(tmp_path, "700") == retained


def test_post_work_factory_failure_consumes_attempt(tmp_path: Path) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.dispatch_failures import dispatch_failure_state_dir, load_failure_state

    checkout = tmp_path / "checkout"
    checkout.mkdir()
    orchestrator._record_run_failure(
        home=tmp_path,
        issue_id=700,
        attempt=2,
        error="backend failed after checkout creation",
        exit_status=1,
        autonomous=True,
        work_path=str(checkout),
        work_started=True,
    )

    incident = load_failure_state(dispatch_failure_state_dir(tmp_path))["issues"]["700"]
    assert incident["active"] is True
    assert incident["attempt_consumed"] is True
    assert incident["work_path"] == str(checkout)


@pytest.mark.parametrize(
    "refusal",
    [
        "issue",
        "run",
        "repository",
        "controller_repository",
        "ownership_boundary",
        "sandbox",
        "sandbox_secondary_read",
        "launcher",
        "base",
        "session",
        "checkout_root",
        "checkout_root_command",
        "checkout_root_unavailable",
        "checkout_isolation",
        "checkout_git_dir_command",
        "checkout_git_dir_unavailable",
        "checkout_repository",
        "checkout_repository_command",
        "checkout_branch",
        "checkout_branch_command",
        "checkout_base",
        "checkout_base_command",
        "checkout_head",
        "checkout_head_command",
    ],
)
def test_unbindable_factory_record_blocks_before_claim_and_is_preserved(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, refusal: str
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    _configure_opencode_oauth(tmp_path, monkeypatch)
    repo = tmp_path / "repo"
    repo.mkdir()
    old_sandbox = tmp_path / "factory-checkout-1"
    old_sandbox.mkdir()
    (old_sandbox / ".git").mkdir()
    fresh_sandbox = tmp_path / "factory-checkout-2"
    fresh_sandbox.mkdir()
    epic = json.dumps(
        {
            "id": 700,
            "title": "epic",
            "description": "build",
            "labels": ["worklink", "worklink:epic", "worklink:ready"],
            "comments": [],
        }
    )
    retained = FactoryRunRecord(
        run_id="700",
        issue_id=700,
        attempt=1,
        repository="owner/repo",
        base_ref="main",
        branch="issue/700-a1",
        launcher="/opt/factory/bin/factory.js",
        sandbox=str(old_sandbox),
        session="session-1",
        handle=LaunchHandle("local_subprocess", "999999999", 1),
        status=None,
        observed_at=None,
        controller_phase="failed",
        controller_error="factory status missing field: branch",
        transcript=str(tmp_path / "factory-transcript.json"),
    )
    if refusal == "issue":
        retained = replace(retained, issue_id=701, run_id="701", branch="issue/701-a1")
    elif refusal == "repository":
        retained = replace(retained, repository="other/repo")
    elif refusal in {"sandbox", "sandbox_secondary_read"}:
        (old_sandbox / ".git").rmdir()
        old_sandbox.rmdir()
    elif refusal == "launcher":
        retained = replace(retained, launcher="/opt/old/factory.js")
    elif refusal == "base":
        retained = replace(retained, base_ref="develop")
    elif refusal == "session":
        retained = replace(retained, session=None)
    save_factory_record(tmp_path, retained)
    claim = ClaimRecord(700, 2, "agent", datetime.now(UTC), budget_attempt=2)
    lease = CheckoutLease(
        issue_id=700,
        attempt=2,
        repo=repo,
        path=fresh_sandbox,
        branch="issue/700-a2",
        base_ref="main",
        local_base="origin/main",
        isolated_checkout=True,
    )
    transitions: list[dict[str, object]] = []
    claimed_after_archive: list[bool] = []
    archive_events: list[tuple[str, dict[str, object]]] = []
    remote_reads = 0
    issue_reads = 0

    def runner(args: Sequence[str] | str, **_: object) -> subprocess.CompletedProcess[str]:
        nonlocal issue_reads, remote_reads
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "700"]:
            issue_reads += 1
            if refusal == "sandbox_secondary_read" and issue_reads > 2:
                raise RuntimeError("secondary retained issue read failed")
            return cp(args, stdout=epic)
        if isinstance(args, list) and args[:4] == ["git", "-C", str(repo), "config"]:
            remote_reads += 1
            if refusal == "controller_repository" and remote_reads > 1:
                return cp(args, stdout="git@github.com:other/repo.git\n")
            return cp(args, stdout="git@github.com:owner/repo.git\n")
        if isinstance(args, list) and args[:3] == ["git", "-C", str(old_sandbox)]:
            operation = args[3:]
            if operation == ["rev-parse", "--show-toplevel"]:
                if refusal == "checkout_root_command":
                    return cp(args, returncode=1, stderr="cannot inspect root")
                top = repo if refusal == "checkout_root" else old_sandbox
                return cp(args, stdout=f"{top}\n")
            if operation == ["rev-parse", "--absolute-git-dir"]:
                if refusal == "checkout_git_dir_command":
                    return cp(args, returncode=1, stderr="cannot inspect git dir")
                git_dir = (
                    tmp_path / "outside.git"
                    if refusal == "checkout_isolation"
                    else old_sandbox / ".git"
                )
                return cp(args, stdout=f"{git_dir}\n")
            if operation == ["config", "--get", "remote.origin.url"]:
                if refusal == "checkout_repository_command":
                    return cp(args, returncode=1, stderr="cannot inspect remote")
                remote = "other/repo" if refusal == "checkout_repository" else "owner/repo"
                return cp(args, stdout=f"git@github.com:{remote}.git\n")
            if operation == ["branch", "--show-current"]:
                if refusal == "checkout_branch_command":
                    return cp(args, returncode=1, stderr="cannot inspect branch")
                branch = "other-branch" if refusal == "checkout_branch" else retained.branch
                return cp(args, stdout=f"{branch}\n")
            if operation == ["rev-parse", "--verify", retained.base_ref]:
                if refusal == "checkout_base_command":
                    return cp(args, returncode=1, stderr="cannot inspect base")
                value = "invalid" if refusal == "checkout_base" else "a" * 40
                return cp(args, stdout=f"{value}\n")
            if operation == ["rev-parse", "HEAD"]:
                if refusal == "checkout_head_command":
                    return cp(args, returncode=1, stderr="cannot inspect HEAD")
                value = "invalid" if refusal == "checkout_head" else "b" * 40
                return cp(args, stdout=f"{value}\n")
        return cp(args)

    async def launch(self: object, spec: WorkSpec) -> LaunchHandle:
        root = fresh_sandbox / ".factory-sandboxes"
        sandbox = fresh_sandbox / ".factory-sandboxes" / "chainlink-700"
        assert root.is_dir()
        assert root.stat().st_mode & 0o777 == 0o700
        assert not sandbox.exists()
        assert not sandbox.is_symlink()
        assert spec.local_argv is not None
        assert spec.local_argv[-1].split()[-1] == "chainlink-700"
        assert json.loads(spec.env["MIMIR_WORK_ITEM_JSON"])["run_id"] == "chainlink-700"
        return LaunchHandle("local_subprocess", "123", 456)

    async def supervise(self: object, **kwargs: object) -> object:
        current = kwargs["factory_record"]
        assert isinstance(current, FactoryRunRecord)
        assert current.attempt == 2
        assert current.run_id == "chainlink-700"
        assert current.sandbox == str(
            fresh_sandbox / ".factory-sandboxes" / "chainlink-700"
        )
        assert current.branch == "feature/chainlink-700"
        return orchestrator.WorklinkRunResult(700, 2, "needs-human")

    def recover(*args: object, **kwargs: object) -> object:
        raise AssertionError("sessionless record routed to recovery")

    class VerifiedClient:
        def __init__(self, *, token: str) -> None:
            pass

        def verify_identity(self, expected: str) -> None:
            pass

    monkeypatch.setattr(
        FeatureFactoryBackend, "admit", lambda self: Path("/opt/factory/bin/factory.js")
    )
    monkeypatch.setattr(
        WorklinkConfig,
        "load",
        lambda *_: WorklinkConfig(
            defaults=WorklinkDefaults(allow_autonomous_local_subprocess=True)
        ),
    )
    if refusal == "issue":
        monkeypatch.setattr(
            orchestrator,
            "load_factory_records_for_issue",
            lambda home, issue_id: [retained],
        )
    if refusal == "run":
        monkeypatch.setattr(
            orchestrator, "factory_record_run_ids", lambda issue_id: ("other", "ids")
        )
    if refusal == "ownership_boundary":
        import mimir_cultivate.worklink.worker_client as worker_client

        monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(tmp_path))
        monkeypatch.setattr(worker_client, "factory_checkout_for_path", lambda path: None)
    if refusal in {"checkout_root_unavailable", "checkout_git_dir_unavailable"}:
        real_resolve = Path.resolve

        def unavailable_resolve(
            path: Path, strict: bool = False,
        ) -> Path:
            unavailable = (
                old_sandbox
                if refusal == "checkout_root_unavailable"
                else old_sandbox / ".git"
            )
            if path == unavailable:
                raise OSError("path resolution unavailable")
            return real_resolve(path, strict=strict)

        monkeypatch.setattr(Path, "resolve", unavailable_resolve)

    def claim_issue(self: object, *args: object, **kwargs: object) -> ClaimResult:
        kwargs["before_claim"]()
        claimed_after_archive.append(load_factory_record(tmp_path, "700") is None)
        return ClaimResult(True, claim)

    monkeypatch.setattr(orchestrator.ChainlinkClaims, "claim_issue", claim_issue)
    monkeypatch.setattr(
        orchestrator.ChainlinkClaims, "release_issue", lambda *args, **kwargs: None
    )
    monkeypatch.setattr(
        orchestrator.ChainlinkClaims,
        "transition_issue",
        lambda self, *args, **kwargs: transitions.append(kwargs),
    )
    monkeypatch.setattr(orchestrator, "_create_backend_checkout", lambda *args, **kwargs: lease)
    monkeypatch.setattr(
        orchestrator, "_read_checkout_git_identity", lambda *args: ("Factory", "factory@test")
    )
    monkeypatch.setattr(
        orchestrator, "_read_factory_publishing_identity", lambda *args: ("owner", "test")
    )
    monkeypatch.setattr(
        orchestrator,
        "_resolve_factory_github_credential",
        lambda *args: ("token", {"GH_TOKEN": "token", "GITHUB_TOKEN": "token"}),
    )
    monkeypatch.setattr(orchestrator, "GitHubForgeClient", VerifiedClient)
    monkeypatch.setattr(
        orchestrator,
        "_log_durable_event",
        lambda event, **payload: archive_events.append((event, payload)),
    )
    monkeypatch.setattr(orchestrator.LocalSubprocessComputeBackend, "launch", launch)
    monkeypatch.setattr(WorklinkRunner, "_supervise_factory_070", supervise)
    monkeypatch.setattr(WorklinkRunner, "_recover_factory_070", recover)
    monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *_: runner)

    if refusal == "sandbox_secondary_read":
        with pytest.raises(RuntimeError, match="secondary retained issue read failed"):
            run_worklink_epic(
                home=tmp_path, repo=repo, issue_id=700, autonomous=True
            )
        result = None
    else:
        result = run_worklink_epic(
            home=tmp_path,
            repo=repo,
            issue_id=700,
            autonomous=True,
        )

    if result is not None:
        assert result.status == "blocked"
        assert result.checkout == old_sandbox
    assert claimed_after_archive == []
    if refusal == "sandbox_secondary_read":
        assert transitions == []
    else:
        assert len(transitions) == 1
        assert transitions[0]["status"] == "blocked"
        assert str(old_sandbox) in str(transitions[0]["reason"])
    assert load_factory_record(tmp_path, retained.run_id) == retained
    assert load_factory_record(tmp_path, "chainlink-700") is None
    archives = list(
        (tmp_path / "state" / "worklink" / "factory-runs" / "archive").glob("*.json")
    )
    assert archives == []
    expected_reasons = {
        "issue": "retained factory issue identity does not match recovery request",
        "run": "retained factory issue identity does not match recovery request",
        "repository": "retained factory repository does not match recovery request",
        "controller_repository": "factory recovery controller repository changed",
        "ownership_boundary": "legacy factory checkout has no private ownership-transfer boundary",
        "sandbox": "retained factory sandbox is unavailable",
        "sandbox_secondary_read": "retained factory sandbox is unavailable",
        "launcher": "retained factory launcher does not match recovery request",
        "base": "retained factory base does not match recovery request",
        "session": "retained factory session is missing",
        "checkout_root": "factory checkout root mismatch",
        "checkout_root_command": "cannot inspect root",
        "checkout_root_unavailable": "factory checkout root is unavailable",
        "checkout_isolation": "factory checkout is not isolated",
        "checkout_git_dir_command": "cannot inspect git dir",
        "checkout_git_dir_unavailable": "factory checkout git directory is unavailable",
        "checkout_repository": "factory checkout repository mismatch",
        "checkout_repository_command": "factory checkout repository mismatch",
        "checkout_branch": "factory checkout branch mismatch",
        "checkout_branch_command": "cannot inspect branch",
        "checkout_base": "factory checkout base is invalid",
        "checkout_base_command": "cannot inspect base",
        "checkout_head": "factory checkout HEAD is invalid",
        "checkout_head_command": "cannot inspect HEAD",
    }
    if transitions:
        assert expected_reasons[refusal] in str(transitions[0]["reason"])
    assert archive_events == []
    assert old_sandbox.is_dir() is (
        refusal not in {"sandbox", "sandbox_secondary_read"}
    )
    from mimir_cultivate.worklink.dispatch_failures import dispatch_failure_state_dir, load_failure_state

    incident = load_failure_state(dispatch_failure_state_dir(tmp_path))["issues"]["700"]
    assert incident["active"] is False
    assert incident["attempt_consumed"] is False
    assert incident["attempt"] == 1
    assert incident["run_id"] == retained.run_id
    assert incident["work_path"] == str(old_sandbox)
    assert incident["preserved_ref"] == retained.branch
    assert incident["transcript_path"] == str(tmp_path / "factory-transcript.json")
    assert "secondary retained issue read failed" not in incident["terminal_error"]


def test_factory_launch_preflight_refuses_existing_run_sandbox(tmp_path: Path) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    checkout = tmp_path / "checkout"
    checkout.mkdir()
    root = checkout / ".factory-sandboxes"
    root.mkdir(mode=0o700)
    sandbox = root / "chainlink-700"
    sandbox.mkdir(mode=0o700)
    lease = CheckoutLease(
        issue_id=700,
        attempt=2,
        repo=tmp_path / "repo",
        path=checkout,
        branch="issue/700-a2",
        base_ref="main",
        local_base="origin/main",
        isolated_checkout=True,
    )
    record = FactoryRunRecord(
        run_id="chainlink-700",
        issue_id=700,
        attempt=2,
        repository="owner/repo",
        base_ref="main",
        branch="feature/chainlink-700",
        launcher="/opt/factory/bin/factory.js",
        sandbox=str(sandbox),
        session=None,
        handle=None,
        status=None,
        observed_at=None,
        controller_phase="running",
    )

    with pytest.raises(WorklinkError, match=re.escape(str(sandbox))):
        orchestrator._create_factory_sandbox(record, lease)

    assert sandbox.is_dir()


def test_autonomous_leaf_incident_fence_precedes_issue_reads_and_mutations(
    tmp_path: Path,
) -> None:
    from mimir_cultivate.worklink.dispatch_failures import dispatch_failure_state_dir, record_failure

    record_failure(
        dispatch_failure_state_dir(tmp_path),
        issue_id=441,
        attempt=1,
        exit_status=1,
        error="existing incident",
        log_path="run.log",
    )
    calls: list[object] = []

    def forbidden(*args: object, **kwargs: object) -> subprocess.CompletedProcess[str]:
        calls.append((args, kwargs))
        raise AssertionError("autonomous refusal read or mutated Chainlink")

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=tmp_path / "repo", runner=forbidden).run(
            441, autonomous=True
        )
    )

    assert result.status == "refused"
    assert result.attempt is None
    assert calls == []


def test_autonomous_leaf_refuses_unreadable_retained_record_before_issue_reads(
    tmp_path: Path,
) -> None:
    from mimir_cultivate.worklink.run_state import run_state_path

    retained = run_state_path(tmp_path, 441)
    retained.parent.mkdir(parents=True)
    retained.write_text("not json", encoding="utf-8")
    calls: list[object] = []

    def forbidden(*args: object, **kwargs: object) -> subprocess.CompletedProcess[str]:
        calls.append((args, kwargs))
        raise AssertionError("autonomous refusal read or mutated Chainlink")

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=tmp_path / "repo", runner=forbidden).run(
            441, autonomous=True
        )
    )

    assert result.status == "refused"
    assert result.attempt is None
    assert retained.read_text(encoding="utf-8") == "not json"
    assert calls == []


def test_autonomous_leaf_before_claim_preserves_raced_dead_retained_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    repo = tmp_path / "repo"
    worktree = tmp_path / "worktree"
    calls, runner = _orchestrator_runner(repo, worktree)
    config = WorklinkConfig(
        defaults=WorklinkDefaults(allow_autonomous_local_subprocess=True)
    )
    registry = BackendRegistry(config)
    backend = FakeBackend()
    registry.register(backend)
    retained = WorklinkRunState(
        issue_id=441,
        attempt=7,
        backend="fake",
        compute_name="fake_compute",
        handle_substrate="fake_compute",
        handle_identifier="dead-job",
        branch="issue/441-a7",
        base_ref="main",
        local_base="main",
        repo=str(repo),
        repo_url="git@github.com:jasoncarreira/mimir.git",
        test_command="echo ok",
        started_at=datetime.now(UTC).isoformat(),
        checkout=str(tmp_path / "retained-checkout"),
        phase="spawned",
    )

    def race_retained_state(
        self: ChainlinkClaims, issue_id: int, *args: object, **kwargs: object
    ) -> ClaimResult:
        save_run_state(tmp_path, retained)
        kwargs["before_claim"]()
        raise AssertionError("before_claim should refuse")

    monkeypatch.setattr(WorklinkConfig, "load", lambda *_: config)
    monkeypatch.setattr(orchestrator, "BackendRegistry", lambda *_: registry)
    monkeypatch.setattr(ChainlinkClaims, "claim_issue", race_retained_state)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", autonomous=True
        )
    )

    assert result.status == "refused"
    assert load_run_state(tmp_path, 441) == retained
    assert backend.orders == []
    assert not worktree.exists()
    assert not any(call[:3] == ["chainlink", "issue", "label"] for call in calls)


def test_state_clear_failure_never_notifies_ready_queue(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    scans: list[Path] = []
    claims = SimpleNamespace(release_issue=lambda issue_id: True)
    monkeypatch.setattr(
        orchestrator,
        "clear_run_state",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(OSError("disk full")),
    )
    monkeypatch.setattr(
        orchestrator, "_trigger_ready_scan_after_release", scans.append
    )

    with pytest.raises(OSError, match="disk full"):
        orchestrator._release_issue_and_clear_run_state(
            claims,
            home=tmp_path,
            issue_id=441,
            attempt=1,
            trigger_ready_scan=True,
        )

    assert scans == []


def test_silently_failed_state_clear_never_notifies_ready_queue(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    state = WorklinkRunState(
        issue_id=441,
        attempt=1,
        backend="fake",
        compute_name="fake",
        handle_substrate="fake",
        handle_identifier="job",
        branch="issue/441-a1",
        base_ref="main",
        local_base="main",
        repo=str(tmp_path / "repo"),
        repo_url="git@github.com:jasoncarreira/mimir.git",
        test_command="echo ok",
        started_at=datetime.now(UTC).isoformat(),
    )
    save_run_state(tmp_path, state)
    scans: list[Path] = []
    claims = SimpleNamespace(release_issue=lambda issue_id: True)
    monkeypatch.setattr(orchestrator, "clear_run_state", lambda *_args: None)
    monkeypatch.setattr(orchestrator, "_trigger_ready_scan_after_release", scans.append)

    with pytest.raises(OSError, match="was not cleared"):
        orchestrator._release_issue_and_clear_run_state(
            claims,
            home=tmp_path,
            issue_id=441,
            attempt=1,
            trigger_ready_scan=True,
        )

    assert load_run_state(tmp_path, 441) == state
    assert scans == []


def test_autonomous_completion_does_not_clear_concurrent_newer_incident(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.dispatch_failures import (
        dispatch_failure_state_dir,
        load_failure_state,
        record_failure,
    )

    async def completed(self: WorklinkRunner, issue_id: int, **kwargs: object) -> WorklinkRunResult:
        record_failure(
            dispatch_failure_state_dir(tmp_path),
            issue_id=issue_id,
            attempt=9,
            exit_status=1,
            error="concurrent failure",
            log_path="newer.log",
        )
        return WorklinkRunResult(issue_id, 8, "completed")

    monkeypatch.setattr(WorklinkRunner, "run", completed)

    result = run_worklink(
        home=tmp_path, repo=tmp_path / "repo", issue_id=441, autonomous=True
    )

    assert result.status == "completed"
    entry = load_failure_state(dispatch_failure_state_dir(tmp_path))["issues"]["441"]
    assert entry["active"] is True
    assert entry["terminal_error"] == "concurrent failure"


def test_manual_completion_keeps_existing_unconditional_success_semantics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mimir_cultivate.worklink.dispatch_failures import (
        dispatch_failure_state_dir,
        load_failure_state,
        record_failure,
    )

    state_dir = dispatch_failure_state_dir(tmp_path)
    record_failure(
        state_dir,
        issue_id=441,
        attempt=1,
        exit_status=1,
        error="old failure",
        log_path=None,
    )

    async def completed(self: WorklinkRunner, issue_id: int, **kwargs: object) -> WorklinkRunResult:
        return WorklinkRunResult(issue_id, 2, "completed")

    monkeypatch.setattr(WorklinkRunner, "run", completed)
    run_worklink(home=tmp_path, repo=tmp_path / "repo", issue_id=441)

    assert load_failure_state(state_dir)["issues"]["441"]["active"] is False


@pytest.mark.parametrize("autonomous", [False, True])
def test_every_epic_claim_uses_factory_concurrency_cap(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    autonomous: bool,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / ".factory.json").write_text(json.dumps({
        "resolve": 'printf %s "$MIMIR_WORK_ITEM_JSON"', "verify": "true",
    }))
    (tmp_path / "worklink.yaml").write_text(
        "defaults:\n  allow_autonomous_local_subprocess: true\n",
        encoding="utf-8",
    )
    epic = json.dumps(
        {
            "id": 700,
            "title": "epic",
            "description": "build",
            "labels": ["worklink", "worklink:epic", "worklink:ready"],
            "comments": [],
        }
    )
    observed: list[dict[str, object]] = []

    def runner(args: Sequence[str] | str, **kwargs: object) -> subprocess.CompletedProcess[str]:
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "700"]:
            return cp(args, stdout=epic)
        if isinstance(args, list) and args[:4] == ["git", "-C", str(repo), "config"]:
            return cp(args, stdout="git@github.com:owner/repo.git\n")
        return cp(args)

    def claim_issue(self: ChainlinkClaims, issue_id: int, comments: object, **kwargs: object):
        observed.append(kwargs)
        return ClaimResult(False, reason="concurrency cap reached (1/1 active claims)")

    monkeypatch.setenv("MIMIR_FACTORY_MAX_CONCURRENT", "1")
    monkeypatch.setattr(FeatureFactoryBackend, "admit", lambda self: Path(self.entrypoint))
    monkeypatch.setattr(orchestrator.ChainlinkClaims, "claim_issue", claim_issue)
    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner).run_epic(
            700, autonomous=autonomous
        )
    )

    assert result.status == "refused"
    assert result.reason == "concurrency cap reached (1/1 active claims)"
    before_claim = observed[0].pop("before_claim")
    assert callable(before_claim)
    assert observed == [{
        "labels": {"worklink", "worklink:epic", "worklink:ready"},
        "issue_title": "epic",
        "max_active_locks": 1,
        "active_label": "worklink:epic",
    }]


@pytest.mark.parametrize(
    ("mutation", "expected_reason"),
    [
        ("missing", "target is missing"),
        ("stale", "incident occurrence is stale"),
        ("ambiguous", "target is ambiguous"),
        ("replaced", "target was replaced"),
        ("journal", "finish or discard this run on 0.14.3 first"),
    ],
)
def test_expected_factory_recovery_rechecks_identity_inside_claim_without_launch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mutation: str,
    expected_reason: str,
) -> None:
    import mimir_cultivate.worklink.dispatch_failures as failures
    import mimir_cultivate.worklink.orchestrator as orchestrator

    repo = tmp_path / "repo"
    repo.mkdir()
    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    (sandbox / ".git").mkdir()
    (tmp_path / "worklink.yaml").write_text(
        "defaults:\n  allow_autonomous_local_subprocess: true\n",
        encoding="utf-8",
    )
    epic = json.dumps({
        "id": 700,
        "title": "epic",
        "description": "build",
        "labels": ["worklink", "worklink:epic", "worklink:ready"],
        "comments": [],
    })
    retained = _factory_lifecycle_record(
        sandbox, LaunchHandle("local_subprocess", "999999999", 1)
    ).observed(
        _factory_lifecycle_status(sandbox, status="needs-human"),
        datetime.now(UTC).isoformat(),
    )
    save_factory_record(tmp_path, retained)
    state_dir = failures.dispatch_failure_state_dir(tmp_path)
    incident = failures.record_failure(
        state_dir,
        issue_id=700,
        attempt=retained.attempt,
        exit_status=1,
        error="retained factory needs recovery",
        log_path="factory.log",
        run_id=retained.run_id,
        work_path=retained.sandbox,
    )
    expected = FactoryRecoveryIdentity(
        incident["signature"], incident["occurrence_id"], retained.run_id,
        retained.attempt, retained.session or "",
    )

    commands: list[list[str]] = []

    def runner(args: Sequence[str] | str, **_: object) -> subprocess.CompletedProcess[str]:
        if isinstance(args, list):
            commands.append(args)
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "700"]:
            return cp(args, stdout=epic)
        if isinstance(args, list) and args[:4] == ["git", "-C", str(repo), "config"]:
            return cp(args, stdout="git@github.com:owner/repo.git\n")
        return cp(args)

    preflight_reads = 0

    def load_records(home: Path, issue_id: int) -> list[FactoryRunRecord]:
        nonlocal preflight_reads
        preflight_reads += 1
        if preflight_reads == 1:
            return [retained]
        if mutation == "missing":
            return []
        if mutation == "ambiguous":
            return [retained, replace(retained, session="second-session")]
        if mutation == "replaced":
            return [replace(retained, session="replacement-session")]
        return [retained]

    incident_reads = 0

    def current_incident(*args: object, **kwargs: object) -> dict[str, object]:
        nonlocal incident_reads
        incident_reads += 1
        if mutation == "stale":
            return {**incident, "occurrence_id": "replacement-occurrence"}
        return incident

    claim_calls = 0

    def claim_issue(self: ChainlinkClaims, *args: object, **kwargs: object) -> ClaimResult:
        nonlocal claim_calls
        claim_calls += 1
        kwargs["before_claim"]()
        raise AssertionError("exact recovery identity recheck allowed claim publication")

    async def launch(*args: object, **kwargs: object) -> LaunchHandle:
        raise AssertionError("exact recovery identity recheck allowed factory launch")

    monkeypatch.setattr(FeatureFactoryBackend, "admit", lambda self: Path(retained.launcher))
    monkeypatch.setattr(orchestrator, "load_factory_records_for_issue", load_records)
    monkeypatch.setattr(failures, "current_failure_record", current_incident)
    monkeypatch.setattr(orchestrator.ChainlinkClaims, "claim_issue", claim_issue)
    monkeypatch.setattr(orchestrator.LocalSubprocessComputeBackend, "launch", launch)
    if mutation == "journal":
        journal = sandbox / ".factory" / retained.run_id / "artifacts/post-merge-repairs.md"
        journal.parent.mkdir(parents=True)
        journal.write_text("legacy repair journal")
        monkeypatch.setattr(orchestrator, "_verify_factory_recovery_target", lambda **kwargs: sandbox)

        def unexpected_status(*args, **kwargs):
            raise AssertionError("journal recovery tried to invoke a factory control")

        monkeypatch.setattr(FeatureFactoryBackend, "status", unexpected_status)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, agent_id="agent").run_epic(
            700, autonomous=True, expected_recovery=expected,
        )
    )

    assert result.status in {"blocked", "refused"}
    assert result.reason is not None and expected_reason in result.reason
    assert claim_calls == 1
    assert preflight_reads == 2
    assert incident_reads == 1
    assert not any(call[1:3] == ["locks", "claim"] for call in commands)
    assert not any(
        call[1:3] == ["issue", "comment"] and "WORKLINK_CLAIM" in call[-1]
        for call in commands
    )


def _factory_lifecycle_status(
    sandbox: Path,
    *,
    status: str,
    lock: str = "fresh",
    session: str | None = "session-1",
    pr_base: str | None = "main",
    park_snapshot: str | None = None,
) -> Any:
    return parse_factory_status(
        {
            "run_id": "700",
            "issue_key": "700",
            "valid": True,
            "sandbox_path": str(sandbox),
            "status": status,
            "mode": "autonomous",
            "branch": "epic/700",
            "pr_base": pr_base,
            "pr_draft": False,
            "lock": lock,
            "dead_lock": False,
            "lock_session": session,
            "gates": {},
            "steps": [{"agent": "implementation", "status": "running", "attempts": 1}],
            "slices": [{
                "id": "factory-070-migration", "status": "ready", "attempts": 0,
                "extra_attempts": 0, "retry_limit": 5,
            }],
            "validator": None,
            "pr_url": None,
            "terminal_result": None,
            "park_snapshot": park_snapshot,
            "next": "implementation",
        }
    )


def _factory_lifecycle_record(sandbox: Path, handle: LaunchHandle) -> FactoryRunRecord:
    return FactoryRunRecord(
        run_id="700",
        issue_id=700,
        attempt=1,
        repository="owner/repo",
        base_ref="main",
        branch="epic/700",
        launcher="/opt/factory/bin/factory.js",
        sandbox=str(sandbox),
        session=handle.opencode_session_id or "session-1",
        opencode_session_id=handle.opencode_session_id,
        handle=handle,
        status=None,
        observed_at=None,
        controller_phase="running",
    )


class _FactoryLifecycleClaims:
    def transition_issue(self, *args: object, **kwargs: object) -> None:
        return None


@pytest.mark.parametrize("outcome", ["needs-human", "completed"])
def test_factory_terminal_outcome_never_reads_back_agent_auth(tmp_path, monkeypatch, outcome):
    """Agent auth is independent, including when terminal bookkeeping runs."""
    from mimir import event_logger
    from mimir_cultivate.worklink import dispatch_failures, orchestrator
    original_transition = ChainlinkClaims.transition_issue
    events = []
    reason = "human approval required for factory decision"
    private = tmp_path / "agent/.codex/auth.json"
    private.parent.mkdir(parents=True)
    private.write_text('{"refresh":"independent-agent-material"}')
    before = private.read_bytes()
    def model_only(home, patch):
        patch.setenv("HOME", str(private.parents[1]))
        patch.setenv("MIMIR_MODEL_SPEC", "codex-plus:test")
    monkeypatch.setattr(sys.modules[__name__], "_configure_opencode_oauth", model_only)

    async def log_event(name, **kwargs):
        events.append((name, kwargs))

    async def terminal(_supervisor, **kwargs):
        current = kwargs["factory_record"]
        sandbox = Path(current.sandbox)
        snapshot = sandbox.parent.parent / ".factory/.parked/chainlink-700"
        snapshot.mkdir(parents=True)
        status = replace(
            _factory_lifecycle_status(sandbox, status=outcome, lock="absent",
                                      session=None, park_snapshot=str(snapshot) if outcome == "needs-human" else None),
            run_id="chainlink-700", branch="feature/chainlink-700", next=reason,
        )
        current = replace(current.observed(status, datetime.now(UTC).isoformat()),
                          controller_phase="parked" if outcome == "needs-human" else "terminal")
        save_factory_record(tmp_path, current)
        kwargs["factory_record"] = current
        kwargs.pop("autonomous")
        monkeypatch.setattr(ChainlinkClaims, "transition_issue", original_transition)
        return await _supervisor._finish_factory_070(**kwargs)

    async def verify(**kwargs):
        assert kwargs["record"].status.status == "completed"
        return tmp_path / "evidence.json", "https://github.com/owner/repo/pull/42"

    monkeypatch.setattr(event_logger, "safe_log_event", log_event)
    monkeypatch.setattr(orchestrator, "_verify_factory_completion", verify)
    original_open = Path.open
    def guarded(path, *args, **kwargs):
        if path == private:
            pytest.fail("factory bookkeeping attempted to access agent auth")
        return original_open(path, *args, **kwargs)
    with monkeypatch.context() as guard:
        guard.setattr(Path, "open", guarded)
        result, launched, _, commands = _run_factory_preflight_case(
            tmp_path, monkeypatch, credentials={"GITHUB_TOKEN": "github-token"},
            outcome=outcome, terminal=terminal)
    assert private.read_bytes() == before
    assert len(launched) == 1
    assert result.status == ("needs-human" if outcome == "needs-human" else "review_ready"), result.reason
    assert result.next == reason
    label = "worklink:blocked" if outcome == "needs-human" else "worklink:review"
    assert ["chainlink", "issue", "label", "700", label] in commands
    assert ["chainlink", "issue", "label", "700", "worklink:ready"] not in commands
    retained = load_factory_record(tmp_path, "chainlink-700")
    assert retained.status.status == outcome
    assert retained.status.next == reason
    assert retained.controller_phase == ("parked" if outcome == "needs-human" else "terminal")
    assert retained.controller_error is None
    failures = dispatch_failures.load_failure_state(dispatch_failures.dispatch_failure_state_dir(tmp_path))
    assert not failures.get("issues", {})
    assert events == []


@pytest.mark.parametrize("failure", [None, "transition", "milestone"])
def test_factory_decision_park_archives_claim_before_resume(tmp_path: Path, monkeypatch, failure) -> None:
    """A driver-reported needs-human decision receives the same credit as a budget park."""
    from mimir_cultivate.worklink.claims import ChainlinkClaims
    from mimir_cultivate.worklink.factory_state import save_factory_record

    sandbox = tmp_path / "checkout" / ".factory-sandboxes" / "700"
    sandbox.mkdir(parents=True)
    snapshot = sandbox.parent.parent / ".factory" / ".parked" / "700"
    snapshot.mkdir(parents=True)
    claim = ClaimRecord(700, 1, "agent", datetime.now(UTC))
    record = _factory_lifecycle_record(
        sandbox, LaunchHandle("local_subprocess", "123", 456),
    ).observed(
        _factory_lifecycle_status(sandbox, status="needs-human", park_snapshot=str(snapshot)),
        datetime.now(UTC).isoformat(),
    )
    record = replace(record, controller_phase="parked")
    save_factory_record(tmp_path, record)

    claims = _FactoryLifecycleClaims()
    def fail(*args, **kwargs):
        raise RuntimeError("transition publication failed")
    if failure == "transition":
        monkeypatch.setattr(claims, "transition_issue", fail)
    elif failure == "milestone":
        monkeypatch.setattr("mimir_cultivate.worklink.orchestrator._record_factory_milestone", fail)
    finish = WorklinkRunner(home=tmp_path, repo=tmp_path)._finish_factory_070(
        issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
        claim_record=claim, claims=claims, backend=object(),
        compute=object(), factory_record=record, test_cmd="pytest -q",
        runner=lambda args: cp(args), started_at=datetime.now(UTC),
    )
    if failure:
        with pytest.raises(RuntimeError, match="transition publication failed"):
            asyncio.run(finish)
    else:
        assert asyncio.run(finish).status == "needs-human"
    assert ChainlinkClaims(agent_id="agent", home_path=tmp_path).attempts_used([claim.to_comment()]) == 0
    save_factory_record(tmp_path, replace(record, controller_phase="running"))
    assert ChainlinkClaims(agent_id="agent", home_path=tmp_path).attempts_used([claim.to_comment()]) == 0


@pytest.mark.parametrize("error_type", [OSError, FactoryRecordError])
def test_factory_park_archive_error_logs_and_finishes(tmp_path, monkeypatch, error_type):
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.claims import ChainlinkClaims
    sandbox = tmp_path / "checkout/.factory-sandboxes/700"
    sandbox.mkdir(parents=True)
    snapshot = sandbox.parent.parent / ".factory/.parked/700"
    snapshot.mkdir(parents=True)
    claim = ClaimRecord(700, 1, "agent", datetime.now(UTC))
    record = replace(_factory_lifecycle_record(
        sandbox, LaunchHandle("local_subprocess", "999999999", 1),
    ).observed(
        _factory_lifecycle_status(sandbox, status="needs-human", park_snapshot=str(snapshot)),
        datetime.now(UTC).isoformat(),
    ), controller_phase="parked")
    save_factory_record(tmp_path, record)
    events = []
    def fail(*args):
        raise error_type("archive unavailable")
    monkeypatch.setattr(orchestrator, "record_clean_park", fail)
    monkeypatch.setattr(orchestrator, "_log_event", lambda name, **kw: events.append((name, kw)))
    result = asyncio.run(WorklinkRunner(home=tmp_path, repo=tmp_path)._finish_factory_070(
        issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
        claim_record=claim, claims=_FactoryLifecycleClaims(), backend=object(), compute=object(),
        factory_record=record, test_cmd="pytest -q", runner=lambda args: cp(args),
        started_at=datetime.now(UTC),
    ))
    assert result.status == "needs-human"
    assert ("worklink_clean_park_unverified", {
        "issue_id": 700, "attempt": 1, "reason": "archive unavailable",
    }) in events
    assert ChainlinkClaims(agent_id="agent", home_path=tmp_path).attempts_used([claim.to_comment()]) == 1


@pytest.mark.parametrize("evidence", ["verified", "missing-time", "running", "too-old", "ambiguous", "missing-claim"])
def test_factory_recovery_credits_only_prior_park_not_crashed_resumes(tmp_path, monkeypatch, evidence):
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.claims import ChainlinkClaims
    _stub_factory_launch_identity(monkeypatch)
    _configure_opencode_oauth(tmp_path, monkeypatch)
    sandbox = tmp_path / "checkout/.factory-sandboxes/chainlink-700"
    sandbox.mkdir(parents=True)
    snapshot = sandbox.parent.parent / ".factory/.parked/chainlink-700"
    snapshot.mkdir(parents=True)
    now = datetime.now(UTC)
    prior = ClaimRecord(700, 1, "agent", now - timedelta(hours=2))
    park_time = (now - timedelta(hours=1)).isoformat()
    pre = replace(_factory_lifecycle_status(sandbox, status="needs-human", park_snapshot=str(snapshot)), run_id="chainlink-700")
    retained = replace(_factory_lifecycle_record(sandbox, LaunchHandle("local_subprocess", "999999999", 1)),
                       run_id="chainlink-700", children_reaped=True).observed(pre, park_time)
    if evidence == "missing-time":
        retained = replace(retained, observed_at=None)
    elif evidence == "running":
        retained = retained.observed(replace(_factory_lifecycle_status(sandbox, status="running"), run_id=retained.run_id), park_time)
    elif evidence == "too-old":
        retained = replace(retained, observed_at=(prior.claimed_at - timedelta(seconds=1)).isoformat())
    assert retained.controller_phase != "parked"
    save_factory_record(tmp_path, retained)
    history = [] if evidence == "missing-claim" else [prior.to_comment()]
    if evidence == "ambiguous":
        history.append(replace(prior, agent_id="other-agent").to_comment())
    claims = ChainlinkClaims(agent_id="agent", home_path=tmp_path)
    monkeypatch.setattr(claims, "_issue_comments", lambda issue_id, *, strict: list(history))
    expected_credit = int(evidence == "verified")
    state = pre
    from mimir_cultivate.worklink import daemon_health
    monkeypatch.setattr(daemon_health, "daemon_health", lambda env: {"ok": True})
    class Backend(FeatureFactoryBackend):
        def status(self, *args, **kwargs):
            return state
        def lock(self, *args, **kwargs):
            nonlocal state
            assert args[1] == "release"
            state = replace(state, lock="absent", lock_session=None)
        def resume(self, *args, **kwargs):
            pytest.fail("fresh recovery must use the new plugin context")
    class Compute:
        async def launch(self, spec):
            if expected_credit:
                archived = json.loads((tmp_path / "state/worklink/clean-parks/700-1.json").read_text())
                assert archived["record"]["controller_phase"] == "parked"
                assert archived["record"]["observed_at"] == park_time
            assert claims.attempts_used([prior.to_comment()]) == 1 - expected_credit
            assert claims.attempts_used([claim.to_comment()]) == 1
            error = RuntimeError("admission crashed before leaving needs-human")
            error.quiescent = True
            raise error
    monkeypatch.setattr(orchestrator, "_verify_factory_recovery_binding", lambda **kw: sandbox)
    monkeypatch.setattr(orchestrator, "factory_process_is_alive", lambda rec: False)
    monkeypatch.setattr(orchestrator, "factory_process_is_verified_dead", lambda rec: True)
    for attempt in range(2, 6):
        claim = ClaimRecord(700, attempt, "agent", now + timedelta(seconds=attempt))
        history.append(claim.to_comment())
        with pytest.raises(RuntimeError, match="admission crashed"):
            asyncio.run(WorklinkRunner(home=tmp_path, repo=tmp_path)._recover_factory_070(
                issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
                claim_record=claim, claims=claims, backend=Backend(entrypoint=retained.launcher),
                compute=Compute(), retained=load_factory_record(tmp_path, retained.run_id),
                launcher=Path(retained.launcher), repo_slug="owner/repo", base="main",
                test_cmd="pytest -q", runner=lambda args: cp(args, stdout="https://github.com/owner/repo.git"),
                work_item_json=orchestrator.render_work_item(IssueContext(700, "epic", "build", {"worklink:epic"})),
            ))
        assert claims.attempts_used(history) == len(history) - expected_credit
        assert not (tmp_path / f"state/worklink/clean-parks/700-{attempt}.json").exists()
    archive = tmp_path / "state/worklink/clean-parks/700-1.json"
    assert archive.exists() == bool(expected_credit)
    if expected_credit:
        payload = json.loads(archive.read_text())
        assert payload["claim"]["claimed_at"] == prior.claimed_at.isoformat()
        assert payload["record"]["observed_at"] == park_time


@pytest.mark.parametrize(
    ("factory_status", "expected_status", "review_ready", "pr_url"),
    [
        ("needs-human", "needs-human", False, None),
        ("blocked", "blocked", False, None),
        ("partial", "partial", False, None),
        ("completed", "review_ready", True, "https://github.com/owner/repo/pull/42"),
    ],
)
def test_factory_terminal_outcomes_emit_transition_payload(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    factory_status: str,
    expected_status: str,
    review_ready: bool,
    pr_url: str | None,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    record = _factory_lifecycle_record(
        sandbox,
        LaunchHandle("local_subprocess", "123", 456),
    ).observed(
        _factory_lifecycle_status(sandbox, status=factory_status),
        datetime.now(UTC).isoformat(),
    )
    events: list[tuple[str, dict[str, object]]] = []

    class Claims:
        def transition_issue(self, *args: object, **kwargs: object) -> None:
            return None

    async def verify(**kwargs: object) -> tuple[Path, str]:
        return tmp_path / "evidence.json", "https://github.com/owner/repo/pull/42"

    monkeypatch.setattr(orchestrator, "_verify_factory_completion", verify)
    monkeypatch.setattr(
        orchestrator,
        "_log_event",
        lambda name, **fields: events.append((name, fields)),
    )

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=tmp_path)._finish_factory_070(
            issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
            claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
            claims=Claims(),
            backend=object(),
            compute=object(),
            factory_record=record,
            test_cmd="pytest -q",
            runner=lambda args: (
                cp(args, stdout=json.dumps({"title": "Build", "body": "Done."}))
                if args == ["gh", "api", "repos/owner/repo/pulls/42"] else cp(args)
            ),
            started_at=datetime.now(UTC),
        )
    )

    assert result.status == expected_status
    assert events == [
        (
            "worklink_transition",
            {
                "issue_id": 700,
                "attempt": 1,
                "status": expected_status,
                "review_ready": review_ready,
                "pr_url": pr_url,
                **(
                    {"sandbox": str(sandbox)}
                    if factory_status == "needs-human"
                    else {}
                ),
                **(
                    {"reason": result.reason}
                    if result.reason is not None
                    else {}
                ),
            },
        )
    ]


@pytest.mark.parametrize("factory_status", ["needs-human", "blocked", "partial", "completed"])
@pytest.mark.parametrize("next_action", [None, "", "unknown", "  inspect PR; resume\n"])
def test_factory_terminal_result_preserves_next(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    factory_status: str,
    next_action: str | None,
) -> None:
    from dataclasses import replace
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    record = _factory_lifecycle_record(
        sandbox, LaunchHandle("local_subprocess", "123", 456)
    ).observed(
        replace(_factory_lifecycle_status(sandbox, status=factory_status), next=next_action),
        datetime.now(UTC).isoformat(),
    )
    transitions: list[dict[str, object]] = []

    class Claims:
        def transition_issue(self, *args: object, **kwargs: object) -> None:
            transitions.append(kwargs)

    async def verify(**kwargs: object) -> tuple[Path, str]:
        return tmp_path / "evidence.json", "https://github.com/owner/repo/pull/42"

    monkeypatch.setattr(orchestrator, "_verify_factory_completion", verify)
    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=tmp_path)._finish_factory_070(
            issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
            claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
            claims=Claims(),
            backend=object(),
            compute=object(),
            factory_record=record,
            test_cmd="pytest -q",
            runner=lambda args: cp(args),
            started_at=datetime.now(UTC),
        )
    )

    completed = factory_status == "completed"
    assert result.next == next_action
    assert result.status == ("review_ready" if completed else factory_status)
    assert result.review_ready is completed
    assert result.pr_url == ("https://github.com/owner/repo/pull/42" if completed else None)
    assert len(transitions) == 1
    assert transitions[0]["status"] == ("review" if completed else "blocked")
    assert transitions[0]["review_ready"] is completed


_EPIC_GOAL = "Goal: x\n\nAcceptance criteria:\n- [ ] do it\n\nWorklink notes:\n- Scope: s\n- Out of scope: o\n"
_EPIC_PR = "https://github.com/owner/repo/pull/42"
_EPIC_LINEAR = f"{_EPIC_GOAL}\nExternal: linear:ENG-123 https://linear.app/t/issue/ENG-123"


def _finish_epic_completion(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    description: str,
    title: str,
    body: str | None,
    respond: Callable[[list[str]], subprocess.CompletedProcess] | None = None,
    verify_error: Exception | None = None,
) -> tuple[Any, list[list[str]], list[dict[str, str]]]:
    """Run the real factory completion step; the PR read and write go through ``gh``."""
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    record = _factory_lifecycle_record(
        sandbox, LaunchHandle("local_subprocess", "123", 456)
    ).observed(
        replace(_factory_lifecycle_status(sandbox, status="completed"), issue_key="chainlink-700"),
        datetime.now(UTC).isoformat(),
    )
    calls: list[list[str]] = []
    patches: list[dict[str, str]] = []

    async def verify(**kwargs: object) -> tuple[Path, str]:
        calls.append(["verify"])
        if verify_error is not None:
            raise verify_error
        return tmp_path / "evidence.json", _EPIC_PR

    class Claims:
        def transition_issue(self, *args: object, **kwargs: object) -> None:
            calls.append(["transition", str(kwargs.get("status"))])

    def runner(args: list[str]) -> subprocess.CompletedProcess:
        calls.append(list(args))
        if respond is not None:
            return respond(args)
        if args == ["gh", "api", "repos/owner/repo/pulls/42"]:
            return cp(args, stdout=json.dumps({"title": title, "body": body}))
        if args[:4] == ["gh", "api", "-X", "PATCH"]:
            patches.append(json.loads(Path(args[args.index("--input") + 1]).read_text()))
        return cp(args)

    monkeypatch.setattr(orchestrator, "_verify_factory_completion", verify)
    finish = WorklinkRunner(home=tmp_path, repo=tmp_path)._finish_factory_070(
        issue=IssueContext(700, "Epic", description, {"worklink:epic"}),
        claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
        claims=Claims(),
        backend=object(),
        compute=object(),
        factory_record=record,
        test_cmd="pytest -q",
        runner=runner,
        started_at=datetime.now(UTC),
    )
    if verify_error is not None:
        with pytest.raises(type(verify_error)):
            asyncio.run(finish)
        return None, calls, patches
    return asyncio.run(finish), calls, patches


def _epic_milestones(home: Path) -> list[dict[str, object]]:
    from mimir_cultivate.worklink.dispatch_failures import dispatch_failure_state_dir

    path = dispatch_failure_state_dir(home) / "dispatch_failures.json"
    if not path.exists():
        return []
    return list(json.loads(path.read_text()).get("factory_transitions", {}).values())


@pytest.mark.parametrize(("external", "tag", "prefix"), [
    ("External: github_issues:owner/repo#5 https://github.com/owner/repo/issues/5", "Closes #5", ""),
    ("External: github_issues:other/repo#5 https://github.com/other/repo/issues/5",
     "Closes other/repo#5", ""),
    ("External: linear:ENG-123 https://linear.app/t/issue/ENG-123", "Fixes ENG-123", ""),
    ("External: jira:PROJ-45 https://example.atlassian.net/browse/PROJ-45",
     "Fixes PROJ-45", "PROJ-45: "),
])
def test_factory_epic_pr_gets_the_leaf_publication_contract(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, external: str, tag: str, prefix: str
) -> None:
    result, calls, patches = _finish_epic_completion(
        tmp_path, monkeypatch,
        description=f"{_EPIC_GOAL}\n{external}",
        title="chainlink-700 : Build the parser for chainlink 700",
        body="chainlink-700 :\n\n## Summary\n\nFixes #12 and resolves the epic 700 parser.\n",
    )
    assert result.status == "review_ready" and result.reason is None
    assert patches == [{
        "title": f"{prefix}Build the parser for",
        "body": f"{tag}\n\n## Summary\n\nRefs #12 and resolves the the source issue parser.",
    }]
    order = [call[0] if call[0] != "gh" else " ".join(call[:4]) for call in calls]
    assert order.index("verify") < order.index("gh api -X PATCH") < order.index("transition")
    assert _epic_milestones(tmp_path) == []


@pytest.mark.parametrize("external", [
    "External: github_issues:owner/repo#5 https://github.com/owner/repo/issues/5",
    "External: github_issues:other/repo#5 https://github.com/other/repo/issues/5",
    "External: linear:ENG-123 https://linear.app/t/issue/ENG-123",
    "External: jira:PROJ-45 https://example.atlassian.net/browse/PROJ-45",
])
@pytest.mark.parametrize("crlf", [False, True])
def test_factory_epic_pr_contract_is_a_fixed_point(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, external: str, crlf: bool
) -> None:
    first, _, patches = _finish_epic_completion(
        tmp_path / "first", monkeypatch, description=f"{_EPIC_GOAL}\n{external}",
        title="chainlink-700 : Build", body="chainlink-700 :\n\nFixes #12\n\nDone.\n",
    )
    published = patches[0]
    # GitHub hands back CRLF line endings after a web edit; that must not count as a change.
    body = published["body"].replace("\n", "\r\n") + "\r\n" if crlf else published["body"]
    _, calls, again = _finish_epic_completion(
        tmp_path / "second", monkeypatch, description=f"{_EPIC_GOAL}\n{external}",
        title=published["title"], body=body,
    )
    assert again == [] and not [call for call in calls if call[:4] == ["gh", "api", "-X", "PATCH"]]


def test_factory_epic_with_an_empty_body_still_gets_the_tag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, _, patches = _finish_epic_completion(
        tmp_path, monkeypatch, description=_EPIC_LINEAR, title="Build", body=None,
    )
    assert patches == [{"title": "Build", "body": "Fixes ENG-123"}]


def test_factory_epic_pr_body_is_capped_at_the_github_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    _, calls, patches = _finish_epic_completion(
        tmp_path, monkeypatch, description=_EPIC_LINEAR, title="Build",
        body="é" * (orchestrator._PR_BODY_MAX_CHARS + 10),
    )
    body = patches[0]["body"]
    assert len(body) == orchestrator._PR_BODY_MAX_CHARS
    assert body.startswith("Fixes ENG-123\n\n") and body.endswith(orchestrator._PR_BODY_TRUNCATED)
    assert all(len(arg) < 4096 for call in calls for arg in call)


def test_factory_epic_pr_truncation_never_cuts_a_number_into_the_issue_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    tag = "Fixes ENG-123"
    limit = orchestrator._PR_BODY_MAX_CHARS - len(tag) - 2 - len(orchestrator._PR_BODY_TRUNCATED)
    # A fixed cut at ``limit`` would leave ``#700``, the epic's own Chainlink id.
    body = "a" * (limit - 5) + " #7005 " + "z" * 200
    _, _, patches = _finish_epic_completion(
        tmp_path, monkeypatch, description=_EPIC_LINEAR, title="Build", body=body,
    )
    published = patches[0]["body"]
    assert len(published) <= orchestrator._PR_BODY_MAX_CHARS
    assert published.endswith(orchestrator._PR_BODY_TRUNCATED)
    assert "#700" not in published


def test_factory_epic_without_a_tracker_record_gets_the_leaf_publication_contract(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    result, calls, patches = _finish_epic_completion(
        tmp_path, monkeypatch, description=_EPIC_GOAL,
        title="chainlink-700 : Build for chainlink 700 and #700",
        body="chainlink-700 :\n\n## Summary\n\nchainlink 700 and #700. Fixes #12.\n",
    )
    assert result.status == "review_ready" and result.reason is None
    assert patches == [{
        "title": "Build for  and the source issue",
        "body": "## Summary\n\n and the source issue. Refs #12.",
    }]
    order = [call[0] if call[0] != "gh" else " ".join(call[:4]) for call in calls]
    assert order.index("verify") < order.index("gh api -X PATCH") < order.index("transition")
    assert _epic_milestones(tmp_path) == []


@pytest.mark.parametrize("crlf", [False, True])
def test_factory_epic_without_a_tracker_record_is_a_fixed_point(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, crlf: bool
) -> None:
    _, _, patches = _finish_epic_completion(
        tmp_path / "first", monkeypatch, description=_EPIC_GOAL,
        title="chainlink-700 : Build", body="chainlink-700 :\n\nFixes #12\n\nDone.\n",
    )
    published = patches[0]
    body = published["body"].replace("\n", "\r\n") + "\r\n" if crlf else published["body"]
    result, calls, again = _finish_epic_completion(
        tmp_path / "second", monkeypatch, description=_EPIC_GOAL,
        title=published["title"], body=body,
    )
    assert result.status == "review_ready" and result.reason is None
    assert again == [] and not [call for call in calls if call[:4] == ["gh", "api", "-X", "PATCH"]]


def test_factory_epic_without_a_tracker_record_already_clean_makes_no_edit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    result, calls, patches = _finish_epic_completion(
        tmp_path, monkeypatch, description=_EPIC_GOAL,
        title="Build", body="## Summary\n\nRefs #12 and the source issue.",
    )
    assert result.status == "review_ready" and result.reason is None
    assert ["gh", "api", "repos/owner/repo/pulls/42"] in calls
    assert patches == [] and not [call for call in calls if call[:4] == ["gh", "api", "-X", "PATCH"]]


@pytest.mark.parametrize("description", [_EPIC_LINEAR, _EPIC_GOAL])
def test_factory_epic_pr_truncation_is_safe_with_or_without_a_tracker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, description: str
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    tag = "Fixes ENG-123\n\n" if description == _EPIC_LINEAR else ""
    limit = orchestrator._PR_BODY_MAX_CHARS - len(tag) - len(orchestrator._PR_BODY_TRUNCATED)
    body = "a" * (limit - 5) + " #7005 " + "z" * 200
    _, calls, patches = _finish_epic_completion(
        tmp_path, monkeypatch, description=description, title="Build", body=body,
    )
    published = patches[0]["body"]
    assert len(published) <= orchestrator._PR_BODY_MAX_CHARS
    assert published.startswith(tag) and published.endswith(orchestrator._PR_BODY_TRUNCATED)
    assert "#700" not in published
    assert all(len(arg) < 4096 for call in calls for arg in call)


def test_factory_epic_verification_failure_never_edits_the_pr(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from mimir_cultivate.worklink.orchestrator import WorklinkError

    _, calls, _ = _finish_epic_completion(
        tmp_path, monkeypatch, description=_EPIC_LINEAR, title="Build", body="x",
        verify_error=WorklinkError("GitHub PR head SHA mismatch"),
    )
    assert calls == [["verify"]]


def _raises(exc: BaseException) -> Callable[[list[str]], subprocess.CompletedProcess]:
    def respond(args: list[str]) -> subprocess.CompletedProcess:
        raise exc

    return respond


@pytest.mark.parametrize("respond", [
    lambda args: cp(args, returncode=1, stderr="HTTP 404"),
    lambda args: cp(args, stdout="not json"),
    lambda args: cp(args, stdout=json.dumps({"body": "no title"})),
    lambda args: (
        cp(args, stdout=json.dumps({"title": "chainlink-700 : Build", "body": "x"}))
        if "PATCH" not in args else cp(args, returncode=1, stderr="HTTP 422 body too long")
    ),
    _raises(OSError(7, "Argument list too long")),
    _raises(subprocess.TimeoutExpired(["gh"], 1800)),
], ids=["read-fails", "read-invalid-json", "read-no-title", "write-fails", "oserror", "timeout"])
@pytest.mark.parametrize("description", [_EPIC_LINEAR, _EPIC_GOAL])
def test_factory_epic_publication_failure_notifies_and_never_wedges(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, respond: Any, description: str
) -> None:
    result, calls, _ = _finish_epic_completion(
        tmp_path, monkeypatch, description=description, title="chainlink-700 : Build", body="x",
        respond=respond,
    )
    assert result.status == "review_ready" and result.review_ready
    assert ["transition", "review"] in calls
    assert result.reason is not None and result.reason.startswith(
        "epic PR publication contract not applied: "
    )
    [milestone] = _epic_milestones(tmp_path)
    assert milestone["kind"] == "factory_publication_degraded"
    assert milestone["pr_url"] == _EPIC_PR and milestone["notified"] is False
    assert milestone["delivery_key"] == "worklink-factory_publication_degraded:700:700:1"
    assert isinstance(milestone["reason"], str) and milestone["reason"]


def test_factory_partial_survives_leaf_ledger_boundary_without_clearing_attention(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.dispatch_failures import (
        dispatch_failure_state_dir,
        load_failure_state,
        pending_failure_alerts,
        record_failure,
    )

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    record = _factory_lifecycle_record(
        sandbox,
        LaunchHandle("local_subprocess", "123", 456),
    ).observed(
        _factory_lifecycle_status(sandbox, status="partial"),
        datetime.now(UTC).isoformat(),
    )
    factory_result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=tmp_path)._finish_factory_070(
            issue=IssueContext(700, "leaf", "build", set()),
            claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
            claims=_FactoryLifecycleClaims(),
            backend=object(),
            compute=object(),
            factory_record=record,
            test_cmd="pytest -q",
            runner=lambda args: cp(args),
            started_at=datetime.now(UTC),
        )
    )
    assert factory_result.status == "partial"

    state_dir = dispatch_failure_state_dir(tmp_path)
    failed_entry = record_failure(
        state_dir,
        issue_id=700,
        attempt=1,
        exit_status=1,
        error="backend process exited without evidence",
        log_path=None,
    )

    async def partial_leaf(self: WorklinkRunner, issue_id: int, **_: object):
        return factory_result

    monkeypatch.setattr(WorklinkRunner, "run", partial_leaf)
    result = run_worklink(home=tmp_path, repo=tmp_path, issue_id=700, autonomous=True)

    assert result.status == "partial"
    entry = load_failure_state(state_dir)["issues"]["700"]
    assert entry["active"] is True
    assert entry["consecutive"] == failed_entry["consecutive"] == 1
    assert entry["occurrence_id"] == failed_entry["occurrence_id"]
    backed_off, alerts = pending_failure_alerts(state_dir)
    assert backed_off == {700}
    assert [alert["issue_id"] for alert in alerts] == [700]


@pytest.mark.parametrize("lifecycle", ["running", "needs-human", "blocked", "partial"])
def test_factory_status_binding_allows_null_base_before_completion(
    tmp_path: Path,
    lifecycle: str,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    record = _factory_lifecycle_record(
        sandbox,
        LaunchHandle("local_subprocess", "123", 456),
    )
    status = _factory_lifecycle_status(sandbox, status=lifecycle, pr_base=None)

    orchestrator._require_factory_status(status, record)
    observed = record.observed(status, datetime.now(UTC).isoformat())
    assert observed.status is not None
    assert observed.status.pr_base is None


def test_factory_status_binding_rejects_populated_base_mismatch(tmp_path: Path) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    record = _factory_lifecycle_record(
        sandbox,
        LaunchHandle("local_subprocess", "123", 456),
    )
    status = _factory_lifecycle_status(sandbox, status="running", pr_base="develop")

    with pytest.raises(
        orchestrator.WorklinkError,
        match="observed 'develop', expected 'main'",
    ):
        orchestrator._require_factory_status(status, record)


def test_epic_factory_status_binds_by_run_id_with_null_issue_key(tmp_path: Path) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "chainlink-1337"
    sandbox.mkdir()
    record = replace(
        _factory_lifecycle_record(sandbox, LaunchHandle("local_subprocess", "123", 456)),
        run_id="chainlink-1337",
        issue_id=1337,
        branch="feature/chainlink-1337",
    )
    status = replace(
        _factory_lifecycle_status(sandbox, status="running"),
        run_id="chainlink-1337",
        issue_key=None,
        branch="feature/chainlink-1337",
    )

    orchestrator._require_factory_status(status, record)
    observed = record.observed(status, datetime.now(UTC).isoformat())

    assert observed.status is not None
    # Never derive 1337: using it as display data can make the factory emit Closes #1337.
    assert observed.status.issue_key is None


def test_issue_sourced_factory_status_binds_by_run_id_with_null_issue_key(
    tmp_path: Path,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    record = replace(
        _factory_lifecycle_record(sandbox, LaunchHandle("local_subprocess", "123", 456)),
        run_id="1606",
        issue_id=1606,
        branch="epic/1606",
    )
    # Factory run 1606 completed after its driver dropped an unsupported --issue-key flag.
    status = replace(
        _factory_lifecycle_status(sandbox, status="running"),
        run_id="1606",
        issue_key=None,
        branch="epic/1606",
    )

    orchestrator._require_factory_status(status, record)
    assert record.observed(status, datetime.now(UTC).isoformat()).status == status


@pytest.mark.parametrize("issue_key", [None, "display-only-700", "701"])
def test_factory_status_issue_key_is_display_only(
    tmp_path: Path,
    issue_key: str | None,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    record = _factory_lifecycle_record(
        sandbox,
        LaunchHandle("local_subprocess", "123", 456),
    )
    status = replace(
        _factory_lifecycle_status(sandbox, status="running"),
        issue_key=issue_key,
    )

    orchestrator._require_factory_status(status, record)
    assert record.observed(status, datetime.now(UTC).isoformat()).status == status


@pytest.mark.parametrize(
    ("field", "reason"),
    [
        ("status", "missing lifecycle status"),
        ("mode", "mode is missing"),
        ("branch", "branch is missing"),
        ("pr_draft", "PR draft state is missing"),
        ("lock", "lock state is missing"),
        ("dead_lock", "dead-lock state is missing"),
    ],
)
def test_factory_status_binding_names_missing_consumed_lifecycle_field(
    tmp_path: Path,
    field: str,
    reason: str,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    record = _factory_lifecycle_record(
        sandbox,
        LaunchHandle("local_subprocess", "123", 456),
    )
    status = replace(
        _factory_lifecycle_status(sandbox, status="running"),
        **{field: None},
    )

    with pytest.raises(orchestrator.WorklinkError, match=reason):
        orchestrator._require_factory_status(status, record)


def test_factory_status_binding_refuses_pre_manifest_diagnostic(tmp_path: Path) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    record = _factory_lifecycle_record(
        sandbox,
        LaunchHandle("local_subprocess", "123", 456),
    )
    status = parse_factory_status(
        {
            "run_id": "700",
            "valid": False,
            "sandbox_path": str(sandbox),
            "error": "run.json does not exist",
        }
    )

    with pytest.raises(orchestrator.WorklinkError, match="factory status is invalid"):
        orchestrator._require_factory_status(status, record)


@pytest.mark.parametrize(
    ("park_snapshot", "expected_report"),
    [
        (None, "no control-plane snapshot published"),
        (
            "/operator/.factory/.parked/700",
            "control-plane snapshot: /operator/.factory/.parked/700",
        ),
    ],
)
def test_factory_supervision_records_and_reports_park_snapshot(
    tmp_path: Path,
    park_snapshot: str | None,
    expected_report: str,
) -> None:
    pytest.importorskip("mimir_cultivate")
    from mimir_cultivate.worklink.backends.feature_factory import parse_factory_status
    from mimir_cultivate.worklink.claims import ChainlinkClaims, ClaimRecord
    from mimir_cultivate.worklink.compute import ComputeResult, LaunchHandle
    from mimir_cultivate.worklink.factory_state import FactoryRunRecord, load_factory_record
    from mimir_cultivate.worklink.orchestrator import IssueContext, WorklinkRunner

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    handle = LaunchHandle("local_subprocess", "123", 456)
    wait_started = threading.Event()
    cancelled = asyncio.Event()
    waited: list[tuple[LaunchHandle, int]] = []
    lifecycle: list[tuple[str, LaunchHandle]] = []
    chainlink_calls: list[list[str]] = []

    class Compute:
        async def wait(self, selected: LaunchHandle, timeout_s: int) -> ComputeResult:
            waited.append((selected, timeout_s))
            wait_started.set()
            await cancelled.wait()
            return ComputeResult(-15, "debug output", "cancelled", handle=selected)

        def job_alive(self, selected: LaunchHandle) -> bool:
            return not cancelled.is_set()

        async def cancel(self, selected: LaunchHandle) -> None:
            lifecycle.append(("cancel", selected))
            cancelled.set()

        async def cleanup(self, selected: LaunchHandle) -> None:
            lifecycle.append(("cleanup", selected))

    class Backend:
        poll_interval_s = 0

        def status(self, *args: object, **kwargs: object) -> Any:
            assert wait_started.wait(1)
            return parse_factory_status(_factory_lifecycle_status(
                sandbox, status="needs-human", park_snapshot=park_snapshot,
            ).to_json())

        def heartbeat(self, *args: object, **kwargs: object) -> None:
            return None

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=tmp_path)._supervise_factory_070(
            issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
            claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
            claims=ChainlinkClaims(
                agent_id="agent",
                runner=lambda args: chainlink_calls.append(args) or cp(args),
            ),
            backend=Backend(),
            compute=Compute(),
            factory_record=FactoryRunRecord(
                run_id="700", issue_id=700, attempt=1, repository="owner/repo",
                base_ref="main", branch="epic/700", launcher="/opt/factory/bin/factory.js",
                sandbox=str(sandbox), session="session-1", handle=handle,
                status=None, observed_at=None, controller_phase="running",
            ),
            test_cmd="pytest -q",
            runner=lambda args: cp(args),
            started_at=datetime.now(UTC),
        )
    )

    assert result.status == "needs-human"
    retained = load_factory_record(tmp_path, "700")
    assert retained is not None
    assert retained.controller_phase == "parked"
    assert retained.status is not None
    assert retained.status.park_snapshot == park_snapshot
    comments = [call[4] for call in chainlink_calls if call[1:3] == ["issue", "comment"]]
    assert comments == [f"WORKLINK_BLOCKED {result.reason}"]
    assert expected_report in comments[0]
    assert waited and waited[0][0] == handle
    assert lifecycle == [("cancel", handle), ("cleanup", handle)]


@pytest.mark.parametrize(
    ("snapshot_published", "cancellation_stops_driver", "snapshot_fails"),
    [(True, True, False), (False, True, False), (False, True, True), (True, False, False)],
)
@pytest.mark.parametrize("idle", [False, True])
@pytest.mark.parametrize("contended", [False, True], ids=["uncontended", "contended"])
def test_factory_budget_expiry_kills_then_parks_and_verifies_snapshot(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    factory_clock: SimpleNamespace,
    snapshot_published: bool,
    cancellation_stops_driver: bool,
    snapshot_fails: bool,
    idle: bool,
    contended: bool,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.backends.feature_factory import FactoryRunLockContended

    sandbox = tmp_path / ".factory-sandboxes" / "700"
    sandbox.mkdir(parents=True)
    handle = LaunchHandle("local_subprocess", "123", 456)
    stopped = asyncio.Event()
    cancel_called = asyncio.Event()
    lifecycle: list[str] = []
    transitions: list[dict[str, object]] = []
    terminal_reasons: list[str] = []
    terminal_times: list[float] = []
    cancel_times: list[float] = []
    running_poll_times: list[float] = []
    pre_idle_boundary_observed = False
    parked = False
    parked_status_reads = 0
    running_status_reads = 0
    snapshot = str(tmp_path / ".factory" / ".parked" / "700")
    snapshot_calls: list[tuple[str, Path, str]] = []
    slices = tuple(
        {
            "id": f"slice-{index}", "status": value, "attempts": 1,
            "extra_attempts": 0, "retry_limit": 5,
        }
        for index, value in enumerate(
            ["merged"] * 9 + ["in-review"] + ["ready"] * 3,
            start=1,
        )
    )
    running = replace(
        _factory_lifecycle_status(sandbox, status="running"),
        next="observe-slice:be-retained-recovery-service",
        slices=slices,
        gates={
            "implementation": {
                "status": "passed",
                "at": None,
                "artifact": None,
                "reviewed_head": None,
            }
        },
    )

    class Claims:
        def heartbeat_issue(self, record: ClaimRecord) -> None:
            return None

        def transition_issue(self, *args: object, **kwargs: object) -> None:
            transitions.append(kwargs)

        def _issue_comments(self, issue_id: int, *, strict: bool = False) -> list[str]:
            return []

    class Compute:
        async def wait(self, selected: LaunchHandle, timeout_s: int) -> ComputeResult:
            await cancel_called.wait()
            if cancellation_stops_driver:
                return ComputeResult(-15, "", "cancelled", handle=selected)
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

        def job_alive(self, selected: LaunchHandle) -> bool:
            return not stopped.is_set()

        async def cancel(self, selected: LaunchHandle) -> None:
            lifecycle.append("cancel")
            cancel_times.append(factory_clock.now)
            cancel_called.set()
            if cancellation_stops_driver:
                stopped.set()

        async def cleanup(self, selected: LaunchHandle) -> None:
            lifecycle.append("cleanup")

    class Backend:
        poll_interval_s = 5

        def status(self, *args: object, **kwargs: object) -> Any:
            nonlocal parked_status_reads, running_status_reads
            # A live driver holds run.json through whole transitions; status
            # then times out on its 1s lock wait. That must never end the run.
            lock_timeout = FactoryRunLockContended(
                f"timed out waiting for run.json lock at {sandbox}/run-json.lock"
            )
            if not parked:
                running_status_reads += 1
                running_poll_times.append(factory_clock.now)
                if contended and running_status_reads % 2:
                    raise lock_timeout
                return running
            parked_status_reads += 1
            if contended and parked_status_reads == 1:
                raise lock_timeout
            return replace(
                running,
                status="needs-human",
                park_snapshot=(
                    snapshot
                    if snapshot_published or (snapshot_calls and not snapshot_fails)
                    else None
                ),
            )

        def heartbeat(self, *args: object, **kwargs: object) -> None:
            return None

        def terminal(
            self, run_id: str, status: str, *, reason: str, **kwargs: object
        ) -> None:
            nonlocal parked
            assert stopped.is_set(), "live driver was parked"
            lifecycle.append("terminal")
            terminal_reasons.append(reason)
            terminal_times.append(factory_clock.now)
            parked = True

        def snapshot(self, run_id: str, *, sandbox: Path, launcher: str) -> None:
            assert stopped.is_set() and parked
            lifecycle.append("snapshot")
            snapshot_calls.append((run_id, sandbox, launcher))
            if snapshot_fails:
                raise FactoryContractError("snapshot refused by factory")
            Path(snapshot).mkdir(parents=True)

    # Keep early lock-contention observations and every diagnostic window, but
    # do not turn two hours of simulated silence into 1,440 durable writes.
    idle_poll_times = [0.0, 5.0, 10.0, 15.0, *map(float, range(900, 7200, 900)), 7199.0, 7200.0]
    quiet_advances = iter(idle_poll_times[1:])

    async def advance(delay: float) -> None:
        nonlocal pre_idle_boundary_observed
        if idle and not cancel_called.is_set():
            assert delay == Backend.poll_interval_s
            if factory_clock.now == 7199.0:
                assert running_poll_times[-1] == 7199.0
                assert not parked and terminal_times == [] and snapshot_calls == []
                assert not stopped.is_set() and lifecycle == []
                pre_idle_boundary_observed = True
            target = next(quiet_advances, None)
            assert target is not None, "factory did not cancel and park at exactly 7200 seconds"
            assert target > factory_clock.now
            factory_clock.now = target
        else:
            factory_clock.now += delay
        await asyncio.sleep(0)

    monkeypatch.setattr(orchestrator, "_epic_run_timeout_s", lambda: 10000.0 if idle else 20.0)
    if idle:
        monkeypatch.setattr(orchestrator, "_epic_stale_heartbeat_s", lambda: 900.0)
    monkeypatch.setattr(orchestrator.asyncio, "sleep", advance)
    def run() -> WorklinkRunResult:
        return asyncio.run(
            WorklinkRunner(home=tmp_path, repo=tmp_path)._supervise_factory_070(
                issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
                claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
                claims=Claims(),
                backend=Backend(),
                compute=Compute(),
                factory_record=_factory_lifecycle_record(sandbox, handle),
                test_cmd="pytest -q",
                runner=lambda args: cp(args),
                started_at=datetime.now(UTC),
            )
        )

    if not cancellation_stops_driver:
        with pytest.raises(
            WorklinkError,
            match="factory driver survived cancellation before park",
        ):
            run()
        assert lifecycle == ["cancel", "cleanup"]
        assert terminal_reasons == []
        assert transitions == []
        if idle:
            assert pre_idle_boundary_observed
            assert running_poll_times == idle_poll_times
            assert cancel_times == [7200.0]
        return

    result = run()
    assert result.status == "needs-human"
    assert lifecycle == ["cancel", "terminal", *([] if snapshot_published else ["snapshot"]), "cleanup"]
    reason = terminal_reasons[0]
    if idle:
        assert pre_idle_boundary_observed
        assert running_poll_times == idle_poll_times
        assert running_status_reads == len(idle_poll_times)
        assert cancel_times == [7200.0]
        assert terminal_times == [7200.0]
        assert reason.startswith("factory driver idle: no progress since ")
        assert datetime.fromisoformat(
            reason.removeprefix("factory driver idle: no progress since ")
        ).tzinfo == UTC
    else:
        assert "budget exhausted at observe-slice:be-retained-recovery-service" in reason
        assert "9 of 13 slices merged, 1 in review, 3 pending" in reason
        assert "gates: implementation=passed" in reason
        assert f"factory resume 700 --session session-1 --repo {sandbox}" in reason
    retained = load_factory_record(tmp_path, "700")
    assert retained is not None and retained.controller_phase == "parked"
    assert retained.attempt == 1
    assert retained.controller_error is not None
    assert retained.controller_error.startswith(reason)
    assert retained.status is not None and retained.status.is_parked
    assert transitions[0]["status"] == "blocked"
    assert transitions[0]["attempt"] == 1
    from mimir_cultivate.worklink.dispatch_failures import dispatch_failure_state_dir, load_failure_state
    notices = list(load_failure_state(dispatch_failure_state_dir(tmp_path))["factory_transitions"].values())
    assert len(notices) == 1 and notices[0]["kind"] == "factory_needs_human"
    assert reason in notices[0]["reason"]
    report = str(transitions[0]["reason"])
    if not snapshot_fails:
        assert retained.status.park_snapshot == snapshot
        assert f"control-plane snapshot: {snapshot}" in report
        if not snapshot_published:
            assert snapshot_calls == [("700", sandbox, "/opt/factory/bin/factory.js")]
            assert Path(snapshot).is_dir()
            assert not (sandbox / ".factory" / ".parked" / "700").exists()
        else:
            assert snapshot_calls == []
    else:
        assert retained.status.park_snapshot is None
        assert "snapshot publication failed: snapshot refused by factory" in report
        assert "control-plane snapshot:" not in report

    if not snapshot_published and not snapshot_fails and not idle and not contended:
        # The compute double above has no OS process. Its synthetic shim PID
        # can exist on a host (and macOS has no /proc birth marker), so recovery
        # must observe the same owned lifecycle state as the compute double.
        def driver_alive(record: FactoryRunRecord) -> bool:
            assert record.handle == handle
            return not stopped.is_set()

        def driver_verified_dead(record: FactoryRunRecord) -> bool:
            assert record.handle == handle
            return stopped.is_set()

        monkeypatch.setattr(orchestrator, "factory_process_is_alive", driver_alive)
        monkeypatch.setattr(orchestrator, "factory_process_is_verified_dead", driver_verified_dead)
        _stub_factory_launch_identity(monkeypatch)
        _configure_opencode_oauth(tmp_path, monkeypatch)
        recovery_events: list[str] = []
        lock = {"value": "absent"}

        class RecoveryBackend(FeatureFactoryBackend):
            def status(self, *args: object, **kwargs: object) -> FactoryStatus:
                return _factory_lifecycle_status(
                    sandbox, status="running" if "resume" in recovery_events else "needs-human",
                    lock=lock["value"],
                    session=retained.session if lock["value"] == "fresh" else None,
                    park_snapshot=snapshot,
                )

            def lock(self, run_id: str, action: str, **kwargs: object) -> None:
                recovery_events.append(action)
                lock["value"] = "fresh" if action == "claim" else "absent"

            def resume(self, run_id: str, **kwargs: object) -> FactoryStatus:
                assert Path(snapshot).is_dir()
                recovery_events.append("resume")
                return self.status(run_id, **kwargs)

        class RecoveryCompute:
            async def launch(self, spec: WorkSpec) -> LaunchHandle:
                recovery_events.append("launch")
                return LaunchHandle("local_subprocess", "999999998", 2)

        async def supervise(self: WorklinkRunner, **kw: Any) -> WorklinkRunResult:
            recovery_events.append("supervise")
            return WorklinkRunResult(700, 1, "needs-human")

        monkeypatch.setattr(orchestrator, "_verify_factory_recovery_binding", lambda **kw: sandbox)
        monkeypatch.setattr(orchestrator, "_repo_remote_url", lambda *args, **kw: "https://github.com/owner/repo.git")
        monkeypatch.setattr(orchestrator, "_factory_checkout_repository", lambda *args: "owner/repo")
        monkeypatch.setattr(WorklinkRunner, "_supervise_factory_070", supervise)
        recovery = WorklinkRunner(home=tmp_path, repo=tmp_path)._recover_factory_070(
            issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
            claim_record=ClaimRecord(700, 2, "agent", datetime.now(UTC)),
            claims=Claims(), backend=RecoveryBackend(entrypoint=retained.launcher),
            compute=RecoveryCompute(), retained=retained, launcher=Path(retained.launcher),
            repo_slug="owner/repo", base="main", test_cmd="pytest -q",
            runner=lambda args: cp(args),
            work_item_json=orchestrator.render_work_item(
                IssueContext(700, "epic", "build", {"worklink:epic"}),
            ),
        )
        with pytest.raises(WorklinkError, match="legacy factory host"):
            asyncio.run(recovery)
        assert recovery_events == []


@pytest.mark.parametrize("run_id", ["700", "989"])
def test_factory_supervision_waits_for_manifest_then_proceeds(tmp_path: Path, run_id: str) -> None:
    sandbox = tmp_path / ".factory-sandboxes" / run_id
    sandbox.mkdir(parents=True)
    handle = LaunchHandle("local_subprocess", "123", 456)
    stopped = asyncio.Event()
    statuses = [
        parse_factory_status(
            {
                "run_id": run_id,
                "valid": False,
                "sandbox_path": str(sandbox),
                "error": "run.json does not exist",
            }
        ),
        replace(_factory_lifecycle_status(sandbox, status="needs-human"), run_id=run_id),
    ]

    class Compute:
        async def wait(self, selected: LaunchHandle, timeout_s: int) -> ComputeResult:
            await stopped.wait()
            return ComputeResult(-15, "", "cancelled", handle=selected)

        def job_alive(self, selected: LaunchHandle) -> bool:
            return not stopped.is_set()

        async def cancel(self, selected: LaunchHandle) -> None:
            stopped.set()

        async def cleanup(self, selected: LaunchHandle) -> None:
            return None

    class Backend:
        poll_interval_s = 0

        def status(self, *args: object, **kwargs: object) -> Any:
            if args[0] != run_id:
                pytest.fail(f"supervision addressed {args[0]}, expected {run_id}")
            return statuses.pop(0)

        def heartbeat(self, *args: object, **kwargs: object) -> None:
            assert args[0] == run_id
            return None

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=tmp_path)._supervise_factory_070(
            issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
            claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
            claims=_FactoryLifecycleClaims(),
            backend=Backend(),
            compute=Compute(),
            factory_record=replace(_factory_lifecycle_record(sandbox, handle), run_id=run_id,
                source_reference=_SOURCE_URL if run_id == "989" else None),
            test_cmd="pytest -q",
            runner=lambda args: cp(args),
            started_at=datetime.now(UTC),
        )
    )

    assert result.status == "needs-human"
    assert statuses == []


def test_factory_supervision_tolerates_run_lock_contention_before_first_status(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A contended first read is not an observation; supervision waits and proceeds."""
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.backends.feature_factory import FactoryRunLockContended

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    handle = LaunchHandle("local_subprocess", "123", 456)
    stopped = asyncio.Event()
    events: list[tuple[str, dict[str, object]]] = []
    contended = FactoryRunLockContended(f"timed out waiting for run.json lock at {sandbox}/run-json.lock")
    statuses: list[Any] = [
        contended,
        contended,
        _factory_lifecycle_status(sandbox, status="running"),
        contended,
        _factory_lifecycle_status(sandbox, status="needs-human"),
    ]

    class Compute:
        async def wait(self, selected: LaunchHandle, timeout_s: int) -> ComputeResult:
            await stopped.wait()
            return ComputeResult(-15, "", "cancelled", handle=selected)

        def job_alive(self, selected: LaunchHandle) -> bool:
            return not stopped.is_set()

        async def cancel(self, selected: LaunchHandle) -> None:
            stopped.set()

        async def cleanup(self, selected: LaunchHandle) -> None:
            return None

    class Backend:
        poll_interval_s = 0

        def status(self, *args: object, **kwargs: object) -> Any:
            next_status = statuses.pop(0)
            if isinstance(next_status, Exception):
                raise next_status
            return next_status

        def heartbeat(self, *args: object, **kwargs: object) -> None:
            return None

    monkeypatch.setattr(
        orchestrator, "_log_event",
        lambda event, **fields: events.append((event, fields)),
    )
    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=tmp_path)._supervise_factory_070(
            issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
            claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
            claims=_FactoryLifecycleClaims(),
            backend=Backend(),
            compute=Compute(),
            factory_record=_factory_lifecycle_record(sandbox, handle),
            test_cmd="pytest -q",
            runner=lambda args: cp(args),
            started_at=datetime.now(UTC),
        )
    )

    assert result.status == "needs-human"
    assert statuses == []
    contention = [fields for event, fields in events if event == "worklink_factory_status_contended"]
    # One event per contention episode, not per poll.
    assert contention == [
        {"issue_id": 700, "run_id": "700", "attempt": 1},
        {"issue_id": 700, "run_id": "700", "attempt": 1},
    ]


def test_factory_supervision_survives_contended_heartbeat_and_skips_it_on_reused_status(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """refreshSessionLock takes the same run-state lock; contention there is no fault either."""
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.backends.feature_factory import FactoryRunLockContended

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    handle = LaunchHandle("local_subprocess", "123", 456)
    stopped = asyncio.Event()
    calls: list[str] = []
    events: list[str] = []
    lock_timeout = f"timed out waiting for run.json lock at {sandbox}/run-json.lock"
    running = _factory_lifecycle_status(sandbox, status="running")
    assert running.lock == "fresh" and running.lock_session == "session-1"
    statuses: list[Any] = [running, FactoryRunLockContended(lock_timeout), running,
                           _factory_lifecycle_status(sandbox, status="needs-human")]

    class Compute:
        async def wait(self, selected: LaunchHandle, timeout_s: int) -> ComputeResult:
            await stopped.wait()
            return ComputeResult(-15, "", "cancelled", handle=selected)

        def job_alive(self, selected: LaunchHandle) -> bool:
            return not stopped.is_set()

        async def cancel(self, selected: LaunchHandle) -> None:
            calls.append("cancel")
            stopped.set()

        async def cleanup(self, selected: LaunchHandle) -> None:
            return None

    class Backend:
        poll_interval_s = 0

        def status(self, *args: object, **kwargs: object) -> Any:
            next_status = statuses.pop(0)
            if isinstance(next_status, Exception):
                calls.append("status:contended")
                raise next_status
            calls.append(f"status:{next_status.status}")
            return next_status

        def heartbeat(self, *args: object, **kwargs: object) -> None:
            # The live driver holds the lock through its transition.
            calls.append("heartbeat:contended")
            raise FactoryRunLockContended(lock_timeout)

    monkeypatch.setattr(orchestrator, "_log_event", lambda event, **fields: events.append(event))
    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=tmp_path)._supervise_factory_070(
            issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
            claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
            claims=_FactoryLifecycleClaims(),
            backend=Backend(),
            compute=Compute(),
            factory_record=replace(_factory_lifecycle_record(sandbox, handle), session="session-1"),
            test_cmd="pytest -q",
            runner=lambda args: cp(args),
            started_at=datetime.now(UTC),
        )
    )

    assert result.status == "needs-human"
    assert statuses == []
    # No cancellation while the driver held the lock, and no heartbeat on the
    # reused (contended) observation.
    assert calls[: calls.index("status:needs-human")] == [
        "status:running", "heartbeat:contended",
        "status:contended",
        "status:running", "heartbeat:contended",
    ]
    assert "cancel" not in calls[: calls.index("status:needs-human")]
    assert "worklink_factory_status_contended" in events


def test_factory_executor_exit_retains_scrubbed_tail_and_record_pointer(
    tmp_path: Path,
) -> None:
    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    handle = LaunchHandle("local_subprocess", "123", 456)
    cleaned: list[LaunchHandle] = []

    class Compute:
        async def wait(self, selected: LaunchHandle, timeout_s: int) -> ComputeResult:
            return ComputeResult(
                23,
                "executor stdout tail",
                "api_key=super-secret-value\nexecutor captured tail",
                handle=selected,
                command=("opencode", "run"),
            )

        def job_alive(self, selected: LaunchHandle) -> bool:
            return False

        async def cancel(self, selected: LaunchHandle) -> None:
            raise AssertionError("exited executor was cancelled")

        async def cleanup(self, selected: LaunchHandle) -> None:
            cleaned.append(selected)

    class Backend:
        poll_interval_s = 0

        def status(self, *args: object, **kwargs: object) -> Any:
            return _factory_lifecycle_status(sandbox, status="running")

        def heartbeat(self, *args: object, **kwargs: object) -> None:
            return None

        def terminal(self, *args: object, **kwargs: object) -> None:
            raise AssertionError("dead process must take the existing failure path")

    with pytest.raises(WorklinkError, match="OpenCode host stopped"):
        asyncio.run(
            WorklinkRunner(home=tmp_path, repo=tmp_path)._supervise_factory_070(
                issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
                claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
                claims=object(),
                backend=Backend(),
                compute=Compute(),
                factory_record=_factory_lifecycle_record(sandbox, handle),
                test_cmd="pytest -q",
                runner=lambda args: cp(args),
                started_at=datetime.now(UTC),
            )
        )

    retained = load_factory_record(tmp_path, "700")
    assert retained is not None
    assert retained.controller_phase == "running"
    assert retained.transcript is not None
    transcript_path = Path(retained.transcript)
    assert transcript_path.parent == tmp_path / "state" / "worklink" / "transcripts"
    transcript = json.loads(transcript_path.read_text(encoding="utf-8"))
    assert transcript["exit_code"] == 23
    assert transcript["status"] == "failed"
    assert transcript["stderr"].endswith("executor captured tail")
    assert "super-secret-value" not in transcript["stderr"]
    assert cleaned == [handle]


@pytest.fixture
def factory_clock(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    clock = SimpleNamespace(now=0.0)
    # Replace only the supervisor's clock lookup, not the event loop's timers.
    local_asyncio = SimpleNamespace(**vars(asyncio))
    local_asyncio.get_running_loop = lambda: SimpleNamespace(time=lambda: clock.now)
    monkeypatch.setattr(orchestrator, "asyncio", local_asyncio)
    return clock


def _run_factory_progress_case(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    factory_clock: SimpleNamespace,
    *,
    writes: tuple[tuple[float, str, str], ...] = (),
    transcript_writes: tuple[tuple[float, str], ...] = (),
    stop_at: float,
    rewrite: tuple[str, str] | None = None,
) -> tuple[dict[str, Any], list[tuple[str, dict[str, Any]]], WorklinkRunResult | None]:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.dispatch_failures import (
        dispatch_failure_state_dir,
        load_failure_state,
    )

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    if rewrite is not None:
        path = sandbox / rewrite[0]
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(rewrite[1], encoding="utf-8")
    handle = LaunchHandle("local_subprocess", "123", 456)
    stopped = asyncio.Event()
    events: list[tuple[str, dict[str, Any]]] = []
    pending = list(writes)
    pending_transcript = list(transcript_writes)
    transcript = (
        tmp_path
        / "state"
        / "worklink"
        / "transcripts"
        / "feature_factory-700-a1-fixture.stderr.log"
    )
    transcript.parent.mkdir(parents=True)
    transcript.touch(mode=0o600)
    running = _factory_lifecycle_status(sandbox, status="running")
    parked = _factory_lifecycle_status(sandbox, status="needs-human", park_snapshot="snapshot")
    parked_by_controller = False

    class CaseFinished(BaseException):
        pass

    class Compute:
        async def wait(self, selected: LaunchHandle, timeout_s: int) -> ComputeResult:
            await stopped.wait()
            return ComputeResult(-15, "", "cancelled", handle=selected)

        def job_alive(self, selected: LaunchHandle) -> bool:
            return not stopped.is_set()

        async def cancel(self, selected: LaunchHandle) -> None:
            stopped.set()

        async def cleanup(self, selected: LaunchHandle) -> None:
            return None

    class Backend:
        poll_interval_s = 60

        def status(self, *args: object, **kwargs: object) -> Any:
            if factory_clock.now >= stop_at:
                raise CaseFinished
            return parked if parked_by_controller else running

        def heartbeat(self, *args: object, **kwargs: object) -> None:
            return None

        def terminal(self, run_id: str, status: str, *, reason: str, **kwargs: object) -> None:
            nonlocal parked_by_controller
            assert (run_id, status) == ("700", "needs-human")
            assert reason.startswith("factory driver idle: no progress since ")
            parked_by_controller = True

    async def advance(delay: float) -> None:
        factory_clock.now += delay
        while pending and pending[0][0] <= factory_clock.now:
            _, relative, content = pending.pop(0)
            path = sandbox / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding="utf-8")
        while pending_transcript and pending_transcript[0][0] <= factory_clock.now:
            _, content = pending_transcript.pop(0)
            with transcript.open("a", encoding="utf-8") as stream:
                stream.write(content)
        if rewrite is not None:
            (sandbox / rewrite[0]).write_text(rewrite[1], encoding="utf-8")
        await asyncio.sleep(0)

    monkeypatch.delenv("MIMIR_FACTORY_STALE_HEARTBEAT_S", raising=False)
    monkeypatch.setenv("MIMIR_FACTORY_RUN_TIMEOUT_S", str(stop_at + 900))
    monkeypatch.setattr(orchestrator.asyncio, "sleep", advance)
    monkeypatch.setattr(orchestrator, "save_factory_record", lambda *args: None)
    monkeypatch.setattr(
        orchestrator, "_log_event", lambda name, **fields: events.append((name, fields))
    )

    result = None
    try:
        result = asyncio.run(
            WorklinkRunner(home=tmp_path, repo=tmp_path)._supervise_factory_070(
                issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
                claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
                claims=_FactoryLifecycleClaims(),
                backend=Backend(),
                compute=Compute(),
                factory_record=_factory_lifecycle_record(sandbox, handle),
                test_cmd="pytest -q",
                runner=lambda args: cp(args),
                started_at=datetime.now(UTC),
                autonomous=True,
            )
        )
    except CaseFinished:
        pass
    return load_failure_state(dispatch_failure_state_dir(tmp_path)), events, result


@pytest.mark.parametrize(
    ("occurrence", "writes", "transcript_writes", "stop_at"),
    [
        (
            "attempt-5-23-22",
            (
                (1740, "research-map.md", "research complete"),
                (2460, "technical-brief.md", "brief complete"),
                (3660, "validation-report.md", "validation complete"),
            ),
            tuple((at, f"attempt 5 activity at {at}\n") for at in range(840, 3721, 840)),
            3720,
        ),
        (
            "attempt-9-21-38",
            (),
            tuple((at, f"attempt 9 activity at {at}\n") for at in range(840, 10801, 840)),
            10800,
        ),
    ],
)
def test_factory_1783_progress_does_not_create_incident_or_alert(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    factory_clock: SimpleNamespace,
    occurrence: str,
    writes: tuple[tuple[float, str, str], ...],
    transcript_writes: tuple[tuple[float, str], ...],
    stop_at: float,
) -> None:
    from mimir_cultivate.worklink.dispatch_failures import (
        dispatch_failure_state_dir,
        pending_failure_alerts,
    )

    state, _, result = _run_factory_progress_case(
        tmp_path,
        monkeypatch,
        factory_clock,
        writes=writes,
        transcript_writes=transcript_writes,
        stop_at=stop_at,
    )

    assert occurrence
    assert state.get("issues", {}).get("700") is None
    assert result is None
    assert pending_failure_alerts(dispatch_failure_state_dir(tmp_path)) == (set(), [])


@pytest.mark.parametrize("stale_after", [900.0, 1800.0])
def test_factory_alive_without_activity_parks_at_separate_idle_threshold(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    factory_clock: SimpleNamespace,
    stale_after: float,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    monkeypatch.setattr(orchestrator, "_epic_stale_heartbeat_s", lambda: stale_after)
    idle_after = max(7200.0, 8 * stale_after)
    state, events, result = _run_factory_progress_case(
        tmp_path, monkeypatch, factory_clock, stop_at=idle_after + 900
    )
    assert result is not None and result.status == "needs-human"
    assert result.reason is not None and result.reason.startswith(
        "factory driver idle: no progress since "
    )
    assert factory_clock.now == idle_after
    assert state.get("issues", {}).get("700") is None
    assert [name for name, _ in events if "stale_status" in name] == [
        "worklink_factory_stale_status", "worklink_factory_stale_status_ended"
    ]


def test_factory_long_silent_generation_is_not_parked_or_reported_as_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    factory_clock: SimpleNamespace,
) -> None:
    from mimir_cultivate.worklink.dispatch_failures import (
        dispatch_failure_state_dir,
        pending_failure_alerts,
    )

    state, events, result = _run_factory_progress_case(
        tmp_path, monkeypatch, factory_clock, stop_at=3660
    )
    # Four diagnostic windows without a transcript write or an exit marker is
    # still compatible with a healthy long model generation.
    assert factory_clock.now == 3660
    assert result is None
    assert state.get("issues", {}).get("700") is None
    assert pending_failure_alerts(dispatch_failure_state_dir(tmp_path)) == (set(), [])
    stale = [name for name, _ in events if "stale_status" in name]
    assert stale == ["worklink_factory_stale_status", "worklink_factory_stale_status_ended"]


def test_factory_logging_without_productivity_runs_to_its_budget(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    factory_clock: SimpleNamespace,
) -> None:
    state, _, result = _run_factory_progress_case(
        tmp_path,
        monkeypatch,
        factory_clock,
        transcript_writes=((840, "still reasoning\n"), (1740, "still reasoning\n")),
        stop_at=1860,
        rewrite=("plan/plan.md", "same incomplete step"),
    )

    assert state.get("issues", {}).get("700") is None
    assert result is None


def test_factory_unreadable_work_snapshot_does_not_prevent_idle_park(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    factory_clock: SimpleNamespace,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    monkeypatch.setattr(orchestrator, "_factory_work_snapshot", lambda _sandbox: None)
    state, _, result = _run_factory_progress_case(
        tmp_path, monkeypatch, factory_clock, stop_at=8100
    )
    assert result is not None and result.status == "needs-human"
    assert state.get("issues", {}).get("700") is None


def test_factory_transcript_snapshot_requires_controller_read_access(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "transcripts"
    root.mkdir()
    transcript = root / "feature_factory-700-a1-fixture.stderr.log"
    transcript.write_text("model output", encoding="utf-8")
    transcript.chmod(0o600)

    assert _factory_transcript_snapshot(root, 700, 1) == {
        transcript.name: len(b"model output")
    }

    real_open = Path.open

    def unreadable(path: Path, *args: Any, **kwargs: Any) -> Any:
        if path == transcript:
            raise PermissionError("not readable by controller")
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", unreadable)
    assert _factory_transcript_snapshot(root, 700, 1) == {}
    assert _factory_transcript_snapshot(root, 701, 1) == {}


def test_factory_work_advance_keeps_driver_active(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    factory_clock: SimpleNamespace,
) -> None:
    from mimir_cultivate.worklink.dispatch_failures import (
        dispatch_failure_state_dir,
        pending_failure_alerts,
    )

    state, events, result = _run_factory_progress_case(
        tmp_path,
        monkeypatch,
        factory_clock,
        writes=((840, "validation-report.md", "now complete"), (1740, "review.md", "done")),
        stop_at=1920,
    )

    assert state.get("issues", {}).get("700") is None
    assert result is None
    assert pending_failure_alerts(dispatch_failure_state_dir(tmp_path)) == (set(), [])
    ended = [fields for name, fields in events if name.endswith("stale_status_ended")]
    assert ended == []


def test_factory_work_snapshot_does_not_depend_on_private_run_state(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    private = sandbox / ".factory" / "700" / "run.json"
    artifact = sandbox / ".factory" / "700" / "artifacts" / "technical-brief.md"
    artifact.parent.mkdir(parents=True)
    private.write_text('{"status": "running"}', encoding="utf-8")
    artifact.write_text("first", encoding="utf-8")
    real_open = Path.open

    def controller_open(path: Path, *args: Any, **kwargs: Any) -> Any:
        if path == private:
            raise PermissionError("worker-owned 0600 state")
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", controller_open)
    first = orchestrator._factory_work_snapshot(sandbox)
    with real_open(private, "w", encoding="utf-8") as stream:
        stream.write('{"status": "different"}')
    assert orchestrator._factory_work_snapshot(sandbox) == first
    artifact.write_text("second", encoding="utf-8")
    assert orchestrator._factory_work_snapshot(sandbox) != first


@pytest.mark.parametrize("terminal", ["result", "exception"])
def test_run_worklink_epic_supersedes_stall_with_terminal_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    factory_clock: SimpleNamespace,
    terminal: str,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.dispatch_failures import dispatch_failure_state_dir, load_failure_state

    original_supervise = WorklinkRunner._supervise_factory_070
    real_sleep = asyncio.sleep
    stopped = asyncio.Event()
    status_calls = 0

    async def advance(delay: float) -> None:
        factory_clock.now += max(delay, 1.1)
        await real_sleep(0)

    class Compute:
        async def wait(self, handle: LaunchHandle, timeout_s: int) -> ComputeResult:
            await stopped.wait()
            return ComputeResult(-15, "", "cancelled", handle=handle)

        def job_alive(self, handle: LaunchHandle) -> bool:
            return not stopped.is_set()

        async def cancel(self, handle: LaunchHandle) -> None:
            stopped.set()

        async def cleanup(self, handle: LaunchHandle) -> None:
            return None

    class Backend:
        poll_interval_s = 1

        def __init__(self, record: FactoryRunRecord) -> None:
            self.record = record

        def status(self, *args: object, **kwargs: object) -> Any:
            nonlocal status_calls
            status_calls += 1
            running = replace(
                _factory_lifecycle_status(Path(self.record.sandbox), status="running"),
                run_id=self.record.run_id,
                branch=self.record.branch,
                lock_session=self.record.session,
            )
            if status_calls <= 2 or terminal == "timeout":
                return running
            if terminal == "exception" and status_calls == 3:
                raise WorklinkError("factory terminal exception")
            if status_calls == 3:
                return replace(running, next="review")
            return replace(running, status="blocked")

        def heartbeat(self, *args: object, **kwargs: object) -> None:
            return None

    async def supervise_actual(**kwargs: Any) -> WorklinkRunResult:
        supervisor = kwargs.pop("_supervisor")
        record = kwargs["factory_record"]
        assert isinstance(supervisor, WorklinkRunner)
        assert isinstance(record, FactoryRunRecord)
        kwargs["backend"] = Backend(record)
        kwargs["compute"] = Compute()
        return await original_supervise(supervisor, **kwargs)

    async def failed_result(
        self: WorklinkRunner, **kwargs: object,
    ) -> WorklinkRunResult:
        record = kwargs["factory_record"]
        assert isinstance(record, FactoryRunRecord)
        return WorklinkRunResult(
            700,
            record.attempt,
            "failed",
            checkout=Path(record.sandbox),
            branch=record.branch,
            reason="factory terminal failed",
        )

    monkeypatch.setattr(orchestrator.asyncio, "sleep", advance)
    monkeypatch.setattr(orchestrator, "_epic_stale_heartbeat_s", lambda: 5.0)
    monkeypatch.setattr(
        orchestrator,
        "_epic_run_timeout_s",
        lambda: 2.5 if terminal == "timeout" else 10.0,
    )
    monkeypatch.setattr(WorklinkRunner, "_finish_factory_070", failed_result)

    result, _, _, _ = _run_factory_preflight_case(
        tmp_path,
        monkeypatch,
        credentials={"GITHUB_TOKEN": "github-token"},
        autonomous=True,
        outcome="completed",
        terminal=supervise_actual,
        sync_entrypoint=True,
    )

    assert result.status == "failed"
    incident = load_failure_state(dispatch_failure_state_dir(tmp_path))["issues"]["700"]
    assert incident["active"] is True
    assert incident["terminal_error"] != "factory emitted no liveness signals"
    if terminal == "result":
        assert incident["terminal_error"] == "factory terminal failed"
        assert status_calls == 4
    elif terminal == "exception":
        assert incident["terminal_error"] == "factory terminal failed"
        assert status_calls == 4
    else:
        assert "factory exceeded run timeout" in incident["terminal_error"]


def test_real_factory_stall_ledger_failure_retains_claim_and_run_state(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    factory_clock: SimpleNamespace,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    original_supervise = WorklinkRunner._supervise_factory_070
    stopped = asyncio.Event()
    writes: list[str] = []
    lifecycle: list[str] = []
    releases: list[str] = []
    scans: list[str] = []
    status_calls = 0

    async def advance(delay: float) -> None:
        factory_clock.now += max(delay, 1.1)
        await asyncio.sleep(0)

    class Compute:
        async def wait(self, handle: LaunchHandle, timeout_s: int) -> ComputeResult:
            await stopped.wait()
            return ComputeResult(-15, "", "cancelled", handle=handle)

        def job_alive(self, handle: LaunchHandle) -> bool:
            return not stopped.is_set()

        async def cancel(self, handle: LaunchHandle) -> None:
            lifecycle.append("cancel")
            stopped.set()

        async def cleanup(self, handle: LaunchHandle) -> None:
            lifecycle.append("cleanup")

    class Backend:
        poll_interval_s = 1

        def __init__(self, record: FactoryRunRecord) -> None:
            self.record = record

        def status(self, *args: object, **kwargs: object) -> Any:
            nonlocal status_calls
            status_calls += 1
            return replace(
                _factory_lifecycle_status(Path(self.record.sandbox), status="running"),
                run_id=self.record.run_id,
                branch=self.record.branch,
                lock_session=self.record.session,
            )

        def heartbeat(self, *args: object, **kwargs: object) -> None:
            return None

        def terminal(self, *args: object, **kwargs: object) -> None:
            raise WorklinkError("factory terminal exception")

    async def supervise_actual(**kwargs: Any) -> WorklinkRunResult:
        supervisor = kwargs.pop("_supervisor")
        kwargs["backend"] = Backend(kwargs["factory_record"])
        kwargs["compute"] = Compute()
        return await original_supervise(supervisor, **kwargs)

    def disk_failure(**kwargs: Any) -> None:
        writes.append(str(kwargs["error"]))
        raise OSError("disk full")

    monkeypatch.setattr(orchestrator.asyncio, "sleep", advance)
    monkeypatch.setattr(orchestrator, "_epic_stale_heartbeat_s", lambda: 5.0)
    monkeypatch.setattr(orchestrator, "_epic_run_timeout_s", lambda: 10.0)
    monkeypatch.setattr(orchestrator, "_record_run_failure", disk_failure)
    monkeypatch.setattr(
        orchestrator, "clear_run_state",
        lambda *_args, **_kwargs: lifecycle.append("clear_run_state"),
    )

    with pytest.raises(OSError, match="disk full"):
        _run_factory_preflight_case(
            tmp_path,
            monkeypatch,
            credentials={"GITHUB_TOKEN": "github-token"},
            autonomous=True,
            outcome="completed",
            terminal=supervise_actual,
            on_release=lambda: releases.append("release"),
            release_signals=scans,
        )

    # Incident persistence failure retains the claim and run state.
    assert status_calls == 6  # Includes post-cancellation factory requalification.
    assert writes == ["factory terminal exception"]
    assert lifecycle == ["cancel", "cleanup"]
    assert releases == []
    assert scans == []
    retained = load_factory_record(tmp_path, "chainlink-700")
    assert retained is not None
    assert retained.transcript is not None
    assert Path(retained.transcript).is_file()


def test_factory_live_transcript_prevents_idle_park(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    factory_clock: SimpleNamespace,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    handle = LaunchHandle("local_subprocess", "123", 456)
    stopped = asyncio.Event()
    lifecycle: list[str] = []
    events: list[tuple[str, dict[str, Any]]] = []
    delays: list[float] = []
    claim_heartbeats: list[ClaimRecord] = []
    running = _factory_lifecycle_status(sandbox, status="running")
    changed = replace(running, next="review")
    transcript = tmp_path / "state" / "worklink" / "transcripts" / "feature_factory-700-a1-live.stderr.log"
    transcript.parent.mkdir(parents=True)

    class Compute:
        async def wait(self, selected: LaunchHandle, timeout_s: int) -> ComputeResult:
            await stopped.wait()
            return ComputeResult(-15, "", "cancelled", handle=selected)

        def job_alive(self, selected: LaunchHandle) -> bool:
            return not stopped.is_set()

        async def cancel(self, selected: LaunchHandle) -> None:
            lifecycle.append("cancel")
            stopped.set()

        async def cleanup(self, selected: LaunchHandle) -> None:
            lifecycle.append("cleanup")

    class Backend:
        poll_interval_s = 1
        status_calls = 0
        heartbeat_calls = 0

        def status(self, *args: object, **kwargs: object) -> Any:
            self.status_calls += 1
            assert factory_clock.now <= 4000
            if factory_clock.now == 4000:
                return _factory_lifecycle_status(sandbox, status="needs-human")
            return running if factory_clock.now < 2000 else changed

        def heartbeat(self, *args: object, **kwargs: object) -> None:
            self.heartbeat_calls += 1

    class Claims(_FactoryLifecycleClaims):
        def heartbeat_issue(self, record: ClaimRecord) -> None:
            claim_heartbeats.append(record)

    async def advance(delay: float) -> None:
        delays.append(delay)
        factory_clock.now += delay
        with transcript.open("a", encoding="utf-8") as stream:
            stream.write("driver activity\n")
        await asyncio.sleep(0)

    monkeypatch.delenv("MIMIR_FACTORY_STALE_HEARTBEAT_S", raising=False)
    monkeypatch.setenv(
        "MIMIR_FACTORY_RUN_TIMEOUT_S",
        "4301",
    )
    monkeypatch.setattr(orchestrator.asyncio, "sleep", advance)
    monkeypatch.setattr(orchestrator, "save_factory_record", lambda *args: None)
    monkeypatch.setattr(
        orchestrator, "_log_event", lambda name, **fields: events.append((name, fields))
    )
    backend = Backend()
    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=tmp_path)._supervise_factory_070(
            issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
            claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
            claims=Claims(),
            backend=backend,
            compute=Compute(),
            factory_record=_factory_lifecycle_record(sandbox, handle),
            test_cmd="pytest -q",
            runner=lambda args: cp(args),
            started_at=datetime.now(UTC),
            autonomous=True,
        )
    )
    assert result.status == "needs-human"

    stale_events = [(name, fields) for name, fields in events if "stale_status" in name]
    assert stale_events == []
    assert backend.status_calls == backend.heartbeat_calls == 4001
    assert delays == [1.0] * 4000
    assert len(claim_heartbeats) == 4000
    assert lifecycle == ["cancel", "cleanup"]
    from mimir_cultivate.worklink.dispatch_failures import (
        dispatch_failure_state_dir,
        load_failure_state,
        pending_failure_alerts,
    )

    assert load_failure_state(dispatch_failure_state_dir(tmp_path)).get("issues", {}).get("700") is None
    assert pending_failure_alerts(dispatch_failure_state_dir(tmp_path)) == (set(), [])


@pytest.mark.parametrize("failure", ["status", "parse", "binding", "heartbeat", "persistence", "snapshot", "persistent"])
def test_factory_supervision_keeps_polling_after_controller_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
    factory_clock: SimpleNamespace,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    handle = LaunchHandle("local_subprocess", "123", 456)
    stopped = asyncio.Event()
    lifecycle: list[str] = []
    events: list[tuple[str, dict[str, Any]]] = []
    incidents: list[dict[str, Any]] = []
    status_calls = 0

    class Compute:
        async def wait(self, selected: LaunchHandle, timeout_s: int) -> ComputeResult:
            await stopped.wait()
            return ComputeResult(-15, "", "cancelled", handle=selected)

        def job_alive(self, selected: LaunchHandle) -> bool:
            return not stopped.is_set()

        async def cancel(self, selected: LaunchHandle) -> None:
            assert status_calls >= (32 if failure == "persistent" else 3)
            lifecycle.append("cancel")
            stopped.set()

        async def cleanup(self, selected: LaunchHandle) -> None:
            lifecycle.append("cleanup")

    class Backend:
        poll_interval_s = 0.01

        def status(self, *args: object, **kwargs: object) -> Any:
            nonlocal status_calls
            status_calls += 1
            if status_calls == 2 and failure == "status":
                raise RuntimeError("control command failed")
            if status_calls == 2 and failure == "parse":
                raise ValueError("malformed status")
            if failure == "persistent" and 2 <= status_calls <= 31:
                raise RuntimeError("control command failed")
            if status_calls == 2 and failure == "binding":
                return replace(_factory_lifecycle_status(sandbox, status="running"), valid=False)
            return _factory_lifecycle_status(
                sandbox, status="needs-human" if status_calls >= (32 if failure == "persistent" else 3) else "running",
            )

        def heartbeat(self, *args: object, **kwargs: object) -> None:
            if failure == "heartbeat" and status_calls == 2:
                raise RuntimeError("heartbeat failed")

    if failure == "persistence":
        original_save = orchestrator.save_factory_record
        def save(home: Path, record: FactoryRunRecord) -> Any:
            if status_calls == 2:
                raise OSError("persist failed")
            return original_save(home, record)
        monkeypatch.setattr(
            orchestrator,
            "save_factory_record",
            save,
        )
    if failure == "snapshot":
        snapshot_calls = 0

        def snapshot(path: Path) -> bytes:
            nonlocal snapshot_calls
            snapshot_calls += 1
            if snapshot_calls == 1:
                raise OSError("work snapshot failed")
            return b"unchanged"

        monkeypatch.setattr(orchestrator, "_factory_work_snapshot", snapshot)
    monkeypatch.setattr(orchestrator, "_log_event", lambda name, **kw: events.append((name, kw)))
    async def finish(self: WorklinkRunner, **kw: Any) -> WorklinkRunResult:
        return WorklinkRunResult(700, 1, "needs-human")
    monkeypatch.setattr(WorklinkRunner, "_finish_factory_070", finish)
    owner = SimpleNamespace(record=lambda **kw: incidents.append(kw), release=lambda **kw: None)
    result = asyncio.run(
            WorklinkRunner(home=tmp_path, repo=tmp_path, _incident_owner=owner)._supervise_factory_070(
                issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
                claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
                claims=object(),
                backend=Backend(),
                compute=Compute(),
                factory_record=_factory_lifecycle_record(sandbox, handle),
                test_cmd="pytest -q",
                runner=lambda args: cp(args),
                started_at=datetime.now(UTC),
            )
        )
    assert result.status == "needs-human"
    assert status_calls == (32 if failure == "persistent" else 3)
    errors = [fields for name, fields in events if name == "worklink_factory_supervision_error"]
    assert len(errors) == 1
    assert errors[0]["error_class"] == (
        "OSError" if failure in {"persistence", "snapshot"} else
        "WorklinkError" if failure == "binding" else
        "ValueError" if failure == "parse" else "RuntimeError"
    )
    assert len(incidents) == (1 if failure == "persistent" else 0)
    if incidents:
        assert incidents[0]["terminal"] is False
        assert "control command failed" in incidents[0]["error"]
    assert lifecycle == ["cancel", "cleanup"]


@pytest.mark.parametrize("wrapped", [False, True])
def test_factory_unreachable_control_fails_once_and_clears_in_progress(tmp_path, monkeypatch, wrapped):
    import mimir_cultivate.worklink.orchestrator as orchestrator

    supervise = WorklinkRunner._supervise_factory_070
    transition = ChainlinkClaims.transition_issue
    record_failure = orchestrator._record_run_failure
    unreachable = "/home/mimir/venv/bin/python3"
    denied = PermissionError(13, "Permission denied", unreachable)
    failure = RuntimeError(f"worklink_factory_reap_refused: PermissionError: {denied}") if wrapped else denied
    polls = []
    lifecycle = []
    incidents = []

    def record(**kwargs):
        retained = load_factory_record(tmp_path, "chainlink-700")
        assert retained is not None and retained.children_reaped
        incidents.append(kwargs)
        return record_failure(**kwargs)

    monkeypatch.setattr(orchestrator, "_record_run_failure", record)

    async def terminal(_supervisor, **kwargs):
        stopped = asyncio.Event()
        current = replace(kwargs["factory_record"], children_reaped=False)
        Path(current.sandbox).mkdir(parents=True, exist_ok=True)
        save_factory_record(tmp_path, current)

        class Compute:
            async def wait(self, handle, timeout_s):
                await stopped.wait()
                return ComputeResult(-15, "", "cancelled", handle=handle, children_reaped=True)

            def job_alive(self, handle):
                return not stopped.is_set() and len(polls) <= 1

            async def cancel(self, handle):
                assert handle == current.handle
                lifecycle.append("cancel")
                stopped.set()

            async def cleanup(self, handle):
                lifecycle.append("cleanup")

        class Factory:
            poll_interval_s = 0.001

            def status(self, *args, **values):
                polls.append(True)
                assert len(polls) == 1, "permission failures must not enter a polling loop"
                raise failure

        claims = kwargs["claims"]
        monkeypatch.setattr(claims, "transition_issue", lambda *a, **kw: transition(claims, *a, **kw))
        kwargs.update(factory_record=current, compute=Compute(), backend=Factory())
        return await supervise(_supervisor, **kwargs)

    result, launched, _, commands = _run_factory_preflight_case(
        tmp_path, monkeypatch, credentials={"GITHUB_TOKEN": "github-token"},
        autonomous=True, outcome="completed", terminal=terminal,
    )
    assert result.status == "failed" and unreachable in result.reason, result
    assert len(launched) == len(polls) == len(incidents) == 1
    assert lifecycle == ["cancel", "cleanup"]
    assert incidents[0]["failure_kind"] == "operator_required"
    assert unreachable in incidents[0]["error"]
    retained = load_factory_record(tmp_path, "chainlink-700")
    assert retained.controller_phase == "failed" and unreachable in retained.controller_error
    assert any(cmd[:4] == ["chainlink", "issue", "unlabel", "700"]
               and cmd[-1] == "worklink:in-progress" for cmd in commands)


@pytest.mark.parametrize("expiry", ["status_return", "between_polls"])
def test_factory_pre_manifest_status_is_bounded_by_startup_deadline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    factory_clock: SimpleNamespace,
    expiry: str,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    handle = LaunchHandle("local_subprocess", "999999999", 1)
    stopped = asyncio.Event()
    lifecycle: list[str] = []
    status_calls = 0

    class Compute:
        async def wait(self, selected: LaunchHandle, timeout_s: int) -> ComputeResult:
            await stopped.wait()
            return ComputeResult(-15, "", "cancelled", handle=selected)

        def job_alive(self, selected: LaunchHandle) -> bool:
            assert factory_clock.now <= 30.0, "startup continued past its deadline"
            return not stopped.is_set()

        async def cancel(self, selected: LaunchHandle) -> None:
            lifecycle.append("cancel")
            stopped.set()

        async def cleanup(self, selected: LaunchHandle) -> None:
            lifecycle.append("cleanup")

    class Backend:
        poll_interval_s = 0

        def status(self, *args: object, **kwargs: object) -> Any:
            nonlocal status_calls
            assert factory_clock.now <= 30.0, "status requested after startup deadline"
            status_calls += 1
            if factory_clock.now < 30.0:
                factory_clock.now += 10.0
            return parse_factory_status(
                {
                    "run_id": "700",
                    "valid": False,
                    "sandbox_path": str(sandbox),
                    "error": "run.json does not exist",
                }
            )

    async def reach_deadline(delay: float) -> None:
        # Expire on the third status return or after the second poll's sleep.
        if expiry == "between_polls":
            factory_clock.now += 5.0

    monkeypatch.setattr(orchestrator.asyncio, "sleep", reach_deadline)
    monkeypatch.setenv("MIMIR_FACTORY_STARTUP_STATUS_TIMEOUT_S", "30")
    with pytest.raises(orchestrator.WorklinkError, match="factory never initialised"):
        asyncio.run(
            WorklinkRunner(home=tmp_path, repo=tmp_path)._supervise_factory_070(
                issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
                claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
                claims=object(),
                backend=Backend(),
                compute=Compute(),
                factory_record=_factory_lifecycle_record(sandbox, handle),
                test_cmd="pytest -q",
                runner=lambda args: cp(args),
                started_at=datetime.now(UTC),
            )
        )

    assert status_calls >= 2
    assert lifecycle == ["cancel", "cleanup"]
    assert factory_clock.now == 30.0


@pytest.mark.parametrize("lock_owner", [None, "session-1"])
def test_factory_recovery_absent_lock_is_bounded_by_startup_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, factory_clock: SimpleNamespace,
    lock_owner: str | None,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    handle = LaunchHandle("opencode_daemon", "ses_test1", opencode_session_id="ses_test1", launch_generation="test-generation")
    stopped = asyncio.Event()
    released = _factory_lifecycle_status(
        sandbox, status="running", lock="absent", session=None,
    )
    record = _factory_lifecycle_record(sandbox, handle)
    status_calls = 0
    lifecycle: list[str] = []

    class Compute:
        async def wait(self, selected: LaunchHandle, timeout_s: int) -> ComputeResult:
            await stopped.wait()
            return ComputeResult(-15, "", "cancelled", handle=selected)

        def job_alive(self, selected: LaunchHandle) -> bool:
            return not stopped.is_set()

        async def cancel(self, selected: LaunchHandle) -> None:
            lifecycle.append("cancel")
            stopped.set()

        async def cleanup(self, selected: LaunchHandle) -> None:
            lifecycle.append("cleanup")

    class Backend:
        poll_interval_s = 1

        def status(self, *args: object, **kwargs: object) -> Any:
            nonlocal status_calls
            assert factory_clock.now < 3.0
            status_calls += 1
            if lock_owner is not None:
                return _factory_lifecycle_status(
                    sandbox, status="running", lock="fresh", session="foreign-session",
                )
            return released

        def heartbeat(self, *args: object, **kwargs: object) -> None:
            raise AssertionError("the retired session must not heartbeat")

    async def advance(delay: float) -> None:
        factory_clock.now += delay

    monkeypatch.setattr(orchestrator.asyncio, "sleep", advance)
    monkeypatch.setenv("MIMIR_FACTORY_STARTUP_STATUS_TIMEOUT_S", "3")
    expected = ("lock session does not match" if lock_owner else "did not acquire the run lock before startup deadline")
    with pytest.raises(WorklinkError, match=expected):
        asyncio.run(WorklinkRunner(home=tmp_path, repo=tmp_path)._supervise_factory_070(
            issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
            claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
            claims=object(), backend=Backend(), compute=Compute(),
            factory_record=record, test_cmd="pytest -q",
            runner=lambda args: cp(args), started_at=datetime.now(UTC),
            initial_status=released, recovery_session="ses_test1",
        ))
    assert status_calls >= 1
    assert lifecycle == ["cancel", "cleanup"]
    assert load_factory_record(tmp_path, "700").session == "ses_test1"


def _factory_verify_exhausted_evidence(sandbox: Path, run_id: str = "700") -> tuple[Path, str]:
    run = sandbox / ".factory" / run_id
    (run / "evidence").mkdir(parents=True)
    sha = "463bde736" + "a" * 31
    (sandbox / ".factory.json").write_text(json.dumps({
        "verify": "sh tools/ci-verify.sh", "verify_unavailable_exit": 75,
    }))
    (run / "run.json").write_text(json.dumps({
        # Real feature-factory 0.14.3 shape: manifest-relative worktree,
        # absolute verifier worktree, and the verifier bound to the last merge.
        "run_id": run_id, "branch": "epic/700", "worktree": ".",
        "slices": [
            {"id": "foundation", "status": "merged", "merge_commit": "1" * 40},
            {"id": "frontend", "status": "merged", "merge_commit": "2" * 40},
            {"id": "backend", "status": "merged", "merge_commit": "3" * 40},
            {"id": "be-integration", "status": "merged", "merge_commit": sha},
        ],
    }))
    path = run / "evidence" / "test-verifier.json"
    path.write_text(json.dumps({
        "run_id": run_id, "subject": "test-verifier", "attempt": 2,
        "branch": "epic/700", "worktree": str(sandbox), "commit": sha,
        "status": "completed", "observed_by": "orchestrator", "diff_observed": True,
        "worktree_clean": True, "review_ready": False,
        "tests": {"cmd": "sh tools/ci-verify.sh", "exit": 75, "observed": True, "skipped_reason": None},
    }))
    return path, sha


@pytest.mark.parametrize("guard", [
    "clean", "clean_after_owned", "clean_recovery", "live", "foreign", "absent_owner", "dead", "stale", "historical",
    "changed_owner", "changed_lock", "changed_dead", "changed_result", "changed_status",
])
def test_factory_clean_verify_stop_parks_with_reason_and_retains_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, factory_clock: SimpleNamespace, guard: str, step5_capture,
) -> None:
    from mimir_cultivate.worklink import orchestrator, dispatch_failures
    from mimir_cultivate.worklink.backends.base import SessionOutcome

    run_id = "chainlink-700"
    sandbox = tmp_path / "checkout" / ".factory-sandboxes" / run_id
    sandbox.mkdir(parents=True)
    capture = step5_capture["ci_unavailable"]
    sha = capture["head"]
    snapshot = sandbox.parent.parent / ".factory" / ".parked" / run_id
    handle = LaunchHandle("opencode_daemon", "ses_clean", opencode_session_id="ses_clean",
                          launch_generation="clean-generation")
    record = replace(_factory_lifecycle_record(sandbox, handle), run_id=run_id,
                     session_checkout=str(sandbox.parent.parent))
    _stage_step5_evidence(sandbox, record, capture)
    claim = ClaimRecord(700, 1, "agent", datetime.now(UTC))
    stopped = asyncio.Event()
    ended = threading.Event()
    events = []
    commands = []
    parked = False
    status_reads = 0
    released = _factory_lifecycle_status(sandbox, status="running", lock="absent", session=None)
    released = replace(released, run_id=run_id,
                       slices=tuple({**row, "status": "merged"} for row in released.slices))

    class Compute:
        async def wait(self, selected, timeout_s):
            ended.set()
            if guard == "live":
                await stopped.wait()
                return ComputeResult(-15, "", "cancelled", handle=selected)
            return ComputeResult(0, "UNTRUSTED driver prose: everything is fine", "", handle=selected,
                                 session_outcome=SessionOutcome("ses_clean", "succeeded"))

        def job_alive(self, selected):
            # A daemon's conservative hint remains true even after an idle turn.
            return not stopped.is_set()

        async def cancel(self, selected):
            events.append("cancel")
            stopped.set()

        async def cleanup(self, selected):
            events.append("cleanup")

    class Backend:
        poll_interval_s = 1

        def status(self, *args, **kwargs):
            nonlocal status_reads
            assert ended.wait(1)
            status_reads += 1
            if parked:
                return replace(released, status="needs-human",
                               park_snapshot=str(snapshot) if snapshot.is_dir() else None)
            if guard == "clean_after_owned" and status_reads == 1:
                return replace(released, lock="fresh", lock_session="ses_clean")
            if guard == "foreign" or (guard == "changed_owner" and stopped.is_set()):
                return replace(released, lock="fresh", lock_session="ses_foreign")
            if guard == "absent_owner":
                return replace(released, lock_session="ses_clean")
            if guard == "dead" or (guard == "changed_dead" and stopped.is_set()):
                return replace(released, dead_lock=True)
            if guard == "stale" or (guard == "changed_lock" and stopped.is_set()):
                return replace(released, lock="stale")
            if guard == "historical" or (guard == "changed_result" and stopped.is_set()):
                return replace(released, terminal_result={"reason": "historical"})
            if guard == "changed_status" and stopped.is_set():
                return replace(released, status="unexpected")
            return released

        def terminal(self, run_id, status, *, reason, **kwargs):
            nonlocal parked
            assert guard.startswith("clean"), "unsafe stop must not invoke a factory writer"
            assert stopped.is_set() and events == ["cancel", "origin", "local"]
            assert (run_id, status) == ("chainlink-700", "needs-human")
            assert sha in reason and "unavailable at Step 5" in reason
            events.append("terminal")
            parked = True

        def snapshot(self, *args, **kwargs):
            events.append("snapshot")
            snapshot.mkdir(parents=True)

        def heartbeat(self, *args, **kwargs):
            assert guard == "clean_after_owned"

    def preserve(**kwargs):
        assert stopped.is_set()
        assert kwargs["record"].children_reaped
        events.append("origin")
        return "origin/epic/700", None

    def preserve_local(self, *args):
        events.append("local")
        return SimpleNamespace(ref="refs/worklink/700/1")

    real_sleep = asyncio.sleep
    async def advance(delay):
        factory_clock.now += delay
        await real_sleep(0)

    monkeypatch.setattr(orchestrator, "_preserve_failed_factory_run", preserve)
    monkeypatch.setattr(WorklinkRunner, "_preserve_factory_attempt", preserve_local)
    monkeypatch.setattr(orchestrator.asyncio, "sleep", advance)
    monkeypatch.setenv("MIMIR_FACTORY_STARTUP_STATUS_TIMEOUT_S", "3")
    claims = ChainlinkClaims(agent_id="agent", home_path=tmp_path,
                            runner=lambda args: commands.append(args) or cp(args))
    run = WorklinkRunner(home=tmp_path, repo=tmp_path)._supervise_factory_070(
        issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
        claim_record=claim, claims=claims, backend=Backend(), compute=Compute(),
        factory_record=record, test_cmd="pytest -q",
        runner=lambda args: _step5_git_read(args, capture) or cp(args),
        started_at=datetime.now(UTC), autonomous=True,
        recovery_session="ses_clean" if guard == "clean_recovery" else None,
    )
    if not guard.startswith("clean"):
        expected = (
            "lock session does not match" if guard == "foreign" else
            "absent lock unexpectedly" if guard == "absent_owner" else
            "lock owner changed during cancellation" if guard == "changed_owner" else
            "clean-stop state changed" if guard.startswith("changed_") else
            "did not acquire the run lock before startup deadline"
        )
        with pytest.raises(WorklinkError, match=expected):
            asyncio.run(run)
        assert not parked and "origin" not in events and "local" not in events
        assert claims.attempts_used([claim.to_comment()]) == 1
        return

    result = asyncio.run(run)
    assert result.status == "needs-human"
    assert result.preserved_ref == "origin/epic/700"
    assert ["chainlink", "issue", "label", "700", "worklink:blocked"] in commands
    state = dispatch_failures.load_failure_state(dispatch_failures.dispatch_failure_state_dir(tmp_path))
    notice, = state["factory_transitions"].values()
    incident = state["issues"]["700"]
    comment, = [cmd[4] for cmd in commands if cmd[1:3] == ["issue", "comment"]
                and cmd[4].startswith("WORKLINK_BLOCKED ")]
    for text in (result.reason, notice["reason"], incident["terminal_error"], comment):
        for required in (run_id, "unavailable at Step 5", sha, "exit 75", "origin/epic/700",
                         "refs/worklink/700/1", "restore the repository verify", "resume"):
            assert required in text
        assert "did not acquire the run lock" not in text
        assert "UNTRUSTED" not in text
    retained = load_factory_record(tmp_path, run_id)
    assert retained.controller_phase == "parked" and retained.children_reaped
    assert retained.status.is_parked and retained.status.park_snapshot == str(snapshot)
    assert retained.session_checkout == record.session_checkout and retained.handle == handle
    assert sandbox.is_dir() and snapshot.is_dir()
    assert claims.attempts_used([claim.to_comment()]) == 0
    # The unchanged operator recovery accepts this retained daemon binding and
    # clears its incident/rearms the epic without granting another build attempt.
    from mimir_cultivate import commands as cli
    from mimir_cultivate.worklink import control, identities, worker_client

    recovery_calls = []
    async def recover_session(selected):
        assert selected == retained.handle
        recovery_calls.append(selected)

    def recovery_runner(args):
        commands.append(args)
        return cp(args, stdout="[]" if args[1:3] == ["locks", "list"] else "")

    client = SimpleNamespace(session_resume=recover_session, session_release_quiescent=recover_session)
    monkeypatch.setattr(control, "_runner", lambda home: recovery_runner)
    monkeypatch.setattr(worker_client.WorkerClient, "for_path_checkout", lambda *args, **kw: client)
    monkeypatch.setattr(identities, "get_identities", lambda: SimpleNamespace(worklink_uid=os.geteuid()))
    for action in ("release-session", "resume-session"):
        assert cli._recover_session(SimpleNamespace(
            home=tmp_path, confirm_quiescent=True, issue_id=700, attempt=1, worklink_action=action,
        )) == 0
    assert recovery_calls == [handle, handle]
    assert ["chainlink", "issue", "label", "700", "worklink:ready"] in commands
    assert not any("grant-attempt" in cmd for cmd in commands)
    assert dispatch_failures.load_failure_state(
        dispatch_failures.dispatch_failure_state_dir(tmp_path),
    )["issues"]["700"]["active"] is False
    # Resume replacing the live status cannot remove already archived park credit.
    save_factory_record(tmp_path, replace(retained, status=released, controller_phase="running"))
    assert claims.attempts_used([claim.to_comment()]) == 0
    assert events == ["cancel", "origin", "local", "terminal", "snapshot", "cleanup"]


@pytest.mark.parametrize("attempt", [1, 2, 3])
@pytest.mark.parametrize("manifest_worktree", [".", "absolute"])
def test_factory_verify_stop_reason_accepts_factory_0143_records(
    tmp_path: Path, attempt: int, manifest_worktree: str,
) -> None:
    from mimir_cultivate.worklink.factory_state import factory_driver_stop_reason

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    path, sha = _factory_verify_exhausted_evidence(sandbox)
    payload = json.loads(path.read_text())
    payload["attempt"] = attempt
    path.write_text(json.dumps(payload))
    manifest_path = path.parent.parent / "run.json"
    manifest = json.loads(manifest_path.read_text())
    assert manifest["worktree"] == "."
    assert len(manifest["slices"]) == 4
    assert manifest["slices"][-1]["merge_commit"] == payload["commit"] == sha
    assert payload["worktree"] == str(sandbox)
    if manifest_worktree == "absolute":
        manifest["worktree"] = str(sandbox)
        manifest_path.write_text(json.dumps(manifest))

    reason = factory_driver_stop_reason(
        _factory_lifecycle_record(sandbox, LaunchHandle("local_subprocess", "123", 456)),
    )
    assert reason == (
        f"factory config entry 'verify' was unavailable twice after recorded merge {sha} "
        "(exit 75, its verify_unavailable_exit); merged slice remains recorded; stop before advancing."
    )


@pytest.mark.parametrize("defect", [
    None, "missing", "run_id", "branch", "worktree", "attempt", "green", "command",
    "wrong_exit", "merge", "symlink", "parent_symlink", "oversize", "directory",
    "no_exit", "manifest_worktree", "manifest_worktree_missing", "attempt_negative",
    "attempt_bool", "attempt_float", "attempt_string", "attempt_missing",
])
def test_factory_verify_stop_reason_uses_only_bound_recorded_evidence(tmp_path: Path, defect) -> None:
    from mimir_cultivate.worklink.factory_state import factory_driver_stop_reason

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    path, sha = _factory_verify_exhausted_evidence(sandbox)
    payload = json.loads(path.read_text())
    if defect in {"run_id", "branch", "worktree"}:
        payload[defect] = "foreign"
    elif defect in {"attempt", "attempt_negative", "attempt_bool", "attempt_float", "attempt_string"}:
        payload["attempt"] = {
            "attempt": 0, "attempt_negative": -1, "attempt_bool": True,
            "attempt_float": 2.0, "attempt_string": "2",
        }[defect]
    elif defect == "attempt_missing":
        payload.pop("attempt")
    elif defect in {"manifest_worktree", "manifest_worktree_missing"}:
        manifest_path = path.parent.parent / "run.json"
        manifest = json.loads(manifest_path.read_text())
        if defect == "manifest_worktree":
            manifest["worktree"] = "foreign"
        else:
            manifest.pop("worktree")
        manifest_path.write_text(json.dumps(manifest))
    elif defect == "green":
        payload["review_ready"] = True
    elif defect == "command":
        payload["tests"]["cmd"] = "unrelated verify"
    elif defect == "wrong_exit":
        payload["tests"]["exit"] = 1
    elif defect == "merge":
        payload["commit"] = "b" * 40
    elif defect == "no_exit":
        payload["tests"].update(observed=False, exit=None)
    path.write_text(json.dumps(payload))
    if defect == "missing":
        path.unlink()
    elif defect == "symlink":
        target = tmp_path / "foreign.json"
        path.rename(target)
        path.symlink_to(target)
    elif defect == "parent_symlink":
        parent = path.parent
        target = tmp_path / "foreign-evidence"
        parent.rename(target)
        parent.symlink_to(target, target_is_directory=True)
    elif defect == "oversize":
        path.write_text(" " * (1024 * 1024 + 1))
    elif defect == "directory":
        path.unlink()
        path.mkdir()
    reason = factory_driver_stop_reason(
        _factory_lifecycle_record(sandbox, LaunchHandle("local_subprocess", "123", 456)),
    )
    if defect is None or defect == "no_exit":
        assert sha in reason and "unavailable" in reason
        if defect is None:
            assert "unavailable twice" in reason and "exit 75" in reason
    else:
        assert reason == "factory driver stopped cleanly; recorded factory stop reason unavailable"


@pytest.mark.parametrize("record_session", ["session-1", None], ids=["recovery", "initial-launch"])
@pytest.mark.parametrize("pre_manifest", [False, True])
@pytest.mark.parametrize("guard", ["dead", "live_driver", "live_lock", "unverified", "not_running"])
def test_factory_startup_deadline_reparks_only_a_verified_dead_unlocked_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, factory_clock: SimpleNamespace,
    pre_manifest: bool, guard: str, record_session: str | None,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    handle = LaunchHandle(
        "local_subprocess", "999999999", None if guard == "unverified" else 1,
    )
    stopped = asyncio.Event()
    events: list[str] = []
    incidents: list[dict[str, Any]] = []
    transitions: list[dict[str, Any]] = []
    snapshot = str(sandbox / ".factory" / ".parked" / "700")
    state = {"parked": False, "reads": 0}

    class Compute:
        async def wait(self, selected: LaunchHandle, timeout_s: int) -> ComputeResult:
            await stopped.wait()
            return ComputeResult(-15, "", "cancelled", handle=selected)

        def job_alive(self, selected: LaunchHandle) -> bool:
            return guard == "live_driver" or not stopped.is_set()

        async def cancel(self, selected: LaunchHandle) -> None:
            events.append("cancel")
            stopped.set()

        async def cleanup(self, selected: LaunchHandle) -> None:
            events.append("cleanup")

    class Backend:
        poll_interval_s = 1

        def status(self, *args: object, **kwargs: object) -> FactoryStatus:
            state["reads"] += 1
            if pre_manifest and factory_clock.now < 3:
                return FactoryStatus("700", False, str(sandbox))
            return _factory_lifecycle_status(
                sandbox, status="needs-human" if state["parked"] or (
                    guard == "not_running" and factory_clock.now >= 3
                ) else "running",
                lock="fresh" if guard == "live_lock" and factory_clock.now >= 3 else "absent",
                session="other" if guard == "live_lock" and factory_clock.now >= 3 else None,
                park_snapshot=snapshot if state["parked"] else None,
            )

        def terminal(self, run_id: str, status: str, *, reason: str, **kwargs: object) -> None:
            assert orchestrator.factory_process_is_verified_dead(record)
            assert stopped.is_set()
            assert (run_id, status) == ("700", "needs-human")
            assert "startup deadline" in reason
            events.append("terminal")
            state["parked"] = True

    # An initial launch has no session until its driver takes the lock.
    record = replace(_factory_lifecycle_record(sandbox, handle), session=record_session)
    # The nonexistent PID is verifiably dead only when its birth marker was
    # recorded. The unverified case exercises the real fail-closed guard.
    monkeypatch.setattr(orchestrator, "_log_event", lambda name, **kw: events.append(name))
    monkeypatch.setenv("MIMIR_FACTORY_STARTUP_STATUS_TIMEOUT_S", "3")
    async def advance(delay: float) -> None:
        factory_clock.now += delay
        await asyncio.sleep(0)
    monkeypatch.setattr(orchestrator.asyncio, "sleep", advance)

    class Claims:
        def transition_issue(self, issue_id: int, **kw: Any) -> None:
            transitions.append(kw)

        def _issue_comments(self, issue_id: int, *, strict: bool = False) -> list[str]:
            return []

    owner = SimpleNamespace(record=lambda **kw: incidents.append(kw), release=lambda **kw: None)
    async def run() -> WorklinkRunResult:
        return await WorklinkRunner(home=tmp_path, repo=tmp_path, _incident_owner=owner)._supervise_factory_070(
            issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
            claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
            claims=Claims(), backend=Backend(), compute=Compute(), factory_record=record,
            test_cmd="pytest -q", runner=lambda args: cp(args), started_at=datetime.now(UTC),
            initial_status=None if pre_manifest else _factory_lifecycle_status(
                sandbox, status="running", lock="absent", session=None,
            ),
            recovery_session=None if pre_manifest else "session-1",
        )

    if guard != "dead" or record_session is None:
        with pytest.raises(WorklinkError):
            asyncio.run(run())
        assert "terminal" not in events
        assert not state["parked"]
        return

    result = asyncio.run(run())
    assert result.status == "needs-human"
    assert "startup deadline" in result.reason
    assert events.index("cancel") < events.index("terminal") < events.index("cleanup")
    assert "worklink_factory_supervision_error" in events
    # A completed repark records no operator incident: an active one would fence
    # the next autonomous dispatch, which is what the repark exists to allow.
    assert incidents == []
    assert transitions[0]["status"] == "blocked"
    retained = load_factory_record(tmp_path, "700")
    assert retained.controller_phase == "parked"
    assert retained.status.park_snapshot == snapshot
    assert retained.session == record_session

    _stub_factory_launch_identity(monkeypatch)
    _configure_opencode_oauth(tmp_path, monkeypatch)
    recovery_events: list[str] = []
    recovery_lock = {"value": "absent"}

    class RecoveryBackend(FeatureFactoryBackend):
        def status(self, *args: object, **kwargs: object) -> FactoryStatus:
            return _factory_lifecycle_status(
                sandbox, status="running" if "resume" in recovery_events else "needs-human",
                lock=recovery_lock["value"],
                session=retained.session if recovery_lock["value"] == "fresh" else None,
                park_snapshot=snapshot,
            )

        def lock(self, run_id: str, action: str, **kwargs: object) -> None:
            assert kwargs["session"] == retained.session
            recovery_events.append(action)
            recovery_lock["value"] = "fresh" if action == "claim" else "absent"

        def resume(self, run_id: str, **kwargs: object) -> FactoryStatus:
            assert load_factory_record(tmp_path, "700").status.park_snapshot == snapshot
            recovery_events.append("resume")
            return self.status(run_id, **kwargs)

    class RecoveryCompute:
        async def launch(self, spec: WorkSpec) -> LaunchHandle:
            recovery_events.append("launch")
            return LaunchHandle("local_subprocess", "999999998", 2)

    async def supervise(self: WorklinkRunner, **kw: Any) -> WorklinkRunResult:
        assert kw["factory_record"].controller_phase == "running"
        assert kw["initial_status"].status == "running"
        recovery_events.append("supervise")
        return WorklinkRunResult(700, 1, "needs-human")

    monkeypatch.setattr(orchestrator, "_verify_factory_recovery_binding", lambda **kw: sandbox)
    monkeypatch.setattr(orchestrator, "_repo_remote_url", lambda *args, **kw: "https://github.com/owner/repo.git")
    monkeypatch.setattr(orchestrator, "_factory_checkout_repository", lambda *args: "owner/repo")
    monkeypatch.setattr(WorklinkRunner, "_supervise_factory_070", supervise)
    recovery = WorklinkRunner(home=tmp_path, repo=tmp_path)._recover_factory_070(
        issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
        claim_record=ClaimRecord(700, 2, "agent", datetime.now(UTC)),
        claims=Claims(), backend=RecoveryBackend(entrypoint=retained.launcher),
        compute=RecoveryCompute(), retained=retained, launcher=Path(retained.launcher),
        repo_slug="owner/repo", base="main", test_cmd="pytest -q",
        runner=lambda args: cp(args),
        work_item_json=orchestrator.render_work_item(IssueContext(700, "epic", "build", {"worklink:epic"})),
    )
    with pytest.raises(WorklinkError, match="legacy factory host"):
        asyncio.run(recovery)
    assert recovery_events == []


@pytest.mark.parametrize("after_valid", [False, True])
def test_factory_supervision_skips_other_invalid_statuses(
    tmp_path: Path,
    after_valid: bool,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    handle = LaunchHandle("local_subprocess", "123", 456)
    stopped = asyncio.Event()
    cancelled: list[int] = []
    invalid = replace(
        _factory_lifecycle_status(sandbox, status="running"),
        valid=False,
    )
    statuses = (
        [_factory_lifecycle_status(sandbox, status="running"), invalid]
        if after_valid
        else [invalid]
    )
    statuses.append(_factory_lifecycle_status(sandbox, status="needs-human"))

    class Compute:
        async def wait(self, selected: LaunchHandle, timeout_s: int) -> ComputeResult:
            await stopped.wait()
            return ComputeResult(-15, "", "cancelled", handle=selected)

        def job_alive(self, selected: LaunchHandle) -> bool:
            return not stopped.is_set()

        async def cancel(self, selected: LaunchHandle) -> None:
            assert statuses == []
            cancelled.append(1)
            stopped.set()

        async def cleanup(self, selected: LaunchHandle) -> None:
            return None

    class Backend:
        poll_interval_s = 0

        def status(self, *args: object, **kwargs: object) -> Any:
            return statuses.pop(0)

        def heartbeat(self, *args: object, **kwargs: object) -> None:
            return None

    async def finish(self: WorklinkRunner, **kw: Any) -> WorklinkRunResult:
        return WorklinkRunResult(700, 1, "needs-human")
    # This assertion concerns poll interpretation, not final publication.
    from unittest.mock import patch
    with patch.object(WorklinkRunner, "_finish_factory_070", finish):
        result = asyncio.run(
            WorklinkRunner(home=tmp_path, repo=tmp_path)._supervise_factory_070(
                issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
                claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
                claims=object(),
                backend=Backend(),
                compute=Compute(),
                factory_record=_factory_lifecycle_record(sandbox, handle),
                test_cmd="pytest -q",
                runner=lambda args: cp(args),
                started_at=datetime.now(UTC),
            )
        )
    assert result.status == "needs-human"
    assert cancelled == [1]


def test_factory_supervision_refuses_proven_fresh_foreign_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    handle = LaunchHandle("local_subprocess", "123", 456)
    stopped = asyncio.Event()
    cancelled: list[str] = []

    class Compute:
        async def wait(self, selected: LaunchHandle, timeout_s: int) -> ComputeResult:
            await stopped.wait()
            return ComputeResult(-15, "", "cancelled", handle=selected)

        def job_alive(self, selected: LaunchHandle) -> bool:
            return not stopped.is_set()

        async def cancel(self, selected: LaunchHandle) -> None:
            cancelled.append("cancel")
            stopped.set()

        async def cleanup(self, selected: LaunchHandle) -> None:
            cancelled.append("cleanup")

    class Backend:
        poll_interval_s = 0.01
        calls = 0

        def status(self, *args: object, **kwargs: object) -> Any:
            self.calls += 1
            return _factory_lifecycle_status(
                sandbox, status="running" if self.calls == 1 else "needs-human",
                session="foreign" if self.calls == 1 else "session-1",
            )

        def heartbeat(self, *args: object, **kwargs: object) -> None:
            pass

    async def finish(self: WorklinkRunner, **kw: Any) -> WorklinkRunResult:
        return WorklinkRunResult(700, 1, "needs-human")

    monkeypatch.setattr(WorklinkRunner, "_finish_factory_070", finish)
    with pytest.raises(WorklinkError, match="factory lock owner changed"):
        asyncio.run(asyncio.wait_for(WorklinkRunner(home=tmp_path, repo=tmp_path)._supervise_factory_070(
            issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
            claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
            claims=object(), backend=Backend(), compute=Compute(),
            factory_record=_factory_lifecycle_record(sandbox, handle),
            test_cmd="pytest -q", runner=lambda args: cp(args), started_at=datetime.now(UTC),
        ), timeout=2))
    assert cancelled == ["cancel", "cleanup"]


def _completion_record(sandbox: Path) -> FactoryRunRecord:
    status = parse_factory_status(
        {
            **_factory_lifecycle_status(sandbox, status="completed").to_json(),
            "lock": "absent",
            "lock_session": None,
            "slices": [{
                "id": "implementation", "status": "merged", "attempts": 1,
                "extra_attempts": 0, "retry_limit": 5,
            }],
            "pr_url": "https://github.com/owner/repo/pull/42",
        }
    )
    return FactoryRunRecord(
        run_id="700",
        issue_id=700,
        attempt=1,
        repository="owner/repo",
        base_ref="main",
        branch="epic/700",
        launcher="/opt/factory/bin/factory.js",
        sandbox=str(sandbox),
        session="session-1",
        handle=None,
        status=status,
        observed_at="2026-08-18T12:00:00+00:00",
        controller_phase="terminal",
    )


def _completion_validation(
    sandbox: Path,
    *,
    files: list[str] | None = None,
    tests: TestResult | None = None,
    review_ready: bool = True,
    diff_observed: bool = True,
) -> EvidenceValidation:
    evidence = WorklinkEvidence(
        issue=700,
        attempt=1,
        backend="feature_factory",
        branch="epic/700",
        checkout=str(sandbox),
        started_at="2026-08-18T12:00:00+00:00",
        finished_at="2026-08-18T12:05:00+00:00",
        files_changed=["changed.py"] if files is None else files,
        diff_stat=" changed.py | 1 +",
        commands=[],
        tests=tests if tests is not None else TestResult("pytest -q", 0, "ok"),
        pr_url="https://github.com/owner/repo/pull/42",
        status="completed",
        diff_observed=diff_observed,
    )
    return EvidenceValidation(
        status="completed" if review_ready else "failed",
        review_ready=review_ready,
        reasons=(),
        evidence=evidence,
    )


def _completion_runner(
    sandbox: Path,
    *,
    case: str,
) -> Callable[..., subprocess.CompletedProcess[str]]:
    head_reads = 0

    def runner(args: Sequence[str] | str, **kwargs: object) -> subprocess.CompletedProcess[str]:
        nonlocal head_reads
        if isinstance(args, list) and args[-2:] == ["rev-parse", "--show-toplevel"]:
            return cp(args, stdout=f"{sandbox}\n")
        if isinstance(args, list) and args[-2:] == ["rev-parse", "--absolute-git-dir"]:
            return cp(args, stdout=f"{sandbox / '.git'}\n")
        if isinstance(args, list) and args[-2:] == ["branch", "--show-current"]:
            return cp(args, stdout="epic/700\n")
        if isinstance(args, list) and args[-3:] == ["config", "--get", "remote.origin.url"]:
            return cp(args, stdout="git@github.com:owner/repo.git\n")
        if isinstance(args, list) and args[-2:] == ["rev-parse", "HEAD"]:
            head_reads += 1
            value = "a" * 40
            if case == "moved_evidence" and head_reads >= 2:
                value = "b" * 40
            if case == "moved_publication" and head_reads >= 3:
                value = "b" * 40
            return cp(args, stdout=value + "\n")
        if isinstance(args, list) and "rev-parse" in args:
            return cp(args, stdout="c" * 40 + "\n")
        if isinstance(args, list) and args[-3:] == ["status", "--porcelain=v1", "--untracked-files=all"]:
            return cp(args, stdout="?? dirty.txt\n" if case == "dirty" else "")
        if isinstance(args, list) and args[:2] == ["gh", "api"]:
            if case == "github_failure":
                return cp(args, returncode=1, stderr="api failed")
            payload: dict[str, Any] = {
                "html_url": "https://github.com/owner/repo/pull/42",
                "state": "open",
                "draft": False,
                "base": {"repo": {"full_name": "owner/repo"}, "ref": "main"},
                "head": {
                    "repo": {"full_name": "owner/repo"},
                    "ref": "epic/700",
                    "sha": "a" * 40,
                },
            }
            if case == "github_url":
                payload["html_url"] = "https://github.com/owner/repo/pull/43"
            elif case == "github_state":
                payload["state"] = "closed"
            elif case == "github_draft":
                payload["draft"] = True
            elif case == "base_repository":
                payload["base"]["repo"]["full_name"] = "other/repo"
            elif case == "base_ref":
                payload["base"]["ref"] = "develop"
            elif case == "head_repository":
                payload["head"]["repo"]["full_name"] = "fork/repo"
            elif case == "head_ref":
                payload["head"]["ref"] = "wrong"
            elif case == "head_sha":
                payload["head"]["sha"] = "b" * 40
            elif case.startswith("missing_"):
                path = {
                    "missing_html_url": ("html_url",),
                    "missing_state": ("state",),
                    "missing_draft": ("draft",),
                    "missing_base": ("base",),
                    "missing_base_repo": ("base", "repo"),
                    "missing_base_repo_full_name": ("base", "repo", "full_name"),
                    "missing_base_ref": ("base", "ref"),
                    "missing_head": ("head",),
                    "missing_head_repo": ("head", "repo"),
                    "missing_head_repo_full_name": ("head", "repo", "full_name"),
                    "missing_head_ref": ("head", "ref"),
                    "missing_head_sha": ("head", "sha"),
                }[case]
                target: dict[str, Any] = payload
                for part in path[:-1]:
                    target = target[part]
                target.pop(path[-1], None)
            return cp(args, stdout=json.dumps(payload))
        return cp(args)

    return runner


@pytest.mark.parametrize(
    "case",
    [
        "missing_status",
        "status",
        "valid",
        "run",
        "sandbox",
        "mode",
        "branch",
        "base",
        "merged_slice",
        "draft",
        "url_missing",
        "url_noncanonical",
        "url_repository",
        "empty_diff",
        "diff_unobserved",
        "tests_missing",
        "tests_unobserved",
        "tests_skipped",
        "tests_red",
        "evidence_rejected",
        "dirty",
        "moved_evidence",
        "moved_publication",
        "github_failure",
        "github_url",
        "github_state",
        "github_draft",
        "base_repository",
        "base_ref",
        "head_repository",
        "head_ref",
        "head_sha",
        "missing_html_url",
        "missing_state",
        "missing_draft",
        "missing_base",
        "missing_base_repo",
        "missing_base_repo_full_name",
        "missing_base_ref",
        "missing_head",
        "missing_head_repo",
        "missing_head_repo_full_name",
        "missing_head_ref",
        "missing_head_sha",
    ],
)
def test_factory_completion_rejection_matrix_persists_failed_evidence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    record = _completion_record(sandbox)
    status = record.status
    assert status is not None
    status_overrides: dict[str, Any] = {}
    if case == "missing_status":
        object.__setattr__(record, "status", None)
    elif case == "status":
        status_overrides["status"] = "partial"
    elif case == "valid":
        status_overrides["valid"] = False
    elif case == "run":
        status_overrides["run_id"] = "701"
    elif case == "sandbox":
        status_overrides["sandbox_path"] = str(tmp_path / "other")
    elif case == "mode":
        status_overrides["mode"] = "interactive"
    elif case == "branch":
        status_overrides["branch"] = "wrong"
    elif case == "base":
        status_overrides["pr_base"] = "develop"
    elif case == "merged_slice":
        status_overrides["slices"] = [{
            "id": "implementation", "status": "ready", "attempts": 0,
            "extra_attempts": 0, "retry_limit": 5,
        }]
    elif case == "draft":
        status_overrides["pr_draft"] = True
    elif case == "url_missing":
        status_overrides["pr_url"] = None
    elif case == "url_noncanonical":
        status_overrides["pr_url"] = "http://github.com/owner/repo/pull/42"
    elif case == "url_repository":
        status_overrides["pr_url"] = "https://github.com/other/repo/pull/42"
    if status_overrides:
        object.__setattr__(record, "status", parse_factory_status({**status.to_json(), **status_overrides}))

    validation = _completion_validation(sandbox)
    if case == "empty_diff":
        validation = _completion_validation(sandbox, files=[])
    elif case == "diff_unobserved":
        validation = _completion_validation(sandbox, diff_observed=False)
    elif case == "tests_missing":
        validation = replace(validation, evidence=replace(validation.evidence, tests=None))
    elif case == "tests_unobserved":
        validation = _completion_validation(
            sandbox,
            tests=TestResult("pytest -q", 0, "ok", observed=False),
        )
    elif case == "tests_skipped":
        validation = _completion_validation(
            sandbox,
            tests=TestResult("pytest -q", None, skipped_reason="disabled"),
        )
    elif case == "tests_red":
        validation = _completion_validation(
            sandbox,
            tests=TestResult("pytest -q", 1, "failed"),
        )
    elif case == "evidence_rejected":
        validation = _completion_validation(sandbox, review_ready=False)

    async def observed(**kwargs: object) -> EvidenceValidation:
        return validation

    monkeypatch.setattr(orchestrator, "observe_evidence", observed)
    with pytest.raises(Exception):
        asyncio.run(
            orchestrator._verify_factory_completion(
                home=tmp_path,
                issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
                record=record,
                test_command="pytest -q",
                started_at=datetime.now(UTC),
                runner=_completion_runner(sandbox, case=case),
            )
        )

    evidence_path = tmp_path / "state" / "worklink" / "evidence" / "700-1.json"
    evidence = json.loads(evidence_path.read_text(encoding="utf-8"))
    assert evidence["status"] == "failed"
    assert evidence["failure_reason"]


@pytest.fixture
def factory_completion_sandbox(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    import mimir_cultivate.worklink.worker_client as worker_client

    monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(tmp_path))
    identities = orchestrator.get_identities()
    monkeypatch.setattr(
        orchestrator, "get_identities",
        lambda: replace(identities, mimir_uid=os.getuid()),
    )
    sandbox = tmp_path / "repo" / "700-1" / "checkout" / ".factory-sandboxes" / "700"
    sandbox.mkdir(parents=True)
    sandbox.parents[1].chmod(0o2770)
    return sandbox


@pytest.fixture
def step5_capture():
    raw = Path(__file__).parent / "fixtures/worklink/feature_factory_0_15_1/step5.json"
    return json.loads(raw.read_text())


@pytest.mark.parametrize(("case", "exit_code", "status"), [
    ("green", 0, None), ("red", 1, None),
    ("ci_unavailable", 75, "exit 75"), ("timeout", None, "no exit status"),
])
def test_factory_0151_observes_verify_in_step5_only(step5_capture, case, exit_code, status):
    result = step5_capture[case]
    evidence = result["evidence"]
    assert result["merge_verify_runs"] == 0 and result["step5_verify_runs"] == 1
    assert evidence["commit"] == result["head"] != result["merge_commit"]
    assert evidence["tests"]["exit"] == 0
    assert evidence["repository_verify"]["cmd"] == result["config"]["verify"]
    assert evidence["repository_verify"]["exit"] == exit_code
    assert evidence["review_ready"] is (exit_code == 0)
    if case == "green":
        assert result["pr"]["pr_url"] == "https://example.invalid/pull/1"
    elif case == "red":
        assert result["observation"]["exit"] == result["remediation"]["exit"] == 0
        assert result["remediation"]["output"]["remediation"]["slice_id"] == "remediation-1"
    else:
        assert f"was unavailable for test-verifier attempt 1 ({status}" in result["observation"]["stderr"]
        assert result["remediation"]["exit"] != 0


def _stage_step5_evidence(sandbox, record, capture):
    """Rebind only the fixture's run identity and worktree to the test checkout."""
    plane = sandbox / ".factory" / record.run_id
    (plane / "evidence").mkdir(parents=True)
    path = plane / "evidence/test-verifier.json"
    evidence = {**capture["evidence"], "run_id": record.run_id, "worktree": str(sandbox)}
    manifest = {**capture["manifest"], "run_id": record.run_id, "branch": record.branch}
    for destination, value in ((path, evidence), (plane / "run.json", manifest)):
        destination.write_text(json.dumps(value))
        destination.chmod(0o600)  # Published factory files are private to the worker.
    return path, evidence


def _step5_git_read(args, capture):
    head = capture["head"]
    if args[-2:] == ["rev-parse", "HEAD"]:
        return cp(args, stdout=f"{head}\n")
    if args[-4:] == ["--name-only", head, "--", ".factory.json"]:
        return cp(args, stdout=".factory.json\0")
    if args[-2:] == ["show", f"{head}:.factory.json"]:
        return cp(args, stdout=json.dumps(capture["config"]))
    return None


@pytest.mark.parametrize(("case", "message"), [
    ("green", None), ("red", "did not pass"), ("not_run", "did not pass"),
    ("ci_unavailable", "unavailable \\(exit 75"), ("timeout", "unavailable \\(no exit status"),
    ("missing", "cannot verify"), ("stale", "cannot verify"),
    ("wrong_worktree", "cannot verify"), ("manifest_worktree", "cannot verify"),
    ("wrong_command", "cannot verify"), ("foreign_branch", "cannot verify"),
    ("unobserved", "did not pass"), ("bool_exit", "did not pass"),
    ("not_ready", "not review_ready"), ("symlink", "cannot verify"),
    ("manifest_run", "cannot verify"), ("manifest_branch", "cannot verify"),
    ("evidence_run", "cannot verify"), ("evidence_subject", "cannot verify"),
    ("evidence_status", "cannot verify"), ("wrong_observer", "cannot verify"),
    ("dirty_evidence", "cannot verify"), ("no_diff", "cannot verify"),
])
def test_factory_completion_requires_step5_verify_bound_to_committed_config(
    tmp_path, monkeypatch, factory_completion_sandbox, step5_capture, case, message,
):
    import sys

    from mimir_cultivate.worklink import orchestrator, worker_client
    from mimir_cultivate.worklink.factory_state import FactoryRecordError

    sandbox = factory_completion_sandbox
    record = _completion_record(sandbox)
    capture = step5_capture.get(case, step5_capture["green"])
    head = capture["head"]
    assert head != capture["merge_commit"]
    path, evidence = _stage_step5_evidence(sandbox, record, capture)
    # Worklink must read the commit. The fixture's checkout would waive the
    # requirement if the implementation read it in place of the Git blob.
    (sandbox / ".factory.json").write_text(json.dumps({"verify_scope": "slice"}))
    if case == "red":
        evidence["review_ready"] = True  # A forged readiness bit cannot waive a red verify.
    elif case == "not_run":
        evidence["repository_verify"].update(exit=None, observed=False)
        evidence["repository_verify"].pop("log_path")
    elif case == "missing":
        evidence.pop("repository_verify")
    elif case == "stale":
        evidence["commit"] = capture["merge_commit"]
    elif case == "wrong_worktree":
        alias = sandbox.parent / "relinked"
        alias.symlink_to(sandbox, target_is_directory=True)
        evidence["worktree"] = str(alias)
    elif case in {"manifest_worktree", "manifest_run", "manifest_branch"}:
        field = {"manifest_worktree": "worktree", "manifest_run": "run_id", "manifest_branch": "branch"}[case]
        manifest_path = path.parent.parent / "run.json"
        manifest = json.loads(manifest_path.read_text())
        manifest_path.write_text(json.dumps({**manifest, field: "other"}))
    elif case == "wrong_command":
        evidence["repository_verify"]["cmd"] = "other"
    elif case == "foreign_branch":
        evidence["branch"] = "other"
    elif case == "unobserved":
        evidence["repository_verify"]["observed"] = False
    elif case == "bool_exit":
        evidence["repository_verify"]["exit"] = False
    elif case == "not_ready":
        evidence["review_ready"] = False
    elif case in {"evidence_run", "evidence_subject", "evidence_status", "wrong_observer",
                  "dirty_evidence", "no_diff"}:
        field, value = {
            "evidence_run": ("run_id", "other"), "evidence_subject": ("subject", "docs"),
            "evidence_status": ("status", "blocked"), "wrong_observer": ("observed_by", "builder"),
            "dirty_evidence": ("worktree_clean", False), "no_diff": ("diff_observed", False),
        }[case]
        evidence[field] = value
    path.write_text(json.dumps(evidence))
    if case == "symlink":
        saved = path.with_name("other.json")
        path.rename(saved)
        path.symlink_to(saved)

    base_runner = _completion_runner(sandbox, case="success")
    calls = []

    def runner(args):
        if args[:2] == ["gh", "api"]:
            calls.append("PR")
            result = base_runner(args)
            payload = json.loads(result.stdout)
            payload["head"]["sha"] = head
            return cp(args, stdout=json.dumps(payload))
        if "ls-tree" in args or "show" in args:
            assert "--no-replace-objects" in args
        return _step5_git_read(args, capture) or base_runner(args)

    def run_as_worker(checkout, argv, *, env, output_limit):
        assert checkout == sandbox.parents[1]
        assert argv[1:] == ["-I", "-m", "mimir_cultivate.worklink.factory_control_output",
                            "test-verifier", record.run_id, record.branch]
        assert env == {} and output_limit == 256 * 1024
        calls.append("worker verify evidence")
        return subprocess.run([sys.executable, *argv[1:]], cwd=checkout, capture_output=True, timeout=30)

    async def observe(**kwargs):
        calls.append("independent Worklink gate")
        return _completion_validation(sandbox)

    monkeypatch.setattr(worker_client, "run_factory_control", run_as_worker)
    monkeypatch.setattr(orchestrator, "observe_evidence", observe)
    verification = orchestrator._verify_factory_completion(
        home=tmp_path, issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
        record=record, test_command="pytest -q", started_at=datetime.now(UTC), runner=runner,
    )
    if message:
        with pytest.raises(FactoryRecordError, match=message):
            asyncio.run(verification)
        assert calls == ["worker verify evidence"]
    else:
        evidence_path, url = asyncio.run(verification)
        assert url == record.status.pr_url
        assert json.loads(evidence_path.read_text())["head_sha"] == head
        assert calls == ["worker verify evidence", "independent Worklink gate", "PR"]


@pytest.mark.parametrize(("case", "reason"), [
    ("ci_unavailable", "exit 75"), ("timeout", "no exit status"), ("red", None), ("green", None),
])
def test_factory_step5_stop_reason_distinguishes_unavailable_from_remediation(tmp_path, step5_capture, case, reason):
    from mimir_cultivate.worklink.factory_state import factory_driver_stop_reason

    sandbox = tmp_path / "sandbox"
    record = _completion_record(sandbox)
    capture = step5_capture[case]
    _stage_step5_evidence(sandbox, record, capture)
    diagnosis = factory_driver_stop_reason(record, lambda args: _step5_git_read(args, capture))
    if reason:
        assert "unavailable at Step 5" in diagnosis
        assert reason in diagnosis and capture["head"] in diagnosis
    else:
        assert diagnosis == "factory driver stopped cleanly; recorded factory stop reason unavailable"


def test_factory_step5_stop_reason_retains_clean_stop_when_git_is_unavailable(tmp_path, step5_capture):
    from mimir_cultivate.worklink.factory_state import factory_driver_stop_reason

    sandbox = tmp_path / "sandbox"
    record = _completion_record(sandbox)
    _stage_step5_evidence(sandbox, record, step5_capture["ci_unavailable"])

    def unavailable(argv):
        raise subprocess.TimeoutExpired(argv, timeout=1)

    assert factory_driver_stop_reason(record, unavailable) == (
        "factory driver stopped cleanly; recorded factory stop reason unavailable"
    )


@pytest.mark.parametrize("truncated", [False, True])
@pytest.mark.parametrize("host", ["opencode", "claude_code"])
def test_factory_completion_with_real_evidence_and_wrapped_runner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, factory_completion_sandbox: Path,
    truncated: bool, host: str,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    import mimir_cultivate.worklink.worker_client as worker_client
    from mimir_cultivate.worklink.execution_policy import CLAUDE_FACTORY, OPENCODE_FACTORY

    sandbox = factory_completion_sandbox
    completion_runner = _completion_runner(sandbox, case="success")
    gate_calls = []
    credentials = ("CLAUDE_CODE_OAUTH_TOKEN", "GH_TOKEN", "GITHUB_TOKEN")
    for name in credentials:
        monkeypatch.setenv(name, "factory-gate-secret-sentinel")
    original_observe = orchestrator.observe_evidence
    observed_policies = []

    async def observe(**kwargs):
        observed_policies.append(kwargs["work_spec"].execution)
        assert kwargs["work_spec"].execution == (CLAUDE_FACTORY if host == "claude_code" else OPENCODE_FACTORY)
        return await original_observe(**kwargs)

    monkeypatch.setattr(orchestrator, "observe_evidence", observe)

    def worker_gate(checkout, argv, *, env, timeout=30, output_limit=1024 * 1024, allow_output_truncation=False, identifier=None):
        if argv[:1] == ["git"]:
            assert checkout == sandbox.parents[1]
            result = controller(argv)
            return cp(argv, result.returncode, result.stdout.encode(), result.stderr.encode())
        assert checkout == sandbox
        assert argv == ("/bin/sh", "-c", f"cd {sandbox} && make test")
        assert not set(credentials) & env.keys()
        assert env["MIMIR_WORKLINK_GATE"] == "1"
        assert env["HOME"].endswith(identifier)
        assert allow_output_truncation is True
        gate_calls.append(("make test", checkout, True))
        result = cp(argv, stdout=b"all tests passed\n", stderr=b"")
        result.output_truncated = truncated
        result.stdout_bytes = 20_000_123 if truncated else len(result.stdout)
        result.stderr_bytes = 20_000_456 if truncated else 0
        return result

    monkeypatch.setattr(worker_client, "run_factory_control", worker_gate)

    def controller(args, cwd=None, *, text=True, timeout=1800):
        if isinstance(args, str):
            gate_calls.append((args, cwd, text))
            return cp(args, stdout="all tests passed\n")
        if args[-3:] == ["diff", "--name-only", "main...HEAD"]:
            return cp(args, stdout="changed.py\n")
        if args[-3:] == ["diff", "--stat", "main...HEAD"]:
            return cp(args, stdout=" changed.py | 1 +\n")
        return completion_runner(args)

    evidence_path, pr_url = asyncio.run(
        orchestrator._verify_factory_completion(
            home=tmp_path,
            issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
            record=(replace(_completion_record(sandbox), host=host,
                            session="claude-code:aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
                            lock_session="claude-code:aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
                            launch_generation="aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
                    if host == "claude_code" else _completion_record(sandbox)),
            test_command="make test",
            started_at=datetime.now(UTC),
            runner=orchestrator._factory_git_runner(controller),
        )
    )

    assert observed_policies == [CLAUDE_FACTORY if host == "claude_code" else OPENCODE_FACTORY]
    assert gate_calls == [("make test", sandbox, True)]
    evidence = json.loads(evidence_path.read_text(encoding="utf-8"))
    assert "factory-gate-secret-sentinel" not in evidence_path.read_text(encoding="utf-8")
    assert pr_url == "https://github.com/owner/repo/pull/42"
    assert evidence["status"] == "completed"
    assert evidence["files_changed"] == ["changed.py"]
    assert evidence["diff_observed"] is True
    assert evidence["tests"]["observed"] is True
    assert evidence["tests"]["exit_code"] == 0
    assert evidence["tests"]["output_truncated"] is truncated
    assert orchestrator._gate_output_metadata(evidence_path) == (
        {"output_truncated": True, "stdout_bytes": 20_000_123, "stderr_bytes": 20_000_456} if truncated else {}
    )
    assert evidence["head_sha"] == "a" * 40

    async def verified(**kwargs):
        return evidence_path, pr_url

    events = []
    transitions = []
    monkeypatch.setattr(orchestrator, "_verify_factory_completion", verified)
    monkeypatch.setattr(orchestrator, "_enforce_factory_pr_publication", lambda *args, **kwargs: None)
    monkeypatch.setattr(orchestrator, "_log_event", lambda name, **fields: events.append((name, fields)))
    claims = SimpleNamespace(transition_issue=lambda *args, **kwargs: transitions.append(kwargs))
    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=tmp_path)._finish_factory_070(
            issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
            claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
            claims=claims, backend=object(), compute=object(), factory_record=_completion_record(sandbox),
            test_cmd="make test", runner=controller, started_at=datetime.now(UTC),
        )
    )
    assert result.status == "review_ready"
    assert transitions[0]["status"] == "review"
    transition = next(fields for name, fields in events if name == "worklink_transition")
    assert transition["review_ready"] is True
    if truncated:
        assert transition["output_truncated"] is True
        assert transition["stdout_bytes"] == 20_000_123
        assert transition["stderr_bytes"] == 20_000_456


@pytest.mark.parametrize("args", ["make test", ["git", "status"]])
@pytest.mark.parametrize("text", [True, False])
@pytest.mark.parametrize("options", [{}, {"timeout": 7}])
def test_factory_git_runner_forwards_controller_options(tmp_path: Path, args, text: bool, options) -> None:
    from mimir_cultivate.worklink.orchestrator import _factory_git_runner

    calls = []
    result = subprocess.CompletedProcess(args, 0, "ok" if text else b"ok", "" if text else b"")

    def controller(args, cwd=None, *, text=True, **kwargs):
        calls.append((args, cwd, text, kwargs))
        return result

    assert _factory_git_runner(controller)(args, tmp_path, text=text, **options) is result
    assert calls == [(args, tmp_path, text, options)]


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["success", "github_failure"])
async def test_factory_completion_preserves_admitted_session_and_mcp_after_observation(
    tmp_path, monkeypatch, factory_completion_sandbox, case,
):
    from tests.worklink_daemon_fixtures import FakeOpenCodeDaemon
    from mimir_cultivate.worklink.daemon_client import OpenCodeDaemonClient
    from mimir_cultivate.worklink.daemon_sessions import SessionController
    from mimir_cultivate.worklink.backends.base import SessionRequest
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = factory_completion_sandbox.with_name("chainlink-700")
    sandbox.mkdir()
    secret = "opaque-" + "completion-mcp-" + "header"
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_HEADERS", secret)
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        controller = await SessionController.create(client, tmp_path / "completion-controller.json",
            request=SessionRequest("epic", {"providerID": "openai", "id": "gpt-test"},
                                   "--autonomous --max-retries 5 chainlink-700"),
            issue_id=700, attempt=1, generation="completion-generation", checkout=sandbox,
            environment={"PATH": "/usr/bin:/bin"}, timeout_s=30)
        sid = controller.record.opencode_session_id
        original = _completion_record(sandbox)
        record = replace(original, run_id="chainlink-700", status=replace(original.status, run_id="chainlink-700"),
            session=sid, opencode_session_id=sid,
            handle=LaunchHandle("opencode_daemon", sid, opencode_session_id=sid,
                                launch_generation="completion-generation"),
            mcp_servers=("fixture-mcp", secret, "fixture-mcp"))
        async def observed(**kwargs):
            return _completion_validation(sandbox)
        monkeypatch.setattr(orchestrator, "observe_evidence", observed)
        try:
            invocation = orchestrator._verify_factory_completion(home=tmp_path,
                issue=IssueContext(700, "epic", "build", {"worklink:epic"}), record=record,
                test_command="pytest -q", started_at=datetime.now(UTC),
                runner=_completion_runner(sandbox, case=case))
            if case == "success":
                await invocation
            else:
                with pytest.raises(WorklinkError):
                    await invocation
            encoded = (tmp_path / "state/worklink/evidence/700-1.json").read_text()
            evidence = json.loads(encoded)
            assert evidence["opencode_session_id"] == sid
            assert evidence["mcp_servers"] == ["fixture-mcp", "<redacted>", "fixture-mcp"]
            assert secret not in encoded
            assert evidence["status"] == ("completed" if case == "success" else "failed")
            if case == "success":
                from mimir_cultivate.worklink import control, identities
                from mimir_cultivate.worklink.worker_client import WorkerClient
                assert evidence["review_ready"] is True
                save_factory_record(tmp_path, record)
                loop = asyncio.get_running_loop()
                class Peer:
                    async def session_cancel(self, handle):
                        future = asyncio.run_coroutine_threadsafe(controller.cancel(), loop)
                        assert await asyncio.wrap_future(future)
                monkeypatch.setattr(WorkerClient, "for_path_checkout", lambda *a, **kw: Peer())
                monkeypatch.setattr(identities, "get_identities", lambda: SimpleNamespace(worklink_uid=os.geteuid()))
                monkeypatch.setattr(FeatureFactoryBackend, "status", lambda *a, **kw: record.status)
                result = await asyncio.to_thread(control.stop_worklink, tmp_path, 700,
                    runner=lambda argv: cp(argv))
                assert result.stopped and result.claim_released
                assert (tmp_path / "state/worklink/evidence/700-1.json").read_text() == encoded
        finally:
            await controller.release()


def test_factory_completion_requires_entire_success_conjunction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, factory_completion_sandbox: Path,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = factory_completion_sandbox
    validation = _completion_validation(sandbox)

    async def observed(**kwargs: object) -> EvidenceValidation:
        assert kwargs["gate_rerun_max_failures"] == 4
        return validation

    monkeypatch.setattr(orchestrator, "observe_evidence", observed)
    evidence_path, pr_url = asyncio.run(
        orchestrator._verify_factory_completion(
            home=tmp_path,
            issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
            record=_completion_record(sandbox),
            test_command="pytest -q",
            gate_rerun_max_failures=4,
            started_at=datetime.now(UTC),
            runner=_completion_runner(sandbox, case="success"),
        )
    )

    evidence = json.loads(evidence_path.read_text(encoding="utf-8"))
    assert pr_url == "https://github.com/owner/repo/pull/42"
    assert evidence["status"] == "completed"
    assert evidence["head_sha"] == "a" * 40


@pytest.mark.parametrize(("status_repo", "forge_repo"), [
    ("owner/repo", "Owner/repo"), ("Owner/repo", "owner/repo"),
])
def test_factory_completion_matches_forge_pr_casing_but_not_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, factory_completion_sandbox: Path,
    status_repo: str, forge_repo: str,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = factory_completion_sandbox
    record = _completion_record(sandbox)
    status_url = f"https://github.com/{status_repo}/pull/42"
    object.__setattr__(record, "status", parse_factory_status({
        **record.status.to_json(), "pr_url": status_url,
    }))
    validation = _completion_validation(sandbox)
    validation = replace(validation, evidence=replace(validation.evidence, pr_url=status_url))

    async def observed(**kwargs: object) -> EvidenceValidation:
        return validation

    monkeypatch.setattr(orchestrator, "observe_evidence", observed)
    base_runner = _completion_runner(sandbox, case="success")
    live_url = f"https://github.com/{forge_repo}/pull/42"

    def runner(args: Sequence[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        result = base_runner(args, **kwargs)
        if list(args)[:2] == ["gh", "api"]:
            payload = json.loads(result.stdout)
            payload["html_url"] = live_url
            payload["base"]["repo"]["full_name"] = forge_repo
            payload["head"]["repo"]["full_name"] = forge_repo
            return cp(args, stdout=json.dumps(payload))
        return result

    def verify() -> tuple[Path, str]:
        return asyncio.run(orchestrator._verify_factory_completion(
            home=tmp_path,
            issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
            record=record, test_command="pytest -q",
            started_at=datetime.now(UTC), runner=runner,
        ))

    assert verify()[1] == status_url
    for live_url in (
        f"https://github.com/{forge_repo}-old/pull/42",
        f"https://github.com/{forge_repo}/pull/43",
        f"https://other.example/{forge_repo}/pull/42",
    ):
        with pytest.raises(WorklinkError, match="GitHub PR URL mismatch"):
            verify()


@pytest.mark.parametrize("pr_base", [None, "develop"])
def test_factory_completion_rejects_unbound_base_before_external_verification(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    pr_base: str | None,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    record = _completion_record(sandbox)
    status = record.status
    assert status is not None
    object.__setattr__(record, "status", replace(status, pr_base=pr_base))
    external_calls: list[str] = []

    async def observed(**kwargs: object) -> EvidenceValidation:
        external_calls.append("evidence")
        return _completion_validation(sandbox)

    def runner(
        args: Sequence[str] | str,
        **kwargs: object,
    ) -> subprocess.CompletedProcess[str]:
        external_calls.append("runner")
        return cp(args)

    monkeypatch.setattr(orchestrator, "observe_evidence", observed)
    with pytest.raises(orchestrator.WorklinkError, match="base mismatch"):
        asyncio.run(
            orchestrator._verify_factory_completion(
                home=tmp_path,
                issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
                record=record,
                test_command="pytest -q",
                started_at=datetime.now(UTC),
                runner=runner,
            )
        )

    assert external_calls == []


def test_factory_completion_failure_never_transitions_to_review(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    transitions: list[dict[str, object]] = []

    class Claims:
        def transition_issue(self, *args: object, **kwargs: object) -> None:
            transitions.append(kwargs)

    async def reject(**kwargs: object) -> tuple[Path, str]:
        raise orchestrator.WorklinkError("verification rejected")

    monkeypatch.setattr(orchestrator, "_verify_factory_completion", reject)
    with pytest.raises(orchestrator.WorklinkError, match="verification rejected"):
        asyncio.run(
            WorklinkRunner(home=tmp_path, repo=tmp_path)._finish_factory_070(
                issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
                claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
                claims=Claims(),
                backend=object(),
                compute=object(),
                factory_record=_completion_record(sandbox),
                test_cmd="pytest -q",
                runner=lambda args: cp(args),
                started_at=datetime.now(UTC),
            )
        )

    assert transitions == []


def test_factory_needs_human_transitions_epic_to_parked_tracker_state(
    tmp_path: Path,
) -> None:
    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    transitions: list[tuple[int, dict[str, object]]] = []

    class Claims:
        def transition_issue(self, issue_id: int, **kwargs: object) -> None:
            transitions.append((issue_id, kwargs))

    record = _factory_lifecycle_record(sandbox, LaunchHandle("local_subprocess", "123", 456))
    record = record.observed(
        _factory_lifecycle_status(sandbox, status="needs-human"),
        datetime.now(UTC).isoformat(),
    )
    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=tmp_path)._finish_factory_070(
            issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
            claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC), budget_attempt=1),
            claims=Claims(),
            backend=object(),
            compute=object(),
            factory_record=record,
            test_cmd="pytest -q",
            runner=lambda args: cp(args),
            started_at=datetime.now(UTC),
        )
    )

    assert result.status == "needs-human"
    assert transitions == [
        (
            700,
            {
                "status": "blocked",
                "review_ready": False,
                "attempt": 1,
                "reason": "factory run is parked; no control-plane snapshot published",
            },
        )
    ]


@pytest.mark.parametrize(
    ("lock", "dead_lock", "action"),
    [
        ("absent", False, "claim"), ("stale", False, "steal"),
        # Keep synthetic parked/dead-lock coverage alongside realistic CLI status.
        ("stale", True, "steal"), ("fresh", False, None),
    ],
)
@pytest.mark.parametrize("local_compute", [False, True], ids=["fake", "local"])
@pytest.mark.parametrize("retained_session", ["session-1", "session-2"])
@pytest.mark.parametrize("idle_park", [False, True], ids=["operator-park", "idle-park"])
@pytest.mark.parametrize("live_running", [False, True], ids=["live-parked", "dead-driver-running"])
def test_process_era_recovery_never_guesses_a_daemon_host_or_consumes_a_claim(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    lock: str,
    dead_lock: bool,
    action: str | None,
    local_compute: bool,
    retained_session: str,
    idle_park: bool,
    live_running: bool,
) -> None:
    # These retained legacy clones predate the executor's path-addressed root.
    monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(tmp_path / "executor-root"))
    _stub_factory_launch_identity(monkeypatch)
    from mimir_cultivate.worklink.compute import LocalSubprocessComputeBackend
    from mimir_cultivate.worklink.run_state import process_start_ticks

    _configure_opencode_oauth(tmp_path, monkeypatch)
    attempt = 3 if local_compute else 1
    original_checkout = tmp_path / ".worklink" / "repo" / f"700-{attempt}"
    sandbox = (
        original_checkout / ".factory-sandboxes" / "700"
        if local_compute else tmp_path / "sandbox"
    )
    sandbox.mkdir(parents=True)
    repo = tmp_path / "repo"
    repo.mkdir()
    if local_compute:
        os.utime(original_checkout, (1, 1))

    def prune_in_child() -> list[str]:
        # Exercise production pruning in another process, including its interlock.
        script = """
import json, sys
from pathlib import Path
from mimir_cultivate.worklink.autonomy import prune_stale_attempt_checkouts_for_home
home, repo = map(Path, sys.argv[1:])
pruned = prune_stale_attempt_checkouts_for_home(home, repo=repo)
print(json.dumps([str(path) for path in pruned]))
"""
        child = subprocess.run(
            [sys.executable, "-c", script, str(tmp_path), str(repo)],
            capture_output=True, text=True, timeout=SUBPROCESS_HANG_GUARD_SECONDS, check=True,
        )
        return json.loads(child.stdout)
    historical = {"reason": "opaque and nonauthoritative"}

    def status(value: str, lock_value: str, next_value: str | None = None, owner: str | None = None):
        payload: dict[str, Any] = {
            "run_id": "700",
            "issue_key": "700",
            "valid": True,
            "sandbox_path": str(sandbox),
            "status": value,
            "mode": "autonomous",
            "branch": "epic/700",
            "pr_base": "main",
            "pr_draft": False,
            "lock": lock_value,
            "dead_lock": dead_lock if lock_value == lock else False,
            "lock_session": None if lock_value == "absent" else owner or retained_session,
            "gates": {},
            "steps": [{"agent": "implementation", "status": "running", "attempts": 1}],
            "slices": [{
                "id": "factory-070-migration", "status": "ready", "attempts": 0,
                "extra_attempts": 0, "retry_limit": 5,
            }],
            "validator": None,
            "pr_url": None,
            "terminal_result": historical,
        }
        if next_value is not None:
            payload["next"] = next_value
        return parse_factory_status(payload)

    live_parked = parse_factory_status({
        **status("needs-human", lock).to_json(),
        "park_snapshot": str(sandbox / ".factory" / ".parked" / "700"),
    })
    live_initial = status("running", lock, "implementation") if live_running else live_parked
    statuses = [live_initial, live_initial]
    credential_settings = (("credential.https://github.com.helper", "!recovery-helper"),)

    def capture_credentials(trusted_repo):
        assert trusted_repo == repo
        return credential_settings

    monkeypatch.setattr("mimir_cultivate.worklink.orchestrator._git_credential_settings", capture_credentials)
    if action is not None:
        statuses.append(status("running" if live_running else "needs-human", "fresh", "implementation"))
    if live_running:
        statuses.append(replace(live_parked, lock="fresh", dead_lock=False, lock_session=retained_session, next="implementation", next_present=True))
    statuses.extend([
        status("running", "fresh", "implementation"),
        status("running", "absent", "implementation"),
        status("running", "absent", "implementation"),
        status("needs-human", "fresh", owner="session-3"),
    ])
    calls: list[tuple[str, ...]] = []

    class Backend(FeatureFactoryBackend):
        poll_interval_s = 0

        def status(self, run_id: str, *, sandbox: Path, launcher: str):
            calls.append(("status", run_id, str(sandbox), launcher))
            return statuses.pop(0)

        def lock(self, run_id: str, selected_action: str, **kwargs: Any) -> None:
            calls.append(("lock", run_id, selected_action, kwargs["session"], str(kwargs["sandbox"])))

        def terminal(self, run_id: str, value: str, **kwargs: Any):
            calls.append(("park", run_id, value, str(kwargs["sandbox"])))

        def resume(self, run_id: str, **kwargs: Any):
            calls.append(("resume", run_id, kwargs["session"], str(kwargs["sandbox"])))
            return self.status(
                run_id,
                sandbox=kwargs["sandbox"],
                launcher=kwargs["launcher"],
            )

        def heartbeat(self, run_id: str, **kwargs: Any) -> None:
            calls.append(("heartbeat", run_id, kwargs["session"], str(kwargs["sandbox"])))

        def work_spec(self, order: WorkOrder, **kwargs: Any) -> WorkSpec:
            return FeatureFactoryBackend(entrypoint="/opt/factory/bin/factory.js").work_spec(
                order, **kwargs
            )

    class Compute:
        name = "local_subprocess"

        def __init__(self) -> None:
            self.handle = LaunchHandle("local_subprocess", "99999998", 456)
            self.process: subprocess.Popen | None = None
            self.cancelled = False
            self.cleaned = False
            self.launches = 0

        async def launch(self, spec: WorkSpec) -> LaunchHandle:
            self.launches += 1
            pytest.fail("a process-era run cannot manufacture a daemon session identity")

        async def wait(self, handle: LaunchHandle, timeout_s: int) -> ComputeResult:
            pytest.fail("legacy recovery must refuse before host observation")

        def job_alive(self, handle: LaunchHandle) -> bool:
            return True

        async def cancel(self, handle: LaunchHandle) -> None:
            self.cancelled = True

        async def cleanup(self, handle: LaunchHandle) -> None:
            self.cleaned = True

    class LocalCompute(Compute, LocalSubprocessComputeBackend):
        async def launch(self, spec: WorkSpec) -> LaunchHandle:
            self.spec = spec
            return await super().launch(spec)

    def runner(args: Sequence[str] | str, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "700"]:
            return cp(args, stdout=json.dumps({
                "id": 700, "title": "epic", "description": "build",
                "labels": ["worklink", "worklink:epic", "worklink:ready"], "comments": [],
            }))
        if isinstance(args, list) and args[-2:] == ["rev-parse", "--show-toplevel"]:
            return cp(args, stdout=f"{sandbox}\n")
        if isinstance(args, list) and args[-2:] == ["rev-parse", "--absolute-git-dir"]:
            return cp(args, stdout=f"{sandbox / '.git'}\n")
        if isinstance(args, list) and args[-2:] == ["branch", "--show-current"]:
            return cp(args, stdout="epic/700\n")
        if isinstance(args, list) and args[-3:] == ["config", "--get", "remote.origin.url"]:
            return cp(args, stdout="git@github.com:owner/repo.git\n")
        if isinstance(args, list) and "rev-parse" in args:
            return cp(args, stdout="a" * 40 + "\n")
        if isinstance(args, list) and args[:4] == ["git", "-C", str(tmp_path / "repo"), "config"]:
            return cp(args, stdout="git@github.com:owner/repo.git\n")
        return cp(args)

    retained = FactoryRunRecord(
        run_id="700",
        issue_id=700,
        attempt=attempt,
        repository="owner/repo",
        base_ref="main",
        branch="epic/700",
        launcher="/opt/factory/bin/factory.js",
        sandbox=str(sandbox),
        session=retained_session,
        handle=LaunchHandle("local_subprocess", "99999999", 456),
        status=status(
            "running" if lock == "absent" else "failed" if lock == "stale" else "needs-human",
            lock,
        ),
        observed_at="2026-08-18T12:00:00+00:00",
        transcript=str(tmp_path / "retained-driver.jsonl"),
        controller_phase="stopped" if lock == "stale" else "parked",
        controller_error=(
            "factory driver idle: no progress since 2026-08-18T11:45:00+00:00"
            if idle_park else None
        ),
    )
    claim = ClaimRecord(
        700, attempt, "agent", datetime.now(UTC),
        budget_attempt=4 if local_compute else None,
    )
    save_factory_record(tmp_path, retained)

    def claim_issue(self: object, *args: object, **kwargs: Any) -> ClaimResult:
        if local_compute:
            assert prune_in_child() == []
        kwargs["before_claim"]()
        refreshed = load_factory_record(tmp_path, "700")
        assert refreshed is not None
        assert refreshed.status == live_initial
        assert refreshed.session == retained.session
        assert refreshed.observed_at != retained.observed_at
        assert refreshed.controller_error == retained.controller_error
        return ClaimResult(True, claim)

    def release_issue(*args: object, **kwargs: object) -> bool:
        if local_compute:
            assert prune_in_child() == []
            assert sandbox.is_dir()
        return True

    monkeypatch.setattr(ChainlinkClaims, "claim_issue", claim_issue)
    monkeypatch.setattr(ChainlinkClaims, "_lock_still_held_by", lambda self, record: record is claim)
    monkeypatch.setattr(ChainlinkClaims, "transition_issue", lambda *args, **kwargs: None)
    monkeypatch.setattr(ChainlinkClaims, "release_issue", release_issue)
    monkeypatch.setattr(FeatureFactoryBackend, "admit", lambda self: Path(retained.launcher))
    compute = LocalCompute() if local_compute else Compute()
    # Poll promptly in this recovery test; production retains its 10s cadence.
    backend = Backend(entrypoint=retained.launcher, poll_interval_s=0.05)
    try:
        result = asyncio.run(
            WorklinkRunner(
                home=tmp_path, repo=repo, agent_id="agent", runner=runner,
                registry=SimpleNamespace(get=lambda name: backend, select_compute=lambda **kw: compute),
            )._run_factory_070(700, autonomous=False)
        )
    finally:
        if compute.process is not None:
            if compute.process.poll() is None:
                compute.process.kill()
            compute.process.wait(timeout=10)
    assert result.status == "blocked", result.reason
    assert calls == [("status", "700", str(sandbox), retained.launcher)]
    assert load_factory_record(tmp_path, "700") == retained
    assert not compute.cancelled and not compute.cleaned and compute.launches == 0
    assert sandbox.is_dir()


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("retired_journal", []),
        ("dangling_journal", []),
        ("linked_artifacts", []),
        ("fresh_foreign", ["status"]),
        ("changed_owner", ["status"]),
        ("changed_history", ["status"]),
        ("missing_next", ["status"]),
        ("live_process", ["status"]),
        # Identity is resolved before any lock or resume, so a refusal changes nothing.
        ("identity_refused", ["status"]),
        ("release_failed", ["status"]),
        ("release_held", ["status"]),
        ("release_owner", ["status"]),
        ("release_history", ["status"]),
        ("release_status", ["status"]),
        ("release_next", ["status"]),
    ],
)
def test_factory_recovery_rejection_command_matrix(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    expected: list[str],
) -> None:
    _stub_factory_launch_identity(monkeypatch)
    import mimir_cultivate.worklink.orchestrator as orchestrator

    if case == "identity_refused":
        class RefusingForge:
            def __init__(self, *, token: str) -> None:
                pass

            def verify_identity(self, login: str) -> str:
                raise GitHubIdentityVerificationError("credential is not factory-owner")

        monkeypatch.setattr(orchestrator, "GitHubForgeClient", RefusingForge)

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    artifacts = sandbox / ".factory/700/artifacts"
    if case in {"retired_journal", "dangling_journal", "linked_artifacts"}:
        artifacts.parent.mkdir(parents=True)
        journal = artifacts / "post-merge-repairs.md"
        if case == "linked_artifacts":
            other = tmp_path / "other"
            other.mkdir()
            artifacts.symlink_to(other, target_is_directory=True)
        else:
            artifacts.mkdir()
            if case == "retired_journal":
                journal.write_text("legacy repair journal")
            else:
                journal.symlink_to("missing-journal")
    history = {"reason": "opaque"}

    def status(
        *,
        lock: str,
        owner: str | None,
        current: str = "needs-human",
        next_present: bool = True,
        changed_history: bool = False,
    ) -> Any:
        payload = {
            **_factory_lifecycle_status(
                sandbox,
                status=current,
                lock=lock,
                session=owner,
            ).to_json(),
            "terminal_result": {"reason": "changed"} if changed_history else history,
        }
        if not next_present:
            payload.pop("next", None)
        return parse_factory_status(payload)

    if case == "fresh_foreign":
        statuses = [status(lock="fresh", owner="foreign")]
    elif case == "changed_owner":
        statuses = [
            status(lock="absent", owner=None),
            status(lock="fresh", owner="foreign"),
        ]
    elif case == "changed_history":
        statuses = [
            status(lock="absent", owner=None),
            status(lock="fresh", owner="session-1", changed_history=True),
        ]
    elif case == "missing_next":
        statuses = [
            status(lock="fresh", owner="session-1"),
            status(
                lock="fresh",
                owner="session-1",
                current="running",
                next_present=False,
            ),
        ]
    elif case.startswith("release_"):
        statuses = [
            status(lock="fresh", owner="session-1"),
            status(lock="fresh", owner="session-1", current="running"),
            status(
                lock="fresh" if case == "release_held" else "absent",
                owner="session-1" if case == "release_owner" else None,
                current="needs-human" if case == "release_status" else "running",
                changed_history=case == "release_history",
                next_present=case != "release_next",
            ),
        ]
    else:
        statuses = [status(lock="fresh", owner="session-1")]
    events: list[str] = []

    class Backend(FeatureFactoryBackend):
        poll_interval_s = 0

        def status(self, *args: object, **kwargs: object) -> Any:
            events.append("status")
            return statuses.pop(0)

        def lock(self, run_id: str, action: str, **kwargs: object) -> None:
            events.append(f"lock:{action}")
            if case == "release_failed":
                raise FactoryContractError("release refused")

        def resume(self, run_id: str, **kwargs: object) -> Any:
            events.append("resume")
            return self.status(run_id, **kwargs)

    class Compute:
        async def launch(self, spec: WorkSpec) -> LaunchHandle:
            raise AssertionError("rejected recovery launched a duplicate process")

    retained = _factory_lifecycle_record(
        sandbox,
        LaunchHandle("local_subprocess", "999999999", 1),
    )
    retained = replace(
        retained,
        status=status(lock="fresh", owner="session-1"),
        session="session-1",
        observed_at="2026-08-18T12:00:00+00:00",
        controller_phase="parked",
    )
    save_factory_record(tmp_path, retained)
    monkeypatch.setattr(
        orchestrator,
        "_verify_factory_recovery_binding",
        lambda **kwargs: sandbox,
    )
    monkeypatch.setattr(
        orchestrator,
        "factory_process_is_alive",
        lambda record: case == "live_process",
    )
    monkeypatch.setattr(
        orchestrator,
        "factory_process_is_verified_dead",
        lambda record: case != "live_process",
    )
    if case.startswith("release_"):
        _configure_opencode_oauth(tmp_path, monkeypatch)
        monkeypatch.setattr(orchestrator, "_repo_remote_url", lambda *args, **kwargs: "https://github.com/owner/repo.git")
        monkeypatch.setattr(orchestrator, "_factory_checkout_repository", lambda *args: "owner/repo")
        monkeypatch.setattr(orchestrator, "_git_credential_settings", lambda repo: ())

    class Claims:
        def transition_issue(self, issue_id: int, **kwargs: object) -> None:
            assert issue_id == 700
            assert kwargs == {
                "status": "blocked", "review_ready": False, "attempt": 1,
                "reason": f"factory recovery could not verify the retained lock was released; retained sandbox: {sandbox}",
            }

    async def recover() -> WorklinkRunResult:
        return await WorklinkRunner(home=tmp_path, repo=tmp_path)._recover_factory_070(
                issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
                claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
                claims=Claims(),
                backend=Backend(),
                compute=Compute(),
                retained=retained,
                launcher=Path(retained.launcher),
                repo_slug="owner/repo",
                base="main",
                test_cmd="pytest -q",
                runner=lambda args: cp(args),
                work_item_json=orchestrator.render_work_item(IssueContext(700, "epic", "build", {"worklink:epic"})),
        )

    if case == "linked_artifacts":
        error, message = orchestrator.FactoryRecordError, "could not inspect the retained repair journal"
    elif case in {"retired_journal", "dangling_journal"}:
        from mimir_cultivate.worklink.factory_state import FactoryRepairJournalRetired

        error, message = FactoryRepairJournalRetired, r"finish or discard this run on 0\.14\.3 first"
    else:
        error, message = WorklinkError, "legacy factory host"
    with pytest.raises(error, match=message):
        asyncio.run(recover())
    assert events == expected
    assert load_factory_record(tmp_path, "700") == retained


@pytest.mark.parametrize(
    ("autonomous", "existing_start", "write_failure"),
    [
        (True, False, None),
        (False, False, None),
        (True, True, None),
        (False, True, None),
        (True, False, "transition"),
        (True, False, "record"),
    ],
)
def test_factory_recovery_launch_start(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    autonomous: bool,
    existing_start: bool,
    write_failure: str | None,
) -> None:
    _stub_factory_launch_identity(monkeypatch)
    import mimir_cultivate.worklink.dispatch_failures as failures
    import mimir_cultivate.worklink.orchestrator as orchestrator

    _configure_opencode_oauth(tmp_path, monkeypatch)
    sandbox = tmp_path / "checkout/.factory-sandboxes/chainlink-700"
    sandbox.mkdir(parents=True)
    pre = replace(_factory_lifecycle_status(sandbox, status="needs-human", session="ses_test1", park_snapshot=str(tmp_path / "parked")), run_id="chainlink-700")
    resumed = _factory_lifecycle_status(sandbox, status="running")
    released = replace(pre, lock="absent", lock_session=None)
    retained = replace(
        _factory_lifecycle_record(sandbox, LaunchHandle("opencode_daemon", "ses_test1", opencode_session_id="ses_test1", launch_generation="test-generation")),
        run_id="chainlink-700",
        attempt=3,
        status=pre,
        controller_phase="parked",
        children_reaped=True,  # The old run's acknowledgement cannot cover a relaunch.
    )
    handle = LaunchHandle("opencode_daemon", "ses_test2", opencode_session_id="ses_test2", launch_generation="test-generation")
    from mimir_cultivate.worklink import daemon_health
    monkeypatch.setattr(daemon_health, "daemon_health", lambda env: {"ok": True})
    state_dir = failures.dispatch_failure_state_dir(tmp_path)
    key = "worklink-factory_start:700:chainlink-700:3"
    expected = {
        "kind": "factory_start", "issue_id": 700, "issue_title": "epic",
        "run_id": "chainlink-700", "attempt": 3,
        "pr_url": None, "delivery_key": key, "notified": existing_start,
    }
    if existing_start:
        failures.record_factory_transition(
            state_dir, kind="factory_start", issue_id=700, issue_title="epic", run_id="chainlink-700", attempt=3,
        )
        with failures.failure_state_transaction(state_dir) as state:
            state["factory_transitions"][key]["notified"] = True
    save_factory_record(tmp_path, retained)
    events: list[str] = []

    class Backend(FeatureFactoryBackend):
        def status(self, *args: object, **kwargs: object) -> Any:
            return released if "released" in events else pre

        def resume(self, *args: object, **kwargs: object) -> Any:
            return resumed

        def lock(self, run_id: str, action: str, **kwargs: object) -> None:
            assert action == "release" and kwargs["session"] == retained.session
            events.append("released")

    class Compute:
        async def rearm_session(self, selected: LaunchHandle) -> str:
            assert selected == retained.handle
            return "reattach"

        async def launch(self, spec: WorkSpec) -> LaunchHandle:
            events.append("launch")
            assert spec.attempt == retained.attempt
            assert "--session" not in (spec.local_argv or ())
            return handle

        async def cancel(self, selected: LaunchHandle) -> None:
            assert selected in (retained.handle, handle)
            events.append("cancel")

        async def cleanup(self, selected: LaunchHandle) -> None:
            assert selected in (retained.handle, handle)
            events.append("cleanup")

    async def supervise(self: object, **kwargs: Any) -> str:
        events.append("supervise")
        assert kwargs["factory_record"].handle == handle
        assert kwargs["factory_record"].children_reaped is False
        assert kwargs["autonomous"] is autonomous
        persisted = load_factory_record(tmp_path, retained.run_id)
        assert persisted.handle == handle
        assert persisted.children_reaped is False
        transitions = failures.load_failure_state(state_dir).get("factory_transitions", {})
        assert transitions == (
            {key: expected} if (autonomous or existing_start) and write_failure != "transition" else {}
        )
        return "supervised"

    def fail_write(*args: object, **kwargs: object) -> None:
        raise OSError("recovery persistence failed")

    monkeypatch.setattr(orchestrator, "_verify_factory_recovery_binding", lambda **kwargs: sandbox)
    monkeypatch.setattr(orchestrator, "factory_process_is_alive", lambda record: False)
    monkeypatch.setattr(orchestrator, "factory_process_is_verified_dead", lambda record: True)
    monkeypatch.setattr(orchestrator, "_repo_remote_url", lambda *args, **kwargs: "https://github.com/owner/repo.git")
    monkeypatch.setattr(orchestrator, "_factory_checkout_repository", lambda *args: "owner/repo")
    monkeypatch.setattr(WorklinkRunner, "_supervise_factory_070", supervise)
    if write_failure == "transition":
        monkeypatch.setattr(failures, "atomic_write_json", fail_write)
    elif write_failure == "record":
        save_record = orchestrator.save_factory_record
        def fail_relaunched(home, record):
            if record.handle == handle:
                fail_write()
            save_record(home, record)
        monkeypatch.setattr(orchestrator, "save_factory_record", fail_relaunched)

    recovery = WorklinkRunner(home=tmp_path, repo=tmp_path)._recover_factory_070(
        issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
        claim_record=ClaimRecord(700, 3, "agent", datetime.now(UTC)),
        claims=object(),
        backend=Backend(entrypoint=retained.launcher),
        compute=Compute(),
        retained=retained,
        launcher=Path(retained.launcher),
        repo_slug="owner/repo",
        base="main",
        test_cmd="pytest -q",
        runner=lambda args: cp(args),
        work_item_json=orchestrator.render_work_item(IssueContext(700, "epic", "build", {"worklink:epic"})),
        autonomous=autonomous,
    )
    if write_failure == "record":
        with pytest.raises(OSError, match="recovery persistence failed"):
            asyncio.run(recovery)
        assert events == ["cancel", "cleanup", "released", "launch", "cancel", "cleanup"]
        assert not failures.load_failure_state(state_dir).get("factory_transitions")
        saved = load_factory_record(tmp_path, retained.run_id)
        assert saved.handle is None
    else:
        assert asyncio.run(recovery) == "supervised"
        assert events == ["cancel", "cleanup", "released", "launch", "supervise"]


@pytest.mark.parametrize(
    ("initial_status", "initial_lock", "case", "expected"),
    [
        ("running", "fresh", "ok", [
            "status", "terminal", "status", "resume", "status", "lock:release", "status", "launch", "supervise",
        ]),
        ("running", "stale", "ok", [
            "status", "lock:steal", "status", "terminal", "status", "resume", "status",
            "lock:release", "status", "launch", "supervise",
        ]),
        ("needs-human", "fresh", "ok", [
            "status", "resume", "status", "lock:release", "status", "launch", "supervise",
        ]),
        ("running", "fresh", "terminal_failure", ["status", "terminal"]),
        ("running", "fresh", "bad_status", ["status", "terminal", "status"]),
        ("running", "fresh", "bad_next", ["status", "terminal", "status"]),
        ("running", "fresh", "bad_owner", ["status", "terminal", "status"]),
        ("running", "fresh", "live", ["status"]),
        ("running", "fresh", "unverified", ["status"]),
        ("running", "fresh", "foreign", ["status"]),
    ],
)
def test_factory_recovery_parks_running_before_resume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    initial_status: str, initial_lock: str, case: str, expected: list[str],
) -> None:
    _stub_factory_launch_identity(monkeypatch)
    import mimir_cultivate.worklink.orchestrator as orchestrator

    _configure_opencode_oauth(tmp_path, monkeypatch)
    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    expected_park_reason = (
        "controller recovery: retained driver verified dead while factory status "
        "was running; parked for fresh-session resume"
    )
    state: dict[str, Any] = {
        "status": initial_status,
        "lock": initial_lock,
        "owner": "foreign" if case == "foreign" else "session-1",
        "next": "implementation",
        "terminal_result": None,
    }
    events: list[str] = []

    def snapshot() -> Any:
        return parse_factory_status({
            **_factory_lifecycle_status(sandbox, status=state["status"]).to_json(),
            "lock": state["lock"], "lock_session": state["owner"],
            "dead_lock": state["lock"] == "stale",
            "next": state["next"], "terminal_result": state["terminal_result"],
        })

    pre = snapshot()
    retained = replace(
        _factory_lifecycle_record(sandbox, LaunchHandle("local_subprocess", "999999999", 1)),
        status=pre, observed_at="2026-08-18T12:00:00+00:00",
    )
    save_factory_record(tmp_path, retained)

    class Backend(FeatureFactoryBackend):
        def status(self, *args: object, **kwargs: object) -> Any:
            events.append("status")
            return snapshot()

        def terminal(self, run_id: str, status: str, *, reason: str, **kwargs: object) -> None:
            events.append("terminal")
            assert (run_id, status, reason) == ("700", "needs-human", expected_park_reason)
            assert kwargs == {"sandbox": sandbox, "launcher": retained.launcher}
            if case == "terminal_failure":
                raise FactoryContractError("terminal refused")
            state["status"] = "running" if case == "bad_status" else "needs-human"
            state["terminal_result"] = {"reason": reason}
            if case == "bad_next":
                state["next"] = "changed-step"
            if case == "bad_owner":
                state["owner"] = "foreign"

        def resume(self, run_id: str, **kwargs: object) -> Any:
            events.append("resume")
            if state["status"] != "needs-human":
                raise FactoryContractError("factory resume requires current status needs-human")
            if initial_status == "running":
                saved = load_factory_record(tmp_path, "700")
                assert saved.status is not None
                assert saved.status.status == "needs-human"
                assert saved.status.terminal_result == {"reason": expected_park_reason}
            state["status"] = "running"
            return self.status(run_id, **kwargs)

        def lock(self, run_id: str, action: str, **kwargs: object) -> None:
            events.append(f"lock:{action}")
            assert kwargs["session"] == retained.session
            if action == "steal":
                state["lock"] = "fresh"
            else:
                assert action == "release"
                state["lock"] = "absent"
                state["owner"] = None

    class Compute:
        async def launch(self, spec: WorkSpec) -> LaunchHandle:
            events.append("launch")
            _assert_fresh_driver_launch(spec, sandbox.parent.parent, "700")
            return LaunchHandle("local_subprocess", "999999998", 2)

    class Claims:
        def transition_issue(self, issue_id: int, **kwargs: object) -> None:
            assert issue_id == 700
            assert kwargs == {
                "status": "blocked", "review_ready": False, "attempt": 1,
                "reason": (
                    "factory recovery could not verify the running factory was parked; "
                    f"retained sandbox: {sandbox}"
                ),
            }

    async def supervise(self: object, **kwargs: Any) -> str:
        events.append("supervise")
        return "supervised"

    monkeypatch.setattr(orchestrator, "_verify_factory_recovery_binding", lambda **kwargs: sandbox)
    monkeypatch.setattr(orchestrator, "factory_process_is_alive", lambda record: case == "live")
    monkeypatch.setattr(orchestrator, "factory_process_is_verified_dead", lambda record: case != "unverified")
    monkeypatch.setattr(orchestrator, "_repo_remote_url", lambda *args, **kwargs: "https://github.com/owner/repo.git")
    monkeypatch.setattr(orchestrator, "_factory_checkout_repository", lambda *args: "owner/repo")
    monkeypatch.setattr(orchestrator, "_git_credential_settings", lambda repo: ())
    monkeypatch.setattr(WorklinkRunner, "_supervise_factory_070", supervise)
    issue = IssueContext(700, "epic", "build", {"worklink:epic"})

    async def recover() -> Any:
        return await WorklinkRunner(home=tmp_path, repo=tmp_path)._recover_factory_070(
            issue=issue,
            claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
            claims=Claims(), backend=Backend(entrypoint=retained.launcher), compute=Compute(),
            retained=retained, launcher=Path(retained.launcher), repo_slug="owner/repo",
            base="main", test_cmd="pytest -q", runner=lambda args: cp(args),
            work_item_json=orchestrator.render_work_item(issue),
        )

    # A process-era record cannot authorize daemon claim/resume, regardless of
    # apparent process death or the manifest's status. Operator parking is required.
    with pytest.raises(WorklinkError, match="legacy factory host"):
        asyncio.run(recover())
    assert events == ["status"]
    assert load_factory_record(tmp_path, "700") == retained


@pytest.mark.parametrize(("run_id", "source_result"), [
    ("chainlink-700", "original"), ("700", "original"), ("989", "original"),
    ("989", "empty"), ("989", "changed"),
], ids=["canonical", "legacy", "source", "source-empty", "source-changed"])
def test_factory_recovery_binds_work_item_to_retained_run_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, run_id: str, source_result: str,
) -> None:
    """The real canonical render must not refuse a legacy retained run after its lock moved."""
    _stub_factory_launch_identity(monkeypatch)
    import mimir_cultivate.worklink.orchestrator as orchestrator

    _configure_opencode_oauth(tmp_path, monkeypatch)
    if run_id == "989":
        intakes = _install_source_control_fixture(monkeypatch)
        resolver = _source_resolver_fixture(tmp_path, monkeypatch, passthrough=True)
        if source_result == "empty":
            resolver = "exit 0"
        elif source_result == "changed":
            resolver = "printf %s " + shlex.quote(json.dumps({
                "run_id": "990", "title": "Changed", "body": "Original issue now selects another run",
            }))
        (tmp_path / ".factory.json").write_text(json.dumps({"resolve": resolver, "verify": "true"}))
    operator_checkout = tmp_path / "checkout"
    sandbox = operator_checkout / ".factory-sandboxes" / run_id
    sandbox.mkdir(parents=True)
    if run_id == "989":
        (operator_checkout / ".factory.json").write_bytes((tmp_path / ".factory.json").read_bytes())

    def lifecycle(status: str, **changes: Any) -> Any:
        return parse_factory_status({
            **_factory_lifecycle_status(sandbox, status=status).to_json(), "run_id": run_id, **changes,
        })

    pre, resumed = lifecycle("needs-human", lock_session="ses_test1", park_snapshot=str(tmp_path / "parked")), lifecycle("running")
    released = replace(pre, lock="absent", lock_session=None)
    retained = replace(
        _factory_lifecycle_record(sandbox, LaunchHandle("opencode_daemon", "ses_test1", opencode_session_id="ses_test1", launch_generation="test-generation")),
        run_id=run_id, attempt=3, status=pre, controller_phase="parked",
        source_reference=_SOURCE_URL if run_id == "989" else None,
    )
    save_factory_record(tmp_path, retained)
    launched: list[WorkSpec] = []
    events: list[str] = []

    class Backend(FeatureFactoryBackend):
        def status(self, *args: object, **kwargs: object) -> Any:
            assert args[0] == run_id
            return released if "released" in events else pre

        def resume(self, *args: object, **kwargs: object) -> Any:
            return resumed

        def lock(self, run_id: str, action: str, **kwargs: object) -> None:
            assert action == "release"
            events.append("released")

    class Compute:
        async def rearm_session(self, handle: LaunchHandle) -> str:
            assert handle == retained.handle
            return "reattach"

        async def launch(self, spec: WorkSpec) -> LaunchHandle:
            launched.append(spec)
            return LaunchHandle("opencode_daemon", "ses_test2", opencode_session_id="ses_test2", launch_generation="test-generation")

        async def cancel(self, handle):
            assert handle == retained.handle

        async def cleanup(self, handle):
            assert handle == retained.handle

    async def supervise(self: object, **kwargs: Any) -> str:
        return "supervised"

    monkeypatch.setattr(orchestrator, "_verify_factory_recovery_binding", lambda **kwargs: sandbox)
    monkeypatch.setattr(orchestrator, "factory_process_is_alive", lambda record: False)
    monkeypatch.setattr(orchestrator, "factory_process_is_verified_dead", lambda record: True)
    monkeypatch.setattr(orchestrator, "_repo_remote_url", lambda *args, **kwargs: "https://github.com/owner/repo.git")
    monkeypatch.setattr(orchestrator, "_factory_checkout_repository", lambda *args: "owner/repo")
    monkeypatch.setattr(WorklinkRunner, "_supervise_factory_070", supervise)

    from mimir_cultivate.worklink import daemon_health
    monkeypatch.setattr(daemon_health, "daemon_health", lambda env: {"ok": True})
    issue = IssueContext(700, "epic", "build" + (_SOURCE_DESCRIPTION if run_id == "989" else ""),
                         {"worklink:epic"})
    recovery = WorklinkRunner(home=tmp_path, repo=tmp_path)._recover_factory_070(
        issue=issue,
        claim_record=ClaimRecord(700, 3, "agent", datetime.now(UTC)),
        claims=object(),
        backend=Backend(entrypoint=retained.launcher),
        compute=Compute(),
        retained=retained,
        launcher=Path(retained.launcher),
        repo_slug="owner/repo",
        base="main",
        test_cmd="pytest -q",
        runner=lambda args: cp(args),
        work_item_json=orchestrator.render_work_item(issue),
    )
    if run_id == "700":
        with pytest.raises(WorklinkError, match="canonical"):
            asyncio.run(recovery)
        assert launched == [] and events == []
        return
    if source_result != "original":
        with pytest.raises(WorklinkError, match="no longer resolves|different retained run id"):
            asyncio.run(recovery)
        assert launched == [] and events == []
        assert load_factory_record(tmp_path, run_id) == retained
        return
    result = asyncio.run(recovery)
    assert result == "supervised"
    [spec] = launched
    assert spec.local_argv is None
    assert spec.local_checkout == operator_checkout
    assert spec.session_request.kind == "epic"
    assert spec.session_request.text.split()[-1] == (_SOURCE_URL if run_id == "989" else run_id)
    work_item = json.loads(spec.env["MIMIR_WORK_ITEM_JSON"])
    if run_id == "989":
        assert len(intakes) == 1
        assert work_item["run_id"] == "989" and work_item["title"] == "Original source title"
        assert work_item["source"]["url"] == _SOURCE_URL
    else:
        assert work_item == {"run_id": run_id, "title": "epic", "body": "build"}


def test_factory_terminal_recovery_cancels_retained_live_process_without_lock_or_resume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _stub_factory_launch_identity(monkeypatch)
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    terminal = parse_factory_status(
        {
            **_factory_lifecycle_status(
                sandbox,
                status="blocked",
                lock="absent",
                session=None,
            ).to_json(),
            "terminal_result": {"reason": "opaque"},
        }
    )
    handle = LaunchHandle("opencode_daemon", "ses_test1", opencode_session_id="ses_test1", launch_generation="test-generation")
    retained = replace(
        _factory_lifecycle_record(sandbox, handle),
        status=terminal,
        observed_at="2026-08-18T12:00:00+00:00",
        controller_phase="terminal",
    )
    events: list[str] = []

    class Backend:
        host = "opencode"

        def status(self, *args: object, **kwargs: object) -> Any:
            events.append("status")
            return terminal

        def lock(self, *args: object, **kwargs: object) -> None:
            events.append("lock")

        def resume(self, *args: object, **kwargs: object) -> Any:
            events.append("resume")
            return terminal

    class Compute:
        async def cancel(self, selected: LaunchHandle) -> None:
            events.append("cancel")

        async def cleanup(self, selected: LaunchHandle) -> None:
            events.append("cleanup")

    class Claims:
        def transition_issue(self, *args: object, **kwargs: object) -> None:
            events.append("transition")

    monkeypatch.setattr(
        orchestrator,
        "_verify_factory_recovery_binding",
        lambda **kwargs: sandbox,
    )
    monkeypatch.setattr(orchestrator, "factory_process_is_alive", lambda record: True)
    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=tmp_path)._recover_factory_070(
            issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
            claim_record=ClaimRecord(700, 1, "agent", datetime.now(UTC)),
            claims=Claims(),
            backend=Backend(),
            compute=Compute(),
            retained=retained,
            launcher=Path(retained.launcher),
            repo_slug="owner/repo",
            base="main",
            test_cmd="pytest -q",
            runner=lambda args: cp(args),
            work_item_json=orchestrator.render_work_item(IssueContext(700, "epic", "build", {"worklink:epic"})),
        )
    )

    assert result.status == "blocked"
    assert events == ["status", "cancel", "cleanup", "transition"]


@pytest.mark.parametrize(
    "case",
    [
        "repository",
        "base",
        "launcher",
        "session",
        "claim_issue",
        "claim_owner",
        "claim_missing",
        "sandbox",
        "checkout_branch",
        "checkout_repository",
    ],
)
def test_factory_recovery_binding_rejects_every_precontrol_mismatch(
    tmp_path: Path, case: str
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    retained = _factory_lifecycle_record(
        sandbox,
        LaunchHandle("local_subprocess", "999999999", 1),
    )
    replacements: dict[str, object] = {}
    if case == "repository":
        replacements["repository"] = "other/repo"
    elif case == "base":
        replacements["base_ref"] = "develop"
    elif case == "launcher":
        replacements["launcher"] = "/opt/other/factory.js"
    elif case == "session":
        replacements["session"] = None
    elif case == "sandbox":
        replacements["sandbox"] = str(tmp_path / "missing")
    retained = replace(retained, **replacements)
    claim = ClaimRecord(
        701 if case == "claim_issue" else 700,
        1,
        "foreign" if case == "claim_owner" else "agent",
        datetime.now(UTC),
    )

    class Claims:
        agent_id = "agent"

        def _lock_still_held_by(self, record: ClaimRecord) -> bool:
            return case != "claim_missing"

    def runner(args: Sequence[str] | str, **kwargs: object) -> subprocess.CompletedProcess[str]:
        if isinstance(args, list) and args[-2:] == ["rev-parse", "--show-toplevel"]:
            return cp(args, stdout=f"{sandbox}\n")
        if isinstance(args, list) and args[-2:] == ["rev-parse", "--absolute-git-dir"]:
            return cp(args, stdout=f"{sandbox / '.git'}\n")
        if isinstance(args, list) and args[-3:] == ["config", "--get", "remote.origin.url"]:
            remote = "other/repo" if case == "checkout_repository" else "owner/repo"
            return cp(args, stdout=f"git@github.com:{remote}.git\n")
        if isinstance(args, list) and args[-2:] == ["branch", "--show-current"]:
            branch = "wrong" if case == "checkout_branch" else "epic/700"
            return cp(args, stdout=branch + "\n")
        if isinstance(args, list) and "rev-parse" in args:
            return cp(args, stdout="a" * 40 + "\n")
        return cp(args)

    with pytest.raises(orchestrator.WorklinkError):
        orchestrator._verify_factory_recovery_binding(
            runner=WorklinkRunner(home=tmp_path, repo=tmp_path, agent_id="agent"),
            issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
            claim_record=claim,
            claims=Claims(),
            retained=retained,
            launcher=Path("/opt/factory/bin/factory.js"),
            repo_slug="owner/repo",
            base="main",
            command_runner=runner,
        )


@pytest.mark.parametrize(
    ("lease_origin", "sandbox_push", "expected"),
    [
        ("git@github.com:owner/repo.git", None, "owner/repo"),
        ("git@github.com:other/repo.git", None, None),
        (None, "https://github.com/owner/repo.git", "owner/repo"),
    ],
)
def test_factory_checkout_repository_resolves_local_lease_or_push_url(
    tmp_path: Path,
    lease_origin: str | None,
    sandbox_push: str | None,
    expected: str | None,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / "sandbox"
    lease = tmp_path / "lease"
    sandbox.mkdir()
    lease.mkdir()

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        checkout = Path(args[2])
        key = args[-1]
        if key == "remote.origin.url":
            value = str(lease) if checkout == sandbox else lease_origin
        elif key == "remote.origin.pushurl":
            value = sandbox_push if checkout == sandbox else None
        else:
            raise AssertionError(args)
        return cp(args, returncode=0 if value else 1, stdout=f"{value}\n" if value else "")

    resolved = orchestrator._factory_checkout_repository(sandbox, runner)

    def checkout_runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if args[-1] in {"remote.origin.url", "remote.origin.pushurl"}:
            return runner(args)
        return cp(
            args,
            stdout=(
                f"{sandbox}\n"
                if args[-1] == "--show-toplevel"
                else f"{sandbox / '.git'}\n"
                if args[-1] == "--absolute-git-dir"
                else "feature/chainlink-700\n"
                if args[-1] == "--show-current"
                else "a" * 40 + "\n"
            ),
        )

    if expected is None:
        assert resolved == "other/repo"
        with pytest.raises(WorklinkError, match="factory checkout repository mismatch"):
            orchestrator._verify_factory_checkout(
                sandbox,
                "feature/chainlink-700",
                "main",
                checkout_runner,
                repository="owner/repo",
            )
    else:
        assert resolved == expected
        orchestrator._verify_factory_checkout(
            sandbox,
            "feature/chainlink-700",
            "main",
            checkout_runner,
            repository="owner/repo",
        )


def test_factory_lock_refusal_exit_parks_without_terminal_failure(tmp_path: Path) -> None:
    pytest.importorskip("mimir_cultivate")
    from mimir_cultivate.worklink.backends.feature_factory import parse_factory_status
    from mimir_cultivate.worklink.claims import ClaimRecord
    from mimir_cultivate.worklink.compute import ComputeResult, LaunchHandle
    from mimir_cultivate.worklink.dispatch_failures import dispatch_failure_state_dir, load_failure_state
    from mimir_cultivate.worklink.factory_state import FactoryRunRecord, load_factory_record
    from mimir_cultivate.worklink.orchestrator import IssueContext, WorklinkRunner

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    handle = LaunchHandle("local_subprocess", "123", 456)
    transitions: list[dict[str, object]] = []
    git_calls: list[list[str]] = []

    class Compute:
        async def wait(self, selected: LaunchHandle, timeout_s: int) -> ComputeResult:
            return ComputeResult(
                0,
                "A different live session holds the fresh lock, so this invocation "
                "did not acquire the lock or mutate the run.",
                'timestamp=2026-09-03T21:26:16.044Z level=INFO message="disposing instance"',
                handle=selected,
            )

        def job_alive(self, selected: LaunchHandle) -> bool:
            return False

        async def cancel(self, selected: LaunchHandle) -> None:
            raise AssertionError("an exited lock-refusal driver must not be cancelled")

        async def cleanup(self, selected: LaunchHandle) -> None:
            return None

    class Backend:
        poll_interval_s = 0

        def status(self, *args: object, **kwargs: object) -> Any:
            return parse_factory_status(_factory_lifecycle_status(sandbox, status="running").to_json())

        def heartbeat(self, *args: object, **kwargs: object) -> None:
            return None

    class Claims:
        def transition_issue(self, *args: object, **kwargs: object) -> None:
            transitions.append(kwargs)

    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=tmp_path)._supervise_factory_070(
            issue=IssueContext(700, "epic", "build", {"worklink:epic"}),
            claim_record=ClaimRecord(700, 2, "agent", datetime.now(UTC)),
            claims=Claims(),
            backend=Backend(),
            compute=Compute(),
            factory_record=FactoryRunRecord(
                run_id="700", issue_id=700, attempt=1, repository="owner/repo",
                base_ref="main", branch="epic/700", launcher="/opt/factory/bin/factory.js",
                sandbox=str(sandbox), session="session-1", handle=handle,
                status=None, observed_at=None, controller_phase="running",
            ),
            test_cmd="pytest -q",
            runner=lambda args: git_calls.append(list(args)) or cp(args),
            started_at=datetime.now(UTC),
        )
    )

    retained = load_factory_record(tmp_path, "700")
    assert result.status == "needs-human"
    assert result.checkout == sandbox
    assert sandbox.is_dir()
    assert retained is not None and retained.controller_phase == "parked"
    assert transitions[0]["status"] == "blocked"
    notices = list(load_failure_state(dispatch_failure_state_dir(tmp_path))["factory_transitions"].values())
    assert len(notices) == 1 and notices[0]["kind"] == "factory_needs_human"
    assert notices[0]["status"] == "needs-human"
    assert not any("push" in call for call in git_calls)


def test_factory_lock_refusal_ignores_marker_in_stderr_log() -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    result = ComputeResult(
        0,
        "Factory driver exited without acquiring work.",
        "level=INFO message='another live session holds a cache lock'",
    )

    assert orchestrator._factory_lock_refusal(result) is False


def _commit_runner(
    staged_files: dict[str, bytes],
    committed: dict,
    *,
    list_returncode: int = 0,
    unreadable_path: str | None = None,
    text_blob_path: str | None = None,
) -> object:
    """Fake runner for the commit path with controllable staged index blobs."""
    def runner(
        args: Sequence[str],
        *,
        cwd: Path | None = None,
        text: bool = True,
    ) -> subprocess.CompletedProcess:
        tail = list(args)[3:]
        if tail[:2] == ["status", "--porcelain=v1"] and "-z" in tail:
            return cp(args, stdout="".join(f" M {path}\0" for path in staged_files))
        if tail == ["diff", "--cached", "--binary"]:
            return cp(args)
        if tail[:2] == ["add", "-A"]:
            return cp(args)
        if tail == ["diff", "--cached", "--quiet"]:
            return cp(args, returncode=1)  # something is staged
        if tail == [
            "diff", "--cached", "--name-only", "-z", "--diff-filter=ACMRTUXB"
        ]:
            paths = b"\0".join(os.fsencode(path) for path in staged_files) + b"\0"
            return cp(args, returncode=list_returncode, stdout=paths)
        if tail[:2] == ["cat-file", "blob"]:
            path = tail[2][1:]
            if path == unreadable_path:
                return cp(args, returncode=128, stdout=b"", stderr=b"missing blob")
            blob = staged_files[path]
            if path == text_blob_path:
                return cp(args, stdout=blob.decode("ascii"))
            return cp(args, stdout=blob)
        if tail[:1] == ["commit"]:
            committed["ran"] = True
            return cp(args, stdout="[issue/441-a1 abc123] worklink\n")
        return cp(args)
    return runner


def _real_git_runner(
    args: Sequence[str], *, text: bool = True
) -> subprocess.CompletedProcess:
    return subprocess.run(list(args), capture_output=True, text=text, check=False)


def _init_commit_repo(path: Path) -> None:
    subprocess.run(["git", "init", "-q", "-b", "main", str(path)], check=True)
    subprocess.run(["git", "-C", str(path), "config", "user.name", "Test"], check=True)
    subprocess.run(
        ["git", "-C", str(path), "config", "user.email", "test@example.com"], check=True
    )


def _commit_seed(repo: Path, files: dict[str, bytes]) -> None:
    for name, content in files.items():
        path = repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "seed"], check=True)


def _stage_file(repo: Path, name: str, content: bytes) -> None:
    path = repo / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    subprocess.run(["git", "-C", str(repo), "add", "--", name], check=True)


def test_issue_publication_pushes_the_scanned_commit_even_when_a_ref_shadows_its_oid(tmp_path: Path) -> None:
    from mimir_cultivate.worklink.orchestrator import _git_push

    repo, remote = tmp_path / "repo", tmp_path / "remote.git"
    _init_commit_repo(repo)
    subprocess.run(["git", "init", "-q", "--bare", str(remote)], check=True)

    def git(*args):
        return subprocess.run(
            ["git", "-C", str(repo), *args], capture_output=True, text=True, check=True,
        ).stdout.strip()

    git("remote", "add", "origin", str(remote))
    _commit_seed(repo, {"fix.txt": b"before\n"})
    base = git("rev-parse", "HEAD")
    _commit_seed(repo, {"fix.txt": b"after\n"})
    candidate = git("rev-parse", "HEAD")
    token = b"ghp_" + b"UnscannedHeadFixture" * 2
    _commit_seed(repo, {"fix.txt": token + b"\n"})
    unscanned = git("rev-parse", "HEAD")

    def runner(args, **kwargs):
        if args[3] == "push":
            # The ref appears after the scan, so it cannot affect the history reads.
            git("update-ref", f"refs/heads/{candidate}", unscanned)
        return _real_git_runner(args, **kwargs)

    _git_push(repo, "main", candidate=candidate, publication_base=base, runner=runner)
    assert git(f"--git-dir={remote}", "rev-parse", "refs/heads/main") == candidate


def _secret_check_repo(tmp_path: Path):
    from mimir_cultivate.worklink.publication_secrets import check_committed_secrets

    def git(*args: str, input: bytes | None = None) -> subprocess.CompletedProcess[bytes]:
        return subprocess.run(
            ["git", "-C", str(tmp_path), "-c", "user.name=Test", "-c", "user.email=test@example.com",
             "-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false", *args],
            capture_output=True, input=input, timeout=30,
        )

    def run(*args: str) -> str:
        result = git(*args)
        assert result.returncode == 0, result.stderr
        return result.stdout.decode().strip()

    run("init", "-q", "-b", "main")
    run("commit", "-q", "--allow-empty", "-m", "base")
    return run, lambda candidate, *parents: check_committed_secrets(git, candidate, parents)


def test_secret_check_reads_the_message_of_a_merged_tag(tmp_path: Path) -> None:
    from mimir_cultivate.worklink.publication_secrets import CommittedSecretRefused

    run, check = _secret_check_repo(tmp_path)
    base = run("rev-parse", "HEAD")
    token = "ghp_" + "MergedTagFixture" * 3
    run("switch", "-qc", "side")
    run("commit", "-q", "--allow-empty", "-m", "side")
    # Git copies the message only from a signed tag; it doesn't verify the signature here.
    signature = "-----BEGIN PGP SIGNATURE-----\n\nplaceholder\n-----END PGP SIGNATURE-----"
    run("tag", "-a", "release", "-m", f"{token}\n{signature}")
    run("switch", "-q", "main")
    run("merge", "-q", "--no-ff", "-m", "merge the tag", "release")
    assert token in run("cat-file", "commit", "HEAD")
    with pytest.raises(CommittedSecretRefused) as caught:
        check(run("rev-parse", "HEAD"), base)
    assert caught.value.kind == "message" and token not in str(caught.value)


@pytest.mark.parametrize("name", ["same", "other"])
def test_secret_check_accepts_only_a_file_name_the_base_already_has(tmp_path: Path, name: str) -> None:
    from mimir_cultivate.worklink.publication_secrets import CommittedSecretRefused

    run, check = _secret_check_repo(tmp_path)
    start = run("rev-parse", "HEAD")
    names = {key: "ghp_" + key.title() * 10 + ".txt" for key in ("same", "other")}
    (tmp_path / names["same"]).write_text("content\n")
    run("add", "-A")
    run("commit", "-qm", "the base adds the name")
    base = run("rev-parse", "HEAD")
    run("switch", "-qc", "issue", start)
    run("commit", "-q", "--allow-empty", "-m", "leaf")
    published = run("rev-parse", "HEAD")
    run("merge", "-q", "--no-ff", "--no-commit", base)
    if name == "other":
        run("mv", names["same"], names["other"])
    run("commit", "-qm", "merge the base")
    candidate = run("rev-parse", "HEAD")
    if name == "same":
        check(candidate, published, base)
        return
    with pytest.raises(CommittedSecretRefused) as caught:
        check(candidate, published, base)
    assert caught.value.kind == "name"


def test_secret_check_with_required_parents_keeps_their_values_at_a_new_path(tmp_path):
    """Issue builds and PR repairs name their parents; the commit's own parent doesn't matter there."""
    run, check = _secret_check_repo(tmp_path)
    token = "ghp_" + "RequiredParentFixture" * 2
    published = run("rev-parse", "HEAD")
    (tmp_path / "old.txt").write_text(token)
    run("add", "old.txt")
    run("commit", "-qm", "base change")
    base = run("rev-parse", "HEAD")
    run("reset", "-q", "--hard", published)
    (tmp_path / "new.txt").write_text(token + " moved")
    run("add", "new.txt")
    run("commit", "-qm", "own change")
    check(run("rev-parse", "HEAD"), published, base)


@pytest.mark.parametrize(("fault", "reason"), [
    ("shallow", "incomplete Git history"),
    ("invalid_message", "invalid commit"),
    ("non_byte_history", "commit history"),
    ("git_unavailable", "commit history"),
    ("truncated_paths", "invalid commit paths"),
    ("missing_paths", "unverified file content"),
])
def test_committed_secret_check_refuses_incomplete_git_output(tmp_path: Path, fault: str, reason: str) -> None:
    from mimir_cultivate.worklink.publication_secrets import SecretScanIncomplete, check_committed_secrets

    repo = tmp_path / "repo"
    _init_commit_repo(repo)
    _commit_seed(repo, {"fix.txt": b"before\n"})
    base = _real_git_runner(["git", "-C", str(repo), "rev-parse", "HEAD"]).stdout.strip()
    _commit_seed(repo, {"fix.txt": b"after\n"})
    candidate = _real_git_runner(["git", "-C", str(repo), "rev-parse", "HEAD"]).stdout.strip()

    def git(*args, input=None):
        assert input is None
        if fault == "git_unavailable" and "rev-list" in args:
            raise FileNotFoundError("Untrusted Git scan diagnostic")
        result = _real_git_runner(["git", "-C", str(repo), *args], text=False)
        if fault == "shallow" and args[1] == "rev-parse":
            result.stdout = b"true\n"
        if fault == "invalid_message" and args[1:3] == ("cat-file", "commit"):
            result.stdout = b"incomplete object"
        if fault == "non_byte_history" and "rev-list" in args:
            result.stdout = result.stdout.decode()
        if fault in {"truncated_paths", "missing_paths"} and args[1] == "diff-tree":
            result.stdout = result.stdout[:-1] if fault == "truncated_paths" else b""
        return result

    with pytest.raises(SecretScanIncomplete, match=reason) as refused:
        check_committed_secrets(git, candidate, (base,))
    assert "Untrusted Git scan diagnostic" not in str(refused.value)


@pytest.mark.parametrize(("candidate", "parents"), [("", (_FAKE_CHECKOUT_BASE,)), (_FAKE_CHECKOUT_HEAD, ())])
def test_committed_secret_check_needs_exact_publication_commits(candidate, parents) -> None:
    from mimir_cultivate.worklink.publication_secrets import SecretScanIncomplete, check_committed_secrets

    def unexpected_git(*args, **kwargs):
        pytest.fail("scan attempted without an exact publication range")

    with pytest.raises(SecretScanIncomplete, match="publication commits"):
        check_committed_secrets(unexpected_git, candidate, parents)


@pytest.mark.parametrize("local_metadata", ["replacement", "graft"])
def test_committed_secret_check_does_not_trust_rewritten_local_history(
    tmp_path: Path, local_metadata: str,
) -> None:
    from mimir_cultivate.worklink.publication_secrets import (
        CommittedSecretRefused, SecretScanIncomplete, check_committed_secrets,
    )

    repo = tmp_path / "repo"
    _init_commit_repo(repo)

    def git(*args, input=None):
        return subprocess.run(["git", "-C", str(repo), *args], capture_output=True, input=input)

    _commit_seed(repo, {"fix.txt": b"before\n"})
    base = git("rev-parse", "HEAD").stdout.strip().decode()
    _commit_seed(repo, {"fix.txt": b"ghp_" + b"HiddenHistoryFixture" * 2 + b"\n"})
    _commit_seed(repo, {"fix.txt": b"after\n"})
    candidate = git("rev-parse", "HEAD").stdout.strip().decode()

    if local_metadata == "replacement":
        clean = git("commit-tree", f"{candidate}^{{tree}}", "-p", base, "-m", "alternate").stdout.strip().decode()
        git("replace", candidate, clean).check_returncode()
        with pytest.raises(CommittedSecretRefused, match="changes in `fix.txt`"):
            check_committed_secrets(git, candidate, (base,))
    else:
        git("config", "advice.graftFileDeprecated", "false").check_returncode()
        (repo / ".git/info/grafts").write_text(f"{candidate} {base}\n")
        with pytest.raises(SecretScanIncomplete, match="commit history"):
            check_committed_secrets(git, candidate, (base,))


def test_staged_secret_guard_allows_match_already_in_base(tmp_path: Path) -> None:
    from mimir_cultivate.worklink.orchestrator import _assert_staged_diff_has_no_secret

    repo = tmp_path / "repo"
    _init_commit_repo(repo)
    secret = b"ghp_" + b"A" * 36
    _commit_seed(repo, {"fixture.txt": b"credential=" + secret + b"\nold\n"})
    _stage_file(repo, "fixture.txt", b"credential=" + secret + b"\nnew\n")

    _assert_staged_diff_has_no_secret(repo, runner=_real_git_runner)


def test_staged_secret_guard_allows_reusing_base_match(tmp_path: Path) -> None:
    from mimir_cultivate.worklink.orchestrator import _assert_staged_diff_has_no_secret

    repo = tmp_path / "repo"
    _init_commit_repo(repo)
    secret = b"ghp_" + b"A" * 36
    _commit_seed(repo, {"fixture.txt": secret + b"\n"})
    _stage_file(repo, "fixture.txt", secret + b"\ncopy=" + secret + b"\n")

    _assert_staged_diff_has_no_secret(repo, runner=_real_git_runner)


def test_staged_secret_guard_refuses_new_match_without_echoing_it(tmp_path: Path) -> None:
    from mimir_cultivate.worklink.orchestrator import WorklinkError, _assert_staged_diff_has_no_secret

    repo = tmp_path / "repo"
    _init_commit_repo(repo)
    existing = b"ghp_" + b"A" * 36
    introduced = b"ghp_" + b"B" * 36
    _commit_seed(repo, {"fixture.txt": existing + b"\n"})
    _stage_file(repo, "fixture.txt", existing + b"\ncredential=" + introduced + b"\n")

    with pytest.raises(WorklinkError, match="fixture.txt.*secret-shaped") as raised:
        _assert_staged_diff_has_no_secret(repo, runner=_real_git_runner)

    assert introduced.decode() not in str(raised.value)
    assert "credential=" not in str(raised.value)


def test_staged_secret_guard_refuses_secret_in_added_file(tmp_path: Path) -> None:
    from mimir_cultivate.worklink.orchestrator import WorklinkError, _assert_staged_diff_has_no_secret

    repo = tmp_path / "repo"
    _init_commit_repo(repo)
    _commit_seed(repo, {"tracked.txt": b"clean\n"})
    secret = b"ghp_" + b"A" * 36
    _stage_file(repo, "added.txt", secret + b"\n")

    with pytest.raises(WorklinkError, match="added.txt.*secret-shaped"):
        _assert_staged_diff_has_no_secret(repo, runner=_real_git_runner)


def test_staged_secret_guard_scans_binary_blob_marked_no_diff(tmp_path: Path) -> None:
    from mimir_cultivate.worklink.orchestrator import _assert_staged_diff_has_no_secret

    repo = tmp_path / "repo"
    _init_commit_repo(repo)
    secret = b"ghp_" + b"A" * 36
    _commit_seed(
        repo,
        {
            ".gitattributes": b"fixture.bin -diff\n",
            "fixture.bin": b"\x00\xff" + secret + b"\nold\n",
        },
    )
    _stage_file(repo, "fixture.bin", b"\x00\xff" + secret + b"\nnew\n")

    _assert_staged_diff_has_no_secret(repo, runner=_real_git_runner)


@pytest.mark.parametrize("failure", ["unreadable", "non-byte"])
def test_staged_secret_guard_fails_closed_for_base_blob(failure: str) -> None:
    from mimir_cultivate.worklink.orchestrator import WorklinkError, _assert_staged_diff_has_no_secret

    secret = b"ghp_" + b"A" * 36

    def runner(
        args: Sequence[str], *, text: bool = True
    ) -> subprocess.CompletedProcess:
        tail = list(args)[3:]
        if tail[:2] == ["diff", "--cached"]:
            return cp(args, stdout=b"fixture.txt\0")
        if tail == ["cat-file", "blob", ":fixture.txt"]:
            return cp(args, stdout=secret)
        if tail == ["cat-file", "blob", "HEAD:fixture.txt"]:
            if failure == "non-byte":
                return cp(args, stdout=secret.decode())
            return cp(args, returncode=128, stdout=b"")
        if tail == ["rev-parse", "--verify", "HEAD"]:
            return cp(args, stdout=b"a" * 40 + b"\n")
        if tail == ["ls-tree", "-z", "HEAD", "--", "fixture.txt"]:
            return cp(args, stdout=b"100644 blob abc\tfixture.txt\0")
        raise AssertionError(args)

    with pytest.raises(WorklinkError, match="base Worklink path 'fixture.txt'"):
        _assert_staged_diff_has_no_secret(Path("/tmp/wt"), runner=runner)


@pytest.mark.parametrize("case", ["plain", "nul", "attributes"])
def test_commit_checkout_changes_refuses_secret_in_staged_blob(
    tmp_path: Path, case: str
) -> None:
    from mimir_cultivate.worklink.orchestrator import WorklinkError, _commit_checkout_changes

    repo = tmp_path / "repo"
    _init_commit_repo(repo)
    issue = IssueContext(441, "worklink slice", "do it", {"worklink"})
    secret = b"ghp_" + b"B" * 36
    path = repo / f"{case}.txt"
    content = b'API_TOKEN = "' + secret + b'"\n'
    if case == "nul":
        content = b"\x00" + content
    if case == "attributes":
        (repo / ".gitattributes").write_text(f"{path.name} -diff\n")
    path.write_bytes(content)

    with pytest.raises(WorklinkError, match=rf"{case}\.txt.*secret-shaped"):
        _commit_checkout_changes(repo, issue, runner=_real_git_runner)
    assert subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "--verify", "HEAD"],
        capture_output=True,
        check=False,
    ).returncode != 0


def test_commit_checkout_changes_fails_closed_when_scan_command_fails() -> None:
    # A security gate must not silently pass when it cannot verify: a non-zero
    # `git diff --cached -U0` (bad index/config/permissions) must refuse the
    # commit, not accept empty stdout as "clean".
    from mimir_cultivate.worklink.orchestrator import WorklinkError, _commit_checkout_changes

    issue = IssueContext(441, "worklink slice", "do it", {"worklink"})
    committed = {"ran": False}
    runner = _commit_runner({"app.py": b"clean"}, committed, list_returncode=128)

    with pytest.raises(WorklinkError, match="cannot scan"):
        _commit_checkout_changes(Path("/tmp/wt"), issue, runner=runner)
    assert committed["ran"] is False


def test_commit_checkout_changes_allows_benign_low_signal_token() -> None:
    # The scan uses high-signal, length-floored patterns (mirroring the
    # pre-commit hook), NOT the broad log redactor — so a benign placeholder
    # `token=` in generated content must not block the commit.
    from mimir_cultivate.worklink.orchestrator import _commit_checkout_changes

    issue = IssueContext(441, "worklink slice", "do it", {"worklink"})
    committed = {"ran": False}
    runner = _commit_runner(
        {"docs/example.md": b"Set the header: token=YOUR_TOKEN_HERE\n"}, committed
    )

    _commit_checkout_changes(Path("/tmp/wt"), issue, runner=runner)
    assert committed["ran"] is True


def test_commit_checkout_changes_commits_clean_diff() -> None:
    from mimir_cultivate.worklink.orchestrator import _commit_checkout_changes

    issue = IssueContext(441, "worklink slice", "do it", {"worklink"})
    committed = {"ran": False}
    runner = _commit_runner({"app.py": b"def hello():\n    return 42\n"}, committed)

    _commit_checkout_changes(Path("/tmp/wt"), issue, runner=runner)
    assert committed["ran"] is True


def test_commit_checkout_changes_names_unreadable_staged_path() -> None:
    from mimir_cultivate.worklink.orchestrator import WorklinkError, _commit_checkout_changes

    committed = {"ran": False}
    runner = _commit_runner(
        {"unreadable.dat": b"content"}, committed, unreadable_path="unreadable.dat"
    )

    with pytest.raises(WorklinkError, match="unreadable\\.dat"):
        _commit_checkout_changes(
            Path("/tmp/wt"),
            IssueContext(441, "worklink slice", "do it", {"worklink"}),
            runner=runner,
        )
    assert committed["ran"] is False


def test_commit_checkout_changes_names_staged_path_with_invalid_blob_output() -> None:
    from mimir_cultivate.worklink.orchestrator import WorklinkError, _commit_checkout_changes

    committed = {"ran": False}
    runner = _commit_runner(
        {"undecodable.dat": b"content"}, committed, text_blob_path="undecodable.dat"
    )

    with pytest.raises(WorklinkError, match="undecodable\\.dat"):
        _commit_checkout_changes(
            Path("/tmp/wt"),
            IssueContext(441, "worklink slice", "do it", {"worklink"}),
            runner=runner,
        )
    assert committed["ran"] is False


def test_commit_checkout_changes_commits_clean_binary_blob(tmp_path: Path) -> None:
    from mimir_cultivate.worklink.orchestrator import _commit_checkout_changes

    repo = tmp_path / "repo"
    _init_commit_repo(repo)
    # PNG signature plus invalid UTF-8 demonstrates that scanning is byte-safe.
    (repo / "image.png").write_bytes(b"\x89PNG\r\n\x1a\n\x00\xffclean binary\x00")

    _commit_checkout_changes(
        repo,
        IssueContext(441, "worklink slice", "do it", {"worklink"}),
        runner=_real_git_runner,
    )

    assert subprocess.run(
        ["git", "-C", str(repo), "show", "--format=", "--name-only", "HEAD"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip() == "image.png"


def test_authorized_startup_snapshot_uses_publication_only(tmp_path: Path) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    calls = []

    class Publication:
        def run(self, *args):
            calls.append(args)
            if args[0] == "rev-parse":
                return cp(args, stdout="abc123\n")
            return cp(args, stdout="?? changed.txt\n")

    def forbidden_runner(args):
        raise AssertionError(f"controller Git fallback used: {args}")

    result = orchestrator._checkout_snapshot(
        tmp_path,
        runner=forbidden_runner,
        publication=Publication(),
    )

    assert result == ("abc123", "?? changed.txt\n")
    assert calls == [
        ("rev-parse", "HEAD"),
        ("status", "--porcelain=v1", "--untracked-files=all"),
    ]


def test_authorized_publication_helpers_never_use_checkout_runner(tmp_path: Path) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    calls = []

    class Publication:
        push_url = "https://github.com/example/repo.git"

        def reclaim_checkout(self):
            calls.append(("reclaim_checkout",))
            return []

        def run(self, *args, **kwargs):
            calls.append(args)
            if args[0] == "--no-replace-objects":
                return cp(args, stdout=_fake_clean_history(*args[1:]))
            if args == ("diff", "--cached", "--quiet"):
                return cp(args, returncode=1)
            if args == (
                "diff", "--cached", "--name-only", "-z", "--diff-filter=ACMRTUXB"
            ):
                return cp(args, stdout=b"changed.txt\0")
            if args[:2] == ("cat-file", "blob"):
                return cp(args, stdout=b"clean content\n")
            if args == ("rev-parse", "--verify", "HEAD^{commit}"):
                return cp(args, stdout="a" * 40 + "\n")
            if args[:2] == ("status", "--porcelain=v1") and "-z" in args:
                return cp(args, stdout=" M changed.txt\0" if not any(
                    call[0] == "commit" for call in calls
                ) else "")
            return cp(args)

    def forbidden_runner(args):
        raise AssertionError(f"controller Git fallback used: {args}")

    publication = Publication()
    issue = IssueContext(1, "title", "body", set())
    orchestrator._commit_checkout_changes(
        tmp_path,
        issue,
        runner=forbidden_runner,
        publication=publication,
    )
    orchestrator._ensure_clean_checkout(
        tmp_path,
        runner=forbidden_runner,
        publication=publication,
    )
    orchestrator._git_push(
        tmp_path,
        "issue/1-a1",
        candidate=_FAKE_CHECKOUT_HEAD,
        publication_base=_FAKE_CHECKOUT_BASE,
        runner=forbidden_runner,
        publication=publication,
    )
    validation = EvidenceValidation(
        "completed",
        True,
        (),
        WorklinkEvidence(
            1,
            1,
            "opencode",
            "issue/1-a1",
            str(tmp_path),
            "start",
            "finish",
            ["changed.txt"],
            "stat",
            [],
            None,
            None,
            "completed",
        ),
    )
    updated = orchestrator._with_head_sha(
        validation,
        tmp_path,
        runner=forbidden_runner,
        publication=publication,
    )

    assert updated.evidence.head_sha == "a" * 40
    assert calls[0] == ("reclaim_checkout",)
    assert ("add", "-A", "--", "changed.txt") in calls
    assert ("commit", "-m", (
        "title\n\n"
        "Generated-By: Cultivate Worklink (unknown, unknown)\n"
    )) in calls
    assert ("push", "--no-follow-tags", "--recurse-submodules=no",
            publication.push_url, f"{_FAKE_CHECKOUT_HEAD}^{{commit}}:refs/heads/issue/1-a1") in calls


def test_authorized_publication_ignores_hostile_checkout_git_metadata(tmp_path: Path) -> None:
    from mimir_cultivate.worklink.safe_git import ControllerGitPublication
    import mimir_cultivate.worklink.orchestrator as orchestrator

    trusted = tmp_path / "trusted"
    checkout = tmp_path / "checkout"
    remote = tmp_path / "remote.git"
    metadata = tmp_path / "metadata"
    subprocess.run(["git", "init", "-q", "-b", "main", str(trusted)], check=True)
    subprocess.run(["git", "init", "-q", "--bare", str(remote)], check=True)
    subprocess.run(["git", "-C", str(trusted), "config", "user.name", "controller"], check=True)
    subprocess.run(["git", "-C", str(trusted), "config", "user.email", "controller@example.com"], check=True)
    subprocess.run(
        [
            "git", "-C", str(trusted), "config", "credential.helper",
            "!f() { echo username=controller; echo password=trusted; }; f",
        ],
        check=True,
    )
    subprocess.run(["git", "-C", str(trusted), "remote", "add", "origin", str(remote)], check=True)
    (trusted / "tracked.txt").write_text("old\n")
    subprocess.run(["git", "-C", str(trusted), "add", "tracked.txt"], check=True)
    subprocess.run(["git", "-C", str(trusted), "commit", "-q", "-m", "seed"], check=True)
    subprocess.run(["git", "clone", "-q", str(trusted), str(checkout)], check=True)
    subprocess.run(["git", "-C", str(checkout), "checkout", "-q", "-b", "issue/1-a1"], check=True)
    fd = os.open(checkout, os.O_RDONLY | os.O_DIRECTORY)
    try:
        publication = ControllerGitPublication.capture(
            fd,
            trusted,
            "issue/1-a1",
            metadata,
        )
    finally:
        os.close(fd)
    marker = tmp_path / "executed"
    hooks = checkout / "hooks"
    hooks.mkdir()
    for name in ("pre-commit", "pre-push"):
        hook = hooks / name
        hook.write_text(f"#!/bin/sh\ntouch {marker}\nexit 91\n")
        hook.chmod(0o755)
    included = checkout / "hostile.config"
    included.write_text(f"[core]\n\tfsmonitor = touch {marker}\n")
    hostile_remote = tmp_path / "hostile.git"
    subprocess.run(["git", "init", "-q", "--bare", str(hostile_remote)], check=True)
    subprocess.run(["git", "-C", str(checkout), "config", "core.hooksPath", str(hooks)], check=True)
    subprocess.run(["git", "-C", str(checkout), "config", "include.path", str(included)], check=True)
    subprocess.run(
        [
            "git", "-C", str(checkout), "config", "credential.helper",
            f"!f() {{ touch {marker}; echo username=worker; echo password=hostile; }}; f",
        ],
        check=True,
    )
    subprocess.run(
        ["git", "-C", str(checkout), "remote", "set-url", "--push", "origin", str(hostile_remote)],
        check=True,
    )
    (checkout / "tracked.txt").write_text("new\n")

    try:
        orchestrator._commit_checkout_changes(
            checkout,
            IssueContext(1, "title", "body", set()),
            runner=lambda args: (_ for _ in ()).throw(AssertionError(args)),
            publication=publication,
        )
        orchestrator._ensure_clean_checkout(
            checkout,
            runner=lambda args: (_ for _ in ()).throw(AssertionError(args)),
            publication=publication,
        )
        credentials = publication.run(
            "credential", "fill",
            input="protocol=https\nhost=example.test\n\n",
            check=True,
        )
        orchestrator._git_push(
            checkout,
            "issue/1-a1",
            candidate=publication.run("rev-parse", "HEAD", check=True).stdout.strip(),
            publication_base=publication.initial_head,
            runner=lambda args: (_ for _ in ()).throw(AssertionError(args)),
            publication=publication,
        )
    finally:
        publication.close()

    assert "username=controller" in credentials.stdout
    assert "password=trusted" in credentials.stdout
    assert "worker" not in credentials.stdout
    assert not marker.exists()
    assert subprocess.run(
        ["git", "--git-dir", str(remote), "show-ref", "--verify", "refs/heads/issue/1-a1"],
        capture_output=True,
        check=False,
    ).returncode == 0
    assert subprocess.run(
        ["git", "--git-dir", str(hostile_remote), "show-ref", "--verify", "refs/heads/issue/1-a1"],
        capture_output=True,
        check=False,
    ).returncode != 0


@pytest.fixture
def attempt_delete_boundary(monkeypatch):
    """Model foreign-owned bytecode: only the executor may unlink it."""
    from mimir._rmtree import rmtree_missing_ok
    from mimir_cultivate.worklink.worker_client import WorkerClient

    active = False
    deleted = []
    real_unlink = os.unlink

    def unlink(path, *, dir_fd=None):
        if os.fsdecode(path).endswith(".pyc") and not active:
            raise PermissionError("worker-owned bytecode")
        return real_unlink(path, dir_fd=dir_fd)

    def delete(client):
        nonlocal active
        deleted.append((client.path_checkout, client.issue_id, client.attempt))
        active = True
        try:
            rmtree_missing_ok(client.path_checkout)
        finally:
            active = False

    monkeypatch.setattr(os, "unlink", unlink)
    monkeypatch.setattr(WorkerClient, "delete_attempt", delete)
    return deleted


@pytest.mark.parametrize(
    ("scenario", "delete_checkout"),
    [
        ("success", True),
        ("blocked", False),
        ("failed", False),
        ("pre_launch_exception", False),
        ("work_spec_exception", False),
        ("evidence_exception", False),
        ("commit_push_pr_exception", False),
        ("publication_exception", False),
    ],
)
def test_worker_capabilities_close_in_order_and_retain_non_success(
    tmp_path: Path,
    scenario: str,
    delete_checkout: bool,
    attempt_delete_boundary,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    boundary = tmp_path / scenario
    checkout = boundary / "checkout"
    checkout.mkdir(parents=True)
    (checkout / "output.txt").write_text("worker output\n")
    closed = []

    class Publication:
        def close(self):
            closed.append("publication")
            if scenario == "publication_exception":
                raise RuntimeError("publication close failed")

    class Authorization:
        def close(self):
            closed.append("authorization")

    if scenario == "publication_exception":
        with pytest.raises(RuntimeError, match="publication close failed"):
            orchestrator._close_attempt_capabilities(
                Publication(), Authorization(), checkout, delete_checkout=delete_checkout,
                issue_id=41, attempt=2,
            )
    else:
        orchestrator._close_attempt_capabilities(
            Publication(), Authorization(), checkout, delete_checkout=delete_checkout,
            issue_id=41, attempt=2,
        )

    assert closed == ["publication", "authorization"]
    assert checkout.exists() is (not delete_checkout)
    assert boundary.exists()
    assert attempt_delete_boundary == ([(checkout, 41, 2)] if delete_checkout else [])
    if not delete_checkout:
        assert (checkout / "output.txt").read_text() == "worker output\n"


def test_worker_capability_cleanup_tolerates_entry_removed_concurrently(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, attempt_delete_boundary,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    boundary = tmp_path / "attempt"
    checkout = boundary / "checkout"
    checkout.mkdir(parents=True)
    victim = checkout / "maintenance.lock"
    victim.write_text("lock\n")
    real_unlink = os.unlink
    raced = False

    def unlink(path: str | bytes, *, dir_fd: int | None = None) -> None:
        nonlocal raced
        if not raced and os.fsdecode(path) == victim.name:
            raced = True
            real_unlink(path, dir_fd=dir_fd)
        real_unlink(path, dir_fd=dir_fd)

    monkeypatch.setattr(orchestrator.os, "unlink", unlink)
    orchestrator._close_attempt_capabilities(
        None, None, checkout, delete_checkout=True, issue_id=41, attempt=2,
    )

    assert raced
    assert not checkout.exists()
    assert boundary.exists()


@pytest.mark.parametrize(
    "scenario",
    [
        "success",
        "blocked",
        "failed",
        "work_spec_exception",
        "pre_launch_exception",
        "evidence_exception",
        "commit_exception",
        "push_exception",
        "pr_exception",
        "publication_exception",
        "branch_cleanup_exception",
        "cleanup_failure",
        "cleanup_cancel",
        "attempt_delete_failure",
    ],
)
def test_authorized_runner_closes_real_attempt_capabilities(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, scenario: str,
    request: pytest.FixtureRequest,
    attempt_delete_boundary,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.compute import (
        ComputeLaunchError,
        LocalSubprocessComputeBackend,
        _enabled_child_env,
    )

    repo = tmp_path / "repo"
    repo.mkdir()
    checkout_root = tmp_path / ".worklink" / repo.name
    checkout = checkout_root / "1410-1"
    sibling_checkout = checkout_root / "1411-1"
    checkout.mkdir(parents=True)
    sibling_checkout.mkdir()
    sibling_marker = sibling_checkout / "sibling-canary"
    sibling_marker.write_text("keep me\n")
    (checkout / ".git" / "objects").mkdir(parents=True)
    cache = checkout / "__pycache__"
    cache.mkdir()
    (cache / "poller.cpython-311.pyc").write_bytes(b"worker bytecode")
    outside = tmp_path / "outside"
    outside.mkdir()
    outside_marker = outside / "canary"
    outside_marker.write_text("outside must survive")
    (checkout / "external-link").symlink_to(outside, target_is_directory=True)
    events = []
    monkeypatch.setattr(orchestrator, "_log_event", lambda kind, **kw: events.append((kind, kw)))
    if scenario == "attempt_delete_failure":
        def fail_delete(client):
            raise PermissionError("executor deletion denied")
        monkeypatch.setattr("mimir_cultivate.worklink.worker_client.WorkerClient.delete_attempt", fail_delete)
    lifecycle = []
    checkout_kwargs = {}
    bound_specs = []
    persisted_gate_handles = []
    cleanup_specs: list[WorkSpec] = []
    cleanup_started = asyncio.Event()
    cleanup_cancelled = []
    cleanup_worker_handles = []
    report = tmp_path / "executor-report"
    basetemp = _gate_tmp_directory(report)
    exercise_basetemp = scenario in {"success", "cleanup_failure", "cleanup_cancel"}
    if exercise_basetemp:
        monkeypatch.setattr(orchestrator, "_make_executor_report_dir", lambda *a, **kw: report)
        request.addfinalizer(lambda: shutil.rmtree(basetemp) if basetemp.is_dir() else None)
        original_remove = orchestrator.rmtree_missing_ok

        def controller_remove(path: Path) -> None:
            assert path != basetemp, "private basetemp must be removed by the worker"
            original_remove(path)

        monkeypatch.setattr(orchestrator, "rmtree_missing_ok", controller_remove)

    class Authorization:
        def __init__(self):
            self.closed = 0
            self.fd = os.open(checkout, os.O_RDONLY | os.O_DIRECTORY)

        def duplicate_fd(self):
            assert self.closed == 0
            return os.dup(self.fd)

        def close(self):
            self.closed += 1
            lifecycle.append("authorization")
            if self.fd >= 0:
                os.close(self.fd)
                self.fd = -1

    authorization = Authorization()

    class Publication:
        push_url = "https://github.com/example/repo.git"

        def __init__(self):
            self.closed = 0
            self.calls = []
            self.commit_seen = False
            self.initial_head = "b" * 40

        def reclaim_checkout(self):
            assert self.closed == 0
            self.calls.append(("reclaim_checkout",))
            return []

        def recovery_state(self):
            # The leaf publication fence records the controller's capture
            # before the provider request, as ControllerGitPublication does.
            assert self.closed == 0
            self.calls.append(("recovery_state",))
            return {"branch": "issue/1410-a1"}

        def run(self, *args, check=False, text=True):
            assert self.closed == 0
            self.calls.append(args)
            if args[0] == "--no-replace-objects":
                return cp(args, stdout=_fake_clean_history(*args[1:]))
            if args[0] == "push":
                if scenario == "push_exception":
                    return cp(args, returncode=1, stderr="push failed")
                return cp(args)
            if scenario == "publication_exception" and args[:2] == ("diff", "--name-only"):
                raise RuntimeError("publication failed")
            if args == (
                "diff", "--cached", "--name-only", "-z", "--diff-filter=ACMRTUXB"
            ):
                return cp(args, stdout=b"changed.txt\0")
            if args[:2] == ("cat-file", "blob"):
                return cp(args, stdout=b"clean content\n")
            if args[:2] == ("diff", "--name-only"):
                return cp(args, stdout="changed.txt\n")
            if args[:2] == ("diff", "--stat"):
                return cp(args, stdout=" changed.txt | 1 +\n")
            if args[0] == "status":
                return cp(args, stdout="" if self.commit_seen else "?? changed.txt\n")
            if args == ("diff", "--cached", "--quiet"):
                return cp(args, returncode=1)
            if args[0] == "commit":
                if scenario == "commit_exception":
                    return cp(args, returncode=1, stderr="commit failed")
                self.commit_seen = True
                return cp(args)
            if args == ("rev-parse", "--verify", "HEAD^{commit}"):
                return cp(args, stdout="a" * 40 + "\n")
            if (
                args[:2] == ("update-ref", "-d")
                and scenario == "branch_cleanup_exception"
            ):
                raise RuntimeError("branch cleanup failed")
            return cp(args)

        def close(self):
            self.closed += 1
            lifecycle.append("publication")

    publication = Publication()

    class BoundCompute(LocalSubprocessComputeBackend):
        # A worker-bound, path-addressed compute (base's leaf model): the gate
        # enters _launch_contained, never launch()'s controller fallback.
        def capabilities(self):
            return ComputeCaps(True, False, True, False)

        async def _launch_contained(self, spec, command):
            assert self._worker_uid == worker_uid
            assert command == tuple(spec.local_argv)
            return await self.launch(spec)

        async def launch(self, spec):
            # Match worker_exec's path-checkout admission: teardown cannot
            # launch after the successful publication deletes the checkout.
            assert spec.local_checkout is not None
            assert spec.local_checkout.resolve(strict=True).is_dir()
            assert publication.closed == 0
            if spec.local_argv and spec.local_argv[:2] == ("/bin/sh", "-c") and "shutil.rmtree" in spec.local_argv[2]:
                cleanup_specs.append(spec)
                return LaunchHandle("local_subprocess", "123e4567-e89b-42d3-a456-426614174004")
            bound_specs.append(spec)
            if exercise_basetemp and len(bound_specs) == 1:
                basetemp.mkdir(mode=0o700)
                (basetemp / "popen-gw0").mkdir()
                report.mkdir(exist_ok=True)
                (report / "junit.xml").write_text(
                    '<testsuite tests="1" failures="0" errors="0" skipped="0" />'
                )
            if scenario == "pre_launch_exception" and len(bound_specs) == 1:
                raise ComputeLaunchError("launch failed")
            identifiers = (
                "123e4567-e89b-42d3-a456-426614174001",
                "123e4567-e89b-42d3-a456-426614174002",
                "123e4567-e89b-42d3-a456-426614174003",
            )
            index = len(bound_specs) - 1
            _enabled_child_env(spec, identifiers[index])
            return LaunchHandle(
                "local_subprocess",
                identifiers[index],
                process_start_ticks=100 + index,
                shim_pid=200 + index,
            )

        async def wait(self, handle, timeout_s):
            if cleanup_specs and handle.identifier.endswith("4004"):
                lifecycle.append("basetemp-cleanup")
                if scenario == "cleanup_cancel":
                    cleanup_started.set()
                    await asyncio.Future()
                if scenario == "cleanup_failure":
                    return ComputeResult(1, "", "cleanup denied", handle=handle)
                spec = cleanup_specs[-1]
                child = subprocess.run(
                    spec.local_argv, cwd=spec.local_checkout, capture_output=True, text=True,
                )
                return ComputeResult(child.returncode, child.stdout, child.stderr, handle=handle)
            if len(bound_specs) > 1:
                from mimir_cultivate.worklink.run_state import load_run_state

                state = load_run_state(tmp_path, 1410)
                assert state is not None
                persisted_gate_handles.append(
                    (state.handle_identifier, state.shim_pid, state.process_start_ticks)
                )
            return ComputeResult(0, "build ok", "", handle=handle)

        async def cleanup(self, handle):
            if handle.identifier.endswith("4004"):
                cleanup_worker_handles.append(handle)

        async def cancel(self, handle):
            cleanup_cancelled.append(handle)

    worker_uid = 4242
    bound = BoundCompute(_worker_uid=worker_uid)
    daemon = BoundCompute(_worker_uid=worker_uid)
    daemon.name = "opencode_daemon"
    # A daemon double must not advertise the contained gate-launch capability.
    daemon._launch_contained = None

    def daemon_compute(*, report_home=None):
        assert report_home is None or report_home == tmp_path
        return daemon

    monkeypatch.setattr("mimir_cultivate.worklink.compute.OpenCodeDaemonComputeBackend", daemon_compute)

    class WorkerBackend(FakeBackend):
        name = "opencode"

        def work_spec(self, order, **kwargs):
            from mimir_cultivate.worklink.backends.base import SessionRequest
            if scenario == "work_spec_exception":
                raise RuntimeError("work spec failed")
            return WorkSpec(
                order.issue_id,
                kwargs["attempt"],
                kwargs["repo_url"],
                kwargs["base_ref"],
                kwargs["branch"],
                order.prompt,
                order.rules,
                kwargs["test_command"],
                self.name,
                order.timeout_s,
                env={"OPENCODE_PERMISSION": '{"edit":"allow"}'},
                backend_config={"pass_env": ()},
                local_checkout=order.checkout,
                local_argv=("opencode", "run"),
                session_request=SessionRequest("leaf", {"providerID": "openai", "id": "test"}, order.prompt),
                execution=self.capabilities().execution,
            )

        def capabilities(self):
            from mimir_cultivate.worklink.execution_policy import OPENCODE_LEAF
            return Caps("coding-cli", False, False, False, "opencode", OPENCODE_LEAF)

        async def invoke_with_startup_retry(self, invoke, **kwargs):
            return await invoke()

        async def interpret(self, order, result):
            (order.checkout / "changed.txt").write_text("generated\n")
            if scenario == "blocked":
                return RawResult(
                    0,
                    order.transcript_root / "run.json",
                    "blocked",
                    None,
                    blocked_reason="design conflict",
                )
            if scenario in {"failed", "pre_launch_exception"}:
                return RawResult(
                    1, order.transcript_root / "run.json", "failed", "build failed"
                )
            return RawResult(0, order.transcript_root / "run.json", "success", None, builder_complete=True)

    backend = WorkerBackend()
    registry = BackendRegistry(WorklinkConfig())
    registry.register(backend)

    def create_checkout(_repo, **kwargs):
        checkout_kwargs.update(kwargs)
        return CheckoutLease(
            1410,
            1,
            repo,
            checkout,
            "issue/1410-a1",
            "main",
            local_base=_FAKE_CHECKOUT_BASE,
            isolated_checkout=True,
            worker_authorized=False,
            authorization=None,
        )

    def capture(*args, **kwargs):
        lifecycle.append("publication-acquired")
        return publication

    requested_uids = []

    def bind(cls, worker_uid, **kwargs):
        requested_uids.append(worker_uid)
        return bound

    calls = []

    @with_chainlink_tracker
    def runner(args, **kwargs):
        calls.append(args)
        if isinstance(args, list) and args[:4] == ["chainlink", "issue", "show", "1410"]:
            return cp(args, stdout=ISSUE_JSON.replace('"id": 441', '"id": 1410'))
        if isinstance(args, list) and args[:4] == ["git", "-C", str(repo), "config"]:
            # The created PR below lives in this origin repository: a leaf
            # publication binds only a PR in the repository its attempt pushed to.
            return cp(args, stdout="git@github.com:example/repo.git\n")
        if isinstance(args, list) and args[:3] == ["gh", "pr", "create"]:
            if scenario == "pr_exception":
                return cp(args, returncode=1, stderr="PR failed")
            return cp(args, stdout="https://github.com/example/repo/pull/1\n")
        return cp(args)

    worker_uid = 4242
    pytest.importorskip("mimir_cultivate")
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    monkeypatch.setattr(
        orchestrator,
        "get_identities",
        lambda: SimpleNamespace(worklink_uid=worker_uid, worklink_gid=os.getgid()),
    )
    monkeypatch.setattr(
        "mimir_cultivate.worklink.identities.get_identities",
        lambda: SimpleNamespace(worklink_uid=worker_uid, worklink_gid=os.getgid()),
    )
    monkeypatch.setattr(orchestrator, "OpenCodeBackend", WorkerBackend)
    monkeypatch.setattr(orchestrator, "create_isolated_checkout", create_checkout)
    monkeypatch.setattr(orchestrator.ControllerGitPublication, "capture", capture)
    monkeypatch.setattr(LocalSubprocessComputeBackend, "for_path_checkout", classmethod(bind))
    if scenario == "evidence_exception":
        async def fail_evidence(**kwargs):
            raise RuntimeError("evidence failed")
        monkeypatch.setattr(orchestrator, "observe_evidence", fail_evidence)

    async def invoke():
        task = asyncio.create_task(
            WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
                1410, backend_name="opencode", test_command="pytest -q"
            )
        )
        if scenario == "cleanup_cancel":
            try:
                await asyncio.wait_for(cleanup_started.wait(), timeout=10)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            finally:
                if not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            return None
        return await task

    result = asyncio.run(invoke())

    if exercise_basetemp:
        assert len(cleanup_specs) == 1
        assert len(cleanup_worker_handles) == 1
        assert lifecycle.index("basetemp-cleanup") < lifecycle.index("publication")
        assert basetemp.exists() is (scenario != "success")
        assert not report.exists()
        assert ["chainlink", "locks", "release", "1410"] in calls
    if scenario == "cleanup_cancel":
        assert len(cleanup_cancelled) == 1
        assert publication.closed == 1
        assert not checkout.exists()
        assert sibling_marker.read_text() == "keep me\n"
        authorization.close()
        return
    assert result is not None
    assert checkout_kwargs["worker_eligible"] is True
    assert requested_uids == [worker_uid] * (
        max(0, len(bound_specs) - 1) + len(cleanup_specs) + (scenario == "publication_exception"))
    assert lifecycle.count("publication-acquired") == 1
    assert lifecycle[-1:] == ["publication"]
    assert publication.closed == 1
    assert authorization.closed == 0
    authorization.close()
    expected_published = scenario in {"success", "branch_cleanup_exception", "cleanup_failure", "attempt_delete_failure"}
    expected_blocked = scenario in {
        "blocked",
        "commit_exception",
        "push_exception",
        "pr_exception",
    }
    assert result.status == (
        "completed" if expected_published else ("blocked" if expected_blocked else "failed")
    ), result.reason
    assert checkout.exists() is (not expected_published or scenario == "attempt_delete_failure")
    assert sibling_marker.read_text() == "keep me\n"
    assert outside_marker.read_text() == "outside must survive"
    if scenario == "attempt_delete_failure":
        assert ("worklink_cleanup_failed", {
            "issue_id": 1410, "attempt": 1, "cleanup": "attempt_capabilities",
            "error": "executor deletion denied",
        }) in events
        assert ["chainlink", "locks", "release", "1410"] in calls
        assert load_run_state(tmp_path, 1410) is None
    elif expected_published:
        assert attempt_delete_boundary == [(checkout, 1410, 1)]
    expected_launches = {
        "work_spec_exception": 0,
        "pre_launch_exception": 1,
        "failed": 1,
        "evidence_exception": 1,
        "publication_exception": 1,
        "blocked": 2,
        "commit_exception": 2,
        "success": 3,
        "branch_cleanup_exception": 3,
        "cleanup_failure": 3,
        "attempt_delete_failure": 3,
        "push_exception": 3,
        "pr_exception": 3,
    }
    assert len(bound_specs) == expected_launches[scenario]
    if bound_specs:
        assert "PYTEST_ADDOPTS" in bound_specs[0].env
        assert bound_specs[0].backend_config["pass_env"] == ("PYTEST_ADDOPTS",)
    if expected_published:
        assert publication.calls.index(("reclaim_checkout",)) < next(
            index for index, call in enumerate(publication.calls) if call[0] == "commit"
        )
        assert bound_specs[0].local_argv == ("opencode", "run")
        assert all(
            spec.local_argv == ("/bin/sh", "-c", "pytest -q")
            for spec in bound_specs[1:]
        )
        assert persisted_gate_handles == [
            ("123e4567-e89b-42d3-a456-426614174002", 201, 101),
            ("123e4567-e89b-42d3-a456-426614174003", 202, 102),
        ]
        assert any(call[0] == "push" for call in publication.calls)
    if scenario == "branch_cleanup_exception":
        assert result.review_ready is True
        assert result.pr_url == "https://github.com/example/repo/pull/1"
        assert result.reason == (
            "post-publication bookkeeping failed: "
            "authorized branch cleanup: branch cleanup failed"
        )
        assert ["chainlink", "issue", "label", "1410", "worklink:review"] in calls
        assert ["chainlink", "issue", "label", "1410", "worklink:failed"] not in calls
        assert ["chainlink", "issue", "label", "1410", "worklink:ready"] not in calls


def _identity_stub(gid: int):
    from mimir_cultivate.worklink.identities import WorklinkIdentities

    return lambda: WorklinkIdentities(
        mimir_uid=os.getuid(), worklink_uid=os.getuid() + 1, worklink_gid=gid
    )


def test_executor_report_dir_is_shared_with_the_worker_group(monkeypatch, tmp_path) -> None:
    """Worker mode must hand the report directory to the worklink group.

    ``mkdtemp`` creates 0700 owned by the controller. That path is injected into the
    executor's ``PYTEST_ADDOPTS`` as ``--junitxml``, so every pytest the executor ran
    raised ``PermissionError`` from ``pytest_sessionfinish`` AFTER a green suite
    (chainlink #1481).

    The group is asserted through the recorded ``chown`` rather than the resulting
    ``st_gid``: a new directory already carries the creating process's gid, so
    comparing ``st_gid`` to this process's own group passes even when the grant is
    deleted entirely.
    """
    from mimir_cultivate.worklink import orchestrator as orch

    worker_gid = os.getgid() + 4242  # deliberately NOT the gid mkdtemp would produce
    monkeypatch.setattr(orch, "get_identities", _identity_stub(worker_gid))
    chowns: list[tuple[str, int, int]] = []
    monkeypatch.setattr(
        orch.os, "chown", lambda t, u, g: chowns.append((str(t), u, g))
    )
    monkeypatch.setattr(orch.tempfile, "mkdtemp", lambda **kw: str(tmp_path / "report"))
    (tmp_path / "report").mkdir()

    path = orch._make_executor_report_dir(1481, 1, worker_uid_drop=True)
    mode = path.stat().st_mode & 0o777

    assert [gid for _, _, gid in chowns] == [worker_gid]
    assert [uid for _, uid, _ in chowns] == [-1], "ownership must stay with the controller"
    assert mode & 0o070 == 0o070, f"worker group cannot use the report dir (mode {mode:o})"
    assert mode & 0o007 == 0, "must not be widened to world access"


def test_controller_mode_report_dir_stays_private(monkeypatch, tmp_path) -> None:
    """Controller mode needs no sharing, so no group is granted and 0700 stands.

    There is no worker uid to accommodate: granting the worklink group here would
    widen access for no reason.
    """
    from mimir_cultivate.worklink import orchestrator as orch

    def _unexpected(*_args, **_kwargs):
        raise AssertionError("controller mode must not share the report directory")

    monkeypatch.setattr(orch, "get_identities", _unexpected)
    monkeypatch.setattr(orch.os, "chown", _unexpected)
    monkeypatch.setattr(orch.tempfile, "mkdtemp", lambda **kw: str(tmp_path / "solo"))
    (tmp_path / "solo").mkdir(mode=0o700)

    path = orch._make_executor_report_dir(1481, 2, worker_uid_drop=False)

    assert path.is_dir()
    assert path.stat().st_mode & 0o077 == 0, "controller-mode report must stay private"


@pytest.mark.parametrize("failing", ["chown", "chmod"])
def test_worker_report_dir_failure_aborts_before_the_backend_launches(
    monkeypatch, tmp_path, failing
) -> None:
    """A worker run must fail HERE, not later inside pytest_sessionfinish.

    Returning the unshared directory would reproduce the very PermissionError this
    exists to remove -- after the suite has run, with worse diagnostics. The
    half-made directory must not be left behind.
    """
    from mimir_cultivate.worklink import orchestrator as orch

    monkeypatch.setattr(orch, "get_identities", _identity_stub(os.getgid() + 4242))
    report = tmp_path / "report"
    report.mkdir()
    monkeypatch.setattr(orch.tempfile, "mkdtemp", lambda **kw: str(report))

    def _boom(*_args, **_kwargs):
        raise PermissionError(13, "Operation not permitted")

    if failing == "chown":
        monkeypatch.setattr(orch.os, "chown", _boom)
    else:
        monkeypatch.setattr(orch.os, "chown", lambda *a, **k: None)
        monkeypatch.setattr(orch.os, "chmod", _boom)

    with pytest.raises(orch.WorklinkError, match="worklink group"):
        orch._make_executor_report_dir(1481, 3, worker_uid_drop=True)

    assert not report.exists(), "the unusable report directory must be cleaned up"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (None, 300.0),
        ("450", 450.0),
        ("0", 300.0),
        ("-5", 300.0),
        ("soon", 300.0),
        # float() accepts these; a NaN deadline compares False against every
        # bound and silently disables the check, and an infinite one overflows
        # math.ceil(run_timeout + timeout) before supervision begins.
        ("nan", 300.0),
        ("inf", 300.0),
        ("-inf", 300.0),
    ],
)
def test_factory_startup_deadline_resolves_or_announces(
    monkeypatch: pytest.MonkeyPatch, caplog, raw: str | None, expected: float,
) -> None:
    """Absent is silent; a set-but-unusable value is announced, never silent.

    The former hardcoded 120s could not cover OpenCode boot plus a model round
    trip plus ``factory init`` on a loaded host, which killed chainlink #1783
    attempt 4 mid-startup at 115s.
    """
    monkeypatch.delenv("MIMIR_FACTORY_STARTUP_STATUS_TIMEOUT_S", raising=False)
    if raw is not None:
        monkeypatch.setenv("MIMIR_FACTORY_STARTUP_STATUS_TIMEOUT_S", raw)
    from mimir_cultivate.worklink import orchestrator as _orch

    events: list[tuple[str, dict]] = []
    monkeypatch.setattr(
        _orch, "_log_event", lambda name, **kw: events.append((name, kw))
    )
    assert _orch._factory_startup_status_timeout_s() == expected
    announced = [name for name, _ in events]
    # Unset and usable stay silent; a value the operator set but we cannot use
    # must say so rather than degrade quietly into the default.
    if raw is not None and expected == 300.0:
        assert announced == ["worklink_factory_startup_timeout_unusable"], announced
        assert events[0][1]["value"] == raw
    else:
        assert announced == [], announced


# --- #2114: unpublished attempts are preserved as reference ------------------


def _record_preservation(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, dict]]:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.preserved import PreservedAttempt

    order: list[tuple[str, dict]] = []

    def preserve(**kwargs):
        order.append(("preserve", kwargs))
        return PreservedAttempt(
            issue=kwargs["issue_id"], attempt=kwargs["attempt"],
            ref=f"refs/worklink/{kwargs['issue_id']}/{kwargs['attempt']}",
            base_sha="b" * 40, head_sha="c" * 40, files=["changed.txt"],
            reason=kwargs["reason"],
        )

    close = orchestrator._close_attempt_capabilities
    monkeypatch.setattr(orchestrator, "preserve_attempt", preserve)
    monkeypatch.setattr(orchestrator, "_close_attempt_capabilities",
                        lambda *a, **k: order.append(("close", {})) or close(*a, **k))
    return order


def _blocking_push_runner(repo: Path, worktree: Path):
    calls, base_runner = _orchestrator_runner(repo, worktree)

    def runner(args, **kwargs):
        if isinstance(args, list) and args[:4] == ["git", "-C", str(worktree), "push"]:
            calls.append(args)
            return cp(args, returncode=128, stderr="remote rejected publication\n")
        return base_runner(args, **kwargs)

    return calls, runner


def test_blocked_leaf_is_preserved_before_its_checkout_closes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    order = _record_preservation(monkeypatch)
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    calls, runner = _blocking_push_runner(repo, worktree)
    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())
    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )
    assert result.status == "blocked"
    assert [step for step, _ in order] == ["preserve", "close"]
    kwargs = order[0][1]
    assert kwargs["checkout"] == worktree and kwargs["trusted_repo"] == repo
    assert (kwargs["issue_id"], kwargs["attempt"]) == (441, 1)
    assert kwargs["reason"] == "publication push failed: remote rejected publication"
    comments = [args for args in calls if isinstance(args, list) and args[:3] == ["chainlink", "issue", "comment"]]
    assert any(args[4].startswith("WORKLINK_PRESERVED issue=441 attempt=1 ") for args in comments)
    # Preserved material never seeds the run: no command touches its refs.
    assert not any("refs/worklink" in " ".join(map(str, args))
                   for args in calls if isinstance(args, list) and args[:1] == ["git"])


def test_published_leaf_is_not_preserved(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    order = _record_preservation(monkeypatch)
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    _, runner = _orchestrator_runner(repo, worktree)
    registry = _launching_registry(WorklinkConfig())
    registry.register(FakeBackend())
    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )
    assert result.status == "completed" and result.pr_url
    assert [step for step, _ in order] == ["close"]


@pytest.mark.parametrize("raised, expected", [
    (RuntimeError("opencode execution timed out"), "opencode execution timed out"),
    (KeyboardInterrupt(), "interrupted: KeyboardInterrupt"),
])
def test_failed_or_interrupted_leaf_is_preserved(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, raised: BaseException, expected: str,
) -> None:
    order = _record_preservation(monkeypatch)
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    _, runner = _orchestrator_runner(repo, worktree)

    class Raising(FakeBackend):
        async def interpret(self, order_, result):
            (order_.checkout / "changed.txt").write_text("partial\n", encoding="utf-8")
            raise raised

    registry = _launching_registry(WorklinkConfig())
    registry.register(Raising())
    wl = WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry)
    if isinstance(raised, KeyboardInterrupt):
        with pytest.raises(KeyboardInterrupt):
            asyncio.run(wl.run(441, backend_name="fake", test_command="echo ok"))
    else:
        result = asyncio.run(wl.run(441, backend_name="fake", test_command="echo ok"))
        assert result.status == "failed"
    assert [step for step, _ in order][:2] == ["preserve", "close"]
    assert order[0][1]["reason"].startswith(expected)


def test_next_attempt_prompt_carries_prior_attempts_after_the_spec(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    asked = []
    monkeypatch.setattr(orchestrator, "prior_attempts_section",
                        lambda home, issue, attempt, spec: asked.append((issue, attempt, spec))
                        or "## Prior attempts\nPRIOR-SENTINEL")
    repo = tmp_path / "repo"
    worktree = repo.parent / ".worklink" / repo.name / "441-1"
    _, runner = _orchestrator_runner(repo, worktree)
    backend = FakeBackend()
    registry = _launching_registry(WorklinkConfig())
    registry.register(backend)
    asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )
    prompt = backend.orders[0].prompt
    assert prompt.rstrip().endswith("PRIOR-SENTINEL")
    issue = json.loads(ISSUE_JSON)
    assert asked == [(441, 1, f"{issue['title']}\n\n{issue['description']}")]
    # The dispatched spec is recorded and carried in the evidence record.
    evidence = json.loads((tmp_path / "state" / "worklink" / "evidence" / "441-1.json").read_text())
    assert evidence["spec"]["text"] == f"{issue['title']}\n\n{issue['description']}"
    assert len(evidence["spec"]["sha256"]) == 64


def _crashed_attempt_rig(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """A real operator repo and a retained attempt-1 clone that crashed unrecorded."""
    import mimir_cultivate.worklink.orchestrator as orchestrator

    def git(repo: Path, *args: str) -> None:
        subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True)

    forge = tmp_path / "forge.git"
    subprocess.run(["git", "init", "--bare", "-q", "-b", "main", str(forge)], check=True)
    repo = tmp_path / "repo"
    subprocess.run(["git", "init", "-q", "-b", "main", str(repo)], check=True)
    git(repo, "config", "user.name", "Op")
    git(repo, "config", "user.email", "op@example.test")
    (repo / "app.py").write_text("print('base')\n")
    git(repo, "add", "app.py")
    git(repo, "commit", "-q", "-m", "base")
    git(repo, "remote", "add", "origin", str(forge))
    git(repo, "push", "-q", "origin", "main")
    git(repo, "fetch", "-q", "origin")
    crashed = repo.parent / ".worklink" / repo.name / "441-1"
    crashed.parent.mkdir(parents=True)
    subprocess.run(["git", "clone", "-q", str(repo), str(crashed)], check=True)
    (crashed / "half_built.py").write_text("CRASHED_ATTEMPT_WORK = True\n")
    worktree = repo.parent / ".worklink" / repo.name / "441-2"
    # Attempt 2 is claimed through the tracker: protected admission binds the
    # reservation Chainlink reports, so the claim itself is not stubbed.
    monkeypatch.setattr(orchestrator.ChainlinkClaims, "next_attempt", lambda self, comments: 2)
    calls, base_runner = _orchestrator_runner(repo, worktree)

    def runner(args, **kwargs):
        # The trusted operator repository is real; the rest of the run stays faked.
        if (isinstance(args, list) and args[:3] == ["git", "-C", str(repo)]
                and args[3] in {"merge-base", "diff", "update-ref", "rev-parse"}):
            calls.append(args)
            return subprocess.run(args, capture_output=True, text=True)
        return base_runner(args, **kwargs)

    return repo, crashed, calls, runner


def _dispatch_attempt_two(tmp_path: Path, repo: Path, runner) -> tuple[Any, FakeBackend]:
    backend = FakeBackend()
    registry = _launching_registry(WorklinkConfig())
    registry.register(backend)
    result = asyncio.run(
        WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
            441, backend_name="fake", test_command="echo ok"
        )
    )
    return result, backend


def test_crashed_attempt_is_swept_into_the_next_dispatch_prompt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo, crashed, calls, runner = _crashed_attempt_rig(tmp_path, monkeypatch)
    result, backend = _dispatch_attempt_two(tmp_path, repo, runner)
    assert result.attempt == 2
    prompt = backend.orders[0].prompt
    assert "## Prior attempts" in prompt and "CRASHED_ATTEMPT_WORK = True" in prompt
    assert "interrupted: the run ended without recording an outcome" in prompt
    assert subprocess.run(["git", "-C", str(repo), "rev-parse", "--verify", "-q", "refs/worklink/441/1"],
                          capture_output=True).returncode == 0
    comments = [args[4] for args in calls if isinstance(args, list) and args[:3] == ["chainlink", "issue", "comment"]]
    assert any(text.startswith("WORKLINK_PRESERVED issue=441 attempt=1 ") for text in comments)


@pytest.mark.parametrize("outcome", [
    {"ref": "refs/worklink/441/1", "error": None},  # legacy successful record
    {"ref": None, "error": "earlier", "status": "unpreservable"},
], ids=["legacy-success", "terminal-failure"])
def test_dispatch_sweep_never_re_preserves_a_recorded_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outcome,
) -> None:
    import mimir_cultivate.worklink.preserved as preserved_mod

    repo, crashed, calls, runner = _crashed_attempt_rig(tmp_path, monkeypatch)
    record = tmp_path / "state" / "worklink" / "preserved" / "441" / "1.json"
    record.parent.mkdir(parents=True)
    payload = {"issue": 441, "attempt": 1, **outcome}
    record.write_text(json.dumps(payload))
    preserved_calls = []
    real = preserved_mod._checkout_git
    monkeypatch.setattr(preserved_mod, "_checkout_git",
                        lambda checkout, *a, **kw: preserved_calls.append(checkout) or real(checkout, *a, **kw))
    _dispatch_attempt_two(tmp_path, repo, runner)
    assert crashed not in preserved_calls  # no Git work, regardless of the calling wrapper
    assert json.loads(record.read_text()) == payload


def test_dispatch_sweep_failure_never_blocks_dispatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator

    repo, crashed, calls, runner = _crashed_attempt_rig(tmp_path, monkeypatch)

    def broken(**_):
        raise RuntimeError("sweep exploded")

    monkeypatch.setattr(orchestrator, "preserve_retained_attempt", broken)
    result, backend = _dispatch_attempt_two(tmp_path, repo, runner)
    assert backend.orders, "the backend still ran"
    assert result.attempt == 2 and result.status in {"completed", "blocked"}


def test_dispatch_sweep_applies_retention_to_swept_attempts(tmp_path: Path) -> None:
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink.preserved import list_preserved

    def git(repo: Path, *args: str) -> None:
        subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True)

    forge = tmp_path / "forge.git"
    subprocess.run(["git", "init", "--bare", "-q", "-b", "main", str(forge)], check=True)
    repo = tmp_path / "repo"
    subprocess.run(["git", "init", "-q", "-b", "main", str(repo)], check=True)
    git(repo, "config", "user.name", "Op")
    git(repo, "config", "user.email", "op@example.test")
    (repo / "app.py").write_text("print('base')\n")
    git(repo, "add", "app.py")
    git(repo, "commit", "-q", "-m", "base")
    git(repo, "remote", "add", "origin", str(forge))
    git(repo, "push", "-q", "origin", "main")
    git(repo, "fetch", "-q", "origin")
    for attempt in (1, 2):
        crashed = repo.parent / ".worklink" / repo.name / f"441-{attempt}"
        crashed.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(["git", "clone", "-q", str(repo), str(crashed)], check=True)
        (crashed / f"crash_{attempt}.py").write_text("WORK = True\n")
    (tmp_path / "worklink.yaml").write_text("defaults:\n  preserved_attempts_keep: 1\n")
    comments: list[str] = []
    # Repeated crashes are swept at one dispatch; retention still holds the issue at N.
    orchestrator._sweep_retained_attempts(
        tmp_path, repo, 441, 3,
        runner=lambda args, **kw: subprocess.run(args, capture_output=True, text=True),
        comment=lambda _issue, text: comments.append(text),
    )
    assert [record["attempt"] for record in list_preserved(tmp_path, 441)] == [2]
    assert subprocess.run(["git", "-C", str(repo), "rev-parse", "--verify", "-q", "refs/worklink/441/1"],
                          capture_output=True).returncode != 0
    assert any(text.startswith("WORKLINK_PRESERVED_PRUNED issue=441 attempts=[1]") for text in comments)


def _claude_selection_case(tmp_path, monkeypatch, *, dry_run):
    import mimir_cultivate.worklink.orchestrator as orch
    from mimir_cultivate.worklink.backends.claude_code import ClaudeCodeBackend
    from mimir_cultivate.worklink import compute, identities

    repo = tmp_path / "repo"
    repo.mkdir()
    checkout = tmp_path / "checkout"
    calls, runner = _orchestrator_runner(repo, checkout)
    registry = BackendRegistry()
    backend = ClaudeCodeBackend(name="renamed-subscription-leaf")
    registry.register(backend)
    registry.select_compute = lambda **_: FakeCompute()
    requested_uids = []
    checkout_requests = []
    bound = FakeCompute()
    bound.name = "renamed-contained-substrate"

    def bind(cls, uid, **kwargs):
        requested_uids.append(uid)
        return bound

    def issue_checkout(*args, **kwargs):
        checkout_requests.append(kwargs)
        raise compute.ComputeLaunchError("owned checkout admission stop")

    monkeypatch.setattr(identities, "get_identities", lambda: SimpleNamespace(
        worklink_uid=4242, worklink_gid=os.getgid(), mimir_uid=os.getuid()))
    monkeypatch.setattr(compute.LocalSubprocessComputeBackend, "for_path_checkout", classmethod(bind))
    monkeypatch.setattr(orch, "_create_backend_checkout", issue_checkout)
    result = asyncio.run(WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry).run(
        441, backend_name=backend.name, test_command="uv run pytest -q", dry_run=dry_run))
    assert requested_uids == [4242], result
    assert not any(isinstance(call, list) and call[:2] == ["claude", "-p"] for call in calls)
    return result, checkout_requests


def test_claude_compute_selection_uses_capabilities(tmp_path, monkeypatch):
    result, checkout_requests = _claude_selection_case(tmp_path, monkeypatch, dry_run=True)
    assert result.status == "dry_run"
    assert checkout_requests == []


def test_claude_uid_drop_uses_capabilities(tmp_path, monkeypatch):
    result, checkout_requests = _claude_selection_case(tmp_path, monkeypatch, dry_run=False)
    assert result.status == "failed"
    assert result.reason == "owned checkout admission stop"
    assert len(checkout_requests) == 1
    assert checkout_requests[0]["worker_eligible"] is True


def test_claude_quota_result_uses_common_hold_and_claim_forgiveness(tmp_path, monkeypatch):
    import time
    import mimir_cultivate.worklink.orchestrator as orch
    from mimir_cultivate.worklink.backends.claude_code import ClaudeCodeBackend

    checkout = tmp_path / "checkout"
    checkout.mkdir()
    backend = ClaudeCodeBackend(name="renamed-subscription-leaf")
    order = WorkOrder(441, checkout, "build", None, 30,
                      {"CLAUDE_CODE_OAUTH_TOKEN": "unit-" + "subscription", "MIMIR_MODEL_SPEC": "claude-code:sonnet"},
                      tmp_path / "transcripts")
    spec = backend.work_spec(order, attempt=1, repo_url="repo", base_ref="main", branch="issue/441-a1",
                             test_command="uv run pytest -q")
    fixture = Path(__file__).parent / "fixtures/worklink/claude_code_2_1_326/quota_exhausted.jsonl"
    events = [json.loads(line) for line in fixture.read_text().splitlines()]
    events[0]["rate_limit_info"]["resetsAt"] = time.time() + 60
    output = "\n".join(json.dumps(event) for event in events) + "\n"
    calls, runner = _orchestrator_runner(tmp_path / "repo", checkout)
    claims = ChainlinkClaims(chainlink_bin="chainlink", agent_id="agent", runner=runner, home_path=tmp_path)
    claim = ClaimRecord(441, 1, "agent", datetime.now(UTC))
    terminal = orch._TerminalClaimRelease(claims, tmp_path, 441, 1)
    lease = CheckoutLease(441, 1, tmp_path / "repo", checkout, "issue/441-a1", "main", isolated_checkout=True)
    result = asyncio.run(WorklinkRunner(home=tmp_path, repo=tmp_path / "repo", runner=runner)._finalize(
        issue=IssueContext(441, "build", "body", set()), claims=claims, claim_record=claim, attempt=1,
        config=WorklinkConfig(), backend=backend, compute=FakeCompute(),
        compute_result=ComputeResult(1, output, ""), order=order, lease=lease, spec=spec,
        started=datetime.now(UTC), test_cmd="uv run pytest -q", root_dirty_before=(), runner=runner,
        terminal_release=terminal,
    ))
    assert result.status == "quota_hold", result.reason
    comments = [args[-1] for args in calls if isinstance(args, list) and args[:3] == ["chainlink", "issue", "comment"]]
    hold = next(comment for comment in comments if comment.startswith("WORKLINK_QUOTA_HOLD"))
    assert "Claude Code quota hold" in hold
    assert "OpenCode" not in hold
    # The same typed hold marker is what the claim budget's forgiveness reader consumes.
    assert claims.attempts_used([claim.to_comment(), hold]) == 0
    assert claims.next_attempt([claim.to_comment(), hold]) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["initial", "repair"])
@pytest.mark.parametrize("failure", ["cancel", "lost", "refused", "success"])
async def test_contained_leaf_and_ci_repair_retirement_boundaries(tmp_path, monkeypatch, phase, failure):
    from mimir_cultivate.worklink import compute, control, orchestrator as orch, worker_client
    from mimir_cultivate.worklink.execution_policy import CLAUDE_LEAF

    repo, checkout = tmp_path / "repo", tmp_path / "checkout"
    checkout.mkdir()
    calls, runner = _orchestrator_runner(repo, checkout, track_claims=True)
    entered, cancelled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    launches, cancellations = [], []
    target = 1 if phase == "initial" else 2

    class Process:
        pid = os.getpid()

        def __init__(self, index):
            self.index = index

        async def wait(self):
            if self.index == target:
                entered.set()
                await release.wait()
                if failure in {"lost", "refused"}:
                    raise RuntimeError(f"supervisor terminal report {failure}")
            return 0

    class Client:
        async def launch(self, **kwargs):
            launches.append(kwargs["identifier"])
            return Process(len(launches))

        async def cancel(self, identifier):
            cancellations.append(identifier)
            cancelled.set()

    class Backend(FakeBackend):
        def capabilities(self):
            return Caps("contained", False, False, False, None, CLAUDE_LEAF)

        def work_spec(self, *args, **kwargs):
            return replace(super().work_spec(*args, **kwargs), env={}, local_argv=("/bin/true",))

    backend = Backend()
    bound = compute.LocalSubprocessComputeBackend(_worker_uid=os.getuid(), _worker_client=Client())
    registry = BackendRegistry()
    registry.register(backend)
    monkeypatch.setattr(compute.LocalSubprocessComputeBackend, "for_path_checkout",
                        classmethod(lambda cls, *args, **kwargs: bound))
    monkeypatch.setattr("mimir_cultivate.worklink.identities.get_identities",
                        lambda: SimpleNamespace(worklink_uid=os.getuid()))
    monkeypatch.setattr(orch.ControllerGitPublication, "capture", lambda *args: None)
    monkeypatch.setattr(orch, "_create_backend_checkout", lambda *args, **kwargs:
                        CheckoutLease(441, 1, repo, checkout, "issue/441-a1", "main", isolated_checkout=True))
    monkeypatch.setattr(WorklinkRunner, "_preserve_unpublished_attempt", lambda *args: None)
    monkeypatch.setattr(orch, "_make_executor_report_dir", lambda *args, **kwargs: None)
    monkeypatch.setattr(orch.RepositoryInventory, "load", lambda *args: SimpleNamespace(
        declared=True, repository=lambda slug: SimpleNamespace(
            worklink_gate="ci", quick_gate_command="echo ok", base_branch="main")))
    monkeypatch.setattr(orch, "_gate_checkout_snapshot", lambda *args, **kwargs: None)
    monkeypatch.setattr(orch, "_with_outside_checkout_detection", lambda validation, **kwargs: validation)
    for name in ("_commit_checkout_changes", "_ensure_clean_checkout", "_git_push"):
        monkeypatch.setattr(orch, name, lambda *args, **kwargs: None)
    # The fake PR lives in the repository the runner reports as origin: a leaf
    # publication binds only a PR in the repository its attempt pushed to.
    monkeypatch.setattr(orch, "_open_pr", lambda *args, **kwargs: "https://github.com/jasoncarreira/mimir/pull/1")
    monkeypatch.setattr(orch, "_repo_slug", lambda *args, **kwargs: "jasoncarreira/mimir")
    monkeypatch.setattr(orch, "_with_head_sha", lambda validation, *args, **kwargs: validation)
    monkeypatch.setattr(orch, "_update_ci_pr_body", lambda *args, home: None)
    monkeypatch.setattr("mimir_cultivate.worklink.ci_gate._head", lambda *args: "abc123")

    async def ready(*args):
        pass

    async def observe(**kwargs):
        return EvidenceValidation("completed", True, (), WorklinkEvidence(
            issue=441, attempt=1, backend=backend.name, branch="issue/441-a1", checkout=str(checkout),
            started_at="2026-11-18T00:00:00+00:00", finished_at="2026-11-18T00:00:01+00:00",
            files_changed=["changed.txt"], diff_stat="changed", commands=[], tests=None,
            pr_url=None, status="completed", head_sha="abc123"))

    async def ci(*args, **kwargs):
        return SimpleNamespace(outcome="red" if len(launches) < 2 and phase == "repair" else "green",
                               reason="test failed", excerpt="bounded log", checks=())

    monkeypatch.setattr(orch, "ready_pr", ready)
    monkeypatch.setattr(orch, "observe_evidence", observe)
    monkeypatch.setattr(orch, "wait_for_ci", ci)
    # #2304 re-derives live CI before starting a repair; it agrees with the wait.
    monkeypatch.setattr(
        "mimir_cultivate.worklink.ci_gate._snapshot",
        lambda *args, **kwargs: SimpleNamespace(outcome="red", reason="test failed", excerpt="bounded log", checks=()),
    )
    controller = WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=registry)
    task = asyncio.create_task(controller.run(441, backend_name=backend.name))
    waiting = asyncio.create_task(entered.wait())
    try:
        await asyncio.wait((task, waiting), timeout=10, return_when=asyncio.FIRST_COMPLETED)
        assert not task.done(), task.result()
        assert entered.is_set()
        handle = bound._handles[launches[-1]]
        startup_state = load_run_state(tmp_path, 441)
        assert startup_state is not None
        if failure == "cancel":
            task.cancel()
            await asyncio.wait_for(cancelled.wait(), 5)
            assert cancellations == [handle.identifier]
            assert handle.identifier in bound._jobs
            assert ["chainlink", "locks", "release", "441"] not in calls
            assert not task.done()
        release.set()
        if failure == "cancel":
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, 10)
        else:
            result = await asyncio.wait_for(task, 10)
            assert result.status == ("completed" if failure == "success" else "failed"), result.reason
        state = load_run_state(tmp_path, 441)
        if failure in {"lost", "refused"}:
            assert state is not None and state.handle_identifier == handle.identifier
            assert handle.identifier in bound._jobs
            assert ["chainlink", "locks", "release", "441"] not in calls
            # A dead shim does not prove retirement of its separately sessioned payload.
            monkeypatch.setattr(orch, "process_is_alive", lambda state: False)
            monkeypatch.setattr(control, "process_is_alive", lambda state: False)

            async def unverified_retirement(self, identifier):
                assert identifier == handle.identifier
                raise RuntimeError("unknown worker id" if failure == "lost" else "reap refused")

            monkeypatch.setattr(worker_client.WorkerClient, "cancel", unverified_retirement)
            prior_calls = list(calls)
            stopped = await asyncio.to_thread(control.stop_worklink, tmp_path, 441, runner=runner)
            assert not stopped.stopped and not stopped.state_cleared and not stopped.claim_released
            assert "retirement is unverified" in stopped.reason
            assert load_run_state(tmp_path, 441) == state
            assert calls == prior_calls
            remaining = await asyncio.to_thread(control.reconcile_run_states, tmp_path, runner=runner)
            assert remaining == [state]
            assert load_run_state(tmp_path, 441) == state
            assert calls == prior_calls
            refused = await controller.run(441, backend_name=backend.name)
            assert refused.status == "refused"
            assert "retirement is unverified" in refused.reason
            assert load_run_state(tmp_path, 441) == state
            assert len(launches) == target
        elif failure == "success":
            assert state is None
            assert not bound._jobs
            assert ["chainlink", "locks", "release", "441"] in calls
            # Simulate startup with the old correlation pointer but an executor
            # that can prove that exact worker's descendants have been reaped.
            save_run_state(tmp_path, startup_state)
            monkeypatch.setattr(control, "process_is_alive", lambda state: False)
            monkeypatch.setattr(control, "_checkout_has_unpublished_commits",
                                lambda *args: ("determined-clean", "published"))
            retired = []

            async def verified_retirement(self, identifier):
                retired.append(identifier)

            monkeypatch.setattr(worker_client.WorkerClient, "cancel", verified_retirement)
            stopped = await asyncio.to_thread(control.stop_worklink, tmp_path, 441, runner=runner)
            assert stopped.stopped and stopped.state_cleared and stopped.claim_released
            assert retired == [startup_state.handle_identifier]
            assert load_run_state(tmp_path, 441) is None
            save_run_state(tmp_path, startup_state)
            remaining = await asyncio.to_thread(control.reconcile_run_states, tmp_path, runner=runner)
            assert remaining == []
            assert retired == [startup_state.handle_identifier] * 2
            assert load_run_state(tmp_path, 441) is None
            # Verified retirement and terminal release permit a new admission.
            monkeypatch.setattr(ChainlinkClaims, "review_ready_evidence", lambda *args, **kwargs: None)
            checkout.mkdir()
            result = await controller.run(441, backend_name=backend.name)
            assert result.status == "completed", result.reason
        else:
            assert state is not None
            assert handle.identifier not in bound._jobs
    finally:
        release.set()
        if not task.done():
            task.cancel()
        waiting.cancel()
        await asyncio.gather(waiting, return_exceptions=True)
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.gather(*(entry[0] for entry in bound._jobs.values()), return_exceptions=True)
