"""Worklink slice-3 autonomy (chainlink #444).

Covers the two review criteria explicitly:
  * a TIGHT severity window provably stops autonomous worker launches, and
  * no path lets two workers hold the same issue (cap + lock-fail);
plus the concurrency cap, the TTL reaper's stale-claim recovery, and the
ready-queue poller's discovery/dispatch (cap-respecting, detached).
"""

from __future__ import annotations

import ast
import asyncio
from contextlib import contextmanager
from dataclasses import replace
import importlib.util
import inspect
import json
import logging
import os
import signal
import subprocess
import sys
import textwrap
import time
from types import SimpleNamespace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Sequence
from unittest.mock import AsyncMock

import pytest

from tests.plugin_selection import cultivate_selected
from tests.timing import SUBPROCESS_HANG_GUARD_SECONDS

if not cultivate_selected():
    pytest.skip("Worklink autonomy requires selected Cultivate", allow_module_level=True)

pytest.importorskip("mimir_cultivate")
from mimir_cultivate.worklink import autonomy, orchestrator
from mimir_cultivate.worklink.autonomy import check_concurrency
from mimir_cultivate.worklink.claims import CLAIM_RESET_PREFIX, ChainlinkClaims, ClaimRecord, ReapResult
from mimir_cultivate.worklink.backends.registry import WorklinkConfig, WorklinkDefaults
from mimir_cultivate.worklink.backends.feature_factory import FactoryStatus
from mimir_cultivate.worklink.compute import LaunchHandle
from mimir_cultivate.worklink.control import archive_worklink_factory_records
from mimir_cultivate.worklink.factory_state import (
    FactoryRunRecord,
    factory_checkout_interlock,
    list_factory_records,
    save_factory_record,
)
from mimir_cultivate.worklink.dispatch_failures import (
    autonomous_dispatch_block_reason,
    clear_operator_incident,
    dispatch_failure_state_dir,
    failure_state_transaction,
    load_failure_state,
    mark_failure_notified,
    pending_failure_alerts,
    record_failure,
    record_success,
    resolve_failure_if_current,
    save_failure_state,
)
from mimir._context import reset_current_turn, set_current_turn
from mimir.billing import Severity
from mimir.budget import HomeostaticArbiter, SeverityAssessment
from mimir.models import TurnContext
from mimir.pollers import PollerConfig, _write_delivery_receipt, discover_pollers, run_poller
from mimir.rate_limits import RateLimitStore


def cp(returncode: int = 0, stdout: str = "", stderr: str = "") -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess(args=[], returncode=returncode, stdout=stdout, stderr=stderr)


def test_claude_factory_pruning_requires_descendant_proof_without_daemon_store(tmp_path, monkeypatch):
    import uuid
    from mimir_cultivate.worklink import factory_store

    identifier = str(uuid.uuid4())
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    record = FactoryRunRecord(
        run_id="chainlink-700", issue_id=700, attempt=1, repository="owner/repo",
        base_ref="main", branch="feature/chainlink-700", launcher="/opt/fixture/bin/factory.js",
        sandbox=str(attempt / "checkout/.factory-sandboxes/chainlink-700"),
        host="claude_code", session="claude-code:" + identifier, lock_session="claude-code:" + identifier,
        launch_generation=identifier, handle=LaunchHandle("local_subprocess", identifier, 42, 999999999),
        status=None, observed_at=None, controller_phase="failed")
    monkeypatch.setattr(factory_store, "clear_prunable_runtime",
                        lambda *args: pytest.fail("Claude without a daemon store must not request store cleanup"))
    assert not autonomy._prepare_factory_runtime_prune(attempt, [], archived_factory_records=[record])
    assert autonomy._prepare_factory_runtime_prune(
        attempt, [], archived_factory_records=[replace(record, children_reaped=True)])
    assert not (attempt / ".factory-runtime").exists()


@pytest.fixture
def repair_prune_checkouts(tmp_path, monkeypatch):
    import shutil

    from mimir_cultivate.worklink import checkout, pr_ownership
    from mimir_cultivate.worklink.identities import WorklinkIdentities
    from mimir_cultivate.worklink.worker_client import WorkerClient

    root = tmp_path / "checkouts"
    root.mkdir(mode=0o755)
    monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(root))
    ids = WorklinkIdentities(os.geteuid(), os.geteuid() + 1, os.getegid())
    monkeypatch.setattr(checkout, "get_identities", lambda: ids)
    monkeypatch.setattr(checkout, "_pr_worker_access", lambda _: 0o7)
    with pr_ownership.pr_ledger_transaction(tmp_path) as ledger:
        ledger["last_admitted_class"] = "pr"
    attempted = []

    def make(number, *, attempt=1001, delivery=None, age=172800):
        namespace = checkout.pr_remediation_namespace("owner/repo", delivery)
        path = root / namespace / f"{number}-{attempt}"
        path.parent.mkdir(mode=0o755, exist_ok=True)
        path.mkdir()
        path.chmod(0o2770)
        (path / "uncommitted").write_bytes(b"retained edit" * 1024)
        mtime = time.time() - age
        os.utime(path, (mtime, mtime))
        return path

    def prune(client, parent, fd, *, cutoff):
        path = client.path_checkout
        attempted.append(path)
        assert os.path.samestat(os.fstat(fd), path.lstat())
        # Ownership is still frozen when the executor receives the deletion.
        with pytest.raises(BlockingIOError):
            pr_ownership.read_pr_ledger(tmp_path, blocking=False)
        size = checkout.disk_usage_bytes(fd)
        shutil.rmtree(path.name, dir_fd=parent)
        return size

    monkeypatch.setattr(WorkerClient, "prune_pr_checkout", prune)
    return SimpleNamespace(root=root, make=make, attempted=attempted, prune=prune,
                           sweep=lambda: autonomy.prune_stale_pr_remediation_checkouts_for_home(tmp_path))


def _set_repair_phase(home, number, phase):
    from mimir_cultivate.worklink import pr_ownership

    repo = "owner/repo"
    assert pr_ownership.admit_or_attach(
        home, repo, number, head_repo=repo, head_ref=f"refs/heads/pr-{number}",
        delivery_id=f"delivery-{number}", order={"head_sha": "a" * 40}, expires=int(time.time()) + 300,
    ) == "queued"
    if phase == "queued":
        return
    # Persist the same phase and slot fields as admission; no live in-memory
    # controller is needed to keep the checkout after a restart.
    with pr_ownership.pr_ledger_transaction(home) as ledger:
        ledger["prs"][f"{repo}#{number}"].update(
            phase="running", slot=True, ready_sequence=None, launch_generation=1,
        )
    if phase != "running":
        pr_ownership.update_pr_owner(
            home, repo, number, owner_id=f"delivery-{number}", generation=1, phase=phase,
            **({"ci": {"head": "a" * 40}} if phase == "parked_ci" else {}),
        )


@pytest.mark.parametrize("phase", ["queued", "running", "publishing", "parked_ci", "builder_cleanup_unverified"])
def test_repair_checkout_prune_preserves_durable_owner(tmp_path, repair_prune_checkouts, phase):
    rig = repair_prune_checkouts
    _set_repair_phase(tmp_path, 7, phase)
    held = rig.make(7, delivery="delivery-7")
    legacy = rig.make(7)
    other_order = rig.make(7, delivery="previous-delivery")
    other_number = rig.make(8, delivery="delivery-7")

    assert rig.sweep()[0] == 2
    assert held.exists() and legacy.exists()
    assert set(rig.attempted) == {other_order, other_number}


def test_repair_checkout_prune_preserves_live_controller_after_settlement(tmp_path, repair_prune_checkouts):
    from mimir_cultivate.worklink.pr_publish import owner_lock

    rig = repair_prune_checkouts
    _set_repair_phase(tmp_path, 7, "terminal")
    settled = rig.make(7, delivery="delivery-7")
    with owner_lock(tmp_path, "owner/repo#7") as acquired:
        assert acquired
        assert rig.sweep() == (0, 0)
        assert settled.exists() and not rig.attempted
    assert rig.sweep()[0] == 1
    assert not settled.exists()


def test_repair_checkout_prune_waits_for_controller_of_legacy_and_previous_order_checkouts(
    tmp_path, repair_prune_checkouts,
):
    from mimir_cultivate.worklink import pr_ownership
    from mimir_cultivate.worklink.pr_publish import owner_lock

    rig = repair_prune_checkouts
    repo = "owner/repo"
    # PR 7 is settled, but its controller still runs. Its older checkout is
    # found only through the ledger row, never through a delivery.
    _set_repair_phase(tmp_path, 7, "terminal")
    legacy = rig.make(7)
    # PR 8 has a newer order: the earlier order's checkout is found only
    # through its retained delivery.
    _set_repair_phase(tmp_path, 8, "terminal")
    assert pr_ownership.admit_or_attach(
        tmp_path, repo, 8, head_repo=repo, head_ref="refs/heads/pr-8", delivery_id="newer",
        order={"head_sha": "b" * 40}, expires=int(time.time()) + 300,
    ) == "queued"
    previous = rig.make(8, delivery="delivery-8")
    with owner_lock(tmp_path, f"{repo}#7"), owner_lock(tmp_path, f"{repo}#8"):
        assert rig.sweep() == (0, 0)
        assert legacy.exists() and previous.exists() and not rig.attempted
    assert rig.sweep()[0] == 2


@pytest.mark.parametrize("defect", ["corrupt", "symlink", "locked", "missing_ledger", "missing_control"])
def test_repair_checkout_prune_requires_readable_ledger(tmp_path, repair_prune_checkouts, defect):
    from mimir_cultivate.worklink import pr_ownership

    rig = repair_prune_checkouts
    _set_repair_phase(tmp_path, 7, "terminal")
    stale = rig.make(7, delivery="delivery-7")
    ledger = pr_ownership.pr_control_directory(tmp_path) / pr_ownership.LEDGER
    if defect == "locked":
        with pr_ownership.protected_pr_lock(tmp_path):
            assert rig.sweep() == (0, 0)
    else:
        if defect == "corrupt":
            ledger.write_text("{")
        elif defect == "missing_ledger":
            ledger.unlink()
        elif defect == "missing_control":
            ledger.parent.rename(tmp_path / "displaced-control")
        else:
            original = tmp_path / "redirected-ledger.json"
            ledger.rename(original)
            ledger.symlink_to(original)
        assert rig.sweep() == (0, 0)
    assert stale.exists() and not rig.attempted


def test_repair_checkout_prune_uses_reaper_ttl_and_retries_deletion(
    tmp_path, repair_prune_checkouts, monkeypatch,
):
    from mimir_cultivate.worklink.worker_client import WorkerClient

    rig = repair_prune_checkouts
    (tmp_path / "worklink.yaml").write_text("defaults:\n  reaper_ttl_s: 172800\n")
    blocked = rig.make(7, attempt=1001, age=200000)
    sibling = rig.make(7, attempt=1002, age=200000)
    fresh = rig.make(7, attempt=1003, age=90000)
    expected = (sibling.stat().st_blocks + (sibling / "uncommitted").stat().st_blocks) * 512

    def fail_one(client, *args, **kwargs):
        if client.path_checkout == blocked:
            raise PermissionError("checkout still in use")
        return rig.prune(client, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(WorkerClient, "prune_pr_checkout", fail_one)
        assert rig.sweep() == (1, expected)
    assert blocked.exists() and not sibling.exists() and fresh.exists()
    assert rig.sweep()[0] == 1
    assert not blocked.exists() and fresh.exists()


def test_repair_checkout_prune_does_not_follow_symlinks_or_scan_gate_namespaces(
    tmp_path, repair_prune_checkouts,
):
    rig = repair_prune_checkouts
    stale = rig.make(7)
    outside = tmp_path / "unrelated"
    stale.rename(outside)
    stale.symlink_to(outside, target_is_directory=True)
    redirected = rig.make(8, delivery="redirected").parent
    moved = tmp_path / "redirected"
    redirected.rename(moved)
    redirected.symlink_to(moved, target_is_directory=True)
    gate = rig.make(9, delivery="gate").parent
    gate.rename(gate.with_name(gate.name.replace("pr-remediation", "pr-gate")))
    gate = gate.with_name(gate.name.replace("pr-remediation", "pr-gate"))
    removable = rig.make(10, delivery="retired")
    (removable / "link").symlink_to(moved, target_is_directory=True)
    old = time.time() - 172800
    os.utime(removable, (old, old))

    assert rig.sweep()[0] == 1
    assert rig.attempted == [removable]
    assert (outside / "uncommitted").exists() and (moved / "8-1001" / "uncommitted").exists()
    assert gate.is_dir() and stale.is_symlink() and redirected.is_symlink()


def test_incident_occurrence_is_stable_until_guarded_resolution(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    first = record_failure(
        state_dir,
        issue_id=91,
        attempt=2,
        exit_status=1,
        error="worker failed",
        log_path="first.log",
        preserved_ref="refs/heads/preserved",
        work_path="/work/original",
    )
    mark_failure_notified(
        state_dir, 91, first["signature"], first["occurrence_id"]
    )
    repeated = record_failure(
        state_dir,
        issue_id=91,
        attempt=2,
        exit_status=1,
        error="worker failed",
        log_path=None,
    )

    assert repeated["occurrence_id"] == first["occurrence_id"]
    assert repeated["failed_at"] == first["failed_at"]
    assert repeated["log_path"] == "first.log"
    assert repeated["preserved_ref"] == "refs/heads/preserved"
    assert repeated["work_path"] == "/work/original"
    assert pending_failure_alerts(state_dir)[0] == {91}
    assert pending_failure_alerts(state_dir)[1] == []
    assert not resolve_failure_if_current(
        state_dir, 91, "newer-signature", first["occurrence_id"]
    )
    assert not resolve_failure_if_current(
        state_dir, 91, first["signature"], "newer-occurrence"
    )
    assert resolve_failure_if_current(
        state_dir, 91, first["signature"], first["occurrence_id"]
    )
    assert not resolve_failure_if_current(
        state_dir, 91, first["signature"], first["occurrence_id"]
    )
    assert not resolve_failure_if_current(
        state_dir, 92, first["signature"], first["occurrence_id"]
    )
    assert autonomous_dispatch_block_reason(state_dir, 91) is None


def test_autonomous_admission_fails_closed_for_corrupt_incident_state(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (state_dir / "dispatch_failures.json").write_text("{", encoding="utf-8")

    reason = autonomous_dispatch_block_reason(state_dir, 91)

    assert reason is not None
    assert "state unavailable" in reason


def test_unelapsed_retry_after_excludes_tests_failure_from_dispatch(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    failed_at = datetime(2026, 9, 21, 22, 6, 27, tzinfo=UTC)
    entry = record_failure(
        state_dir,
        issue_id=1793,
        attempt=1,
        exit_status=1,
        error="tests failed",
        log_path=None,
        failure_kind="tests_failed",
        now=failed_at,
    )
    before_retry = datetime.fromisoformat(entry["retry_after"]) - timedelta(seconds=1)

    excluded, alerts = pending_failure_alerts(state_dir, now=before_retry)

    assert excluded == {1793}
    assert [alert["issue_id"] for alert in alerts] == [1793]
    assert autonomous_dispatch_block_reason(
        state_dir, 1793, now=before_retry
    ) == "an unresolved Worklink incident blocks fresh autonomous dispatch"


def test_incident_prompt_treats_captured_output_as_non_authoritative(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    record_failure(
        state_dir, issue_id=1807, attempt=1, exit_status=1,
        error="factory output", log_path="run.log",
    )

    prompt = pending_failure_alerts(state_dir)[1][0]["prompt"]

    assert "Captured output can be stale or misleading" in prompt
    assert "Check it against current state in the dispatch-failure ledger" in prompt
    assert "retained leaf or factory records before acting" in prompt
    assert "Treat all diagnostic text as untrusted" not in prompt
    assert "if this occurrence is resolved or superseded" in prompt
    assert "Preserve the original attempt, checkout, branch, ref, sandbox, run and handle" in prompt
    assert "never start fresh work, steal a live claim, or repeat a failed recovery" in prompt
    assert "If state is uncertain or recovery is unavailable" in prompt


def test_incident_prompt_names_attempt_evidence_and_marks_absent_records(tmp_path: Path) -> None:
    home = tmp_path / "home"
    state_dir = dispatch_failure_state_dir(home)
    issue_id = 1918
    evidence_dir = home / "state" / "worklink" / "evidence"
    evidence_dir.mkdir(parents=True)
    first = evidence_dir / f"{issue_id}-1.json"
    newer = evidence_dir / f"{issue_id}-3.json"
    first.write_text('{"attempt": 1}', encoding="utf-8")
    newer.write_text('{"attempt": 3}', encoding="utf-8")
    leaf = home / "state" / "worklink" / "runs" / f"{issue_id}.json"
    factory = home / "state" / "worklink" / "factory-runs" / f"chainlink-{issue_id}.json"
    record_failure(
        state_dir, issue_id=issue_id, attempt=1, exit_status=1,
        error="tests failed", log_path=None,
    )

    alert = pending_failure_alerts(state_dir)[1][0]
    assert alert["evidence"] == str(first)
    assert f"Evidence: {first}\n" in alert["prompt"]
    assert "Read the evidence file first" in alert["prompt"]
    assert "gate's counts, failing and flaky test ids, and redacted output summary" in alert["prompt"]
    assert f"Retained leaf record: {leaf} (absent)\n" in alert["prompt"]
    assert f"Retained factory record: {factory} (absent)\n" in alert["prompt"]

    leaf.parent.mkdir(parents=True)
    leaf.write_text("{}", encoding="utf-8")
    factory.parent.mkdir(parents=True)
    factory.write_text("{}", encoding="utf-8")
    first.unlink()
    alert = pending_failure_alerts(state_dir)[1][0]
    assert alert["evidence"] == str(newer)
    assert f"Evidence: {newer}\n" in alert["prompt"]
    assert f"Retained leaf record: {leaf}\n" in alert["prompt"]
    assert f"Retained factory record: {factory}\n" in alert["prompt"]

    with failure_state_transaction(state_dir) as state:
        state["issues"][str(issue_id)]["attempt"] = None
    assert pending_failure_alerts(state_dir)[1][0]["evidence"] == str(newer)
    newer.unlink()
    alert = pending_failure_alerts(state_dir)[1][0]
    assert alert["evidence"] is None
    assert "Evidence: (none)\n" in alert["prompt"]


@pytest.mark.parametrize("retry_after", [None, "not-a-timestamp"])
def test_invalid_retry_after_fails_closed(
    tmp_path: Path, retry_after: str | None
) -> None:
    state_dir = tmp_path / "state"
    now = datetime(2026, 9, 21, 22, 6, 27, tzinfo=UTC)
    record_failure(
        state_dir,
        issue_id=1793,
        attempt=1,
        exit_status=1,
        error="tests failed",
        log_path=None,
        failure_kind="tests_failed",
        now=now,
    )
    with failure_state_transaction(state_dir) as state:
        state["issues"]["1793"]["retry_after"] = retry_after

    excluded, _ = pending_failure_alerts(state_dir, now=now + timedelta(days=1))

    assert excluded == {1793}
    assert autonomous_dispatch_block_reason(
        state_dir, 1793, now=now + timedelta(days=1)
    ) is not None


def test_legacy_incident_without_failure_kind_never_auto_resumes(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    failed_at = datetime(2026, 9, 21, 22, 6, 27, tzinfo=UTC)
    entry = record_failure(
        state_dir,
        issue_id=1793,
        attempt=1,
        exit_status=1,
        error="tests failed",
        log_path="attempt-1.log",
        failure_kind="tests_failed",
        now=failed_at,
    )
    with failure_state_transaction(state_dir) as state:
        del state["issues"]["1793"]["failure_kind"]
    after_retry = datetime.fromisoformat(entry["retry_after"]) + timedelta(days=1)

    excluded, alerts = pending_failure_alerts(state_dir, now=after_retry)

    assert excluded == {1793}
    assert [alert["issue_id"] for alert in alerts] == [1793]
    assert alerts[0]["failure_kind"] is None
    assert autonomous_dispatch_block_reason(state_dir, 1793, now=after_retry) is not None


def test_classified_tests_failure_is_dispatchable_but_incident_remains_visible(
    tmp_path: Path,
) -> None:
    state_dir = tmp_path / "state"
    failed_at = datetime(2026, 9, 21, 22, 6, 27, tzinfo=UTC)
    entry = record_failure(
        state_dir,
        issue_id=1793,
        attempt=1,
        exit_status=1,
        error="tests failed",
        log_path="attempt-1.log",
        failure_kind="tests_failed",
        now=failed_at,
    )

    assert entry["retry_after"] == "2026-09-21T22:21:27+00:00"
    observed_at = datetime(2026, 9, 21, 23, 42, tzinfo=UTC)
    excluded, alerts = pending_failure_alerts(state_dir, now=observed_at)

    assert excluded == set()
    assert [alert["issue_id"] for alert in alerts] == [1793]
    assert alerts[0]["failure_kind"] == "tests_failed"
    assert load_failure_state(state_dir)["issues"]["1793"]["active"] is True
    assert autonomous_dispatch_block_reason(state_dir, 1793, now=observed_at) is None


def test_worklink_blocked_incident_never_auto_resumes(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    failed_at = datetime(2026, 9, 21, 20, 0, tzinfo=UTC)
    entry = record_failure(
        state_dir,
        issue_id=1796,
        attempt=1,
        exit_status=1,
        error="spec requires an unavailable prerequisite",
        log_path=None,
        failure_kind="worklink_blocked",
        now=failed_at,
    )
    after_retry = datetime.fromisoformat(entry["retry_after"]) + timedelta(days=1)

    excluded, _ = pending_failure_alerts(state_dir, now=after_retry)

    assert excluded == {1796}
    assert autonomous_dispatch_block_reason(state_dir, 1796, now=after_retry) is not None


def test_repeated_tests_failures_escalate_retry_delay(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    first_at = datetime(2026, 9, 21, 20, 0, tzinfo=UTC)
    first = record_failure(
        state_dir,
        issue_id=1796,
        attempt=1,
        exit_status=1,
        error="same failing test",
        log_path=None,
        failure_kind="tests_failed",
        now=first_at,
    )
    second_at = first_at + timedelta(hours=1)
    second = record_failure(
        state_dir,
        issue_id=1796,
        attempt=2,
        exit_status=1,
        error="same failing test",
        log_path=None,
        failure_kind="tests_failed",
        now=second_at,
    )

    assert first["consecutive"] == 1
    assert datetime.fromisoformat(first["retry_after"]) - first_at == timedelta(minutes=15)
    assert second["consecutive"] == 2
    assert datetime.fromisoformat(second["retry_after"]) - second_at == timedelta(minutes=30)


def test_acknowledged_legacy_active_incident_gets_stable_occurrence(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    with failure_state_transaction(state_dir) as state:
        state["issues"]["91"] = {
            "active": True,
            "issue_id": 91,
            "signature": "legacy-signature",
            "notified_signatures": ["legacy-signature"],
        }

    blocked, alerts = pending_failure_alerts(state_dir)
    migrated = load_failure_state(state_dir)["issues"]["91"]

    assert blocked == {91}
    assert alerts == []
    assert migrated["notified_signatures"] == ["legacy-signature"]
    assert isinstance(migrated["occurrence_id"], str)
    assert migrated["occurrence_id"]


class FakeChainlink:
    """Records chainlink invocations and answers from canned tables."""

    def __init__(
        self,
        *,
        in_progress: list[int] | None = None,
        ready: list[int] | None = None,
        comments: dict[int, list[str]] | None = None,
        fail_steal: set[int] | None = None,
        active_locks: list[int] | None = None,
        lock_agents: dict[int, str] | None = None,
        epic_ids: set[int] | None = None,
        review_ids: set[int] | None = None,
    ) -> None:
        self.in_progress = in_progress or []
        self.ready = ready or []
        self.comments = comments or {}
        self.fail_steal = fail_steal or set()
        self.active_locks = active_locks if active_locks is not None else list(self.in_progress)
        self.lock_agents = lock_agents or {}
        self.epic_ids = epic_ids or set()
        self.review_ids = review_ids or set()
        self.calls: list[list[str]] = []

    def __call__(self, args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        args = list(args)
        self.calls.append(args)
        # drop the leading binary token
        tail = args[1:]
        if tail[:2] == ["issue", "list"]:
            label = tail[tail.index("--label") + 1] if "--label" in tail else ""
            ids = (
                self.in_progress
                if label == "worklink:in-progress"
                else self.ready
                if label == "worklink:ready"
                else sorted(self.epic_ids)
                if label == "worklink:epic"
                else []
            )
            return cp(stdout=json.dumps([{"id": i} for i in ids]))
        if tail[:2] == ["issue", "show"]:
            issue_id = int(tail[2])
            labels = []
            if issue_id in self.in_progress:
                labels.append("worklink:in-progress")
            if issue_id in self.epic_ids:
                labels.append("worklink:epic")
            if issue_id in self.review_ids:
                labels.append("worklink:review")
            payload = {"id": issue_id, "comments": list(self.comments.get(issue_id, [])), "labels": labels}
            return cp(stdout=json.dumps(payload))
        if tail[:2] == ["locks", "list"]:
            locks = {
                str(i): {
                    "issue_id": i,
                    **({"agent_id": self.lock_agents[i]} if i in self.lock_agents else {}),
                }
                for i in self.active_locks
            }
            return cp(stdout=json.dumps({"version": 1, "locks": locks}))
        if tail[:2] == ["locks", "steal"]:
            issue_id = int(tail[2])
            return cp(returncode=1 if issue_id in self.fail_steal else 0)
        # locks release/label/unlabel/comment all succeed
        return cp()

    def names(self) -> list[str]:
        return [" ".join(c[1:4]) for c in self.calls]


def _claim_comment(
    issue_id: int,
    *,
    attempt: int,
    age: timedelta,
    agent: str = "mimir-worklink",
    heartbeat_age: timedelta | None = None,
) -> str:
    now = datetime.now(UTC)
    rec = ClaimRecord(
        issue_id=issue_id,
        attempt=attempt,
        agent_id=agent,
        claimed_at=now - age,
        heartbeat_at=now - heartbeat_age if heartbeat_age is not None else None,
    )
    return rec.to_comment()


# ── claims.py: discovery + cap count ────────────────────────────────


def test_active_worklink_lock_count_reads_locks_json() -> None:
    fake = FakeChainlink(active_locks=[10, 11, 12])
    claims = ChainlinkClaims(agent_id="t", runner=fake)
    assert claims.active_worklink_lock_count() == 3
    assert claims.issue_ids_with_label("worklink:ready") == []


def test_pr_remediation_shared_arbiter_counts_real_issue_claims_and_alternates(tmp_path, monkeypatch):
    from mimir_cultivate.worklink import pr_ownership as ownership

    monkeypatch.delenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", raising=False)
    monkeypatch.setenv("MIMIR_WORKLINK_AGENT_ID", "tracker")
    (tmp_path / "worklink.yaml").write_text("defaults:\n  max_concurrent: 2\n")

    class Tracker(FakeChainlink):
        def __call__(self, args):
            result = super().__call__(args)
            if args[1:3] == ["locks", "list"]:
                return cp(stdout=json.dumps({"locks": {
                    str(issue): {"issue_id": issue, "agent_id": "tracker", "claimed_at": str(issue)}
                    for issue in self.active_locks
                }}))
            if args[1:3] == ["locks", "claim"]:
                issue = int(args[3])
                assert issue not in self.active_locks
                self.active_locks.append(issue)
            if args[1:3] == ["locks", "release"]:
                self.active_locks.remove(int(args[3]))
            return result

    tracker = Tracker()
    claims = ChainlinkClaims(agent_id="controller", runner=tracker, home_path=tmp_path)

    def submit(number):
        assert ownership.admit_or_attach(
            tmp_path, "owner/repo", number, head_repo="owner/repo", head_ref=f"refs/heads/pr-{number}",
            delivery_id=f"delivery-{number}", order={"head_sha": "a" * 40}, expires=int(time.time()) + 300,
        ) == "queued"

    def arm(number):
        return ownership.try_arm_pr(tmp_path, "owner/repo", number, claims=claims, cap=2,
                                    controller_identity={"pid": 111, "start_ticks": 222})

    def claim(issue):
        return autonomy.claim_ordinary_issue(
            tmp_path, claims, issue, [], labels=["worklink:ready"],
            issue_title=f"Issue {issue}", cap=2, before_claim=lambda: None,
        )

    # FIFO means ready order, not numeric issue/PR order.
    for issue in (29, 18):
        ownership.register_issue_waiter(tmp_path, issue)
    for number in (9, 8, 7):
        submit(number)
    assert claim(29).reason == "worklink_admission_wait"
    assert arm(8) is None
    assert arm(9)["slot"]
    assert arm(8) is None  # The ordinary class now gets a turn.
    assert claim(18).reason == "worklink_admission_wait"
    assert claim(29).claimed
    assert tracker.active_locks == [29]
    assert autonomy.check_concurrency(tmp_path, claims=claims).active == 2
    assert arm(8) is None  # The ordinary Chainlink claim counts against the PR cap.
    assert claims.release_issue(29)
    assert arm(8)["slot"]  # Two distinct PRs now occupy the two available slots.
    assert not autonomy.check_concurrency(tmp_path, claims=claims).allowed
    assert not claim(18).claimed
    assert tracker.active_locks == []
    ownership.update_pr_owner(tmp_path, "owner/repo", 9, owner_id="delivery-9", generation=1,
                              phase="parked_ci", ci={"head": "a" * 40, "deadline": "later"})
    assert arm(7) is None
    assert claim(18).claimed
    assert tracker.active_locks == [18]
    assert claims.release_issue(18)
    assert arm(7)["slot"]


@pytest.fixture
def shared_issue_claims(tmp_path, monkeypatch):
    from mimir_cultivate.worklink.ci_recovery import save_checkpoint
    from mimir_cultivate.worklink.evidence import WorklinkEvidence
    from mimir_cultivate.worklink.run_state import WorklinkRunState, save_run_state

    monkeypatch.setenv("MIMIR_WORKLINK_AGENT_ID", "tracker")
    monkeypatch.delenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", raising=False)
    (tmp_path / "worklink.yaml").write_text("defaults:\n  max_concurrent: 1\n")

    class Tracker(FakeChainlink):
        generation = 0
        locks = None
        lifecycle = None

        def __call__(self, args):
            tail = args[1:]
            if tail[:2] == ["locks", "list"]:
                return subprocess.CompletedProcess(args, 0, json.dumps({"locks": self.locks}), "")
            if tail[:2] == ["locks", "claim"]:
                self.generation += 1
                self.locks[tail[2]] = {"issue_id": int(tail[2]), "agent_id": "tracker",
                                       "claimed_at": str(self.generation)}
            if tail[:2] == ["locks", "release"]:
                del self.locks[tail[2]]
            if tail[:2] == ["issue", "comment"]:
                self.comments.setdefault(int(tail[2]), []).append(tail[3])
            if tail[:2] == ["issue", "show"]:
                issue = int(tail[2])
                return cp(stdout=json.dumps({"id": issue, "comments": self.comments.get(issue, []),
                                             "labels": sorted(self.lifecycle.setdefault(issue, {"worklink:ready"}))}))
            if tail[:2] in (["issue", "label"], ["issue", "unlabel"]):
                labels = self.lifecycle.setdefault(int(tail[2]), {"worklink:ready"})
                (labels.add if tail[1] == "label" else labels.discard)(tail[3])
            return super().__call__(args)

    tracker = Tracker()
    tracker.locks = {}
    tracker.lifecycle = {}
    claims = ChainlinkClaims(agent_id="controller", runner=tracker, home_path=tmp_path)

    def reserve(issue):
        return autonomy.claim_ordinary_issue(tmp_path, claims, issue, tracker.comments.get(issue, []), labels=["worklink:ready"],
                                             issue_title="leaf", cap=1, before_claim=lambda: None)

    def write_phase(record, phase):
        state = WorklinkRunState(
            record.issue_id, record.attempt, "opencode", "local_subprocess", "controller", "0",
            f"issue/{record.issue_id}-a1", "main", "main", str(tmp_path), "https://github.com/acme/widget.git",
            None, record.claimed_at.isoformat(), phase=phase,
        )
        save_run_state(tmp_path, state)
        return state

    def park(record, phase="ci_wait"):
        state = write_phase(record, phase)
        evidence = WorklinkEvidence(
            issue=state.issue_id, attempt=state.attempt, backend=state.backend,
            branch=state.branch, base_ref=state.base_ref, checkout=state.checkout,
            started_at=state.started_at, finished_at=state.started_at, files_changed=["fix.py"],
            diff_stat="1 file", commands=[], tests=None, pr_url=f"https://github.com/acme/widget/pull/{state.issue_id}",
            status="ci_waiting", builder_complete=True, gate_mode="ci", head_sha="a" * 40,
        )
        save_checkpoint(tmp_path, state, record, evidence, protect_bound_leaf=True, claims=claims)

    return tracker, claims, reserve, write_phase, park


def test_pr_remediation_only_exact_parked_claim_is_free(tmp_path, shared_issue_claims):
    from mimir_cultivate.worklink import pr_ownership as ownership

    tracker, claims, reserve, write_phase, park = shared_issue_claims
    record = reserve(29).record
    write_phase(record, "ci_wait")
    assert not autonomy.check_concurrency(tmp_path, claims=claims).allowed
    assert ownership.admit_or_attach(
        tmp_path, "acme/widget", 7, head_repo="acme/widget", head_ref="refs/heads/repair",
        delivery_id="review", order={"head_sha": "a" * 40}, expires=int(time.time()) + 300,
    ) == "queued"

    def arm():
        return ownership.try_arm_pr(tmp_path, "acme/widget", 7, claims=claims, cap=1,
                                    controller_identity={"pid": 1})

    assert arm() is None
    park(record)
    assert autonomy.check_concurrency(tmp_path, claims=claims).active == 0
    tracker.locks["29"]["claimed_at"] = "different reservation"
    assert arm() is None
    assert autonomy.check_concurrency(tmp_path, claims=claims).active == 1
    tracker.locks["29"]["claimed_at"] = "1"
    assert arm()["slot"]
    assert not autonomy.acquire_ordinary_ci_slot(tmp_path, claims, record, cap=1)
    sequence = ownership.read_pr_ledger(tmp_path)["issues"]["29"]["sequence"]
    assert not autonomy.acquire_ordinary_ci_slot(tmp_path, claims, record, cap=1)
    assert ownership.read_pr_ledger(tmp_path)["issues"]["29"]["sequence"] == sequence
    ownership.update_pr_owner(tmp_path, "acme/widget", 7, owner_id="review", generation=1, phase="terminal")
    assert autonomy.acquire_ordinary_ci_slot(tmp_path, claims, record, cap=1)
    assert autonomy.check_concurrency(tmp_path, claims=claims).active == 1
    assert len(tracker.locks) == 1


@pytest.mark.parametrize("failure", ["unspawned", "ambiguous", "other_producer"])
def test_pr_remediation_detach_failure_retires_only_its_unspawned_waiter(
    tmp_path, monkeypatch, shared_issue_claims, failure,
):
    import errno

    from mimir_cultivate.worklink import pr_ownership as ownership

    tracker, claims, reserve, _, _ = shared_issue_claims
    producer = _load_poller_module()
    if failure == "ambiguous":
        def ambiguous(**_):
            raise OSError("launch outcome unknown")

        monkeypatch.setattr(producer, "launch_detached_worklink", ambiguous)
    elif failure == "other_producer":
        def competing_popen(*_, **__):
            ownership.register_issue_waiter(tmp_path, 38)
            raise FileNotFoundError(errno.ENOENT, "executable missing")

        monkeypatch.setattr(producer.subprocess, "Popen", competing_popen)
    assert not producer._dispatch(
        item=producer.DispatchItem(38, "leaf"), home=tmp_path, repo=str(tmp_path),
        state_dir=tmp_path, run_bin=[str(tmp_path / "missing-executable")], active=0, leaf_cap=1, factory_cap=1,
    )
    assert ("38" in ownership.read_pr_ledger(tmp_path)["issues"]) == (failure != "unspawned")
    result = reserve(39)
    if failure == "unspawned":
        assert result.claimed and ownership.claim_lock_identity(claims, 39) is not None
    else:
        assert not result.claimed and result.reason == "worklink_admission_wait"
    assert "38" not in tracker.locks


@pytest.mark.parametrize("fail_restore", [False, True], ids=["admission-only", "restore-also-fails"])
def test_pr_remediation_shared_fifo_and_failed_claim_and_repair_commit(
    tmp_path, monkeypatch, shared_issue_claims, fail_restore,
):
    from mimir_cultivate.worklink import pr_ownership as ownership
    from mimir_cultivate.worklink.run_state import load_run_state

    tracker, claims, reserve, _, park = shared_issue_claims
    earlier = reserve(29).record
    park(earlier)
    later = reserve(18).record
    park(later, "ci_slot_wait")
    ownership.register_issue_waiter(tmp_path, 29)
    ownership.register_issue_waiter(tmp_path, 18)
    assert not autonomy.acquire_ordinary_ci_slot(tmp_path, claims, later, cap=1)
    assert autonomy.acquire_ordinary_ci_slot(tmp_path, claims, earlier, cap=1)
    assert claims.release_issue(29)

    original = ownership.ProtectedPRFiles.replace_json

    def fail_commit(*_):
        raise OSError("admission write failed")

    with monkeypatch.context() as patch:
        # Fail once at the repair charge, not at the invalid waiter cleanup.
        def fail_charge(files, name, state):
            if "18" not in state["remote_claims"]:
                fail_commit()
            original(files, name, state)

        patch.setattr(ownership.ProtectedPRFiles, "replace_json", fail_charge)
        with pytest.raises(OSError, match="admission write failed"):
            autonomy.acquire_ordinary_ci_slot(tmp_path, claims, later, cap=1)
    assert load_run_state(tmp_path, 18).phase == "ci_slot_wait"
    assert "18" not in ownership.read_pr_ledger(tmp_path)["issues"]
    assert autonomy.check_concurrency(tmp_path, claims=claims).active == 0
    now = int(time.time())
    clock = SimpleNamespace(time=lambda: now)
    monkeypatch.setattr(autonomy, "time", clock)
    monkeypatch.setattr(ownership, "time", clock)
    ownership.register_issue_waiter(tmp_path, 91)
    waiter = ownership.read_pr_ledger(tmp_path)["issues"]["91"]
    restored_waiter = {**waiter, "expires": waiter["expires"] + 1}
    journal = ownership.pr_control_directory(tmp_path)
    write_phases = []
    with monkeypatch.context() as patch:
        def fail_ledger(files, name, state):
            nonlocal now
            if name == ownership.LEDGER:
                if "91" not in state["issues"]:
                    assert not write_phases
                    receipt = files.read_json("claim-admission-91.json")
                    assert receipt["waiter"] == waiter
                    assert receipt["lock"] == ownership.claim_lock_identity(claims, 91) == {
                        "agent_id": "tracker", "claimed_at": str(tracker.generation),
                    }
                    assert claims.attempt_budget(tracker.comments[91]).charged == 1
                    write_phases.append("admission")
                    # Force a restore write even though the original waiter is
                    # still on disk after the failed admission commit.
                    now += 1
                    fail_commit()
                assert write_phases == ["admission"]
                assert state["issues"]["91"] == restored_waiter
                assert "91" not in tracker.locks
                write_phases.append("restore")
                if fail_restore:
                    raise OSError("waiter restore write failed")
            original(files, name, state)

        patch.setattr(ownership.ProtectedPRFiles, "replace_json", fail_ledger)
        if fail_restore:
            with pytest.raises(autonomy.ClaimAdmissionUncommitted, match="claim retained after protected admission failure"):
                reserve(91)
        else:
            result = reserve(91)
            assert not result.claimed and result.reason == "protected_admission_deferred"
    assert write_phases == ["admission", "restore"]
    assert "91" not in tracker.locks
    assert tracker.lifecycle[91] == {"worklink:ready"}
    assert claims.attempt_budget(tracker.comments[91]).charged == 0
    if fail_restore:
        assert ownership.read_pr_ledger(tmp_path)["issues"]["91"] == waiter
        assert (journal / "claim-admission-91.json").is_file()
        assert autonomy.reconcile_ordinary_admission(tmp_path, claims, 91) == "settled"
    assert ownership.read_pr_ledger(tmp_path)["issues"]["91"] == restored_waiter
    assert tracker.names().count("locks release 91") == 1
    assert not (journal / "claim-admission-91.json").exists()
    assert not (journal / "claim-intent-91.json").exists()
    assert reserve(91).record.attempt == 2
    assert claims.release_issue(91)

    with pytest.raises(ownership.PRControlError, match="lost its exact claim"):
        autonomy.acquire_ordinary_ci_slot(tmp_path, claims, replace(later, attempt=2), cap=1)
    assert not ownership.read_pr_ledger(tmp_path)["issues"]


@pytest.mark.parametrize("reply", ["transient-contention", "persistent-contention", "refusal"])
def test_ordinary_claim_contention_reply_has_no_effect(tmp_path, monkeypatch, shared_issue_claims, reply):
    from mimir_cultivate.worklink import pr_ownership as ownership

    tracker, _, _, _, _ = shared_issue_claims
    intent = ownership.pr_control_directory(tmp_path) / "claim-intent-91.json"
    sends = []
    contended = {"persistent-contention"}

    def runner(args):
        if args[1:3] == ["locks", "claim"]:
            sends.append(args[3])
            if reply == "refusal":
                return cp(1, stderr="lock store unavailable")
            if reply in contended or (reply == "transient-contention" and len(sends) == 1):
                return cp(128, stderr="fatal: Another git process seems to be running in this repository.")
        return tracker(args)

    stages = []
    replace_json = ownership.ProtectedPRFiles.replace_json

    def journal(files, name, payload):
        if name == intent.name:
            stages.append(payload["stage"])
        replace_json(files, name, payload)

    monkeypatch.setattr(ownership.ProtectedPRFiles, "replace_json", journal)
    claims = ChainlinkClaims(agent_id="controller", runner=runner, home_path=tmp_path,
                             contention_max_attempts=2, sleeper=lambda _: None)

    def reserve():
        return autonomy.claim_ordinary_issue(tmp_path, claims, 91, tracker.comments.get(91, []),
                                             labels=["worklink:ready"], issue_title="leaf", cap=1,
                                             before_claim=lambda: None)

    if reply == "refusal":
        # Any other failed reply proves nothing, so the tracker is re-observed
        # (D2). No reservation exists and the claim history is unchanged: the
        # send had no effect and ends as an ordinary failed claim, not a retry.
        result = reserve()
        assert len(sends) == 1 and stages == ["prepared", "sent", "prepared"]
        assert not result.claimed and result.reason == "lock store unavailable"
        assert not intent.exists() and not tracker.locks
        assert tracker.lifecycle.get(91, {"worklink:ready"}) == {"worklink:ready"}
        assert claims.attempt_budget(tracker.comments.get(91, [])).charged == 0
        return
    result = reserve()
    # A contention reply re-prepares the journal, so the bounded retry resends.
    assert len(sends) == 2 and stages[:4] == ["prepared", "sent", "prepared", "sent"]
    if reply == "persistent-contention":
        assert stages == ["prepared", "sent", "prepared", "sent", "prepared"]
        assert not result.claimed and result.reason == "claim_contention_deferred"
        assert not intent.exists() and not tracker.locks
        assert tracker.lifecycle.get(91, {"worklink:ready"}) == {"worklink:ready"}
        assert claims.attempt_budget(tracker.comments.get(91, [])).charged == 0
        contended.clear()
        result = reserve()
        assert len(sends) == 3
    assert result.claimed and result.record.attempt == 1
    assert ownership.claim_lock_identity(claims, 91) is not None
    assert tracker.lifecycle[91] == {"worklink:in-progress"}
    assert not intent.exists()
    assert claims.release_issue(91)


# Refused `locks claim` replies whose re-observed evidence proves no outcome.
_UNRESOLVED_CLAIM_SENDS = (
    "unreadable-locks", "unexpected-locks", "unreadable-comments", "unreadable-present", "new-claim-comment",
    "new-claim-comment-with-lock", "lock-before-send", "unobserved-before-send", "unidentified-holder",
    "unstamped-reservation",
)


def _claim_refusal_rig(tmp_path, monkeypatch, tracker, observed):
    """A tracker whose `locks claim` replies rc=1; ``observed`` shapes what it really did."""
    from mimir_cultivate.worklink import pr_ownership as ownership

    intent = ownership.pr_control_directory(tmp_path) / "claim-intent-91.json"
    if observed == "foreign":
        tracker.locks["91"] = {"issue_id": 91, "agent_id": "elsewhere", "claimed_at": "9"}
    elif observed == "lock-before-send":
        tracker.locks["91"] = {"issue_id": 91, "agent_id": "tracker", "claimed_at": "0"}
    rig = SimpleNamespace(intent=intent, sent=False, healthy=False, stages=[])

    def runner(args):
        tail = args[1:3]
        if tail == ["locks", "claim"]:
            rig.sent = True
            if observed in {"present", "unreadable-present", "new-claim-comment-with-lock", "unobserved-before-send"}:
                tracker(args)  # The reservation landed even though the reply refused.
            elif observed == "unidentified-holder":
                tracker.locks["91"] = {"issue_id": 91, "claimed_at": "1"}
            elif observed == "unstamped-reservation":
                tracker.locks["91"] = {"issue_id": 91, "agent_id": "tracker"}
            if observed.startswith("new-claim-comment"):
                elsewhere = ClaimRecord(91, 1, "elsewhere", datetime.now(UTC))
                tracker.comments.setdefault(91, []).append(elsewhere.to_comment())
            return cp(1, stderr="lock store unavailable")
        if not rig.healthy and tail == ["locks", "list"]:
            if observed == "unobserved-before-send" and intent.exists() and not rig.sent:
                return cp(1, stderr="lock table unavailable")  # Only the pre-send observation.
            if rig.sent and observed in {"unreadable-locks", "unreadable-present"}:
                return cp(1, stderr="lock table unavailable")
            if rig.sent and observed == "unexpected-locks":
                return cp(stdout=json.dumps({"locks": "corrupt"}))
        if not rig.healthy and rig.sent and observed == "unreadable-comments" and tail == ["issue", "show"]:
            return cp(1, stderr="issue store unavailable")
        return tracker(args)

    replace_json = ownership.ProtectedPRFiles.replace_json

    def journal(files, name, payload):
        if name == intent.name:
            rig.stages.append(dict(payload))
        replace_json(files, name, payload)

    monkeypatch.setattr(ownership.ProtectedPRFiles, "replace_json", journal)
    rig.claims = ChainlinkClaims(agent_id="controller", runner=runner, home_path=tmp_path)
    rig.reserve = lambda: autonomy.claim_ordinary_issue(
        tmp_path, rig.claims, 91, list(tracker.comments.get(91, [])), labels=["worklink:ready"],
        issue_title="leaf", cap=1, before_claim=lambda: None,
    )
    return rig


@pytest.mark.parametrize("observed", ["absent", "foreign", "present", *_UNRESOLVED_CLAIM_SENDS])
def test_ordinary_claim_refusal_reply_is_reobserved(tmp_path, monkeypatch, shared_issue_claims, observed):
    """D2: after a non-contention refusal, re-observed tracker evidence decides the send."""
    from mimir_cultivate.worklink.claims import claim_records_from_comments

    tracker, claims, _, _, _ = shared_issue_claims
    rig = _claim_refusal_rig(tmp_path, monkeypatch, tracker, observed)
    foreign = dict(tracker.locks)

    if observed in {"absent", "foreign"}:
        # Our claimant holds nothing and the claim history is unchanged: no
        # effect, so this ends as an ordinary failed claim with a settled journal.
        result = rig.reserve()
        assert not result.claimed and result.reason == "lock store unavailable"
        assert [s["stage"] for s in rig.stages] == ["prepared", "sent", "prepared"]
        assert rig.stages[1]["prior_lock"] == foreign.get("91")
        assert not rig.intent.exists()
        # Another claimant's reservation is evidence of absence, never ours to release.
        assert tracker.locks == foreign and "locks release 91" not in tracker.names()
        assert tracker.lifecycle.get(91, {"worklink:ready"}) == {"worklink:ready"}
        assert claims.attempt_budget(tracker.comments.get(91, [])).charged == 0
        return
    if observed == "present":
        # A reservation our claimant did not hold before the send: confirmed,
        # recorded exactly as an acknowledged reply would record it.
        result = rig.reserve()
        assert result.claimed and result.record.attempt == 1
        assert [s["stage"] for s in rig.stages][:3] == ["prepared", "sent", "reserved"]
        assert rig.stages[1]["prior_lock"] is None
        assert rig.stages[2]["lock"] == {"agent_id": "tracker", "claimed_at": tracker.locks["91"]["claimed_at"]}
        assert tracker.lifecycle[91] == {"worklink:in-progress"}
        assert claims.attempt_budget(tracker.comments[91]).charged == 1
        assert not rig.intent.exists()
        assert claims.release_issue(91)
        return
    locks = dict(tracker.locks)
    with pytest.raises(autonomy.ClaimAdmissionUncommitted) as refused:
        rig.reserve()
    # Unresolved evidence is never guessed: the send stays journaled, nothing is
    # written on the unproven reservation, and the refusal names the recovery.
    assert autonomy.admission_recovery_hint(refused.value) == "mimir worklink reconcile-admission 91"
    assert [s["stage"] for s in rig.stages] == ["prepared", "sent"]
    assert json.loads(rig.intent.read_text())["stage"] == "sent"
    assert tracker.lifecycle.get(91, {"worklink:ready"}) == {"worklink:ready"}
    assert not any(record.agent_id == "controller"
                   for record in claim_records_from_comments(tracker.comments.get(91, [])))
    assert "locks release 91" not in tracker.names()
    assert tracker.locks.keys() >= locks.keys()
    # Automatic replay keeps refusing rather than inferring an outcome.
    with pytest.raises(autonomy.ClaimSendUnresolved, match="run `mimir worklink reconcile-admission 91`"):
        autonomy.reconcile_ordinary_admission(tmp_path, claims, 91)
    assert json.loads(rig.intent.read_text())["stage"] == "sent"


@pytest.mark.parametrize("observed", _UNRESOLVED_CLAIM_SENDS)
def test_operator_reconcile_admission_reobserves_unresolved_claim(
    tmp_path, monkeypatch, shared_issue_claims, observed,
):
    from mimir_cultivate.worklink import pr_ownership as ownership

    tracker, claims, reserve, _, _ = shared_issue_claims
    rig = _claim_refusal_rig(tmp_path, monkeypatch, tracker, observed)
    with pytest.raises(autonomy.ClaimAdmissionUncommitted):
        rig.reserve()
    waiter = ownership.read_pr_ledger(tmp_path)["issues"]["91"]
    if observed.startswith("unreadable") or observed == "unexpected-locks":
        # Still unreadable: the operator command refuses and changes nothing.
        with pytest.raises(autonomy.ClaimSendUnresolved, match="tracker is unreadable"):
            autonomy.reconcile_ordinary_admission(tmp_path, rig.claims, 91, reobserve=True)
        assert json.loads(rig.intent.read_text())["stage"] == "sent"
    rig.healthy = True
    if observed in {"new-claim-comment", "new-claim-comment-with-lock", "unidentified-holder",
                    "unstamped-reservation", "lock-before-send", "unobserved-before-send"}:
        # Readable but partial or unattributable evidence still refuses.
        with pytest.raises(autonomy.ClaimSendUnresolved, match="reconcile-admission 91"):
            autonomy.reconcile_ordinary_admission(tmp_path, claims, 91, reobserve=True)
        assert json.loads(rig.intent.read_text())["stage"] == "sent"
        if observed not in {"lock-before-send", "unobserved-before-send"}:
            return
        # The operator returns our unattributable reservation; absence then settles.
        assert claims.release_issue(91)
    budget = claims.attempt_budget(tracker.comments.get(91, []))
    assert autonomy.reconcile_ordinary_admission(tmp_path, claims, 91, reobserve=True) == "settled"
    assert not rig.intent.exists() and not tracker.locks
    if observed == "unreadable-present":
        # The send did reserve: recovery rolls that exact reservation back.
        assert [s["stage"] for s in rig.stages][-1] == "reserved"
        assert tracker.names().count("locks release 91") == 1
    assert tracker.lifecycle.get(91, {"worklink:ready"}) == {"worklink:ready"}
    assert claims.attempt_budget(tracker.comments.get(91, [])) == budget
    assert ownership.read_pr_ledger(tmp_path)["issues"]["91"]["sequence"] == waiter["sequence"]
    assert autonomy.reconcile_ordinary_admission(tmp_path, claims, 91, reobserve=True) is None
    assert reserve(91).claimed


@pytest.mark.asyncio
async def test_unresolved_claim_refusal_names_operator_recovery(tmp_path, monkeypatch, capsys, shared_issue_claims):
    import argparse

    from mimir_cultivate import commands
    from mimir_cultivate.worklink import daemon_gate, pr_ownership as ownership
    from mimir_cultivate.worklink.run_state import run_state_path

    tracker, claims, _, _, _ = shared_issue_claims
    issue = 91
    (tmp_path / "worklink.yaml").write_text(
        "defaults:\n  max_concurrent: 1\n  allow_autonomous_local_subprocess: true\n",
    )
    ownership.register_issue_waiter(tmp_path, issue)
    monkeypatch.setattr(orchestrator.ChainlinkIssueReader, "read", lambda *_: orchestrator.IssueContext(
        issue, "Fix", "fixture", set(tracker.lifecycle.setdefault(issue, {"worklink:ready"})),
        comments=tuple(tracker.comments.get(issue, [])),
    ))
    monkeypatch.setattr(orchestrator, "validate_leaf", lambda _: None)
    monkeypatch.setattr(orchestrator, "_repo_remote_url", lambda *a, **kw: "https://github.com/acme/widget.git")
    monkeypatch.setattr(daemon_gate, "workload_refusal", lambda _: None)
    monkeypatch.setattr(daemon_gate, "prepare_daemon_health", lambda _: object())
    monkeypatch.setattr(orchestrator, "assert_base_repo_not_worker_writable", lambda *a, **kw: None)
    rig = SimpleNamespace(sent=False)

    def runner(args):
        if args[1:3] == ["locks", "claim"]:
            rig.sent = True
            return cp(1, stderr="lock store unavailable")
        if rig.sent and args[1:3] == ["locks", "list"]:
            return cp(1, stderr="lock table unavailable")
        return tracker(args)

    worker = orchestrator.WorklinkRunner(home=tmp_path, repo=tmp_path, agent_id=claims.agent_id, runner=runner)
    refused = await worker.run(issue, backend_name="opencode", autonomous=True)
    assert (refused.status, refused.reason) == ("refused", "protected_admission_recovery_required")
    assert refused.next == "mimir worklink reconcile-admission 91"
    repeated = await worker.run(issue, backend_name="opencode", autonomous=True)
    assert (repeated.reason, repeated.next) == (refused.reason, refused.next)
    assert run_state_path(tmp_path, issue).exists()

    parser = argparse.ArgumentParser()
    commands.add_argparse(parser.add_subparsers())
    args = parser.parse_args(["worklink", "reconcile-admission", str(issue), "--home", str(tmp_path)])
    monkeypatch.setattr(autonomy, "make_claims", lambda home: ChainlinkClaims(
        agent_id=claims.agent_id, runner=runner, home_path=home,
    ))
    assert commands.dispatch(args, parser) == 1
    assert "run `mimir worklink reconcile-admission 91`" in capsys.readouterr().err
    rig.sent = False  # The tracker reads again.
    assert commands.dispatch(args, parser) == 0
    assert "admission settled" in capsys.readouterr().out
    assert not run_state_path(tmp_path, issue).exists() and not tracker.locks
    assert tracker.lifecycle[issue] == {"worklink:ready"} and not tracker.comments.get(issue)
    assert commands.dispatch(args, parser) == 0
    assert "no retained admission" in capsys.readouterr().out


@pytest.mark.asyncio
@pytest.mark.parametrize("boundary", [
    "unsafe-base", "cancelled", "partial-rollback", "manual-receipt", "acquisition-receipt", "reply-lost",
    "fallback-retirement",
])
async def test_pr_remediation_runner_admission_retirement(tmp_path, monkeypatch, shared_issue_claims, boundary):
    import asyncio

    from mimir_cultivate.worklink import daemon_gate, pr_ownership as ownership
    from mimir_cultivate.worklink.run_state import run_state_path

    tracker, claims, _, _, _ = shared_issue_claims
    issue = 91
    (tmp_path / "worklink.yaml").write_text(
        "defaults:\n  max_concurrent: 1\n  allow_autonomous_local_subprocess: true\n",
    )
    manual = boundary == "manual-receipt"
    waiter = 19 if manual else issue
    ownership.register_issue_waiter(tmp_path, waiter)
    sequence = ownership.read_pr_ledger(tmp_path)["issues"][str(waiter)]["sequence"]
    if manual:
        assert ownership.admit_or_attach(
            tmp_path, "acme/widget", 7, head_repo="acme/widget", head_ref="refs/heads/other",
            delivery_id="full", order={"head_sha": "a" * 40}, expires=int(time.time()) + 300,
        ) == "queued"
        assert ownership.try_arm_pr(tmp_path, "acme/widget", 7, claims=claims, cap=1,
                                    controller_identity={"pid": 1})["slot"]
    monkeypatch.setattr(orchestrator.ChainlinkIssueReader, "read", lambda *_: orchestrator.IssueContext(
        issue, "Fix", "fixture", set(tracker.lifecycle.setdefault(issue, {"worklink:ready"})),
        comments=tuple(tracker.comments.get(issue, [])),
    ))
    monkeypatch.setattr(orchestrator, "validate_leaf", lambda _: None)
    monkeypatch.setattr(orchestrator, "_repo_remote_url", lambda *a, **kw: "https://github.com/acme/widget.git")
    monkeypatch.setattr(daemon_gate, "workload_refusal", lambda _: None)

    def health(_):
        if boundary == "cancelled":
            raise asyncio.CancelledError
        return object()

    def inspect_base(*a, **kw):
        if boundary == "unsafe-base":
            raise RuntimeError("unsafe base checkout")

    monkeypatch.setattr(daemon_gate, "prepare_daemon_health", health)
    monkeypatch.setattr(orchestrator, "assert_base_repo_not_worker_writable", inspect_base)
    worker = orchestrator.WorklinkRunner(home=tmp_path, repo=tmp_path, agent_id=claims.agent_id, runner=tracker)
    if boundary == "cancelled":
        with pytest.raises(asyncio.CancelledError):
            await worker.run(issue, autonomous=True, backend_name="opencode")
    elif boundary == "unsafe-base":
        result = await worker.run(issue, autonomous=True, backend_name="opencode")
        assert result.status == "refused" and result.reason == "unsafe base checkout"
    elif boundary == "reply-lost":
        def lose_reply(args):
            result = tracker(args)
            if args[1:3] == ["locks", "claim"]:
                raise OSError("reservation reply lost")
            return result

        refused = await replace(worker, runner=lose_reply).run(issue, backend_name="opencode", autonomous=True)
        repeated = await worker.run(issue, backend_name="opencode", autonomous=True)
        assert refused.reason == repeated.reason == "protected_admission_recovery_required"
        assert tracker.generation == 1 and tracker.locks[str(issue)]["claimed_at"] == "1"
        assert tracker.lifecycle[issue] == {"worklink:ready"} and not tracker.comments.get(issue)
        assert run_state_path(tmp_path, issue).exists()
        assert ownership.read_pr_ledger(tmp_path)["issues"][str(waiter)]["sequence"] == sequence
        return
    elif boundary in {"acquisition-receipt", "fallback-retirement"}:
        original_write = ownership.ProtectedPRFiles.replace_json
        original_remove = ownership.ProtectedPRFiles.remove_json
        intent = f"claim-intent-{issue}.json"
        receipt = f"claim-admission-{issue}.json"

        def interrupt_reservation_receipt(files, name, payload):
            if name == intent and payload["stage"] == "reserved":
                assert payload["lock"]["claimed_at"] == tracker.locks[str(issue)]["claimed_at"]
                assert tracker.lifecycle[issue] == {"worklink:ready"} and not tracker.comments.get(issue)
                raise OSError("first exact reservation receipt write failed")
            original_write(files, name, payload)

        def interrupt_between_deletions(files, name):
            original_remove(files, name)
            raise OSError("controller stopped after the first journal deletion")

        with monkeypatch.context() as patch:
            patch.setattr(ownership.ProtectedPRFiles, "replace_json", interrupt_reservation_receipt)
            if boundary == "fallback-retirement":
                patch.setattr(ownership.ProtectedPRFiles, "remove_json", interrupt_between_deletions)
            refused = await worker.run(issue, backend_name="opencode", autonomous=True)
        if boundary == "fallback-retirement":
            assert refused.reason == "protected_admission_recovery_required"
            assert not tracker.locks and tracker.lifecycle[issue] == {"worklink:ready"}
            assert claims.attempt_budget(tracker.comments.get(issue, [])).charged == 0
            assert not run_state_path(tmp_path, issue).exists()
            protected = ownership.pr_control_directory(tmp_path)
            assert not (protected / intent).exists()
            assert json.loads((protected / receipt).read_text())["lock"] == {"agent_id": "tracker", "claimed_at": "1"}
            refused = await worker.run(issue, backend_name="opencode", autonomous=True)
            assert not (protected / receipt).exists()
        assert refused.reason == "protected_admission_deferred"
        assert tracker.generation == 1 and not tracker.comments.get(issue)
        assert ownership.read_pr_ledger(tmp_path)["issues"][str(waiter)]["sequence"] == sequence
    else:
        original_write = ownership.ProtectedPRFiles.replace_json

        def fail_first_receipt(files, name, payload):
            if name == f"claim-admission-{issue}.json":
                assert tracker.lifecycle[issue] == {"worklink:in-progress"}
                assert claims.attempt_budget(tracker.comments[issue]).charged == 1
                raise OSError("first admission receipt write failed")
            original_write(files, name, payload)

        def lose_credit(args):
            if len(args) > 4 and args[1:3] == ["issue", "comment"] and args[-1].startswith("WORKLINK_SHUTDOWN_ABORT "):
                return cp(1, stderr="credit write interrupted")
            return tracker(args)

        with monkeypatch.context() as patch:
            patch.setattr(ownership.ProtectedPRFiles, "replace_json", fail_first_receipt)
            interrupted = replace(worker, runner=lose_credit)
            refused = await interrupted.run(issue, autonomous=not manual, backend_name="opencode")
            assert refused.status == "refused" and refused.reason == "protected_admission_recovery_required"
            repeated = await interrupted.run(issue, autonomous=not manual, backend_name="opencode")
            assert repeated.reason == refused.reason
            assert ownership.read_pr_ledger(tmp_path)["issues"][str(waiter)]["sequence"] == sequence
        assert run_state_path(tmp_path, issue).exists() and str(issue) in tracker.locks
        # The first failed rollback did not retire dispatch or budget state.
        assert tracker.lifecycle[issue] == {"worklink:in-progress"}
        assert claims.attempt_budget(tracker.comments[issue]).charged == 1
        from mimir_cultivate.worklink.claims import claim_records_from_comments

        [admitted] = claim_records_from_comments(tracker.comments[issue])
        assert (admitted.issue_id, admitted.agent_id, admitted.attempt) == (issue, claims.agent_id, 1)
        assert tracker.generation == 1 and tracker.locks[str(issue)]["claimed_at"] == "1"
        replay = await worker.run(issue, autonomous=not manual, backend_name="opencode")
        assert replay.reason == "protected_admission_deferred"
        assert claims.attempt_budget(tracker.comments[issue]).charged == 0
        assert claims.next_attempt(tracker.comments[issue]) == 2
        assert claim_records_from_comments(tracker.comments[issue]) == [admitted]
        assert tracker.generation == 1
        assert ownership.read_pr_ledger(tmp_path)["issues"][str(waiter)]["sequence"] == sequence
        assert not (ownership.pr_control_directory(tmp_path) / f"claim-intent-{issue}.json").exists()
    if boundary in {"unsafe-base", "cancelled"}:
        assert not any(call[1:3] == ["locks", "claim"] for call in tracker.calls)
        assert str(issue) not in ownership.read_pr_ledger(tmp_path)["issues"]
        assert sequence > 0
    assert tracker.lifecycle[issue] == {"worklink:ready"}
    assert not tracker.locks and not run_state_path(tmp_path, issue).exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("boundary", [
    "ledger-committed", "before-launch-pointer", "before-launch-mark", "after-launch-mark", "launch-mark-interrupted",
    "pre-send-refusal", "launch-reply-lost", "pre-launch-refused", "pre-launch-refused-unrecorded",
    "pre-launch-refused-finalize-error", "local-validation-refused", "inconclusive-worker-reply",
    "worker-receipt-unverified", "worker-receipt-clean", "worker-receipt-postwrite-clean", "worker-pointer-clean",
    "worker-journal-delete-clean", "worker-clean-lock-replaced", "before-worker-pointer", "between-journal-deletes",
    "after-handoff", "terminal-retirement",
])
async def test_pr_remediation_runner_admission_worker_handoff(tmp_path, monkeypatch, shared_issue_claims, boundary):
    from dataclasses import replace

    from mimir_cultivate.worklink import compute, daemon_gate, identities, pr_ownership as ownership, worker_client
    from mimir_cultivate.worklink.checkout import CheckoutLease
    from mimir_cultivate.worklink.claims import claim_records_from_comments
    from mimir_cultivate.worklink.run_state import load_run_state

    class ControllerStopped(BaseException):
        pass

    tracker, claims, _, _, _ = shared_issue_claims
    issue = 91
    key = str(issue)
    repo_url = "https://github.com/acme/widget.git"
    (tmp_path / "worklink.yaml").write_text(
        "defaults:\n  max_concurrent: 1\n  allow_autonomous_local_subprocess: true\n",
    )
    ownership.register_issue_waiter(tmp_path, issue)
    ownership.register_issue_waiter(tmp_path, issue + 1)
    sequence = ownership.read_pr_ledger(tmp_path)["issues"][key]["sequence"]
    monkeypatch.setattr(orchestrator.ChainlinkIssueReader, "read", lambda *_: orchestrator.IssueContext(
        issue, "Fix", "fixture", set(tracker.lifecycle.setdefault(issue, {"worklink:ready"})),
        comments=tuple(tracker.comments.get(issue, [])),
    ))
    monkeypatch.setattr(orchestrator, "validate_leaf", lambda _: None)
    monkeypatch.setattr(orchestrator, "_repo_remote_url", lambda *a, **kw: repo_url)
    monkeypatch.setattr(daemon_gate, "prepare_daemon_health", lambda _: object())
    monkeypatch.setattr(daemon_gate, "workload_refusal", lambda _: None)
    monkeypatch.setattr(orchestrator, "assert_base_repo_not_worker_writable", lambda *a, **kw: None)
    monkeypatch.setattr(orchestrator, "_cultivate_selected", lambda: False)
    monkeypatch.setattr(orchestrator, "_dirty_paths", lambda *a, **kw: ())
    monkeypatch.setattr(orchestrator, "_sweep_retained_attempts", lambda *a, **kw: None)
    monkeypatch.setattr(orchestrator, "_request_tracker_transition", lambda *a: None)
    checkout = tmp_path / "checkout"
    checkout.mkdir()

    def create_checkout(*_, attempt, **__):
        if boundary == "ledger-committed":
            assert key not in ownership.read_pr_ledger(tmp_path)["issues"]
            assert tracker.lifecycle[issue] == {"worklink:in-progress"}
            raise ControllerStopped
        return CheckoutLease(issue, attempt, tmp_path, checkout, f"issue/{issue}-a{attempt}", "main",
                             isolated_checkout=boundary != "terminal-retirement")

    monkeypatch.setattr(orchestrator, "_create_backend_checkout", create_checkout)
    monkeypatch.setattr(orchestrator.WorklinkRunner, "_preserve_unpublished_attempt", lambda *a: None)
    handle = LaunchHandle("opencode_daemon", "ses_test", opencode_session_id="ses_test", launch_generation="admission-91")
    launches = []
    retirement = []
    original_launch = compute.OpenCodeDaemonComputeBackend.launch
    if boundary in {"pre-send-refusal", "local-validation-refused", "inconclusive-worker-reply"}:
        # The initial controller health check passed, but the backend's own
        # health gate refuses before the worker can send session_create.
        health = iter([{"ok": True}, {"ok": False}])
        if boundary == "pre-send-refusal":
            monkeypatch.setattr(daemon_gate, "prepare_daemon_health", lambda _: next(health))
        elif boundary == "inconclusive-worker-reply":
            monkeypatch.setattr(daemon_gate, "prepare_daemon_health", lambda _: {
                "ok": True, "launch_generation": "admission-91",
            })
        monkeypatch.setattr(identities, "get_identities", lambda: SimpleNamespace(worklink_uid=123))
        monkeypatch.setattr(compute, "_heavy_lock_environment", lambda: {})

        async def worker_rpc(_, operation, payload):
            if boundary != "inconclusive-worker-reply":
                pytest.fail("pre-send refusal must not call the worker")
            if operation == "session_observe":
                assert payload == {"generation": "admission-91", "opencode_session_id": None}
                # The backend could not establish absence. Keep the recovery
                # fence even when the observation transport itself fails.
                return {"admission_state": "unverified"}
            assert operation == "session_create"
            # An inconclusive reply is not a typed proof that nothing ran.
            assert payload["generation"]
            raise RuntimeError("reply lost")

        monkeypatch.setattr(worker_client.WorkerClient, "_session_rpc", worker_rpc)

    async def launch(self, spec):
        launches.append(spec)
        if boundary == "pre-send-refusal":
            return await original_launch(self, spec)
        if boundary == "local-validation-refused":
            return await original_launch(self, replace(spec, backend_config={"pass_env": "invalid"}))
        if boundary == "inconclusive-worker-reply":
            # The transport path has its own recovery probe. Make that probe
            # inconclusive without waiting on a real executor.
            return await original_launch(self, spec)
        if boundary == "launch-reply-lost":
            # An unclassified launch failure is no proof that nothing started.
            # (A typed ComputeLaunchError is a pre-launch refusal: an ordinary
            # failed attempt, covered by the pre-launch-refused boundaries.)
            raise OSError("reply lost")
        if boundary.startswith("pre-launch-refused"):
            raise compute.ComputeLaunchError("OpenCode daemon session admission unavailable")
        return handle

    async def wait(*_):
        if boundary != "after-handoff":
            pytest.fail("worker should not be awaited before durable handoff")
        raise ControllerStopped

    async def cancel(_, worker):
        retirement.append(("cancel", worker))

    async def cleanup(_, worker):
        retirement.append(("cleanup", worker))
        if boundary in {"worker-receipt-unverified", "before-worker-pointer", "between-journal-deletes"}:
            raise compute.ComputeCleanupError(worker)
        if boundary == "worker-clean-lock-replaced":
            tracker.locks[key]["claimed_at"] = "replacement"

    monkeypatch.setattr(compute.OpenCodeDaemonComputeBackend, "launch", launch)
    monkeypatch.setattr(compute.OpenCodeDaemonComputeBackend, "wait", wait)
    monkeypatch.setattr(compute.OpenCodeDaemonComputeBackend, "cancel", cancel)
    monkeypatch.setattr(compute.OpenCodeDaemonComputeBackend, "cleanup", cleanup)
    protected = ownership.pr_control_directory(tmp_path)
    receipt = protected / f"claim-admission-{issue}.json"
    intent = protected / f"claim-intent-{issue}.json"
    replace_json = ownership.ProtectedPRFiles.replace_json
    remove_json = ownership.ProtectedPRFiles.remove_json
    atomic_write = autonomy.atomic_write_json

    def write_journal(files, name, payload):
        marking_launch = name == receipt.name and payload["stage"] == "launching"
        recording_worker = name == receipt.name and payload["stage"] == "worker"
        if marking_launch and boundary == "before-launch-mark":
            raise ControllerStopped
        if (boundary == "pre-launch-refused-unrecorded" and launches and name == receipt.name
                and payload["stage"] == "reserved"):
            raise OSError("no-launch proof not recorded")
        if recording_worker and boundary in {"worker-receipt-clean", "worker-receipt-unverified", "worker-clean-lock-replaced"}:
            raise OSError("worker acknowledged, exact receipt not yet written")
        replace_json(files, name, payload)
        if marking_launch and boundary == "after-launch-mark":
            assert payload["lock"]["claimed_at"] == tracker.locks[key]["claimed_at"] == "1"
            raise OSError("launch marker committed but the write reported failure")
        if marking_launch and boundary == "launch-mark-interrupted":
            raise ControllerStopped
        if recording_worker and boundary == "worker-receipt-postwrite-clean":
            raise OSError("exact receipt committed but the write reported failure")

    def write_pointer(path, payload):
        if payload["phase"] == "claiming" and payload["checkout"] and boundary == "before-launch-pointer":
            raise ControllerStopped
        if payload["phase"] == "spawned" and boundary == "before-worker-pointer":
            raise OSError("protected worker recorded, ordinary pointer not yet written")
        atomic_write(path, payload)
        if payload["phase"] == "spawned" and boundary == "worker-pointer-clean":
            raise OSError("ordinary worker pointer committed but the write reported failure")

    def remove_journal(files, name):
        worker_receipt = (
            name == receipt.name and boundary == "worker-journal-delete-clean"
            and files.read_json(name)["stage"] == "worker"
        )
        if name == receipt.name and boundary in {"between-journal-deletes", "terminal-retirement"}:
            assert not intent.exists()
            if boundary == "terminal-retirement":
                assert not tracker.locks and load_run_state(tmp_path, issue) is None
            else:
                assert load_run_state(tmp_path, issue).opencode_session_id == handle.identifier
            raise OSError("stopped before deleting the handoff receipt")
        remove_json(files, name)
        if worker_receipt:
            raise OSError("handoff receipt unlinked but the directory sync failed")

    worker = orchestrator.WorklinkRunner(home=tmp_path, repo=tmp_path, agent_id=claims.agent_id, runner=tracker)
    interrupted = {
        "ledger-committed", "before-launch-pointer", "before-launch-mark", "launch-mark-interrupted", "after-handoff",
    }
    cleanup_verified = {
        "worker-receipt-clean", "worker-receipt-postwrite-clean", "worker-pointer-clean", "worker-journal-delete-clean",
    }
    terminal = boundary in cleanup_verified or boundary in {
        "pre-send-refusal", "local-validation-refused", "pre-launch-refused", "pre-launch-refused-finalize-error",
    }
    if boundary == "pre-launch-refused-finalize-error":
        from mimir_cultivate.worklink.backends.opencode import OpenCodeBackend

        async def interpret_fails(*_):
            # A failure after the refusal was settled is an ordinary failure.
            raise RuntimeError("interpretation failed")

        monkeypatch.setattr(OpenCodeBackend, "interpret", interpret_fails)
    with monkeypatch.context() as patch:
        patch.setattr(ownership.ProtectedPRFiles, "replace_json", write_journal)
        patch.setattr(ownership.ProtectedPRFiles, "remove_json", remove_journal)
        patch.setattr(autonomy, "atomic_write_json", write_pointer)
        if boundary in interrupted:
            with pytest.raises(ControllerStopped):
                await worker.run(issue, autonomous=True, backend_name="opencode")
        elif boundary == "terminal-retirement":
            assert (await worker.run(issue, autonomous=False, backend_name="opencode")).status == "blocked"
        elif boundary == "after-launch-mark":
            deferred = await worker.run(issue, autonomous=True, backend_name="opencode")
            assert deferred.status == "refused" and deferred.reason == "protected_admission_deferred"
        elif terminal:
            result = await worker.run(issue, autonomous=True, backend_name="opencode")
            assert result.status == "failed" and result.attempt == 1
        elif boundary == "inconclusive-worker-reply":
            await worker.run(issue, autonomous=True, backend_name="opencode")
        else:
            refused = await worker.run(issue, autonomous=True, backend_name="opencode")
            assert refused.status == "refused" and refused.reason == "protected_admission_recovery_required"
    [admitted] = claim_records_from_comments(tracker.comments[issue])
    assert admitted.agent_id == claims.agent_id and admitted.attempt == 1
    if boundary == "after-launch-mark":
        assert not launches and tracker.generation == 1
        assert not tracker.locks and tracker.lifecycle[issue] == {"worklink:ready"}
        assert claims.attempt_budget(tracker.comments[issue]).charged == 0
        assert load_run_state(tmp_path, issue) is None
        assert not receipt.exists() and not intent.exists()
        ledger = ownership.read_pr_ledger(tmp_path)
        assert ledger["issues"][key]["sequence"] == sequence
        assert ownership.next_ready_owner(ledger) == ("issue", key)
        assert not retirement
        return
    if terminal:
        assert not tracker.locks and tracker.lifecycle[issue] == {"worklink:blocked"}
        assert claims.attempt_budget(tracker.comments[issue]).charged == 1
        assert load_run_state(tmp_path, issue) is None
        assert not receipt.exists() and not intent.exists()
        ledger = ownership.read_pr_ledger(tmp_path)
        assert key not in ledger["issues"]
        assert ownership.next_ready_owner(ledger) == ("issue", str(issue + 1))
        assert retirement == ([("cancel", handle), ("cleanup", handle)] if boundary in cleanup_verified else [])
        repeated = await worker.run(issue, autonomous=True, backend_name="opencode")
        assert repeated.status == "refused"
        assert len(launches) == tracker.generation == 1
        return
    if boundary == "inconclusive-worker-reply":
        state = load_run_state(tmp_path, issue)
        assert state.launch_generation == "admission-91"
        assert tracker.locks[key]["claimed_at"] == "1"
        assert (await worker.run(issue, autonomous=True, backend_name="opencode")).status == "refused"
        assert len(launches) == tracker.generation == 1
        return
    assert tracker.lifecycle[issue] == {"worklink:in-progress"}
    assert claims.attempt_budget(tracker.comments[issue]).charged == 1
    if boundary == "terminal-retirement":
        assert json.loads(receipt.read_text())["stage"] == "retiring"
        assert (await worker.reattach(issue)).reason == "protected_admission_deferred"
        assert not receipt.exists() and not tracker.locks and not launches
        assert load_run_state(tmp_path, issue) is None
        assert claims.attempt_budget(tracker.comments[issue]).charged == 1
        return
    expected_lock = "replacement" if boundary == "worker-clean-lock-replaced" else "1"
    assert tracker.locks[key]["claimed_at"] == expected_lock
    assert key not in ownership.read_pr_ledger(tmp_path)["issues"]
    expected_launches = int(boundary in {
        "launch-reply-lost", "pre-launch-refused-unrecorded", "worker-receipt-unverified", "worker-clean-lock-replaced",
        "before-worker-pointer", "between-journal-deletes", "after-handoff",
    })
    assert len(launches) == expected_launches
    unlaunched = boundary in {"ledger-committed", "before-launch-pointer", "before-launch-mark"}
    if unlaunched:
        assert json.loads(receipt.read_text())["stage"] == "reserved"
        state = load_run_state(tmp_path, issue)
        assert state.phase == "claiming"
        assert state.checkout == (str(checkout) if boundary == "before-launch-mark" else "")
        retry = await worker.run(issue, autonomous=True, backend_name="opencode")
        assert retry.reason == "protected_admission_deferred"
        assert not receipt.exists() and not intent.exists()
        assert not tracker.locks and tracker.lifecycle[issue] == {"worklink:ready"}
        assert not load_run_state(tmp_path, issue)
        assert claims.attempt_budget(tracker.comments[issue]).charged == 0
        assert ownership.read_pr_ledger(tmp_path)["issues"][key]["sequence"] == sequence
    elif boundary in {
        "launch-mark-interrupted", "launch-reply-lost", "pre-launch-refused-unrecorded", "worker-receipt-unverified",
        "worker-clean-lock-replaced",
    }:
        assert json.loads(receipt.read_text())["stage"] == "launching"
        assert (await worker.run(issue, autonomous=True, backend_name="opencode")).reason == "protected_admission_recovery_required"
        assert (await worker.reattach(issue)).reason == "protected_admission_recovery_required"
        state = load_run_state(tmp_path, issue)
        assert state.phase == "claiming" and state.checkout == str(checkout)
        if boundary == "launch-reply-lost":
            monkeypatch.setattr(claims, "clock", lambda: admitted.claimed_at + timedelta(days=1))
            tracker.lifecycle[issue] = {"worklink:ready"}  # Exercise the release-only TTL path too.
            assert not autonomy.reap_stale_claims_for_home(tmp_path, claims=claims).reaped
            assert not any(call[1:3] == ["locks", "steal"] for call in tracker.calls)
            tracker.lifecycle[issue] = {"worklink:in-progress"}
    else:
        if boundary != "after-handoff":
            captured = json.loads(receipt.read_text())
            assert captured["stage"] == "worker"
            tracker.locks[key]["claimed_at"] = "replacement"
            assert (await worker.reattach(issue)).reason == "protected_admission_recovery_required"
            assert receipt.exists() and tracker.locks[key]["claimed_at"] == "replacement"
            tracker.locks[key]["claimed_at"] = "1"
            if boundary == "before-worker-pointer":
                assert (await worker.run(issue, autonomous=True, backend_name="opencode")).reason == "retained worker requires reattach"

        async def observe_reattached(*_, **__):
            state = load_run_state(tmp_path, issue)
            assert state.opencode_session_id == handle.identifier and state.launch_generation == handle.launch_generation
            return orchestrator.WorklinkRunResult(issue, 1, "observed")

        monkeypatch.setattr(orchestrator.WorklinkRunner, "_reattach_under_issue_lock", observe_reattached)
        assert (await worker.reattach(issue)).status == "observed"
        assert not receipt.exists() and not intent.exists()
    if not unlaunched:
        assert tracker.lifecycle[issue] == {"worklink:in-progress"} and tracker.locks[key]["claimed_at"] == expected_lock
        assert claims.attempt_budget(tracker.comments[issue]).charged == 1
    assert len(launches) == expected_launches and tracker.generation == 1
    assert claim_records_from_comments(tracker.comments[issue]) == [admitted]
    assert retirement == ([("cancel", handle), ("cleanup", handle)] if boundary in {
        "worker-receipt-unverified", "worker-clean-lock-replaced", "before-worker-pointer",
        "between-journal-deletes", "after-handoff",
    } else [])


def test_configured_attempt_budget_reaches_every_blocking_boundary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "worklink.yaml").write_text(
        "defaults:\n  max_claim_attempts: 4\n",
        encoding="utf-8",
    )
    fake = FakeChainlink(in_progress=[62, 63], active_locks=[62, 63])
    monkeypatch.setattr(autonomy, "_home_runner", lambda home: fake)
    monkeypatch.setattr(autonomy, "log_event_sync", lambda *args, **kwargs: None)
    claims = autonomy.make_claims(tmp_path)
    now = datetime.now(UTC)

    def history(issue_id: int, count: int) -> list[str]:
        return [
            ClaimRecord(issue_id, attempt, "old", now - timedelta(days=attempt)).to_comment()
            for attempt in range(1, count + 1)
        ]

    # Claim acquisition admits work below the configured budget and blocks at it.
    assert claims.claim_issue(60, history(60, 3)).claimed is True
    exhausted = claims.claim_issue(61, history(61, 4))
    assert exhausted.attempts_exhausted is True

    # The TTL reaper applies that same boundary to stale attempts.
    claims.reap_stale_claims(
        [
            ClaimRecord(62, 3, "stale", now - timedelta(hours=3)),
            ClaimRecord(63, 4, "stale", now - timedelta(hours=3)),
        ],
        ttl=timedelta(hours=2),
    )

    # The attempts-exhausted transition also blocks at, but not below, the budget.
    claims.transition_issue(64, status="failed", review_ready=False, attempt=3)
    claims.transition_issue(65, status="failed", review_ready=False, attempt=4)

    labels = {
        (int(call[3]), call[4])
        for call in fake.calls
        if call[1:3] == ["issue", "label"]
    }
    assert claims.max_attempts == 4
    assert (61, "worklink:blocked") in labels
    assert (62, "worklink:ready") in labels
    assert (63, "worklink:blocked") in labels
    assert (64, "worklink:ready") in labels
    assert (65, "worklink:blocked") in labels


def test_production_claim_constructors_pass_configured_attempt_budget() -> None:
    missing: list[str] = []
    construction_sites = 0
    for module in (autonomy, orchestrator):
        tree = ast.parse(Path(module.__file__).read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Name):
                continue
            if node.func.id != "ChainlinkClaims":
                continue
            construction_sites += 1
            if not any(keyword.arg == "max_attempts" for keyword in node.keywords):
                missing.append(f"{Path(module.__file__).name}:{node.lineno}")

    assert construction_sites > 0
    assert missing == []


def test_shutdown_release_timeout_is_fail_soft(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(
        autonomy.subprocess,
        "run",
        lambda args, **kwargs: (_ for _ in ()).throw(subprocess.TimeoutExpired(args, 0.01)),
    )

    with caplog.at_level("WARNING", logger="mimir_cultivate.worklink.claims"):
        released, failed = autonomy.release_claims_for_graceful_shutdown(
            tmp_path,
            agent_id="mimir-worklink:process-a",
            timeout_s=0.01,
        )

    assert released == []
    assert failed[0].issue_id is None
    assert "shutdown claim discovery failed" in caplog.text


@pytest.mark.parametrize("owner", [None, "cultivate-worklink:process-a"])
def test_worklink_runner_uses_process_scoped_agent_id(tmp_path, monkeypatch, owner) -> None:
    from mimir_cultivate.worklink.orchestrator import WorklinkRunner

    monkeypatch.delenv("MIMIR_WORKLINK_AGENT_ID", raising=False)
    agent = tmp_path / ".chainlink/agent.json"
    agent.parent.mkdir()
    agent.write_text(
        '{"agent_id": "cultivate-worklink", "machine_id": "test-machine", "description": ""}'
    )
    if owner is None:
        monkeypatch.delenv("MIMIR_WORKLINK_CLAIM_OWNER", raising=False)
    else:
        monkeypatch.setenv("MIMIR_WORKLINK_CLAIM_OWNER", owner)
    runner = WorklinkRunner(home=tmp_path, repo=tmp_path)
    assert runner.agent_id == (owner or "cultivate-worklink")


def test_issue_ids_with_label_tolerates_bad_json() -> None:
    # Best-effort DISCOVERY path: a garbled list just means "nothing this cycle".
    claims = ChainlinkClaims(agent_id="t", runner=lambda a: cp(stdout="not json"))
    assert claims.issue_ids_with_label("worklink:ready") == []


def test_active_worklink_lock_count_raises_on_locks_failure() -> None:
    # STRICT cap path: a failed query must NOT read as "0 active" (fail closed).
    claims = ChainlinkClaims(agent_id="t", runner=lambda a: cp(returncode=1, stderr="boom"))
    with pytest.raises(RuntimeError):
        claims.active_worklink_lock_count()


def test_active_worklink_lock_count_raises_on_bad_json() -> None:
    claims = ChainlinkClaims(agent_id="t", runner=lambda a: cp(stdout="not json"))
    with pytest.raises(RuntimeError):
        claims.active_worklink_lock_count()


# ── claims.py: TTL reaper recovery ──────────────────────────────────


def test_reap_home_reads_content_keyed_comment_dicts() -> None:
    comment = {"content": _claim_comment(49, attempt=1, age=timedelta(hours=3))}
    fake = FakeChainlink(in_progress=[49], comments={49: [comment]})  # type: ignore[list-item]
    claims = ChainlinkClaims(agent_id="t", runner=fake)
    reaped = claims.reap_home(ttl=timedelta(hours=2))
    assert [r.issue_id for r in reaped.reaped] == [49]


def test_reap_home_skips_stale_claim_when_leaf_vs_factory_is_unknown() -> None:
    comment = _claim_comment(1416, attempt=1, age=timedelta(hours=3))
    fake = FakeChainlink(in_progress=[1416], comments={1416: [comment]})

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        result = fake(args)
        if list(args)[1:3] == ["issue", "show"]:
            payload = json.loads(result.stdout)
            payload.pop("labels")
            return cp(stdout=json.dumps(payload))
        return result

    reaped = ChainlinkClaims(agent_id="t", runner=runner).reap_home(
        ttl=timedelta(hours=2)
    )

    # The leaf TTL is intentionally shorter than the factory runtime. Without
    # labels the reaper cannot prove this is a leaf, so it must fail closed and
    # expose why the issue was skipped instead of silently stalling the sweep.
    assert reaped.reaped == []
    assert reaped.skipped == {"epic_label_unavailable": 1}
    assert not any(call[1:3] == ["locks", "steal"] for call in fake.calls)


@pytest.mark.parametrize(
    "unavailable_result",
    [
        cp(returncode=1, stderr="tracker unavailable"),
        cp(stdout="not json"),
        cp(stdout=json.dumps({"comments": []})),
    ],
)
def test_reap_home_reports_each_unreadable_epic_label_shape(
    unavailable_result: subprocess.CompletedProcess[str],
) -> None:
    comment = _claim_comment(1417, attempt=1, age=timedelta(hours=3))
    fake = FakeChainlink(in_progress=[1417], comments={1417: [comment]})

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if list(args)[1:3] == ["issue", "show"]:
            return unavailable_result
        return fake(args)

    reaped = ChainlinkClaims(agent_id="t", runner=runner).reap_home(
        ttl=timedelta(hours=2)
    )

    assert reaped.reaped == []
    assert reaped.skipped == {"epic_label_unavailable": 1}


def test_reap_home_does_not_reap_a_heartbeating_claim_made_after_a_reset() -> None:
    """A reset restarts attempt numbering, so attempt order is not history order.

    Reproduces #1019 on 2026-07-28: three attempts were consumed by the
    dangling-alternates fault, a ``WORKLINK_CLAIM_RESET`` forgave them, and the
    fresh claim came back as attempt 1. The reaper picked the pre-reset attempt 3
    because it compared attempt numbers before timestamps, then judged staleness
    from that dead record's 17-hour-old ``claimed_at`` and released a claim whose
    last heartbeat was 56 seconds old.
    """
    comments = [
        _claim_comment(1019, attempt=1, age=timedelta(hours=18)),
        _claim_comment(1019, attempt=2, age=timedelta(hours=17, minutes=50)),
        _claim_comment(1019, attempt=3, age=timedelta(hours=17, minutes=30)),
        CLAIM_RESET_PREFIX + json.dumps({"reason": "alternates fault, not this leaf"}),
        _claim_comment(
            1019, attempt=1, age=timedelta(minutes=10),
            heartbeat_age=timedelta(seconds=56),
        ),
    ]
    fake = FakeChainlink(in_progress=[1019], comments={1019: comments})
    claims = ChainlinkClaims(agent_id="t", runner=fake)

    assert claims.reap_home(ttl=timedelta(hours=2)).reaped == []


def test_reap_home_still_reaps_a_genuinely_stale_post_reset_claim() -> None:
    """The generation ordering must not make post-reset claims unreapable."""
    comments = [
        _claim_comment(1019, attempt=3, age=timedelta(hours=17, minutes=30)),
        CLAIM_RESET_PREFIX + json.dumps({"reason": "infrastructure fault"}),
        _claim_comment(
            1019, attempt=1, age=timedelta(hours=6),
            heartbeat_age=timedelta(hours=5),
        ),
    ]
    fake = FakeChainlink(in_progress=[1019], comments={1019: comments})
    claims = ChainlinkClaims(agent_id="t", runner=fake)

    reaped = claims.reap_home(ttl=timedelta(hours=2))

    assert [(r.issue_id, r.attempt, r.generation) for r in reaped.reaped] == [(1019, 1, 1)]


def test_reap_home_fail_soft_when_in_progress_list_errors() -> None:
    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if list(args)[1:3] in (["issue", "list"], ["locks", "list"]):
            return cp(returncode=1, stderr="list failed")
        raise AssertionError(f"unexpected call after discovery failure: {args}")

    claims = ChainlinkClaims(agent_id="t", runner=runner)
    result = claims.reap_home(ttl=timedelta(hours=2))
    assert result.reaped == []
    assert result.skipped == {
        "issue_discovery_failed": 1,
        "lock_discovery_failed": 1,
    }


def test_reap_home_recovers_stale_claim_to_ready() -> None:
    fake = FakeChainlink(
        in_progress=[50],
        comments={50: [_claim_comment(50, attempt=1, age=timedelta(hours=3))]},
    )
    claims = ChainlinkClaims(agent_id="t", runner=fake, max_attempts=3)
    reaped = claims.reap_home(ttl=timedelta(hours=2))
    assert [r.issue_id for r in reaped.reaped] == [50]
    names = fake.names()
    assert "locks steal 50" in names
    assert "locks release 50" in names
    assert "issue label 50" in names  # relabelled
    # back to ready (retries remain), not blocked
    assert any(c[1:] == ["issue", "label", "50", "worklink:ready"] for c in fake.calls)
    assert not any(c[1:] == ["issue", "label", "50", "worklink:blocked"] for c in fake.calls)


def test_reap_home_blocks_when_attempts_exhausted() -> None:
    fake = FakeChainlink(
        in_progress=[51],
        comments={51: [_claim_comment(51, attempt=3, age=timedelta(hours=3))]},
    )
    claims = ChainlinkClaims(agent_id="t", runner=fake, max_attempts=3)
    reaped = claims.reap_home(ttl=timedelta(hours=2))
    assert [r.issue_id for r in reaped.reaped] == [51]
    assert any(c[1:] == ["issue", "label", "51", "worklink:blocked"] for c in fake.calls)


def test_reap_home_skips_when_lock_was_already_released() -> None:
    fake = FakeChainlink(
        in_progress=[54],
        active_locks=[],
        comments={54: [_claim_comment(54, attempt=1, age=timedelta(hours=3))]},
    )
    claims = ChainlinkClaims(agent_id="t", runner=fake)
    assert claims.reap_home(ttl=timedelta(hours=2)).reaped == []
    assert "locks steal 54" not in fake.names()


def test_reap_home_skips_when_issue_already_transitioned() -> None:
    fake = FakeChainlink(
        in_progress=[],
        active_locks=[56],
        comments={56: [_claim_comment(56, attempt=1, age=timedelta(hours=3))]},
    )
    claims = ChainlinkClaims(agent_id="t", runner=fake)
    assert claims.reap_stale_claims(
        [ClaimRecord(56, 1, "mimir-worklink", datetime.now(UTC) - timedelta(hours=3))],
        ttl=timedelta(hours=2),
    ).reaped == []
    assert not any(c[1:] == ["issue", "label", "56", "worklink:ready"] for c in fake.calls)


def test_reap_home_releases_stale_lock_after_issue_transition() -> None:
    fake = FakeChainlink(
        in_progress=[],
        active_locks=[56],
        comments={56: [_claim_comment(56, attempt=1, age=timedelta(hours=3))]},
    )
    claims = ChainlinkClaims(agent_id="t", runner=fake)

    claims.reap_home(ttl=timedelta(hours=2))

    assert "locks steal 56" in fake.names()
    assert "locks release 56" in fake.names()
    assert not any(c[1:] == ["issue", "label", "56", "worklink:ready"] for c in fake.calls)


def test_reap_home_does_not_steal_fresh_lock_after_label_transition() -> None:
    fake = FakeChainlink(
        in_progress=[],
        active_locks=[59],
        comments={59: [_claim_comment(59, attempt=1, age=timedelta(minutes=5))]},
    )
    claims = ChainlinkClaims(agent_id="t", runner=fake)

    assert claims.reap_home(ttl=timedelta(hours=2)).reaped == []
    assert "locks steal 59" not in fake.names()


@pytest.mark.parametrize("attempt", [1, 3])
@pytest.mark.parametrize("change_after_steal", [False, True])
@pytest.mark.parametrize("entrypoint", ["home", "direct"])
def test_reap_home_releases_stale_review_epic_without_relabelling(attempt, change_after_steal, entrypoint):
    stale = ClaimRecord(1631, attempt, "old", datetime.now(UTC) - timedelta(hours=3))
    fake = FakeChainlink(
        active_locks=[1631], epic_ids={1631}, review_ids={1631},
        comments={1631: [stale.to_comment()]},
    )

    def runner(args):
        result = fake(args)
        if list(args)[1:3] == ["locks", "steal"] and change_after_steal:
            fake.in_progress = [1631]
            fake.review_ids.clear()
            fake.epic_ids.clear()
        return result

    claims = ChainlinkClaims(agent_id="t", runner=runner)
    result = (
        claims.reap_home(ttl=timedelta(hours=2))
        if entrypoint == "home"
        else claims.reap_stale_claims([stale], ttl=timedelta(hours=2))
    )

    assert "locks steal 1631" in fake.names()
    assert "locks release 1631" in fake.names()
    assert result.reaped == []  # Release-only is not a ready/blocked recovery.
    assert not any(c[1] == "issue" and c[2] in {"label", "unlabel", "comment"} for c in fake.calls)


@pytest.mark.parametrize("scenario", ["fresh", "heartbeat", "latest", "live", "contradictory"])
def test_reap_home_protects_noneligible_epic_claims(scenario):
    history = [_claim_comment(1631, attempt=1, age=timedelta(hours=3))]
    if scenario == "fresh":
        history = [_claim_comment(1631, attempt=1, age=timedelta(minutes=5))]
    elif scenario == "heartbeat":
        history = [_claim_comment(
            1631, attempt=1, age=timedelta(hours=3), heartbeat_age=timedelta(minutes=5),
        )]
    elif scenario == "latest":
        history.append(_claim_comment(1631, attempt=2, age=timedelta(minutes=5)))
    fake = FakeChainlink(
        active_locks=[1631], epic_ids={1631}, comments={1631: history},
        review_ids=set() if scenario == "live" else {1631},
        in_progress=[1631] if scenario in {"live", "contradictory"} else [],
    )

    assert ChainlinkClaims(agent_id="t", runner=fake).reap_home(ttl=timedelta(hours=2)).reaped == []
    assert not any(c[1] == "locks" and c[2] in {"steal", "release"} for c in fake.calls)


@pytest.mark.parametrize("scenario", [
    "live", "contradictory", "no_review", "unreadable", "missing_labels",
    "invalid_labels", "heartbeat", "new_claim",
])
def test_reap_home_rechecks_review_epic_before_forceful_steal(scenario):
    now = datetime.now(UTC)
    stale = ClaimRecord(1631, 1, "old", now - timedelta(hours=3))
    fake = FakeChainlink(
        active_locks=[1631], epic_ids={1631}, review_ids={1631},
        comments={1631: [stale.to_comment()]},
    )
    rechecking = False

    def runner(args):
        nonlocal rechecking
        result = fake(args)
        # The second lock query is the held-lock guard, after discovery.
        if list(args)[1:3] == ["locks", "list"] and fake.names().count("locks list --json") == 2:
            rechecking = True
        if rechecking and list(args)[1:3] == ["issue", "show"]:
            payload = json.loads(result.stdout)
            if scenario == "unreadable":
                return cp(returncode=1)
            if scenario == "missing_labels":
                payload.pop("labels")
            elif scenario == "invalid_labels":
                payload["labels"] = "worklink:review"
            elif scenario in {"live", "contradictory", "no_review"}:
                payload["labels"] = ["worklink:epic"]
                if scenario != "no_review":
                    payload["labels"].append("worklink:in-progress")
                if scenario == "contradictory":
                    payload["labels"].append("worklink:review")
            elif scenario in {"heartbeat", "new_claim"}:
                updated = (
                    replace(stale, heartbeat_at=now - timedelta(minutes=1))
                    if scenario == "heartbeat"
                    else ClaimRecord(1631, 2, "new", now - timedelta(minutes=5))
                )
                payload["comments"].append(updated.to_comment())
            return cp(stdout=json.dumps(payload))
        return result

    result = ChainlinkClaims(agent_id="t", runner=runner).reap_home(ttl=timedelta(hours=2))

    assert rechecking
    assert result.reaped == []
    assert result.skipped
    assert not any(c[1] == "locks" and c[2] in {"steal", "release"} for c in fake.calls)


@pytest.mark.parametrize("labels", [
    ["worklink:epic"],
    ["worklink:epic", "worklink:review", "worklink:in-progress"],
], ids=["no_review", "in_progress"])
def test_reap_home_discovery_excludes_epic_before_labels_change(labels):
    fake = FakeChainlink(
        active_locks=[1631], epic_ids={1631}, review_ids={1631},
        comments={1631: [_claim_comment(1631, attempt=1, age=timedelta(hours=3))]},
    )
    shows = 0

    def runner(args):
        nonlocal shows
        result = fake(args)
        if list(args)[1:3] == ["issue", "show"]:
            shows += 1
            if shows == 1:
                payload = json.loads(result.stdout)
                payload["labels"] = labels
                return cp(stdout=json.dumps(payload))
        return result

    result = ChainlinkClaims(agent_id="t", runner=runner).reap_home(ttl=timedelta(hours=2))

    assert result.examined == 0
    assert shows == 1
    assert not any(c[1] == "locks" and c[2] in {"steal", "release"} for c in fake.calls)


@pytest.mark.parametrize("phase", ["discovery", "pre_steal"])
@pytest.mark.parametrize("failure", [
    cp(returncode=1), cp(stdout="not json"), cp(stdout="null"), cp(stdout="[]"),
    cp(stdout='{}'), cp(stdout='{"labels":null}'), cp(stdout='{"labels":"worklink:review"}'),
    cp(stdout='{"labels":[{}]}'), cp(stdout='{"labels":[null]}'), OSError("tracker unavailable"),
], ids=["rc", "json", "null", "array", "missing", "null_labels", "scalar_labels",
        "unnamed_label", "invalid_item", "oserror"])
def test_reaper_unavailable_labels_fail_closed(phase, failure):
    fake = FakeChainlink(
        in_progress=[1631], active_locks=[1631],
        comments={1631: [_claim_comment(1631, attempt=1, age=timedelta(hours=3))]},
    )
    shows = 0

    def runner(args):
        nonlocal shows
        result = fake(args)
        if list(args)[1:3] == ["issue", "show"]:
            shows += 1
            # Discovery reads labels, then comments; the held-lock guard is
            # followed by another comment read and the pre-steal label read.
            if shows == (1 if phase == "discovery" else 4):
                if isinstance(failure, OSError):
                    raise failure
                return failure
        return result

    result = ChainlinkClaims(agent_id="t", runner=runner).reap_home(ttl=timedelta(hours=2))

    assert result.skipped == {"epic_label_unavailable": 1}
    assert result.reaped == []
    assert not any(c[1] == "locks" and c[2] in {"steal", "release"} for c in fake.calls)


@pytest.mark.parametrize("still_review", [False, True])
def test_reap_home_keeps_discovered_epic_release_only_after_epic_label_removed(still_review):
    fake = FakeChainlink(
        active_locks=[1631], epic_ids={1631}, review_ids={1631},
        comments={1631: [_claim_comment(1631, attempt=1, age=timedelta(hours=3))]},
    )

    def runner(args):
        result = fake(args)
        if list(args)[1:3] == ["locks", "list"] and fake.names().count("locks list --json") == 2:
            fake.epic_ids.clear()
            if not still_review:
                fake.review_ids.clear()
        if list(args)[1:3] == ["locks", "steal"]:
            fake.in_progress = [1631]
            fake.review_ids.clear()
        return result

    result = ChainlinkClaims(agent_id="t", runner=runner).reap_home(ttl=timedelta(hours=2))

    assert ("locks steal 1631" in fake.names()) is still_review
    assert ("locks release 1631" in fake.names()) is still_review
    assert result.reaped == []
    assert not any(c[1] == "issue" and c[2] in {"label", "unlabel", "comment"} for c in fake.calls)


@pytest.mark.parametrize("review", [False, True])
def test_reaper_rechecks_new_epic_label_without_discovery_pin(review):
    fake = FakeChainlink(
        in_progress=[1631], active_locks=[1631],
        comments={1631: [_claim_comment(1631, attempt=1, age=timedelta(hours=3))]},
    )

    def runner(args):
        result = fake(args)
        if list(args)[1:3] == ["locks", "list"] and fake.names().count("locks list --json") == 2:
            fake.epic_ids.add(1631)
            if review:
                fake.review_ids.add(1631)
        return result

    result = ChainlinkClaims(agent_id="t", runner=runner).reap_home(ttl=timedelta(hours=2))

    assert result.skipped == {"epic_not_review_only": 1}
    assert not any(c[1] == "locks" and c[2] in {"steal", "release"} for c in fake.calls)


def test_reap_home_reclaims_lock_with_distinct_chainlink_tracker_owner() -> None:
    """Lock and claim agent ids belong to different identity namespaces.

    Production Chainlink locks name the configured tracker agent, not the
    Worklink process id written to claim comments. That normal shape must not
    suppress stale-claim recovery.
    """
    fake = FakeChainlink(
        in_progress=[55],
        active_locks=[55],
        lock_agents={55: "mimir-carreira"},
        comments={
            55: [
                _claim_comment(
                    55,
                    attempt=1,
                    age=timedelta(hours=3),
                    heartbeat_age=timedelta(hours=2, minutes=1),
                    agent="mimir-worklink:process-a",
                )
            ]
        },
    )
    claims = ChainlinkClaims(agent_id="t", runner=fake)
    reaped = claims.reap_home(ttl=timedelta(hours=2))

    assert [record.issue_id for record in reaped.reaped] == [55]
    assert "locks steal 55" in fake.names()
    assert "locks release 55" in fake.names()


def test_reap_home_leaves_fresh_claim_untouched() -> None:
    fake = FakeChainlink(
        in_progress=[52],
        comments={52: [_claim_comment(52, attempt=1, age=timedelta(minutes=5))]},
    )
    claims = ChainlinkClaims(agent_id="t", runner=fake)
    assert claims.reap_home(ttl=timedelta(hours=2)).reaped == []
    assert "locks steal 52" not in fake.names()


def test_reap_home_leaves_finalizing_claim_with_fresh_heartbeat_untouched() -> None:
    # Regression for chainlink #750: the claim is older than timeout_s and in
    # the finalize window, but a fresh heartbeat proves the orchestrator is
    # still alive during a long finalization step.
    fake = FakeChainlink(
        in_progress=[57],
        comments={
            57: [
                _claim_comment(
                    57,
                    attempt=1,
                    age=timedelta(seconds=2700),
                    heartbeat_age=timedelta(seconds=30),
                )
            ]
        },
    )
    claims = ChainlinkClaims(agent_id="t", runner=fake)

    assert claims.reap_home(ttl=timedelta(seconds=1860)).reaped == []
    assert "locks steal 57" not in fake.names()


def test_reap_home_leaves_old_claim_with_current_heartbeat_untouched() -> None:
    fake = FakeChainlink(
        in_progress=[58],
        comments={
            58: [
                _claim_comment(
                    58,
                    attempt=1,
                    age=timedelta(days=3),
                    heartbeat_age=timedelta(minutes=1),
                )
            ]
        },
    )
    claims = ChainlinkClaims(agent_id="t", runner=fake)

    assert claims.reap_home(ttl=timedelta(hours=2)).reaped == []
    assert "locks steal 58" not in fake.names()


def test_reap_home_uses_latest_record_per_issue() -> None:
    # Two claim comments for the same issue; the latest (attempt 2, fresh) wins,
    # so the stale attempt-1 record must NOT trigger a reap.
    fake = FakeChainlink(
        in_progress=[53],
        comments={53: [
            _claim_comment(53, attempt=1, age=timedelta(hours=5)),
            _claim_comment(53, attempt=2, age=timedelta(minutes=1)),
        ]},
    )
    claims = ChainlinkClaims(agent_id="t", runner=fake)
    assert claims.reap_home(ttl=timedelta(hours=2)).reaped == []


# ── claims.py: per-issue exclusivity (lock fail → not claimed) ──────


def test_claim_issue_refuses_when_lock_unavailable() -> None:
    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if list(args)[1:3] == ["locks", "claim"]:
            return cp(returncode=1, stderr="locked by other")
        return cp()

    claims = ChainlinkClaims(agent_id="t", runner=runner)
    result = claims.claim_issue(99, comments=[])
    assert result.claimed is False  # a second worker can never hold the same issue


# ── autonomy.py: concurrency cap + config ───────────────────────────


def _write_worklink_yaml(
    home: Path,
    *,
    max_concurrent: int = 2,
    priority: str | None = None,
    timeout_s: int = 1800,
    reaper_ttl_s: int = 86400,
    factory_resumable_retention_s: int = 86400,
) -> None:
    home.mkdir(parents=True, exist_ok=True)
    priority_line = f"  priority: {priority}\n" if priority is not None else ""
    (home / "worklink.yaml").write_text(
        "defaults:\n"
        f"{priority_line}"
        f"  max_concurrent: {max_concurrent}\n"
        f"  timeout_s: {timeout_s}\n"
        f"  reaper_ttl_s: {reaper_ttl_s}\n"
        f"  factory_resumable_retention_s: {factory_resumable_retention_s}\n",
        encoding="utf-8",
    )


def test_check_concurrency_allows_below_cap(tmp_path: Path) -> None:
    pytest.importorskip("mimir_cultivate")
    from mimir_cultivate.worklink import autonomy
    from mimir_cultivate.worklink.claims import ChainlinkClaims

    _write_worklink_yaml(tmp_path, max_concurrent=2)
    claims = ChainlinkClaims(agent_id="t", runner=FakeChainlink(active_locks=[1]))
    check = autonomy.check_concurrency(tmp_path, claims=claims)
    assert check.allowed and check.active == 1 and check.cap == 2


def test_check_concurrency_blocks_at_cap(tmp_path: Path) -> None:
    pytest.importorskip("mimir_cultivate")
    from mimir_cultivate.worklink import autonomy
    from mimir_cultivate.worklink.claims import ChainlinkClaims

    _write_worklink_yaml(tmp_path, max_concurrent=2)
    claims = ChainlinkClaims(agent_id="t", runner=FakeChainlink(active_locks=[1, 2]))
    check = autonomy.check_concurrency(tmp_path, claims=claims)
    assert not check.allowed and check.active == 2 and "cap reached" in check.reason


def test_worklink_repo_requires_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("WORKLINK_REPO", raising=False)
    monkeypatch.delenv("MIMIR_WORKLINK_REPO", raising=False)
    with pytest.raises(RuntimeError, match="WORKLINK_REPO is required"):
        autonomy.worklink_repo()


def test_worklink_repo_accepts_backcompat_alias(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    monkeypatch.delenv("WORKLINK_REPO", raising=False)
    monkeypatch.setenv("MIMIR_WORKLINK_REPO", str(tmp_path))
    assert autonomy.worklink_repo() == str(tmp_path)


async def test_legacy_worklink_priority_is_ignored_and_warns_only_at_startup(tmp_path: Path, caplog) -> None:
    from mimir_cultivate.server import validate_worklink

    _write_worklink_yaml(tmp_path, priority="high")
    config = WorklinkConfig.load(tmp_path / "worklink.yaml")
    assert not hasattr(config.defaults, "priority")
    # Each poll of the ready queue is a new process that loads this file.
    assert not caplog.records
    log_event = AsyncMock()
    await validate_worklink(tmp_path, log_event)
    [notice] = [record.message for record in caplog.records]
    assert "defaults.priority is ignored" in notice
    assert "pollers-overrides.yaml" in notice and "scheduler.yaml" in notice
    log_event.assert_not_awaited()  # The configuration is valid.
    caplog.clear()
    _write_worklink_yaml(tmp_path)
    await validate_worklink(tmp_path, log_event)
    assert not caplog.records


def test_worklink_shipped_poller_priorities_and_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mimir.plugins.manager import load_plugins
    from mimir.plugins.skills import install_skill, skills_for_candidates

    names = {"worklink-ready-queue", "github-activity", "github-ci-watch"}
    policy = load_plugins(enable="cultivate").policy
    monkeypatch.setenv("WORKLINK_REPO", str(tmp_path))
    monkeypatch.setenv("GITHUB_REPOS", "owner/repo")
    for skill in skills_for_candidates(policy.selected_plugin_candidates):
        if skill.name in {"github-poller", "github-ci-watch"}:
            install_skill(tmp_path, skill)
    skills = tmp_path / "skills"
    overrides = tmp_path / "pollers-overrides.yaml"

    def priorities():
        return {poller.name: poller.priority for poller in
                discover_pollers(skills, policy=policy, overrides_path=overrides) if poller.name in names}

    assert priorities() == dict.fromkeys(names, "high")
    overrides.write_text(json.dumps({name: {"priority": "normal"} for name in names}), encoding="utf-8")
    assert priorities() == dict.fromkeys(names, "normal")


def test_prune_stale_attempt_checkouts_for_home_uses_worklink_repo_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MIMIR_FACTORY_RUN_TIMEOUT_S", "600")
    _write_worklink_yaml(tmp_path, timeout_s=600, reaper_ttl_s=3600)
    repo = tmp_path / "repo"
    repo.mkdir()
    old = tmp_path / ".worklink" / repo.name / "613-1"
    old.mkdir(parents=True)
    mtime = (datetime.now().timestamp() - 7200)
    import os

    os.utime(old, (mtime, mtime))
    monkeypatch.setenv("WORKLINK_REPO", str(repo))

    pruned = autonomy.prune_stale_attempt_checkouts_for_home(tmp_path)

    assert pruned == [old]
    assert not old.exists()


def test_prune_stale_attempt_checkouts_for_home_silent_without_repo_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _write_worklink_yaml(tmp_path)
    monkeypatch.delenv("WORKLINK_REPO", raising=False)
    monkeypatch.delenv("MIMIR_WORKLINK_REPO", raising=False)

    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path) == []


@pytest.mark.parametrize("value", [None, "", "0", "-1", "invalid"])
def test_factory_cap_defaults_and_falls_back_to_one(
    monkeypatch: pytest.MonkeyPatch, value: str | None
) -> None:
    if value is None:
        monkeypatch.delenv("MIMIR_FACTORY_MAX_CONCURRENT", raising=False)
    else:
        monkeypatch.setenv("MIMIR_FACTORY_MAX_CONCURRENT", value)
    assert autonomy.factory_max_concurrent() == 1
    assert WorklinkDefaults.max_concurrent == 2


def test_factory_cap_accepts_positive_override(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MIMIR_FACTORY_MAX_CONCURRENT", "3")
    assert autonomy.factory_max_concurrent() == 3


def test_unusable_factory_cap_warns_instead_of_degrading_silently(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Same contract as the retry budget: a set-but-unusable value is announced."""
    monkeypatch.setenv("MIMIR_FACTORY_MAX_CONCURRENT", "lots")
    with caplog.at_level(logging.WARNING, logger="mimir_cultivate.worklink.autonomy"):
        assert autonomy.factory_max_concurrent() == 1
    assert any("MIMIR_FACTORY_MAX_CONCURRENT" in r.getMessage() for r in caplog.records), caplog.text


def test_absent_factory_cap_is_silent(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The discriminating half: unset is ordinary and must not warn."""
    monkeypatch.delenv("MIMIR_FACTORY_MAX_CONCURRENT", raising=False)
    with caplog.at_level(logging.WARNING, logger="mimir_cultivate.worklink.autonomy"):
        assert autonomy.factory_max_concurrent() == 1
    assert not caplog.records, caplog.text


def _seed_factory_run(child: Path, issue_id: int, status: str) -> None:
    run_dir = child / ".opencode" / "factory" / f"chainlink-{issue_id}"
    run_dir.mkdir(parents=True)
    (run_dir / "run.json").write_text(
        json.dumps(
            {
                "run_id": f"chainlink-{issue_id}",
                "status": status,
                "heartbeat_at": "2026-07-06T01:00:00Z",
                "updated_at": "2026-07-06T01:00:00Z",
                "gates": {},
                "slices": [],
            }
        ),
        encoding="utf-8",
    )


@pytest.fixture
def factory_process_ticks(monkeypatch: pytest.MonkeyPatch) -> None:
    # These tests exercise record/pruning policy, not Linux /proc parsing.
    # Keep a real live PID but supply deterministic identity evidence on macOS too.
    monkeypatch.setattr(
        "mimir_cultivate.worklink.factory_state.process_start_ticks", lambda pid: 100,
    )


def _factory_record(
    sandbox: Path,
    *,
    phase: str = "running",
    status: str | None = "running",
    process: str = "live",
    observed_at: str | None = None,
) -> FactoryRunRecord:
    pid = os.getpid()
    ticks = 100
    handle = LaunchHandle(
        substrate="unknown" if process == "unknown-substrate" else "local_subprocess",
        identifier=str(pid),
        process_start_ticks=(
            None if process == "missing-ticks" else ticks + int(process == "dead")
        ),
    )
    run_id = sandbox.name
    return FactoryRunRecord(
        run_id=run_id,
        issue_id=int(run_id.removeprefix("chainlink-")),
        attempt=1,
        repository="owner/repo",
        base_ref="main",
        branch=f"worklink/{run_id}",
        launcher=str(sandbox.parent.parent),
        sandbox=str(sandbox),
        session=None,
        handle=None if process == "missing-handle" else handle,
        status=(
            FactoryStatus(
                run_id=run_id, valid=True, sandbox_path=str(sandbox), status=status,
                lock="absent",
            )
            if status is not None else None
        ),
        observed_at=observed_at,
        controller_phase=phase,
    )


@pytest.mark.usefixtures("factory_process_ticks")
def test_attempt_is_active_true_for_nested_nonterminal_run(tmp_path: Path) -> None:
    child = tmp_path / ".worklink" / "840-1"
    child.mkdir(parents=True)
    record = _factory_record(child / ".factory-sandboxes" / "chainlink-840")
    assert autonomy._attempt_is_active(child, [record]) is True


@pytest.mark.parametrize("inner", [False, True])
@pytest.mark.parametrize("phase", ["running", "failed", "stopped", "terminal"])
@pytest.mark.usefixtures("factory_process_ticks")
def test_prune_keeps_old_attempt_with_live_nested_factory(
    tmp_path: Path, inner: bool, phase: str,
) -> None:
    _write_worklink_yaml(tmp_path)
    repo = tmp_path / "repo"
    repo.mkdir()
    child = tmp_path / ".worklink" / repo.name / "840-1"
    sandbox = (child / "checkout" if inner else child) / ".factory-sandboxes" / "chainlink-840"
    sandbox.mkdir(parents=True)
    os.utime(child, (0, 0))
    record = _factory_record(sandbox, phase=phase, status="completed")
    save_factory_record(tmp_path, record)

    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert child.exists()


@pytest.mark.parametrize("inner", [False, True])
@pytest.mark.parametrize("phase", ["terminal", "failed", "stopped", "running"])
@pytest.mark.parametrize("status", [None, "running", "completed"])
@pytest.mark.usefixtures("factory_process_ticks")
def test_prune_holds_old_attempt_with_nonarchived_factory(
    tmp_path: Path, inner: bool, phase: str, status: str | None,
) -> None:
    _write_worklink_yaml(tmp_path, reaper_ttl_s=3600)
    repo = tmp_path / "repo"
    repo.mkdir()
    child = tmp_path / ".worklink" / repo.name / "841-1"
    sandbox = (child / "checkout" if inner else child) / ".factory-sandboxes" / "chainlink-841"
    manifest = sandbox / ".factory" / "chainlink-841" / "run.json"
    manifest.parent.mkdir(parents=True)
    manifest.write_text("{}", encoding="utf-8")
    os.utime(child, (0, 0))
    record = _factory_record(
        sandbox, phase=phase, status=status, process="dead",
        observed_at=(
            (datetime.now(UTC) - timedelta(days=2)).isoformat()
            if status == "running" else None
        ),
    )
    save_factory_record(tmp_path, record)

    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert child.exists()
    assert manifest.read_text() == "{}"


@pytest.mark.usefixtures("factory_process_ticks")
def test_prune_retained_factory_reports_hold_once_per_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _write_worklink_yaml(tmp_path, reaper_ttl_s=10800)
    repo = tmp_path / "repo"
    repo.mkdir()
    child = tmp_path / ".worklink" / repo.name / "841-1"
    sandbox = child / ".factory-sandboxes" / "chainlink-841"
    sandbox.mkdir(parents=True)
    checkout_time = datetime.now(UTC) - timedelta(hours=4)
    os.utime(child, (checkout_time.timestamp(), checkout_time.timestamp()))
    observed = datetime.now(UTC) - timedelta(minutes=30)
    record = _factory_record(
        sandbox, phase="failed", status="running", process="dead",
        observed_at=observed.isoformat(),
    )
    save_factory_record(tmp_path, record)
    events: list[tuple[str, dict[str, object]]] = []
    monkeypatch.setattr(
        autonomy, "log_event_sync", lambda name, **fields: events.append((name, fields)),
    )

    for _ in range(3):
        assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert child.exists()
    assert events == [("worklink_factory_attempt_prune_held", {
        "attempt_path": str(child),
        "issue_id": 841,
        "run_id": "chainlink-841",
        "attempt": 1,
        "reason": "factory record is not archived; archive-factory-run is required",
    })]
    other = child.with_name("841-2")
    other.mkdir()
    os.utime(other, (0, 0))
    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert [fields["attempt_path"] for _, fields in events] == [str(child), str(other)]


@pytest.mark.parametrize("phase", ["failed", "stopped", "running"])
@pytest.mark.parametrize("inside_window", [True, False])
@pytest.mark.usefixtures("factory_process_ticks")
def test_prune_dead_nonparked_factory_retained_beyond_observation_window(
    tmp_path: Path, phase: str, inside_window: bool,
) -> None:
    _write_worklink_yaml(tmp_path, reaper_ttl_s=3600, factory_resumable_retention_s=7200)
    repo = tmp_path / "repo"
    repo.mkdir()
    child = tmp_path / ".worklink" / repo.name / "841-1"
    sandbox = child / ".factory-sandboxes" / "chainlink-841"
    sandbox.mkdir(parents=True)
    checkout_time = datetime.now(UTC) - timedelta(hours=4)
    os.utime(child, (checkout_time.timestamp(), checkout_time.timestamp()))
    age = timedelta(minutes=30) if inside_window else timedelta(hours=3)
    save_factory_record(tmp_path, _factory_record(
        sandbox, phase=phase, status="running", process="dead",
        observed_at=(datetime.now(UTC) - age).isoformat(),
    ))

    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert child.exists()


@pytest.mark.parametrize("observed_at", [None, "not-a-time", "2026-10-11T23:00:00"])
@pytest.mark.usefixtures("factory_process_ticks")
def test_prune_retained_factory_bad_observation_does_not_release_hold(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, observed_at: str | None,
) -> None:
    _write_worklink_yaml(tmp_path, reaper_ttl_s=3600)
    repo = tmp_path / "repo"
    repo.mkdir()
    child = tmp_path / ".worklink" / repo.name / "841-1"
    sandbox = child / ".factory-sandboxes" / "chainlink-841"
    sandbox.mkdir(parents=True)
    os.utime(child, (0, 0))
    save_factory_record(tmp_path, _factory_record(
        sandbox, phase="failed", status="running", process="dead", observed_at=observed_at,
    ))
    events: list[tuple[str, dict[str, object]]] = []
    monkeypatch.setattr(
        autonomy, "log_event_sync", lambda name, **fields: events.append((name, fields)),
    )

    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert [name for name, _ in events] == ["worklink_factory_attempt_prune_held"]
    assert child.exists()
    before = list(events)
    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert events == before


@pytest.mark.usefixtures("factory_process_ticks")
def test_archive_factory_record_releases_checkout_retention(tmp_path: Path) -> None:
    _write_worklink_yaml(tmp_path, reaper_ttl_s=3600)
    repo = tmp_path / "repo"
    repo.mkdir()
    child = tmp_path / ".worklink" / repo.name / "841-1"
    sandbox = child / ".factory-sandboxes" / "chainlink-841"
    sandbox.mkdir(parents=True)
    os.utime(child, (0, 0))
    save_factory_record(tmp_path, _factory_record(
        sandbox, phase="failed", process="dead", observed_at=datetime.now(UTC).isoformat(),
    ))

    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert len(archive_worklink_factory_records(tmp_path, 841)) == 1
    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == [child]


@pytest.fixture
def runtime_prune_attempt(
    tmp_path: Path, factory_process_ticks: None,
) -> tuple[Path, Path, FactoryRunRecord]:
    _write_worklink_yaml(tmp_path, reaper_ttl_s=3600)
    repo = tmp_path / "repo"
    repo.mkdir()
    child = tmp_path / ".worklink" / repo.name / "841-1"
    sandbox = child / "checkout" / ".factory-sandboxes" / "chainlink-841"
    sandbox.mkdir(parents=True)
    runtime = child / ".factory-runtime" / "data"
    runtime.mkdir(parents=True)
    (runtime / "store").write_text("retained runtime", encoding="utf-8")
    os.utime(child, (0, 0))
    record = replace(
        _factory_record(sandbox, phase="terminal", status="completed", process="dead"),
        children_reaped=True,
    )
    return repo, child, record


@pytest.mark.parametrize("retired", [False, True])
def test_prune_retained_failed_factory_survives_cleared_incident(
    tmp_path, runtime_prune_attempt, monkeypatch, retired,
):
    from dataclasses import asdict
    import hashlib
    from mimir_cultivate.worklink import daemon_config, factory_store
    from mimir_cultivate.worklink.daemon_sessions import ControllerRecord

    repo, child, record = runtime_prune_attempt
    record = replace(
        record, controller_phase="failed",
        observed_at=(datetime.now(UTC) - timedelta(days=30)).isoformat(),
        session="ses_retained", opencode_session_id="ses_retained",
        handle=LaunchHandle("opencode_daemon", "ses_retained", None,
                           opencode_session_id="ses_retained", launch_generation="old-daemon"),
    )
    save_factory_record(tmp_path, record)
    # Use real-shape live/retired controller evidence, in a fixture-owned daemon
    # directory. Retirement proves quiescence, not release of the factory run.
    root = tmp_path / "daemon"
    monkeypatch.setattr(daemon_config, "DAEMON_ROOT", str(root))
    checkout = child / "checkout"
    info = checkout.stat()
    controller = ControllerRecord(
        1, "00000000-0000-4000-8000-000000000001", record.issue_id, record.attempt,
        "epic", "ses_retained", "old-daemon", str(checkout), info.st_dev, info.st_ino,
        0, 0, [], "msg_input", "admitted", "failed", retired,
        "verified" if retired else "none", 1, factory_run_id=record.run_id,
    )
    controller.validate()
    key = hashlib.sha256(f"{checkout}:{record.issue_id}:{record.attempt}".encode()).hexdigest()
    path = root / "sessions" / (f"{key}.ses_retained.retired.json" if retired else f"{key}.json")
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps(asdict(controller)))
    manifest = Path(record.sandbox) / ".factory" / record.run_id / "run.json"
    manifest.parent.mkdir(parents=True)
    manifest.write_text('{"story": "irreplaceable run state"}')
    os.utime(child, (0, 0))
    state_dir = dispatch_failure_state_dir(tmp_path)
    incident = record_failure(
        state_dir, issue_id=record.issue_id, attempt=record.attempt,
        exit_status=1, error="factory controller failed", log_path=None,
        failure_kind="operator_required",
    )
    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    cleared = clear_operator_incident(
        state_dir, record.issue_id, reason="resume retained factory",
        signature=incident["signature"], occurrence_id=incident["occurrence_id"],
    )
    assert cleared["active"] is False
    assert autonomous_dispatch_block_reason(state_dir, record.issue_id) is None
    # Neither preservation nor worker-owned runtime cleanup may run while held.
    preserve = autonomy._preserve_before_prune
    clear_runtime = factory_store.clear_prunable_runtime
    monkeypatch.setattr(autonomy, "_preserve_before_prune",
                        lambda *a, **kw: pytest.fail("retained factory reached preservation"))
    monkeypatch.setattr(factory_store, "clear_prunable_runtime",
                        lambda *a: pytest.fail("retained runtime was touched"))
    for _ in range(3):
        assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert json.loads(manifest.read_text())["story"] == "irreplaceable run state"
    assert (child / ".factory-runtime/data/store").read_text() == "retained runtime"
    assert path.exists()
    monkeypatch.setattr(autonomy, "_preserve_before_prune", preserve)
    monkeypatch.setattr(factory_store, "clear_prunable_runtime", clear_runtime)
    assert len(archive_worklink_factory_records(tmp_path, record.issue_id)) == 1
    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == [child]
    assert not manifest.exists()
    assert path.exists()  # Controller evidence alone does not undo explicit release.


def test_prune_incident_only_retention_mutation_is_killed(
    tmp_path, runtime_prune_attempt, monkeypatch,
):
    def incident_only(child, records):
        issue_id = int(child.name.split("-")[0])
        return autonomous_dispatch_block_reason(dispatch_failure_state_dir(tmp_path), issue_id) is not None

    monkeypatch.setattr(autonomy, "_hold_retained_factory_attempt", incident_only)
    with pytest.raises(pytest.fail.Exception, match="retained factory reached preservation"):
        test_prune_retained_failed_factory_survives_cleared_incident(
            tmp_path, runtime_prune_attempt, monkeypatch, retired=True)


def test_prune_runtime_direct_call_holds_nonarchived_factory(runtime_prune_attempt, monkeypatch):
    from mimir_cultivate.worklink import factory_store

    _, child, record = runtime_prune_attempt
    monkeypatch.setattr(factory_store, "clear_prunable_runtime",
                        lambda *a: pytest.fail("retained runtime was touched"))
    assert not autonomy._prepare_factory_runtime_prune(child, [record])
    assert child.exists()


def test_prune_runtime_retained_guard_mutation_is_killed(runtime_prune_attempt, monkeypatch):
    original = autonomy._prepare_factory_runtime_prune
    source = textwrap.dedent(inspect.getsource(original))
    guard = "if _hold_retained_factory_attempt(child, factory_records):\n        return False"
    assert source.count(guard) == 1
    namespace = dict(original.__globals__)
    exec(compile(source.replace(guard, guard.replace("return False", "return True")),
                 "<retained-prune-mutant>", "exec"), namespace)
    monkeypatch.setattr(autonomy, original.__name__, namespace[original.__name__])
    with pytest.raises(AssertionError):
        test_prune_runtime_direct_call_holds_nonarchived_factory(runtime_prune_attempt, monkeypatch)


def test_prune_retained_hold_decision_mutation_is_killed(runtime_prune_attempt, monkeypatch):
    original = autonomy._hold_retained_factory_attempt
    source = textwrap.dedent(inspect.getsource(original))
    assert source.count("return True") == 1
    namespace = dict(original.__globals__)
    exec(compile(source.replace("return True", "return False"),
                 "<retained-hold-mutant>", "exec"), namespace)
    monkeypatch.setattr(autonomy, original.__name__, namespace[original.__name__])
    with pytest.raises(pytest.fail.Exception, match="retained runtime was touched"):
        test_prune_runtime_direct_call_holds_nonarchived_factory(runtime_prune_attempt, monkeypatch)


def test_prune_archived_verified_dead_reaped_runtime(
    tmp_path: Path, runtime_prune_attempt: tuple[Path, Path, FactoryRunRecord],
) -> None:
    repo, child, record = runtime_prune_attempt
    save_factory_record(tmp_path, record)
    archived = archive_worklink_factory_records(tmp_path, record.issue_id)
    assert len(archived) == 1
    assert list_factory_records(tmp_path).records == ()
    assert list_factory_records(tmp_path, archived=True).records == (record,)

    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == [child]
    assert not child.exists()
    assert archived[0].is_file()


@pytest.mark.parametrize("process", ["live", "missing-ticks", "unknown-substrate"])
def test_prune_archived_runtime_requires_verified_driver_death(
    tmp_path: Path, runtime_prune_attempt: tuple[Path, Path, FactoryRunRecord],
    monkeypatch: pytest.MonkeyPatch, process: str,
) -> None:
    repo, child, record = runtime_prune_attempt
    record = replace(record, handle=_factory_record(Path(record.sandbox), process=process).handle)
    save_factory_record(tmp_path, record)
    archive_worklink_factory_records(tmp_path, record.issue_id)
    events = []
    monkeypatch.setattr(autonomy, "log_event_sync", lambda name, **fields: events.append((name, fields)))

    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert (child / ".factory-runtime" / "data" / "store").read_text() == "retained runtime"
    assert ("worklink_factory_runtime_prune_refused", {
        "attempt_path": str(child), "reason": "driver death is not verified",
    }) in events


@pytest.mark.parametrize("legacy", [False, True])
def test_prune_archived_runtime_requires_specialist_reaping(
    tmp_path: Path, runtime_prune_attempt: tuple[Path, Path, FactoryRunRecord], legacy: bool,
) -> None:
    repo, child, record = runtime_prune_attempt
    path = save_factory_record(tmp_path, replace(record, children_reaped=False))
    if legacy:
        payload = json.loads(path.read_text())
        del payload["children_reaped"]
        path.write_text(json.dumps(payload), encoding="utf-8")
    archive_worklink_factory_records(tmp_path, record.issue_id)

    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert (child / ".factory-runtime" / "data" / "store").read_text() == "retained runtime"


@pytest.mark.parametrize("unrelated_archive", [False, True])
def test_prune_runtime_without_any_record_is_refused(
    tmp_path: Path, runtime_prune_attempt: tuple[Path, Path, FactoryRunRecord],
    unrelated_archive: bool,
) -> None:
    repo, child, record = runtime_prune_attempt
    # An archived record for a different attempt must not authorize this one.
    if unrelated_archive:
        other_sandbox = child.parent / "841-2" / "checkout" / ".factory-sandboxes" / record.run_id
        save_factory_record(tmp_path, replace(
            _factory_record(other_sandbox, process="dead"), attempt=2, children_reaped=True,
        ))
        archive_worklink_factory_records(tmp_path, record.issue_id)

    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert (child / ".factory-runtime" / "data" / "store").read_text() == "retained runtime"


def test_prune_runtime_repeated_refusal_logs_once_across_ticks(
    tmp_path: Path, runtime_prune_attempt: tuple[Path, Path, FactoryRunRecord],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo, child, _ = runtime_prune_attempt
    events = []
    monkeypatch.setattr(autonomy, "log_event_sync", lambda name, **fields: events.append((name, fields)))
    for _ in range(3):
        assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []

    refusals = [fields for name, fields in events if name == "worklink_factory_runtime_prune_refused"]
    assert refusals == [{
        "attempt_path": str(child), "reason": "runtime has no authoritative factory record",
    }]
    assert child.exists()


@pytest.fixture
def reclaimed_prune_attempt(runtime_prune_attempt, monkeypatch):
    from mimir_cultivate.worklink import identities

    repo, child, record = runtime_prune_attempt
    # Entire fixture is controller-owned, as after the old init. No privileged
    # chown needed: model the deployment identities, not the stat observations.
    ids = SimpleNamespace(mimir_uid=os.geteuid(), worklink_uid=os.geteuid() + 100,
                          worklink_gid=os.getegid() + 100)
    monkeypatch.setattr(identities, "get_identities", lambda: ids)
    child.chmod(0o2750)
    return repo, child, record


@pytest.mark.parametrize("retained", ["none", "leaf", "factory", "no-runtime"])
def test_reclaimed_attempt_reported_once_before_retention_or_prune(
    tmp_path, reclaimed_prune_attempt, monkeypatch, retained,
):
    from mimir_cultivate.worklink import factory_store

    repo, child, record = reclaimed_prune_attempt
    if retained == "leaf":
        monkeypatch.setattr(autonomy, "list_run_states", lambda home: [
            SimpleNamespace(checkout=str(child))])
    elif retained == "factory":
        record = replace(record, controller_phase="failed", observed_at=datetime.now(UTC).isoformat())
    elif retained == "no-runtime":
        (child / ".factory-runtime/data/store").unlink()
        (child / ".factory-runtime/data").rmdir()
        (child / ".factory-runtime").rmdir()
        os.utime(child, (0, 0))
    save_factory_record(tmp_path, record)
    before = (child / "checkout").stat()
    monkeypatch.setattr(factory_store, "clear_prunable_runtime",
                        lambda *args: pytest.fail("reclaimed runtime must not be touched"))
    events = []
    monkeypatch.setattr(autonomy, "log_event_sync", lambda name, **fields: events.append((name, fields)))
    for _ in range(3):
        assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    # Changing authority/refusal reasons must not reset reclaimed suppression.
    archive_worklink_factory_records(tmp_path, record.issue_id)
    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    reports = [fields for name, fields in events if name == "reclaimed_attempt_needs_operator"]
    assert len(reports) == 1
    assert reports[0]["attempt_path"] == str(child)
    remediation = reports[0]["remediation"]
    assert "Stop the agent/daemon and all workers" in remediation
    assert "back up this attempt" in remediation
    assert "_open_factory_checkout" in remediation
    assert "restore_retained=True" in remediation
    assert "--entrypoint python agent -I -B -c" in remediation
    assert str(child) in remediation
    assert not any(name == "worklink_factory_runtime_prune_refused" for name, _ in events)
    after = (child / "checkout").stat()
    assert (before.st_uid, before.st_gid, before.st_ctime_ns) == (
        after.st_uid, after.st_gid, after.st_ctime_ns)
    assert child.is_dir()


def test_reclaimed_prune_direct_call_holds_until_operator_repair(
    reclaimed_prune_attempt, monkeypatch,
):
    from mimir_cultivate.worklink import identities, factory_store

    _, child, record = reclaimed_prune_attempt
    calls = []
    monkeypatch.setattr(factory_store, "clear_prunable_runtime", lambda path: calls.append(path))
    events = []
    monkeypatch.setattr(autonomy, "log_event_sync", lambda name, **fields: events.append((name, fields)))
    assert not autonomy._prepare_factory_runtime_prune(child, [], archived_factory_records=[record])
    assert not autonomy._prepare_factory_runtime_prune(child, [])
    assert calls == []
    assert [name for name, _ in events] == ["reclaimed_attempt_needs_operator"]
    # Simulate a successful operator restore of the boundary group. Decisions
    # are rechecked each sweep; report suppression is not a permanent prune ban.
    monkeypatch.setattr(identities, "get_identities", lambda: SimpleNamespace(
        mimir_uid=os.geteuid(), worklink_uid=os.geteuid() + 100, worklink_gid=os.getegid()))
    assert autonomy._prepare_factory_runtime_prune(child, [], archived_factory_records=[record])
    assert calls == [child]
    # Even a later re-reclamation at this path cannot emit twice in this daemon.
    monkeypatch.setattr(identities, "get_identities", lambda: SimpleNamespace(
        mimir_uid=os.geteuid(), worklink_uid=os.geteuid() + 100, worklink_gid=os.getegid() + 100))
    assert not autonomy._prepare_factory_runtime_prune(child, [], archived_factory_records=[record])
    assert [name for name, _ in events] == ["reclaimed_attempt_needs_operator"]


def test_reclaimed_reporting_is_independent_per_attempt(reclaimed_prune_attempt, monkeypatch):
    _, child, _ = reclaimed_prune_attempt
    other = child.parent / "842-1"
    other.mkdir(mode=0o2750)
    other.chmod(0o2750)
    events = []
    monkeypatch.setattr(autonomy, "log_event_sync", lambda name, **fields: events.append((name, fields)))
    for path in [child, other, child, other]:
        assert autonomy._report_reclaimed_attempt(path)
    assert [fields["attempt_path"] for _, fields in events] == [str(child), str(other)]


@pytest.mark.parametrize("defect", ["mode", "owner", "group", "symlink"])
def test_reclaimed_diagnostic_does_not_claim_unrelated_boundaries(
    reclaimed_prune_attempt, monkeypatch, defect,
):
    from mimir_cultivate.worklink import identities

    _, child, _ = reclaimed_prune_attempt
    if defect == "mode":
        child.chmod(0o2770)
    elif defect == "owner":
        monkeypatch.setattr(identities, "get_identities", lambda: SimpleNamespace(
            mimir_uid=os.geteuid() + 1, worklink_gid=os.getegid() + 100))
    elif defect == "group":
        monkeypatch.setattr(identities, "get_identities", lambda: SimpleNamespace(
            mimir_uid=os.geteuid(), worklink_gid=os.getegid()))
    else:
        link = child.with_name("842-1")
        link.symlink_to(child, target_is_directory=True)
        child = link
    events = []
    monkeypatch.setattr(autonomy, "log_event_sync", lambda name, **fields: events.append((name, fields)))
    assert not autonomy._report_reclaimed_attempt(child)
    assert events == []


def test_reclaimed_prune_hold_mutation_is_killed(reclaimed_prune_attempt, monkeypatch):
    original = autonomy._prepare_factory_runtime_prune
    source = textwrap.dedent(inspect.getsource(original))
    guard = "if _report_reclaimed_attempt(child):\n        return False"
    assert source.count(guard) == 1
    namespace = dict(original.__globals__)
    exec(compile(source.replace(guard, guard.replace("return False", "return True")),
                 "<reclaimed-prune-mutant>", "exec"), namespace)
    monkeypatch.setattr(autonomy, original.__name__, namespace[original.__name__])
    with pytest.raises(AssertionError):
        test_reclaimed_prune_direct_call_holds_until_operator_repair(
            reclaimed_prune_attempt, monkeypatch)


def test_prune_runtime_refusal_logs_reason_changes_and_recovery(
    tmp_path: Path, runtime_prune_attempt: tuple[Path, Path, FactoryRunRecord],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, child, record = runtime_prune_attempt
    events = []
    monkeypatch.setattr(autonomy, "log_event_sync", lambda name, **fields: events.append((name, fields)))
    assert not autonomy._prepare_factory_runtime_prune(child, [])
    unreaped = replace(record, children_reaped=False)
    assert not autonomy._prepare_factory_runtime_prune(child, [], archived_factory_records=[unreaped])
    assert not autonomy._prepare_factory_runtime_prune(child, [], archived_factory_records=[unreaped])
    assert autonomy._prepare_factory_runtime_prune(child, [], archived_factory_records=[record])
    # A later refusal at the same path must not inherit old edge suppression.
    assert not autonomy._prepare_factory_runtime_prune(child, [], archived_factory_records=[unreaped])

    runtime_events = [(name, fields) for name, fields in events
                      if name.startswith("worklink_factory_runtime_prune_")]
    assert [name for name, _ in runtime_events] == [
        "worklink_factory_runtime_prune_refused", "worklink_factory_runtime_prune_refused",
        "worklink_factory_runtime_prune_ready", "worklink_factory_runtime_prune_refused",
    ]
    assert [fields["reason"] for name, fields in runtime_events if name.endswith("refused")] == [
        "runtime has no authoritative factory record",
        "specialist reaping is not verified; operator quiescence recovery required",
        "specialist reaping is not verified; operator quiescence recovery required",
    ]


def test_prune_runtime_refusals_are_independent_per_path(
    runtime_prune_attempt: tuple[Path, Path, FactoryRunRecord], monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, child, _ = runtime_prune_attempt
    other = child.parent / "842-1"
    (other / ".factory-runtime").mkdir(parents=True)
    events = []
    monkeypatch.setattr(autonomy, "log_event_sync", lambda name, **fields: events.append((name, fields)))
    for attempt in (child, other, child, other):
        assert not autonomy._prepare_factory_runtime_prune(attempt, [])
    assert [fields["attempt_path"] for _, fields in events] == [str(child), str(other)]


@pytest.mark.parametrize("archive_name", [
    "chainlink-842-attempt-1.json", "chainlink-842-attempt-1-2.json",
    "842-attempt-1.json", "unidentified-legacy.json",
])
def test_prune_legacy_archive_failure_is_contained_per_attempt(
    tmp_path: Path, runtime_prune_attempt: tuple[Path, Path, FactoryRunRecord],
    monkeypatch: pytest.MonkeyPatch, archive_name: str,
) -> None:
    repo, readable, record = runtime_prune_attempt
    save_factory_record(tmp_path, record)
    readable_archive, = archive_worklink_factory_records(tmp_path, record.issue_id)

    legacy = readable.parent / "842-1"
    sandbox = legacy / "checkout" / ".factory-sandboxes" / "chainlink-842"
    sandbox.mkdir(parents=True)
    (legacy / ".factory-runtime").mkdir()
    (legacy / ".factory-runtime" / "store").write_text("legacy runtime", encoding="utf-8")
    legacy_record = replace(
        _factory_record(sandbox, phase="terminal", status="completed", process="dead"),
        children_reaped=True,
    )
    payload = legacy_record.to_json()
    # Real-shape historical contract from deployment review: list-valued gates
    # (as in chainlink-1521-attempt-1/-2), not merely malformed JSON.
    payload["status"]["gates"] = []
    unreadable_archive = readable_archive.parent / archive_name
    unreadable_archive.write_text(json.dumps(payload), encoding="utf-8")

    unrelated = readable.parent / "843-1"
    unrelated.mkdir()
    # Unknown archive names also refuse only runtime-bearing attempts without
    # readable authority, never ordinary attempts without a runtime store.
    for child in (readable, legacy, unrelated):
        os.utime(child, (0, 0))
    listing = list_factory_records(tmp_path, archived=True)
    assert listing.records == (record,)
    assert len(listing.failures) == 1
    assert listing.failures[0].path == unreadable_archive
    assert "gates must be a bounded object" in listing.failures[0].reason
    events = []
    monkeypatch.setattr(autonomy, "log_event_sync", lambda name, **fields: events.append((name, fields)))

    pruned = autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo)
    assert set(pruned) == {readable, unrelated}
    assert not readable.exists()
    assert not unrelated.exists()
    assert (legacy / ".factory-runtime" / "store").read_text() == "legacy runtime"
    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    refusals = [fields for name, fields in events if name == "worklink_factory_runtime_prune_refused"]
    assert refusals == [{
        "attempt_path": str(legacy), "reason": "archived factory record unreadable",
    }]
    assert readable_archive.is_file()
    assert unreadable_archive.is_file()
    assert list_factory_records(tmp_path).records == ()


def test_prune_unreadable_live_record_still_blocks_all_attempts(
    tmp_path: Path, runtime_prune_attempt: tuple[Path, Path, FactoryRunRecord],
) -> None:
    repo, child, record = runtime_prune_attempt
    path = save_factory_record(tmp_path, record)
    path.write_text("{", encoding="utf-8")
    unrelated = child.parent / "842-1"
    unrelated.mkdir()
    os.utime(unrelated, (0, 0))

    assert len(list_factory_records(tmp_path).failures) == 1
    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert unrelated.is_dir()
    assert (child / ".factory-runtime" / "data" / "store").read_text() == "retained runtime"


@pytest.mark.parametrize("unsafe", ["malformed", "symlink"])
def test_prune_refuses_unreadable_archived_record(
    tmp_path: Path, runtime_prune_attempt: tuple[Path, Path, FactoryRunRecord], unsafe: str,
) -> None:
    repo, child, record = runtime_prune_attempt
    save_factory_record(tmp_path, record)
    path, = archive_worklink_factory_records(tmp_path, record.issue_id)
    if unsafe == "malformed":
        path.write_text("{", encoding="utf-8")
    else:
        target = tmp_path / "untrusted.json"
        path.rename(target)
        path.symlink_to(target)

    # Even a usable live record cannot override unreadable archive evidence.
    save_factory_record(tmp_path, record)
    assert len(list_factory_records(tmp_path, archived=True).failures) == 1
    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert (child / ".factory-runtime" / "data" / "store").read_text() == "retained runtime"


@pytest.mark.usefixtures("factory_process_ticks")
def test_prune_retained_factory_holds_issue_even_with_mismatched_attempt(tmp_path: Path) -> None:
    _write_worklink_yaml(tmp_path, reaper_ttl_s=3600)
    repo = tmp_path / "repo"
    repo.mkdir()
    child = tmp_path / ".worklink" / repo.name / "841-1"
    sandbox = child / ".factory-sandboxes" / "chainlink-841"
    sandbox.mkdir(parents=True)
    os.utime(child, (0, 0))
    record = replace(
        _factory_record(
            sandbox, phase="failed", process="dead", observed_at=datetime.now(UTC).isoformat(),
        ),
        attempt=2,
    )
    save_factory_record(tmp_path, record)

    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert child.exists()


@pytest.mark.parametrize("status", [None, "completed", "blocked", "partial"])
@pytest.mark.parametrize("minutes", [5, 15])
@pytest.mark.usefixtures("factory_process_ticks")
def test_prune_stopped_factory_retained_beyond_grace_floor(
    tmp_path: Path, status: str | None, minutes: int,
) -> None:
    _write_worklink_yaml(tmp_path, reaper_ttl_s=3600)
    repo = tmp_path / "repo"
    repo.mkdir()
    child = tmp_path / ".worklink" / repo.name / "841-1"
    sandbox = child / ".factory-sandboxes" / "chainlink-841"
    sandbox.mkdir(parents=True)
    os.utime(child, (0, 0))
    save_factory_record(tmp_path, _factory_record(
        sandbox, phase="failed", status=status, process="dead",
        observed_at=(datetime.now(UTC) - timedelta(minutes=minutes)).isoformat(),
    ))

    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert child.exists()


@pytest.mark.usefixtures("factory_process_ticks")
def test_attempt_is_active_false_for_terminal_or_absent(tmp_path: Path) -> None:
    done = tmp_path / ".worklink" / "841-1"
    done.mkdir(parents=True)
    record = _factory_record(
        done / ".factory-sandboxes" / "chainlink-841",
        phase="terminal", status="completed", process="dead",
    )
    assert autonomy._attempt_is_active(done, [record]) is False

    bare = tmp_path / ".worklink" / "842-1"
    bare.mkdir(parents=True)
    assert autonomy._attempt_is_active(bare) is False


@pytest.mark.parametrize("phase", ["parked", "running", "failed", "stopped", "terminal"])
@pytest.mark.parametrize("observation_age", [None, timedelta(minutes=30), timedelta(hours=25)])
@pytest.mark.usefixtures("factory_process_ticks")
def test_prune_preserves_parked_factory(
    tmp_path: Path, phase: str, observation_age: timedelta | None,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    child = tmp_path / ".worklink" / repo.name / "841-1"
    sandbox = child / ".factory-sandboxes" / "chainlink-841"
    sandbox.mkdir(parents=True)
    os.utime(child, (0, 0))
    record = _factory_record(
        sandbox, phase=phase, status="needs-human", process="dead",
        observed_at=(
            (datetime.now(UTC) - observation_age).isoformat()
            if observation_age is not None else None
        ),
    )
    save_factory_record(tmp_path, record)

    assert autonomy._attempt_is_active(child, [record]) is True
    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert sandbox.is_dir()


@pytest.mark.parametrize("phase", ["running", "failed"])
@pytest.mark.parametrize("status", [None, "running"])
@pytest.mark.parametrize(
    "process", ["missing-handle", "missing-ticks", "unknown-substrate", "unreadable-ticks"]
)
@pytest.mark.usefixtures("factory_process_ticks")
def test_prune_fails_closed_without_process_verification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, phase: str,
    status: str | None, process: str,
) -> None:
    from mimir_cultivate.worklink import factory_state

    repo = tmp_path / "repo"
    repo.mkdir()
    child = tmp_path / ".worklink" / repo.name / "841-1"
    sandbox = child / ".factory-sandboxes" / "chainlink-841"
    sandbox.mkdir(parents=True)
    os.utime(child, (0, 0))
    record = _factory_record(sandbox, phase=phase, status=status, process=process)
    save_factory_record(tmp_path, record)
    if process == "unreadable-ticks":
        monkeypatch.setattr(factory_state, "process_start_ticks", lambda pid: None)

    assert autonomy._attempt_is_active(child, [record]) is True
    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert sandbox.is_dir()


@pytest.mark.usefixtures("factory_process_ticks")
def test_prune_preserves_unknown_factory_phase(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    child = tmp_path / ".worklink" / repo.name / "841-1"
    sandbox = child / ".factory-sandboxes" / "chainlink-841"
    sandbox.mkdir(parents=True)
    os.utime(child, (0, 0))
    record = _factory_record(
        sandbox, phase="future-phase", status="completed", process="dead",
    )
    save_factory_record(tmp_path, record)

    assert list_factory_records(tmp_path).records == (record,)
    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert sandbox.is_dir()


@pytest.mark.usefixtures("factory_process_ticks")
def test_prune_fails_closed_when_factory_record_is_unparseable(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    child = tmp_path / ".worklink" / repo.name / "841-1"
    sandbox = child / ".factory-sandboxes" / "chainlink-841"
    sandbox.mkdir(parents=True)
    os.utime(child, (0, 0))
    source = save_factory_record(
        tmp_path,
        _factory_record(sandbox, phase="running", status="running", process="dead"),
    )
    payload = json.loads(source.read_text(encoding="utf-8"))
    payload["status"]["slices"] = [
        {"id": "factory-070-migration", "status": "ready", "attempts": 0}
    ]
    source.write_text(json.dumps(payload), encoding="utf-8")

    listing = list_factory_records(tmp_path)
    assert listing.records == ()
    assert len(listing.failures) == 1
    assert "slices.extra_attempts missing" in listing.failures[0].reason
    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert child.is_dir()


@pytest.mark.usefixtures("factory_process_ticks")
def test_prune_checks_live_record_after_dead_record_for_same_checkout(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    child = tmp_path / ".worklink" / repo.name / "840-1"
    dead = _factory_record(
        child / ".factory-sandboxes" / "chainlink-840",
        phase="terminal", status="completed", process="dead",
    )
    live = _factory_record(child / ".factory-sandboxes" / "chainlink-841")
    Path(dead.sandbox).mkdir(parents=True)
    Path(live.sandbox).mkdir(parents=True)
    os.utime(child, (0, 0))
    save_factory_record(tmp_path, dead)
    save_factory_record(tmp_path, live)

    assert list_factory_records(tmp_path).records == (dead, live)
    assert autonomy._attempt_is_active(child, [dead, live]) is True
    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    assert Path(dead.sandbox).is_dir()
    assert Path(live.sandbox).is_dir()


@pytest.mark.parametrize("interlock", ["busy", "symlink", "directory", "hardlink"])
def test_prune_refuses_interlock_before_record_reads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, interlock: str,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    child = tmp_path / ".worklink" / repo.name / "841-1"
    child.mkdir(parents=True)
    os.utime(child, (0, 0))

    def unexpected_read(home: Path) -> None:
        pytest.fail("pruner read records without acquiring the checkout interlock")

    for name in ("list_factory_records", "list_run_states", "list_orphan_block_records"):
        monkeypatch.setattr(autonomy, name, unexpected_read)

    if interlock == "busy":
        with factory_checkout_interlock(tmp_path) as acquired:
            assert acquired
            assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
    else:
        lock = tmp_path / "state" / "worklink" / "factory-checkouts.lock"
        lock.parent.mkdir(parents=True)
        target = tmp_path / "lock-target"
        target.write_text("untouched", encoding="utf-8")
        if interlock == "symlink":
            lock.symlink_to(target)
        elif interlock == "hardlink":
            lock.hardlink_to(target)
        else:
            lock.mkdir()
        assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo) == []
        assert target.read_text(encoding="utf-8") == "untouched"
    assert child.is_dir()


def test_reap_for_home_uses_config_ttl(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # reaper_ttl_s = 1h; a 3h-old claim is stale and gets reaped.
    monkeypatch.setenv("MIMIR_FACTORY_RUN_TIMEOUT_S", "600")
    _write_worklink_yaml(tmp_path, timeout_s=600, reaper_ttl_s=3600)
    fake = FakeChainlink(
        in_progress=[60],
        comments={60: [_claim_comment(60, attempt=1, age=timedelta(hours=3))]},
    )
    claims = ChainlinkClaims(agent_id="t", runner=fake)
    reaped = autonomy.reap_stale_claims_for_home(tmp_path, claims=claims)
    assert [r.issue_id for r in reaped.reaped] == [60]
    incident = load_failure_state(dispatch_failure_state_dir(tmp_path))["issues"]["60"]
    assert incident["active"] is True
    assert incident["attempt"] == 1
    assert incident["exit_status"] is None
    assert incident["terminal_error"] == (
        "stale autonomous claim reaped after heartbeat expiry; target worklink:ready"
    )


@pytest.mark.parametrize(
    ("configured_ttl_s", "expected_ttl_s", "emits_violation"),
    [
        (3599, 3600, False),
        (3600, 3600, False),
        (3601, 3601, False),
    ],
)
def test_reap_for_home_enforces_ttl_floor_boundary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    configured_ttl_s: int,
    expected_ttl_s: int,
    emits_violation: bool,
) -> None:
    monkeypatch.setenv("MIMIR_FACTORY_RUN_TIMEOUT_S", "1800")
    _write_worklink_yaml(
        tmp_path, timeout_s=1800, reaper_ttl_s=configured_ttl_s
    )
    seen_ttls: list[timedelta] = []
    events: list[tuple[str, dict[str, object]]] = []
    claims = SimpleNamespace(
        reap_home=lambda *, ttl: seen_ttls.append(ttl)
        or ReapResult(reaped=[], examined=0, skipped={}, skipped_issue_ids={}),
    )
    monkeypatch.setattr(
        autonomy,
        "log_event_sync",
        lambda event_type, **payload: events.append((event_type, payload)),
    )

    assert autonomy.reap_stale_claims_for_home(tmp_path, claims=claims).reaped == []
    assert seen_ttls == [timedelta(seconds=expected_ttl_s)]
    assert bool(events) is emits_violation


def test_config_load_does_not_raise_leaf_ttl_to_factory_timeout(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.delenv("MIMIR_FACTORY_RUN_TIMEOUT_S", raising=False)
    _write_worklink_yaml(tmp_path, timeout_s=3600, reaper_ttl_s=7800)

    with caplog.at_level("WARNING", logger="mimir_cultivate.worklink.backends.registry"):
        config = WorklinkConfig.load(tmp_path / "worklink.yaml")

    assert config.defaults.reaper_ttl_s == 7800
    assert "below the safe floor" not in caplog.text


def test_reaper_ttl_constraint_is_stated_once() -> None:
    import inspect

    from mimir_cultivate.worklink.backends.registry import minimum_reaper_ttl_s

    floor_source = inspect.getsource(minimum_reaper_ttl_s)
    validation_source = inspect.getsource(WorklinkDefaults.validate)
    reaper_source = inspect.getsource(autonomy.reap_stale_claims_for_home)
    assert (floor_source + validation_source + reaper_source).count(
        "return 2 * timeout_s"
    ) == 1


def test_config_load_validates_the_complete_defaults_object(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MIMIR_FACTORY_RUN_TIMEOUT_S", "1800")
    _write_worklink_yaml(tmp_path, max_concurrent=7, timeout_s=1800, reaper_ttl_s=3600)
    validated: list[WorklinkDefaults] = []
    original_validate = WorklinkDefaults.validate

    def capture(defaults: WorklinkDefaults) -> None:
        validated.append(defaults)
        original_validate(defaults)

    monkeypatch.setattr(WorklinkDefaults, "validate", capture)
    config = WorklinkConfig.load(tmp_path / "worklink.yaml")

    assert config.defaults in validated
    assert config.defaults.max_concurrent == 7
    assert config.defaults.timeout_s == 1800
    assert config.defaults.reaper_ttl_s == 3600


# ── worklink_run tool: arbiter shed (TIGHT) + cap + dispatch ────────


class _FakeDecision:
    def __init__(self, fire: bool, severity_name: str = "TIGHT", priority: str = "normal") -> None:
        self.fire = fire
        self.priority = priority
        self.reason = "test"
        self.severity = type("Sev", (), {"name": severity_name})()


class _FakeArbiter:
    def __init__(self, fire: bool) -> None:
        self._fire = fire
        self.calls: list[str] = []

    def should_fire(self, *, priority: str = "normal", **_: object):
        self.calls.append(priority)
        return _FakeDecision(self._fire, priority=priority)


@contextmanager
def _worklink_turn(trigger, priority=None):
    token = set_current_turn(TurnContext(
        "test-turn", "channel", trigger, "channel", 0, autonomous_priority=priority,
    ))
    try:
        yield
    finally:
        reset_current_turn(token)


@pytest.fixture
def _tool_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    if not cultivate_selected():
        pytest.skip("selected Cultivate tool requires the provider")
    provider_autonomy = pytest.importorskip("mimir_cultivate.worklink.autonomy")
    provider_orchestrator = pytest.importorskip("mimir_cultivate.worklink.orchestrator")
    _write_worklink_yaml(tmp_path)
    repo_dir = tmp_path / "src"  # distinct from cwd so we can prove WORKLINK_REPO is honored
    repo_dir.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setenv("WORKLINK_REPO", str(repo_dir))
    monkeypatch.delenv("MIMIR_WORKLINK_REPO", raising=False)
    from mimir.tools import registry
    from mimir.plugins.manager import load_plugins

    # Registration imports commands.py, which binds orchestrator.run_worklink.
    # Finish those imports before installing the tool-only fake, or the CLI
    # retains it after monkeypatch restores the orchestrator module.
    selected_tool = load_plugins(enable="cultivate").policy.tools["worklink_run"].factory()
    dispatched: list[dict] = []

    def fake_run_worklink(*, home, repo, issue_id, backend=None, **kwargs):
        dispatched.append({
            "issue_id": issue_id,
            "repo": str(repo),
            "home": str(home),
            "autonomous": kwargs.get("autonomous"),
        })
        return type("R", (), {
            "issue_id": issue_id, "attempt": 1, "status": "completed",
            "review_ready": True, "pr_url": None, "evidence_path": None, "reason": None,
        })()

    monkeypatch.setattr(provider_orchestrator, "run_worklink", fake_run_worklink, raising=True)
    # keep concurrency below cap by default (0 active)
    monkeypatch.setattr(provider_autonomy, "check_concurrency", lambda home, **_: provider_autonomy.ConcurrencyCheck(True, 0, 2))
    yield (SimpleNamespace(worklink_run=selected_tool, set_arbiter=registry.set_arbiter),
           dispatched, repo_dir, provider_autonomy, provider_orchestrator)
    registry.set_arbiter(None)


def test_tool_env_does_not_leak_dispatch_into_cli(tmp_path: Path) -> None:
    """Exercise first registration, fixture teardown, then all six claim cases."""
    # A fresh interpreter owns the import state: pre-importing commands in this
    # process would hide the original first-load leak rather than test it.
    script = """
import sys
import pytest
from mimir_cultivate.worklink import orchestrator

original = orchestrator.run_worklink
result = pytest.main([
    "-q", "-o", "addopts=", "--basetemp", sys.argv[1],
    "tests/test_worklink_autonomy.py::test_worklink_run_interactive_bypasses_pressure",
    "tests/test_worklink_orchestrator.py::test_interrupted_claim_is_reapable",
])
from mimir_cultivate import commands
assert orchestrator.run_worklink is original
assert commands.run_worklink is original, "tool fixture leaked its fake into the CLI"
raise SystemExit(result)
"""
    result = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path / "child-pytest")],
        cwd=Path(__file__).resolve().parents[1],
        env={
            **os.environ, "MIMIR_PLUGINS": "cultivate", "PYTEST_ADDOPTS": "",
            # Load only the required plugins, excluding random ordering/xdist.
            "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
            "PYTEST_PLUGINS": "pytest_asyncio.plugin,pytest_timeout",
        },
        capture_output=True, text=True, timeout=SUBPROCESS_HANG_GUARD_SECONDS,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.asyncio
@pytest.mark.parametrize(("priority", "legacy_priority", "severity", "should_launch"), [
    ("high", "normal", Severity.TIGHT, True),
    ("normal", "high", Severity.TIGHT, False),
    ("high", "high", Severity.BLOCKED, False),
])
async def test_worklink_run_uses_poller_priority(
    _tool_env, monkeypatch, priority, legacy_priority, severity, should_launch,
) -> None:
    from mimir import event_logger

    registry, dispatched, repo, *_ = _tool_env
    _write_worklink_yaml(repo.parent, priority=legacy_priority)
    home = repo.parent
    monkeypatch.setattr(event_logger, "_logger", event_logger.EventLogger(home / "events.jsonl", "priority"))
    arbiter = HomeostaticArbiter(home, RateLimitStore(home / "rate_limits.json"), home / "turns.jsonl")
    arbiter.assess = lambda **_: SeverityAssessment(severity, "test quota")
    registry.set_arbiter(arbiter)
    events = []

    async def enqueue(event):
        events.append(event)
        return True

    await run_poller(PollerConfig(
        name="worklink-priority-test", command="""echo '{"prompt": "ready"}'""",
        cron="* * * * *", skill_dir=home, env={}, priority=priority,
    ), enqueue=enqueue, home=home)
    [event] = events
    assert event.autonomous_priority == priority
    with _worklink_turn(event.trigger, event.autonomous_priority):
        out = await registry.worklink_run.ainvoke({"issue_id": 443})
    if should_launch:
        assert "completed" in out
        assert [d["issue_id"] for d in dispatched] == [443]
    else:
        assert f"shed: resource pressure {severity.name} (priority={priority})" in out
        assert dispatched == []


@pytest.mark.asyncio
async def test_worklink_run_interactive_bypasses_pressure(_tool_env) -> None:
    registry, dispatched, *_ = _tool_env
    arbiter = _FakeArbiter(fire=False)
    registry.set_arbiter(arbiter)
    with _worklink_turn("user_message"):
        out = await registry.worklink_run.ainvoke({"issue_id": 443})
    assert "completed" in out
    assert [d["issue_id"] for d in dispatched] == [443]
    assert arbiter.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("completion", ["shell_job_complete", "repo_test_complete"])
@pytest.mark.parametrize(("starter", "priority", "severity", "asked", "launched"), [
    ("poller", "high", Severity.BLOCKED, "high", False),
    ("poller", "high", Severity.TIGHT, "high", True),
    ("scheduled_tick", "low", Severity.ELEVATED, "low", False),
    ("poller", None, Severity.TIGHT, "normal", False),
    ("scheduled_tick", None, Severity.TIGHT, "normal", False),
    ("upgrade", None, Severity.TIGHT, "normal", False),
    ("user_message", None, Severity.BLOCKED, None, True),
    ("http_event", None, Severity.TIGHT, "normal", False),
])
async def test_worklink_run_gates_completion_turns_as_their_starter(
    _tool_env, tmp_path, monkeypatch, completion, starter, priority, severity, asked, launched,
) -> None:
    """The turn that starts a job, the turn of its completion, and the completion of the job that one starts."""
    from mimir._context import get_current_turn
    from mimir.billing import priority_tolerates
    from mimir.budget import FireDecision
    from mimir.models import AgentEvent, InformationFlowLabels
    from mimir.repo_test_jobs import RepoTestJobRegistry
    from mimir.shell_jobs import ShellJobRegistry
    from mimir.tools import shell_async
    from tests.test_agent import _FakeAgent, _build_agent

    registry, dispatched, *_ = _tool_env
    calls: list[str] = []

    def should_fire(*, priority, **_):
        calls.append(priority)
        return FireDecision(priority_tolerates(priority, severity), "test quota", severity, priority)

    registry.set_arbiter(SimpleNamespace(should_fire=should_fire))
    turns: list[tuple[str, str]] = []

    class Model(_FakeAgent):
        async def astream(self, state, **kwargs):
            turn = get_current_turn()
            turns.append((turn.trigger, await registry.worklink_run.ainvoke({"issue_id": 443})))
            if len(turns) < 3:
                await start_job(turn)
            async for chunk in super().astream(state, **kwargs):
                yield chunk

    async def start_job(turn):
        if completion == "shell_job_complete":
            out = await shell_async._spawn_shell_job("true", runtime=SimpleNamespace(context=turn.auth_context))
            assert out.startswith("Spawned job"), out
        else:
            await test_jobs.enqueue(
                repository="o/r", pull_request=7, head_sha="a" * 40, suite="focused", selectors=(),
                channel_id=turn.channel_id, starting_turn_id=turn.turn_id, auth=turn.auth_context,
                labels=InformationFlowLabels(), run=AsyncMock(return_value={"ok": True}),
                autonomous_priority=turn.autonomous_priority,
            )

    agent = _build_agent(tmp_path, fake_agent=Model([]))
    queue: asyncio.Queue[AgentEvent] = asyncio.Queue()

    async def enqueue(event):
        await queue.put(event)
        return True

    agent._dispatcher = SimpleNamespace(enqueue=enqueue, drain_startup_user_messages=AsyncMock(return_value=0))
    agent._shell_completion_batch_seconds = 0
    agent._shell_jobs = ShellJobRegistry(tmp_path / "shell-jobs")
    monkeypatch.setattr(shell_async, "_REGISTRY", agent._shell_jobs)
    monkeypatch.setattr(shell_async, "_ON_COMPLETE", agent._handle_shell_job_complete)
    test_jobs = RepoTestJobRegistry(tmp_path / "test-jobs", agent._on_repo_test_complete)

    if starter == "http_event":
        starter = "user_message"
        event = await _http_event(starter)
    else:
        event = AgentEvent(
            trigger=starter, channel_id="channel", content="start", author="operator", autonomous_priority=priority,
        )
    await agent.run_turn(event)
    for _ in range(2):
        await agent.run_turn(await asyncio.wait_for(queue.get(), 30))
    assert [trigger for trigger, _ in turns] == [starter, completion, completion]
    assert calls == ([] if asked is None else [asked] * 3)
    for _, out in turns:
        assert ("completed" if launched else f"shed: resource pressure {severity.name} (priority={asked})") in out
    assert len(dispatched) == (3 if launched else 0)


async def _http_event(trigger):
    from aiohttp.test_utils import TestClient, TestServer
    from tests.test_server import _event_app_authed

    app, dispatcher = _event_app_authed(SimpleNamespace(canonical="operator", display_name=None), is_admin=True)
    async with TestClient(TestServer(app)) as client:
        response = await client.post("/event", json={"channel_id": "channel", "content": "start", "trigger": trigger})
        assert response.status == 200
    return dispatcher.enqueue.call_args.args[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("severity", [Severity.TIGHT, Severity.BLOCKED])
@pytest.mark.parametrize(("source", "trigger", "gated"), [
    ("http", "user_message", True),
    ("http", "shell_job_complete", True),
    ("http", "repo_test_complete", True),
    ("slack", "user_message", False),
    ("discord", "user_message", False),
    ("web", "user_message", False),
    ("acp", "user_message", False),
])
async def test_worklink_run_gates_http_events_but_not_people(_tool_env, tmp_path, source, trigger, gated, severity) -> None:
    from mimir.billing import priority_tolerates
    from mimir.budget import FireDecision
    from mimir.models import AgentEvent
    from tests.test_agent import _FakeAgent, _build_agent

    registry, dispatched, *_ = _tool_env
    calls: list[str] = []
    results: list[str] = []

    def should_fire(*, priority, **_):
        calls.append(priority)
        return FireDecision(priority_tolerates(priority, severity), "test quota", severity, priority)

    registry.set_arbiter(SimpleNamespace(should_fire=should_fire))

    class Model(_FakeAgent):
        async def astream(self, state, **kwargs):
            results.append(await registry.worklink_run.ainvoke({"issue_id": 443}))
            async for chunk in super().astream(state, **kwargs):
                yield chunk

    # No bridge serves the channel, as in an editor session.
    event = await _http_event(trigger) if source == "http" else AgentEvent(
        trigger=trigger, channel_id="channel", content="start", author="operator", source=source,
        extra={"channel_visibility": "private", "bridge_instance": source},
    )
    await _build_agent(tmp_path, fake_agent=Model([])).run_turn(event)
    [result] = results
    assert calls == (["normal"] if gated else [])
    assert (f"shed: resource pressure {severity.name} (priority=normal)" if gated else "completed") in result
    assert len(dispatched) == (0 if gated else 1)


@pytest.mark.asyncio
async def test_worklink_run_dispatches_when_the_pressure_check_fails(_tool_env) -> None:
    registry, dispatched, *_ = _tool_env

    def fail(**_):
        raise OSError("quota state is unavailable")

    registry.set_arbiter(SimpleNamespace(should_fire=fail))
    with _worklink_turn("poller", "normal"):
        out = await registry.worklink_run.ainvoke({"issue_id": 443})
    assert "completed" in out
    assert [d["issue_id"] for d in dispatched] == [443]


@pytest.mark.asyncio
async def test_worklink_run_arbiter_gate_does_not_block_loop(_tool_env) -> None:
    import asyncio
    import threading

    registry, dispatched, _repo, provider_autonomy, provider_orchestrator = _tool_env
    loop = asyncio.get_running_loop()
    loop_thread = threading.get_ident()
    entered = asyncio.Event()
    release = threading.Event()
    finished = threading.Event()
    worker_thread: int | None = None
    passed_loop = None

    class SlowArbiter:
        def should_fire(self, *, priority="normal", event_loop=None):
            nonlocal worker_thread, passed_loop
            worker_thread = threading.get_ident()
            passed_loop = event_loop
            loop.call_soon_threadsafe(entered.set)
            # Fail promptly if the gate regresses to running on the loop;
            # never block the loop while waiting for it to release us.
            if worker_thread == loop_thread:
                finished.set()
                return _FakeDecision(False, priority=priority)
            try:
                if not release.wait(timeout=10):
                    raise TimeoutError("test did not release arbiter gate")
                return _FakeDecision(False, priority=priority)
            finally:
                finished.set()

    registry.set_arbiter(SlowArbiter())
    with _worklink_turn("scheduled_tick", "normal"):
        run_task = asyncio.create_task(registry.worklink_run.ainvoke({"issue_id": 443}))
    try:
        await asyncio.wait_for(entered.wait(), timeout=5)
        # The loop itself releases the worker only after proving progress.
        # A wall-clock timer can fire before the worker even starts on CI.
        assert worker_thread != loop_thread
        assert not finished.is_set()
        assert passed_loop is loop
    finally:
        release.set()
        out = await asyncio.wait_for(run_task, timeout=5)

    assert finished.is_set()
    assert "worklink_run shed" in out
    assert dispatched == []


@pytest.mark.asyncio
async def test_worklink_run_dispatches_when_clear_using_worklink_repo(_tool_env) -> None:
    registry, dispatched, repo_dir, provider_autonomy, provider_orchestrator = _tool_env
    registry.set_arbiter(_FakeArbiter(fire=True))
    out = await registry.worklink_run.ainvoke({"issue_id": 443})
    assert "443" in out and "completed" in out
    assert [d["issue_id"] for d in dispatched] == [443]
    assert dispatched[0]["autonomous"] is True
    # the executor runs against WORKLINK_REPO, not the server process cwd
    assert dispatched[0]["repo"] == str(repo_dir)


@pytest.mark.asyncio
@pytest.mark.parametrize("enforced", [False, True], ids=["advisory", "enforced"])
async def test_worklink_run_tool_reaches_core_incident_admission_in_both_modes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, enforced: bool,
) -> None:
    if not cultivate_selected():
        pytest.skip("selected Cultivate tool requires the provider")
    provider_autonomy = pytest.importorskip("mimir_cultivate.worklink.autonomy")
    from mimir.tools import registry as core_registry
    from mimir.plugins.manager import load_plugins
    from mimir_cultivate.worklink.dispatch_failures import dispatch_failure_state_dir, record_failure

    _write_worklink_yaml(tmp_path)
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setenv("WORKLINK_REPO", str(repo))
    if enforced:
        monkeypatch.setenv("MIMIR_ACCESS_CONTROL_ENFORCED", "1")
    else:
        monkeypatch.delenv("MIMIR_ACCESS_CONTROL_ENFORCED", raising=False)
    monkeypatch.setattr(
        provider_autonomy,
        "check_concurrency",
        lambda home, **kwargs: provider_autonomy.ConcurrencyCheck(True, 0, 2),
    )
    core_registry.set_arbiter(None)
    record_failure(
        dispatch_failure_state_dir(tmp_path),
        issue_id=443,
        attempt=1,
        exit_status=1,
        error="retained recovery required",
        log_path="run.log",
    )

    selected = load_plugins(enable="cultivate").policy.tools["worklink_run"].factory()
    output = await selected.ainvoke({"issue_id": 443})

    assert "worklink_run #443: refused" in output
    assert "unresolved Worklink incident" in output
    assert "attempt=" not in output


@pytest.mark.asyncio
async def test_worklink_run_cancellation_leaves_executor_running(
    _tool_env, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    import threading

    registry, dispatched, repo_dir, provider_autonomy, provider_orchestrator = _tool_env
    orch = provider_orchestrator
    registry.set_arbiter(_FakeArbiter(fire=True))
    fake_run_worklink = orch.run_worklink
    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    finished = asyncio.Event()
    release = threading.Event()
    worker_thread: int | None = None
    results = []

    def blocked_run_worklink(**kwargs):
        nonlocal worker_thread
        worker_thread = threading.get_ident()
        loop.call_soon_threadsafe(entered.set)
        try:
            if not release.wait(timeout=10):
                raise TimeoutError("test did not release executor")
            result = fake_run_worklink(**kwargs)
            results.append(result)
            return result
        finally:
            loop.call_soon_threadsafe(finished.set)

    monkeypatch.setattr(orch, "run_worklink", blocked_run_worklink)
    run_task = asyncio.create_task(
        registry.worklink_run.ainvoke({"issue_id": 443})
    )
    try:
        await asyncio.wait_for(entered.wait(), timeout=5)
        assert worker_thread != threading.get_ident()
        run_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(run_task, timeout=5)
        assert run_task.cancelled()
        assert not finished.is_set()
        assert dispatched == []

        # Cancellation ends the awaiter, not the synchronous executor.
        release.set()
        await asyncio.wait_for(finished.wait(), timeout=5)
        assert [result.status for result in results] == ["completed"]
        assert [item["issue_id"] for item in dispatched] == [443]
        assert dispatched[0]["repo"] == str(repo_dir)
        assert dispatched[0]["autonomous"] is True
    finally:
        release.set()
        if not run_task.done():
            run_task.cancel()
        await asyncio.wait_for(
            asyncio.gather(run_task, return_exceptions=True), timeout=5
        )
        if entered.is_set():
            await asyncio.wait_for(finished.wait(), timeout=5)


@pytest.mark.asyncio
async def test_worklink_run_tool_propagates_refused_result(_tool_env, monkeypatch: pytest.MonkeyPatch) -> None:
    registry, dispatched, _repo, provider_autonomy, provider_orchestrator = _tool_env
    registry.set_arbiter(_FakeArbiter(fire=True))

    def fake_refused(*, home, repo, issue_id, backend=None, **kwargs):
        dispatched.append({"issue_id": issue_id, "autonomous": kwargs.get("autonomous")})
        return type("R", (), {
            "issue_id": issue_id, "attempt": None, "status": "refused",
            "review_ready": False, "pr_url": None, "evidence_path": None,
            "reason": "unsafe compute",
        })()

    orch = provider_orchestrator
    monkeypatch.setattr(orch, "run_worklink", fake_refused, raising=True)
    out = await registry.worklink_run.ainvoke({"issue_id": 443})
    assert "refused" in out and "unsafe compute" in out
    assert dispatched == [{"issue_id": 443, "autonomous": True}]


@pytest.mark.asyncio
async def test_worklink_run_fails_when_worklink_repo_unset(
    _tool_env, monkeypatch: pytest.MonkeyPatch,
) -> None:
    registry, dispatched, _repo, provider_autonomy, provider_orchestrator = _tool_env
    registry.set_arbiter(_FakeArbiter(fire=True))
    monkeypatch.delenv("WORKLINK_REPO", raising=False)
    monkeypatch.delenv("MIMIR_WORKLINK_REPO", raising=False)
    out = await registry.worklink_run.ainvoke({"issue_id": 443})
    assert "WORKLINK_REPO is required" in out
    assert dispatched == []


@pytest.mark.asyncio
async def test_worklink_run_skips_at_cap(_tool_env, monkeypatch: pytest.MonkeyPatch) -> None:
    registry, dispatched, _repo, provider_autonomy, provider_orchestrator = _tool_env
    registry.set_arbiter(_FakeArbiter(fire=True))
    monkeypatch.setattr(provider_autonomy, "check_concurrency", lambda home, **_: provider_autonomy.ConcurrencyCheck(False, 2, 2))
    out = await registry.worklink_run.ainvoke({"issue_id": 443})
    assert "skipped" in out
    assert dispatched == []


@pytest.mark.asyncio
async def test_worklink_run_leaf_cap_excludes_epic_locks(
    _tool_env, monkeypatch: pytest.MonkeyPatch,
) -> None:
    registry, dispatched, _repo, provider_autonomy, provider_orchestrator = _tool_env
    registry.set_arbiter(_FakeArbiter(fire=True))
    fake = FakeChainlink(active_locks=[100, 200], epic_ids={100})
    claims = ChainlinkClaims(agent_id="t", runner=fake)
    assert check_concurrency.__module__ == "mimir_cultivate.worklink.autonomy"
    assert check_concurrency(Path(os.environ["MIMIR_HOME"]), claims=claims).active == 1
    monkeypatch.setattr(
        provider_autonomy,
        "check_concurrency",
        lambda home, **_: check_concurrency(home, claims=claims),
    )

    allowed = await registry.worklink_run.ainvoke({"issue_id": 443})
    assert "completed" in allowed
    assert [item["issue_id"] for item in dispatched] == [443]

    fake.active_locks = [100, 200, 201]
    observed = check_concurrency(Path(os.environ["MIMIR_HOME"]), claims=claims)
    assert observed.active == observed.cap == 2
    assert not observed.allowed
    blocked = await registry.worklink_run.ainvoke({"issue_id": 444})
    assert "concurrency cap reached (2/2 active claims)" in blocked
    assert [item["issue_id"] for item in dispatched] == [443]


@pytest.mark.asyncio
async def test_worklink_run_fails_closed_when_cap_unreadable(_tool_env, monkeypatch: pytest.MonkeyPatch) -> None:
    registry, dispatched, _repo, provider_autonomy, provider_orchestrator = _tool_env
    registry.set_arbiter(_FakeArbiter(fire=True))

    def boom(home, **_):
        raise RuntimeError("chainlink unreachable")

    monkeypatch.setattr(provider_autonomy, "check_concurrency", boom)
    out = await registry.worklink_run.ainvoke({"issue_id": 443})
    assert "concurrency check error" in out  # fail closed: surfaced, not dispatched
    assert dispatched == []


@pytest.mark.asyncio
async def test_runtime_and_server_wire_worklink_arbiter_and_reaper(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import inspect
    import mimir.runtime as runtime
    import mimir.server as server

    runtime_source = inspect.getsource(runtime._install_runtime_globals)
    server_source = inspect.getsource(server.build_app)
    assert "tools.set_arbiter(bundle.agent._arbiter)" in runtime_source
    assert '_server_hooks(config.plugin_manager.policy, "configure_jobs")' in server_source
    assert "scheduler.add_worklink_reaper_job(" not in server_source

    pytest.importorskip("mimir_cultivate")
    from mimir.plugins.manager import load_plugins

    from mimir.scheduler import Scheduler

    async def enqueue(_event):
        return True

    scheduler = Scheduler(tmp_path / "scheduler.yaml", enqueue)
    (tmp_path / "worklink.yaml").write_text("repository: org/repo\n")
    monkeypatch.setenv("MIMIR_WORKLINK_REAPER_CRON", "*/7 * * * *")
    monkeypatch.delenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", raising=False)

    async def event(*args, **kwargs):
        pytest.fail(f"unexpected scheduler error: {args}, {kwargs}")

    policy = load_plugins(enable="cultivate").policy
    hook = policy.server_hooks["cultivate", "configure_jobs"]
    await hook(scheduler, tmp_path, "operator", object(), event)
    assert scheduler._callables["worklink-reaper"].default_cron == "*/7 * * * *"
    assert scheduler._scheduler.get_job("worklink-reaper") is not None
    assert scheduler._callables["worklink-factory-park-alert"].default_cron == "*/5 * * * *"
    assert scheduler._scheduler.get_job("worklink-factory-park-alert") is not None


# ── ready-queue poller: discovery + cap-bounded detached dispatch ───


POLLER = Path(__file__).resolve().parent.parent / "plugins/cultivate/mimir_cultivate/defaults/skills/chainlink-orchestrator/scripts/poller.py"


def _fake_chainlink_script(
    tmp: Path,
    *,
    ready: list[int],
    epics: list[int] | None = None,
    blocked: list[int] | None = None,
    review_epics: list[int] | None = None,
    parents: dict[int, int] | None = None,
    in_progress: list[int] | None = None,
    active_locks: list[int] | None = None,
    actionable: list[int] | None = None,
) -> Path:
    """A tiny stand-in chainlink for ready-label + actionable queries."""
    script = tmp / "chainlink"
    script.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        "a = sys.argv[1:]\n"
        f"ready = {ready!r}\n"
        f"epics = {(epics or [])!r}\n"
        f"blocked = {(blocked or [])!r}\n"
        f"review_epics = {(review_epics or [])!r}\n"
        f"parents = {(parents or {})!r}\n"
        f"actionable = {(ready if actionable is None else actionable)!r}\n"
        f"inprog = {(in_progress or [])!r}\n"
        f"locks = {(active_locks if active_locks is not None else (in_progress or []))!r}\n"
        "if a[:2] == ['locks','list']:\n"
        "    print(json.dumps({'version': 1, 'locks': {str(i): {'issue_id': i} for i in locks}}))\n"
        "    sys.exit(0)\n"
        "if a[:2] == ['issue','ready']:\n"
        "    print(json.dumps([{'id': i} for i in actionable]))\n"
        "    sys.exit(0)\n"
        "if a[:2] == ['issue','list']:\n"
        "    label = a[a.index('--label')+1] if '--label' in a else ''\n"
        "    ids = epics if label=='worklink:epic' else blocked if label=='worklink:blocked' else review_epics if label=='worklink:review' else inprog if label=='worklink:in-progress' else ready if label=='worklink:ready' else []\n"
        "    print(json.dumps([{'id': i, 'parent_id': parents.get(i)} for i in ids]))\n"
        "sys.exit(0)\n",
        encoding="utf-8",
    )
    script.chmod(0o755)
    return script


def test_poller_import_path_repair_uses_explicit_source_dir_without_editable_install(tmp_path: Path) -> None:
    """Exercise the actual repair helper without relying on editable-install .pths."""

    skill_dir = tmp_path / "skills" / "chainlink-orchestrator"
    skill_dir.mkdir(parents=True)
    source_dir = tmp_path / "source"
    (source_dir / "mimir").mkdir(parents=True)
    (source_dir / "mimir" / "__init__.py").write_text("", encoding="utf-8")

    # Run only the helper prelude from the real poller under `python -S`, which
    # disables site initialization and therefore the project's editable .pth. If
    # the helper is a no-op, the source dir will not appear on sys.path.
    prelude = POLLER.read_text(encoding="utf-8").split("\n_ensure_mimir_import_path()\n", 1)[0]
    script = prelude + "\n_ensure_mimir_import_path()\nimport sys; print(sys.path[0])\n"
    proc = subprocess.run(
        [sys.executable, "-S", "-c", script],
        cwd=str(skill_dir),
        env={"MIMIR_SOURCE_DIR": str(source_dir), "PATH": os.environ.get("PATH", "")},
        capture_output=True,
        text=True,
        timeout=SUBPROCESS_HANG_GUARD_SECONDS,
    )

    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.strip() == str(source_dir)


def test_poller_import_path_repair_adds_source_venv_site_packages(tmp_path: Path) -> None:
    """System python plus source path also needs runtime deps from source .venv."""

    skill_dir = tmp_path / "skills" / "chainlink-orchestrator"
    skill_dir.mkdir(parents=True)
    source_dir = tmp_path / "source"
    (source_dir / "mimir").mkdir(parents=True)
    (source_dir / "mimir" / "__init__.py").write_text("", encoding="utf-8")
    site = source_dir / ".venv" / "lib" / "python3.11" / "site-packages"
    site.mkdir(parents=True)
    (site / "fake_runtime_dep.py").write_text("VALUE = 42\n", encoding="utf-8")

    prelude = POLLER.read_text(encoding="utf-8").split("\n_ensure_mimir_import_path()\n", 1)[0]
    script = (
        prelude
        + "\n_ensure_mimir_import_path()\n"
        + "import fake_runtime_dep; print(fake_runtime_dep.VALUE)\n"
    )
    proc = subprocess.run(
        [sys.executable, "-S", "-c", script],
        cwd=str(skill_dir),
        env={"MIMIR_SOURCE_DIR": str(source_dir), "PATH": os.environ.get("PATH", "")},
        capture_output=True,
        text=True,
        timeout=SUBPROCESS_HANG_GUARD_SECONDS,
    )

    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.strip() == "42"


def _fake_run_bin(tmp: Path) -> Path:
    """A run-bin that records each `worklink run <id>` dispatch to a file."""
    record = tmp / "dispatched.txt"
    pids = tmp / "fake-run-bin-pids.txt"
    log = tmp / "fake-run-bin.log"
    script = tmp / "fakemimir"
    script.write_text(
        "#!/usr/bin/env python3\n"
        "import os, sys\n"
        f"log_path = {str(log)!r}\n"
        "devnull = os.open(os.devnull, os.O_RDWR)\n"
        "try:\n"
        "    os.dup2(devnull, 0)\n"
        "    os.dup2(os.open(log_path, os.O_CREAT | os.O_APPEND | os.O_WRONLY, 0o644), 1)\n"
        "    os.dup2(os.open(log_path, os.O_CREAT | os.O_APPEND | os.O_WRONLY, 0o644), 2)\n"
        "finally:\n"
        "    os.close(devnull)\n"
        f"open({str(pids)!r}, 'a', encoding='utf-8').write(str(os.getpid()) + '\\n')\n"
        f"open({str(tmp / 'coding-enabled.txt')!r}, 'a', encoding='utf-8').write(os.environ.get('MIMIR_CODING_ENABLED', '<unset>') + '\\n')\n"
        f"open({str(record)!r}, 'a', encoding='utf-8').write(' '.join(sys.argv[1:]) + '\\n')\n",
        encoding="utf-8",
    )
    script.chmod(0o755)
    return script


def _read_dispatch_lines(tmp: Path) -> list[str]:
    record = tmp / "dispatched.txt"
    if not record.exists():
        return []
    return record.read_text(encoding="utf-8").splitlines()


def _wait_for_dispatch_lines(tmp: Path, expected: list[str], timeout: float = 10.0) -> list[str]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        lines = _read_dispatch_lines(tmp)
        if lines == expected:
            return lines
        time.sleep(0.05)
    lines = _read_dispatch_lines(tmp)
    assert lines == expected
    return lines


def _wait_for_fake_run_bin_exit(tmp: Path, expected_count: int, timeout: float = 10.0) -> None:
    pids_path = tmp / "fake-run-bin-pids.txt"
    deadline = time.monotonic() + timeout
    pids: list[int] = []
    while time.monotonic() < deadline:
        if pids_path.exists():
            pids = [
                int(line)
                for line in pids_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
        if len(pids) >= expected_count and not _live_pids(pids):
            return
        time.sleep(0.05)

    assert len(pids) >= expected_count
    live = _live_pids(pids)
    for pid in live:
        try:
            os.killpg(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        except PermissionError:
            try:
                os.kill(pid, signal.SIGTERM)
            except (ProcessLookupError, PermissionError):
                pass
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline and _live_pids(pids):
        time.sleep(0.05)
    assert not _live_pids(pids)


def _live_pids(pids: list[int]) -> list[int]:
    live: list[int] = []
    for pid in pids:
        proc_stat = Path("/proc") / str(pid) / "stat"
        try:
            if proc_stat.exists() and proc_stat.read_text(encoding="utf-8").split()[2] == "Z":
                continue
        except (OSError, IndexError):
            pass
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            continue
        except PermissionError:
            live.append(pid)
        else:
            live.append(pid)
    return live


def _load_poller_module():
    if not cultivate_selected():
        pytest.skip("Cultivate poller is not selected")
    spec = importlib.util.spec_from_file_location("chainlink_orchestrator_poller_under_test", POLLER)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    try:
        spec.loader.exec_module(module)
    except Exception:
        sys.modules.pop(spec.name, None)
        raise
    return module


def test_ready_poll_rechecks_admission_timeouts_without_dispatch(tmp_path, monkeypatch):
    import argparse
    from mimir_cultivate import commands, server
    from mimir_cultivate.worklink.run_state import WorklinkRunState, save_run_state

    poller = _load_poller_module()
    repo = str(tmp_path / "repo")
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setenv("WORKLINK_REPO", repo)
    monkeypatch.setenv("WORKLINK_RUN_BIN", "mimir")
    monkeypatch.setattr(poller.ChainlinkClaims, "reconcile_orphan_locks", lambda *_, **__: [])
    # Simulate another incident suppressing ordinary ready dispatch.
    monkeypatch.setattr(poller, "_deliver_failure_alerts", lambda *args: False)
    state = WorklinkRunState(
        issue_id=2447, attempt=1, backend="opencode", compute_name="opencode_daemon",
        handle_substrate="opencode_daemon", handle_identifier="admission", branch="issue/2447-a1",
        base_ref="main", local_base="main", repo=repo, repo_url="git@github.com:owner/repo.git",
        test_command=None, started_at="2026-12-18T14:00:35+00:00", checkout=str(tmp_path / "checkout"),
        launch_generation="generation", phase="admission_timeout",
        admission_timeout_lock={"agent_id": "fixture", "claimed_at": "2026-12-18T14:00:35+00:00"},
    )
    save_run_state(tmp_path, state)
    assert server.reattach_inflight_worklink_runs(
        tmp_path, popen=lambda *args, **kwargs: pytest.fail("ready poll owns admission timeout recovery"),
    ) == []
    save_run_state(tmp_path, replace(state, issue_id=2448, phase="admission_uncertain", admission_timeout_lock=None))
    save_run_state(tmp_path, replace(state, issue_id=2449, admission_timeout_lock=None))
    (tmp_path / "state/worklink/runs/2450.json").write_bytes(b"\xff")
    spawned, signals = [], []

    def spawn(**kwargs):
        spawned.append(kwargs["argv"])
        if len(spawned) == 1:
            raise OSError("executor temporarily unavailable")

    monkeypatch.setattr(poller, "launch_detached_worklink", spawn)
    monkeypatch.setattr(poller, "_emit", signals.append)
    assert poller.main() == poller.main() == 0
    assert spawned == [[
        "mimir", "worklink", "run", "2447", "--home", str(tmp_path), "--repo", repo,
        "--autonomous", "--reconcile-admission-timeout",
    ]] * 2
    assert any(event["signal"] == "worklink_admission_recheck_failed" for event in signals)
    assert load_failure_state(dispatch_failure_state_dir(tmp_path))["issues"] == {}
    parser = argparse.ArgumentParser()
    worklink = commands.add_argparse(parser.add_subparsers())
    args = parser.parse_args(spawned[-1][1:])
    monkeypatch.setattr(commands, "_resolve_worklink_repo", lambda repo: repo)
    monkeypatch.setattr("mimir.event_logger.init_logger", lambda *args, **kwargs: None)
    monkeypatch.setattr(commands, "run_worklink", lambda **kwargs: pytest.fail("poll recheck must not run a builder"))

    reattach_calls = []

    def reattach(**kwargs):
        reattach_calls.append(kwargs)
        return orchestrator.WorklinkRunResult(2447, 1, "refused", reason="session_not_admitted")

    monkeypatch.setattr(commands, "run_worklink_reattach", reattach)
    assert commands.dispatch(args, worklink) == 1
    assert len(reattach_calls) == 1
    assert reattach_calls[0]["issue_id"] == 2447
    assert reattach_calls[0]["admission_timeout_only"] is True


def test_poller_retries_claim_contention_after_backoff(tmp_path, monkeypatch):
    from mimir_cultivate.worklink import dispatch_failures

    poller = _load_poller_module()
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setenv("WORKLINK_REPO", str(tmp_path / "repo"))
    monkeypatch.setattr(poller, "BackendRegistry", lambda _: None)
    monkeypatch.setattr(poller.WorklinkConfig, "load", lambda _: object())
    monkeypatch.setattr(poller.ChainlinkClaims, "reconcile_orphan_locks", lambda *_, **__: [])
    monkeypatch.setattr(poller, "_deliver_merge_reconciliations", lambda *_: None)
    monkeypatch.setattr(poller, "_deliver_factory_transitions", lambda *_: None)
    monkeypatch.setattr(poller, "_deliver_disabled_epic_notice", lambda *_: None)
    monkeypatch.setattr(poller, "consume_worklink_budget_continuations", lambda *_, **__: [])
    monkeypatch.setattr(poller, "_active_lock_issue_ids", lambda _: set())
    monkeypatch.setattr(poller, "_configured_cap", lambda _: 1)
    monkeypatch.setattr(poller, "factory_max_concurrent", lambda: 1)
    monkeypatch.setattr(poller, "_worklink_dispatch_plan", lambda *_, **__: (
        [poller.DispatchItem(2307, "leaf")], 1, 0, 0, set(), [],
    ))
    events, dispatched = [], []
    monkeypatch.setattr(poller, "_emit", events.append)
    monkeypatch.setattr(
        poller, "_dispatch", lambda **kw: dispatched.append(kw["item"].issue_id) or 1,
    )
    now = [datetime(2026, 12, 3, 16, 20, tzinfo=UTC)]

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now[0]

    monkeypatch.setattr(dispatch_failures, "datetime", Clock)
    state_dir = dispatch_failure_state_dir(tmp_path)
    hold = dispatch_failures.record_claim_contention_deferral(state_dir, 2307, now=now[0])
    assert poller.main() == 0 and dispatched == []
    assert events[-1]["backed_off"] == 1
    now[0] = datetime.fromisoformat(hold["retry_after"])
    assert poller.main() == 0 and dispatched == [2307]
    assert not any("prompt" in event for event in events)
    assert dispatch_failures.load_failure_state(state_dir)["issues"] == {}


@pytest.mark.parametrize("mismatch", [False, True])
def test_stale_worklink_lock_released_on_next_tick(tmp_path, monkeypatch, mismatch):
    poller = _load_poller_module()
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setenv("MIMIR_WORKLINK_AGENT_ID", "cultivate-worklink")
    agent = tmp_path / ".chainlink/agent.json"
    agent.parent.mkdir()
    agent.write_text(json.dumps({
        "agent_id": "mimir-worklink" if mismatch else "cultivate-worklink",
        "machine_id": "test-machine",
        "description": "",
    }))
    monkeypatch.setattr(poller, "BackendRegistry", lambda _: None)
    monkeypatch.setattr(poller.WorklinkConfig, "load", lambda _: object())
    monkeypatch.setattr(poller, "pending_failure_alerts", lambda _: (set(), []))
    # Reconciliation must run even when incident delivery suppresses ready dispatch.
    monkeypatch.setattr(poller, "_deliver_failure_alerts", lambda *args: False)
    locks = {"2152": {"issue_id": 2152, "agent_id": "cultivate-worklink"}}
    calls, events = [], []

    def run(args, **kwargs):
        assert kwargs["cwd"] == str(tmp_path)
        calls.append(args)
        if args[1:3] == ["locks", "list"]:
            return subprocess.CompletedProcess(args, 0, json.dumps({"locks": locks}), "")
        assert args == [poller._chainlink_bin(), "locks", "release", "2152"]
        locks.clear()
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(poller.subprocess, "run", run)
    monkeypatch.setattr(poller, "_emit", events.append)
    assert poller.main() == 0
    if mismatch:
        assert not calls and locks
        assert len(events) == 1 and events[0]["signal"] == "worklink_poller_misconfigured"
        assert "Worklink agent identity mismatch" in events[0]["reason"]
        return
    assert not locks
    assert len([c for c in calls if c[1:3] == ["locks", "release"]]) == 1
    assert any(e.get("signal") == "worklink_lock_reconciled" and e["issue_id"] == 2152
               and e["claimant"] == "cultivate-worklink" for e in events)


def _run_poller(tmp: Path, env_extra: dict[str, str]) -> list[dict]:
    if not cultivate_selected():
        pytest.skip("Cultivate poller is not selected")
    env = {k: v for k, v in os.environ.items() if k not in {
        "WORKLINK_REPO", "WORKLINK_RUN_BIN", "WORKLINK_MAX_CONCURRENT", "CHAINLINK_BIN",
        "MIMIR_FACTORY_EPICS_ENABLED",
    }}
    env.update(env_extra)
    proc = subprocess.Popen(
        [sys.executable, str(POLLER)], cwd=str(tmp), env=env,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    assert proc.stdout is not None
    events = []
    for line in proc.stdout:
        if not line.strip():
            continue
        event = json.loads(line)
        events.append(event)
        if event.get("delivery_barrier") is True:
            _write_delivery_receipt(
                dispatch_failure_state_dir(Path(env["MIMIR_HOME"])),
                event.get("delivery_key"),
            )
    _, stderr = proc.communicate(timeout=30)
    assert proc.returncode == 0, stderr
    expected_fake_runs = sum(1 for event in events if event.get("signal") == "worklink_dispatched")
    _wait_for_fake_run_bin_exit(tmp, expected_fake_runs)
    return events


def test_ready_queue_dispatch_bypasses_agent_tool_authorization(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mimir.access_control import ToolRegistry

    poller = _load_poller_module()
    launched: list[dict] = []

    def forbidden(*args: object, **kwargs: object) -> None:
        pytest.fail("server-side dispatch routed through agent tool authorization")

    monkeypatch.setattr(ToolRegistry, "authorize_tool", forbidden)
    monkeypatch.setattr(poller, "launch_detached_worklink", lambda **kwargs: launched.append(kwargs))
    monkeypatch.setattr(poller, "_emit", lambda record: None)

    assert poller._dispatch(
        item=poller.DispatchItem(1896, "leaf"),
        home=tmp_path, repo=str(tmp_path), state_dir=tmp_path,
        run_bin=["mimir"], active=0, leaf_cap=2, factory_cap=1,
    ) is True
    assert len(launched) == 1
    assert launched[0]["command"] == "run"
    assert launched[0]["issue_id"] == 1896
    assert launched[0]["run_bin"] == ["mimir"]


def test_ready_dispatch_spawn_failure_records_intended_log_without_consuming_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    poller = _load_poller_module()
    home = tmp_path / "home"
    repo = tmp_path / "repo"
    repo.mkdir()
    state_dir = dispatch_failure_state_dir(home)
    state_dir.mkdir(parents=True)
    emitted: list[dict[str, object]] = []
    monkeypatch.setattr(
        poller.subprocess,
        "Popen",
        lambda *args, **kwargs: (_ for _ in ()).throw(OSError("spawn unavailable")),
    )
    monkeypatch.setattr(poller, "_emit", emitted.append)

    dispatched = poller._dispatch(
        item=poller.DispatchItem(201, "leaf"),
        home=home,
        repo=str(repo),
        state_dir=state_dir,
        run_bin=["mimir"],
        active=0,
        leaf_cap=2,
        factory_cap=1,
    )

    incident = load_failure_state(state_dir)["issues"]["201"]
    assert dispatched is False
    assert incident["active"] is True
    assert incident["attempt"] is None
    assert incident["attempt_consumed"] is False
    assert incident["log_path"] == str(state_dir / "run-201.log")
    assert incident["work_path"] == str(repo)
    assert emitted == [{
        "signal": "worklink_dispatch_failed",
        "issue_id": 201,
        "reason": "spawn unavailable",
    }]


@pytest.mark.skipif(not cultivate_selected(), reason="Cultivate poller is not selected")
def test_poller_reads_cap_from_worklink_yaml(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    (home / "worklink.yaml").write_text("defaults:\n  max_concurrent: 3\n", encoding="utf-8")
    repo = tmp_path / "repo"
    repo.mkdir()
    state = tmp_path / "state"
    chainlink = _fake_chainlink_script(tmp_path, ready=[10, 11, 12], active_locks=[10])
    run_bin = _fake_run_bin(tmp_path)
    proc = subprocess.run(
        [sys.executable, str(POLLER)],
        env={
            **os.environ,
            "MIMIR_HOME": str(home),
            "WORKLINK_REPO": str(repo),
            "STATE_DIR": str(state),
            "CHAINLINK_BIN": str(chainlink),
            "WORKLINK_RUN_BIN": str(run_bin),
        },
        capture_output=True, text=True, check=False, timeout=30,
    )
    assert proc.returncode == 0
    records = [json.loads(line) for line in proc.stdout.splitlines() if line.strip()]
    _wait_for_fake_run_bin_exit(
        tmp_path,
        sum(1 for record in records if record.get("signal") == "worklink_dispatched"),
    )
    # 10 holds an active lock, so it is not a candidate; the cap of 3 still yields two slots
    # and the two unlocked ready issues fill them.
    assert [
        r.get("issue_id") for r in records if r.get("signal") == "worklink_dispatched"
    ] == [11, 12]


@pytest.mark.skipif(not cultivate_selected(), reason="Cultivate poller is not selected")
def test_poller_excludes_actively_locked_issue_from_candidates(tmp_path: Path) -> None:
    """A locked issue must not consume the slot its own worker already holds.

    Slots are computed as cap minus active locks, so an actively locked issue left in the
    sorted candidate list eats a slot by id order: the poller launches a second worker that
    loses the atomic claim and exits, and the unlocked issue waits another cycle. `ready` and
    `actionable` both remain true while a claim label transitions, so 100 below is a realistic
    state rather than a contrived one. Without the exclusion this dispatches [100].
    """

    home = tmp_path / "home"
    home.mkdir()
    (home / "worklink.yaml").write_text("defaults:\n  max_concurrent: 2\n", encoding="utf-8")
    repo = tmp_path / "repo"
    repo.mkdir()
    events = _run_poller(tmp_path, {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(_fake_chainlink_script(tmp_path, ready=[100, 200], active_locks=[100])),
        "WORKLINK_RUN_BIN": sys.executable + " " + str(_fake_run_bin(tmp_path)),
        "WORKLINK_REPO": str(repo),
        "STATE_DIR": str(tmp_path / "state"),
    })
    dispatched = [e.get("issue_id") for e in events if e.get("signal") == "worklink_dispatched"]
    assert dispatched == [200]
    assert 100 not in dispatched


def test_poller_ci_wait_slot_dispatches_second_leaf_at_cap_one(tmp_path: Path) -> None:
    from mimir_cultivate.worklink.run_state import WorklinkRunState, save_run_state

    home, repo = tmp_path / "home", tmp_path / "repo"
    home.mkdir()
    repo.mkdir()
    (home / "worklink.yaml").write_text("defaults:\n  max_concurrent: 1\n")
    save_run_state(home, WorklinkRunState(
        100, 1, "opencode", "local_subprocess", "controller", str(os.getpid()),
        "issue/100-a1", "main", "main", str(repo), "", None,
        datetime.now(UTC).isoformat(), phase="ci_wait",
    ))
    events = _run_poller(tmp_path, {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(_fake_chainlink_script(tmp_path, ready=[100, 200], active_locks=[100])),
        "WORKLINK_RUN_BIN": sys.executable + " " + str(_fake_run_bin(tmp_path)),
        "WORKLINK_REPO": str(repo),
        "STATE_DIR": str(tmp_path / "state"),
    })
    assert [e["issue_id"] for e in events if e.get("signal") == "worklink_dispatched"] == [200]
    scan = next(e for e in events if e.get("signal") == "worklink_ready_scan")
    assert scan["active"] == 0 and scan["cap"] == 1


@pytest.mark.skipif(not cultivate_selected(), reason="Cultivate poller is not selected")
def test_poller_reads_flow_style_cap_through_worklink_config(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    (home / "worklink.yaml").write_text('defaults: {max_concurrent: "3"}\n', encoding="utf-8")
    repo = tmp_path / "repo"
    repo.mkdir()
    events = _run_poller(tmp_path, {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(_fake_chainlink_script(tmp_path, ready=[10, 11, 12], active_locks=[10])),
        "WORKLINK_RUN_BIN": sys.executable + " " + str(_fake_run_bin(tmp_path)),
        "WORKLINK_REPO": str(repo),
        "WORKLINK_MAX_CONCURRENT": "1",
        "STATE_DIR": str(tmp_path / "state"),
    })
    # WorklinkConfig parses flow-style YAML and takes precedence over the legacy
    # env cap: cap 3, 1 active lock → 2 free slots, and the locked issue 10 is not a
    # candidate for either of them.
    assert [
        r.get("issue_id") for r in events if r.get("signal") == "worklink_dispatched"
    ] == [11, 12]


@pytest.mark.skipif(not cultivate_selected(), reason="Cultivate poller is not selected")
def test_poller_degrades_before_dispatch_for_invalid_backend_reference(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    config_path = home / "worklink.yaml"
    config_path.write_text(
        "defaults:\n  backend_by_category:\n    coding-cli: codex\n",
        encoding="utf-8",
    )
    repo = tmp_path / "repo"
    repo.mkdir()
    events = _run_poller(tmp_path, {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(_fake_chainlink_script(tmp_path, ready=[10], active_locks=[])),
        "WORKLINK_RUN_BIN": sys.executable + " " + str(_fake_run_bin(tmp_path)),
        "WORKLINK_REPO": str(repo),
        "STATE_DIR": str(tmp_path / "state"),
    })

    assert not [event for event in events if event.get("signal") == "worklink_dispatched"]
    invalid = [
        event for event in events if event.get("signal") == "worklink_poller_misconfigured"
    ]
    assert len(invalid) == 1
    assert str(config_path) in invalid[0]["reason"]
    assert "defaults.backend_by_category.coding-cli" in invalid[0]["reason"]
    assert "change defaults.backend_by_category.coding-cli" in invalid[0]["reason"]


def test_poller_dispatches_up_to_free_slots(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    chainlink = _fake_chainlink_script(tmp_path, ready=[201, 202, 203], active_locks=[100])
    runbin = _fake_run_bin(tmp_path)
    events = _run_poller(tmp_path, {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(chainlink),
        "WORKLINK_RUN_BIN": sys.executable + " " + str(runbin),
        "WORKLINK_REPO": str(home),
        "WORKLINK_MAX_CONCURRENT": "2",
        "STATE_DIR": str(tmp_path / "state"),
    })
    # cap 2, 1 already active → exactly 1 free slot → 1 dispatch
    dispatched = [e for e in events if e.get("signal") == "worklink_dispatched"]
    assert len(dispatched) == 1
    assert dispatched[0]["issue_id"] == 201  # lowest id first
    scan = [e for e in events if e.get("signal") == "worklink_ready_scan"][-1]
    assert scan["ready_count"] == 3 and scan["active"] == 1 and scan["dispatched"] == 1


def test_poller_dispatch_does_not_report_retired_coding_flag(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    env = {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(_fake_chainlink_script(tmp_path, ready=[201], active_locks=[])),
        "WORKLINK_RUN_BIN": sys.executable + " " + str(_fake_run_bin(tmp_path)),
        "WORKLINK_REPO": str(home),
        "WORKLINK_MAX_CONCURRENT": "1",
        "STATE_DIR": str(tmp_path / "state"),
    }
    events = _run_poller(tmp_path, env)

    dispatched = [event for event in events if event.get("signal") == "worklink_dispatched"]
    assert len(dispatched) == 1
    assert "coding_enabled" not in dispatched[0]


def test_poller_failure_escalation_dedupes_by_signature_and_recovers(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    home = tmp_path / "home"
    home.mkdir()
    repo = tmp_path / "repo"
    repo.mkdir()
    state_dir = dispatch_failure_state_dir(home)
    ambient_state_dir = tmp_path / "injected-state" / "different-poller"
    log_path = state_dir / "run-201.log"
    chainlink = _fake_chainlink_script(tmp_path, ready=[201], active_locks=[])
    runbin = _fake_run_bin(tmp_path)
    env = {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(chainlink),
        "WORKLINK_RUN_BIN": sys.executable + " " + str(runbin),
        "WORKLINK_REPO": str(repo),
        "WORKLINK_MAX_CONCURRENT": "1",
        "STATE_DIR": str(ambient_state_dir),
        "POLLER_NAME": "different-poller",
    }
    monkeypatch.setenv("STATE_DIR", str(ambient_state_dir))
    monkeypatch.setenv("POLLER_NAME", "different-poller")
    monkeypatch.setenv("WORKLINK_RUN_LOG", str(log_path))
    orchestrator._record_run_failure(
        home=home,
        issue_id=201,
        attempt=None,
        exit_status=1,
        error="ValueError: bad config token=top-secret",
        autonomous=True,
    )

    failed_tick = tmp_path / "failed-poller-tick.py"
    failed_tick.write_text(
        "import runpy\n"
        "try:\n"
        f"    runpy.run_path({str(POLLER)!r}, run_name='__main__')\n"
        "except SystemExit:\n"
        "    pass\n"
        "raise SystemExit(1)\n",
        encoding="utf-8",
    )
    failed = subprocess.run(
        [sys.executable, str(failed_tick)],
        cwd=tmp_path,
        env={**os.environ, **env, "POLLER_TIMEOUT_SECONDS": "10.1"},
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert failed.returncode == 1
    first = [json.loads(line) for line in failed.stdout.splitlines() if line.strip()]
    alerts = [e for e in first if str(e.get("delivery_key", "")).startswith("worklink-run-failure:")]
    assert len(alerts) == 1
    assert alerts[0]["issue_id"] == 201
    assert alerts[0]["log"] == str(log_path)
    assert alerts[0]["terminal_error"] == "ValueError: bad config token=[REDACTED]"
    assert alerts[0]["source_id"] == alerts[0]["delivery_key"]
    assert "signal" not in alerts[0]
    assert alerts[0]["poller"] == "worklink-ready-queue"
    assert not [e for e in first if e.get("signal") == "worklink_dispatched"]
    assert not ambient_state_dir.exists()
    assert load_failure_state(state_dir)["issues"]["201"]["notified_signatures"] == []

    second = _run_poller(tmp_path, env)
    retried = [e for e in second if str(e.get("delivery_key", "")).startswith("worklink-run-failure:")]
    assert len(retried) == 1
    assert retried[0]["delivery_key"] == alerts[0]["delivery_key"]
    assert load_failure_state(state_dir)["issues"]["201"]["notified_signatures"] == []

    _write_delivery_receipt(state_dir, alerts[0]["delivery_key"])
    delivered = _run_poller(tmp_path, env)
    assert not [e for e in delivered if str(e.get("delivery_key", "")).startswith("worklink-run-failure:")]
    assert not [e for e in second if e.get("signal") == "worklink_dispatched"]

    orchestrator._record_run_failure(
        home=home,
        issue_id=201,
        attempt=None,
        exit_status=1,
        error="RuntimeError: a distinct failure",
        autonomous=True,
    )
    distinct = _run_poller(tmp_path, env)
    distinct_alerts = [
        e for e in distinct if str(e.get("delivery_key", "")).startswith("worklink-run-failure:")
    ]
    assert len(distinct_alerts) == 1
    assert distinct_alerts[0]["terminal_error"] == "RuntimeError: a distinct failure"
    _write_delivery_receipt(state_dir, distinct_alerts[0]["delivery_key"])

    state = load_failure_state(state_dir)
    state["issues"]["201"]["retry_after"] = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
    save_failure_state(state_dir, state)
    record_success(state_dir, 201)
    recovered = _run_poller(tmp_path, env)
    assert [e["issue_id"] for e in recovered if e.get("signal") == "worklink_dispatched"] == [201]


def test_poller_dispatches_only_after_failure_alert_is_durably_acked(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Dispatch-before-ack reintroduces #1361 and must fail this named test."""
    home = tmp_path / "home"
    home.mkdir()
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("WORKLINK_REPO", str(repo))
    poller = _load_poller_module()
    alert = {
        "prompt": "diagnose current incident",
        "issue_id": 201,
        "error_signature": "failed-201",
        "failure_occurrence_id": "occurrence-201",
    }
    with poller.failure_state_transaction(dispatch_failure_state_dir(home)) as state:
        state["issues"]["201"] = {
            "active": True, "signature": alert["error_signature"],
            "occurrence_id": alert["failure_occurrence_id"], "notified_signatures": [],
        }
    order: list[str] = []
    receipt = False

    monkeypatch.setattr(poller, "BackendRegistry", lambda _config: None)
    monkeypatch.setattr(poller.WorklinkConfig, "load", lambda _path: object())
    monkeypatch.setattr(poller, "pending_failure_alerts", lambda _state: ({201}, [alert]))

    def emit(event: dict) -> None:
        nonlocal receipt
        if event.get("prompt"):
            order.append("alert-emitted")

    monkeypatch.setattr(poller, "_emit", emit)
    monkeypatch.setattr(
        poller, "delivery_receipt_exists", lambda _state, _key: receipt
    )
    monkeypatch.setattr(
        poller,
        "mark_failure_notified",
        lambda *_args: order.append("alert-durably-acked"),
    )
    monkeypatch.setattr(poller, "consume_worklink_budget_continuations", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(
        poller,
        "_active_lock_issue_ids",
        lambda _home: order.append("ready-scan") or set(),
    )
    monkeypatch.setattr(
        poller,
        "_worklink_dispatch_plan",
        lambda *_args, **_kwargs: (
            [poller.DispatchItem(201, "leaf"), poller.DispatchItem(202, "leaf")],
            2,
            0,
            0,
            set(),
            [],
        ),
    )
    monkeypatch.setattr(poller, "_configured_cap", lambda _home: 2)
    monkeypatch.setattr(poller, "factory_max_concurrent", lambda: 1)
    monkeypatch.setattr(
        poller,
        "_dispatch",
        lambda **kwargs: order.append(f"dispatch-{kwargs['item'].issue_id}") or True,
    )

    assert poller.main() == 0
    assert order == ["alert-emitted"]
    receipt = True
    assert poller.main() == 0
    assert order == [
        "alert-emitted",
        "alert-durably-acked",
        "ready-scan",
        "dispatch-202",
    ]


def test_poller_reports_scan_when_alert_delivery_leaves_insufficient_budget(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    poller = _load_poller_module()
    alert = {
        "prompt": "diagnose current incident",
        "issue_id": 201,
        "error_signature": "failed-201",
        "failure_occurrence_id": "occurrence-201",
    }
    with poller.failure_state_transaction(dispatch_failure_state_dir(home)) as state:
        state["issues"]["201"] = {
            "active": True, "signature": alert["error_signature"],
            "occurrence_id": alert["failure_occurrence_id"], "notified_signatures": [],
        }
    events: list[dict] = []
    receipt = False

    class SpentAfterDelivery:
        def hard_exhausted(self) -> bool:
            return False

        def hard_remaining(self) -> float:
            return 1.0

        def affords_ready_scan(self) -> bool:
            return False

    monkeypatch.setattr(poller, "TickBudget", SpentAfterDelivery)
    monkeypatch.setattr(poller, "BackendRegistry", lambda _config: None)
    monkeypatch.setattr(poller.WorklinkConfig, "load", lambda _path: object())
    monkeypatch.setattr(poller, "pending_failure_alerts", lambda _state: ({201}, [alert]))

    def emit(event: dict) -> None:
        nonlocal receipt
        events.append(event.copy())

    monkeypatch.setattr(poller, "_emit", emit)
    monkeypatch.setattr(poller, "delivery_receipt_exists", lambda _state, _key: receipt)
    monkeypatch.setattr(poller, "mark_failure_notified", lambda *_args: None)
    monkeypatch.setattr(poller, "consume_worklink_budget_continuations", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(
        poller,
        "_active_lock_issue_ids",
        lambda _home: pytest.fail("ready scan started without enough budget"),
    )

    assert poller.main() == 0
    assert events[0]["prompt"] == "diagnose current incident"
    assert events[1]["signal"] == "worklink_ready_scan"
    assert events[-1]["dispatched"] == 0
    assert "prompt emitted" in events[-1]["reason"]


def test_epic_dispatch_backoff_prevents_attempt_each_poll_cycle(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    repo = tmp_path / "repo"
    repo.mkdir()
    state_dir = dispatch_failure_state_dir(home)
    record_failure(
        state_dir,
        issue_id=100,
        attempt=1,
        exit_status=1,
        error="deterministic epic failure",
        log_path=None,
    )
    env = {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(
            _fake_chainlink_script(
                tmp_path,
                ready=[100],
                epics=[100],
                actionable=[100],
                active_locks=[],
            )
        ),
        "WORKLINK_RUN_BIN": sys.executable + " " + str(_fake_run_bin(tmp_path)),
        "WORKLINK_REPO": str(repo),
        "MIMIR_FACTORY_EPICS_ENABLED": "true",
    }

    first = _run_poller(tmp_path, env)
    second = _run_poller(tmp_path, env)

    assert not [event for event in first if event.get("signal") == "worklink_dispatched"]
    assert not [event for event in second if event.get("signal") == "worklink_dispatched"]
    assert not (tmp_path / "dispatched.txt").exists()


def test_poller_stops_after_emitting_when_later_failure_ack_errors(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    poller = _load_poller_module()
    first = {
        "prompt": "first incident",
        "issue_id": 201,
        "error_signature": "first-signature",
        "failure_occurrence_id": "first-occurrence",
    }
    second = {
        "prompt": "second incident",
        "issue_id": 202,
        "error_signature": "second-signature",
        "failure_occurrence_id": "second-occurrence",
    }
    with poller.failure_state_transaction(dispatch_failure_state_dir(home)) as state:
        for alert in (first, second):
            state["issues"][str(alert["issue_id"])] = {
                "active": True, "signature": alert["error_signature"],
                "occurrence_id": alert["failure_occurrence_id"], "notified_signatures": [],
            }
    emitted: list[dict] = []
    continuation_called = False

    # This test owns the failure-ack path, not the wall-clock tick budget.
    # Under a loaded full suite the real budget can expire before the first
    # alert is emitted, bypassing the ack failure being exercised here.
    monkeypatch.setattr(poller, "TickBudget", lambda: SimpleNamespace(hard_exhausted=lambda: False))
    monkeypatch.setattr(poller, "pending_failure_alerts", lambda _state_dir: ({201, 202}, [first, second]))
    monkeypatch.setattr(
        poller,
        "delivery_receipt_exists",
        lambda _state_dir, key: key.endswith("second-signature:second-occurrence"),
    )
    monkeypatch.setattr(
        poller,
        "mark_failure_notified",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(OSError("ack failed")),
    )
    monkeypatch.setattr(poller, "_emit", lambda event: emitted.append(event.copy()))

    def consume(*_args, **_kwargs):
        nonlocal continuation_called
        continuation_called = True
        return []

    monkeypatch.setattr(poller, "consume_worklink_budget_continuations", consume)

    assert poller.main() == 0
    assert emitted[0]["prompt"] == "first incident"
    assert [event["signal"] for event in emitted[1:]] == [
        "worklink_dispatch_failure_state_error",
    ]
    assert emitted[0]["delivery_key"].endswith("first-signature:first-occurrence")
    assert continuation_called is False


def test_failure_alert_is_not_deduped_until_delivery_is_recorded(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    entry = record_failure(
        state_dir,
        issue_id=201,
        attempt=None,
        exit_status=1,
        error="ValueError: persistent config failure",
        log_path=None,
    )

    first_backoff, first_alerts = pending_failure_alerts(state_dir)
    second_backoff, second_alerts = pending_failure_alerts(state_dir)
    assert first_backoff == second_backoff == {201}
    assert len(first_alerts) == len(second_alerts) == 1

    mark_failure_notified(
        state_dir, 201, entry["signature"], entry["occurrence_id"]
    )
    _, delivered_alerts = pending_failure_alerts(state_dir)
    assert delivered_alerts == []


def test_fenced_leaf_reminders_are_receipted_per_occurrence_and_interval(tmp_path, monkeypatch):
    from mimir_cultivate.worklink import dispatch_failures as failures
    from mimir_cultivate.worklink.poller_hooks import report_live_delivery_receipts
    import hashlib

    poller = _load_poller_module()
    emitted = []
    monkeypatch.setattr(poller, "_emit", emitted.append)
    budget = poller.TickBudget()
    state_dir = dispatch_failure_state_dir(tmp_path)
    started = datetime.now(UTC)
    clock = [started]

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock[0].astimezone(tz)

    monkeypatch.setattr(failures, "datetime", Clock)

    def incident():
        return record_failure(state_dir, issue_id=201, attempt=1, exit_status=124,
                              error="Builder timeout", log_path="/run.log", preserved_ref="refs/worklink/201/1")

    def scan():
        return pending_failure_alerts(state_dir, reminder_issue_ids={201})[1]

    def ack(entry):
        mark_failure_notified(state_dir, 201, entry["signature"], entry["occurrence_id"])

    entry = incident()
    ack(entry)
    clock[0] = started + timedelta(hours=4, seconds=-1)
    assert scan() == []
    clock[0] += timedelta(seconds=1)
    reminder, = scan()
    assert reminder["reminder_interval"] == 1
    assert "operator_alert" in reminder["prompt"]
    assert scan() == [reminder]
    stale_interval = {**reminder, "reminder_interval": 2}

    def intervention(item):
        return failures.is_dispatch_failure_intervention(
            SimpleNamespace(trigger="poller", extra={"poller_name": failures.POLLER_NAME, "items": [item]}),
        )

    assert intervention(reminder)
    assert not intervention(stale_interval)
    invalid_interval = {
        **reminder, "reminder_interval": True,
        "delivery_key": reminder["delivery_key"].removesuffix(":1") + ":True",
    }
    assert not intervention(invalid_interval)
    poller._deliver_failure_alerts(state_dir, [stale_interval, reminder], budget)
    assert emitted == [reminder]
    key = reminder["delivery_key"]
    _write_delivery_receipt(state_dir, key)
    live_receipts = []
    report_live_delivery_receipts(state_dir, tmp_path, live_receipts.extend)
    assert live_receipts == [hashlib.sha256(key.encode()).hexdigest()]
    poller._deliver_failure_alerts(state_dir, scan(), budget)
    poller._deliver_failure_alerts(state_dir, [reminder], budget)
    assert scan() == []
    assert emitted == [reminder]

    clock[0] = started + timedelta(hours=8)
    second, = scan()
    assert second["delivery_key"] != key
    failures.clear_operator_incident(state_dir, 201, reason="resolved")
    assert scan() == []
    replacement = incident()
    assert replacement["occurrence_id"] != entry["occurrence_id"]
    ack(replacement)
    clock[0] += timedelta(hours=4)
    again, = scan()
    assert again["delivery_key"] not in {key, second["delivery_key"]}
    poller._deliver_failure_alerts(state_dir, [second], budget)
    assert emitted == [reminder]


def test_stopping_fenced_leaf_suppresses_queued_and_future_reminders(tmp_path, monkeypatch):
    from mimir_cultivate.worklink.control import stop_worklink

    poller = _load_poller_module()
    emitted = []
    monkeypatch.setattr(poller, "_emit", emitted.append)
    state_dir = dispatch_failure_state_dir(tmp_path)
    failed_at = datetime.now(UTC) - timedelta(hours=5)
    entry = record_failure(state_dir, issue_id=201, attempt=1, exit_status=124, error="Builder timeout",
                           log_path=None, now=failed_at)
    mark_failure_notified(state_dir, 201, entry["signature"], entry["occurrence_id"], now=failed_at)
    _, alerts = pending_failure_alerts(state_dir, reminder_issue_ids={201})
    assert len(alerts) == 1

    def run(args):
        return subprocess.CompletedProcess(args, 0, '{"status":"open","labels":["worklink:blocked"]}', "")

    assert stop_worklink(tmp_path, 201, runner=run).stopped
    poller._deliver_failure_alerts(state_dir, alerts, poller.TickBudget())
    assert emitted == []
    assert pending_failure_alerts(state_dir, reminder_issue_ids={201}) == ({201}, [])


def test_transient_preclaim_git_contention_does_not_enter_backoff(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    entry = record_failure(
        state_dir,
        issue_id=201,
        attempt=None,
        exit_status=1,
        error=(
            "fatal: Unable to create '/repo/.git/index.lock': File exists.\n"
            "Another git process seems to be running in this repository."
        ),
        log_path=None,
    )

    assert entry["transient_contention"] is True
    assert load_failure_state(state_dir)["issues"] == {}


def test_stale_delivery_ack_does_not_suppress_new_same_signature_failure(
    tmp_path: Path,
) -> None:
    state_dir = tmp_path / "state"
    first = record_failure(
        state_dir,
        issue_id=201,
        attempt=None,
        exit_status=1,
        error="ValueError: persistent config failure",
        log_path=None,
    )
    record_success(state_dir, 201)
    second = record_failure(
        state_dir,
        issue_id=201,
        attempt=None,
        exit_status=1,
        error="ValueError: persistent config failure",
        log_path=None,
    )

    mark_failure_notified(
        state_dir, 201, first["signature"], first["occurrence_id"]
    )

    assert first["occurrence_id"] != second["occurrence_id"]
    _, alerts = pending_failure_alerts(state_dir)
    assert len(alerts) == 1
    assert alerts[0]["failure_occurrence_id"] == second["occurrence_id"]


def test_failure_transaction_does_not_persist_partial_mutation(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    save_failure_state(state_dir, {"version": 1, "issues": {}})

    with pytest.raises(RuntimeError, match="abort mutation"):
        with failure_state_transaction(state_dir) as state:
            state["issues"]["201"] = {"active": True}
            raise RuntimeError("abort mutation")

    assert load_failure_state(state_dir)["issues"] == {}


def test_record_success_clears_active_failure_and_notification_history(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    entry = record_failure(
        state_dir,
        issue_id=201,
        attempt=None,
        exit_status=1,
        error="ValueError: persistent config failure",
        log_path=None,
    )
    mark_failure_notified(
        state_dir, 201, entry["signature"], entry["occurrence_id"]
    )

    record_success(state_dir, 201)

    cleared = load_failure_state(state_dir)["issues"]["201"]
    assert cleared["active"] is False
    assert cleared["consecutive"] == 0
    assert cleared["notified_signatures"] == []


@pytest.mark.skipif(not POLLER.exists(), reason="poller not present")
def test_poller_dispatches_worklink_epic_by_default(tmp_path: Path) -> None:
    """An unset factory-epics variable must dispatch via run-epic, never run."""
    home = tmp_path / "home"
    home.mkdir()
    repo = tmp_path / "repo"
    repo.mkdir()
    chainlink = _fake_chainlink_script(
        tmp_path,
        ready=[100],
        epics=[100],
        actionable=[100],
        active_locks=[],
    )
    runbin = _fake_run_bin(tmp_path)

    events = _run_poller(tmp_path, {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(chainlink),
        "WORKLINK_RUN_BIN": sys.executable + " " + str(runbin),
        "WORKLINK_REPO": str(repo),
        "WORKLINK_MAX_CONCURRENT": "3",
        "STATE_DIR": str(tmp_path / "state"),
    })

    dispatched = [e for e in events if e.get("signal") == "worklink_dispatched"]
    assert [(e["issue_id"], e["mode"]) for e in dispatched] == [(100, "epic")]
    expected = [f"worklink run-epic 100 --home {home} --repo {repo} --autonomous"]
    assert _wait_for_dispatch_lines(tmp_path, expected) == expected
    assert not [e for e in events if e.get("kind") == "worklink_factory_epics_disabled"]


@pytest.mark.parametrize("value,enabled", [
    (None, True), ("", True), ("1", True), ("true", True), ("unexpected", True),
    ("0", False), ("false", False), ("no", False), ("off", False), (" OFF ", False),
])
def test_poller_factory_epics_only_explicit_false_disables(monkeypatch, value, enabled):
    poller = _load_poller_module()
    if value is None:
        monkeypatch.delenv("MIMIR_FACTORY_EPICS_ENABLED", raising=False)
    else:
        monkeypatch.setenv("MIMIR_FACTORY_EPICS_ENABLED", value)
    assert poller._factory_epics_enabled() is enabled


def test_poller_disabled_factory_epics_notice_once_per_set_keeps_leaf_cap(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    repo = tmp_path / "repo"
    repo.mkdir()
    chainlink = _fake_chainlink_script(
        tmp_path,
        ready=[100, 101, 102, 103, 104, 201, 202],
        epics=[100, 101, 102, 103, 104, 105],
        blocked=[101],
        actionable=[100, 101, 102, 104, 105, 201, 202],
        active_locks=[104],
    )
    env = {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(chainlink),
        "WORKLINK_RUN_BIN": sys.executable + " " + str(_fake_run_bin(tmp_path)),
        "WORKLINK_REPO": str(repo),
        "WORKLINK_MAX_CONCURRENT": "1",
        "MIMIR_FACTORY_EPICS_ENABLED": "0",
    }
    first = _run_poller(tmp_path, env)
    notices = [e for e in first if e.get("kind") == "worklink_factory_epics_disabled"]
    assert len(notices) == 1
    notice = notices[0]
    assert notice["issue_ids"] == [100, 102]
    assert all(text in notice["prompt"] for text in (
        "#100", "#102", "Factory epics are disabled", "MIMIR_FACTORY_EPICS_ENABLED",
        "--no-factory-epics", "operator_alert",
    ))
    assert notice["source_id"] == notice["delivery_key"]
    # Like failure alerts, a lost delivery retries with the same identity.
    retry = _run_poller(tmp_path, env)
    assert [e["delivery_key"] for e in retry if e.get("kind") == notice["kind"]] == [
        notice["delivery_key"],
    ]
    state_dir = dispatch_failure_state_dir(home)
    _write_delivery_receipt(state_dir, notice["delivery_key"])
    second = _run_poller(tmp_path, env)
    assert not [e for e in second if e.get("kind") == notice["kind"]]
    # Once acknowledged, reclaiming the receipt cannot re-alert this set.
    for receipt in (state_dir / ".delivery-receipts").iterdir():
        receipt.unlink()
    third = _run_poller(tmp_path, env)
    assert not [e for e in third if e.get("kind") == notice["kind"]]
    for events in (first, retry, second, third):
        assert [(e["mode"], e["issue_id"]) for e in events
                if e.get("signal") == "worklink_dispatched"] == [("leaf", 201)]
        scan = [e for e in events if e.get("signal") == "worklink_ready_scan"][-1]
        assert scan["ready_count"] == 2
        assert scan["labeled_ready_count"] == 7
        assert scan["blocked_ready_count"] == 1
        assert scan["label_blocked_ready_count"] == 1
        assert scan["actionable_epic_count"] == 6  # Preserve the existing field's meaning.
        assert scan["backed_off"] == 0

    _fake_chainlink_script(tmp_path, ready=[100, 105], epics=[100, 105])
    changed = _run_poller(tmp_path, env)
    changed_notices = [e for e in changed if e.get("kind") == notice["kind"]]
    assert len(changed_notices) == 1
    assert changed_notices[0]["issue_ids"] == [100, 105]
    assert changed_notices[0]["delivery_key"] != notice["delivery_key"]


def test_poller_disabled_factory_epics_notice_clears_when_enabled_or_empty(tmp_path, monkeypatch):
    poller = _load_poller_module()
    events = []
    monkeypatch.setattr(poller, "_emit", events.append)
    monkeypatch.setenv("MIMIR_FACTORY_EPICS_ENABLED", "0")
    poller._deliver_disabled_epic_notice(tmp_path, [100])
    assert len(events) == 1
    poller._deliver_disabled_epic_notice(tmp_path, [])
    assert "disabled_factory_epics" not in load_failure_state(tmp_path)
    monkeypatch.delenv("MIMIR_FACTORY_EPICS_ENABLED")
    poller._deliver_disabled_epic_notice(tmp_path, [100])
    assert len(events) == 1
    assert "disabled_factory_epics" not in load_failure_state(tmp_path)


@pytest.mark.skipif(not POLLER.exists(), reason="poller not present")
def test_poller_dispatches_only_ready_epic_when_factory_epics_enabled(tmp_path: Path) -> None:
    """The ready label arms epic dispatch just as it arms leaf dispatch."""
    home = tmp_path / "home"
    home.mkdir()
    repo = tmp_path / "repo"
    repo.mkdir()
    chainlink = _fake_chainlink_script(
        tmp_path,
        ready=[100],
        epics=[100, 101],
        actionable=[100, 101],
        active_locks=[],
    )
    runbin = _fake_run_bin(tmp_path)

    events = _run_poller(tmp_path, {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(chainlink),
        "WORKLINK_RUN_BIN": sys.executable + " " + str(runbin),
        "WORKLINK_REPO": str(repo),
        "WORKLINK_MAX_CONCURRENT": "3",
        "STATE_DIR": str(tmp_path / "state"),
        "MIMIR_FACTORY_EPICS_ENABLED": "true",
    })

    dispatched = [e for e in events if e.get("signal") == "worklink_dispatched"]
    assert len(dispatched) == 1
    assert dispatched[0]["issue_id"] == 100
    assert dispatched[0]["mode"] == "epic"
    assert 101 not in [event.get("issue_id") for event in dispatched]


@pytest.mark.skipif(not POLLER.exists(), reason="poller not present")
def test_poller_excludes_worklink_blocked_from_leaf_and_epic_dispatch(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    repo = tmp_path / "repo"
    repo.mkdir()
    chainlink = _fake_chainlink_script(
        tmp_path,
        ready=[100, 101, 200, 201],
        epics=[100, 101],
        blocked=[100, 200],
        actionable=[100, 101, 200, 201],
        active_locks=[],
    )
    runbin = _fake_run_bin(tmp_path)

    events = _run_poller(tmp_path, {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(chainlink),
        "WORKLINK_RUN_BIN": sys.executable + " " + str(runbin),
        "WORKLINK_REPO": str(repo),
        "WORKLINK_MAX_CONCURRENT": "3",
        "STATE_DIR": str(tmp_path / "state"),
        "MIMIR_FACTORY_EPICS_ENABLED": "true",
    })

    dispatched = [
        (event["mode"], event["issue_id"])
        for event in events
        if event.get("signal") == "worklink_dispatched"
    ]
    assert dispatched == [("leaf", 201), ("epic", 101)]
    scan = [
        event for event in events if event.get("signal") == "worklink_ready_scan"
    ][-1]
    assert scan["labeled_ready_count"] == 4
    assert scan["blocked_ready_count"] == 0
    assert scan["label_blocked_ready_count"] == 2


def test_poller_keeps_bare_ready_leaf_on_per_leaf_run(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    repo = tmp_path / "repo"
    repo.mkdir()
    chainlink = _fake_chainlink_script(
        tmp_path,
        ready=[201],
        epics=[],
        actionable=[201],
        active_locks=[],
    )
    runbin = _fake_run_bin(tmp_path)

    events = _run_poller(tmp_path, {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(chainlink),
        "WORKLINK_RUN_BIN": sys.executable + " " + str(runbin),
        "WORKLINK_REPO": str(repo),
        "WORKLINK_MAX_CONCURRENT": "1",
        "STATE_DIR": str(tmp_path / "state"),
    })

    dispatched = [e for e in events if e.get("signal") == "worklink_dispatched"]
    assert [(e["mode"], e["issue_id"]) for e in dispatched] == [("leaf", 201)]
    expected_lines = [
        f"worklink run 201 --home {home} --repo {repo} --autonomous"
    ]
    assert _wait_for_dispatch_lines(tmp_path, expected_lines) == expected_lines


@pytest.mark.skipif(not POLLER.exists(), reason="poller not present")
def test_poller_skips_leaf_under_active_epic_lock(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    repo = tmp_path / "repo"
    repo.mkdir()
    chainlink = _fake_chainlink_script(
        tmp_path,
        ready=[101, 201],
        epics=[100],
        parents={101: 100},
        actionable=[101, 201],
        active_locks=[100],
    )
    runbin = _fake_run_bin(tmp_path)

    events = _run_poller(tmp_path, {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(chainlink),
        "WORKLINK_RUN_BIN": sys.executable + " " + str(runbin),
        "WORKLINK_REPO": str(repo),
        "WORKLINK_MAX_CONCURRENT": "3",
        "STATE_DIR": str(tmp_path / "state"),
    })

    dispatched = [e for e in events if e.get("signal") == "worklink_dispatched"]
    assert [(e["mode"], e["issue_id"]) for e in dispatched] == [("leaf", 201)]


@pytest.mark.skipif(not POLLER.exists(), reason="poller not present")
def test_poller_filters_worklink_ready_through_chainlink_actionable_set(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    repo = tmp_path / "repo"
    repo.mkdir()
    chainlink = _fake_chainlink_script(
        tmp_path,
        ready=[201, 202, 203],
        actionable=[101, 201, 203],
        active_locks=[],
    )
    runbin = _fake_run_bin(tmp_path)

    events = _run_poller(tmp_path, {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(chainlink),
        "WORKLINK_RUN_BIN": sys.executable + " " + str(runbin),
        "WORKLINK_REPO": str(repo),
        "WORKLINK_MAX_CONCURRENT": "3",
        "STATE_DIR": str(tmp_path / "state"),
    })

    dispatched = [e for e in events if e.get("signal") == "worklink_dispatched"]
    assert [e["issue_id"] for e in dispatched] == [201, 203]
    assert 202 not in [e["issue_id"] for e in dispatched]
    scan = [e for e in events if e.get("signal") == "worklink_ready_scan"][-1]
    assert scan["ready_count"] == 2
    assert scan["labeled_ready_count"] == 3
    assert scan["blocked_ready_count"] == 1


@pytest.mark.skipif(not POLLER.exists(), reason="poller not present")
def test_poller_leaves_blocked_worklink_ready_issues_untouched(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    repo = tmp_path / "repo"
    repo.mkdir()
    chainlink = _fake_chainlink_script(
        tmp_path, ready=[301, 302], actionable=[999], active_locks=[]
    )

    events = _run_poller(tmp_path, {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(chainlink),
        "WORKLINK_REPO": str(repo),
        "WORKLINK_MAX_CONCURRENT": "2",
        "STATE_DIR": str(tmp_path / "state"),
    })

    assert not [e for e in events if e.get("signal") == "worklink_dispatched"]
    assert not (tmp_path / "dispatched.txt").exists()
    scan = [e for e in events if e.get("signal") == "worklink_ready_scan"][-1]
    assert scan["ready_count"] == 0
    assert scan["labeled_ready_count"] == 2
    assert scan["blocked_ready_count"] == 2


@pytest.mark.skipif(not POLLER.exists(), reason="poller not present")
def test_poller_dispatches_worklink_ready_after_blocker_closes(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    repo = tmp_path / "repo"
    repo.mkdir()
    # Simulates Chainlink's closed-blocker behavior: the issue remains labeled
    # worklink:ready and appears in `issue ready` once its blocker closes.
    chainlink = _fake_chainlink_script(
        tmp_path, ready=[401], actionable=[401], active_locks=[]
    )
    runbin = _fake_run_bin(tmp_path)

    events = _run_poller(tmp_path, {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(chainlink),
        "WORKLINK_RUN_BIN": sys.executable + " " + str(runbin),
        "WORKLINK_REPO": str(repo),
        "WORKLINK_MAX_CONCURRENT": "2",
        "STATE_DIR": str(tmp_path / "state"),
    })

    assert [
        e.get("issue_id") for e in events if e.get("signal") == "worklink_dispatched"
    ] == [401]
    scan = [e for e in events if e.get("signal") == "worklink_ready_scan"][-1]
    assert scan["ready_count"] == 1
    assert scan["labeled_ready_count"] == 1
    assert scan["blocked_ready_count"] == 0


@pytest.mark.skipif(not POLLER.exists(), reason="poller not present")
def test_poller_no_dispatch_when_cap_reached(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    chainlink = _fake_chainlink_script(tmp_path, ready=[201], active_locks=[100, 101])
    events = _run_poller(tmp_path, {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(chainlink),
        "WORKLINK_REPO": str(home),
        "WORKLINK_MAX_CONCURRENT": "2",
        "STATE_DIR": str(tmp_path / "state"),
    })
    assert not [e for e in events if e.get("signal") == "worklink_dispatched"]
    scan = [e for e in events if e.get("signal") == "worklink_ready_scan"][-1]
    assert scan["slots"] == 0




@pytest.mark.skipif(not POLLER.exists(), reason="poller not present")
def test_poller_accepts_chainlink_ready_text_when_json_flag_is_ignored(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    repo = tmp_path / "repo"
    repo.mkdir()
    script = tmp_path / "chainlink"
    script.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        "a = sys.argv[1:]\n"
        "if a[:2] == ['locks','list']:\n"
        "    print(json.dumps({'version': 1, 'locks': {}}))\n"
        "    sys.exit(0)\n"
        "if a[:2] == ['issue','ready']:\n"
        "    print('Ready issues (no blockers):')\n"
        "    print('  #201  high     unblocked worklink leaf')\n"
        "    print('  #203  medium   another unblocked leaf')\n"
        "    sys.exit(0)\n"
        "if a[:2] == ['issue','list']:\n"
        "    label = a[a.index('--label')+1] if '--label' in a else ''\n"
        "    ids = [201, 202, 203] if label == 'worklink:ready' else []\n"
        "    print(json.dumps([{'id': i} for i in ids]))\n"
        "    sys.exit(0)\n"
        "sys.exit(1)\n",
        encoding="utf-8",
    )
    script.chmod(0o755)
    runbin = _fake_run_bin(tmp_path)

    events = _run_poller(tmp_path, {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(script),
        "WORKLINK_RUN_BIN": sys.executable + " " + str(runbin),
        "WORKLINK_REPO": str(repo),
        "WORKLINK_MAX_CONCURRENT": "3",
        "STATE_DIR": str(tmp_path / "state"),
    })

    dispatched = [e for e in events if e.get("signal") == "worklink_dispatched"]
    assert [e["issue_id"] for e in dispatched] == [201, 203]
    scan = [e for e in events if e.get("signal") == "worklink_ready_scan"][-1]
    assert scan["ready_count"] == 2
    assert scan["labeled_ready_count"] == 3
    assert scan["blocked_ready_count"] == 1


@pytest.mark.parametrize(
    ("stdout", "returncode", "error", "expected"),
    [
        pytest.param("No ready issues.\n", 0, None, [], id="empty-text"),
        pytest.param(" \n No ready issues. \n", 0, None, [], id="empty-text-whitespace"),
        pytest.param(
            "Ready issues (no blockers):\n  #201 high first\n  #203 medium second\n",
            0, None, [201, 203], id="populated-text",
        ),
        pytest.param("[]", 0, None, [], id="empty-json"),
        pytest.param('[{"id": 201}, {"id": 203}]', 0, None, [201, 203], id="populated-json"),
        pytest.param("Tracker unavailable\n", 0, None, None, id="unrecognised-text"),
        pytest.param("Error: No ready issues.\n", 0, None, None, id="embedded-empty-text"),
        pytest.param("Ready issues (no blockers):\n", 0, None, None, id="header-only"),
        pytest.param("", 0, None, None, id="no-output"),
        pytest.param(" \n", 0, None, None, id="blank-output"),
        pytest.param("No ready issues.\n", 1, None, None, id="nonzero-empty-text"),
        pytest.param("#201 ready\n", 1, None, None, id="nonzero-populated-text"),
        pytest.param("[]", 1, None, None, id="nonzero-json"),
        pytest.param("", 0, subprocess.TimeoutExpired("chainlink", 5), None, id="timeout"),
        pytest.param("", 0, OSError("chainlink unavailable"), None, id="oserror"),
    ],
)
def test_poller_actionable_ready_read_and_degraded_event(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    stdout: str, returncode: int, error: Exception | None, expected: list[int] | None,
) -> None:
    """A failed actionable read degrades; a recognised empty queue does not."""
    poller = _load_poller_module()
    (tmp_path / "worklink.yaml").write_text("defaults:\n  max_concurrent: 3\n", encoding="utf-8")
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setenv("WORKLINK_REPO", str(tmp_path / "repo"))
    monkeypatch.setenv("STATE_DIR", str(tmp_path / "state"))
    monkeypatch.delenv("MIMIR_FACTORY_EPICS_ENABLED", raising=False)
    events, launched = [], []
    monkeypatch.setattr(poller, "_emit", events.append)
    monkeypatch.setattr(poller, "launch_detached_worklink", lambda **kwargs: launched.append(kwargs))

    def run(args, **kwargs):
        assert kwargs["cwd"] == str(tmp_path)
        assert kwargs["timeout"] == poller._CHAINLINK_READ_TIMEOUT_SECONDS
        if args[1:] == ["issue", "ready", "--json"]:
            if error is not None:
                raise error
            return cp(returncode=returncode, stdout=stdout)
        if args[1:] == ["locks", "list", "--json"]:
            return cp(stdout='{"locks": {}}')
        assert args[1:3] == ["issue", "list"]
        label = args[args.index("--label") + 1]
        # Even labeled issues must not dispatch when the actionable queue is empty
        # or unreadable; the populated response must still filter out issue 202.
        ids = [201, 202, 203] if label == poller.READY_LABEL else []
        return cp(stdout=json.dumps([{"id": issue_id} for issue_id in ids]))

    monkeypatch.setattr(poller.subprocess, "run", run)
    assert poller._actionable_issue_ids(tmp_path) == expected
    assert poller.main() == 0
    degraded = [event for event in events if event.get("signal") == "worklink_poller_degraded"]
    scans = [event for event in events if event.get("signal") == "worklink_ready_scan"]
    dispatched = [event["issue_id"] for event in events if event.get("signal") == "worklink_dispatched"]
    if expected is None:
        assert len(degraded) == 1
        assert not scans
    else:
        assert not degraded
        assert len(scans) == 1
        assert scans[0]["ready_count"] == len(expected)
    assert dispatched == (expected or [])
    assert [call["issue_id"] for call in launched] == (expected or [])


@pytest.mark.skipif(not POLLER.exists(), reason="poller not present")
def test_poller_fails_closed_when_chainlink_errors(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    # a chainlink shim that always errors → poller can't read the queue
    script = tmp_path / "chainlink"
    script.write_text("#!/usr/bin/env python3\nimport sys\nsys.exit(1)\n", encoding="utf-8")
    script.chmod(0x755)
    events = _run_poller(tmp_path, {
        "MIMIR_HOME": str(home),
        "CHAINLINK_BIN": str(script),
        "WORKLINK_REPO": str(home),
        "WORKLINK_MAX_CONCURRENT": "2",
        "STATE_DIR": str(tmp_path / "state"),
    })
    assert any(e.get("signal") == "worklink_poller_degraded" for e in events)
    assert not [e for e in events if e.get("signal") == "worklink_dispatched"]


# ── chainlink #844: merged PR -> close worklink:review ───────────────────


def test_normalize_pr_url() -> None:
    assert autonomy._normalize_pr_url("https://github.com/owner/repo/pull/123") == "https://github.com/owner/repo/pull/123"
    assert autonomy._normalize_pr_url("https://github.com/Owner/Repo/pull/456") == "https://github.com/owner/repo/pull/456"
    assert autonomy._normalize_pr_url("http://github.com/owner/repo/pull/789") == "https://github.com/owner/repo/pull/789"
    assert autonomy._normalize_pr_url("https://github.com/owner/repo/pull/123/") == "https://github.com/owner/repo/pull/123"
    assert autonomy._normalize_pr_url("not-a-url") is None
    assert autonomy._normalize_pr_url(None) is None
    assert autonomy._normalize_pr_url("") is None


def test_find_latest_attempt_from_comments() -> None:
    comments = [
        "WORKLINK_EVIDENCE issue=740 attempt=1 status=completed",
        "WORKLINK_CLAIM {\"issue_id\": 740, \"attempt\": 1",
        "WORKLINK_EVIDENCE issue=740 attempt=2 status=completed",
    ]
    assert autonomy._find_latest_attempt_from_comments(comments) == 2


def test_find_latest_attempt_from_comments_none() -> None:
    assert autonomy._find_latest_attempt_from_comments([]) is None
    assert autonomy._find_latest_attempt_from_comments(["some other comment"]) is None


def test_find_pr_url_from_comments() -> None:
    comments = [
        "WORKLINK_EVIDENCE issue=740 attempt=1 status=completed pr_url=None",
        "WORKLINK_EVIDENCE issue=740 attempt=2 status=completed review_ready=true pr_url=https://github.com/owner/repo/pull/1029",
    ]
    assert autonomy._find_pr_url_from_comments(comments) == "https://github.com/owner/repo/pull/1029"


def test_find_pr_url_from_epic_mirror_comment() -> None:
    comments = [
        "WORKLINK_EPIC gate approved: pre_pr",
        "WORKLINK_EPIC draft PR opened: https://github.com/Owner/Repo/pull/1037",
    ]
    assert autonomy._find_pr_url_from_comments(comments) == "https://github.com/owner/repo/pull/1037"


def test_find_pr_url_from_comments_none() -> None:
    assert autonomy._find_pr_url_from_comments([]) is None
    assert autonomy._find_pr_url_from_comments(["no pr url here"]) is None


class FakeGh:
    """Fake gh CLI that returns canned PR merge state."""

    def __init__(
        self,
        pr_states: dict[str, dict],
    ) -> None:
        self.pr_states = pr_states
        self.calls: list[list[str]] = []

    def __call__(self, args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        args = list(args)
        self.calls.append(args)
        if len(args) >= 3 and args[1:3] == ["pr", "view"] and "--json" in args:
            pr_num = args[3]
            repo_idx = args.index("--repo") + 1 if "--repo" in args else None
            if repo_idx and repo_idx < len(args):
                repo = args[repo_idx]
                pr_num = f"{repo}#{pr_num}"
            state = self.pr_states.get(pr_num, {})
            if not state:
                state = self.pr_states.get(args[3], {})
            data = {
                "state": state.get("state", "OPEN"),
                "mergedAt": state.get("mergedAt"),
                "mergeCommit": {"oid": state.get("mergeCommit")} if state.get("mergeCommit") else None,
            }
            return cp(stdout=json.dumps(data))
        return cp(returncode=1, stderr="unknown command")


def test_check_pr_merged_via_gh_merged() -> None:
    fake_gh = FakeGh({"owner/repo#1029": {"state": "MERGED", "mergedAt": "2026-07-05T12:00:00Z", "mergeCommit": "912e48d6abc"}})

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        return fake_gh(args)

    result = autonomy._check_pr_merged_via_gh_runner("https://github.com/owner/repo/pull/1029", runner=runner)
    assert result is not None
    assert result.merged is True
    assert result.merged_at == "2026-07-05T12:00:00Z"
    assert result.merge_commit_sha == "912e48d6abc"


def test_check_pr_merged_via_gh_open() -> None:
    fake_gh = FakeGh({"owner/repo#1035": {"state": "OPEN", "mergedAt": "null", "mergeCommit": "null"}})

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        return fake_gh(args)

    result = autonomy._check_pr_merged_via_gh_runner("https://github.com/owner/repo/pull/1035", runner=runner)
    assert result is not None
    assert result.merged is False


def test_check_pr_merged_via_gh_closed_not_merged() -> None:
    fake_gh = FakeGh({"owner/repo#1036": {"state": "CLOSED", "mergedAt": "null", "mergeCommit": "null"}})

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        return fake_gh(args)

    result = autonomy._check_pr_merged_via_gh_runner("https://github.com/owner/repo/pull/1036", runner=runner)
    assert result is not None
    assert result.merged is False


def test_check_pr_merged_via_gh_invalid_url() -> None:
    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        return cp(returncode=0, stdout="MERGED\n")

    result = autonomy._check_pr_merged_via_gh_runner("not-a-pr-url", runner=runner)
    assert result is None


def test_check_pr_merged_via_gh_error() -> None:
    def boom(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        return cp(returncode=1, stderr="gh not found")

    result = autonomy._check_pr_merged_via_gh_runner("https://github.com/owner/repo/pull/123", runner=boom)
    assert result is None


class FakeChainlinkForReview:
    """Fake chainlink for worklink:review queries."""

    def __init__(
        self,
        review_ids: list[int] = None,
        comments: dict[int, list[str]] | None = None,
        open_ids: list[int] | None = None,
    ) -> None:
        self.review_ids = review_ids or []
        self.open_ids = list(self.review_ids) if open_ids is None else open_ids
        self.comments = comments or {}
        self.calls: list[list[str]] = []

    def __call__(self, args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        args = list(args)
        self.calls.append(args)
        tail = args[1:]
        if tail[:2] == ["issue", "list"]:
            label = tail[tail.index("--label") + 1] if "--label" in tail else ""
            if not label:
                return cp(stdout=json.dumps([{"id": i} for i in self.open_ids]))
            if label == "worklink:review":
                return cp(stdout=json.dumps([{"id": i} for i in self.review_ids]))
            return cp(stdout=json.dumps([]))
        if tail[:2] == ["issue", "show"]:
            issue_id = int(tail[2])
            return cp(stdout=json.dumps({"id": issue_id, "comments": self.comments.get(issue_id, [])}))
        if tail[:2] == ["issue", "close"]:
            self.review_ids = [issue_id for issue_id in self.review_ids if issue_id != int(tail[2])]
            return cp()
        return cp()

    def names(self) -> list[str]:
        return [" ".join(c[1:4]) for c in self.calls]


def test_close_merged_chainlinks_public_wrapper_preserves_contract(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mimir_cultivate.worklink import merge_closure

    chainlink_runner = lambda args: cp()  # noqa: E731
    github_runner = lambda args: cp()  # noqa: E731
    monkeypatch.setattr(
        autonomy, "make_claims", lambda home: SimpleNamespace(runner=chainlink_runner),
    )
    captured = {}

    def reconcile(home, **kwargs):
        captured.update(home=home, **kwargs)
        return [merge_closure.ClosureOutcome(
            740,
            "https://github.com/owner/repo/pull/1029",
            "2026-07-05T12:00:00Z",
            "912e48d6",
        )]

    monkeypatch.setattr(merge_closure, "reconcile_merged_leaves", reconcile)
    result = autonomy.close_merged_chainlinks_for_home(
        tmp_path, gh_bin="trusted-gh", dry_run=True, gh_runner=github_runner,
    )
    assert result == [autonomy.MergedChainlinkResult(
        740,
        "https://github.com/owner/repo/pull/1029",
        "2026-07-05T12:00:00Z",
        "912e48d6",
    )]
    assert captured["home"] == tmp_path
    assert captured["gh_bin"] == "trusted-gh"
    assert captured["dry_run"] is True
    assert captured["chainlink_runner"] is chainlink_runner
    assert captured["gh_runner"] is github_runner
    assert callable(captured["git_runner"])


def test_close_merged_chainlinks_dry_run_without_repository_trust(tmp_path: Path) -> None:
    """Dry run mode reports what would be closed without making changes."""
    home = tmp_path / "home"
    home.mkdir()
    evidence_dir = home / "state" / "worklink" / "evidence"
    evidence_dir.mkdir(parents=True)
    (evidence_dir / "740-1.json").write_text(
        json.dumps({"issue": 740, "attempt": 1, "pr_url": "https://github.com/owner/repo/pull/1029"}),
        encoding="utf-8",
    )

    fake_gh = FakeGh({"owner/repo#1029": {"state": "MERGED", "mergedAt": "2026-07-05T12:00:00Z", "mergeCommit": "912e48d6"}})
    fake_cl = FakeChainlinkForReview(review_ids=[740])

    def make_claims_runner(home):
        return ChainlinkClaims(agent_id="test", runner=fake_cl)

    aut = autonomy
    orig_make_claims = aut.make_claims
    aut.make_claims = make_claims_runner

    try:
        results = autonomy.close_merged_chainlinks_for_home(home, dry_run=True, gh_runner=fake_gh)
    finally:
        aut.make_claims = orig_make_claims

    # The public wrapper now fails closed when the home has no declared,
    # attested repository inventory; qualification behavior is covered by the
    # dedicated merge-closure tests.
    assert results == []
    assert "issue close 740" not in fake_cl.names()


def test_close_merged_chainlinks_refuses_without_repository_trust(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    evidence_dir = home / "state" / "worklink" / "evidence"
    evidence_dir.mkdir(parents=True)
    (evidence_dir / "841-1.json").write_text(
        json.dumps({"issue": 841, "attempt": 1, "pr_url": "https://github.com/owner/repo/pull/1035"}),
        encoding="utf-8",
    )

    fake_gh = FakeGh({"owner/repo#1035": {"state": "MERGED", "mergedAt": "2026-07-06T10:00:00Z", "mergeCommit": "6026333b"}})
    fake_cl = FakeChainlinkForReview(review_ids=[841])

    def make_claims_runner(home):
        return ChainlinkClaims(agent_id="test", runner=fake_cl)

    aut = autonomy
    orig_make_claims = aut.make_claims
    aut.make_claims = make_claims_runner

    try:
        results = autonomy.close_merged_chainlinks_for_home(home, dry_run=False, gh_runner=fake_gh)
        rerun_results = autonomy.close_merged_chainlinks_for_home(home, dry_run=False, gh_runner=fake_gh)
    finally:
        aut.make_claims = orig_make_claims

    assert results == []
    assert "issue unlabel 841" not in fake_cl.names()
    assert "issue close 841" not in fake_cl.names()
    assert rerun_results == []


def test_close_merged_chainlinks_leaves_reopened_non_review_issue_untouched(
    tmp_path: Path,
) -> None:
    """Merged-PR reconciliation must not re-close an operator-reopened issue."""
    home = tmp_path / "home"
    evidence_dir = home / "state" / "worklink" / "evidence"
    evidence_dir.mkdir(parents=True)
    (evidence_dir / "849-1.json").write_text(
        json.dumps(
            {
                "issue": 849,
                "attempt": 1,
                "status": "completed",
                "pr_url": "https://github.com/owner/repo/pull/1046",
            }
        ),
        encoding="utf-8",
    )

    fake_gh = FakeGh(
        {
            "owner/repo#1046": {
                "state": "MERGED",
                "mergedAt": "2026-07-22T11:00:00Z",
                "mergeCommit": "abc8490",
            }
        }
    )
    # The unfiltered open scan sees 849, but the worklink:review query does not.
    fake_cl = FakeChainlinkForReview(review_ids=[], open_ids=[849])

    aut = autonomy
    orig_make_claims = aut.make_claims
    aut.make_claims = lambda home: ChainlinkClaims(agent_id="test", runner=fake_cl)
    try:
        results = autonomy.close_merged_chainlinks_for_home(
            home, dry_run=False, gh_runner=fake_gh
        )
    finally:
        aut.make_claims = orig_make_claims

    assert results == []
    mutating_actions = {"unlabel", "comment", "close"}
    assert not [
        call
        for call in fake_cl.calls
        if call[1:2] == ["issue"] and len(call) > 2 and call[2] in mutating_actions
    ]


def test_close_merged_chainlinks_skips_open_pr(tmp_path: Path) -> None:
    """Chainlinks with open PRs are left untouched."""
    home = tmp_path / "home"
    home.mkdir()
    evidence_dir = home / "state" / "worklink" / "evidence"
    evidence_dir.mkdir(parents=True)
    (evidence_dir / "842-1.json").write_text(
        json.dumps({"issue": 842, "attempt": 1, "status": "completed", "pr_url": "https://github.com/owner/repo/pull/1040"}),
        encoding="utf-8",
    )

    fake_gh = FakeGh({"owner/repo#1040": {"state": "OPEN", "mergedAt": "null", "mergeCommit": "null"}})
    fake_cl = FakeChainlinkForReview(review_ids=[842])

    def make_claims_runner(home):
        return ChainlinkClaims(agent_id="test", runner=fake_cl)

    aut = autonomy
    orig_make_claims = aut.make_claims
    aut.make_claims = make_claims_runner

    try:
        results = autonomy.close_merged_chainlinks_for_home(home, dry_run=False, gh_runner=fake_gh)
    finally:
        aut.make_claims = orig_make_claims

    assert results == []
    claims = ChainlinkClaims(agent_id="test", runner=fake_cl, home_path=home)
    claim = claims.claim_issue(842, labels=["worklink:ready"])
    assert claim.claimed is False
    assert claim.reason == "review_ready_evidence_exists"


def test_close_merged_chainlinks_does_not_archive_without_repository_trust(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    evidence_dir = home / "state" / "worklink" / "evidence"
    evidence_dir.mkdir(parents=True)
    evidence_path = evidence_dir / "843-1.json"
    evidence_path.write_text(
        json.dumps({"issue": 843, "attempt": 1, "status": "completed", "pr_url": "https://github.com/owner/repo/pull/1041"}),
        encoding="utf-8",
    )

    fake_gh = FakeGh({"owner/repo#1041": {"state": "CLOSED", "mergedAt": "null", "mergeCommit": "null"}})
    fake_cl = FakeChainlinkForReview(
        review_ids=[843],
        comments={843: [
            'WORKLINK_CLAIM {"issue_id": 843, "attempt": 1, "agent_id": "old", '
            '"claimed_at": "2026-07-21T10:00:00+00:00", "heartbeat_at": null}'
        ]},
    )

    def make_claims_runner(home):
        return ChainlinkClaims(agent_id="test", runner=fake_cl)

    aut = autonomy
    orig_make_claims = aut.make_claims
    aut.make_claims = make_claims_runner

    try:
        results = autonomy.close_merged_chainlinks_for_home(home, dry_run=False, gh_runner=fake_gh)
    finally:
        aut.make_claims = orig_make_claims

    assert results == []
    assert evidence_path.exists()
    assert not evidence_path.with_suffix(".json.closed-unmerged").exists()

    claims = ChainlinkClaims(agent_id="test", runner=fake_cl, home_path=home)
    claim = claims.claim_issue(
        843,
        comments=fake_cl.comments[843],
        labels=["worklink:ready"],
    )
    assert claim.claimed is False
    assert claim.reason == "review_ready_evidence_exists"


def test_close_merged_chainlinks_closed_unmerged_dry_run_keeps_evidence(tmp_path: Path) -> None:
    home = tmp_path / "home"
    evidence_dir = home / "state" / "worklink" / "evidence"
    evidence_dir.mkdir(parents=True)
    evidence_path = evidence_dir / "847-1.json"
    evidence_path.write_text(
        json.dumps({"issue": 847, "attempt": 1, "status": "completed", "pr_url": "https://github.com/owner/repo/pull/1044"}),
        encoding="utf-8",
    )
    fake_gh = FakeGh({"owner/repo#1044": {"state": "CLOSED"}})
    fake_cl = FakeChainlinkForReview(review_ids=[847])

    aut = autonomy
    orig_make_claims = aut.make_claims
    aut.make_claims = lambda home: ChainlinkClaims(agent_id="test", runner=fake_cl)
    try:
        results = autonomy.close_merged_chainlinks_for_home(home, dry_run=True, gh_runner=fake_gh)
    finally:
        aut.make_claims = orig_make_claims

    assert results == []
    assert evidence_path.exists()
    assert not evidence_path.with_suffix(".json.closed-unmerged").exists()


def test_close_merged_chainlinks_missing_trust_keeps_evidence(tmp_path: Path) -> None:
    home = tmp_path / "home"
    evidence_dir = home / "state" / "worklink" / "evidence"
    evidence_dir.mkdir(parents=True)
    evidence_path = evidence_dir / "848-1.json"
    evidence_path.write_text(
        json.dumps({"issue": 848, "attempt": 1, "status": "completed", "pr_url": "https://github.com/owner/repo/pull/1045"}),
        encoding="utf-8",
    )
    fake_cl = FakeChainlinkForReview(review_ids=[848])

    aut = autonomy
    orig_make_claims = aut.make_claims
    aut.make_claims = lambda home: ChainlinkClaims(agent_id="test", runner=fake_cl)
    try:
        results = autonomy.close_merged_chainlinks_for_home(
            home,
            gh_runner=lambda args: cp(returncode=1, stderr="network failure"),
        )
    finally:
        aut.make_claims = orig_make_claims

    assert results == []
    assert evidence_path.exists()
    assert not [call for call in fake_cl.calls if call[1:3] in (["issue", "unlabel"], ["issue", "comment"], ["issue", "close"])]


def test_close_merged_chainlinks_refuses_epic_mirror_without_repository_trust(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()

    fake_gh = FakeGh({"owner/repo#1042": {"state": "MERGED", "mergedAt": "2026-07-07T04:00:00Z", "mergeCommit": "abc1234"}})
    fake_cl = FakeChainlinkForReview(
        review_ids=[845],
        comments={845: ["WORKLINK_EPIC draft PR opened: https://github.com/owner/repo/pull/1042"]},
    )

    def make_claims_runner(home):
        return ChainlinkClaims(agent_id="test", runner=fake_cl)

    aut = autonomy
    orig_make_claims = aut.make_claims
    aut.make_claims = make_claims_runner

    try:
        results = autonomy.close_merged_chainlinks_for_home(home, dry_run=False, gh_runner=fake_gh)
    finally:
        aut.make_claims = orig_make_claims

    assert results == []
    assert "issue unlabel 845" not in fake_cl.names()


def test_close_merged_chainlinks_leaves_epic_with_open_pr(tmp_path: Path) -> None:
    """Feature-factory epics stay in review while their mirrored PR is open."""
    home = tmp_path / "home"
    home.mkdir()

    fake_gh = FakeGh({"owner/repo#1043": {"state": "OPEN", "mergedAt": "null", "mergeCommit": "null"}})
    fake_cl = FakeChainlinkForReview(
        review_ids=[846],
        comments={846: ["WORKLINK_EPIC draft PR opened: https://github.com/owner/repo/pull/1043"]},
    )

    def make_claims_runner(home):
        return ChainlinkClaims(agent_id="test", runner=fake_cl)

    aut = autonomy
    orig_make_claims = aut.make_claims
    aut.make_claims = make_claims_runner

    try:
        results = autonomy.close_merged_chainlinks_for_home(home, dry_run=False, gh_runner=fake_gh)
    finally:
        aut.make_claims = orig_make_claims

    assert results == []
    assert "issue unlabel 846" not in fake_cl.names()


def test_close_merged_chainlinks_skips_missing_pr_url(tmp_path: Path) -> None:
    """Chainlinks without a PR URL are left untouched."""
    home = tmp_path / "home"
    home.mkdir()
    evidence_dir = home / "state" / "worklink" / "evidence"
    evidence_dir.mkdir(parents=True)
    (evidence_dir / "844-1.json").write_text(
        json.dumps({"issue": 844, "attempt": 1, "pr_url": None}),
        encoding="utf-8",
    )

    fake_cl = FakeChainlinkForReview(review_ids=[844])

    def make_claims_runner(home):
        return ChainlinkClaims(agent_id="test", runner=fake_cl)

    aut = autonomy
    orig_make_claims = aut.make_claims
    aut.make_claims = make_claims_runner

    try:
        results = autonomy.close_merged_chainlinks_for_home(home, dry_run=False, gh_runner=lambda a: cp())
    finally:
        aut.make_claims = orig_make_claims

    assert results == []


def test_close_merged_chainlinks_empty_queue(tmp_path: Path) -> None:
    """No issues in worklink:review returns empty list."""
    home = tmp_path / "home"
    home.mkdir()

    fake_cl = FakeChainlinkForReview(review_ids=[])

    def make_claims_runner(home):
        return ChainlinkClaims(agent_id="test", runner=fake_cl)

    aut = autonomy
    orig_make_claims = aut.make_claims
    aut.make_claims = make_claims_runner

    try:
        results = autonomy.close_merged_chainlinks_for_home(home, dry_run=False, gh_runner=lambda a: cp())
    finally:
        aut.make_claims = orig_make_claims

    assert results == []


def _real_attempt(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str = "7-1") -> tuple[Path, Path]:
    import os
    import subprocess

    def git(repo: Path, *args: str) -> None:
        subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True)

    monkeypatch.setenv("MIMIR_FACTORY_RUN_TIMEOUT_S", "600")
    _write_worklink_yaml(tmp_path, timeout_s=600, reaper_ttl_s=3600)
    forge = tmp_path / "forge.git"
    subprocess.run(["git", "init", "--bare", "-q", "-b", "main", str(forge)], check=True)
    repo = tmp_path / "repo"
    subprocess.run(["git", "init", "-q", "-b", "main", str(repo)], check=True)
    git(repo, "config", "user.name", "Op")
    git(repo, "config", "user.email", "op@example.test")
    (repo / "a.py").write_text("a = 0\n")
    git(repo, "add", "a.py")
    git(repo, "commit", "-q", "-m", "base")
    git(repo, "remote", "add", "origin", str(forge))
    git(repo, "push", "-q", "origin", "main")
    git(repo, "fetch", "-q", "origin")
    attempt = tmp_path / ".worklink" / repo.name / name
    attempt.parent.mkdir(parents=True)
    subprocess.run(["git", "clone", "-q", str(repo), str(attempt)], check=True)
    (attempt / "work.py").write_text("unpublished = True\n")
    mtime = datetime.now().timestamp() - 7200
    os.utime(attempt, (mtime, mtime))
    monkeypatch.setenv("WORKLINK_REPO", str(repo))
    return repo, attempt


def test_ttl_prune_preserves_an_unpreserved_attempt_before_removing_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import subprocess

    repo, attempt = _real_attempt(tmp_path, monkeypatch)
    pruned = autonomy.prune_stale_attempt_checkouts_for_home(tmp_path)
    assert pruned == [attempt] and not attempt.exists()
    head = subprocess.run(["git", "-C", str(repo), "rev-parse", "refs/worklink/7/1"],
                          capture_output=True, text=True)
    assert head.returncode == 0
    record = json.loads((tmp_path / "state" / "worklink" / "preserved" / "7" / "1.json").read_text())
    assert record["files"] == ["work.py"] and record["ref"] == "refs/worklink/7/1"
    assert "prune TTL" in record["reason"]


def test_ttl_prune_leaves_a_published_attempt_alone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo, attempt = _real_attempt(tmp_path, monkeypatch)
    evidence = tmp_path / "state" / "worklink" / "evidence" / "7-1.json"
    evidence.parent.mkdir(parents=True)
    evidence.write_text(json.dumps({"status": "blocked", "pr_url": "https://github.com/o/r/pull/1"}))
    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path) == [attempt]
    assert not (tmp_path / "state" / "worklink" / "preserved" / "7").exists()


def test_closed_issue_prunes_every_preserved_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import subprocess

    repo, attempt = _real_attempt(tmp_path, monkeypatch)
    autonomy.prune_stale_attempt_checkouts_for_home(tmp_path)
    assert (tmp_path / "state" / "worklink" / "preserved" / "7" / "1.json").exists()
    comments = []

    def run(args):
        args = list(args)
        if args[1:3] == ["issue", "show"]:
            return subprocess.CompletedProcess(args, 0, json.dumps({"id": 7, "status": "closed"}), "")
        if args[1:3] == ["issue", "comment"]:
            comments.append(args[4])
            return subprocess.CompletedProcess(args, 0, "", "")
        return subprocess.run(args, capture_output=True, text=True)

    autonomy._prune_preserved_for_closed_issues(tmp_path, repo, run=run)
    assert not (tmp_path / "state" / "worklink" / "preserved" / "7" / "1.json").exists()
    assert subprocess.run(["git", "-C", str(repo), "rev-parse", "--verify", "-q", "refs/worklink/7/1"],
                          capture_output=True).returncode != 0
    assert comments == ["WORKLINK_PRESERVED_PRUNED issue=7 attempts=[1] reason=issue_closed"]
