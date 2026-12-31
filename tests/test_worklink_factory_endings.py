"""Closed inventory of factory-handle cancellations and attempt-tree deletion sites."""

from __future__ import annotations

import ast
from collections import Counter
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1] / "plugins" / "cultivate" / "mimir_cultivate" / "worklink"
OPERATOR_PARK = Path(__file__).resolve().parents[1] / "scripts" / "factory_park.py"

# Each entry is an ending or a guard, with its reason. Reconcile this inventory
# before adding any cancellation/deletion call in the Worklink package.
SITES = {
    ("compute.py", "cancel", "self._client.session_cancel"): (1, "daemon cancellation must verify owned input quiescence"),
    ("daemon_sessions.py", "_cancel_pass", "self.client.delete_inbox"): (1, "delete only admitted owned queued input before reconciliation"),
    ("daemon_sessions.py", "_cancel_pass", "self.client.interrupt"): (
        2, "after admission grace, interrupt unknown input before the fresh empty-session witness; "
        "interrupt unverified execution after draining queued work. "
        "Both use resume=false; neither reply is cancellation proof",
    ),
    ("daemon_sessions.py", "_interrupt_tree", "self.client.delete_inbox"): (1, "durable parent-linked epic descendants only; drain queued shell resumes before interrupting writers"),
    ("daemon_sessions.py", "_interrupt_tree", "self.client.interrupt"): (1, "epic session tree only; settle producers before and after shell deletion, then freshly verify owned shells are absent"),
    ("daemon_sessions.py", "_executor_operation", "rmtree_missing_ok"): (
        2, "attempt HOME after verified release; "
        "orphaned TMPDIR only after daemon replacement, session absence and jobs closure",
    ),
    ("daemon_sessions.py", "_observe", "self._retire_missing_initial_dispatch"): (
        1, "poll after the initial send; the retirement helper verifies grace and non-admission",
    ),
    ("daemon_sessions.py", "recover_epic", "self._retire_missing_initial_dispatch"): (
        1, "rearm or quiescent release; a resume request cannot retire the initial session",
    ),
    ("daemon_sessions.py", "_retire_missing_initial_dispatch", "self._delete_empty_session"): (
        1, "after dispatch grace and a fresh empty-session proof; jobs close only after the removal",
    ),
    ("daemon_sessions.py", "_retire_missing_initial_dispatch", "self._retire"): (
        1, "confirmed missing first input; the destination is absent and owned work is closed",
    ),
    ("daemon_sessions.py", "remove_home", "rmtree_missing_ok"): (
        1, "attempt HOME only after verified non-admission and durable retirement, under the attempt lock; "
        "a retired replay finishes it only while no replacement record exists",
    ),
    ("daemon_sessions.py", "release", "self._delete_empty_session"): (
        1, "cancellation verified an empty initial session after dispatch grace",
    ),
    ("daemon_sessions.py", "release", "self._retire"): (
        1, "after verified or operator-attested quiescence and jobs closure",
    ),
    ("daemon_sessions.py", "_delete_empty_session", "self.client.delete_session"): (
        1, "remove the verified empty session to prevent late admission before durable retirement",
    ),
    ("daemon_sessions.py", "_retire", "rmtree_missing_ok"): (
        1, "attempt TMPDIR after verified release, before durable retirement; retired replay skips deletion",
    ),
    ("control.py", "stop_worklink", "WorkerClient(None).cancel_factory_handle"): (1, "explicit operator stop; verified process identity"),
    ("control.py", "stop_worklink", "LocalSubprocessComputeBackend().cancel"): (2, "explicit operator stop for factory or leaf; verified process identity"),
    ("orchestrator.py", "invoke_backend", "compute.cancel"): (1, "leaf launch-state persistence failed"),
    ("evidence.py", "_run_compute_gate_command", "compute.cancel"): (2, "leaf evidence gate, not a factory handle"),
    ("orchestrator.py", "_reattach_under_issue_lock", "LocalSubprocessComputeBackend().cancel"): (1, "explicit leaf reattach stop under the issue controller lease"),
    ("orchestrator.py", "reconcile_current_session", "session_compute.cancel"): (1, "early completed-evidence or failed-label recovery verifies the current session before releasing state"),
    ("orchestrator.py", "_prove_ci_continuation_quiescent", "session_compute.cancel"): (1, "D3: the reaper proves a dead CI controller's unproven retained builder sessions quiescent before resuming; failure refuses with an operator incident"),
    ("orchestrator.py", "_cleanup_leaf_compute", "compute.cancel"): (1, "initial leaf, reattach, builder continuation and CI repair verify owned daemon session quiescence before cleanup"),
    ("orchestrator.py", "_run_factory_070_locked", "_cancel_and_cleanup_factory_handle"): (1, "factory record save failed immediately after launch; containment refused"),
    ("orchestrator.py", "_recover_factory_070", "_cancel_and_cleanup_factory_handle"): (3, "terminal recovery, verified old-session retirement before fresh context, or failed launch record save"),
    ("orchestrator.py", "_supervise_factory_070", "_cancel_and_cleanup_factory_handle"): (1, "wait task cannot be created; containment refused"),
    ("orchestrator.py", "_supervise_factory_070", "cancel_once"): (5, "terminal or verified quiescence before cleanup or quota forgiveness; retirement failure retains ownership"),
    ("orchestrator.py", "finish_requested_stop", "cancel_once"): (1, "exact-session explicit stop is reconciled independently of host turn outcome before any further heartbeat"),
    ("control.py", "stop_worklink", "OpenCodeDaemonComputeBackend(client=client).cancel"): (2, "epic stop verifies ownership before claim release; leaf stop verifies cancellation and leaves correlation for the waiter"),
    ("scripts/factory_park.py", "cancel_host", "backend.cancel"): (1, "operator park verifies owned daemon quiescence before release or factory effects"),
    ("scripts/factory_park.py", "_finish_operator_park", "WorkerClient(None).cancel_factory_handle"): (1, "historical executor handle only; no argv/PID sweep or shared daemon signalling"),
    ("factory_store.py", "_clear_runtime", "shutil.rmtree"): (1, "legacy attempt-local runtime only, after existing TTL/operator ownership guards; never daemon DB maintenance"),
    ("orchestrator.py", "park_for_reason", "cancel_once"): (1, "explicit budget or idle park"),
    ("orchestrator.py", "cancel_once", "compute.cancel"): (1, "shared cancellation for explicit endings or proven safety refusal"),
    ("orchestrator.py", "_cancel_and_cleanup_factory_handle", "compute.cancel"): (1, "immediate launch refusal or declared terminal recovery"),
    ("autonomy.py", "prune_stale_attempt_checkouts_for_home", "prune_attempt_checkouts"): (1, "checkout interlock and active/still-going/15-minute stop guards"),
    ("autonomy.py", "prune_stale_pr_remediation_checkouts_for_home", "prune_pr_remediation_checkouts"): (
        1, "repair TTL, durable PR ledger and owner locks; executor excludes live sessions",
    ),
    ("checkout.py", "prune_attempt_checkouts", "shutil.rmtree"): (2, "is_active callback from guarded prune pass; legacy direct caller supplies policy"),
    ("checkout.py", "cleanup_checkout", "rmtree_missing_ok"): (2, "completed checkout transition only"),
    ("orchestrator.py", "_cleanup_checkout_after_transition", "cleanup_checkout"): (1, "completed leaf transition only"),
    ("orchestrator.py", "_close_attempt_capabilities", "WorkerClient.delete_attempt"): (1, "completed leaf publication explicitly requests executor-owned deletion; never controller rmtree"),
    ("checkout.py", "retire", "WorkerClient.delete_attempt"): (1, "PR remediation retire on permission denial; the executor rechecks the pinned parent and allocation"),
    ("checkout.py", "prune_pr_remediation_checkouts", "WorkerClient.prune_pr_checkout"): (
        1, "expired, unowned PR remediation allocation pinned through executor pruning",
    ),
    ("worker_exec.py", "_handle_delete_attempt", "rmtree_missing_ok"): (1, "executor only: exact attempt under trusted FD-anchored parent, symlink-safe deletion"),
    ("checkout.py", "_clone_attempt_checkout", "shutil.rmtree"): (1, "failed checkout construction before launch"),
    ("checkout.py", "create_isolated_checkout", "shutil.rmtree"): (3, "failed checkout construction before launch"),
    ("checkout.py", "_pr_rmtree", "shutil.rmtree"): (
        1, "exact PR checkout only, refused without no-follow removal: the original allocation on retire or "
        "failed construction under its verified parent, or an evidence projection moved to a private directory "
        "and identity-rechecked",
    ),
    ("orchestrator.py", "_remove_executor_report_dir_best_effort", "rmtree_missing_ok"): (1, "temporary test report, not attempt checkout"),
    ("orchestrator.py", "_remove_executor_basetemp_best_effort", "rmtree_missing_ok"): (1, "derived pytest temp tree under trusted /tmp, only after leaf directory check; not attempt checkout"),
    ("orchestrator.py", "_make_executor_report_dir", "rmtree_missing_ok"): (1, "temporary test report, not attempt checkout"),
    ("orchestrator.py", "_create_observation_worktree", "shutil.rmtree"): (1, "temporary observation worktree, not attempt checkout"),
    ("orchestrator.py", "_remove_observation_worktree", "shutil.rmtree"): (1, "temporary observation worktree, not attempt checkout"),
}


def test_factory_cancellation_and_attempt_deletion_sites_are_closed() -> None:
    calls: Counter[tuple[str, str, str]] = Counter()
    retirement_calls = {"self._retire_missing_initial_dispatch", "self._delete_empty_session", "self._retire"}
    targets = {
        "cancel_once", "compute.cancel", "_cancel_and_cleanup_factory_handle",
        "WorkerClient(None).cancel_factory_handle", "LocalSubprocessComputeBackend().cancel",
        "prune_attempt_checkouts", "prune_pr_remediation_checkouts", "cleanup_checkout", "shutil.rmtree", "rmtree_missing_ok",
        "self._client.session_cancel", "self.client.delete_inbox", "self.client.interrupt", "self.client.delete_session",
        "backend.cancel", "session_compute.cancel",
        "OpenCodeDaemonComputeBackend(client=client).cancel",
        "WorkerClient.delete_attempt", "WorkerClient.prune_pr_checkout",
    }
    for path in (*ROOT.rglob("*.py"), OPERATOR_PARK):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            # Visit this function's own body only, not nested function calls.
            for child in ast.walk(node):
                if not isinstance(child, ast.Call):
                    continue
                # A typed executor deletion is audited regardless of how the
                # WorkerClient was constructed (including a chained factory).
                call = (f"WorkerClient.{child.func.attr}"
                        if isinstance(child.func, ast.Attribute) and child.func.attr in {"delete_attempt", "prune_pr_checkout"}
                        else ast.unparse(child.func))
                if call in targets or (path.name == "daemon_sessions.py" and call in retirement_calls):
                    if any(isinstance(parent, (ast.FunctionDef, ast.AsyncFunctionDef))
                           and parent is not node and parent.lineno <= child.lineno <= parent.end_lineno
                           for parent in ast.walk(node)):
                        continue
                    name = "scripts/factory_park.py" if path == OPERATOR_PARK else str(path.relative_to(ROOT))
                    key = (name, node.name, call)
                    if call in {
                        "cancel_once", "compute.cancel", "_cancel_and_cleanup_factory_handle",
                        "WorkerClient(None).cancel_factory_handle", "LocalSubprocessComputeBackend().cancel",
                         "prune_attempt_checkouts", "prune_pr_remediation_checkouts", "cleanup_checkout",
                           "self._client.session_cancel", "self.client.delete_inbox", "self.client.interrupt",
                           "self.client.delete_session",
                               "backend.cancel", "session_compute.cancel",
                                "OpenCodeDaemonComputeBackend(client=client).cancel",
                            "WorkerClient.delete_attempt", "WorkerClient.prune_pr_checkout",
                    } or (key[0] == "daemon_sessions.py" and call in retirement_calls) or (
                        key[0] in {"checkout.py", "orchestrator.py", "daemon_sessions.py", "factory_store.py"}
                        and call in {"shutil.rmtree", "rmtree_missing_ok"}
                    ) or (
                        key[:2] == ("worker_exec.py", "_handle_delete_attempt") and call == "rmtree_missing_ok"
                    ):
                        calls[key] += 1
    expected = Counter({key: count for key, (count, reason) in SITES.items() if reason})
    assert sorted((calls - expected).items()) == []
    assert sorted((expected - calls).items()) == []
