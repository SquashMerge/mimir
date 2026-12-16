from __future__ import annotations

import argparse
from dataclasses import replace
from datetime import UTC, datetime, timedelta
import errno
import importlib.util
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import uuid
from unittest.mock import AsyncMock, Mock, call

import pytest

from mimir.cli import main
if importlib.util.find_spec("mimir_cultivate") is not None:
    from mimir_cultivate.worklink.orchestrator import WorklinkRunResult
    from mimir_cultivate.worklink.control import (
        archive_worklink_factory_records, reconcile_run_states, stop_worklink, worklink_status,
    )
    from mimir_cultivate.worklink import autonomy
    from mimir_cultivate.worklink.autonomy import check_concurrency
    from mimir_cultivate.worklink.backends.feature_factory import parse_factory_status
    from mimir_cultivate.worklink.claims import ChainlinkClaims
    from mimir_cultivate.worklink.compute import LaunchHandle
    from mimir_cultivate.worklink.factory_state import (
        FactoryRunRecord, factory_checkout_interlock, factory_issue_resource_lock,
        load_factory_record, save_factory_record,
    )
    from mimir_cultivate.worklink.run_state import (
        OrphanBlockRecord, WorklinkRunState, load_orphan_block_record,
        load_run_state, process_start_ticks, save_run_state,
    )


_PROVIDER_CLI_CASES = frozenset({
    "test_worklink_run_cli_dispatches_operator_vertical",
    "test_worklink_run_cli_requires_explicit_base_instead_of_using_cwd",
    "test_worklink_emit_work_item_has_wire_clean_stdout",
    "test_worklink_emit_work_item_failure_has_no_stdout",
    "test_worklink_run_cli_forwards_base_flag",
    "test_worklink_run_cli_forwards_autonomous_flag",
    "test_worklink_run_cli_autonomous_refused_exits_1",
    "test_worklink_run_epic_cli_routes_manual_and_autonomous_modes",
    "test_worklink_run_epic_cli_rejects_base_flag",
    "test_worklink_run_epic_cli_forwards_complete_recovery_identity",
    "test_worklink_run_epic_cli_rejects_partial_recovery_identity",
    "test_worklink_cli_has_no_factory_cancel_transition",
    "test_worklink_archive_factory_run_cli_archives_canonical_and_legacy_records",
    "test_worklink_cli_rejects_unknown_subcommand",
    "test_worklink_run_failed_without_attempt_prints_reason",
    "test_leaf_cli_interruption_records_once_with_retained_pointers_and_reraises",
    "test_factory_cli_interruption_records_once_with_all_retained_pointers",
    "test_cli_owned_inner_interruption_does_not_fallback_record",
    "test_factory_stop_finds_production_record_and_cancels_verified_handle",
    "test_stop_cli_no_live_run_is_successful_noop",
    "test_stop_cli_reports_rejected_factory_identity",
    "test_stop_cli_refuses_unverified_live_leaf",
    "test_status_factory_cli_shows_source_run_and_existing_columns",
    "test_status_leaf_cli_output_is_unchanged",
    "test_status_json_cli_has_wire_clean_classifications",
    "test_status_json_cli_failure_has_no_stdout",
})


@pytest.fixture(autouse=True)
def _select_cultivate_for_cli(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    if request.node.name.split("[", 1)[0] == "test_core_cli_does_not_register_worklink":
        return
    pytest.importorskip("mimir_cultivate", reason="Worklink CLI belongs to Cultivate")
    if request.node.name.split("[", 1)[0] not in _PROVIDER_CLI_CASES:
        return
    if importlib.util.find_spec("mimir_cultivate") is None:
        if {"cultivate", "all"}.intersection(os.environ.get("MIMIR_PLUGINS", "").split(",")):
            pytest.fail("selected Cultivate distribution is not installed")
        pytest.skip("Cultivate CLI requires the installed provider")
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")


def test_core_cli_does_not_register_worklink(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MIMIR_PLUGINS", raising=False)
    with pytest.raises(SystemExit) as exc:
        main(["worklink", "--help"])
    assert exc.value.code == 2


def test_worklink_run_cli_dispatches_operator_vertical(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[dict[str, object]] = []

    def fake_run_worklink(**kwargs: object) -> WorklinkRunResult:
        calls.append(kwargs)
        return WorklinkRunResult(
            issue_id=441,
            attempt=1,
            status="completed",
            review_ready=True,
            pr_url="https://github.com/jasoncarreira/mimir/pull/999",
            evidence_path=tmp_path / "state" / "worklink" / "evidence" / "441-1.json",
        )

    import mimir_cultivate.commands as worklink_cmd

    monkeypatch.setattr(worklink_cmd, "run_worklink", fake_run_worklink)

    with pytest.raises(SystemExit) as exc:
        main([
            "worklink",
            "run",
            "441",
            "--home",
            str(tmp_path / "home"),
            "--repo",
            str(tmp_path / "repo"),
            "--backend",
            "fake",
        ])

    assert exc.value.code == 0
    assert calls == [
        {
            "home": (tmp_path / "home").resolve(),
            "repo": (tmp_path / "repo").resolve(),
            "issue_id": 441,
            "backend": "fake",
            "dry_run": False,
            "test_command": None,
            "base_branch": None,
            "autonomous": False,
        }
    ]
    assert "worklink #441 attempt 1: completed review-ready" in capsys.readouterr().out


def test_worklink_run_cli_requires_explicit_base_instead_of_using_cwd(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("WORKLINK_REPO", raising=False)
    monkeypatch.delenv("MIMIR_WORKLINK_REPO", raising=False)

    with pytest.raises(SystemExit) as exc:
        main(["worklink", "run", "441"])

    assert exc.value.code == 1
    assert "WORKLINK_REPO is required" in capsys.readouterr().err


def test_worklink_emit_work_item_has_wire_clean_stdout(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import mimir_cultivate.commands as worklink_cmd

    payload = '{"body":"path\\\\to\\\\file","run_id":"chainlink-441","title":"Title"}'
    monkeypatch.setattr(worklink_cmd, "read_work_item", lambda issue_id: payload)

    with pytest.raises(SystemExit) as exc:
        main(["worklink", "emit-work-item", "441"])

    assert exc.value.code == 0
    captured = capsys.readouterr()
    assert captured.out == payload
    assert captured.err == ""


def test_worklink_emit_work_item_failure_has_no_stdout(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import mimir_cultivate.commands as worklink_cmd
    from mimir_cultivate.worklink.orchestrator import WorklinkError

    def missing(_issue_id: int) -> str:
        raise WorklinkError("issue not found")

    monkeypatch.setattr(worklink_cmd, "read_work_item", missing)

    with pytest.raises(SystemExit) as exc:
        main(["worklink", "emit-work-item", "999"])

    assert exc.value.code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err == "error: issue not found\n"


def test_worklink_run_cli_forwards_base_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[dict[str, object]] = []

    def fake_run_worklink(**kwargs: object) -> WorklinkRunResult:
        calls.append(kwargs)
        return WorklinkRunResult(issue_id=441, attempt=1, status="completed")

    import mimir_cultivate.commands as worklink_cmd

    monkeypatch.setattr(worklink_cmd, "run_worklink", fake_run_worklink)

    with pytest.raises(SystemExit) as exc:
        main([
            "worklink",
            "run",
            "441",
            "--home",
            str(tmp_path / "home"),
            "--repo",
            str(tmp_path / "repo"),
            "--base",
            "integration/worklink",
        ])

    assert exc.value.code == 0
    assert calls and calls[0]["base_branch"] == "integration/worklink"


def test_worklink_run_cli_forwards_autonomous_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[dict[str, object]] = []

    def fake_run_worklink(**kwargs: object) -> WorklinkRunResult:
        calls.append(kwargs)
        return WorklinkRunResult(issue_id=441, attempt=1, status="completed")

    import mimir_cultivate.commands as worklink_cmd

    monkeypatch.setattr(worklink_cmd, "run_worklink", fake_run_worklink)

    with pytest.raises(SystemExit) as exc:
        main([
            "worklink",
            "run",
            "441",
            "--home",
            str(tmp_path / "home"),
            "--repo",
            str(tmp_path / "repo"),
            "--autonomous",
        ])

    assert exc.value.code == 0
    assert calls and calls[0]["autonomous"] is True


def test_worklink_run_cli_autonomous_refused_exits_1(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def fake_run_worklink(**kwargs: object) -> WorklinkRunResult:
        return WorklinkRunResult(issue_id=441, attempt=None, status="refused", reason="unsafe compute")

    import mimir_cultivate.commands as worklink_cmd

    monkeypatch.setattr(worklink_cmd, "run_worklink", fake_run_worklink)

    with pytest.raises(SystemExit) as exc:
        main([
            "worklink",
            "run",
            "441",
            "--home",
            str(tmp_path / "home"),
            "--repo",
            str(tmp_path / "repo"),
            "--autonomous",
        ])

    assert exc.value.code == 1
    captured = capsys.readouterr()
    assert "refused" in captured.err and "unsafe compute" in captured.err


@pytest.mark.parametrize("autonomous", [False, True])
def test_worklink_run_epic_cli_routes_manual_and_autonomous_modes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    autonomous: bool,
) -> None:
    import mimir_cultivate.commands as worklink_cmd

    calls: list[dict[str, object]] = []

    def run_epic(**kwargs: object) -> WorklinkRunResult:
        calls.append(kwargs)
        return WorklinkRunResult(700, 1, "needs-human")

    monkeypatch.setattr(worklink_cmd, "run_worklink_epic", run_epic)
    argv = [
        "worklink",
        "run-epic",
        "700",
        "--home",
        str(tmp_path / "home"),
        "--repo",
        str(tmp_path / "repo"),
    ]
    if autonomous:
        argv.append("--autonomous")

    with pytest.raises(SystemExit) as exc:
        main(argv)

    assert exc.value.code == 1
    assert calls[0]["autonomous"] is autonomous


def test_worklink_run_epic_cli_rejects_base_flag() -> None:
    import mimir_cultivate.commands as worklink_cmd

    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command")
    worklink_cmd.add_argparse(sub)

    with pytest.raises(SystemExit):
        parser.parse_args(["worklink", "run-epic", "700", "--base", "feature/acp"])


def test_worklink_run_epic_cli_forwards_complete_recovery_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir_cultivate.commands as worklink_cmd
    from mimir_cultivate.worklink.detached_dispatch import FactoryRecoveryIdentity

    calls: list[dict[str, object]] = []
    monkeypatch.setattr(
        worklink_cmd,
        "run_worklink_epic",
        lambda **kwargs: calls.append(kwargs) or WorklinkRunResult(700, 2, "needs-human"),
    )
    with pytest.raises(SystemExit) as exc:
        main([
            "worklink", "run-epic", "700", "--home", str(tmp_path / "home"),
            "--repo", str(tmp_path / "repo"), "--autonomous",
            "--expected-signature", "sig", "--expected-occurrence", "occ",
            "--expected-run-id", "chainlink-700", "--expected-attempt", "2",
            "--expected-session", "session-2",
        ])
    assert exc.value.code == 1
    assert calls[0]["expected_recovery"] == FactoryRecoveryIdentity(
        "sig", "occ", "chainlink-700", 2, "session-2",
    )


def test_worklink_run_epic_cli_rejects_partial_recovery_identity(
    tmp_path: Path,
) -> None:
    with pytest.raises(SystemExit) as exc:
        main([
            "worklink", "run-epic", "700", "--home", str(tmp_path),
            "--repo", str(tmp_path), "--expected-run-id", "chainlink-700",
        ])
    assert exc.value.code == 2


def test_worklink_cli_has_no_factory_cancel_transition() -> None:
    import mimir_cultivate.commands as worklink_cmd

    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command")
    worklink_cmd.add_argparse(sub)

    with pytest.raises(SystemExit):
        parser.parse_args(["worklink", "factory-cancel", "700"])


def test_archive_factory_run_refuses_busy_checkout_and_issue_locks(tmp_path: Path) -> None:
    with factory_checkout_interlock(tmp_path, pruning=True) as acquired:
        assert acquired
        with pytest.raises(RuntimeError, match="checkout interlock unavailable"):
            archive_worklink_factory_records(tmp_path, 700)
    with factory_issue_resource_lock(tmp_path, 700) as acquired:
        assert acquired
        with pytest.raises(RuntimeError, match="issue resource lock unavailable"):
            archive_worklink_factory_records(tmp_path, 700)


def test_worklink_archive_factory_run_cli_archives_canonical_and_legacy_records(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    canonical_sandbox = tmp_path / "chainlink-700"
    status = parse_factory_status({
        "run_id": "chainlink-700",
        "issue_key": "700",
        "valid": True,
        "sandbox_path": str(canonical_sandbox),
        "status": "terminal",
        "mode": "autonomous",
        "branch": "feature/chainlink-700",
        "pr_base": "main",
        "pr_draft": False,
        "lock": "absent",
        "dead_lock": False,
        "lock_session": None,
        "gates": {},
        "steps": [{"agent": "implementation", "status": "completed", "attempts": 1}],
        "slices": [{
            "id": "factory-070-migration", "status": "completed", "attempts": 1,
            "extra_attempts": 0, "retry_limit": 5,
        }],
        "validator": None,
        "pr_url": None,
        "terminal_result": {"reason": "completed"},
    })
    canonical = FactoryRunRecord(
        run_id="chainlink-700",
        issue_id=700,
        attempt=2,
        repository="owner/repo",
        base_ref="main",
        branch="feature/chainlink-700",
        launcher="/opt/factory/bin/factory.js",
        sandbox=str(canonical_sandbox),
        session="session-2",
        handle=None,
        status=status,
        observed_at="2026-09-23T00:00:00+00:00",
        controller_phase="stopped",
    )
    legacy = replace(
        canonical,
        run_id="700",
        attempt=1,
        branch="epic/700",
        sandbox=str(tmp_path / "legacy"),
        session="session-1",
        status=None,
        observed_at=None,
    )
    save_factory_record(tmp_path, canonical)
    save_factory_record(tmp_path, legacy)
    canonical_path = tmp_path / "state/worklink/factory-runs/chainlink-700.json"
    old_payload = json.loads(canonical_path.read_text(encoding="utf-8"))
    old_payload["status"]["slices"] = [
        {"id": "factory-070-migration", "status": "completed", "attempts": 1}
    ]
    canonical_path.write_text(json.dumps(old_payload), encoding="utf-8")
    events: list[tuple[str, dict[str, object]]] = []
    import mimir_cultivate.commands as worklink_cmd

    monkeypatch.setattr(
        worklink_cmd,
        "log_durable_event_sync",
        lambda event, **payload: events.append((event, payload)),
    )
    import mimir.event_logger as event_logger

    monkeypatch.setattr(event_logger, "init_logger", lambda *args, **kwargs: None)

    with pytest.raises(SystemExit) as exc:
        main(["worklink", "archive-factory-run", "700", "--home", str(tmp_path)])

    assert exc.value.code == 0
    assert load_factory_record(tmp_path, "chainlink-700") is None
    assert load_factory_record(tmp_path, "700") is None
    archives = sorted((tmp_path / "state/worklink/factory-runs/archive").glob("*.json"))
    assert len(archives) == 2
    archived_canonical = next(path for path in archives if path.name.startswith("chainlink-700-"))
    assert json.loads(archived_canonical.read_text(encoding="utf-8")) == old_payload
    assert [(event, payload["source"], payload["reason"]) for event, payload in events] == [
        (
            "worklink_factory_record_archived",
            "operator_command",
            "operator requested archival",
        ),
        (
            "worklink_factory_record_archived",
            "operator_command",
            "operator requested archival",
        ),
    ]
    assert {(payload["run_id"], payload["phase"]) for _, payload in events} == {
        ("chainlink-700", "stopped"),
        ("700", "stopped"),
    }
    assert "archived 2 factory record(s)" in capsys.readouterr().out


def test_worklink_cli_rejects_unknown_subcommand(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """chainlink #832: docker-broker and worker subcommands were retired. The
    parser surface only registers ``run`` + ``run-epic``; argparse itself
    rejects anything else (e.g. ``mimir worklink worker …``), so the
    dispatcher's catch-all ``return 1`` for unknown actions never has to fire
    in production. This test pins that contract."""
    import mimir_cultivate.commands as worklink_cmd

    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command")
    worklink_cmd.add_argparse(sub)

    with pytest.raises(SystemExit):
        parser.parse_args(["worklink", "worker", "/tmp/payload.json"])

    with pytest.raises(SystemExit):
        parser.parse_args(["worklink", "docker-broker", "--policy", "/tmp/p.yaml"])


@pytest.fixture
def incident_cli(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    import mimir_cultivate.commands as commands
    import mimir_cultivate.worklink.control as control
    from mimir_cultivate.worklink import dispatch_failures as failures

    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    monkeypatch.setenv("CHAINLINK_BIN", "chainlink")
    entry = failures.record_failure(
        failures.dispatch_failure_state_dir(tmp_path), issue_id=441, attempt=1,
        exit_status=1, error="unknown worker id", log_path="/retained/log",
        preserved_ref="refs/worklink/441/1", work_path="/retained/checkout",
    )
    calls = []
    events = []

    def run(args):
        calls.append(list(args))
        result = '{"status": "open", "labels": ["worklink:ready"]}' if args[1:3] == ["issue", "show"] else '{"locks": []}'
        return subprocess.CompletedProcess(args, 0, result, "")

    monkeypatch.setattr(control, "_runner", lambda home, *args: run)
    monkeypatch.setattr("mimir.event_logger.init_logger", lambda *a, **kw: None)
    monkeypatch.setattr(commands, "log_durable_event_sync", lambda event, **kw: events.append((event, kw)))

    def invoke(*extra):
        with pytest.raises(SystemExit) as exc:
            main(["worklink", "clear-incident", "441", "--home", str(tmp_path), *extra])
        return exc.value.code

    return invoke, entry, calls, events


def test_clear_incident_releases_hold_preserves_record_and_audits(
    tmp_path: Path, incident_cli, capsys: pytest.CaptureFixture[str],
) -> None:
    from mimir_cultivate.worklink import dispatch_failures as failures

    invoke, prior, calls, events = incident_cli
    directory = failures.dispatch_failure_state_dir(tmp_path)
    assert failures.autonomous_dispatch_block_reason(directory, 441) is not None
    reason = "Infrastructure repaired " + "x" * 1500
    assert invoke("--reason", reason, "--signature", prior["signature"],
                  "--occurrence", prior["occurrence_id"]) == 0
    cleared = failures.load_failure_state(directory)["issues"]["441"]
    assert cleared == {
        **prior, "active": False, "cleared_at": cleared["cleared_at"],
        "cleared_by": "operator", "cleared_reason": reason[:1000],
    }
    assert datetime.fromisoformat(cleared["cleared_at"]).tzinfo is not None
    assert failures.autonomous_dispatch_block_reason(directory, 441) is None
    assert events == [("worklink_incident_cleared", {
        "issue_id": 441, "signature": prior["signature"],
        "occurrence_id": prior["occurrence_id"], "reason": reason[:1000],
    })]
    assert [args[1:3] for args in calls] == [["locks", "list"], ["issue", "show"], ["issue", "comment"]]
    assert calls[-1][3] == "441"
    for value in (prior["signature"], prior["occurrence_id"], reason[:1000], "operator"):
        assert value in calls[-1][-1]
    assert "incident cleared" in capsys.readouterr().out


@pytest.mark.parametrize("case, message", [
    ("missing-file", "no incident entry"), ("missing-entry", "no incident entry"),
    ("inactive", "already inactive"), ("signature", "signature mismatch"),
    ("occurrence", "occurrence mismatch"), ("missing-reason", "--reason"),
    ("empty-reason", "--reason must not be empty"),
    ("corrupt", "state unavailable"), ("shape", "state unavailable"),
    ("unreadable", "state unavailable"), ("encoding", "state unavailable"),
    ("record", "invalid issue record"), ("active", "invalid issue record"),
    ("issue_id", "invalid issue record"), ("bad-signature", "invalid issue record"),
    ("bad-occurrence", "invalid issue record"), ("signature-type", "invalid issue record"),
    ("occurrence-type", "invalid issue record"),
    ("leaf", "active run"), ("remote-leaf", "active run"), ("bad-leaf", "refused"),
    ("factory", "active factory run"),
    ("claim", "active claim"), ("claim-error", "cannot verify active claims"),
    ("claim-shape", "invalid lock table"), ("claim-identity", "invalid issue identity"),
])
def test_clear_incident_refusals_leave_state_unchanged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, incident_cli,
    capsys: pytest.CaptureFixture[str], case: str, message: str,
) -> None:
    import mimir_cultivate.worklink.control as control
    from mimir_cultivate.worklink import dispatch_failures as failures

    invoke, entry, calls, events = incident_cli
    directory = failures.dispatch_failure_state_dir(tmp_path)
    path = directory / failures.STATE_FILE
    extra = ["--reason", "Repaired"]
    if case == "missing-file":
        path.unlink()
    elif case == "missing-entry":
        failures.save_failure_state(directory, {"version": 1, "issues": {}})
    elif case in {"inactive", "record", "active", "issue_id", "bad-signature", "bad-occurrence",
                  "signature-type", "occurrence-type"}:
        changes = {
            "inactive": {"active": False}, "active": {"active": "true"},
            "issue_id": {"issue_id": 442}, "bad-signature": {"signature": ""},
            "bad-occurrence": {"occurrence_id": None},
            "signature-type": {"signature": 123}, "occurrence-type": {"occurrence_id": 123},
        }
        record = [] if case == "record" else {**entry, **changes[case]}
        failures.save_failure_state(directory, {"version": 1, "issues": {"441": record}})
    elif case in {"signature", "occurrence"}:
        extra += [f"--{case}", "stale"]
    elif case == "missing-reason":
        extra = []
    elif case == "empty-reason":
        extra = ["--reason", " \n\t"]
    elif case in {"corrupt", "shape", "encoding"}:
        path.write_bytes({"corrupt": b"{", "shape": b'{"issues": []}', "encoding": b"\xff"}[case])
    elif case == "unreadable":
        original_read = Path.read_text

        def read(self, *args, **kwargs):
            if self == path:
                raise PermissionError("ledger unreadable")
            return original_read(self, *args, **kwargs)

        monkeypatch.setattr(Path, "read_text", read)
    elif case in {"leaf", "remote-leaf"}:
        state = _state(tmp_path, 441, os.getpid(), ticks=process_start_ticks(os.getpid()),
                       started_at=datetime.now(UTC))
        if case == "remote-leaf":
            save_run_state(tmp_path, replace(state, compute_name="remote", handle_identifier="999999999"))
    elif case == "factory":
        save_factory_record(tmp_path, FactoryRunRecord(
            run_id="chainlink-441", issue_id=441, attempt=1, repository="owner/repo",
            base_ref="main", branch="feature/441", launcher="/factory.js",
            sandbox=str(tmp_path / "chainlink-441"), session="session", status=None,
            observed_at=None, controller_phase="running",
            handle=LaunchHandle("local_subprocess", str(os.getpid()),
                                process_start_ticks=process_start_ticks(os.getpid())),
        ))
    elif case == "bad-leaf":
        from mimir_cultivate.worklink.run_state import run_state_path

        leaf = run_state_path(tmp_path, 441)
        leaf.parent.mkdir(parents=True)
        leaf.write_text("{}")
    elif case.startswith("claim"):
        stdout = {
            "claim": '{"locks": [{"issue_id": 441}]}', "claim-error": "{}",
            "claim-shape": '{"locks": null}', "claim-identity": '{"locks": [{}]}',
        }[case]
        monkeypatch.setattr(control, "_runner", lambda home: lambda args: subprocess.CompletedProcess(
            args, 1 if case == "claim-error" else 0, stdout, "unavailable",
        ))
    before = path.read_bytes() if path.exists() else None
    assert invoke(*extra) != 0
    assert message in capsys.readouterr().err
    assert (path.read_bytes() if path.exists() else None) == before
    assert events == []
    assert all(args[1:3] == ["locks", "list"] for args in calls)


def test_clear_incident_newer_same_signature_occurrence_is_not_cleared(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, incident_cli,
) -> None:
    import mimir_cultivate.worklink.control as control
    from mimir_cultivate.worklink import dispatch_failures as failures

    invoke, inspected, calls, events = incident_cli
    directory = failures.dispatch_failure_state_dir(tmp_path)
    real_runner = control._runner

    def runner(home):
        def run(args):
            # Another completed recovery and failure land after the operator's
            # read, during the command's claim inspection, before its write.
            failures.record_success(directory, 441)
            newer = failures.record_failure(
                directory, issue_id=441, attempt=2, exit_status=1,
                error=inspected["terminal_error"], log_path="/new/log",
            )
            assert newer["signature"] == inspected["signature"]
            assert newer["occurrence_id"] != inspected["occurrence_id"]
            return real_runner(home)(args)
        return run

    monkeypatch.setattr(control, "_runner", runner)
    assert invoke("--reason", "Repaired", "--signature", inspected["signature"],
                  "--occurrence", inspected["occurrence_id"]) == 1
    current = failures.load_failure_state(directory)["issues"]["441"]
    assert current["active"] is True
    assert current["attempt"] == 2
    assert "cleared_at" not in current
    assert events == []
    assert len(calls) == 1


def test_clear_incident_status_shows_identity(
    tmp_path: Path, incident_cli,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _, entry, _, _ = incident_cli
    with pytest.raises(SystemExit) as exc:
        main(["worklink", "status", "441", "--home", str(tmp_path)])
    assert exc.value.code == 0
    output = capsys.readouterr().out
    assert "441    incident" in output
    for field in ("failure_kind", "signature", "occurrence_id", "failed_at"):
        assert f"{field}={entry[field]}" in output


@pytest.mark.parametrize("scope", ["open-leaf", "epic", "closed-leaf", "expired-backoff"])
def test_incident_label_reconciliation_and_clear(tmp_path, monkeypatch, incident_cli, scope):
    from mimir_cultivate.worklink import control
    from mimir_cultivate.worklink import dispatch_failures as failures

    invoke, _, _, _ = incident_cli
    labels = {"worklink:ready"}
    if scope == "epic":
        labels.add("worklink:epic")
    if scope == "expired-backoff":
        labels = {"worklink:blocked"}
        with failures.failure_state_transaction(failures.dispatch_failure_state_dir(tmp_path)) as state:
            state["issues"]["441"].update(
                failure_kind="tests_failed", label_fenced=True,
                retry_after=(datetime.now(UTC) - timedelta(seconds=1)).isoformat(),
            )

    def run(args):
        match args[1:3]:
            case ["issue", "show"]:
                stdout = json.dumps({
                    "labels": sorted(labels),
                    "status": "closed" if scope == "closed-leaf" else "open",
                })
            case ["issue", "label"]:
                labels.add(args[-1])
                stdout = ""
            case ["issue", "unlabel"]:
                labels.discard(args[-1])
                stdout = ""
            case _:
                stdout = '{"locks": []}'
        return subprocess.CompletedProcess(args, 0, stdout, "")

    monkeypatch.setattr(control, "_runner", lambda *_: run)
    reminders = control.reconcile_leaf_incident_labels(
        tmp_path, run, "chainlink", should_stop=lambda: False, event_logger=lambda *_a, **_kw: None,
    )
    if scope == "open-leaf":
        assert reminders == {441}
        assert labels == {"worklink:blocked"}
        rows = control.worklink_status(tmp_path, issue_ids=[441], runner=run)
        assert rows[0].classification == "incident"
    else:
        assert reminders == set()
        assert "worklink:ready" in labels and "worklink:blocked" not in labels
    assert invoke("--reason", "Repaired") == 0
    assert "worklink:ready" in labels and "worklink:blocked" not in labels
    assert control.worklink_status(tmp_path, issue_ids=[441], runner=run)[0].classification == "clean"


def test_clear_incident_serializes_a_new_failure_after_its_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, incident_cli,
) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from mimir_cultivate.worklink import dispatch_failures as failures

    invoke, inspected, _, _ = incident_cli
    directory = failures.dispatch_failure_state_dir(tmp_path)
    real_read = failures._read_failure_state_strict
    writer_started = Event()
    futures = []

    def write_newer():
        writer_started.set()
        return failures.record_failure(
            directory, issue_id=441, attempt=2, exit_status=1,
            error=inspected["terminal_error"], log_path="/new/log",
        )

    with ThreadPoolExecutor(max_workers=1) as pool:
        def read_under_lock(state_dir):
            state = real_read(state_dir)
            # Start a competing write after the clearing transaction has read
            # its incident. It must wait for that transaction's lock to commit.
            if not futures:
                futures.append(pool.submit(write_newer))
                assert writer_started.wait(5)
            return state

        monkeypatch.setattr(failures, "_read_failure_state_strict", read_under_lock)
        assert invoke("--reason", "Repaired") == 0
        newer = futures[0].result(timeout=5)
    assert newer["active"] is True
    assert newer["occurrence_id"] != inspected["occurrence_id"]
    assert failures.load_failure_state(directory)["issues"]["441"] == newer


@pytest.mark.parametrize("reason", ["", " \n\t"])
def test_clear_incident_ledger_api_refuses_empty_reason(
    tmp_path: Path, incident_cli, reason: str,
) -> None:
    from mimir_cultivate.worklink import dispatch_failures as failures

    directory = failures.dispatch_failure_state_dir(tmp_path)
    path = directory / failures.STATE_FILE
    before = path.read_bytes()
    with pytest.raises(ValueError, match="--reason must not be empty"):
        failures.clear_operator_incident(directory, 441, reason=reason)
    assert path.read_bytes() == before


@pytest.mark.parametrize("locks", [
    {"441": {"agent_id": "other"}}, {"other-key": {"issue": 441}},
    [{"issue_id": 441}], [{"id": 441}],
])
def test_clear_incident_refuses_all_claim_table_forms(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, incident_cli, locks,
) -> None:
    import mimir_cultivate.worklink.control as control
    from mimir_cultivate.worklink import dispatch_failures as failures

    invoke, _, _, events = incident_cli
    path = failures.dispatch_failure_state_dir(tmp_path) / failures.STATE_FILE
    before = path.read_bytes()
    monkeypatch.setattr(control, "_runner", lambda home: lambda args: subprocess.CompletedProcess(
        args, 0, json.dumps({"locks": locks}), "",
    ))
    assert invoke("--reason", "Repaired") == 1
    assert path.read_bytes() == before
    assert events == []


def test_clear_incident_allows_another_issues_claim(
    monkeypatch: pytest.MonkeyPatch, incident_cli,
) -> None:
    import mimir_cultivate.worklink.control as control

    invoke, _, _, events = incident_cli
    monkeypatch.setattr(control, "_runner", lambda home: lambda args: subprocess.CompletedProcess(
        args, 0, '{"locks": [{"id": 442}]}' if args[1:3] == ["locks", "list"]
        else '{"status": "open", "labels": ["worklink:ready"]}', "",
    ))
    assert invoke("--reason", "Repaired") == 0
    assert len(events) == 1


def test_clear_incident_reports_comment_failure_after_clear(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, incident_cli,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import mimir_cultivate.worklink.control as control
    from mimir_cultivate.worklink import dispatch_failures as failures

    invoke, _, _, events = incident_cli
    monkeypatch.setattr(control, "_runner", lambda home: lambda args: subprocess.CompletedProcess(
        args, 1 if args[1:3] == ["issue", "comment"] else 0,
        '{"status": "open", "labels": ["worklink:ready"]}' if args[1:3] == ["issue", "show"] else '{"locks": []}', "",
    ))
    assert invoke("--reason", "Repaired") == 1
    assert "incident cleared, but audit delivery failed" in capsys.readouterr().err
    assert failures.autonomous_dispatch_block_reason(failures.dispatch_failure_state_dir(tmp_path), 441) is None
    assert len(events) == 1


def test_worklink_run_failed_without_attempt_prints_reason(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from mimir_cultivate.worklink.orchestrator import WorklinkRunResult

    import mimir_cultivate.commands as worklink_cmd

    def fake_run_worklink(**kwargs: object) -> WorklinkRunResult:
        return WorklinkRunResult(529, None, "failed", reason="claim_failed: lock held")

    monkeypatch.setattr(worklink_cmd, "run_worklink", fake_run_worklink)

    with pytest.raises(SystemExit) as exc:
        main(["worklink", "run", "529", "--home", str(tmp_path), "--repo", str(tmp_path)])

    assert exc.value.code == 1
    assert "worklink #529 attempt None: failed — claim_failed: lock held" in capsys.readouterr().out


def _state(
    home: Path,
    issue_id: int,
    pid: int,
    *,
    ticks: int | None,
    started_at: datetime,
) -> WorklinkRunState:
    state = WorklinkRunState(
        issue_id=issue_id,
        attempt=2,
        backend="opencode",
        compute_name="local_subprocess",
        handle_substrate="local_subprocess",
        handle_identifier=str(pid),
        branch=f"issue/{issue_id}-a2",
        base_ref="main",
        local_base="main",
        repo="/repo",
        repo_url="",
        test_command="pytest",
        started_at=started_at.isoformat(),
        checkout=f"/repo/.worklink/{issue_id}-2",
        process_start_ticks=ticks,
    )
    save_run_state(home, state)
    return state


def _provider_state(home: Path, issue_id: int, pid: int, *, ticks: int | None,
                    started_at: datetime) -> None:
    from mimir_cultivate.worklink.run_state import WorklinkRunState, save_run_state

    save_run_state(home, WorklinkRunState(
        issue_id=issue_id, attempt=2, backend="opencode",
        compute_name="local_subprocess", handle_substrate="local_subprocess",
        handle_identifier=str(pid), branch=f"issue/{issue_id}-a2",
        base_ref="main", local_base="main", repo="/repo", repo_url="",
        test_command="pytest", started_at=started_at.isoformat(),
        checkout=f"/repo/.worklink/{issue_id}-2", process_start_ticks=ticks,
    ))


def test_leaf_cli_interruption_records_once_with_retained_pointers_and_reraises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir_cultivate.commands as worklink_cmd
    import mimir_cultivate.worklink.orchestrator as orchestrator

    state = _state(
        tmp_path,
        441,
        999_999_999,
        ticks=1,
        started_at=datetime.now(UTC),
    )
    recorded: list[dict[str, object]] = []

    def interrupted(**kwargs: object) -> WorklinkRunResult:
        raise KeyboardInterrupt("operator stop")

    monkeypatch.setattr(worklink_cmd, "run_worklink", interrupted)
    monkeypatch.setattr(
        orchestrator,
        "_record_run_failure",
        lambda **kwargs: recorded.append(kwargs),
    )

    with pytest.raises(KeyboardInterrupt, match="operator stop"):
        main([
            "worklink",
            "run",
            "441",
            "--autonomous",
            "--home",
            str(tmp_path),
            "--repo",
            str(tmp_path / "repo"),
        ])

    assert len(recorded) == 1
    assert recorded[0]["attempt"] == state.attempt
    assert recorded[0]["preserved_ref"] == state.branch
    assert recorded[0]["work_path"] == state.checkout
    assert recorded[0]["exit_status"] == 130


def test_factory_cli_interruption_records_once_with_all_retained_pointers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir_cultivate.commands as worklink_cmd
    import mimir_cultivate.worklink.orchestrator as orchestrator

    sandbox = tmp_path / ".factory-sandboxes" / "chainlink-700"
    sandbox.mkdir(parents=True)
    retained = FactoryRunRecord(
        run_id="chainlink-700",
        issue_id=700,
        attempt=3,
        repository="owner/repo",
        base_ref="main",
        branch="feature/chainlink-700",
        launcher="/opt/factory.js",
        sandbox=str(sandbox),
        session="session-1",
        handle=None,
        status=None,
        observed_at=None,
        controller_phase="running",
        transcript=str(tmp_path / "transcript.json"),
    )
    save_factory_record(tmp_path, retained)
    recorded: list[dict[str, object]] = []

    def interrupted(**kwargs: object) -> WorklinkRunResult:
        raise KeyboardInterrupt("operator stop")

    monkeypatch.setattr(worklink_cmd, "run_worklink_epic", interrupted)
    monkeypatch.setattr(
        orchestrator,
        "_record_run_failure",
        lambda **kwargs: recorded.append(kwargs),
    )

    with pytest.raises(KeyboardInterrupt, match="operator stop"):
        main([
            "worklink",
            "run-epic",
            "700",
            "--autonomous",
            "--home",
            str(tmp_path),
            "--repo",
            str(tmp_path / "repo"),
        ])

    assert len(recorded) == 1
    assert recorded[0]["attempt"] == retained.attempt
    assert recorded[0]["preserved_ref"] == retained.branch
    assert recorded[0]["run_id"] == retained.run_id
    assert recorded[0]["work_path"] == retained.sandbox
    assert recorded[0]["transcript_path"] == retained.transcript
    assert recorded[0]["exit_status"] == 130


@pytest.mark.parametrize("kind", ["leaf", "factory"])
def test_cli_owned_inner_interruption_does_not_fallback_record(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: str,
) -> None:
    import asyncio
    from types import SimpleNamespace

    import mimir_cultivate.commands as worklink_cmd
    import mimir_cultivate.worklink.orchestrator as orchestrator
    from mimir_cultivate.worklink import daemon_health
    from mimir_cultivate.worklink.backends.feature_factory import FeatureFactoryBackend
    from mimir_cultivate.worklink.backends.registry import WorklinkConfig, WorklinkDefaults
    from mimir_cultivate.worklink.claims import ClaimRecord, ClaimResult
    from mimir_cultivate.worklink.compute import LocalSubprocessComputeBackend

    monkeypatch.setattr(daemon_health, "daemon_health", lambda env: {"ok": True})
    home = tmp_path / "home"
    repo = tmp_path / "repo"
    home.mkdir()
    repo.mkdir()
    issue_id = 700 if kind == "factory" else 441
    if kind == "factory":
        (repo / ".factory.json").write_text(json.dumps({
            "resolve": 'printf %s "$MIMIR_WORK_ITEM_JSON"', "verify": "true",
        }))
    (repo / ".git").mkdir()
    labels = ["worklink", "worklink:epic", "worklink:ready"] if kind == "factory" else [
        "worklink",
        "worklink:ready",
    ]
    issue = json.dumps({
        "id": issue_id,
        "title": "owned interruption",
        "description": (
            "Acceptance criteria:\n- [ ] do it\n\n"
            "Review criteria:\n- reviewer checks it\n\n"
            "Worklink notes:\n- Scope: test\n- Out of scope: none\n"
            "- Suggested test command: pytest -q\n"
        ),
        "labels": labels,
        "comments": [],
    })

    def runner(
        args: list[str] | str, **kwargs: object,
    ) -> subprocess.CompletedProcess[str]:
        if isinstance(args, list) and args[:3] == ["chainlink", "issue", "show"]:
            return subprocess.CompletedProcess(args, 0, issue, "")
        if isinstance(args, list) and args[:4] == ["git", "-C", str(repo), "config"]:
            return subprocess.CompletedProcess(
                args, 0, "git@github.com:owner/repo.git\n", ""
            )
        return subprocess.CompletedProcess(args, 0, "", "")

    config = WorklinkConfig(
        defaults=WorklinkDefaults(allow_autonomous_local_subprocess=True)
    )
    compute = LocalSubprocessComputeBackend()
    backend = SimpleNamespace(name="fake")
    registry = SimpleNamespace(
        get=lambda name: backend,
        select=lambda **kwargs: backend,
        select_compute=lambda **kwargs: compute,
    )
    claim = ClaimRecord(issue_id, 1, "agent", datetime.now(UTC))

    def claim_issue(self: object, *args: object, **kwargs: object) -> ClaimResult:
        before_claim = kwargs.get("before_claim")
        if callable(before_claim):
            before_claim()
        return ClaimResult(True, claim)

    def interrupt_checkout(*args: object, **kwargs: object) -> object:
        raise KeyboardInterrupt("owned inner stop")

    real_record = orchestrator._record_run_failure
    writes: list[dict[str, object]] = []

    def record_once(**kwargs: object) -> dict[str, object] | None:
        writes.append(kwargs)
        return real_record(**kwargs)

    monkeypatch.setattr(WorklinkConfig, "load", lambda *_: config)
    if kind == "leaf":
        # Since #2379 an ordinary leaf claim is admitted only with Chainlink's
        # exact reservation receipt, so claim through a tracker that reports
        # its lock table and posted claim comment instead of stubbing it.
        from tests.test_worklink_orchestrator import TRACKER_LOCK_CLAIMANT, with_chainlink_tracker

        monkeypatch.setenv("MIMIR_WORKLINK_AGENT_ID", TRACKER_LOCK_CLAIMANT)
        runner = with_chainlink_tracker(runner)
    else:
        monkeypatch.setattr(orchestrator.ChainlinkClaims, "claim_issue", claim_issue)
    monkeypatch.setattr(orchestrator, "_create_backend_checkout", interrupt_checkout)
    monkeypatch.setattr(orchestrator, "_record_run_failure", record_once)
    monkeypatch.setattr(FeatureFactoryBackend, "admit", lambda self: Path("/factory.js"))

    if kind == "leaf":
        def owned_run(**kwargs: object) -> WorklinkRunResult:
            return asyncio.run(
                orchestrator.WorklinkRunner(
                    home=home,
                    repo=repo,
                    runner=runner,
                    registry=registry,
                ).run(
                    issue_id,
                    backend_name="fake",
                    autonomous=True,
                )
            )

        monkeypatch.setattr(worklink_cmd, "run_worklink", owned_run)
        argv = ["worklink", "run", str(issue_id)]
    else:
        def owned_epic(**kwargs: object) -> WorklinkRunResult:
            return asyncio.run(
                orchestrator.WorklinkRunner(
                    home=home,
                    repo=repo,
                    runner=runner,
                ).run_epic(issue_id, autonomous=True)
            )

        monkeypatch.setattr(worklink_cmd, "run_worklink_epic", owned_epic)
        argv = ["worklink", "run-epic", str(issue_id)]

    with pytest.raises(KeyboardInterrupt, match="owned inner stop"):
        main([
            *argv,
            "--autonomous",
            "--home",
            str(home),
            "--repo",
            str(repo),
        ])

    assert len(writes) == 1
    assert writes[0]["issue_id"] == issue_id
    assert writes[0]["exit_status"] == 130


def test_status_classifies_all_states_and_disagreements(tmp_path: Path) -> None:
    now = datetime.now(UTC)
    _state(
        tmp_path,
        1,
        os.getpid(),
        ticks=process_start_ticks(os.getpid()),
        started_at=now - timedelta(minutes=2),
    )
    _state(tmp_path, 2, 999_999_999, ticks=1, started_at=now - timedelta(minutes=3))

    calls: list[list[str]] = []
    issue_details = {
        1: {"id": 1, "labels": ["worklink:in-progress"]},
        2: {"id": 2, "labels": ["worklink:ready"]},
        3: {"id": 3, "labels": ["worklink:in-progress"]},
        4: {"id": 4, "labels": ["worklink:ready"]},
        5: {"id": 5, "labels": ["bug"]},
    }

    def runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        if args[2] == "list":
            payload = [{"id": issue_id, "status": "open"} for issue_id in range(1, 6)]
        else:
            payload = issue_details[int(args[3])]
        return subprocess.CompletedProcess(
            args, 0, stdout=json.dumps(payload), stderr=""
        )

    rows = worklink_status(tmp_path, runner=runner, now=now)
    assert {row.issue_id: row.classification for row in rows} == {
        1: "running",
        2: "orphaned",
        3: "unrecorded",
        4: "clean",
    }
    assert rows[0].elapsed_s == 120
    assert rows[0].disagreement is None
    assert rows[1].disagreement == "run state present but worklink:in-progress label absent"
    assert rows[2].disagreement == "worklink:in-progress label present but run state absent"
    assert any(row.label_in_progress for row in rows)
    assert calls == [
        ["chainlink", "issue", "list", "--status", "open", "--json"],
        *[
            ["chainlink", "issue", "show", str(issue_id), "--json"]
            for issue_id in range(1, 6)
        ],
    ]


@pytest.fixture
def status_factory_record(tmp_path: Path) -> FactoryRunRecord:
    record = FactoryRunRecord(
        run_id="989", issue_id=7, attempt=6, repository="owner/repo",
        base_ref="main", branch="feature/989", launcher="/opt/factory.js",
        sandbox=str(tmp_path / ".factory-sandboxes" / "989"),
        session="ses_status", opencode_session_id="ses_status",
        handle=LaunchHandle(
            substrate="opencode_daemon", identifier="ses_status",
            opencode_session_id="ses_status", launch_generation="generation",
        ),
        status=None, observed_at="2026-11-30T00:23:00Z",
        controller_phase="running",
        source_reference="https://github.com/owner/repo/issues/989",
        session_checkout=str(tmp_path),
    )
    _write_status_factory_record(tmp_path, record)
    return record


def _write_status_factory_record(home: Path, record: FactoryRunRecord) -> None:
    # These are read-path tests; do not involve the controller's writer locks.
    path = home / "state/worklink/factory-runs" / f"{record.run_id}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(record.to_json()))


def _factory_status_runner(*, labels: list[str] | None = None, status: object = "open"):
    from mimir_cultivate.worklink.claims import ClaimRecord

    claim = ClaimRecord(7, 6, "worker", datetime(2026, 11, 30, tzinfo=UTC))

    def runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        # No open issues: retained factory records must participate in discovery.
        payload = [] if args[2] == "list" else {
            "id": int(args[3]),
            "status": status,
            "labels": labels if labels is not None else ["worklink:epic", "worklink:in-progress"],
            "comments": [{"content": claim.to_comment()}],
        }
        assert args[1:3] in (["issue", "list"], ["issue", "show"])
        return subprocess.CompletedProcess(args, 0, stdout=json.dumps(payload), stderr="")

    return runner


@pytest.mark.parametrize("explicit", [False, True])
def test_status_factory_source_record_running(
    tmp_path: Path, status_factory_record: FactoryRunRecord, explicit: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir_cultivate.worklink.control as control

    def no_lock(*args, **kwargs):
        pytest.fail("status must not acquire locks")

    for name in ("_claim_mutex", "factory_checkout_interlock", "factory_issue_resource_lock"):
        monkeypatch.setattr(control, name, no_lock)
    before = {path.relative_to(tmp_path): path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()}
    rows = worklink_status(
        tmp_path, issue_ids=[7] if explicit else [], runner=_factory_status_runner(),
        now=datetime(2026, 11, 30, 0, 25, tzinfo=UTC),
    )
    assert len(rows) == 1
    row = rows[0]
    assert row.issue_id == 7
    assert row.classification == "running"
    assert row.state is None
    assert row.factory_record == status_factory_record
    assert row.factory_record.attempt == 6
    assert row.factory_run_id == "989"
    assert row.elapsed_s == 1500  # Claim start, not the 00:23 observation.
    assert row.disagreement is None
    assert {path.relative_to(tmp_path): path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()} == before


@pytest.mark.parametrize("phase,needs_human", [("parked", False), ("needs-human", False), ("running", True)])
def test_status_factory_parked(
    tmp_path: Path, status_factory_record: FactoryRunRecord, phase: str, needs_human: bool,
) -> None:
    from mimir_cultivate.worklink.factory_state import FactoryStatus

    status = FactoryStatus(
        run_id="989", valid=True, sandbox_path=status_factory_record.sandbox, status="needs-human",
    ) if needs_human else None
    _write_status_factory_record(tmp_path, replace(status_factory_record, controller_phase=phase, status=status))
    row = worklink_status(tmp_path, runner=_factory_status_runner(labels=["worklink:epic"]))[0]
    assert row.classification == "parked"
    assert row.factory_run_id == "989"
    assert row.disagreement is None


@pytest.mark.parametrize("driver", ["daemon", "local"])
def test_status_factory_dead_driver_is_orphaned(
    tmp_path: Path, status_factory_record: FactoryRunRecord, driver: str,
) -> None:
    record = replace(status_factory_record, children_reaped=True)
    if driver == "local":
        record = replace(
            record, session=None, opencode_session_id=None, lock_session=None,
            handle=LaunchHandle(substrate="local_subprocess", identifier="999999999",
                                shim_pid=999_999_999, process_start_ticks=1),
        )
    _write_status_factory_record(tmp_path, record)
    row = worklink_status(tmp_path, runner=_factory_status_runner())[0]
    assert row.classification == "orphaned"
    assert row.disagreement is None


@pytest.mark.parametrize("labels,disagreement", [
    ([], "factory record active but worklink:in-progress label absent"),
    (None, "labels unavailable: offline"),
])
def test_status_factory_label_disagreement(
    tmp_path: Path, status_factory_record: FactoryRunRecord,
    labels: list[str] | None, disagreement: str,
) -> None:
    def offline(args):
        return subprocess.CompletedProcess(args, 1, stdout="", stderr="offline")

    row = worklink_status(
        tmp_path, issue_ids=[7],
        runner=offline if labels is None else _factory_status_runner(labels=labels),
    )[0]
    assert row.classification == ("unknown" if labels is None else "running")
    assert row.disagreement == (
        f"issue open/closed state unavailable; {disagreement}" if labels is None else disagreement
    )


@pytest.mark.parametrize("explicit", [False, True])
@pytest.mark.parametrize("phase", ["parked", "published-with-controller-error", "running"])
@pytest.mark.parametrize("publication", [False, True])
def test_status_factory_closed_issue_is_retained(
    tmp_path: Path, status_factory_record: FactoryRunRecord, explicit: bool,
    phase: str, publication: bool,
) -> None:
    _write_status_factory_record(tmp_path, replace(status_factory_record, controller_phase=phase))
    if publication:
        path = tmp_path / "state/worklink/publications/7.json"
        path.parent.mkdir(parents=True)
        path.write_text("{}")
    row = worklink_status(
        tmp_path, issue_ids=[7] if explicit else [],
        runner=_factory_status_runner(status="closed"),
    )[0]
    assert row.classification == "closed-retained"
    assert row.factory_run_id == "989"
    assert row.elapsed_s is None
    assert row.disagreement.startswith(
        "retained factory record for a closed issue; archive with "
        "mimir worklink archive-factory-run 7"
    )
    assert "no active factory record" not in row.disagreement
    if publication:
        assert "retained publication intent" in row.disagreement


@pytest.mark.parametrize("phase", ["running", "parked", "published-with-controller-error"])
@pytest.mark.parametrize("failure", ["missing", "null", "invalid", "offline", "json"])
@pytest.mark.parametrize("publication", [False, True])
def test_status_factory_unavailable_issue_state_is_unknown(
    tmp_path: Path, status_factory_record: FactoryRunRecord, phase: str,
    failure: str, publication: bool,
) -> None:
    _write_status_factory_record(tmp_path, replace(status_factory_record, controller_phase=phase))
    if publication:
        path = tmp_path / "state/worklink/publications/7.json"
        path.parent.mkdir(parents=True)
        path.write_text("{}")
    base_runner = _factory_status_runner(status=None if failure == "null" else "invalid")

    def runner(args):
        if failure == "offline":
            return subprocess.CompletedProcess(args, 1, stdout="", stderr="offline")
        if failure == "json":
            return subprocess.CompletedProcess(args, 0, stdout="not JSON", stderr="")
        result = base_runner(args)
        if failure == "missing":
            payload = json.loads(result.stdout)
            payload.pop("status")
            result.stdout = json.dumps(payload)
        return result

    row = worklink_status(tmp_path, issue_ids=[7], runner=runner)[0]
    assert row.classification == "unknown"
    assert "issue open/closed state unavailable" in row.disagreement
    assert row.elapsed_s is None
    if publication:
        assert "retained publication intent" in row.disagreement


@pytest.mark.parametrize("status,expected", [("open", "running"), ("closed", "closed-retained")])
def test_status_factory_issue_state_independent_of_labels(
    tmp_path: Path, status_factory_record: FactoryRunRecord, status: str, expected: str,
) -> None:
    def runner(args):
        return subprocess.CompletedProcess(args, 0, stdout=json.dumps({"status": status}), stderr="")

    row = worklink_status(tmp_path, issue_ids=[7], runner=runner)[0]
    assert row.classification == expected
    if status == "open":
        assert row.disagreement == "labels unavailable: chainlink issue show 7 omitted labels"
    else:
        assert "retained factory record for a closed issue" in row.disagreement


def test_status_factory_inactive_label_disagreement(
    tmp_path: Path, status_factory_record: FactoryRunRecord,
) -> None:
    _write_status_factory_record(tmp_path, replace(status_factory_record, controller_phase="parked"))
    row = worklink_status(tmp_path, runner=_factory_status_runner())[0]
    assert row.classification == "parked"
    assert row.disagreement == "worklink:in-progress label present but no active factory record"


def test_status_factory_newest_attempt_wins(
    tmp_path: Path, status_factory_record: FactoryRunRecord,
) -> None:
    older = replace(
        status_factory_record, run_id="chainlink-7", attempt=5, controller_phase="parked",
        sandbox=str(tmp_path / ".factory-sandboxes" / "chainlink-7"),
    )
    _write_status_factory_record(tmp_path, older)
    row = worklink_status(tmp_path, runner=_factory_status_runner())[0]
    assert row.classification == "running"
    assert row.factory_run_id == "989"


def test_status_epic_without_any_record_is_still_unrecorded(tmp_path: Path) -> None:
    row = worklink_status(tmp_path, issue_ids=[7], runner=_factory_status_runner())[0]
    assert row.classification == "unrecorded"
    assert row.disagreement == "worklink:in-progress label present but run state absent"
    assert row.factory_record is None
    assert row.factory_run_id is None


@pytest.mark.parametrize("with_label", [False, True])
def test_status_factory_malformed_record_is_unknown(
    tmp_path: Path, status_factory_record: FactoryRunRecord, with_label: bool,
) -> None:
    path = tmp_path / "state/worklink/factory-runs/989.json"
    payload = status_factory_record.to_json()
    payload["version"] = 999
    path.write_text(json.dumps(payload))
    row = worklink_status(
        tmp_path, runner=_factory_status_runner(labels=["worklink:in-progress"] if with_label else []),
    )[0]
    assert row.issue_id == 7
    assert row.classification == "unknown"
    assert row.factory_run_id == "989"
    assert "unsupported factory record version" in row.disagreement
    assert str(path) in row.disagreement


@pytest.mark.parametrize("key", ["chainlink-7", "989"])
def test_status_factory_unparseable_record_does_not_guess_source_issue(tmp_path: Path, key: str) -> None:
    path = tmp_path / "state/worklink/factory-runs" / f"{key}.json"
    path.parent.mkdir(parents=True)
    path.write_text("corrupt")
    rows = worklink_status(tmp_path, runner=_factory_status_runner(labels=[]))
    assert len(rows) == 1
    assert rows[0].issue_id == (7 if key == "chainlink-7" else None)
    assert rows[0].classification == "unknown"
    assert rows[0].factory_run_id == key
    assert "factory record is malformed" in rows[0].disagreement


def test_status_factory_unreadable_record_is_unknown(
    tmp_path: Path, status_factory_record: FactoryRunRecord, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir_cultivate.worklink.factory_state as factory_state

    original = factory_state.os.open

    def unreadable(path, *args, **kwargs):
        if Path(path).name == "989.json":
            raise PermissionError("unreadable")
        return original(path, *args, **kwargs)

    monkeypatch.setattr(factory_state.os, "open", unreadable)
    rows = worklink_status(tmp_path, runner=_factory_status_runner(labels=[]))
    assert len(rows) == 1
    assert rows[0].classification == "unknown"
    assert "factory record cannot be read" in rows[0].disagreement


def test_status_factory_directory_read_error_is_unknown(tmp_path: Path) -> None:
    directory = tmp_path / "state/worklink/factory-runs"
    directory.parent.mkdir(parents=True)
    directory.write_text("not a directory")
    rows = worklink_status(tmp_path, runner=_factory_status_runner(labels=[]))
    assert len(rows) == 1
    assert rows[0].classification == "unknown"
    assert "factory record directory" in rows[0].disagreement


@pytest.mark.parametrize("corrupt", [False, True])
def test_status_factory_does_not_change_leaf_row(
    tmp_path: Path, status_factory_record: FactoryRunRecord,
    corrupt: bool,
) -> None:
    from mimir_cultivate.worklink.control import WorklinkStatus

    now = datetime.now(UTC)
    state = _state(tmp_path, 7, os.getpid(), ticks=process_start_ticks(os.getpid()), started_at=now)
    if corrupt:
        path = tmp_path / "state/worklink/factory-runs/989.json"
        payload = status_factory_record.to_json()
        payload["version"] = 999
        path.write_text(json.dumps(payload))
    row = worklink_status(tmp_path, runner=_factory_status_runner(), now=now)[0]
    assert row == WorklinkStatus(7, "running", True, state, 0)


@pytest.mark.parametrize("use_checkout", [False, True])
def test_status_factory_cli_shows_source_run_and_existing_columns(
    tmp_path: Path, status_factory_record: FactoryRunRecord, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], use_checkout: bool,
) -> None:
    import mimir_cultivate.worklink.control as control
    monkeypatch.setattr("mimir_cultivate.worklink.daemon_health.daemon_health",
                        lambda env: {"daemon_enabled": False})

    if not use_checkout:
        _write_status_factory_record(tmp_path, replace(status_factory_record, session_checkout=None))
    monkeypatch.setattr(control, "_runner", lambda *a: _factory_status_runner())
    with pytest.raises(SystemExit) as exc:
        main(["worklink", "status", "7", "--home", str(tmp_path)])
    assert exc.value.code == 0
    output = capsys.readouterr().out
    assert output.splitlines()[0] == (
        "ISSUE  STATE       ATTEMPT  BACKEND           BRANCH                    CHECKOUT  ELAPSED"
    )
    assert output.splitlines()[1].split()[:6] == [
        "7", "running", "6", "feature_factory", "feature/989",
        str(tmp_path) if use_checkout else status_factory_record.sandbox,
    ]
    assert "factory run: 989" in output
    assert "disagreement" not in output


@pytest.mark.parametrize("classifications", [[], ["clean", "running", "failed", "future-state", "unknown"]])
def test_status_json_cli_has_wire_clean_classifications(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    classifications: list[str],
) -> None:
    import mimir_cultivate.commands as commands
    from mimir_cultivate.worklink.control import WorklinkStatus

    monkeypatch.setattr("mimir_cultivate.worklink.daemon_health.daemon_health",
                        lambda env: {"daemon_enabled": True, "daemon_state": "ready", "zombie_count": 0,
                                     "zombie_parents": [{"binary": "opencode-pty", "parent_pid": 321, "count": 0}]})
    rows = [WorklinkStatus(index, classification, None, None, None, disagreement="annotation")
            for index, classification in enumerate(classifications, 1)]
    if rows:
        rows.append(WorklinkStatus(None, "unknown", None, None, None))
    calls = []

    def status(home, *, issue_ids):
        calls.append((home, issue_ids))
        return rows

    monkeypatch.setattr(commands, "worklink_status", status)
    with pytest.raises(SystemExit) as exc:
        main(["worklink", "status", "7", "--home", str(tmp_path), "--json"])
    assert exc.value.code == 0
    captured = capsys.readouterr()
    assert json.loads(captured.out) == [
        {"issue_id": row.issue_id, "classification": row.classification} for row in rows
    ]
    assert captured.err == ""
    assert calls == [(tmp_path.resolve(), [7])]


def test_status_json_cli_failure_has_no_stdout(monkeypatch, capsys):
    import mimir_cultivate.commands as commands

    monkeypatch.setattr("mimir_cultivate.worklink.daemon_health.daemon_health",
                        lambda env: {"daemon_enabled": True, "daemon_state": "ready"})

    def status(*args, **kwargs):
        raise RuntimeError("status unavailable")

    monkeypatch.setattr(commands, "worklink_status", status)
    with pytest.raises(SystemExit) as exc:
        main(["worklink", "status", "--json"])
    assert exc.value.code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err == "error: status unavailable\n"


def test_status_leaf_cli_output_is_unchanged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    import mimir_cultivate.worklink.control as control
    monkeypatch.setattr("mimir_cultivate.worklink.daemon_health.daemon_health",
                        lambda env: {"daemon_enabled": False})

    _state(tmp_path, 7, os.getpid(), ticks=process_start_ticks(os.getpid()),
           started_at=datetime.now(UTC) - timedelta(minutes=2))
    monkeypatch.setattr(control, "_runner", lambda *a: _factory_status_runner())
    monkeypatch.setattr(control, "elapsed_seconds", lambda *a, **kw: 120)
    with pytest.raises(SystemExit) as exc:
        main(["worklink", "status", "7", "--home", str(tmp_path)])
    assert exc.value.code == 0
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 2
    assert lines[0] == "ISSUE  STATE       ATTEMPT  BACKEND           BRANCH                    CHECKOUT  ELAPSED"
    assert lines[1] == (
        f"{7:<6} {'running':<11} {'2':<8} {'opencode':<17} "
        f"{'issue/7-a2':<25} {'/repo/.worklink/7-2':<9} 0:02:00"
    )


@pytest.mark.parametrize("content", ['{"issue": 4, "attempt": 1}', "", "corrupt"])
def test_status_discovers_retained_publication_and_gives_clear_command(
    tmp_path: Path, content: str,
) -> None:
    import shlex

    home = tmp_path / "operator's home"
    path = home / "state" / "worklink" / "publications" / "4.json"
    path.parent.mkdir(parents=True)
    path.write_text(content)
    (path.parent / "4.json.archived").write_text(content)
    (path.parent / "invalid.json").write_text(content)

    def runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        payload = [] if args[2] == "list" else {"labels": []}
        return subprocess.CompletedProcess(args, 0, stdout=json.dumps(payload), stderr="")

    rows = worklink_status(home, runner=runner)
    assert len(rows) == 1
    assert rows[0].issue_id == 4
    assert rows[0].classification == "publication-pending"
    assert rows[0].disagreement is not None
    assert "reconcile the remote PR/evidence" in rows[0].disagreement
    command = rows[0].disagreement.split("clear command: ")[1]
    assert shlex.split(command) == ["rm", "--", str(path)]
    assert path.read_text() == content
    path.unlink()
    assert worklink_status(home, runner=runner) == []


@pytest.mark.parametrize("marker", [True, False])
def test_status_names_no_pr_release_for_protected_pending_request(tmp_path: Path, marker: bool) -> None:
    """A protected pending PR request is not released by removing its marker (#2379 D1)."""
    from mimir_cultivate.worklink import pr_ownership as ownership

    ownership.begin_leaf_publication(tmp_path, "acme/widget", "worklink/4-2", 4, 2, head_repo="acme/widget",
                                     recovery={"state": {}, "claim": ""})
    ownership.set_leaf_open_stage(tmp_path, 4, 2, "sending")
    path = tmp_path / "state" / "worklink" / "publications" / "4.json"
    if marker:
        path.parent.mkdir(parents=True)
        path.write_text('{"issue": 4, "attempt": 2}')

    def runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        payload = [] if args[2] == "list" else {"labels": []}
        return subprocess.CompletedProcess(args, 0, stdout=json.dumps(payload), stderr="")

    [row] = worklink_status(tmp_path, runner=runner)
    assert row.issue_id == 4
    assert row.classification == "publication-pending"
    assert ("retained publication intent" in row.disagreement) is marker
    assert "protected PR request pending for attempt 2 on refs/heads/worklink/4-2" in row.disagreement
    assert "removing the publication marker does not release it" in row.disagreement
    assert row.disagreement.endswith(
        "release command: mimir worklink release-publication 4 --attempt 2 --no-pr --reason <why>"
    )
    assert "clear command" not in row.disagreement and "rm --" not in row.disagreement


def test_status_retained_publication_preserves_live_state_and_label_errors(tmp_path: Path) -> None:
    _state(tmp_path, 4, os.getpid(), ticks=process_start_ticks(os.getpid()),
           started_at=datetime.now(UTC))
    path = tmp_path / "state" / "worklink" / "publications" / "4.json"
    path.parent.mkdir(parents=True)
    path.write_text("")

    def runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(args, 1, stdout="", stderr="offline")

    row = worklink_status(tmp_path, issue_ids=[4], runner=runner)[0]
    assert row.classification == "running"
    assert row.disagreement is not None
    assert "labels unavailable: offline" in row.disagreement
    assert "retained publication intent" in row.disagreement


def test_status_explicit_ids_skip_open_issue_discovery(tmp_path: Path) -> None:
    calls: list[list[str]] = []
    _state(
        tmp_path,
        3,
        os.getpid(),
        ticks=process_start_ticks(os.getpid()),
        started_at=datetime.now(UTC),
    )

    def runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        return subprocess.CompletedProcess(
            args,
            0,
            stdout=json.dumps({"id": int(args[3]), "labels": ["worklink:ready"]}),
            stderr="",
        )

    rows = worklink_status(tmp_path, issue_ids=[4], runner=runner)

    assert [row.issue_id for row in rows] == [4]
    assert calls == [["chainlink", "issue", "show", "4", "--json"]]


def test_status_rejects_non_collection_list_payload(tmp_path: Path) -> None:
    def runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(args, 0, stdout="null", stderr="")

    with pytest.raises(RuntimeError, match="invalid JSON payload"):
        worklink_status(tmp_path, runner=runner)


def test_status_reports_labels_unavailable_instead_of_absent(tmp_path: Path) -> None:
    now = datetime.now(UTC)
    _state(
        tmp_path,
        5,
        os.getpid(),
        ticks=process_start_ticks(os.getpid()),
        started_at=now,
    )

    def runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        # This is the real `issue list --json` item shape: it has neither labels
        # nor blocked_by, and is invalid as an `issue show` label response.
        payload = {
            "closed_at": None,
            "created_at": "2026-07-31T00:00:00Z",
            "description": "",
            "id": int(args[3]),
            "parent_id": None,
            "priority": 0,
            "status": "open",
            "title": "Issue",
            "updated_at": "2026-07-31T00:00:00Z",
        }
        return subprocess.CompletedProcess(args, 0, stdout=json.dumps(payload), stderr="")

    rows = worklink_status(tmp_path, issue_ids=[5, 6], runner=runner, now=now)

    assert [row.classification for row in rows] == ["running", "unknown"]
    assert all(row.label_in_progress is None for row in rows)
    assert [row.disagreement for row in rows] == [
        "labels unavailable: chainlink issue show 5 omitted labels",
        "labels unavailable: chainlink issue show 6 omitted labels",
    ]


def test_status_bounds_chainlink_subprocesses(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import mimir_cultivate.worklink.control as control

    calls: list[tuple[list[str], int | None]] = []

    def fake_run(
        args: list[str],
        *,
        cwd: Path,
        capture_output: bool,
        text: bool,
        check: bool,
        timeout: int | None = None,
    ) -> subprocess.CompletedProcess[str]:
        calls.append((args, timeout))
        if args[2] == "list":
            return subprocess.CompletedProcess(args, 0, stdout='[{"id": 7}]', stderr="")
        raise subprocess.TimeoutExpired(args, timeout or 0, stderr="wedged")

    monkeypatch.setattr(control.subprocess, "run", fake_run)

    rows = worklink_status(tmp_path)

    assert [row.classification for row in rows] == ["unknown"]
    assert rows[0].label_in_progress is None
    assert rows[0].disagreement == (
        "labels unavailable: wedged\nchainlink timed out after 10s"
    )
    assert calls == [
        (["chainlink", "issue", "list", "--status", "open", "--json"], 10),
        (["chainlink", "issue", "show", "7", "--json"], 10),
    ]


@pytest.mark.skipif(not Path("/proc").is_dir(), reason="requires procfs")
def test_stop_clears_state_claim_and_label_and_missing_is_noop(tmp_path: Path) -> None:
    # A verified stop requires Linux's stable process birth marker from /proc.
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        start_new_session=True,
    )
    calls: list[list[str]] = []

    def runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    try:
        ticks = process_start_ticks(proc.pid)
        assert ticks is not None
        _state(tmp_path, 7, proc.pid, ticks=ticks, started_at=datetime.now(UTC))
        result = stop_worklink(tmp_path, 7, runner=runner)
        assert result.stopped
        assert result.state_cleared and result.claim_released and result.label_cleared
        assert load_run_state(tmp_path, 7) is None
        assert ["chainlink", "locks", "release", "7"] in calls
        assert ["chainlink", "issue", "unlabel", "7", "worklink:in-progress"] in calls

        calls.clear()
        missing = stop_worklink(tmp_path, 8, runner=runner)
        assert not missing.stopped and missing.reason == "no live run"
        assert calls == []
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGKILL)
        proc.wait()


@pytest.mark.skipif(not Path("/proc").is_dir(), reason="requires procfs")
def test_stop_clears_state_for_reused_pid_without_signalling(tmp_path: Path) -> None:
    # PID-reuse refusal depends on comparing Linux /proc process birth markers.
    calls: list[list[str]] = []
    _state(
        tmp_path,
        9,
        os.getpid(),
        ticks=(process_start_ticks(os.getpid()) or 0) + 1,
        started_at=datetime.now(UTC),
    )

    result = stop_worklink(
        tmp_path,
        9,
        runner=lambda args: (
            calls.append(list(args))
            or subprocess.CompletedProcess(args, 0, stdout="", stderr="")
        ),
    )

    assert not result.stopped
    assert result.reason == "no live run"
    assert result.state_cleared
    assert calls == []
    assert load_run_state(tmp_path, 9) is None


def test_reconcile_releases_orphan_slot_routes_label_and_leaves_live_lock(
    tmp_path: Path,
) -> None:
    now = datetime.now(UTC)
    _state(
        tmp_path,
        10,
        os.getpid(),
        ticks=process_start_ticks(os.getpid()),
        started_at=now,
    )
    dead = _state(
        tmp_path, 11, 999_999_999, ticks=1, started_at=now - timedelta(seconds=90)
    )
    checkout = tmp_path / "checkout-11"
    checkout.mkdir()
    dead = replace(dead, checkout=str(checkout), local_base="base-sha")
    save_run_state(tmp_path, dead)
    events: list[tuple[str, dict[str, object]]] = []
    locks = {10, 11}
    labels = {10: {"worklink:in-progress"}, 11: {"worklink:in-progress"}}
    calls: list[list[str]] = []

    def runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        if args[1:3] == ["locks", "release"]:
            from mimir_cultivate.worklink.dispatch_failures import (
                dispatch_failure_state_dir,
                load_failure_state,
            )
            from mimir_cultivate.worklink.orchestrator import run_worklink

            incident = load_failure_state(dispatch_failure_state_dir(tmp_path))[
                "issues"
            ]["11"]
            assert incident["active"] is True
            refused = run_worklink(
                home=tmp_path,
                repo=tmp_path / "repo",
                issue_id=11,
                autonomous=True,
            )
            assert refused.status == "refused"
            assert refused.attempt is None
            locks.discard(int(args[3]))
        elif args[1:3] == ["locks", "list"]:
            return subprocess.CompletedProcess(
                args,
                0,
                stdout=json.dumps(
                    {"locks": [{"issue_id": issue} for issue in locks]}
                ),
                stderr="",
            )
        elif args[1:3] == ["issue", "unlabel"]:
            labels[int(args[3])].discard(args[4])
        elif args[1:3] == ["issue", "label"]:
            labels[int(args[3])].add(args[4])
        elif args[1:3] == ["issue", "show"]:
            issue_id = int(args[3])
            return subprocess.CompletedProcess(
                args,
                0,
                stdout=json.dumps(
                    {"id": issue_id, "labels": sorted(labels[issue_id])}
                ),
                stderr="",
            )
        elif args[1:3] == ["issue", "list"]:
            return subprocess.CompletedProcess(args, 0, stdout="[]", stderr="")
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    def git_runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        if args[3:5] == ["rev-parse", "HEAD"]:
            stdout = "local-head\n"
        elif args[3:5] == ["rev-list", "--count"]:
            stdout = "4\n"
        elif args[3:5] == ["ls-remote", "--heads"]:
            stdout = "remote-head\trefs/heads/issue/11-a2\n"
        else:
            raise AssertionError(args)
        return subprocess.CompletedProcess(args, 0, stdout=stdout, stderr="")

    alive = reconcile_run_states(
        tmp_path,
        event_logger=lambda event, **payload: events.append((event, payload)),
        runner=runner,
        git_runner=git_runner,
        now=now,
    )

    assert [state.issue_id for state in alive] == [10]
    assert load_run_state(tmp_path, 10) is not None
    assert load_run_state(tmp_path, 11) is None
    assert locks == {10}
    assert labels[10] == {"worklink:in-progress"}
    assert labels[11] == {"worklink:blocked"}
    assert [call for call in calls if call[1:3] == ["locks", "release"]] == [
        ["chainlink", "locks", "release", "11"]
    ]
    event, payload = events[0]
    assert event == "worklink_run_orphaned"
    assert payload["publication_outcome"] == "determined-unpublished"
    assert payload["unpublished_commits"] is True
    assert payload["resulting_label"] == "worklink:blocked"
    assert payload["lock_released"] is True

    # The authoritative lock count, not merely a mocked call, proves that the
    # dead run returned its slot. Status also has no unrecorded disagreement.
    claims = ChainlinkClaims(agent_id="test", runner=runner)
    assert claims.active_worklink_lock_count() == 1
    concurrency = check_concurrency(tmp_path, claims=claims)
    assert (concurrency.active, concurrency.cap, concurrency.allowed) == (1, 2, True)
    rows = worklink_status(tmp_path, issue_ids=[11], runner=runner)
    assert rows[0].classification == "incident"
    assert rows[0].disagreement is None


def test_orphan_incident_write_failure_preserves_claim_labels_and_run_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir_cultivate.worklink.dispatch_failures as dispatch_failures

    now = datetime.now(UTC)
    state = _state(
        tmp_path, 11, 999_999_999, ticks=1, started_at=now - timedelta(seconds=90)
    )
    checkout = tmp_path / "checkout-11"
    checkout.mkdir()
    state = replace(state, checkout=str(checkout), local_base="base-sha")
    save_run_state(tmp_path, state)
    calls: list[list[str]] = []
    events: list[tuple[str, dict[str, object]]] = []

    def runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        if args[1:3] == ["issue", "show"]:
            return subprocess.CompletedProcess(
                args, 0, stdout='{"labels":["worklink:in-progress"]}', stderr=""
            )
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    def git_runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        if args[3:5] == ["rev-parse", "HEAD"]:
            stdout = "head\n"
        elif args[3:5] == ["rev-list", "--count"]:
            stdout = "0\n"
        else:
            stdout = ""
        return subprocess.CompletedProcess(args, 0, stdout=stdout, stderr="")

    monkeypatch.setattr(
        dispatch_failures,
        "record_failure",
        lambda *args, **kwargs: (_ for _ in ()).throw(OSError("disk full")),
    )

    reconcile_run_states(
        tmp_path,
        runner=runner,
        git_runner=git_runner,
        event_logger=lambda event, **payload: events.append((event, payload)),
        now=now,
    )

    assert load_run_state(tmp_path, 11) == state
    assert not any(call[1:3] == ["locks", "release"] for call in calls)
    assert not any(call[1:3] in (["issue", "comment"], ["issue", "label"], ["issue", "unlabel"]) for call in calls)
    assert events == [(
        "worklink_run_orphan_incident_failed",
        {
            "issue_id": 11,
            "attempt": state.attempt,
            "checkout": str(checkout),
            "error": "disk full",
            "state_retained": True,
        },
    )]


def test_reconcile_empty_orphan_returns_ready(tmp_path: Path) -> None:
    now = datetime.now(UTC)
    state = _state(tmp_path, 12, 999_999_998, ticks=1, started_at=now)
    checkout = tmp_path / "checkout-12"
    checkout.mkdir()
    save_run_state(tmp_path, replace(state, checkout=str(checkout), local_base="base-sha"))
    calls: list[list[str]] = []

    def runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        if args[1:3] == ["issue", "show"]:
            return subprocess.CompletedProcess(args, 0, stdout='{"labels":[]}', stderr="")
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    reconcile_run_states(
        tmp_path,
        runner=runner,
        git_runner=lambda args: subprocess.CompletedProcess(
            args,
            0,
            stdout="head\n" if args[3] == "rev-parse" else "0\n",
            stderr="",
        ),
        now=now,
    )

    assert ["chainlink", "issue", "label", "12", "worklink:ready"] in calls
    assert load_run_state(tmp_path, 12) is None


def test_reconcile_clean_epic_orphan_does_not_rearm_ready(tmp_path: Path) -> None:
    now = datetime.now(UTC)
    state = _state(tmp_path, 1521, 999_999_998, ticks=1, started_at=now)
    checkout = tmp_path / "checkout-1521"
    checkout.mkdir()
    save_run_state(tmp_path, replace(state, checkout=str(checkout), local_base="base-sha"))
    calls: list[list[str]] = []

    def runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        if args[1:3] == ["issue", "show"]:
            return subprocess.CompletedProcess(
                args,
                0,
                stdout=json.dumps({"labels": ["worklink:epic", "worklink:in-progress"]}),
                stderr="",
            )
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    reconcile_run_states(
        tmp_path,
        runner=runner,
        git_runner=lambda args: subprocess.CompletedProcess(
            args,
            0,
            stdout="head\n" if args[3] == "rev-parse" else "0\n",
            stderr="",
        ),
        now=now,
    )

    assert ["chainlink", "issue", "label", "1521", "worklink:ready"] not in calls
    assert ["chainlink", "issue", "label", "1521", "worklink:blocked"] in calls
    comment = next(call[-1] for call in calls if call[1:3] == ["issue", "comment"])
    assert "armed by an operator only" in comment


def test_reconcile_label_lookup_failure_does_not_apply_ready(tmp_path: Path) -> None:
    now = datetime.now(UTC)
    state = _state(tmp_path, 1522, 999_999_997, ticks=1, started_at=now)
    checkout = tmp_path / "checkout-1522"
    checkout.mkdir()
    save_run_state(tmp_path, replace(state, checkout=str(checkout), local_base="base-sha"))
    calls: list[list[str]] = []

    def runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        if args[1:3] == ["issue", "show"]:
            return subprocess.CompletedProcess(args, 1, stdout="", stderr="unavailable")
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    reconcile_run_states(
        tmp_path,
        runner=runner,
        git_runner=lambda args: subprocess.CompletedProcess(
            args,
            0,
            stdout="head\n" if args[3] == "rev-parse" else "0\n",
            stderr="",
        ),
        now=now,
    )

    assert ["chainlink", "issue", "label", "1522", "worklink:ready"] not in calls
    assert ["chainlink", "issue", "label", "1522", "worklink:blocked"] in calls


def test_reconcile_undetermined_records_outcome_and_explains_temporary_block(
    tmp_path: Path,
) -> None:
    now = datetime.now(UTC)
    state = _state(tmp_path, 14, 999_999_996, ticks=1, started_at=now)
    checkout = tmp_path / "checkout-14"
    checkout.mkdir()
    save_run_state(tmp_path, replace(state, checkout=str(checkout), local_base="base-sha"))
    events: list[tuple[str, dict[str, object]]] = []
    calls: list[list[str]] = []

    reconcile_run_states(
        tmp_path,
        runner=lambda args: calls.append(list(args))
        or subprocess.CompletedProcess(args, 0, stdout="", stderr=""),
        git_runner=lambda args: subprocess.CompletedProcess(
            args,
            1 if args[3] == "rev-list" else 0,
            stdout="head\n" if args[3] == "rev-parse" else "",
            stderr="comparison failed" if args[3] == "rev-list" else "",
        ),
        event_logger=lambda event, **payload: events.append((event, payload)),
        now=now,
    )

    event, payload = events[0]
    assert event == "worklink_run_orphaned"
    assert payload["publication_outcome"] == "undetermined"
    assert payload["unpublished_commits"] is None
    assert payload["resulting_label"] == "worklink:blocked"
    [comment] = [call[-1] for call in calls if call[1:3] == ["issue", "comment"]]
    assert "publication status is undetermined" in comment
    assert "pruner removes this checkout" in comment
    record = load_orphan_block_record(tmp_path, 14)
    assert record is not None and record.checkout == str(checkout)


def test_reconcile_missing_checkout_records_undetermined_and_returns_ready(
    tmp_path: Path,
) -> None:
    now = datetime.now(UTC)
    state = _state(tmp_path, 15, 999_999_995, ticks=1, started_at=now)
    missing = tmp_path / "already-pruned-15"
    save_run_state(tmp_path, replace(state, checkout=str(missing), local_base="base-sha"))
    calls: list[list[str]] = []
    events: list[tuple[str, dict[str, object]]] = []

    def runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        if args[1:3] == ["issue", "show"]:
            return subprocess.CompletedProcess(args, 0, stdout='{"labels":[]}', stderr="")
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    reconcile_run_states(
        tmp_path,
        runner=runner,
        event_logger=lambda event, **payload: events.append((event, payload)),
        now=now,
    )

    assert events[0][1]["publication_outcome"] == "undetermined"
    assert events[0][1]["resulting_label"] == "worklink:ready"
    assert ["chainlink", "issue", "label", "15", "worklink:ready"] in calls
    assert load_orphan_block_record(tmp_path, 15) is None


def test_reconcile_then_prune_clears_only_checkout_owned_block(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = datetime.now(UTC)
    repo = tmp_path / "repo"
    repo.mkdir()
    checkout = tmp_path / ".worklink" / repo.name / "16-2"
    checkout.mkdir(parents=True)
    os.utime(checkout, (0, 0))
    state = _state(tmp_path, 16, 999_999_994, ticks=1, started_at=now)
    save_run_state(tmp_path, replace(state, checkout=str(checkout), local_base="base-sha"))
    labels = {"worklink:in-progress"}
    comments: list[str] = []

    def runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        if args[1:3] == ["issue", "unlabel"]:
            labels.discard(args[4])
        elif args[1:3] == ["issue", "label"]:
            labels.add(args[4])
        elif args[1:3] == ["issue", "comment"]:
            comments.append(args[4])
        elif args[1:3] == ["issue", "show"]:
            return subprocess.CompletedProcess(
                args, 0, stdout=json.dumps({"labels": sorted(labels), "comments": comments}), stderr=""
            )
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    reconcile_run_states(
        tmp_path,
        runner=runner,
        git_runner=lambda args: subprocess.CompletedProcess(
            args,
            1 if args[3] == "rev-list" else 0,
            stdout="head\n" if args[3] == "rev-parse" else "",
            stderr="failed" if args[3] == "rev-list" else "",
        ),
        now=now,
    )
    assert labels == {"worklink:blocked"}
    monkeypatch.setattr(
        autonomy, "worklink_defaults",
        lambda home: type("D", (), {"reaper_ttl_s": 0, "factory_resumable_retention_s": 86400})(),
    )

    pruned = autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo, runner=runner)

    assert pruned == [checkout]
    assert not checkout.exists()
    assert labels == {"worklink:ready"}
    assert load_orphan_block_record(tmp_path, 16) is None


def test_pruner_preserves_unpublished_checkout_and_different_block_reason(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = datetime.now(UTC)
    repo = tmp_path / "repo"
    repo.mkdir()
    checkout = tmp_path / ".worklink" / repo.name / "17-2"
    checkout.mkdir(parents=True)
    os.utime(checkout, (0, 0))
    state = _state(tmp_path, 17, 999_999_993, ticks=1, started_at=now)
    save_run_state(tmp_path, replace(state, checkout=str(checkout), local_base="base-sha"))
    labels = {"worklink:in-progress"}
    comments: list[str] = []

    def runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        if args[1:3] == ["issue", "unlabel"]:
            labels.discard(args[4])
        elif args[1:3] == ["issue", "label"]:
            labels.add(args[4])
        elif args[1:3] == ["issue", "comment"]:
            comments.append(args[4])
        elif args[1:3] == ["issue", "show"]:
            return subprocess.CompletedProcess(
                args, 0, stdout=json.dumps({"labels": sorted(labels), "comments": comments}), stderr=""
            )
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    reconcile_run_states(
        tmp_path,
        runner=runner,
        git_runner=lambda args: subprocess.CompletedProcess(
            args,
            0,
            stdout=(
                "head\n"
                if args[3] == "rev-parse"
                else "1\n"
                if args[3] == "rev-list"
                else "other\trefs/heads/issue/17-a2\n"
            ),
            stderr="",
        ),
        now=now,
    )
    monkeypatch.setattr(
        autonomy, "worklink_defaults",
        lambda home: type("D", (), {"reaper_ttl_s": 0, "factory_resumable_retention_s": 86400})(),
    )
    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo, runner=runner) == []
    assert checkout.exists()

    record = load_orphan_block_record(tmp_path, 17)
    assert record is not None
    from mimir_cultivate.worklink.run_state import save_orphan_block_record

    save_orphan_block_record(tmp_path, replace(record, publication_outcome="undetermined"))
    comments.append(
        "WORKLINK_BLOCKED leaf template validation failed before dispatch; re-plan this issue."
    )
    assert autonomy.prune_stale_attempt_checkouts_for_home(tmp_path, repo=repo, runner=runner) == [checkout]
    assert labels == {"worklink:blocked"}


def test_old_prune_cannot_clear_new_attempt_block(tmp_path: Path) -> None:
    from mimir_cultivate.worklink.run_state import save_orphan_block_record

    old = OrphanBlockRecord(
        issue_id=18,
        attempt=1,
        checkout=str(tmp_path / "18-1"),
        publication_outcome="undetermined",
        comment="WORKLINK_BLOCKED orphaned run issue=18 attempt=1",
    )
    new = replace(
        old,
        attempt=2,
        checkout=str(tmp_path / "18-2"),
        comment="WORKLINK_BLOCKED orphaned run issue=18 attempt=2",
    )
    save_orphan_block_record(tmp_path, new)
    calls: list[list[str]] = []

    cleared = autonomy._clear_pruned_orphan_block(
        tmp_path,
        old,
        run=lambda args: calls.append(list(args))
        or subprocess.CompletedProcess(args, 0, stdout="{}", stderr=""),
    )

    assert cleared is False
    assert calls == []
    assert load_orphan_block_record(tmp_path, 18) == new


def test_reconcile_lock_release_failure_retains_state_and_emits_actionable_event(
    tmp_path: Path,
) -> None:
    now = datetime.now(UTC)
    state = _state(tmp_path, 13, 999_999_997, ticks=1, started_at=now)
    checkout = tmp_path / "checkout-13"
    checkout.mkdir()
    save_run_state(tmp_path, replace(state, checkout=str(checkout), local_base="base-sha"))
    events: list[tuple[str, dict[str, object]]] = []
    calls: list[list[str]] = []

    reconcile_run_states(
        tmp_path,
        runner=lambda args: calls.append(list(args))
        or subprocess.CompletedProcess(args, 1, stdout="", stderr="lock owner mismatch"),
        git_runner=lambda args: subprocess.CompletedProcess(
            args, 0, stdout="head\n" if args[3] == "rev-parse" else "0\n", stderr=""
        ),
        event_logger=lambda event, **payload: events.append((event, payload)),
        now=now,
    )

    assert calls == [
        ["chainlink", "issue", "show", "13", "--json"],
        ["chainlink", "locks", "release", "13"],
    ]
    assert load_run_state(tmp_path, 13) is not None
    assert events == [
        (
            "worklink_run_orphan_reconcile_failed",
            {
                "issue_id": 13,
                "attempt": 2,
                "branch": "issue/13-a2",
                "checkout": str(checkout),
                "reason": "lock_release_failed",
                "error": "lock owner mismatch",
                "state_retained": True,
            },
        )
    ]


@pytest.mark.parametrize("stale_leaf", [False, True])
def test_factory_stop_finds_production_record_and_cancels_verified_handle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], stale_leaf: bool,
) -> None:
    import mimir_cultivate.worklink.control as control
    from mimir_cultivate.worklink.backends.feature_factory import parse_factory_status
    from mimir_cultivate.worklink.compute import LaunchHandle
    from mimir_cultivate.worklink.factory_state import FactoryRunRecord, load_factory_record, save_factory_record
    from mimir_cultivate.worklink.run_state import load_run_state

    if stale_leaf:
        _provider_state(tmp_path, 700, 999_999_999, ticks=1, started_at=datetime.now(UTC))
    sandbox = tmp_path / "chainlink-700"
    sandbox.mkdir()
    status = parse_factory_status(
        {
            "run_id": "chainlink-700",
            "issue_key": "chainlink-700",
            "valid": True,
            "sandbox_path": str(sandbox),
            "status": "running",
            "mode": "autonomous",
            "branch": "feature/chainlink-700",
            "pr_base": "main",
            "pr_draft": False,
            "lock": "fresh",
            "dead_lock": False,
            "lock_session": "session-1",
            "gates": {},
            "steps": [{"agent": "implementation", "status": "running", "attempts": 1}],
            "slices": [{
                "id": "factory-070-migration", "status": "ready", "attempts": 0,
                "extra_attempts": 0, "retry_limit": 5,
            }],
            "validator": None,
            "pr_url": None,
            "terminal_result": None,
            "next": "implementation",
        }
    )
    handle = LaunchHandle("local_subprocess", str(uuid.uuid4()), 99, shim_pid=4321)
    save_factory_record(
        tmp_path,
        FactoryRunRecord(
            run_id="chainlink-700",
            issue_id=700,
            attempt=1,
            repository="owner/repo",
            base_ref="main",
            branch="feature/chainlink-700",
            launcher="/opt/factory/bin/factory.js",
            sandbox=str(sandbox),
            session="session-1",
            handle=handle,
            status=status,
            observed_at="2026-08-18T12:00:00+00:00",
            controller_phase="running",
        ),
    )
    cancelled: list[LaunchHandle] = []
    commands: list[list[str]] = []

    async def cancel(self: object, selected: LaunchHandle) -> None:
        cancelled.append(selected)

    monkeypatch.setattr(control, "factory_process_is_alive", lambda record: True)
    from mimir_cultivate.worklink.worker_client import WorkerClient
    monkeypatch.setattr(WorkerClient, "cancel_factory_handle", cancel)
    monkeypatch.setattr(
        control, "_runner", lambda home, binary: (
            lambda args: commands.append(list(args))
            or subprocess.CompletedProcess(args, 0, stdout="", stderr="")
        ),
    )
    with pytest.raises(SystemExit) as exc:
        main(["worklink", "stop", "700", "--home", str(tmp_path)])

    assert exc.value.code == 0
    assert "worklink #700: stopped;" in capsys.readouterr().out
    assert load_run_state(tmp_path, 700) is None
    assert cancelled == [handle]
    stopped = load_factory_record(tmp_path, "chainlink-700")
    assert stopped is not None
    assert stopped.controller_phase == "stopped"
    assert commands == [
        ["chainlink", "locks", "release", "700"],
        ["chainlink", "issue", "unlabel", "700", "worklink:in-progress"],
    ]
    assert all("factory" not in command for command in commands)


@pytest.mark.parametrize("stale_leaf", [False, True])
def test_stop_cli_no_live_run_is_successful_noop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], stale_leaf: bool,
) -> None:
    import mimir_cultivate.worklink.control as control
    from mimir_cultivate.worklink.run_state import load_run_state

    if stale_leaf:
        _provider_state(tmp_path, 700, 999_999_999, ticks=1, started_at=datetime.now(UTC))

    def unexpected(*args: object) -> None:
        pytest.fail("no-live-run stop must not cancel or mutate Chainlink")

    monkeypatch.setattr(control, "_runner", lambda *args: unexpected)
    monkeypatch.setattr(control.LocalSubprocessComputeBackend, "cancel", unexpected)
    with pytest.raises(SystemExit) as exc:
        main(["worklink", "stop", "700", "--home", str(tmp_path)])

    assert exc.value.code == 0
    assert capsys.readouterr().out == "worklink #700: nothing stopped (no live run)\n"
    assert load_run_state(tmp_path, 700) is None


def test_factory_stop_refuses_unverified_or_reused_process_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    import mimir_cultivate.worklink.control as control

    monkeypatch.setattr(control, "load_run_state", lambda home, issue_id: None)
    record = SimpleNamespace(run_id="chainlink-700", host="opencode",
                             handle=LaunchHandle("local_subprocess", "4321", 99))
    monkeypatch.setattr(control, "load_factory_records_for_issue", lambda home, issue_id: [record])
    monkeypatch.setattr(control, "factory_process_is_alive", lambda record: False)
    monkeypatch.setattr(control, "factory_process_is_verified_dead", lambda record, **kwargs: False)
    monkeypatch.setattr(
        control.LocalSubprocessComputeBackend,
        "cancel",
        lambda *args: (_ for _ in ()).throw(AssertionError("unverified process signalled")),
    )

    result = stop_worklink(tmp_path, 700, runner=lambda args: subprocess.CompletedProcess(args, 0))

    assert not result.stopped
    assert result.reason != "no live run"
    assert "factory chainlink-700" in result.reason
    assert "refusing to signal it; exit unverified; state and claim retained" in result.reason


@pytest.mark.parametrize(
    "ticks,observed,zombie,kill_error,dead",
    [
        pytest.param(99, 99, True, None, True, id="zombie"),
        pytest.param(99, 100, False, None, True, id="mismatch"),
        pytest.param(None, 99, False, None, False, id="null-ticks-live"),
        pytest.param(None, None, False, ProcessLookupError(errno.ESRCH, "gone"), True,
                     id="null-ticks-dead-esrch"),
        pytest.param(99, None, False, None, False, id="unreadable-observed-ticks"),
        pytest.param(99, None, False, ProcessLookupError(errno.ESRCH, "gone"), True, id="dead"),
        pytest.param(99, None, False, PermissionError(errno.EPERM, "denied"), False,
                     id="permission-error-unreadable-ticks"),
    ],
)
def test_stop_cli_reports_rejected_factory_identity(
    tmp_path, monkeypatch, capsys, ticks, observed, zombie, kill_error, dead,
):
    import mimir_cultivate.worklink.control as control
    import mimir_cultivate.worklink.factory_state as factory_state
    from mimir_cultivate.worklink.compute import LaunchHandle
    from mimir_cultivate.worklink.factory_state import FactoryRunRecord, save_factory_record, load_factory_record
    from mimir_cultivate.worklink.run_state import load_run_state

    record = FactoryRunRecord(
        run_id="chainlink-700", issue_id=700, attempt=2, repository="owner/repo",
        base_ref="main", branch="epic/700", launcher="/opt/factory.js",
        sandbox=str(tmp_path / "chainlink-700"), session="session-1",
        handle=LaunchHandle("local_subprocess", "worker-job", ticks, 4321),
        status=None, observed_at=None, controller_phase="running",
    )
    save_factory_record(tmp_path, record)
    _provider_state(tmp_path, 700, 1234, ticks=1, started_at=datetime.now(UTC))
    monkeypatch.setattr(control, "process_is_alive", lambda state: False)
    monkeypatch.setattr(factory_state.os, "kill", Mock(side_effect=kill_error))
    monkeypatch.setattr(factory_state, "process_is_zombie", lambda pid: zombie)
    monkeypatch.setattr(factory_state, "process_start_ticks", lambda pid: observed)
    cancel = AsyncMock()
    monkeypatch.setattr(control.LocalSubprocessComputeBackend, "cancel", cancel)
    runner = Mock(return_value=subprocess.CompletedProcess([], 0, stdout="", stderr=""))
    monkeypatch.setattr(control, "_runner", lambda home, binary: runner)

    with pytest.raises(SystemExit) as exc:
        main(["worklink", "stop", "700", "--home", str(tmp_path)])

    assert exc.value.code == 1
    output = capsys.readouterr().out
    assert "worklink #700: nothing stopped (factory chainlink-700 handle=" in output
    assert "live process identity could not be verified; refusing to signal it" in output
    assert "no live run" not in output
    cancel.assert_not_called()
    assert load_run_state(tmp_path, 700) is None
    if dead:
        assert "recorded process has exited; cleaning stale state" in output
        assert "stale run cleanup: state=cleared, claim=released, in-progress label=cleared" in output
        assert load_factory_record(tmp_path, record.run_id).controller_phase == "stopped"
        assert runner.call_args_list == [
            call(["chainlink", "locks", "release", "700"]),
            call(["chainlink", "issue", "unlabel", "700", "worklink:in-progress"]),
        ]
    else:
        assert "exit unverified; state and claim retained" in output
        assert "stale run cleanup:" not in output
        assert load_factory_record(tmp_path, record.run_id) == record
        runner.assert_not_called()


def test_stop_cli_refuses_unverified_live_leaf(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import mimir_cultivate.worklink.control as control

    state = _state(tmp_path, 700, os.getpid(), ticks=None, started_at=datetime.now(UTC))

    def unexpected(*args: object) -> None:
        pytest.fail("unverified live leaf must not be signalled or bypassed")

    monkeypatch.setattr(control, "load_factory_records_for_issue", unexpected)
    monkeypatch.setattr(control.LocalSubprocessComputeBackend, "cancel", unexpected)
    with pytest.raises(SystemExit) as exc:
        main(["worklink", "stop", "700", "--home", str(tmp_path)])

    assert exc.value.code == 1
    assert capsys.readouterr().out == (
        "worklink #700: nothing stopped "
        "(live PID could not be verified; refusing to signal it)\n"
    )
    assert load_run_state(tmp_path, 700) == state


@pytest.mark.skipif(not Path("/proc").is_dir(), reason="requires procfs")
def test_factory_stop_cancels_verified_process_group(tmp_path: Path) -> None:
    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    process = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        start_new_session=True,
    )
    try:
        ticks = process_start_ticks(process.pid)
        assert ticks is not None
        status = parse_factory_status(
            {
                "run_id": "700",
                "issue_key": "700",
                "valid": True,
                "sandbox_path": str(sandbox),
                "status": "running",
                "mode": "autonomous",
                "branch": "epic/700",
                "pr_base": "main",
                "pr_draft": False,
                "lock": "fresh",
                "dead_lock": False,
                "lock_session": "session-1",
                "gates": {},
                "steps": [{"agent": "implementation", "status": "running", "attempts": 1}],
                "slices": [{
                    "id": "factory-070-migration", "status": "ready", "attempts": 0,
                    "extra_attempts": 0, "retry_limit": 5,
                }],
                "validator": None,
                "pr_url": None,
                "terminal_result": None,
                "next": "implementation",
            }
        )
        save_factory_record(
            tmp_path,
            FactoryRunRecord(
                run_id="700",
                issue_id=700,
                attempt=1,
                repository="owner/repo",
                base_ref="main",
                branch="epic/700",
                launcher="/opt/factory/bin/factory.js",
                sandbox=str(sandbox),
                session="session-1",
                handle=LaunchHandle("local_subprocess", str(process.pid), ticks),
                status=status,
                observed_at="2026-08-18T12:00:00+00:00",
                controller_phase="running",
            ),
        )

        result = stop_worklink(
            tmp_path,
            700,
            runner=lambda args: subprocess.CompletedProcess(args, 0, stdout="", stderr=""),
        )

        assert result.stopped
        assert process.wait(timeout=5) != 0
        assert load_factory_record(tmp_path, "700").controller_phase == "stopped"
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
