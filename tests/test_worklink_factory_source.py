from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
from types import SimpleNamespace

import pytest

pytest.importorskip("mimir_cultivate")

from mimir_cultivate.worklink.factory_intake import (
    admitted_source_run,
    bound_source_item,
    feature_request_matches,
    factory_work_item_admitted,
    valid_run_id,
)

SOURCE = "https://github.com/squashmerge/trellis/issues/989"


def source_item(**updates):
    return {
        "run_id": "989", "worklink_issue_id": 7,
        "title": "Original", "body": "Requirements from the source",
        "source": {"adapter": "github_issues", "ref": "squashmerge/trellis#989", "url": SOURCE},
        "url": SOURCE, **updates,
    }


@pytest.mark.parametrize("value", ["989", "trellis-989", "project.issue_989", "chainlink-7"])
def test_factory_source_run_id_shapes(value):
    assert valid_run_id(value)


@pytest.mark.parametrize("value", ["", "0", "0989", "../989", "989/other", "989\n", None, 989])
def test_factory_source_run_id_invalid(value):
    assert not valid_run_id(value)


@pytest.mark.parametrize("updates", [
    {"worklink_issue_id": 8}, {"worklink_issue_id": True},
    {"source": None}, {"source": {"url": "https://host/989\nother"}},
    {"run_id": "../989"},
])
def test_factory_source_binding_denies_invalid_item(updates):
    assert not bound_source_item(source_item(**updates), 7)


@pytest.mark.parametrize("text", [
    f"--autonomous --max-retries 5 {SOURCE}/other",
    "--autonomous --max-retries 5 chainlink-8",
    f"--headless --max-retries 5 {SOURCE}",
    f"--autonomous --max-retries 5 {SOURCE} extra",
])
def test_factory_source_binding_denies_different_request(text):
    assert not feature_request_matches(text, 7, json.dumps(source_item()))


def test_factory_source_binding_preserves_chainlink_only_contract():
    assert feature_request_matches("--autonomous --max-retries 5 chainlink-7", 7, None)
    assert not feature_request_matches(f"--autonomous --max-retries 5 {SOURCE}", 7, None)
    assert feature_request_matches(f"--autonomous --max-retries 5 {SOURCE}", 7, json.dumps(source_item()))
    assert not feature_request_matches(f"--autonomous --max-retries 5 {SOURCE}", 7, "{invalid")
    request = {"issue": 7, "request": {"kind": "epic"}}
    assert factory_work_item_admitted(request, {"run_id": "chainlink-7"})
    assert not factory_work_item_admitted(request, {"run_id": "chainlink-8"})


@pytest.mark.parametrize("reference, accepted", [
    ("https://github.com/SquashMerge/Trellis/issues/989", True),
    ("https://github.com/other/trellis/issues/989", False),
    ("https://github.com/squashmerge/other/issues/989", False),
    ("https://github.com/squashmerge/trellis/issues/990", False),
    ("https://github.com/squashmerge/trellis/Issues/989", False),
    ("https://example.com/squashmerge/trellis/issues/989", False),
    ("https://github.com/squashmerge/trellis/issues/989?x=1", False),
    ("https://github.com/squashmerge/trellis/issues/989#x", False),
    ("https://github.com/squashmerge/trellis/issues/989/", False),
])
def test_factory_source_legacy_url_comparison(tmp_path, monkeypatch, reference, accepted):
    from mimir_cultivate.worklink import identities

    monkeypatch.setattr(identities, "get_identities",
        lambda: SimpleNamespace(mimir_uid=os.geteuid()))
    checkout = tmp_path / "7-1" / "checkout"
    checkout.mkdir(parents=True)
    checkout.parent.chmod(0o750)
    binding = checkout.parent / "factory-source.json"
    binding.write_text(json.dumps({
        "issue_id": 7, "attempt": 1, "run_id": "989", "source_reference": SOURCE,
    }))
    binding.chmod(0o640)
    assert admitted_source_run(checkout, 7, 1, "989", reference) is accepted
    assert feature_request_matches(
        f"--autonomous --max-retries 5 {reference}", 7, json.dumps(source_item()),
    ) is accepted
    request = {"issue": 7, "attempt": 1, "path": str(checkout),
               "request": {"kind": "epic", "text": f"--autonomous --max-retries 5 {reference}"}}
    item = source_item(source={**source_item()["source"], "url": reference})
    assert factory_work_item_admitted(request, item) is accepted


@pytest.mark.parametrize("reference", [SOURCE + "\nextra", SOURCE + " extra", "../989"])
def test_factory_source_feature_text_denies_invalid_reference(reference):
    from mimir_cultivate.worklink.backends.feature_factory import FactoryContractError, FeatureFactoryBackend
    with pytest.raises(FactoryContractError, match="invalid shape"):
        FeatureFactoryBackend.feature_text(reference)


@pytest.mark.parametrize("worker", [False, True])
def test_factory_source_installed_resolver_requires_worker_identity(tmp_path, monkeypatch, capsys, worker):
    from unittest.mock import Mock
    from mimir_cultivate.worklink import factory_intake, identities
    from mimir_cultivate.worklink.backends import feature_factory
    monkeypatch.setattr(identities, "get_identities", lambda: SimpleNamespace(
        worklink_uid=os.geteuid() if worker else os.geteuid() + 1))
    resolve = Mock(return_value=source_item())
    monkeypatch.setattr(feature_factory, "_resolve_repository_source", resolve)
    monkeypatch.chdir(tmp_path)
    status = factory_intake.resolve_source_main(["--resolve-source", SOURCE])
    if worker:
        assert status == 0
        assert json.loads(capsys.readouterr().out)["run_id"] == "989"
        resolve.assert_called_once_with(tmp_path, SOURCE)
    else:
        assert status == 1
        resolve.assert_not_called()


@pytest.mark.parametrize("quiescent", [None, False, True])
def test_factory_source_contained_intake_does_not_invent_quiescence(tmp_path, monkeypatch, quiescent):
    from mimir_cultivate.worklink import worker_client
    from mimir_cultivate.worklink.backends.feature_factory import FactoryContractError, resolve_worklink_source
    def fail(*args, **kwargs):
        error = RuntimeError("private-resolver-command-material")
        if quiescent is not None:
            error.quiescent = quiescent
        raise error
    monkeypatch.setattr(worker_client, "run_factory_control", fail)
    with pytest.raises(FactoryContractError) as failure:
        resolve_worklink_source(tmp_path, SOURCE)
    assert failure.value.quiescent is (quiescent is True)
    assert failure.value.uncertain is (quiescent is not True)
    assert "private-resolver-command-material" not in str(failure.value)


def test_factory_source_installed_resolver_fails_closed_without_diagnostics(monkeypatch, capsys):
    from unittest.mock import Mock
    from mimir_cultivate.worklink import factory_intake, identities
    from mimir_cultivate.worklink.backends import feature_factory
    monkeypatch.setattr(identities, "get_identities",
        lambda: SimpleNamespace(worklink_uid=os.geteuid()))
    monkeypatch.setattr(feature_factory, "_resolve_repository_source",
        Mock(side_effect=RuntimeError("private-resolver-command-material")))
    assert factory_intake.resolve_source_main(["--resolve-source", SOURCE]) == 1
    assert "private-resolver-command-material" not in capsys.readouterr().err


@pytest.mark.parametrize("defect", [None, "python", "module", "outside", "initialize", "reference"])
def test_factory_source_control_uses_only_trusted_worker_intake(tmp_path, monkeypatch, defect):
    from mimir_cultivate.contained_execution import worker_python_argv
    from mimir_cultivate.worklink import worker_client
    root = tmp_path / "checkout"
    root.mkdir()
    argv = worker_python_argv("mimir_cultivate.worklink.factory_intake", "--resolve-source", SOURCE)
    checkout = root
    if defect == "python":
        argv[0] = str(root / ".venv/bin/python")
    elif defect == "module":
        argv[-3] = "repository_module"
    elif defect == "outside":
        checkout = root / ".factory-sandboxes/989"
    elif defect == "reference":
        argv[-1] = "chainlink-7"
    monkeypatch.setattr(worker_client, "factory_checkout_for_path", lambda path: (root, 7, 1))
    calls = []
    payload = json.dumps(source_item()).encode()
    class Client:
        async def launch(self, **kwargs):
            calls.append(kwargs)
            assert self._launch_op == "launch_factory" and self._bounded_control_output is True
            os.write(kwargs["stdout_sink"].fd, payload)
            async def wait():
                return 0
            return SimpleNamespace(wait=wait, timed_out=False, output_overflow=False,
                                   stdout_bytes=len(payload), stderr_bytes=0)
    monkeypatch.setattr(worker_client.WorkerClient, "for_factory_checkout", lambda *a, **kw: Client())
    if defect is None:
        result = worker_client.run_factory_control(checkout, argv, env={"GH_TOKEN": "fixture"},
                                                  resolve_source=True)
        assert result.stdout == payload
        assert calls[0]["argv"] == argv
    else:
        with pytest.raises(ValueError, match="trusted worker resolver"):
            worker_client.run_factory_control(checkout, argv, env={}, resolve_source=True,
                                              initialize=defect == "initialize")
        assert calls == []


@pytest.mark.parametrize("defect", ["exit", "run_id", "title", "body", "json", "timeout", "exec"])
def test_factory_source_resolve_rejects_invalid_contract_without_diagnostics(tmp_path, defect):
    from mimir_cultivate.worklink.backends.feature_factory import FactoryContractError, _resolve_repository_source
    (tmp_path / ".factory.json").write_text(json.dumps({"resolve": "fixture"}))
    item = source_item()
    if defect in {"run_id", "title", "body"}:
        item[defect] = None
    def run(args, **kwargs):
        assert kwargs["env"]["FACTORY_INPUT"] == SOURCE
        assert "MIMIR_WORK_ITEM_JSON" not in kwargs["env"]
        if defect == "timeout":
            raise subprocess.TimeoutExpired(args, 60, stderr=b"credential-material-must-not-be-logged")
        if defect == "exec":
            raise OSError("credential-material-must-not-be-logged")
        return subprocess.CompletedProcess(args, 1 if defect == "exit" else 0,
            b"not-json" if defect == "json" else json.dumps(item).encode(),
            b"credential-material-must-not-be-logged")
    with pytest.raises(FactoryContractError) as error:
        _resolve_repository_source(tmp_path, SOURCE, runner=run)
    assert "credential-material" not in str(error.value)
    assert "fixture" not in str(error.value)


def test_factory_source_record_write_denies_identity_lock_contention(tmp_path):
    import hashlib
    from mimir_cultivate.worklink.factory_state import (
        FactoryRecordError, factory_issue_resource_lock, save_factory_record,
    )
    identity = int(hashlib.sha256(b"989").hexdigest(), 16)
    with factory_issue_resource_lock(tmp_path, identity) as acquired:
        assert acquired
        with pytest.raises(FactoryRecordError, match="identity lock unavailable"):
            save_factory_record(tmp_path, _mapped_record(tmp_path))


def test_factory_source_archive_denies_identity_lock_contention(tmp_path):
    import hashlib
    from mimir_cultivate.worklink.factory_state import (
        FactoryRecordError, archive_factory_record, factory_issue_resource_lock,
        save_factory_record,
    )
    record = _mapped_record(tmp_path)
    save_factory_record(tmp_path, record)
    with factory_issue_resource_lock(tmp_path, int(hashlib.sha256(b"989").hexdigest(), 16)) as acquired:
        assert acquired
        with pytest.raises(FactoryRecordError, match="identity lock unavailable"):
            archive_factory_record(tmp_path, record)


def test_factory_source_archive_rechecks_mapping_after_identity_lock(tmp_path, monkeypatch):
    from contextlib import contextmanager
    from dataclasses import replace
    from mimir_cultivate.worklink import factory_state
    record = _mapped_record(tmp_path)
    path = factory_state.save_factory_record(tmp_path, record)
    replacement = replace(record, issue_id=8)
    @contextmanager
    def changed_before_lock(*args):
        path.write_text(json.dumps(replacement.to_json()))
        yield True
    monkeypatch.setattr(factory_state, "_factory_run_identity_lock", changed_before_lock)
    with pytest.raises(factory_state.FactoryRecordError, match="changed before archival"):
        factory_state.archive_factory_record_for_issue(tmp_path, "989", 7)
    assert factory_state.load_factory_record(tmp_path, "989").issue_id == 8


def _mapped_record(tmp_path):
    from mimir_cultivate.worklink.factory_state import FactoryRunRecord
    return FactoryRunRecord(
        run_id="989", issue_id=7, attempt=1, repository="owner/repo", base_ref="main",
        branch="feature/989", launcher="/opt/factory/bin/factory.js",
        sandbox=str(tmp_path / ".factory-sandboxes/989"), session="session-1", handle=None,
        status=None, observed_at=None, controller_phase="parked", source_reference=SOURCE,
    )


def test_factory_source_record_requires_explicit_mapping_and_matching_key(tmp_path):
    from dataclasses import replace
    from mimir_cultivate.worklink.factory_state import (
        FactoryRecordError, list_factory_records, load_factory_record, save_factory_record,
    )
    record = _mapped_record(tmp_path)
    with pytest.raises(FactoryRecordError, match="identity"):
        replace(record, source_reference=None)
    path = save_factory_record(tmp_path, record)
    changed = replace(record, run_id="990", sandbox=str(tmp_path / ".factory-sandboxes/990"))
    path.write_text(json.dumps(changed.to_json()))
    with pytest.raises(FactoryRecordError, match="key does not match"):
        load_factory_record(tmp_path, "989")
    listing = list_factory_records(tmp_path)
    assert listing.records == ()
    assert len(listing.failures) == 1


@pytest.mark.parametrize("updates", [
    {"source_reference": "http://host/989"}, {"source_reference": 989},
    {"source_unresolved": "true"},
])
def test_factory_source_record_denies_invalid_source_metadata(tmp_path, updates):
    from dataclasses import replace
    from mimir_cultivate.worklink.factory_state import FactoryRecordError
    with pytest.raises(FactoryRecordError):
        replace(_mapped_record(tmp_path), **updates)


@pytest.mark.parametrize("run_id", ["UPPER", "0989", "run id"])
def test_factory_source_record_denies_noncanonical_run_id(tmp_path, run_id):
    from dataclasses import replace
    from mimir_cultivate.worklink.factory_state import FactoryRecordError
    with pytest.raises(FactoryRecordError, match="run id"):
        replace(_mapped_record(tmp_path), run_id=run_id,
                sandbox=str(tmp_path / ".factory-sandboxes" / run_id))


@pytest.mark.parametrize("description", [
    None, f"External: github_issues:squashmerge/trellis#989 {SOURCE}",
    "External: github_issues:squashmerge/trellis#989 https://github.com/SquashMerge/Trellis/issues/989",
    "External: github_issues:squashmerge/trellis#989 https://github.com/other/trellis/issues/989",
    "External: github_issues:squashmerge/trellis#989 https://github.com/squashmerge/other/issues/989",
    f"External: github_issues:squashmerge/trellis#990 {SOURCE}/different",
    "missing-private-boundary",
])
def test_factory_source_recovery_requires_same_leaf_source(tmp_path, monkeypatch, description):
    from dataclasses import replace
    from mimir_cultivate.worklink import identities, orchestrator
    from mimir_cultivate.worklink.worker_client import WorkerClient
    root = tmp_path / "worker-checkouts"
    monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(root))
    record = replace(_mapped_record(tmp_path),
        sandbox=str(root / "repo/7-1/checkout/.factory-sandboxes/989"))
    if description == "missing-private-boundary":
        record = _mapped_record(tmp_path)
        description = f"External: github_issues:squashmerge/trellis#989 {SOURCE}"
    Path(record.sandbox).mkdir(parents=True)
    ownership_checks = []

    def check_owner(self, sandbox, *, repair):
        assert (self.path_checkout, self.issue_id, self.attempt) == (root / "repo/7-1/checkout", 7, 1)
        ownership_checks.append(sandbox)

    def check_git(sandbox, *args, **kwargs):
        assert ownership_checks == [sandbox], "ownership must be checked before recovery Git"
        return "a" * 40

    # This test isolates tracker binding; the executor's ownership contract
    # and admitted-source mapping are exercised by the ownership tests.
    monkeypatch.setattr(identities, "get_identities", lambda: SimpleNamespace(worklink_uid=os.geteuid()))
    monkeypatch.setattr(WorkerClient, "ensure_factory_sandbox_owner", check_owner)
    monkeypatch.setattr(orchestrator, "_verify_factory_checkout", check_git)
    runner = orchestrator.WorklinkRunner(home=tmp_path, repo=tmp_path)
    invocation = dict(runner=runner,
        issue=orchestrator.IssueContext(7, "Epic", description or "build", {"worklink:epic"}),
        retained=record, launcher=Path(record.launcher), repo_slug=record.repository,
        base="main", command_runner=lambda args: subprocess.CompletedProcess(
            args, 0, "https://github.com/owner/repo.git", ""))
    if Path(record.sandbox).is_relative_to(root) and description is not None and description in {
        f"External: github_issues:squashmerge/trellis#989 {SOURCE}",
        "External: github_issues:squashmerge/trellis#989 https://github.com/SquashMerge/Trellis/issues/989",
    }:
        assert orchestrator._verify_factory_recovery_target(**invocation) == Path(record.sandbox)
    else:
        with pytest.raises(orchestrator.WorklinkError, match="issue identity|private ownership-transfer"):
            orchestrator._verify_factory_recovery_target(**invocation)
        assert ownership_checks == []


def test_factory_source_recovery_refuses_unbound_pre_fix_tracker_run(tmp_path, monkeypatch):
    from dataclasses import replace
    from mimir_cultivate.worklink import orchestrator
    monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(tmp_path / "worker-checkouts"))
    record = replace(_mapped_record(tmp_path), run_id="chainlink-7", source_reference=None,
        sandbox=str(tmp_path / ".factory-sandboxes/chainlink-7"))
    Path(record.sandbox).mkdir(parents=True)
    monkeypatch.setattr(orchestrator, "_verify_factory_checkout", lambda *a, **kw: "a" * 40)
    calls = []
    def run(args):
        calls.append(args)
        return subprocess.CompletedProcess(args, 0, "https://github.com/owner/repo.git", "")
    with pytest.raises(orchestrator.WorklinkError, match="archive-factory-run 7"):
        orchestrator._verify_factory_recovery_target(
            runner=orchestrator.WorklinkRunner(home=tmp_path, repo=tmp_path),
            issue=orchestrator.IssueContext(7, "Epic",
                f"External: github_issues:squashmerge/trellis#989 {SOURCE}", {"worklink:epic"}),
            retained=record, launcher=Path(record.launcher), repo_slug=record.repository,
            base="main", command_runner=run,
        )
    assert calls == []


@pytest.mark.parametrize("defect", [
    None, "missing", "symlink", "writable", "boundary_writable",
    "boundary_owner", "file_owner", "directory", "leaf", "attempt", "run_id", "source",
    "boundary_symlink", "oversized",
])
def test_factory_source_worker_files_require_controller_mapping(tmp_path, monkeypatch, defect):
    from mimir_cultivate.worklink import identities, worker_exec
    monkeypatch.setattr(identities, "get_identities",
        lambda: SimpleNamespace(mimir_uid=os.geteuid()))
    checkout = tmp_path / "7-1" / "checkout"
    checkout.mkdir(parents=True)
    checkout.parent.chmod(0o750)
    binding = checkout.parent / "factory-source.json"
    content = {"issue_id": 7, "attempt": 1, "run_id": "989", "source_reference": SOURCE}
    if defect in {"leaf", "attempt", "run_id", "source"}:
        content[{"leaf": "issue_id", "attempt": "attempt", "run_id": "run_id",
                 "source": "source_reference"}[defect]] = None
    if defect != "missing":
        binding.write_text(json.dumps(content) + (" " * 17000 if defect == "oversized" else ""))
        binding.chmod(0o640)
    if defect == "symlink":
        binding.rename(binding.with_suffix(".real"))
        binding.symlink_to(binding.with_suffix(".real").name)
    if defect == "directory":
        binding.unlink()
        binding.mkdir()
    if defect == "writable":
        binding.chmod(0o660)
    if defect == "boundary_writable":
        checkout.parent.chmod(0o770)
    if defect in {"boundary_owner", "file_owner"}:
        target = checkout.parent if defect == "boundary_owner" else binding
        inode = target.stat().st_ino
        real_fstat = os.fstat
        def fstat(fd):
            info = real_fstat(fd)
            return (SimpleNamespace(st_uid=os.geteuid() + 1, st_mode=info.st_mode,
                                    st_size=info.st_size)
                    if info.st_ino == inode else info)
        monkeypatch.setattr(os, "fstat", fstat)
    if defect == "boundary_symlink":
        checkout.parent.rename(tmp_path / "real")
        checkout.parent.symlink_to(tmp_path / "real", target_is_directory=True)
    request = {"issue": 7, "attempt": 1, "run_id": "989", "path": str(checkout),
               "relative_path": ".factory-sandboxes/989/src/main.py"}
    session = {**request, "request": {"kind": "epic",
        "text": f"--autonomous --max-retries 5 {SOURCE}"}}
    if defect is None:
        assert admitted_source_run(checkout, 7, 1, "989")
        assert not admitted_source_run(checkout, 7, 1, "UPPER")
        assert worker_exec._factory_file_relative(request).parts[-2:] == ("src", "main.py")
        assert factory_work_item_admitted(session, source_item())
        assert not factory_work_item_admitted(session, source_item(worklink_issue_id=8))
        assert not factory_work_item_admitted({**session, "issue": 8}, source_item())
        assert not factory_work_item_admitted(
            {**session, "request": {"kind": "leaf", "text": session["request"]["text"]}}, source_item())
        assert not factory_work_item_admitted(
            {**session, "request": {"kind": "epic", "text": "--autonomous --max-retries 5 chainlink-7"}},
            source_item())
        assert not admitted_source_run(checkout, 7, 1, "989", SOURCE + "/other")
    else:
        assert not admitted_source_run(checkout, 7, 1, "989")
        assert not factory_work_item_admitted(session, source_item())
        with pytest.raises(RuntimeError, match="outside the retained run"):
            worker_exec._factory_file_relative(request)


def test_factory_source_worker_denies_nonregular_mapping(tmp_path, monkeypatch):
    from mimir_cultivate.worklink import identities
    monkeypatch.setattr(identities, "get_identities",
        lambda: SimpleNamespace(mimir_uid=os.geteuid()))
    checkout = tmp_path / "7-1" / "checkout"
    checkout.mkdir(parents=True)
    checkout.parent.chmod(0o750)
    binding = checkout.parent / "factory-source.json"
    os.mkfifo(binding, mode=0o640)
    fd = os.open(binding, os.O_RDWR | os.O_NONBLOCK)
    try:
        os.write(fd, json.dumps({
            "issue_id": 7, "attempt": 1, "run_id": "989", "source_reference": SOURCE,
        }).encode())
        assert not admitted_source_run(checkout, 7, 1, "989")
    finally:
        os.close(fd)


@pytest.mark.asyncio
@pytest.mark.parametrize("unresolved", [False, True])
async def test_factory_source_daemon_intake_and_resume_address_mapped_run(tmp_path, unresolved):
    from mimir_cultivate.worklink.backends.base import SessionRequest
    from mimir_cultivate.worklink.daemon_client import OpenCodeDaemonClient
    from mimir_cultivate.worklink.daemon_sessions import SessionController
    from tests.worklink_daemon_fixtures import FakeOpenCodeDaemon

    tmp_path.chmod(0o700)
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    # The fake daemon never executes factory, which would create the retained
    # clone and state under the source-mapped run ID before an operator can resume it.
    sandbox = checkout / ".factory-sandboxes/989"
    (sandbox / ".git").mkdir(parents=True)
    manifest = sandbox / ".factory/989/run.json"
    manifest.parent.mkdir(parents=True)
    manifest.write_text("{}")
    manifest.chmod(0o600)
    item = source_item(source_unresolved=unresolved)
    async with FakeOpenCodeDaemon() as daemon, OpenCodeDaemonClient(**daemon.connection) as client:
        controller = await SessionController.create(
            client, tmp_path / "controller.json",
            request=SessionRequest("epic", {"providerID": "openai", "id": "fixture"},
                f"--autonomous --max-retries 5 {SOURCE}"),
            issue_id=7, attempt=1, generation="generation", checkout=checkout,
            environment={"PATH": "/usr/bin:/bin", "MIMIR_WORK_ITEM_JSON": json.dumps(item)},
            timeout_s=30,
        )
        assert controller.record.factory_run_id == "989"
        from dataclasses import replace
        with pytest.raises(ValueError, match="factory run identity"):
            replace(controller.record, kind="leaf").validate()
        with pytest.raises(ValueError, match="factory run identity"):
            replace(controller.record, factory_run_id="INVALID").validate()
        session = daemon.sessions[controller.record.opencode_session_id]
        if unresolved:
            assert "MIMIR_WORK_ITEM_JSON" not in session.environment
        else:
            assert json.loads(session.environment["MIMIR_WORK_ITEM_JSON"])["source"]["url"] == SOURCE
        daemon.finish(controller.record.opencode_session_id)
        recovered = SessionController.recover(client, tmp_path / "controller.json",
            generation="generation", checkout=checkout)
        assert recovered.record.factory_run_id == "989"
        # Resume uses the durable mapped identity, not the Chainlink leaf.
        await recovered.recover_epic(issue=7, attempt=1, action="session_resume")
        prompts = [payload for method, route, _, payload in daemon.requests if route.endswith("/prompt")]
        assert "factory run 989 " in str(prompts[-1])
        await recovered.release()
