from __future__ import annotations

from datetime import UTC, datetime
import asyncio
import getpass
import json
import os
import pwd
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import pytest
from pathlib import Path
from typing import Sequence
from unittest.mock import MagicMock

pytest.importorskip("mimir_cultivate", reason="Worklink evidence belongs to Cultivate")

from mimir_cultivate.worklink import evidence as ev
from mimir_cultivate.worklink.evidence import (
    TestResult,
    WorklinkEvidence,
    observe_evidence,
    read_pytest_result,
    validate_evidence,
)


@pytest.fixture(autouse=True)
def gate_test_directories(tmp_path, monkeypatch):
    # Gate report readers securely open every ancestor. A host TMPDIR can be
    # traversable but not readable, and host retention paths are not test-owned.
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))


_OTLP_CARRIERS = {
    "OTEL_EXPORTER_OTLP_HEADERS": "plain-header-canary",
    "OTEL_EXPORTER_OTLP_TRACES_HEADERS": "plain-trace-canary",
    "OTEL_EXPORTER_OTLP_METRICS_CLIENT_KEY": "plain-key-canary",
    "OTEL_EXPORTER_OTLP_LOGS_CLIENT_CERTIFICATE": "plain-client-cert-canary",
    "OTEL_EXPORTER_OTLP_CERTIFICATE": "plain-cert-canary",
    "OTEL_EXPORTER_OTLP_ENDPOINT": "https://user:password@example.test/v1",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "https://example.test/v1?key=plain-query-canary",
    "MIMIR_OTLP_ENDPOINT": "not-an-http-endpoint",
}


@pytest.mark.asyncio
async def test_factory_projection_record_and_completion_evidence_keep_mcp_and_session(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from mimir_cultivate.worklink.factory_control_output import _status_projection
    from mimir_cultivate.worklink.backends.feature_factory import parse_factory_status
    from mimir_cultivate.worklink.factory_state import FactoryRunRecord, save_factory_record, load_factory_record
    from mimir_cultivate.worklink.orchestrator import WorklinkError, _verify_factory_completion

    secret = "runtime-" + "factory-mcp-header-" + "canary"
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_HEADERS", secret)
    fixture = Path(__file__).parent / "fixtures/worklink/feature_factory_0_14_0/status.raw.stdout.json"
    source = json.loads(fixture.read_bytes())
    source.update(run_id="chainlink-2125", sandbox_path=str(tmp_path / "chainlink-2125"),
                  status="running", mcp_servers=[*source["mcp_servers"], secret, "fixture-mcp"])
    status = parse_factory_status(_status_projection(source))
    record = FactoryRunRecord(
        run_id=status.run_id, issue_id=2125, attempt=1, repository="owner/repo",
        base_ref=status.pr_base or "main", branch=status.branch or "feature/test",
        launcher="/opt/factory/bin/factory.js", sandbox=status.sandbox_path,
        session=None, handle=None, status=None, observed_at=None, controller_phase="running",
        opencode_session_id="ses_actual",
    ).observed(status, datetime.now(UTC).isoformat())
    save_factory_record(tmp_path, record)
    recovered = load_factory_record(tmp_path, record.run_id)
    assert recovered is not None
    with pytest.raises(WorklinkError, match="not authoritative"):
        await _verify_factory_completion(
            home=tmp_path, issue=SimpleNamespace(issue_id=2125), record=recovered,
            test_command="pytest", started_at=datetime.now(UTC),
            runner=lambda *args, **kwargs: pytest.fail("nonterminal status cannot run completion commands"),
        )
    encoded = (tmp_path / "state/worklink/evidence/2125-1.json").read_text()
    evidence = json.loads(encoded)
    assert secret not in encoded
    assert evidence["mcp_servers"] == ["fixture-mcp", "<redacted>", "fixture-mcp"]
    assert evidence["opencode_session_id"] == "ses_actual"
    assert evidence["status"] == "failed"


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["contained", "factory"])
async def test_gate_child_denies_otlp_carriers_after_spec_and_ambient_merge(
    tmp_path, monkeypatch, route,
):
    from mimir_cultivate.worklink.compute import ComputeResult, LaunchHandle, WorkSpec
    from mimir_cultivate.worklink import worker_client
    from mimir_cultivate.worklink.compute import _local_child_env

    for name, value in _OTLP_CARRIERS.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "https://example.test/normal")
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf")
    child = (
        "import json,os; print(json.dumps({k:v for k,v in os.environ.items() "
        "if k.startswith(('OTEL_EXPORTER_OTLP_', 'MIMIR_OTLP_'))}))"
    )
    class ChildCompute:
        async def _launch_contained(self, spec, command):
            self.gate_env = dict(spec.env)
            self.process = await asyncio.create_subprocess_exec(
                *command, cwd=tmp_path, env={**_local_child_env(), **spec.env},
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            )
            return LaunchHandle("local_subprocess", str(self.process.pid))

        async def wait(self, handle, timeout_s):
            stdout, stderr = await self.process.communicate()
            return ComputeResult(self.process.returncode, stdout.decode(), stderr.decode())

        async def cleanup(self, handle):
            pass

    compute = ChildCompute()
    if route == "factory":
        def factory_child(checkout, argv, *, env, timeout, output_limit, allow_output_truncation, identifier):
            compute.gate_env = dict(env)
            return subprocess.run(argv, cwd=checkout, env=env, capture_output=True)
        monkeypatch.setattr(worker_client, "run_factory_control", factory_child)
    spec = WorkSpec(
        845, 1, "repo", "main", "issue/845-a1", "", None, "python3", "feature_factory" if route == "factory" else "opencode", 30,
        env={**_OTLP_CARRIERS, "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT": "https://example.test/normal", "OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf"},
        local_checkout=tmp_path,
    )
    result = await ev._run_compute_gate(
        shlex.join([sys.executable, "-c", child]), checkout=tmp_path,
        work_spec=spec, compute=compute,
    )
    assert result.exit_code == 0, result.stderr
    observed = json.loads(result.stdout)
    assert not _OTLP_CARRIERS.keys() & compute.gate_env.keys()
    assert not _OTLP_CARRIERS.keys() & observed.keys()
    assert observed["OTEL_EXPORTER_OTLP_LOGS_ENDPOINT"] == "https://example.test/normal"
    assert observed["OTEL_EXPORTER_OTLP_PROTOCOL"] == "http/protobuf"
    assert not any(value in result.stdout + result.stderr for value in _OTLP_CARRIERS.values())


def test_direct_argv_gate_filters_otlp_ambient_env(monkeypatch):
    for name, value in _OTLP_CARRIERS.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "https://collector.test/ordinary")
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf")
    result = ev._run([sys.executable, "-c", "import os,json;print(json.dumps(dict(os.environ)))"])
    assert result.returncode == 0
    observed = json.loads(result.stdout)
    assert observed["OTEL_EXPORTER_OTLP_LOGS_ENDPOINT"] == "https://collector.test/ordinary"
    assert observed["OTEL_EXPORTER_OTLP_PROTOCOL"] == "http/protobuf"
    assert not _OTLP_CARRIERS.keys() & observed.keys()


def test_direct_argv_gate_sees_no_deployment_model_or_host(monkeypatch):
    names = ("MIMIR_MODEL_SPEC", "MIMIR_WORKLINK_MODEL_SPEC", "MIMIR_WORKLINK_HOST")
    for name in names:
        monkeypatch.setenv(name, "deployment-value")
    result = ev._run([sys.executable, "-c", "import os,json;print(json.dumps(dict(os.environ)))"])
    assert result.returncode == 0 and not set(names) & json.loads(result.stdout).keys()


def test_shell_string_gate_filters_otlp_ambient_env(monkeypatch, tmp_path):
    for name, value in _OTLP_CARRIERS.items():
        monkeypatch.setenv(name, value)
    command = shlex.join([sys.executable, "-c", "import os,json;print(json.dumps(dict(os.environ)))"])
    result = ev._run(command, cwd=tmp_path)
    assert result.returncode == 0, result.stderr
    observed = json.loads(result.stdout)
    assert not _OTLP_CARRIERS.keys() & observed.keys()
    assert observed["HOME"] != os.environ["HOME"]
    assert observed["PATH"] == "/usr/local/bin:/usr/bin:/bin"


def test_opencode_resolver_filters_otlp_carriers_before_projection(monkeypatch, tmp_path):
    from mimir_cultivate.worklink.backends import opencode
    from mimir_cultivate.worklink.compute import WorkSpec

    for name, value in _OTLP_CARRIERS.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "https://collector.test/ordinary")
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf")
    monkeypatch.setattr(opencode, "model_spec_at_call_time", lambda home: "codex-plus:model")
    from mimir_cultivate.worklink.backends.base import WorkOrder
    spec = opencode.OpenCodeBackend().work_spec(
        WorkOrder(845, tmp_path, "build", None, 30, {"MIMIR_MODEL_SPEC": "codex-plus:model", **_OTLP_CARRIERS}),
        attempt=1, repo_url="repo", base_ref="main", branch="issue/845-a1", test_command="uv run pytest")
    refreshed = opencode.OpenCodeBackend().refresh_codex_projections(spec, {"MIMIR_HOME": str(tmp_path), **_OTLP_CARRIERS})
    for observed in (spec.env, refreshed.env):
        assert not _OTLP_CARRIERS.keys() & observed.keys()
        assert not any(value in repr(observed) for value in _OTLP_CARRIERS.values())
    assert "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT" not in spec.env
    assert "OTEL_EXPORTER_OTLP_PROTOCOL" not in spec.env
    assert "worker_projections" not in refreshed.backend_config

    # The production gate environment must not recreate any leaf auth document.
    from mimir_cultivate.worklink.compute import _enabled_child_env

    worker_home = tmp_path / "worker-home"
    worker_home.mkdir()
    child_env = _enabled_child_env(refreshed, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
    child_env["HOME"] = str(worker_home)
    child = subprocess.run(
        [sys.executable, "-c", "import json,os,pathlib; print(json.dumps({'env': dict(os.environ), 'config_exists': (pathlib.Path.home()/'.config/opencode/opencode.json').exists()}))"],
        cwd=tmp_path, env=child_env, capture_output=True, text=True, check=True,
    )
    observed = json.loads(child.stdout)
    assert not _OTLP_CARRIERS.keys() & observed["env"].keys()
    assert observed["config_exists"] is False
    assert not any(value in child.stdout + child.stderr + repr(refreshed.backend_config) for value in _OTLP_CARRIERS.values())


@pytest.mark.asyncio
async def test_worklink_runner_filters_retry_environment_after_order_merge(tmp_path, monkeypatch, caplog):
    from mimir_cultivate.worklink import orchestrator as orch
    from mimir_cultivate.worklink.backends.opencode import OpenCodeBackend
    from mimir_cultivate.worklink.backends.base import WorkOrder
    from mimir_cultivate.worklink.checkout import CheckoutLease
    from mimir_cultivate.worklink.compute import ComputeResult, LaunchHandle, WorkSpec

    for name, value in _OTLP_CARRIERS.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "https://collector.test/ordinary")
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / ".git").mkdir()
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    observed = []

    def order_with_overrides(**kwargs):
        kwargs["env"] = {
            **kwargs["env"], **_OTLP_CARRIERS,
            "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT": "https://collector.test/ordinary",
        }
        return WorkOrder(**kwargs)

    monkeypatch.setattr(orch, "WorkOrder", order_with_overrides)

    class Backend(OpenCodeBackend):
        def capabilities(self):
            from mimir_cultivate.worklink.backends.base import Caps
            return Caps("coding-cli", False, False, False, None)

        def work_spec(self, order: WorkOrder, *, attempt, repo_url, base_ref, branch, test_command):
            return WorkSpec(
                order.issue_id, attempt, repo_url, base_ref, branch, order.prompt,
                None, test_command, self.name, 10,
                env={**order.env, **_OTLP_CARRIERS},
                backend_config={"codex": False}, local_checkout=order.checkout,
            )

    class Compute:
        name = "fake_compute"
        shared_filesystem = True

        async def launch(self, spec):
            observed.append(dict(spec.env))
            return LaunchHandle(self.name, "one")

        async def wait(self, handle, timeout_s):
            return ComputeResult(0, "ok", "")

        async def cleanup(self, handle):
            pass

    backend = Backend()
    compute = Compute()

    def daemon_compute(*, report_home):
        assert report_home == tmp_path
        return compute

    monkeypatch.setattr("mimir_cultivate.worklink.compute.OpenCodeDaemonComputeBackend", daemon_compute)

    class Registry:
        def get(self, name):
            return backend

        def select_compute(self, **kwargs):
            return compute

    # Chainlink's issue JSON carries its comments; admission re-reads the posted claim.
    issue = json.dumps({"id": 845, "title": "Build", "description": "", "labels": [], "comments": []})

    def runner(args, **kwargs):
        if args[:3] == ["chainlink", "issue", "show"]:
            return subprocess.CompletedProcess(args, 0, issue, "")
        if args[:2] == ["git", "-C"] and "config" in args:
            return subprocess.CompletedProcess(args, 0, "git@github.com:example/repo.git\n", "")
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(orch, "_create_backend_checkout", lambda *args, **kwargs: CheckoutLease(
        845, 1, repo, checkout, "issue/845-a1", "main", isolated_checkout=True,
    ))
    monkeypatch.setattr(orch, "_persist_run_state", lambda *args, **kwargs: None)
    monkeypatch.setattr(orch, "validate_leaf", lambda issue: None)
    monkeypatch.setattr(orch.ChainlinkClaims, "release_issue", lambda *args, **kwargs: True)

    async def finalize(self, **kwargs):
        return orch.WorklinkRunResult(845, 1, "failed")

    monkeypatch.setattr(orch.WorklinkRunner, "_finalize", finalize)
    # Claim through the tracker: since #2379 ordinary admission binds the
    # reservation to Chainlink's exact receipt before launch, so a stubbed
    # claim_issue can never launch the builder this test observes.
    from tests.test_worklink_orchestrator import TRACKER_LOCK_CLAIMANT, with_chainlink_tracker

    monkeypatch.setenv("MIMIR_WORKLINK_AGENT_ID", TRACKER_LOCK_CLAIMANT)
    runner = with_chainlink_tracker(runner)
    result = await orch.WorklinkRunner(home=tmp_path, repo=repo, runner=runner, registry=Registry()).run(
        845, backend_name="opencode", test_command="true",
    )
    assert result.status == "failed", result.reason
    assert len(observed) == 1
    assert not _OTLP_CARRIERS.keys() & observed[0].keys()
    assert observed[0]["OTEL_EXPORTER_OTLP_LOGS_ENDPOINT"] == "https://collector.test/ordinary"
    assert not any(value in caplog.text for value in _OTLP_CARRIERS.values())


@pytest.fixture(autouse=True)
def clean_gate_tmp(monkeypatch):
    helper = ev._gate_tmp_directory
    rmtree = shutil.rmtree
    trees = set()

    def tracked(report_dir):
        tree = helper(report_dir)
        trees.add(tree)
        return tree

    monkeypatch.setattr(ev, "_gate_tmp_directory", tracked)
    yield
    for tree in trees:
        rmtree(tree, ignore_errors=True)


def base_evidence(**overrides: object) -> WorklinkEvidence:
    values = dict(
        issue=439,
        attempt=1,
        backend="codex",
        branch="issue/439-a1",
        checkout=".worklink/439-1",
        started_at="2026-06-11T05:00:00+00:00",
        finished_at="2026-06-11T05:05:00+00:00",
        files_changed=["mimir/worklink/evidence.py"],
        diff_stat="1 file changed, 10 insertions(+)",
        commands=[],
        tests=TestResult("pytest", 0, "passed"),
        pr_url="https://github.com/example/repo/pull/1",
        status="completed",
        blocked_reason=None,
        transcript=None,
        diff_observed=True,
    )
    values.update(overrides)
    return WorklinkEvidence(**values)  # type: ignore[arg-type]


def test_shell_gate_environment_uses_executing_uid_name(monkeypatch):
    uid = 47231
    looked_up = []
    monkeypatch.setattr(os, "getuid", lambda: uid)

    def passwd_entry(requested_uid):
        looked_up.append(requested_uid)
        return type("PasswdEntry", (), {"pw_name": "gate-runner"})()

    monkeypatch.setattr(pwd, "getpwuid", passwd_entry)
    with ev.shell_gate_environment() as env:
        assert looked_up == [uid]
        assert env["USER"] == env["LOGNAME"] == "gate-runner"


def test_shell_gate_environment_missing_passwd_uses_uid(monkeypatch):
    uid = 47232
    monkeypatch.setattr(os, "getuid", lambda: uid)

    def missing(requested_uid):
        assert requested_uid == uid
        raise KeyError(requested_uid)

    monkeypatch.setattr(pwd, "getpwuid", missing)
    with ev.shell_gate_environment() as env:
        assert env["USER"] == env["LOGNAME"] == f"uid-{uid}"


def test_shell_gate_environment_avoids_foreign_pytest_root(tmp_path, monkeypatch):
    # The other account already created pytest-of-worklink. Simulating its uid
    # through the env contract avoids needing chown privileges in this test.
    collision = tmp_path / "pytest-of-worklink"
    collision.mkdir()
    uid = 47233
    monkeypatch.setattr(os, "getuid", lambda: uid)

    def missing(requested_uid):
        assert requested_uid == uid
        raise KeyError(requested_uid)

    monkeypatch.setattr(pwd, "getpwuid", missing)
    with ev.shell_gate_environment() as env:
        monkeypatch.setenv("USER", env["USER"])
        monkeypatch.setenv("LOGNAME", env["LOGNAME"])
        assert getpass.getuser() == f"uid-{uid}"
        assert tmp_path / f"pytest-of-{getpass.getuser()}" != collision


def test_pytest_report_environment_explicit_basetemp_keeps_relative_junit(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    report = Path("report space")
    basetemp = ev._gate_tmp_directory(tmp_path / report)
    assert basetemp == ev._gate_tmp_directory(report)
    assert basetemp != ev._gate_tmp_directory(tmp_path / "other" / report)
    env = ev.pytest_report_environment(
        "pytest -q", report, basetemp=basetemp, create_directory=False,
    )
    options = shlex.split(env["PYTEST_ADDOPTS"])
    assert f"--junitxml={report / 'junit.xml'}" in options
    assert f"--basetemp={basetemp}" in options
    assert not report.exists() and not basetemp.exists()


@pytest.fixture
def configured_gate_scratch(tmp_path, monkeypatch):
    from dataclasses import replace
    from mimir_cultivate.worklink import identities

    root = tmp_path / "scratch space"
    root.mkdir(mode=0o700)
    worker = replace(identities.get_identities(), worklink_uid=os.getuid())
    monkeypatch.setattr(identities, "get_identities", lambda: worker)
    monkeypatch.setenv("MIMIR_WORKLINK_GATE_TMPDIR", str(root))
    return root


@pytest.mark.asyncio
async def test_configured_gate_scratch_reaches_worker_command_environment(
    tmp_path, configured_gate_scratch,
):
    from mimir_cultivate.worklink.compute import WorkSpec, ComputeResult, LaunchHandle, _enabled_child_env

    reports = tmp_path / "checkout" / ".worklink-gate-reports"
    reports.mkdir(parents=True)
    seen = []

    class Compute:
        async def _launch_contained(self, spec, argv):
            seen.append((spec, _enabled_child_env(spec, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")))
            assert argv == ("/bin/sh", "-c", "pytest -q")
            return LaunchHandle("local_subprocess", "scratch-test")

        async def wait(self, handle, timeout):
            return ComputeResult(0, "passed", "")

        async def cleanup(self, handle):
            pass

    spec = WorkSpec(
        1, 1, "url", "main", "branch", "prompt", None, "pytest -q", "opencode", 30,
        backend_config={"pass_env": ()},
    )
    await ev._run_compute_gate(
        "pytest -q", checkout=reports.parent, work_spec=spec, compute=Compute(), report_dir=reports,
    )
    launched, environment = seen[0]
    scratch = Path(environment["TMPDIR"])
    assert scratch.parent == configured_gate_scratch
    assert scratch == ev._gate_tmp_directory(reports)
    assert environment["WORKLINK_GATE_SCRATCH"] == str(scratch)
    options = shlex.split(environment["PYTEST_ADDOPTS"])
    assert f"--basetemp={scratch / 'pytest'}" in options
    assert "--junitxml=.worklink-gate-reports/junit.xml" in options
    assert "cache_dir=.worklink-gate-reports/cache" in options
    assert launched.env["TMPDIR"] == environment["TMPDIR"]
    assert not scratch.exists(), "only the worker may create its private scratch"


@pytest.mark.parametrize("command", ["pytest -q && pytest -q", "gate-check && gate-check"])
def test_configured_shell_gate_exports_scratch_for_entire_command(
    tmp_path, configured_gate_scratch, command,
):
    reports = tmp_path / "reports"
    # A fixture-owned pytest executable verifies both legs receive the same
    # environment and that tempfile scratch survives pytest resetting basetemp.
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    executable = bin_dir / ("pytest" if "pytest" in command else "gate-check")
    executable.write_text(
        "#!/usr/bin/env python3\n"
        "import os, pathlib, shlex, tempfile\n"
        f"root = pathlib.Path({str(configured_gate_scratch)!r})\n"
        "scratch = pathlib.Path(os.environ['TMPDIR'])\n"
        "assert scratch.parent == root and scratch.is_dir()\n"
        "assert pathlib.Path(tempfile.gettempdir()) == scratch\n"
        "if 'PYTEST_ADDOPTS' in os.environ:\n"
        " options = shlex.split(os.environ['PYTEST_ADDOPTS'])\n"
        " assert '--basetemp=' + str(scratch / 'pytest') in options\n"
        "with (scratch / 'calls').open('a') as output: output.write('called\\n')\n"
    )
    executable.chmod(0o700)
    observed = ev._command_with_pytest_report(command, reports)
    result = subprocess.run(observed, shell=True, env={"PATH": f"{bin_dir}:{os.environ['PATH']}"}, capture_output=True)
    assert result.returncode == 0, result.stderr
    assert (ev._gate_tmp_directory(reports) / "calls").read_text() == "called\ncalled\n"


@pytest.mark.parametrize("invalid,reason", [
    ("missing", "directory unavailable"),
    ("owner", "owned by the worker uid"),
    ("mode", "mode 0700"),
    ("file", "must be a directory"),
    ("relative", "absolute directory path"),
    ("empty", "absolute directory path"),
])
def test_configured_gate_scratch_refuses_invalid_directory(
    tmp_path, monkeypatch, configured_gate_scratch, invalid, reason,
):
    from dataclasses import replace
    from mimir_cultivate.worklink import identities

    root = configured_gate_scratch
    if invalid == "missing":
        root.rmdir()
    elif invalid == "owner":
        worker = replace(identities.get_identities(), worklink_uid=os.getuid() + 1)
        monkeypatch.setattr(identities, "get_identities", lambda: worker)
    elif invalid == "mode":
        root.chmod(0o770)
    elif invalid == "file":
        root.rmdir()
        root.write_text("not a directory")
        root.chmod(0o700)
    elif invalid == "relative":
        monkeypatch.chdir(root.parent)
        monkeypatch.setenv("MIMIR_WORKLINK_GATE_TMPDIR", root.name)
    else:
        monkeypatch.chdir(root)
        monkeypatch.setenv("MIMIR_WORKLINK_GATE_TMPDIR", "")
    with pytest.raises(ValueError, match=f"MIMIR_WORKLINK_GATE_TMPDIR.*{reason}"):
        ev.pytest_report_environment("pytest -q", tmp_path / "reports")
    assert not (tmp_path / "reports").exists()


def test_unset_gate_scratch_preserves_existing_paths(tmp_path, monkeypatch):
    import hashlib

    monkeypatch.delenv("MIMIR_WORKLINK_GATE_TMPDIR", raising=False)
    reports = tmp_path / "reports"
    identity = hashlib.sha256(os.fsencode(reports.absolute())).hexdigest()
    scratch = Path("/tmp").resolve() / f"worklink-gate-{identity}-tmp"
    environment = ev.pytest_report_environment("pytest -q", reports)
    assert set(environment) == {"PYTEST_ADDOPTS"}
    assert f"--basetemp={scratch}" in shlex.split(environment["PYTEST_ADDOPTS"])
    assert ev._gate_tmp_directory(reports) == scratch
    assert ev.pytest_report_environment("true", reports) == {}


def test_completed_empty_diff_demotes_to_failed() -> None:
    result = validate_evidence(base_evidence(files_changed=[]))

    assert result.status == "failed"
    assert result.review_ready is False
    assert "completed_empty_diff" in result.reasons


def test_backend_failure_without_text_still_records_a_reason() -> None:
    """A failed run must never be reasonless — chainlink #1108.

    Reproduces the shape of evidence files 1108-1/2/3: the backend reported
    ``failed`` with no ``failure_reason``, while the work was committed and the
    gate passed. Every other failure transition in ``validate_evidence`` names
    itself; this one only did when the backend supplied text, so the record was
    written with ``failure_reason: null`` and ``reasons: []`` and nobody could
    say why three complete builds were discarded.
    """
    result = validate_evidence(
        base_evidence(
            status="failed",
            failure_reason=None,
            files_changed=["mimir/worklink/orchestrator.py"],
            tests=TestResult("uv run pytest -q", 0, "ok", observed=True),
        )
    )

    assert result.status == "failed"
    assert result.review_ready is False
    assert result.reasons, "a failed run must state at least one reason"
    assert "failed_missing_reason" in result.reasons
    # the persisted record must carry it too, not just the validation object
    assert result.evidence.failure_reason
    assert "without a reason" in result.evidence.failure_reason


def test_backend_supplied_failure_reason_is_preserved() -> None:
    """The synthesized reason must not displace a real one."""
    result = validate_evidence(
        base_evidence(status="failed", failure_reason="executor exited 7")
    )

    assert "executor exited 7" in result.reasons
    assert "failed_missing_reason" not in result.reasons
    assert result.evidence.failure_reason == "executor exited 7"


def test_review_rejects_unobserved_fabricated_tests() -> None:
    result = validate_evidence(base_evidence(tests=TestResult("pytest", 0, "backend says passed", observed=False)))

    assert result.status == "failed"
    assert result.review_ready is False
    assert "tests_not_observed" in result.reasons


@pytest.mark.parametrize("exit_code", [None, 0])
def test_explicit_skipped_tests_are_not_review_ready(exit_code: int | None) -> None:
    result = validate_evidence(base_evidence(tests=TestResult("pytest", exit_code, skipped_reason="executor exited nonzero before the test gate")))

    assert result.status == "completed"
    assert result.review_ready is False
    assert result.reasons == ()
    assert result.evidence.tests.skipped_reason == "executor exited nonzero before the test gate"
    assert validate_evidence(base_evidence()).review_ready is True


def test_blocked_requires_reason() -> None:
    result = validate_evidence(base_evidence(status="blocked", blocked_reason=""))

    assert result.status == "failed"
    assert "blocked_missing_reason" in result.reasons


def test_blocked_reason_does_not_require_diff_or_tests() -> None:
    result = validate_evidence(
        base_evidence(
            status="blocked",
            blocked_reason="planner contradiction",
            files_changed=[],
            tests=None,
            diff_observed=False,
        )
    )

    assert result.status == "blocked"
    assert result.review_ready is False
    assert result.reasons == ()


@pytest.mark.asyncio
async def test_observe_evidence_carries_backend_blocked_reason(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "test"], cwd=repo, check=True)
    (repo / "a.txt").write_text("old\n")
    subprocess.run(["git", "add", "a.txt"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "seed"], cwd=repo, check=True)

    result = await observe_evidence(
        issue=466,
        attempt=1,
        backend="codex",
        branch="issue/466-a1",
        checkout=repo,
        started_at=datetime(2026, 6, 13, 12, tzinfo=UTC),
        base_ref="main",
        backend_status="blocked",
        blocked_reason="Acceptance criteria conflict with review criteria",
        test_command=None,
    )

    assert result.status == "blocked"
    assert result.review_ready is False
    assert result.reasons == ()
    assert result.evidence.blocked_reason == "Acceptance criteria conflict with review criteria"


def test_gate_test_summary_keeps_output_tail_not_head() -> None:
    """chainlink #815: pytest prints the failure list LAST — the evidence test
    summary must keep the tail so retries can act on it."""
    from mimir_cultivate.worklink.evidence import _summarize_test_output

    lines = [f"noise-{index}" for index in range(1, 101)] + [
        "FAILED tests/test_z.py::test_gate - AssertionError",
        "1 failed, 9 passed in 3.16s",
    ]
    result = subprocess.CompletedProcess(
        ["pytest"], 1, stdout="\n".join(lines), stderr="warning: deprecation"
    )

    summary = _summarize_test_output(result)

    assert "1 failed, 9 passed in 3.16s" in summary
    assert "FAILED tests/test_z.py::test_gate" in summary
    assert "warning: deprecation" in summary
    assert "noise-1\n" not in summary
    assert len(summary) <= 6000


def test_structured_pytest_failures_are_scrubbed_before_evidence(tmp_path: Path) -> None:
    (tmp_path / "junit.xml").write_text(
        '<testsuites><testsuite tests="1" failures="1" errors="0" skipped="0" />'
        "</testsuites>",
        encoding="utf-8",
    )
    cache = tmp_path / "cache" / "v" / "cache"
    cache.mkdir(parents=True)
    (cache / "lastfailed").write_text(
        json.dumps({"tests/test_api.py::test_token[token=top-secret]": True}),
        encoding="utf-8",
    )

    result = read_pytest_result("pytest -q", tmp_path)

    assert result is not None
    assert "top-secret" not in result.failed_tests[0]
    assert "[REDACTED]" in result.failed_tests[0]


@pytest.mark.parametrize(
    ("contents", "max_bytes", "expected"),
    [
        (None, None, "junit_missing"),
        ("not xml", None, "junit_parse_error"),
        ('<testsuite tests="1" />', 1, "junit_oversize"),
    ],
)
def test_pytest_report_read_failures_are_distinguishable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    contents: str | None,
    max_bytes: int | None,
    expected: str,
) -> None:
    if contents is not None:
        (tmp_path / "junit.xml").write_text(contents, encoding="utf-8")
    if max_bytes is not None:
        monkeypatch.setattr("mimir_cultivate.worklink.evidence._PYTEST_REPORT_MAX_BYTES", max_bytes)

    result = read_pytest_result("pytest -q", tmp_path)

    assert result is not None
    assert result.counts is None
    assert result.report_error == expected


@pytest.mark.parametrize("setup_count,total", [(100, 100), (95, 100), (94, 100), (1, 100)])
@pytest.mark.parametrize("oversize", [False, True])
def test_mass_setup_errors_are_environment_failures(tmp_path, monkeypatch, setup_count, total, oversize):
    first = "PermissionError: [Errno 13] Permission denied: '/home/mimir/.cargo/bin/factory.js'"
    document = (
        f'<testsuite tests="{total}" errors="{setup_count}" failures="0" skipped="0">'
        f'<testcase name="first"><error message="failed on setup with &quot;{first}&quot;">'
        "first traceback</error></testcase>"
        + ('<testcase><error message="failed on setup with another error">trace</error></testcase>'
           * (setup_count - 1))
        + "</testsuite>"
    )
    if oversize:
        monkeypatch.setattr(ev, "_PYTEST_REPORT_MAX_BYTES", 400)
        document = document.replace("first traceback", "first traceback" + "x" * 1000)
    (tmp_path / "junit.xml").write_text(document)
    result = read_pytest_result("pytest", tmp_path)
    assert result.counts.errors == setup_count
    assert result.report_error == ("junit_oversize" if oversize else None)
    reason = ev._gate_failure_reason(result)
    validation = validate_evidence(base_evidence(tests=result))
    assert not validation.review_ready
    assert validation.evidence.failure_reason == reason
    if setup_count >= 95:
        assert "environment failure" in reason
        assert first in reason
        assert "gate_environment_failure" in validation.reasons
    else:
        assert "environment failure" not in reason


@pytest.mark.parametrize("phase", ["teardown", "call"])
def test_non_setup_errors_are_not_environment_failures(tmp_path, phase):
    (tmp_path / "junit.xml").write_text(
        '<testsuite tests="2" errors="2"><testcase>'
        f'<error message="failed on {phase} with bug">trace</error>'
        '</testcase></testsuite>'
    )
    result = read_pytest_result("pytest", tmp_path)
    assert result.environment_failure is None
    assert "environment failure" not in ev._gate_failure_reason(result)


def _init_gate_repo(tmp_path: Path, test_source: str) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "test"], cwd=repo, check=True)
    (repo / "seed.txt").write_text("seed\n", encoding="utf-8")
    subprocess.run(["git", "add", "seed.txt"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "seed"], cwd=repo, check=True)
    (repo / "test_gate_sample.py").write_text(test_source, encoding="utf-8")
    return repo


@pytest.mark.asyncio
@pytest.mark.parametrize("host", ["opencode", "claude_code"])
async def test_factory_gate_real_worker_excludes_controller_credentials(tmp_path, monkeypatch, host):
    from mimir_cultivate.worklink import worker_client
    from mimir_cultivate.worklink.backends.feature_factory import FeatureFactoryBackend
    from mimir_cultivate.worklink.compute import WorkSpec
    from tests.worklink_control_helpers import install_local_control_executor

    repo = tmp_path / "repo"
    repo.mkdir()
    calls = install_local_control_executor(monkeypatch, tmp_path)
    monkeypatch.setattr(worker_client, "factory_checkout_for_path", lambda path: (repo, 2126, 1))
    credentials = ("CLAUDE_CODE_OAUTH_TOKEN", "GH_TOKEN", "GITHUB_TOKEN")
    for name in credentials:
        monkeypatch.setenv(name, "factory-worker-secret-sentinel")
    probe = repo / "probe.py"
    probe.write_text(
        "import os, pathlib\n"
        f"assert not set({credentials!r}) & os.environ.keys()\n"
        "assert os.environ['MIMIR_WORKLINK_GATE'] == '1'\n"
        "assert pathlib.Path.home().is_dir()\n"
        "print('credential-free gate executed')\n"
    )
    command = shlex.join([sys.executable, str(probe)])
    spec = WorkSpec(2126, 1, "repo", "main", "branch", "", None, command,
                    "feature_factory", 30, local_checkout=repo,
                    execution=FeatureFactoryBackend(host=host).capabilities().execution)
    result = await ev._run_compute_gate(command, checkout=repo, work_spec=spec, compute=object())
    assert result.exit_code == 0, result.stderr
    assert result.stdout.strip() == "credential-free gate executed"
    assert "factory-worker-secret-sentinel" not in result.stdout + result.stderr
    assert len(calls) == 1
    assert calls[0]["children_reaped"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize("oversize", [False, True])
async def test_real_factory_gate_setup_failure_keeps_first_error(tmp_path, monkeypatch, oversize):
    from mimir_cultivate.worklink import worker_client
    from mimir_cultivate.worklink.compute import WorkSpec
    from tests.worklink_control_helpers import install_local_control_executor

    repo = _init_gate_repo(
        tmp_path,
        "import pytest\n"
        "@pytest.fixture(autouse=True)\n"
        "def broken_environment():\n"
        "    raise PermissionError('unreadable-controller-path')\n"
        "def test_one(): pass\n"
        "def test_two(): pass\n",
    )
    install_local_control_executor(monkeypatch, tmp_path)
    monkeypatch.setattr(worker_client, "factory_checkout_for_path", lambda path: (repo, 2183, 1))
    if oversize:
        monkeypatch.setattr(ev, "_PYTEST_REPORT_MAX_BYTES", 512)
    command = f"{shlex.quote(sys.executable)} -m pytest -q -n 0 test_gate_sample.py"
    from mimir_cultivate.worklink.execution_policy import OPENCODE_FACTORY
    spec = WorkSpec(2183, 1, "", "main", "branch", "", None, command, "feature_factory",
                    30, local_checkout=repo, output_root=tmp_path / "artifacts",
                    execution=OPENCODE_FACTORY)
    result = await observe_evidence(
        issue=2183, attempt=1, backend="feature_factory", branch="branch", checkout=repo,
        started_at=datetime.now(UTC), base_ref="main", backend_status="completed", test_command=command,
        compute=object(), work_spec=spec,
    )
    assert not result.review_ready
    assert "gate_environment_failure" in result.reasons
    assert "environment failure" in result.evidence.failure_reason
    assert "PermissionError: unreadable-controller-path" in result.evidence.failure_reason
    tests = result.evidence.tests
    assert tests.counts.errors == 2 and tests.counts.passed == 0
    assert tests.retention_manifest is not None
    if oversize:
        assert tests.retention_truncated and tests.retention_error == "junit_truncated"


@pytest.mark.skipif(sys.platform != "linux", reason="requires Linux factory supervisor")
@pytest.mark.parametrize("exit_code,with_report", [(0, True), (1, True), (0, False), (3, False)])
@pytest.mark.asyncio
async def test_factory_gate_large_output_preserves_verdict(tmp_path, monkeypatch, exit_code, with_report):
    from mimir_cultivate.worklink import worker_client
    from mimir_cultivate.worklink.backends.base import WorkSpec
    from tests.worklink_control_helpers import install_local_control_executor

    repo = _init_gate_repo(tmp_path, "def test_sample(): pass\n")
    calls = install_local_control_executor(monkeypatch, tmp_path)
    monkeypatch.setattr(worker_client, "factory_checkout_for_path", lambda path: (repo, 1482, 1))
    size = 20_000_123
    # Emit both streams in repeated chunks, then write the report: fatal overflow
    # must fail this test even if it happens before a report can be produced.
    script = repo / "noisy_gate.py"
    script.write_text(
        "import os, pathlib, shlex\n"
        f"size = {size}\n"
        "for fd in (1, 2):\n"
        " os.write(fd, b'HEAD\\n')\n"
        " remaining = size - 10\n"
        " while remaining:\n"
        "  chunk = b'x' * min(remaining, 65536)\n"
        "  remaining -= os.write(fd, chunk)\n"
        " os.write(fd, b'\\nTAIL')\n"
        + (
            "options = shlex.split(os.environ['PYTEST_ADDOPTS'])\n"
            "report = pathlib.Path(next(x.split('=', 1)[1] for x in options if x.startswith('--junitxml=')))\n"
            f"report.write_text('<testsuite tests=\"7\" failures=\"{int(exit_code != 0)}\" errors=\"0\" skipped=\"0\"/>')\n"
            if with_report else ""
        )
        + f"raise SystemExit({exit_code})\n"
    )
    command = shlex.join([sys.executable, str(script), "pytest"])
    from mimir_cultivate.worklink.execution_policy import OPENCODE_FACTORY
    spec = WorkSpec(1482, 1, "repo", "main", "issue/1482-a1", "", None, command, "feature_factory", 30,
                    local_checkout=repo, execution=OPENCODE_FACTORY)
    result = await observe_evidence(
        issue=1482, attempt=1, backend="feature_factory", branch=spec.branch,
        checkout=repo, started_at=datetime.now(UTC), base_ref="main", backend_status="completed",
        test_command=command, compute=object(), work_spec=spec, gate_rerun_max_failures=0,
    )
    tests = result.evidence.tests
    assert result.review_ready is (exit_code == 0)
    assert result.status == ("completed" if exit_code == 0 else "failed")
    assert tests.exit_code == exit_code
    assert tests.output_truncated is True
    assert (tests.stdout_bytes, tests.stderr_bytes) == (size, size)
    assert tests.report_error == (None if with_report else "junit_missing")
    if with_report:
        assert tests.counts == ev.TestCounts(7, 7 - int(exit_code != 0), int(exit_code != 0), 0, 0)
    else:
        assert tests.counts is None
    assert calls[0]["output_overflow"] is True


class _AuthorizedGateCompute:
    name = "local_subprocess"

    def __init__(self, checkout: Path, issue: int, attempt: int, request: pytest.FixtureRequest):
        from mimir_cultivate.worklink.checkout import _mint_checkout_authorization

        self._authorized_checkout = _mint_checkout_authorization(
            checkout, issue, attempt, os.open(checkout, os.O_RDONLY | os.O_DIRECTORY),
        )
        request.addfinalizer(self._authorized_checkout.close)
        self._checkout = checkout
        self._processes: dict[str, asyncio.subprocess.Process] = {}

    async def _launch_contained(self, spec, command):
        from mimir_cultivate.worklink.compute import LaunchHandle, _enabled_child_env

        self._authorized_checkout.verify(spec.local_checkout)
        assert tuple(spec.local_argv) == command
        env = _enabled_child_env(spec, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
        home = self._checkout.parent / "gate-worker-home"
        home.mkdir(mode=0o700, exist_ok=True)
        env.update(HOME=str(home), XDG_CONFIG_HOME=str(home / ".config"),
                   XDG_DATA_HOME=str(home / ".local/share"), XDG_CACHE_HOME=str(home / ".cache"))
        process = await asyncio.create_subprocess_exec(
            *command, cwd=self._checkout, env=env,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        handle = LaunchHandle(self.name, str(process.pid))
        self._processes[handle.identifier] = process
        return handle

    async def wait(self, handle, timeout_s):
        from mimir_cultivate.worklink.compute import ComputeResult

        process = self._processes[handle.identifier]
        try:
            stdout, stderr = await asyncio.wait_for(process.communicate(), timeout_s)
            return ComputeResult(process.returncode, stdout.decode(), stderr.decode(), handle=handle)
        except TimeoutError:
            process.kill()
            stdout, stderr = await process.communicate()
            return ComputeResult(124, stdout.decode(), stderr.decode(), timed_out=True, handle=handle)

    async def cleanup(self, handle):
        process = self._processes.pop(handle.identifier)
        if process.returncode is None:
            process.kill()
            await process.wait()

    async def cancel(self, handle):
        process = self._processes[handle.identifier]
        if process.returncode is None:
            process.kill()
            await process.wait()


@pytest.mark.asyncio
@pytest.mark.parametrize("backend", ["opencode", "feature_factory"])
@pytest.mark.parametrize("injected", [False, True])
async def test_default_gate_bounds_checkout_environment(tmp_path, monkeypatch, backend, injected, request):
    from mimir.plugins.registry import selected_first_party_available
    from mimir_cultivate.worklink.compute import WorkSpec
    from mimir_cultivate.worklink.orchestrator import _runner_for_home

    monkeypatch.setenv("MIMIR_PLUGINS", "")
    assert not selected_first_party_available()
    credentials = (
        "ANTHROPIC_API_KEY", "GITHUB_TOKEN", "GH_TOKEN", "SLACK_BOT_TOKEN",
        "DISCORD_TOKEN", "MIMIR_API_KEY", "MIMIR_MODEL_SPEC", "UNLISTED_GATE_SENTINEL",
    )
    for name in credentials:
        monkeypatch.setenv(name, "gate-secret-sentinel")
    # This checkout test needs warning-errors, but not anyio's optional pytest
    # plugin (whose import warns before pytest processes -W under pytest 9.2).
    # With pytest 9.2.0 / pytest-asyncio 1.4.0, the nested run otherwise dies
    # in pytest_configure with PytestDeprecationWarning: configuration option
    # "asyncio_default_fixture_loop_scope" is unset. Configure the scope rather
    # than filtering that warning; all test warnings must still be errors.
    monkeypatch.setenv(
        "PYTEST_ADDOPTS",
        "-p no:anyio -W error -o asyncio_default_fixture_loop_scope=function",
    )
    repo = _init_gate_repo(
        tmp_path,
        "from pathlib import Path\ndef test_checkout():\n    assert Path('seed.txt').read_text() == 'seed\\n'\n",
    )
    # conftest runs before collection, just as backend-authored code would.
    (repo / "conftest.py").write_text(
        "import os\n"
        f"assert not set({credentials!r}) & os.environ.keys()\n"
        f"assert ('-W error' in os.environ['PYTEST_ADDOPTS']) is {backend == 'feature_factory'}\n"
        "assert '--junitxml=' in os.environ['PYTEST_ADDOPTS']\n",
        encoding="utf-8",
    )
    command = f"{shlex.quote(sys.executable)} -m pytest -q test_gate_sample.py"
    compute = _AuthorizedGateCompute(repo, 1684, 1, request) if backend == "opencode" else None
    spec = WorkSpec(
        1684, 1, "repo", "main", "issue/1684-a1", "", None, command, backend, 60,
        backend_config={"pass_env": ()}, local_checkout=repo,
    ) if compute is not None else None
    result = await observe_evidence(
        issue=1684, attempt=1, backend=backend, branch="issue/1684-a1",
        builder_complete=True,
        checkout=repo, started_at=datetime.now(UTC), base_ref="main",
        backend_status="completed",
        test_command=command, compute=compute, work_spec=spec,
        runner=_runner_for_home(tmp_path, "chainlink") if injected else None,
    )
    assert result.review_ready, "\n".join(result.evidence.tests.summary.splitlines()[:12])
    assert result.evidence.tests.counts.passed == 1
    assert result.evidence.tests.report_error is None


@pytest.mark.parametrize("injected", [False, True])
def test_shell_gate_real_uv_has_provisioned_home(tmp_path, monkeypatch, injected):
    from mimir_cultivate.worklink.evidence import _run
    from mimir_cultivate.worklink.orchestrator import _runner_for_home

    uv = shutil.which("uv")
    if uv is None:
        pytest.skip("uv executable required for real cache initialization")
    monkeypatch.setenv("GITHUB_TOKEN", "gate-secret-sentinel")
    monkeypatch.setenv("HOME", str(tmp_path / "controller-home"))
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "controller-cache"))
    probe = tmp_path / "probe.py"
    probe.write_text(
        "import json, os\n"
        "from pathlib import Path\n"
        "assert 'GITHUB_TOKEN' not in os.environ\n"
        "home = Path(os.environ['HOME'])\n"
        "assert home.is_dir()\n"
        "assert home.stat().st_mode & 0o777 == 0o700\n"
        "for key in ('XDG_CONFIG_HOME', 'XDG_DATA_HOME', 'XDG_CACHE_HOME'):\n"
        "    path = Path(os.environ[key])\n"
        "    assert path.is_dir() and home in path.parents\n"
        "    (path / 'writable').write_text('yes')\n"
        "assert (Path(os.environ['XDG_CACHE_HOME']) / 'uv').is_dir()\n"
        "print(json.dumps(str(home)))\n",
        encoding="utf-8",
    )
    runner = _runner_for_home(tmp_path, "chainlink") if injected else _run
    # Execute uv itself, not a subprocess mock or bare Python: its startup
    # creates the cache that failed under /var/lib/mimir-worklink/homes/evidence.
    # No project/dependency resolution keeps this regression offline.
    command = (
        f"{shlex.quote(uv)} run --offline --no-project "
        f"--python {shlex.quote(sys.executable)} python {shlex.quote(str(probe))}"
    )
    homes = []
    for _ in range(2):
        result = runner(command, cwd=tmp_path)
        assert result.returncode == 0, result.stderr
        home = Path(json.loads(result.stdout))
        homes.append(home)
        assert not home.exists(), "gate home must be cleaned after execution"
    assert homes[0] != homes[1]
    assert not (tmp_path / "controller-cache").exists()
    assert not (tmp_path / "controller-home").exists()


@pytest.mark.asyncio
async def test_gate_records_counts_from_pytest_generated_junit(tmp_path: Path) -> None:
    repo = _init_gate_repo(
        tmp_path,
        "def test_one():\n    assert True\n\ndef test_two():\n    assert True\n",
    )
    test_command = f"{shlex.quote(sys.executable)} -m pytest -q test_gate_sample.py"

    result = await observe_evidence(
        issue=1482,
        attempt=1,
        backend="feature_factory",
        branch="issue/1482-a1",
        checkout=repo,
        started_at=datetime.now(UTC),
        base_ref="main",
        backend_status="completed",
        test_command=test_command,
    )

    assert result.review_ready is True
    assert result.evidence.tests is not None
    assert result.evidence.tests.report_error is None
    assert result.evidence.tests.counts is not None
    assert result.evidence.tests.counts.total == 2
    assert result.evidence.tests.counts.passed == 2


@pytest.mark.asyncio
async def test_gate_records_failed_node_ids_from_pytest_cache(tmp_path: Path) -> None:
    repo = _init_gate_repo(
        tmp_path,
        "def test_passes():\n    assert True\n\ndef test_fails():\n    assert False\n",
    )
    test_command = f"{shlex.quote(sys.executable)} -m pytest -q test_gate_sample.py"

    result = await observe_evidence(
        issue=1482,
        attempt=1,
        backend="feature_factory",
        branch="issue/1482-a1",
        checkout=repo,
        started_at=datetime.now(UTC),
        base_ref="main",
        backend_status="completed",
        test_command=test_command,
    )

    assert result.status == "failed"
    assert result.evidence.tests is not None
    assert result.evidence.tests.counts is not None
    assert result.evidence.tests.counts.failed == 1
    assert result.evidence.tests.failed_tests == (
        "test_gate_sample.py::test_fails",
    )


@pytest.mark.parametrize("failure", ["parallel", "transient_infrastructure"])
@pytest.mark.asyncio
async def test_serial_rerun_cannot_publish_parallel_gate_as_pass(tmp_path, monkeypatch, failure):
    from mimir_cultivate.worklink.orchestrator import IssueContext, _open_pr

    repo = _init_gate_repo(tmp_path, f'''
from pathlib import Path

def test_candidate(request):
    if {failure!r} == "parallel":
        assert not hasattr(request.config, "workerinput")
    else:
        marker = Path("infrastructure-ready")
        ready = marker.exists()
        marker.touch()
        assert ready, "temporary infrastructure outage"

def test_passes():
    pass
''')
    monkeypatch.setenv("MIMIR_PLUGINS", "")
    command = f"{shlex.quote(sys.executable)} -m pytest -q -n 2"
    result = await observe_evidence(
        issue=1692, attempt=1, backend="feature_factory", branch="issue/1692-a1",
        checkout=repo, started_at=datetime.now(UTC), base_ref="main",
        backend_status="completed", test_command=command,
    )
    tests = result.evidence.tests
    assert tests.initial_run.exit_code == 1
    assert tests.rerun.exit_code == 0
    assert "-n 0" in tests.rerun.cmd
    assert tests.flaky_tests == ("test_gate_sample.py::test_candidate",)
    if failure == "transient_infrastructure":
        assert "temporary infrastructure outage" in tests.initial_run.summary
        assert "1 passed" in tests.rerun.summary
    calls = []

    def runner(args):
        calls.append(args)
        return subprocess.CompletedProcess(args, 0, "https://github.com/example/repo/pull/1\n", "")

    # Exercise the renderer even for failed evidence, without publishing anything.
    _open_pr(repo, IssueContext(1692, "gate", "", set()), "issue/1692-a1",
             result.evidence, base="main", runner=runner)
    pr_call = next(call for call in calls if call[:3] == ["gh", "pr", "create"])
    body = pr_call[pr_call.index("--body") + 1]
    assert (result.review_ready, tests.exit_code, f"- Tests: `{command}` → 0" in body) == (
        False, 1, False,
    ), body
    assert tests.counts == tests.initial_run.counts
    assert tests.failed_tests == tests.initial_run.failed_tests
    assert result.status == "failed"
    assert "tests_failed" in result.reasons
    assert f"- Tests: `{command}` → 1" in body
    assert f"- Original gate: `{command}` → 1" in body
    assert f"- Diagnostic rerun (serial, failed nodes only): `{tests.rerun.cmd}` → 0" in body
    assert "flaky_tests (passed in isolation; not proof of flakiness)" in body
    assert "test_gate_sample.py::test_candidate" in body


@pytest.mark.parametrize("mode,limit,green,flaky,failed,reran", [
    ("flaky", 10, False, 1, 1, True),
    ("persistent", 10, False, 0, 1, True),
    ("mixed", 10, False, 1, 2, True),
    ("mixed", 1, False, 0, 2, False),
    ("flaky", 0, False, 0, 1, False),
    ("skip", 10, False, 0, 1, True),
])
@pytest.mark.asyncio
async def test_gate_reruns_only_failed_nodes_once(
    tmp_path, monkeypatch, mode, limit, green, flaky, failed, reran,
) -> None:
    # Real pytest reports and an awkward parametrized ID exercise both exact
    # selection and the separation between private selectors and public evidence.
    repo = _init_gate_repo(tmp_path, f'''
from pathlib import Path
import os
import pytest

@pytest.mark.parametrize("value", [1], ids=["token=top-secret ; $literal"])
def test_candidate(value):
    assert "WORKLINK_GATE_TEST_ENV" not in os.environ
    path = Path("visits")
    visits = int(path.read_text()) if path.exists() else 0
    path.write_text(str(visits + 1))
    if {mode!r} == "skip" and visits:
        pytest.skip("not a passing rerun")
    assert visits and {mode!r} != "persistent"

def test_other():
    path = Path("other-visits")
    visits = int(path.read_text()) if path.exists() else 0
    path.write_text(str(visits + 1))
    assert {mode!r} != "mixed"
''')
    monkeypatch.setenv("WORKLINK_GATE_TEST_ENV", "same")
    result = await observe_evidence(
        issue=1557, attempt=1, backend="feature_factory", branch="issue/1557-a1",
        checkout=repo, started_at=datetime.now(UTC), base_ref="main",
        backend_status="completed",
        test_command=f"{shlex.quote(sys.executable)} -m pytest -q test_gate_sample.py",
        gate_rerun_max_failures=limit,
    )
    tests = result.evidence.tests
    assert result.review_ready is green
    assert len(tests.flaky_tests) == flaky
    assert len(tests.failed_tests) == failed
    assert tests.counts.failed == failed
    assert (tests.rerun is not None) is reran
    assert (repo / "visits").read_text() == ("2" if reran else "1")
    assert (repo / "other-visits").read_text() == ("2" if mode == "mixed" and reran else "1")
    if reran:
        assert tests.initial_run.exit_code == 1
        assert "-n 0" in tests.rerun.cmd
        assert "top-secret" not in tests.rerun.cmd
    assert "top-secret" not in str(result.evidence)


@pytest.mark.parametrize("fault", [
    "exit", "missing", "total", "errors", "skipped", "failures",
    "collected", "foreign_failure", "exit_counts", "timeout",
])
@pytest.mark.asyncio
async def test_gate_rerun_incomplete_reports_fail_closed(tmp_path, monkeypatch, fault):
    import mimir_cultivate.worklink.evidence as module

    calls = []
    node = "test_sample.py::test_one"
    def runner(command, **kwargs):
        if not isinstance(command, str):
            output = "test_sample.py\n" if "--name-only" in command else ""
            return subprocess.CompletedProcess(command, 0, output, "")
        calls.append(command)
        options = shlex.split(shlex.split(command)[0].split("=", 1)[1])
        report = Path(next(part.split("=", 1)[1] for part in options if part.startswith("--junitxml="))).parent
        second = len(calls) == 2
        total, failures, errors, skipped, exit_code = 1, int(not second), 0, 0, int(not second)
        remaining = [] if second else [node]
        collected = [node]
        if second:
            if fault == "exit": exit_code = 2
            if fault == "total": total = 0
            if fault == "errors": errors = 1
            if fault == "skipped": skipped = 1
            if fault == "failures": failures = 1
            if fault == "collected": collected = ["test_sample.py::test_other"]
            if fault == "foreign_failure":
                remaining, failures, exit_code = ["test_sample.py::test_other"], 1, 1
            if fault == "exit_counts": exit_code = 1
        if not (second and fault == "missing"):
            (report / "junit.xml").write_text(
                f'<testsuite tests="{total}" failures="{failures}" errors="{errors}" skipped="{skipped}" />'
            )
        cache = report / "cache" / "v" / "cache"
        cache.mkdir(parents=True)
        (cache / "lastfailed").write_text(json.dumps(dict.fromkeys(remaining, True)))
        (cache / "nodeids").write_text(json.dumps(collected))
        if second and fault == "timeout":
            raise subprocess.TimeoutExpired(command, kwargs["timeout"])
        return subprocess.CompletedProcess(command, exit_code, "output", "")

    result = await module.observe_evidence(
        issue=1557, attempt=1, backend="feature_factory", branch="issue/1557-a1",
        checkout=tmp_path, started_at=datetime.now(UTC), base_ref="main",
        backend_status="completed", test_command="uv run --extra dev --extra bench pytest -q -n 6",
        runner=runner,
    )
    assert len(calls) == 2
    assert result.status == "failed"
    assert result.evidence.tests.failed_tests == (node,)
    assert result.evidence.tests.flaky_tests == ()
    if fault == "timeout":
        assert result.evidence.tests.timed_out
        assert result.evidence.tests.rerun.timed_out
        assert not result.evidence.tests.initial_run.timed_out
        assert result.reasons == ("gate_timed_out",)


@pytest.mark.parametrize("command", [
    "pytest -q && true", "pytest -q || true", "echo pytest", "pytest --unknown",
    "pytest $TEST_SELECTION", "pytest --ignore tests/foo.py", "pytest --collect-only",
    "uv run sh -c pytest", "uv run echo pytest", "uv run --unknown pytest",
    "uv sync pytest",
])
def test_gate_rerun_refuses_unknown_command_shapes(command):
    from mimir_cultivate.worklink.evidence import _pytest_rerun_command
    assert _pytest_rerun_command(command, ("tests/test_one.py::test_one",)) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout_run", [1, 2], ids=["initial", "rerun"])
async def test_worker_timeout_with_complete_reports_fails_closed(tmp_path, monkeypatch, timeout_run, request):
    from mimir_cultivate.worklink.checkout import _mint_checkout_authorization
    from mimir_cultivate.worklink.compute import ComputeResult, LaunchHandle, WorkSpec

    node = "test_sample.py::test_one"
    specs = []

    class Compute:
        name = "local_subprocess"

        async def _launch_contained(self, spec, argv):
            assert argv == tuple(spec.local_argv)
            self._authorized_checkout.verify(spec.local_checkout)
            specs.append(spec)
            return LaunchHandle("local_subprocess", str(len(specs)))

        async def wait(self, handle, timeout_s):
            options = shlex.split(specs[-1].env["PYTEST_ADDOPTS"])
            report = tmp_path / next(part.split("=", 1)[1] for part in options if part.startswith("--junitxml="))
            failed = int(len(specs) == 1)
            report.write_text(f'<testsuite tests="1" failures="{failed}" errors="0" skipped="0" />')
            cache = report.parent / "cache" / "v" / "cache"
            cache.mkdir(parents=True)
            (cache / "lastfailed").write_text(json.dumps({node: True} if failed else {}))
            (cache / "nodeids").write_text(json.dumps([node]))
            # Compute preserves exit codes even when terminal collection times out
            # after the gate has written reports (compute.py:718-737).
            return ComputeResult(failed, "reports written", "", timed_out=len(specs) == timeout_run)

        async def cleanup(self, handle):
            pass

    def runner(command, **kwargs):
        assert not isinstance(command, str), "gate must use worker compute"
        return subprocess.CompletedProcess(command, 0, "test_sample.py\n" if "--name-only" in command else "", "")

    pytest.importorskip("mimir_cultivate")
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    compute = Compute()
    compute._authorized_checkout = _mint_checkout_authorization(
        tmp_path, 1696, 1, os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY),
    )
    request.addfinalizer(compute._authorized_checkout.close)
    result = await observe_evidence(
        issue=1696, attempt=1, backend="opencode", branch="branch",
        builder_complete=True,
        checkout=tmp_path, started_at=datetime.now(UTC), base_ref="main",
        backend_status="completed", test_command="pytest -q", runner=runner,
        work_spec=WorkSpec(1696, 1, "url", "main", "branch", "prompt", None, "pytest -q", "opencode", 7,
                           local_checkout=tmp_path),
        compute=compute,
    )
    assert len(specs) == timeout_run
    assert result.reasons == ("gate_timed_out",)
    assert not result.review_ready
    tests = result.evidence.tests
    assert tests.timed_out
    assert tests.exit_code == 1
    assert tests.counts.failed == 1
    assert tests.failed_tests == (node,)
    assert tests.flaky_tests == ()
    if timeout_run == 1:
        assert tests.rerun is None
    else:
        assert tests.rerun.timed_out
        assert tests.rerun.exit_code == 0
        assert tests.rerun.counts.passed == 1


def test_gate_rerun_preserves_launcher_and_removes_selection():
    from mimir_cultivate.worklink.evidence import _pytest_rerun_command
    command = "uv run --extra dev --extra bench pytest -q -n 6 -k first -m slow tests/ -x --lf"
    node = "tests/test_one.py::test_one[semi; quoted ' argument]"
    assert shlex.split(_pytest_rerun_command(command, (node,))) == [
        "uv", "run", "--extra", "dev", "--extra", "bench", "pytest", "-q",
        "-n", "0", "-k", "", "-m", "", "--", node,
    ]


def test_evidence_test_command_uses_bare_command_without_model_spec(
    monkeypatch,
) -> None:
    from mimir_cultivate.worklink.evidence import _run

    captured: dict[str, object] = {}

    def fake_popen(args, **kwargs):
        captured["args"] = args
        captured["kwargs"] = kwargs
        process = MagicMock()
        process.__enter__.return_value = process
        process.communicate.return_value = ("passed", "")
        process.returncode = 0
        return process

    monkeypatch.setenv("MIMIR_MODEL_SPEC", "codex-plus:agent-model")
    monkeypatch.setattr(subprocess, "Popen", fake_popen)

    _run("uv run pytest -q", cwd=Path("/tmp/checkout"))

    assert captured["args"] == "uv run pytest -q"
    kwargs = captured["kwargs"]
    assert isinstance(kwargs, dict)
    assert "MIMIR_MODEL_SPEC" not in kwargs["env"]


def test_gate_command_not_found_is_not_tests_failed() -> None:
    """chainlink #820: exit 127 = the gate command itself cannot run — an
    environment error, distinct from failing tests."""
    result = validate_evidence(base_evidence(tests=TestResult("pytest -q", 127, "pytest: not found")))

    assert result.review_ready is False
    assert "gate_command_not_found" in result.reasons
    assert "tests_failed" not in result.reasons
    assert result.evidence.failure_reason == "test gate command was not found (exit 127)"


@pytest.mark.parametrize("exit_code", [0, 1, 124, 127, -15])
def test_gate_timeout_is_configuration_fault_not_test_failure(exit_code):
    result = validate_evidence(base_evidence(
        tests=TestResult("pytest -q", exit_code, timed_out=True),
    ))
    assert result.status == "failed"
    assert not result.review_ready
    assert result.reasons == ("gate_timed_out",)
    assert "timeout configuration" in result.evidence.failure_reason


def test_gate_exit_124_alone_is_not_an_observed_timeout():
    result = validate_evidence(base_evidence(tests=TestResult("pytest -q", 124)))
    assert result.reasons == ("tests_failed",)


def test_gate_timeout_is_persisted_and_counts_as_divergence():
    from dataclasses import asdict
    from mimir_cultivate.worklink.evidence import _gate_results_diverge

    executor = TestResult("pytest -q", 0)
    measured = TestResult("pytest -q", 0, timed_out=True)
    assert asdict(measured)["timed_out"] is True
    assert _gate_results_diverge(executor, measured) is True


@pytest.mark.asyncio
async def test_controller_gate_yields_to_heartbeat_and_records_timeout(tmp_path):
    from mimir_cultivate.worklink.compute import WorkSpec
    from mimir_cultivate.worklink.execution_policy import OPENCODE_FACTORY

    entered = threading.Event()
    heartbeat = threading.Event()
    calls = []

    def runner(command, **kwargs):
        if not isinstance(command, str):
            return subprocess.CompletedProcess(command, 0, "changed.py\n", "")
        calls.append(kwargs)
        entered.set()
        assert heartbeat.wait(5), "controller gate blocked the event loop"
        raise subprocess.TimeoutExpired(command, kwargs["timeout"], b"token=secret", b"last diagnostic")

    async def beat():
        while not entered.is_set():
            await asyncio.sleep(0.001)
        heartbeat.set()

    task = asyncio.create_task(beat())
    try:
        result = await observe_evidence(
            issue=1696, attempt=1, backend="feature_factory", branch="branch",
            checkout=tmp_path, started_at=datetime.now(UTC), base_ref="main",
            backend_status="completed", test_command="pytest -q", runner=runner,
            work_spec=WorkSpec(1696, 1, "url", "main", "branch", "prompt", None, "pytest -q", "feature_factory", 7,
                              execution=OPENCODE_FACTORY),
        )
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert calls == [{"cwd": tmp_path, "timeout": 7}]
    assert result.reasons == ("gate_timed_out",)
    assert result.evidence.tests.timed_out
    assert result.evidence.tests.exit_code == 124
    assert "last diagnostic" in result.evidence.tests.summary
    assert "secret" not in result.evidence.tests.summary
    assert result.evidence.tests.rerun is None


@pytest.mark.parametrize("runner_name", ["evidence", "orchestrator", "home"])
def test_default_controller_runner_enforces_timeout(tmp_path, runner_name):
    from mimir_cultivate.worklink.evidence import _run
    from mimir_cultivate.worklink.orchestrator import _run as orchestrator_run, _runner_for_home

    runner = {"evidence": _run, "orchestrator": orchestrator_run, "home": _runner_for_home(tmp_path, "chainlink")}[runner_name]

    with pytest.raises(subprocess.TimeoutExpired):
        runner(
            f"{shlex.quote(sys.executable)} -c 'import time; time.sleep(10)'",
            cwd=tmp_path, timeout=0.05,
        )


@pytest.mark.parametrize("for_home", [False, True])
def test_controller_gate_runner_preserves_binary_output(tmp_path, for_home):
    from mimir_cultivate.worklink.orchestrator import _run, _runner_for_home

    runner = _runner_for_home(tmp_path, "chainlink") if for_home else _run
    result = runner("printf gate", cwd=tmp_path, text=False, timeout=5)
    assert result.stdout == b"gate"
    assert result.stderr == b""
    assert result.returncode == 0


def test_completed_requires_tests_or_skipped_reason() -> None:
    result = validate_evidence(base_evidence(tests=None))

    assert result.status == "failed"
    assert result.review_ready is False
    assert "tests_missing" in result.reasons


def test_completed_requires_passing_tests() -> None:
    result = validate_evidence(base_evidence(tests=TestResult("pytest", 1, "failed")))

    assert result.status == "failed"
    assert result.review_ready is False
    assert "tests_failed" in result.reasons


def test_completed_requires_observed_diff() -> None:
    result = validate_evidence(base_evidence(diff_observed=False))

    assert result.status == "failed"
    assert result.review_ready is False
    assert "diff_not_observed" in result.reasons


@pytest.mark.asyncio
async def test_observe_evidence_uses_executor_diff_and_test_results(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "test"], cwd=repo, check=True)
    (repo / "a.txt").write_text("old\n")
    subprocess.run(["git", "add", "a.txt"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "seed"], cwd=repo, check=True)
    (repo / "a.txt").write_text("new\n")

    result = await observe_evidence(
        issue=439,
        attempt=1,
        backend="feature_factory",
        branch="issue/439-a1",
        checkout=repo,
        started_at=datetime(2026, 6, 11, 5, tzinfo=UTC),
        base_ref="main",
        backend_status="completed",
        test_command="test -f a.txt",
    )

    assert result.review_ready is True
    assert result.evidence.files_changed == ["a.txt"]
    assert result.evidence.tests is not None
    assert result.evidence.tests.exit_code == 0


@pytest.mark.asyncio
async def test_executor_crash_skips_gate_and_scrubs_bounded_failure_reason(tmp_path: Path) -> None:
    commands: list[Sequence[str] | str] = []

    def runner(
        args: Sequence[str] | str, *, cwd: Path | None = None
    ) -> subprocess.CompletedProcess[str]:
        commands.append(args)
        assert args != "pytest -q"
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    unsafe_reason = "ignored earlier line\nprovider token=top-secret " + ("x" * 1200)
    result = await observe_evidence(
        issue=1063,
        attempt=1,
        backend="opencode",
        branch="issue/1063-a1",
        checkout=tmp_path,
        started_at=datetime(2026, 7, 30, 12, 20, 5, tzinfo=UTC),
        base_ref="main",
        backend_status="failed",
        test_command="pytest -q",
        model="openai/gpt-5.6-sol",
        failure_reason=unsafe_reason,
        skip_test_reason="executor exited nonzero before the test gate",
        runner=runner,
    )

    assert "pytest -q" not in commands
    assert result.status == "failed"
    assert result.evidence.failure_reason is not None
    assert result.reasons == (result.evidence.failure_reason,)
    assert result.evidence.failure_reason.startswith("provider token=[REDACTED] ")
    assert len(result.evidence.failure_reason) == 1000
    assert "top-secret" not in result.evidence.failure_reason
    assert result.evidence.model == "openai/gpt-5.6-sol"
    assert result.evidence.tests == TestResult(
        "pytest -q", skipped_reason="executor exited nonzero before the test gate"
    )


@pytest.mark.asyncio
async def test_observe_evidence_sees_untracked_files(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "test"], cwd=repo, check=True)
    (repo / "seed.txt").write_text("seed\n")
    subprocess.run(["git", "add", "seed.txt"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "seed"], cwd=repo, check=True)
    (repo / "new_module.py").write_text("print('new')\n")

    result = await observe_evidence(
        issue=439,
        attempt=1,
        backend="feature_factory",
        branch="issue/439-a1",
        checkout=repo,
        started_at=datetime(2026, 6, 11, 5, tzinfo=UTC),
        base_ref="main",
        backend_status="completed",
        # The bounded gate PATH need not contain the active Python (e.g. macOS).
        test_command=f"{shlex.quote(sys.executable)} -c 'import sys; sys.exit(0)'",
    )

    assert result.review_ready is True, result.evidence.tests
    assert result.evidence.files_changed == ["new_module.py"]


@pytest.mark.asyncio
async def test_observe_evidence_sees_committed_backend_work(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "test"], cwd=repo, check=True)
    (repo / "seed.txt").write_text("seed\n")
    subprocess.run(["git", "add", "seed.txt"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "seed"], cwd=repo, check=True)
    subprocess.run(["git", "switch", "-q", "-c", "issue/439-a1"], cwd=repo, check=True)
    (repo / "new_test.py").write_text("def test_new():\n    assert True\n")
    subprocess.run(["git", "add", "new_test.py"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "backend work"], cwd=repo, check=True)

    result = await observe_evidence(
        issue=439,
        attempt=1,
        backend="feature_factory",
        branch="issue/439-a1",
        checkout=repo,
        started_at=datetime(2026, 6, 11, 5, tzinfo=UTC),
        base_ref="main",
        backend_status="completed",
        # The bounded gate PATH need not contain the active Python (e.g. macOS).
        test_command=f"{shlex.quote(sys.executable)} -c 'import sys; sys.exit(0)'",
    )

    assert result.review_ready is True
    assert result.evidence.files_changed == ["new_test.py"]


@pytest.mark.asyncio
@pytest.mark.parametrize("timed_out", [False, True])
async def test_enabled_opencode_gate_uses_authorized_compute(monkeypatch, tmp_path: Path, timed_out, request) -> None:
    from mimir_cultivate.worklink.checkout import _mint_checkout_authorization
    from mimir_cultivate.worklink.compute import (
        ComputeResult,
        LaunchHandle,
        WorkSpec,
        _enabled_child_env,
    )

    class Compute:
        name = "local_subprocess"

        def __init__(self) -> None:
            self.specs = []
            self.cleaned = []

        async def _launch_contained(self, spec, argv):
            assert argv == tuple(spec.local_argv)
            self._authorized_checkout.verify(spec.local_checkout)
            _enabled_child_env(spec, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
            self.specs.append(spec)
            return LaunchHandle("local_subprocess", "job")

        async def wait(self, handle, timeout_s):
            return ComputeResult(0, "passed", "", handle=handle, timed_out=timed_out)

        async def cleanup(self, handle):
            self.cleaned.append(handle)

    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "test"], cwd=repo, check=True)
    (repo / "a.txt").write_text("old\n")
    subprocess.run(["git", "add", "a.txt"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "seed"], cwd=repo, check=True)
    (repo / "a.txt").write_text("new\n")
    spec = WorkSpec(
        1,
        1,
        "url",
        "main",
        "branch",
        "prompt",
        None,
        "pytest -q",
        "opencode",
        30,
        env={"OPENCODE_PERMISSION": '{"edit":"allow"}'},
        backend_config={"pass_env": ()},
        local_checkout=repo,
        local_argv=("opencode",),
    )
    compute = Compute()
    compute._authorized_checkout = _mint_checkout_authorization(
        repo, 1, 1, os.open(repo, os.O_RDONLY | os.O_DIRECTORY),
    )
    request.addfinalizer(compute._authorized_checkout.close)
    pytest.importorskip("mimir_cultivate")
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")

    class Publication:
        def run(self, *args, check=False):
            return subprocess.run(
                ["git", "-C", str(repo), *args],
                capture_output=True,
                text=True,
                check=check,
            )

    result = await observe_evidence(
        issue=1,
        attempt=1,
        backend="opencode",
        branch="branch",
        checkout=repo,
        builder_complete=True,
        started_at=datetime.now(UTC),
        base_ref="main",
        backend_status="completed",
        test_command="pytest -q",
        work_spec=spec,
        compute=compute,
        safe_git=Publication(),
    )

    assert result.review_ready is (not timed_out)
    assert result.evidence.tests.timed_out is timed_out
    if timed_out:
        assert result.reasons == ("gate_timed_out",)
    assert compute.specs[0].local_argv == ("/bin/sh", "-c", "pytest -q")
    assert "PYTEST_ADDOPTS" in compute.specs[0].env
    report_option = next(
        option.split("=", 1)[1]
        for option in shlex.split(compute.specs[0].env["PYTEST_ADDOPTS"])
        if option.startswith("--junitxml=")
    )
    assert not Path(report_option).is_absolute()
    assert report_option.startswith(".worklink-gate-")
    basetemp = Path(next(
        option.split("=", 1)[1]
        for option in shlex.split(compute.specs[0].env["PYTEST_ADDOPTS"])
        if option.startswith("--basetemp=")
    ))
    assert basetemp.is_absolute()
    assert basetemp == ev._gate_tmp_directory((repo / report_option).parent)
    assert compute.specs[0].backend_config["pass_env"] == ("PYTEST_ADDOPTS",)
    assert compute.cleaned == [LaunchHandle("local_subprocess", "job")]
    assert result.evidence.tests is not None
    assert result.evidence.tests.report_error == "junit_missing"


@pytest.mark.asyncio
@pytest.mark.parametrize("blocked_phase", ["gate", "export", "cleanup"])
@pytest.mark.parametrize("stop", [False, True, "race"], ids=["deadline", "operator-stop", "stop-at-deadline"])
async def test_gate_diagnostic_deadline_isolation(monkeypatch, tmp_path, blocked_phase, stop, request):
    from types import SimpleNamespace
    from mimir_cultivate.contained_execution import CollectedExecutionResult
    from mimir_cultivate.worklink.checkout import _mint_checkout_authorization
    from mimir_cultivate.worklink import compute as cp

    pytest.importorskip("mimir_cultivate")
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    entered = asyncio.Event()
    release = asyncio.Event()
    specs = {}
    jobs = {}
    cancelled = []
    cleaned = []

    async def cancel_worker(identifier):
        cancelled.append(identifier)
        release.set()
        await jobs[identifier]

    class Compute(cp.LocalSubprocessComputeBackend):
        # Replace only worker launch/IPC. Exercise the real compute.wait timer,
        # shielding, timeout cancellation, terminal collection and cleanup.
        async def _launch_contained(self, spec, argv):
            assert argv == tuple(spec.local_argv)
            self._authorized_checkout.verify(spec.local_checkout)
            return await self.launch(spec)

        async def launch(self, spec):
            phase = "gate" if not specs else "export" if len(specs) == 1 else "cleanup"
            specs[phase] = spec
            stdout_path = None
            if phase == "gate":
                options = shlex.split(spec.env["PYTEST_ADDOPTS"])
                report = tmp_path / next(x.split("=", 1)[1] for x in options if x.startswith("--junitxml="))
                report.write_text(
                    '<testsuite tests="1" failures="1" errors="0" skipped="0">'
                    '<testcase classname="test_sample" name="test_one">'
                    '<failure>underlying failure</failure></testcase></testsuite>'
                )
                basetemp = tmp_path / next(x.split("=", 1)[1] for x in options if x.startswith("--basetemp="))
                basetemp.mkdir()
            elif phase == "export":
                stdout_path = spec.output_root / "export.stdout.log"
                stdout_path.write_text('{"files": [], "reasons": [], "entries": 0}')

            async def worker():
                if phase == blocked_phase:
                    entered.set()
                    await release.wait()
                return CollectedExecutionResult(
                    1 if phase == "gate" or phase == blocked_phase else 0,
                    b"underlying failure" if phase == "gate" else b"", b"",
                    False, False, 0, 0,
                )

            handle = cp.LaunchHandle(self.name, phase)
            job = asyncio.create_task(worker())
            jobs[phase] = job
            self._jobs[phase] = (job, spec, tuple(spec.local_argv))
            self._handles[phase] = handle
            self._worker_clients[phase] = SimpleNamespace(cancel=cancel_worker)
            self._output_files[phase] = (stdout_path, None)
            return handle

        async def cleanup(self, handle):
            await super().cleanup(handle)
            cleaned.append(handle.identifier)

    compute = Compute()
    compute._authorized_checkout = _mint_checkout_authorization(
        tmp_path, 1755, 1, os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY),
    )
    request.addfinalizer(compute._authorized_checkout.close)
    loop = asyncio.get_running_loop()
    call_at = loop.call_at
    deadlines = []
    observation = None

    def record_deadline(when, callback, *args, **kwargs):
        # Python 3.11 wait_for uses call_later (which delegates to call_at);
        # Python 3.12 uses asyncio.timeout and calls call_at directly. Observe
        # the shared absolute-timer boundary without replacing the supervisor.
        remaining = when - loop.time()
        timer = call_at(when, callback, *args, **kwargs)
        if asyncio.current_task() is observation:
            for budget in (60, 5400):
                if abs(remaining - budget) < 0.1:
                    deadlines.append((budget, callback, args, timer))
                    break
        return timer

    monkeypatch.setattr(loop, "call_at", record_deadline)

    def runner(command, **kwargs):
        return subprocess.CompletedProcess(command, 0, "changed.py\n" if "--name-only" in command else "", "")

    observation = asyncio.create_task(observe_evidence(
        issue=1755, attempt=1, backend="opencode", branch="branch",
        builder_complete=True,
        checkout=tmp_path, started_at=datetime.now(UTC), base_ref="main",
        backend_status="completed", test_command="pytest -q", runner=runner,
        work_spec=cp.WorkSpec(1755, 1, "url", "main", "branch", "", None,
                              "pytest -q", "opencode", 5400, local_checkout=tmp_path,
                              output_root=tmp_path / "artifacts"),
        compute=compute,
    ))
    try:
        await asyncio.wait_for(entered.wait(), 5)  # Failure guard, not the test clock.
        delay, callback, args, timer = deadlines[-1]
        assert delay == (5400 if blocked_phase == "gate" else 60)
        assert specs["gate"].timeout_s == 5400
        assert specs[blocked_phase].timeout_s == delay
        assert not release.is_set() and not jobs[blocked_phase].done()
        if stop:
            if stop == "race":
                timer.cancel()
                callback(*args)
            observation.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(observation, 5)
        else:
            # Fire the actual supervisor's timer while our worker is blocked.
            # No sleeping or guessed scheduling latency establishes expiry.
            timer.cancel()
            loop.call_soon(callback, *args)
            result = await asyncio.wait_for(observation, 5)
            tests = result.evidence.tests
            assert tests.exit_code == 1
            assert tests.counts.failed == 1
            assert "underlying failure" in tests.summary
            assert tests.timed_out is (blocked_phase == "gate")
            assert not result.review_ready
            if blocked_phase != "gate":
                assert tests.retention_truncated
                assert tests.retention_error
                # Only the diagnostic deadline fired, far before the gate's
                # budget; the completed gate timer must already be disarmed.
                assert deadlines[0][0] == 5400 and deadlines[0][3].cancelled()
        assert cancelled == [blocked_phase]
        assert blocked_phase in cleaned
        assert not compute._jobs
        assert all(job.done() for job in jobs.values())
    finally:
        release.set()
        if not observation.done():
            observation.cancel()
        await asyncio.gather(observation, *jobs.values(), return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("budget", [30, 5400])
@pytest.mark.parametrize("diagnostic", [False, True])
async def test_compute_gate_budget_selection(tmp_path, budget, diagnostic):
    from unittest.mock import AsyncMock
    from mimir_cultivate.worklink.compute import ComputeResult, WorkSpec
    from mimir_cultivate.worklink.evidence import _run_compute_gate

    spec = WorkSpec(1755, 1, "url", "main", "branch", "", None, "pytest", "opencode", budget)
    compute = AsyncMock()
    compute.wait.return_value = ComputeResult(0, "", "")
    await _run_compute_gate("pytest", checkout=tmp_path, work_spec=spec,
                            compute=compute, diagnostic=diagnostic)
    expected = min(budget, 60) if diagnostic else budget
    gate_spec, argv = compute._launch_contained.call_args.args
    assert gate_spec.timeout_s == expected
    assert argv == ("/bin/sh", "-c", "pytest")
    compute.launch.assert_not_awaited()
    compute.wait.assert_awaited_once_with(compute._launch_contained.return_value, expected)
    assert spec.timeout_s == budget


@pytest.mark.asyncio
async def test_enabled_opencode_evidence_uses_controller_git_without_fd_publication(
    monkeypatch, tmp_path: Path
) -> None:
    pytest.importorskip("mimir_cultivate")
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    calls: list[object] = []

    def runner(args, **_kwargs):
        calls.append(args)
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    result = await observe_evidence(
        issue=1,
        attempt=1,
        backend="opencode",
        branch="branch",
        checkout=tmp_path,
        started_at=datetime.now(UTC),
        base_ref="main",
        backend_status="failed",
        test_command=None,
        runner=runner,
    )

    assert result.review_ready is False
    assert calls
    assert all(call[:3] == ["git", "-C", str(tmp_path)] for call in calls)


@pytest.mark.asyncio
@pytest.mark.parametrize("recovery", ["operator_stop", "restart_cleanup"])
async def test_live_gate_durable_handle_targets_exact_cancellation(
    tmp_path: Path, monkeypatch, recovery: str
) -> None:
    from mimir_cultivate.worklink.compute import ComputeResult, LaunchHandle, WorkSpec
    from mimir_cultivate.worklink.control import stop_worklink
    from mimir_cultivate.worklink.evidence import _run_compute_gate
    from mimir_cultivate.worklink.orchestrator import WorklinkRunner
    from mimir_cultivate.worklink.run_state import WorklinkRunState, load_run_state, save_run_state

    checkout = tmp_path / "checkout"
    checkout.mkdir()
    handle = LaunchHandle(
        "local_subprocess",
        "123e4567-e89b-42d3-a456-426614174099",
        process_start_ticks=909,
        shim_pid=808,
    )
    cancelled = []
    recovery_results = []

    def runner(args, **kwargs):
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    async def cancel(self, observed):
        cancelled.append(observed)

    monkeypatch.setattr(
        "mimir_cultivate.worklink.control.LocalSubprocessComputeBackend.cancel", cancel
    )
    monkeypatch.setattr(
        "mimir_cultivate.worklink.orchestrator.LocalSubprocessComputeBackend.cancel", cancel
    )
    monkeypatch.setattr(
        "mimir_cultivate.worklink.control.process_is_alive", lambda state: True
    )
    monkeypatch.setattr(
        "mimir_cultivate.worklink.control.process_identity_verified", lambda state: True
    )
    monkeypatch.setattr(
        "mimir_cultivate.worklink.orchestrator.process_is_alive", lambda state: True
    )

    class Compute:
        async def _launch_contained(self, spec, argv):
            assert argv == ("/bin/sh", "-c", "pytest -q")
            assert spec.local_checkout == checkout
            return handle

        async def wait(self, observed, timeout_s):
            state = load_run_state(tmp_path, 1410)
            assert state is not None
            assert (
                state.handle_identifier,
                state.shim_pid,
                state.process_start_ticks,
            ) == (handle.identifier, handle.shim_pid, handle.process_start_ticks)
            if recovery == "operator_stop":
                result = await asyncio.to_thread(
                    stop_worklink, tmp_path, 1410, runner=runner
                )
                recovery_results.append(result.stopped)
            else:
                result = await WorklinkRunner(
                    home=tmp_path, repo=tmp_path, runner=runner
                ).reattach(1410)
                recovery_results.append(result.status == "failed")
            return ComputeResult(1, "", "cancelled", handle=observed)

        async def cleanup(self, observed):
            return None

        async def cancel(self, observed):
            cancelled.append(observed)

    def persist(observed):
        save_run_state(
            tmp_path,
            WorklinkRunState(
                issue_id=1410,
                attempt=1,
                backend="opencode",
                compute_name="local_subprocess",
                handle_substrate=observed.substrate,
                handle_identifier=observed.identifier,
                branch="issue/1410-a1",
                base_ref="main",
                local_base="base-sha",
                repo=str(tmp_path),
                repo_url="git@github.com:example/repo.git",
                test_command="pytest -q",
                started_at="2026-08-10T00:00:00+00:00",
                checkout=str(checkout),
                process_start_ticks=observed.process_start_ticks,
                shim_pid=observed.shim_pid,
            ),
        )

    spec = WorkSpec(
        1410,
        1,
        "git@github.com:example/repo.git",
        "main",
        "issue/1410-a1",
        "prompt",
        None,
        "pytest -q",
        "opencode",
        30,
        local_checkout=checkout,
        local_argv=("opencode", "run"),
    )
    await _run_compute_gate(
        "pytest -q",
        checkout=checkout,
        work_spec=spec,
        compute=Compute(),
        on_launch=persist,
    )

    assert recovery_results == [True]
    assert cancelled == [handle]
    assert load_run_state(tmp_path, 1410) is None
    assert checkout.is_dir()


def test_gate_report_directory_is_writable_by_the_gate_identity(tmp_path):
    """The worker path must not hand the gate a controller-only directory.

    Regression for the defect where `tempfile.TemporaryDirectory` produced 0700
    owned by the controller, so pytest raised PermissionError from
    pytest_sessionfinish while writing --junitxml -- after every test had passed.
    The gate then exited 1 on a green run and reported no structured counts.
    """
    from mimir_cultivate.worklink.evidence import _gate_report_directory

    checkout = tmp_path / "checkout"
    checkout.mkdir()

    # Controller path keeps the private temp directory.
    with _gate_report_directory(checkout, False) as controller_dir:
        assert controller_dir.is_dir()
        assert checkout not in controller_dir.parents

    # Worker path places the report inside the checkout, whose setgid group the
    # worker shares, and makes it group-usable rather than owner-only.
    with _gate_report_directory(checkout, True) as worker_dir:
        assert worker_dir.is_dir()
        assert checkout in worker_dir.parents
        assert worker_dir.stat().st_mode & 0o070 == 0o070, (
            "gate report directory must be group-accessible; the worker reaches it "
            "by group, not by ownership"
        )
    assert not worker_dir.exists(), "report directory must be cleaned up"
