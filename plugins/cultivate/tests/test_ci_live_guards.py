"""Liveness/refusal tests and in-memory executable CI guard mutants."""

from __future__ import annotations

import importlib.util
import inspect
import json
from pathlib import Path
import textwrap

import pytest

from mimir_cultivate.worklink import ci_gate
from test_worklink_ci_gate import A, B, PR, Forge, api_page, check


@pytest.fixture(autouse=True)
def owned_ci_logs(monkeypatch):
    monkeypatch.setattr(ci_gate, "capture_job_log", lambda *a, **kw: (b"fixture failure log", ""))


def mutate(monkeypatch, module, name, old, new):
    from types import FunctionType
    original = getattr(module, name)
    source = textwrap.dedent(inspect.getsource(original))
    assert old in source
    namespace = dict(original.__globals__)
    exec(compile(source.replace(old, new, 1), "<ci-guard-mutant>", "exec"), namespace)
    compiled = namespace[name]
    mutant = FunctionType(compiled.__code__, original.__globals__, name, compiled.__defaults__)
    mutant.__kwdefaults__ = compiled.__kwdefaults__
    monkeypatch.setattr(module, name, mutant)


@pytest.mark.asyncio
async def test_job_state_advances_then_next_poll_succeeds():
    forge = Forge({A: [check("cancelled"), check("success")]})
    original = forge.__call__
    def run(args, **kwargs):
        result = original(args, **kwargs)
        if args[-1] == "repos/acme/widget/actions/jobs/34":
            data = json.loads(result.stdout)
            data["conclusion"] = "success"
            result.stdout = json.dumps(data)
        return result
    result = await ci_gate.wait_for_ci(run, "acme/widget", PR, A,
        timeout_s=1, poll_s=0, stopped=lambda: False)
    assert result.outcome == "green"
    assert forge.current[A] >= 2


@pytest.mark.asyncio
async def test_job_snapshot_binding_mutant_loses_liveness(monkeypatch):
    mutate(monkeypatch, ci_gate, "_actions_job_evidence",
        'raise _CIStateChanged("CI job changed', 'raise RuntimeError("CI job changed')
    with pytest.raises(AssertionError):
        await test_job_state_advances_then_next_poll_succeeds()


@pytest.mark.asyncio
async def test_changing_pagination_recovers_next_poll():
    forge = Forge({A: [check("success")]})
    reads = []
    def run(args, **kwargs):
        if "/check-runs?" in args[-1]:
            if args[-1].endswith("&page=2"):
                return api_page(args, {"total_count": 2, "check_runs": [check("success")]})
            reads.append(True)
            if len(reads) == 1:
                return api_page(args, {"total_count": 1, "check_runs": [check("success")]}, next_page=True)
        return forge(args, **kwargs)
    result = await ci_gate.wait_for_ci(run, "acme/widget", PR, A,
        timeout_s=1, poll_s=0, stopped=lambda: False)
    assert result.outcome == "green" and len(reads) == 2


@pytest.mark.asyncio
async def test_pagination_snapshot_mutant(monkeypatch):
    mutate(monkeypatch, ci_gate, "_snapshot",
        'raise _CIStateChanged("CI check count changed', 'raise RuntimeError("CI check count changed')
    with pytest.raises(AssertionError):
        await test_changing_pagination_recovers_next_poll()


@pytest.mark.asyncio
async def test_ready_refuses_new_red_then_ordinary_retry_succeeds():
    forge = Forge({A: [check("failure")]})
    with pytest.raises(ci_gate._CIStateChanged, match="next CI poll"):
        await ci_gate.ready_pr(forge, PR, A)
    assert forge.ready_calls == 0
    forge.heads[A] = [check("success")]
    await ci_gate.ready_pr(forge, PR, A)
    assert forge.ready_calls == 1


@pytest.mark.asyncio
async def test_ready_live_verification_mutant(monkeypatch):
    mutate(monkeypatch, ci_gate, "ready_pr",
        'if live_ci.outcome != "green":', "if False:")
    with pytest.raises((AssertionError, pytest.fail.Exception)):
        await test_ready_refuses_new_red_then_ordinary_retry_succeeds()


@pytest.mark.asyncio
async def test_rerun_live_terminal_refusal_and_retry():
    forge = Forge({A: [check("success")]})
    assert not await ci_gate.rerun_infrastructure(forge, "acme/widget", PR, A, (34,))
    assert forge.reruns == 0
    forge.heads[A] = [check("failure")]
    assert await ci_gate.rerun_infrastructure(forge, "acme/widget", PR, A, (34,))
    assert forge.reruns == 1


@pytest.mark.asyncio
async def test_rerun_live_terminal_mutant(monkeypatch):
    mutate(monkeypatch, ci_gate, "rerun_infrastructure",
        'if job.get("conclusion") not in {"failure", "timed_out", "startup_failure", "cancelled"}:',
        "if False:")
    with pytest.raises(AssertionError):
        await test_rerun_live_terminal_refusal_and_retry()


@pytest.mark.asyncio
async def test_rerun_repository_binding_refuses_other_pr():
    forge = Forge({A: [check("failure")]})
    assert not await ci_gate.rerun_infrastructure(
        forge, "acme/widget", PR.replace("acme/widget", "other/repo"), A, (34,))
    assert forge.reruns == 0


@pytest.mark.asyncio
async def test_rerun_repository_binding_mutant(monkeypatch):
    mutate(monkeypatch, ci_gate, "rerun_infrastructure",
        "match is None or match[1].casefold() != repo.casefold()", "match is None")
    with pytest.raises(AssertionError):
        await test_rerun_repository_binding_refuses_other_pr()


def poller_module():
    path = Path(__file__).parents[1] / "mimir_cultivate/defaults/skills/github-ci-watch/scripts/poller.py"
    spec = importlib.util.spec_from_file_location("ci_live_poller_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("live_state", ["success", "pending", "failure"])
def test_ci_watch_live_run_before_emission(monkeypatch, live_state):
    poller = poller_module()
    observed = {"databaseId": 11, "headSha": A, "status": "completed", "conclusion": "failure",
        "event": "push", "createdAt": poller.datetime.now(poller.timezone.utc).isoformat()}
    live = {"id": 11, "head_sha": A, "repository": {"full_name": "acme/widget"},
        "status": "in_progress" if live_state == "pending" else "completed",
        "conclusion": None if live_state == "pending" else live_state}
    def gh(*args):
        return [observed] if args[:2] == ("run", "list") else dict(live)
    emitted = []
    monkeypatch.setattr(poller, "_gh", gh)
    monkeypatch.setattr(poller, "_failure_logs", lambda *a: "")
    monkeypatch.setattr(poller, "_emit", emitted.append)
    seen = {"acme/widget": {"watermark": 10, "alerted": set()}}
    poller._check_repo("acme/widget", seen)
    assert len(emitted) == (1 if live_state == "failure" else 0)
    if live_state == "pending":
        assert seen["acme/widget"]["watermark"] == 10
        live.update(status="completed", conclusion="failure")
        poller._check_repo("acme/widget", seen)
        assert len(emitted) == 1


def test_ci_watch_snapshot_mutant(monkeypatch):
    poller = poller_module()
    monkeypatch.setattr(poller, "_live_run", lambda repo, run: run)
    monkeypatch.setattr(__import__(__name__), "poller_module", lambda: poller)
    with pytest.raises(AssertionError):
        test_ci_watch_live_run_before_emission(monkeypatch, "success")


@pytest.mark.parametrize("advance", ["success", "pending"])
def test_ci_watch_rechecks_after_log_enrichment(monkeypatch, advance):
    poller = poller_module()
    observed = {"databaseId": 11, "headSha": A, "status": "completed", "conclusion": "failure",
        "event": "push", "createdAt": poller.datetime.now(poller.timezone.utc).isoformat()}
    live = {"id": 11, "head_sha": A, "repository": {"full_name": "acme/widget"},
        "status": "completed", "conclusion": "failure"}
    monkeypatch.setattr(poller, "_gh", lambda *args: [observed] if args[:2] == ("run", "list") else dict(live))
    emitted = []
    def logs(*args):
        live.update(status="in_progress" if advance == "pending" else "completed",
            conclusion=None if advance == "pending" else "success")
        return "old failure log"
    monkeypatch.setattr(poller, "_failure_logs", logs)
    monkeypatch.setattr(poller, "_emit", emitted.append)
    seen = {"acme/widget": {"watermark": 10, "alerted": set()}}
    poller._check_repo("acme/widget", seen)
    assert not emitted
    if advance == "pending":
        assert seen["acme/widget"]["watermark"] == 10
        live.update(status="completed", conclusion="failure")
        monkeypatch.setattr(poller, "_failure_logs", lambda *a: "")
        poller._check_repo("acme/widget", seen)
        assert len(emitted) == 1


def test_ci_watch_effect_verification_mutant(monkeypatch):
    poller = poller_module()
    mutate(monkeypatch, poller, "_check_repo", "final = _live_run(repo, run)", "final = run")
    monkeypatch.setattr(__import__(__name__), "poller_module", lambda: poller)
    with pytest.raises(AssertionError):
        test_ci_watch_rechecks_after_log_enrichment(monkeypatch, "success")


@pytest.mark.parametrize("field,value", [("id", 12), ("head_sha", B), ("repository", {"full_name": "other/repo"})])
def test_ci_watch_exact_identity(monkeypatch, field, value):
    poller = poller_module()
    live = {"id": 11, "head_sha": A, "repository": {"full_name": "acme/widget"},
        "status": "completed", "conclusion": "failure", field: value}
    monkeypatch.setattr(poller, "_gh", lambda *a: live)
    assert poller._live_run("acme/widget", {"databaseId": 11, "headSha": A}) is None


@pytest.mark.parametrize("conclusion", ["cancelled", "startup_failure", "action_required"])
def test_attention_without_code_failure_never_enters_repair(conclusion):
    result = ci_gate._snapshot(Forge({A: [check(conclusion)]}), "acme/widget", PR, A)
    assert result.outcome == "infrastructure"
    if conclusion == "action_required":
        assert "operator action required" in result.reason
