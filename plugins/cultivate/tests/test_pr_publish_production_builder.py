"""Exercise the daemon builder wired into the production PR remediation drain."""

from __future__ import annotations

import asyncio
import subprocess
from dataclasses import replace

import pytest

from mimir_cultivate import server
from mimir_cultivate.worklink import compute, pr_publish
from mimir_cultivate.worklink.backends.base import LaunchHandle, SessionOutcome, WorkOrder
from mimir_cultivate.worklink.lease_wait import BuilderDeadlineExceeded, BuilderTimeout
from mimir_cultivate.worklink.session_diagnostics import SessionOperationError
from mimir_cultivate.worklink.worker_client import WorkerClient


_COMPLETE = 'WORKLINK_COMPLETE: {"complete": true, "acceptance_criteria": ["repair"], "pending_work": []}'


@pytest.fixture
def prepared(tmp_path):
    checkout = tmp_path / "checkout"
    spec = compute.WorkSpec(
        issue_id=7,
        attempt=1,
        repo_url="https://github.com/owner/repo.git",
        base_ref="main",
        branch="repair",
        prompt="Repair the PR",
        rules=None,
        test_command="pytest",
        backend="opencode",
        timeout_s=30,
        local_checkout=checkout,
    )
    order = WorkOrder(
        spec.issue_id, checkout, spec.prompt, spec.rules, spec.timeout_s,
        transcript_root=tmp_path / "transcripts",
    )
    return compute.PreparedPRRemediation(work_order=order, spec=spec, suites=(), prior_lease_credit_s=25)


@pytest.fixture
def production_builder(tmp_path, monkeypatch, prepared):
    repo = prepared.work_order.checkout
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "config", "remote.origin.url", prepared.spec.repo_url],
        check=True,
    )
    monkeypatch.setenv("GITHUB_TOKEN", "test-token")
    monkeypatch.setattr(
        server, "controller_identity_now", lambda: {"mode": "source", "source_commit": "a" * 40},
    )

    def wire_builder(*wait_outcomes, release_outcomes=()):
        outcomes = iter(wait_outcomes)
        releases = iter(release_outcomes)
        # Record the backends used for builds; the registry also creates an unused one.
        builds = []

        class RecordingDaemonCompute(compute.OpenCodeDaemonComputeBackend):
            def __init__(self, *, report_home=None, pr_remediation_continuation=False, prior_lease_credit_s=0.0):
                super().__init__(report_home=report_home, pr_remediation_continuation=pr_remediation_continuation,
                                 prior_lease_credit_s=prior_lease_credit_s)
                self.handle = LaunchHandle("opencode_daemon", "ses_builder", opencode_session_id="ses_builder",
                                           launch_generation="daemon-generation")
                self.calls = []

            async def launch(self, spec):
                builds.append(self)
                self.calls.append(("launch", spec))
                assert self._prior_lease_credit_s == prepared.prior_lease_credit_s
                return self.handle

            async def wait(self, handle, timeout_s):
                self.calls.append(("wait", handle, timeout_s))
                outcome = next(outcomes)
                if isinstance(outcome, Exception):
                    raise outcome
                return outcome

        async def release(client, operation, payload):
            # Stub just the RPC; the builder still runs real cleanup and parses its diagnostic.
            build = builds[-1]
            assert client is build._client
            assert operation == "session_release"
            build.calls.append((operation, payload["opencode_session_id"]))
            outcome = next(releases, {"released": True})
            if isinstance(outcome, Exception):
                raise outcome
            return outcome

        monkeypatch.setattr(WorkerClient, "_session_rpc", release)
        monkeypatch.setattr(compute, "OpenCodeDaemonComputeBackend", RecordingDaemonCompute)
        runtime, _, _, _ = pr_publish.production_runtime(tmp_path / "home", repo)
        return runtime.builder, builds

    return wire_builder


@pytest.mark.asyncio
async def test_production_builder_returns_observed_result_with_fresh_compute(production_builder, prepared):
    complete = compute.ComputeResult(
        0, _COMPLETE, "", session_outcome=SessionOutcome("ses_complete", "succeeded", stdout=_COMPLETE),
        run_duration_s=35, lease_wait_s=25, lease_extension_s=25,
    )
    incomplete = compute.ComputeResult(0, "", "", session_outcome=SessionOutcome("ses_incomplete", "succeeded"))
    builder, builds = production_builder(complete, incomplete)

    assert await builder(prepared) == complete
    result = await builder(replace(prepared, continuation=True))
    assert result.session_outcome == incomplete.session_outcome
    assert result.stdout == "" and result.run_duration_s > 0

    first, second = builds
    assert first is not second
    assert not first._pr_remediation_continuation and second._pr_remediation_continuation
    for build in (first, second):
        assert build.calls == [
            ("launch", prepared.spec),
            ("wait", build.handle, prepared.spec.timeout_s),
            ("session_release", build.handle.identifier),
        ]


@pytest.mark.asyncio
async def test_production_builder_cleans_up_when_wait_raises(production_builder, prepared):
    wait_error = RuntimeError("daemon wait failed")
    builder, builds = production_builder(wait_error)

    with pytest.raises(RuntimeError) as raised:
        await builder(prepared)

    assert raised.value is wait_error
    (build,) = builds
    assert build.calls == [
        ("launch", prepared.spec),
        ("wait", build.handle, prepared.spec.timeout_s),
        ("session_release", build.handle.identifier),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(("cancels", "fails"), [(1, False), (3, False), (3, True)])
async def test_production_builder_finishes_release_on_cancellation(
    production_builder, prepared, monkeypatch, cancels, fails,
):
    builder, builds = production_builder(compute.ComputeResult(
        0, "", "", session_outcome=SessionOutcome("ses_incomplete", "succeeded"),
    ))
    released = []

    async def release(client, operation, payload):
        assert operation == "session_release"
        for _ in range(cancels):
            task.cancel()
            await asyncio.sleep(0)
        released.append(payload["opencode_session_id"])
        if fails:
            raise RuntimeError("session release unverified")
        return {"released": True}

    monkeypatch.setattr(WorkerClient, "_session_rpc", release)
    task = asyncio.create_task(builder(prepared))
    with pytest.raises(asyncio.CancelledError) as raised:
        await task
    [build] = builds
    assert released == [build.handle.identifier]
    assert raised.value.handle == build.handle
    assert raised.value.quiescent is not fails


@pytest.mark.asyncio
async def test_production_builder_releases_session_when_cancelled_during_admission(
    production_builder, prepared, monkeypatch,
):
    builder, builds = production_builder()

    async def launch(compute_backend, spec):
        assert spec == prepared.spec
        builds.append(compute_backend)
        task.cancel()
        await asyncio.sleep(0)
        task.cancel()
        return compute_backend.handle

    monkeypatch.setattr(compute.OpenCodeDaemonComputeBackend, "launch", launch)
    task = asyncio.create_task(builder(prepared))
    with pytest.raises(asyncio.CancelledError) as raised:
        await task
    [build] = builds
    assert build.calls == [("session_release", build.handle.identifier)]
    assert raised.value.handle == build.handle
    assert raised.value.quiescent


@pytest.mark.asyncio
@pytest.mark.parametrize("wait_error", [False, True])
async def test_production_builder_preserves_continuation_deadline_during_release(
    production_builder, prepared, wait_error,
):
    timeout = BuilderTimeout("base_budget", 30, 0, 0)
    if wait_error:
        timed_out = compute.ComputeCleanupError(LaunchHandle("opencode_daemon", "ses_builder"))
        timed_out.builder_timeout = timeout
        builder, builds = production_builder(timed_out)
    else:
        result = compute.ComputeResult(124, "", "", timed_out=True, builder_timeout=timeout)
        builder, builds = production_builder(result, release_outcomes=(RuntimeError("release unavailable"),))

    with pytest.raises(BuilderDeadlineExceeded) as raised:
        await builder(replace(prepared, continuation=True))
    [build] = builds
    assert raised.value.timeout == timeout
    assert raised.value.quiescent is wait_error
    assert raised.value.handle == (None if wait_error else build.handle)
    assert build.calls[-1] == ("session_release", build.handle.identifier)


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["timeout_once", "timeout_twice", "unexpected_cleanup_error"])
async def test_production_builder_handles_session_release_failure(production_builder, prepared, fault):
    timeout = SessionOperationError("session_release", "TimeoutExpired", "executor helper timed out")
    releases = {
        "timeout_once": ({"session_failure": timeout.evidence()}, {"released": True}),
        "timeout_twice": ({"session_failure": timeout.evidence()},) * 2,
        "unexpected_cleanup_error": (TypeError("unexpected release failure"),),
    }
    builder, builds = production_builder(
        compute.ComputeResult(
            0, _COMPLETE, "", session_outcome=SessionOutcome("ses_builder", "succeeded", stdout=_COMPLETE),
        ),
        release_outcomes=releases[fault],
    )

    if fault == "timeout_once":
        assert (await builder(prepared)).stdout == _COMPLETE
    else:
        with pytest.raises(compute.ComputeCleanupError) as raised:
            await builder(prepared)
        assert raised.value.handle == builds[0].handle
    [build] = builds
    assert build.calls[2:] == [("session_release", build.handle.identifier)] * len(releases[fault])
