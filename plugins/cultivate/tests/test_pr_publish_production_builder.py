"""Exercise the daemon builder wired into the production PR remediation drain."""

from __future__ import annotations

import subprocess

import pytest

from mimir_cultivate import server
from mimir_cultivate.worklink import compute, pr_publish
from mimir_cultivate.worklink.backends.base import LaunchHandle, SessionOutcome, WorkOrder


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
    return compute.PreparedPRRemediation(work_order=order, spec=spec, suites=())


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

    def wire_builder(*wait_outcomes):
        outcomes = iter(wait_outcomes)
        # Record the backends used for builds; the registry also creates an unused one.
        builds = []

        class RecordingDaemonCompute:
            def __init__(self, *, report_home=None):
                self.handle = LaunchHandle("opencode_daemon", "builder")
                self.calls = []

            async def launch(self, spec):
                builds.append(self)
                self.calls.append(("launch", spec))
                return self.handle

            async def wait(self, handle, timeout_s):
                self.calls.append(("wait", handle, timeout_s))
                outcome = next(outcomes)
                if isinstance(outcome, Exception):
                    raise outcome
                return outcome

            async def cleanup(self, handle):
                self.calls.append(("cleanup", handle))

        monkeypatch.setattr(compute, "OpenCodeDaemonComputeBackend", RecordingDaemonCompute)
        runtime, _, _, _ = pr_publish.production_runtime(tmp_path / "home", repo)
        return runtime.builder, builds

    return wire_builder


@pytest.mark.asyncio
async def test_production_builder_interprets_completion_with_fresh_compute(production_builder, prepared):
    signal = 'WORKLINK_COMPLETE: {"complete": true, "acceptance_criteria": ["repair"], "pending_work": []}'
    # Both sessions succeeded; only one reported builder completion.
    builder, builds = production_builder(
        compute.ComputeResult(
            0, signal, "", session_outcome=SessionOutcome("ses_complete", "succeeded", stdout=signal),
        ),
        compute.ComputeResult(0, "", "", session_outcome=SessionOutcome("ses_incomplete", "succeeded")),
    )

    assert await builder(prepared) is True
    assert await builder(prepared) is False

    first, second = builds
    assert first is not second
    for build in (first, second):
        assert build.calls == [
            ("launch", prepared.spec),
            ("wait", build.handle, prepared.spec.timeout_s),
            ("cleanup", build.handle),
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
        ("cleanup", build.handle),
    ]
