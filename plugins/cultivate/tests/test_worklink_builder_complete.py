"""Explicit completion and gate-mode-specific test-evidence regressions."""

from __future__ import annotations

from dataclasses import FrozenInstanceError, replace
import json
from pathlib import Path
import subprocess

import pytest

from mimir_cultivate.worklink import completion, evidence, orchestrator
from mimir_cultivate.worklink.backends.base import SessionOutcome, WorkOrder
from mimir_cultivate.worklink.backends.opencode import OpenCodeBackend
from mimir_cultivate.worklink.compute import (
    ComputeResult, PRRemediationCI, PRRemediationOrder, PRRemediationReview,
)
from mimir_cultivate.worklink.evidence import EvidenceValidation, TestResult, WorklinkEvidence, validate_evidence
from test_ci_live_guards import mutate
from test_worklink_ci_gate import test_ci_publication_scenarios as run_publication


SIGNAL = 'WORKLINK_COMPLETE: {"complete": true, "acceptance_criteria": ["implementation", "focused tests"], "pending_work": []}'
CAP_SIGNAL = (
    'WORKLINK_COMPLETE: {"complete": false, "acceptance_criteria": ["finished fix"], '
    '"pending_work": [], "pending_capped_step_ids": ["1", "2"]}'
)
PENDING = "Baseline committed; base binary still compiling; implementation remains unstarted."


def test_pr_remediation_order_is_immutable_and_bounded_to_exact_evidence():
    head, base = "a" * 40, "b" * 40
    reviews = [PRRemediationReview("review", 51, "Needs a fix.")]
    suite_ids = ["focused"]
    log = PRRemediationCI("acme/widget", head, 2, 3, 4, "available", "failure", "x" * 65536)
    order = PRRemediationOrder(
        "id", "Acme/Widget", 19, "author", "fork/widget", "refs/heads/fix", head,
        "acme/widget", "refs/heads/main", base, "trusted_assignment", "Fix failure.",
        reviews=reviews, ci=(log,), suite_ids=suite_ids,
    )
    reviews.clear()
    suite_ids.append("injected")
    assert order.kind == "pr_remediation" and order.repo_slug == "acme/widget"
    assert len(order.reviews) == 1 and order.suite_ids == ("focused",)
    with pytest.raises(FrozenInstanceError):
        order.reviews[0].excerpt = "replacement"
    with pytest.raises(ValueError, match="oversized"):
        replace(order, requested_changes="é" * 4097)
    with pytest.raises(ValueError, match="oversized"):
        replace(order.reviews[0], excerpt="é" * 2049)
    with pytest.raises(ValueError, match="oversized"):
        replace(log, log_text="x" * 65537)
    with pytest.raises(ValueError, match="cannot carry text"):
        replace(log, availability="reference_only")
    with pytest.raises(ValueError, match="uniquely bind"):
        replace(order, ci=(replace(log, head_oid=base),))
    with pytest.raises(ValueError, match="uniquely bind"):
        replace(order, ci=(replace(log, repo_slug="elsewhere/widget"),))
    with pytest.raises(ValueError, match="suite ID"):
        replace(order, suite_ids=("pytest; sh something",))


def completed_evidence(**changes):
    return replace(WorklinkEvidence(
        issue=2371, attempt=1, backend="opencode", branch="issue/2371-a1", checkout="checkout",
        started_at="start", finished_at="finish", files_changed=["fix.py"],
        diff_stat="1 file", commands=[], tests=TestResult("focused tests", exit_code=0),
        pr_url=None, status="completed", gate_mode="ci", builder_complete=True,
        acceptance_criteria=("implementation", "focused tests"),
    ), **changes)


@pytest.mark.parametrize("output", [
    "", PENDING, SIGNAL + "\n" + PENDING, "Echoed example:\n" + SIGNAL + "\nStill queued",
    "WORKLINK_COMPLETE: invalid", 'WORKLINK_COMPLETE: []',
    SIGNAL.replace('"complete": true', '"complete": false'),
    SIGNAL.replace('"complete": true', '"complete": 1'),
    SIGNAL.replace('["implementation", "focused tests"]', '[]'),
    SIGNAL.replace('["implementation", "focused tests"]', '[""]'),
    SIGNAL.replace('"pending_work": []', '"pending_work": ["queued build"]'),
    SIGNAL.replace(', "pending_work": []', ''),
])
def test_builder_complete_requires_terminal_valid_signal(output):
    assert not completion.builder_completion(output).complete


def test_builder_complete_records_claimed_criteria():
    result = completion.builder_completion("Finished implementation and tests.\n" + SIGNAL + "\n")
    assert result.complete
    assert result.acceptance_criteria == ("implementation", "focused tests")


@pytest.mark.parametrize("output", [
    CAP_SIGNAL.replace(', "pending_capped_step_ids": ["1", "2"]', ""),
    CAP_SIGNAL.replace('["1", "2"]', '"1"'),
    CAP_SIGNAL.replace('["1", "2"]', '[]'),
    CAP_SIGNAL.replace('["1", "2"]', '["1", 2]'),
    CAP_SIGNAL.replace('["1", "2"]', '["01"]'),
    CAP_SIGNAL.replace('["1", "2"]', '["1", "1"]'),
    CAP_SIGNAL.replace('["1", "2"]', json.dumps([str(i) for i in range(1, 34)])),
    CAP_SIGNAL.replace('"complete": false', '"complete": 0'),
    CAP_SIGNAL.replace('["finished fix"]', '[]'),
    CAP_SIGNAL.replace('"pending_work": []', '"pending_work": ["finish editing"]'),
    CAP_SIGNAL.replace('"pending_work": []', '"pending_work": ["finish editing"], "pending_work": []'),
    CAP_SIGNAL.replace('"pending_work": []', '"pending_work": [], "other_pending_work": ["finish editing"]'),
    CAP_SIGNAL + "\nStill working",
])
def test_builder_completion_refuses_invalid_cap_only_signal(output):
    result = completion.builder_completion(output)
    assert not result.complete and not result.pending_capped_step_ids


@pytest.mark.asyncio
@pytest.mark.parametrize(("output", "complete", "caps"), [
    (PENDING, False, ()), (SIGNAL, True, ()), (CAP_SIGNAL, False, ("1", "2")),
])
async def test_opencode_builder_complete_not_inferred_from_session_exit(tmp_path, output, complete, caps):
    order = WorkOrder(2371, tmp_path, "build", None, 30, transcript_root=tmp_path)
    result = await OpenCodeBackend().interpret(order, ComputeResult(
        0, output, "", session_outcome=SessionOutcome("ses_builder", "succeeded", stdout=output),
    ))
    assert result.backend_status == "success"  # Transport success is not completion.
    assert result.builder_complete is complete
    assert bool(result.incomplete_reason) is not complete
    assert result.pending_capped_step_ids == caps
    if not complete:
        assert not result.acceptance_criteria


@pytest.mark.asyncio
@pytest.mark.parametrize(("output", "complete"), [(PENDING, False), (SIGNAL, True)])
async def test_claude_builder_complete_reads_validated_final_result(tmp_path, output, complete):
    from mimir_cultivate.worklink.backends.claude_code import ClaudeCodeBackend

    order = WorkOrder(2371, tmp_path, "build", None, 30, transcript_root=tmp_path)
    result = await ClaudeCodeBackend().interpret(order, ComputeResult(0, json.dumps({
        "type": "result", "subtype": "success", "is_error": False, "result": output,
    }), ""))
    assert result.backend_status == "success"
    assert result.builder_complete is complete


def test_builder_prompt_defines_completion_contract():
    prompt = orchestrator.render_work_order(
        orchestrator.IssueContext(2371, "Fix", "Description", set()),
        template_path=Path(orchestrator.__file__).parents[1] / "prompt_templates/worklink-order.md",
        backend_name="opencode", test_command="", gate_mode="ci",
    )
    assert 'WORKLINK_COMPLETE: {"complete": true, "acceptance_criteria":' in prompt
    assert "all queued/running jobs" in prompt
    assert "Worklink-Tests: none" in prompt


def test_incomplete_draft_body_explains_builder_exit(tmp_path, monkeypatch):
    calls = []

    def runner(command):
        calls.append(command)
        return subprocess.CompletedProcess(command, 0, "https://github.com/acme/widget/pull/1\n", "")

    monkeypatch.setattr(orchestrator, "_repo_slug", lambda *a, **kw: "acme/widget")
    candidate = completed_evidence(
        builder_complete=False, failure_reason="incomplete: builder ended while base binary was queued",
    )
    orchestrator._open_pr(
        tmp_path, orchestrator.IssueContext(2371, "Fix", "", set()), candidate.branch,
        candidate, base="main", runner=runner, draft=True,
    )
    assert "--draft" in calls[0]
    assert "Not review-ready: incomplete: builder ended while base binary was queued" in calls[0][-1]


@pytest.mark.parametrize("changes", [
    {"builder_complete": False},
    {"tests": None, "executor_tests": TestResult("pytest", exit_code=0, observed=False)},
    {"tests": None, "executor_tests": TestResult("pytest", exit_code=1)},
    {"tests": None, "executor_tests": TestResult("pytest", exit_code=0, report_error="junit_missing")},
])
def test_ci_cannot_override_incomplete_builder_or_recorded_test_failure(changes):
    assert not validate_evidence(completed_evidence(**changes)).review_ready


def test_ci_accepts_completed_builder_with_or_without_test_evidence():
    assert validate_evidence(completed_evidence()).review_ready
    assert validate_evidence(completed_evidence(tests=None, executor_tests=None)).review_ready
    assert not validate_evidence(completed_evidence(
        tests=None, executor_tests=None, builder_complete=False,
    )).review_ready
    assert validate_evidence(completed_evidence(
        tests=None, executor_tests=TestResult("pytest", exit_code=0),
    )).review_ready
    assert validate_evidence(completed_evidence(tests=None, tests_not_required=True)).review_ready


@pytest.mark.parametrize(("guard", "changes"), [
    ('validation.evidence.gate_mode == "ci"', {"gate_mode": "local"}),
    ('validation.status == "failed"', {"status": "blocked"}),
    ('bool(validation.evidence.files_changed)', {"files_changed": []}),
    ('validation.evidence.diff_observed', {"diff_observed": False}),
    ('bool(validation.reasons)', {"reasons": ()}),
    ('set(validation.reasons) <= {"builder_incomplete", "tests_missing"}',
     {"reasons": ("gate_changed_builder_content",)}),
])
@pytest.mark.parametrize("mutant", [False, True])
def test_draft_publication_preserves_integrity_guards(monkeypatch, guard, changes, mutant):
    changes = dict(changes)
    reasons = changes.pop("reasons", ("builder_incomplete",))
    candidate = completed_evidence(status="failed", builder_complete=False)
    candidate = replace(candidate, **changes)
    validation = EvidenceValidation(candidate.status, False, reasons, candidate)

    def refused():
        assert not orchestrator._can_publish_leaf(validation)

    if mutant:
        mutate(monkeypatch, orchestrator, "_can_publish_leaf", guard, "True")
        with pytest.raises(AssertionError):
            refused()
    else:
        refused()


def test_ci_rejects_incomplete_executor_report_mutation(monkeypatch):
    candidate = completed_evidence(
        tests=None, executor_tests=TestResult("pytest", exit_code=0, report_error="junit_missing"),
    )
    assert not evidence.validate_evidence(candidate).review_ready
    mutate(monkeypatch, evidence, "validate_evidence",
           'and (evidence.gate_mode != "ci" or tests.report_error is None)', '')
    with pytest.raises(AssertionError):
        assert not evidence.validate_evidence(candidate).review_ready


@pytest.mark.parametrize(("old", "new", "output"), [
    ('value.get("complete") is True', 'True', SIGNAL.replace('"complete": true', '"complete": false')),
    ('or pending != []', '', SIGNAL.replace('"pending_work": []', '"pending_work": ["queued build"]')),
    ('or not criteria', '', SIGNAL.replace('["implementation", "focused tests"]', '[]')),
    ('last_nonempty_line(output)', 'output.splitlines()[0]', SIGNAL + "\nStill queued"),
])
def test_completion_contract_mutations_fail_closed(monkeypatch, old, new, output):
    mutate(monkeypatch, completion, "builder_completion", old, new)
    with pytest.raises(AssertionError):
        test_builder_complete_requires_terminal_valid_signal(output)


@pytest.mark.asyncio
async def test_removing_completion_check_fails_pending_builder_regression(tmp_path, monkeypatch):
    mutate(monkeypatch, evidence, "validate_evidence",
           'evidence.builder_complete is not True', 'False')
    # The publication fixture resolves validate_evidence through this module global.
    monkeypatch.setattr("test_worklink_ci_gate.validate_evidence", evidence.validate_evidence)
    monkeypatch.setattr(orchestrator, "validate_evidence", evidence.validate_evidence)
    with pytest.raises(AssertionError):
        await run_publication(tmp_path, monkeypatch, "builder_incomplete")


@pytest.mark.parametrize("backend", ["opencode", "claude_code"])
def test_non_ci_completed_builder_still_requires_test_evidence(backend):
    result = validate_evidence(completed_evidence(
        backend=backend, gate_mode="local", tests=None, executor_tests=None,
    ))
    assert result.status == "failed"
    assert not result.review_ready
    assert "tests_missing" in result.reasons


def test_legacy_evidence_without_completion_fails_closed():
    from mimir_cultivate.worklink.ci_recovery import _evidence
    from mimir_cultivate.worklink.orchestrator import _evidence_json

    data = _evidence_json(completed_evidence())
    data.pop("builder_complete")
    assert not validate_evidence(_evidence(data)).review_ready
