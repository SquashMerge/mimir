"""Validate the PR triage payloads accepted by worklink_run."""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from mimir.access_control import (
    ProtectedResultProvenance,
    begin_protected_result_capture,
    end_protected_result_capture,
)
from mimir_cultivate import forge, policy
from mimir_cultivate.registration import PRRemediationDecision, worklink_run


CANDIDATE_ID = "0123456789abcdef" * 2
REQUESTED_CHANGES = "Fix file.txt."


@pytest.mark.parametrize(
    ("decision", "required_fields"),
    [
        pytest.param("code_change", {"requested_changes"}, id="code_change"),
        pytest.param("attach_only", set(), id="attach_only"),
        pytest.param("no_job", {"reason"}, id="no_job"),
    ],
)
@pytest.mark.parametrize(
    "requested_changes",
    [
        pytest.param({}, id="changes-omitted"),
        pytest.param({"requested_changes": None}, id="changes-null"),
        pytest.param({"requested_changes": REQUESTED_CHANGES}, id="changes-value"),
    ],
)
@pytest.mark.parametrize(
    "reason",
    [
        pytest.param({}, id="reason-omitted"),
        pytest.param({"reason": None}, id="reason-null"),
        pytest.param({"reason": "no_change"}, id="reason-value"),
    ],
)
def test_optional_fields_treat_null_as_omitted(decision, required_fields, requested_changes, reason):
    fields = {**requested_changes, **reason}
    non_null_fields = {name for name, value in fields.items() if value is not None}
    payload = {"candidate_id": CANDIDATE_ID, "decision": decision, **fields}

    if non_null_fields == required_fields:
        validated = PRRemediationDecision.model_validate(payload)
        assert validated.requested_changes == fields.get("requested_changes")
        assert validated.reason == fields.get("reason")
    else:
        with pytest.raises(ValidationError):
            PRRemediationDecision.model_validate(payload)


@pytest.mark.parametrize(
    ("decision", "fields"),
    [
        pytest.param("code_change", {"requested_changes": ""}, id="empty-code-change"),
        pytest.param("code_change", {"requested_changes": " \t\n "}, id="whitespace-only"),
        pytest.param("code_change", {"requested_changes": "fix\x00file"}, id="embedded-nul"),
        pytest.param("code_change", {"requested_changes": "é" * 4096 + "x"}, id="over-8192-utf8-bytes"),
        pytest.param("attach_only", {"requested_changes": ""}, id="empty-attach-only"),
        pytest.param("no_job", {"requested_changes": "", "reason": "no_change"}, id="empty-no-job"),
    ],
)
def test_invalid_requested_changes(decision, fields):
    with pytest.raises(ValidationError):
        PRRemediationDecision.model_validate({
            "candidate_id": CANDIDATE_ID, "decision": decision, **fields,
        })


def test_requested_changes_accepts_8192_utf8_bytes():
    changes = "é" * 4096
    validated = PRRemediationDecision.model_validate({
        "candidate_id": CANDIDATE_ID, "decision": "code_change", "requested_changes": changes,
    })
    assert validated.requested_changes == changes


@pytest.mark.parametrize(
    "reason", ["no_change", "clarification", "unrelated_ci", "insufficient_evidence", "green_rerun"],
)
def test_no_job_accepts_existing_reasons(reason):
    validated = PRRemediationDecision.model_validate({
        "candidate_id": CANDIDATE_ID, "decision": "no_job", "reason": reason,
    })
    assert validated.reason == reason


@pytest.mark.parametrize(
    "overrides",
    [
        pytest.param({"repository": "owner/repo"}, id="extra-field"),
        pytest.param({"requested_changes": b"Fix file.txt."}, id="strict-string"),
        pytest.param({"candidate_id": "a" * 31}, id="short-id"),
        pytest.param({"candidate_id": "a" * 33}, id="long-id"),
        pytest.param({"candidate_id": "A" * 32}, id="uppercase-id"),
        pytest.param({"candidate_id": "g" * 32}, id="non-hex-id"),
        pytest.param({"decision": "unknown", "requested_changes": None}, id="unknown-decision"),
        pytest.param(
            {"decision": "no_job", "requested_changes": None, "reason": "unknown"}, id="unknown-reason",
        ),
    ],
)
def test_pr_remediation_schema_rejects_invalid_fields(overrides):
    with pytest.raises(ValidationError):
        PRRemediationDecision.model_validate({
            "candidate_id": CANDIDATE_ID, "decision": "code_change", "requested_changes": REQUESTED_CHANGES,
            **overrides,
        })


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("decision", "requested_changes", "reason"),
    [
        ("attach_only", None, None),
        ("no_job", None, "no_change"),
        ("code_change", REQUESTED_CHANGES, None),
    ],
    ids=["attach_only", "no_job", "code_change"],
)
async def test_worklink_run_validates_nullable_payload_before_refusing_unauthorized_candidate(
    tmp_path, monkeypatch, decision, requested_changes, reason,
):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    capture = begin_protected_result_capture()
    try:
        result = await worklink_run.ainvoke({
            "name": "worklink_run",
            "type": "tool_call",
            "id": "worklink_run",
            "args": {
                "issue_id": None,
                "backend": None,
                "pr_remediation": {
                    "candidate_id": CANDIDATE_ID,
                    "decision": decision,
                    "requested_changes": requested_changes,
                    "reason": reason,
                },
            },
        })
    finally:
        provenance = end_protected_result_capture(capture)

    # Only the submission path can return this refusal.
    assert result.status == "error"
    assert result.content == "worklink_run refused: no authorized current-turn PR candidate for the target"
    assert provenance == ProtectedResultProvenance((), content_free_error=result.content)


@pytest.mark.asyncio
@pytest.mark.parametrize(("outcome", "attested"), [
    ("queued", True), ("attached", True), ("no_job", True), ("consumed", True),
    ("stale", False), ("queued with a provider diagnostic", False),
])
async def test_pr_remediation_attests_only_fixed_receipt_outcomes(tmp_path, monkeypatch, outcome, attested):
    from mimir import access_control
    from mimir.tools import registry
    from mimir_cultivate.worklink import pr_ownership

    scope = SimpleNamespace(
        canonical_repo="owner/repo", pr_number=372, observed_head_sha="a" * 40,
        canonical_root=str(tmp_path), canonical_origin="https://github.com/owner/repo.git",
        scope_id="bound-scope", head_repo="owner/repo", destination_ref="refs/heads/fix",
    )
    binding = SimpleNamespace(delivery_id="bound-delivery", expires_at=1, actor="reviewer")
    state = policy.RepoReviewState(scope, dispatch_binding=binding)
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setitem(registry._STATE, "arbiter", None)
    monkeypatch.setattr(policy, "pr_remediation_dispatch_state", lambda *_: state)
    monkeypatch.setattr(access_control, "_canonical_repo_binding_resolution", lambda _: SimpleNamespace(
        binding=(scope.canonical_root, scope.canonical_origin),
    ))
    proofs = frozenset({("earlier-delivery", "c" * 40)})
    monkeypatch.setattr(forge, "prepare_pr_remediation_delivery", lambda *_, **__: (None, "b" * 40, proofs))

    def admit(*_, proven_receipts, **__):
        assert proven_receipts == proofs
        return outcome

    monkeypatch.setattr(pr_ownership, "admit_or_attach", admit)
    capture = begin_protected_result_capture()
    try:
        result = await worklink_run.ainvoke({
            "name": "worklink_run", "type": "tool_call", "id": "worklink_run",
            "args": {"pr_remediation": {
                "candidate_id": CANDIDATE_ID, "decision": "code_change", "requested_changes": REQUESTED_CHANGES,
            }},
        })
    finally:
        provenance = end_protected_result_capture(capture)

    expected = f"worklink_run PR owner/repo#372 at {'a' * 40}: {outcome}"
    assert result.status == "success" and result.content == expected
    assert provenance == (ProtectedResultProvenance((), pr_remediation_receipt=expected) if attested else None)


@pytest.mark.asyncio
@pytest.mark.parametrize(("error", "message", "attested"), [
    pytest.param(
        forge.PRRemediationDeferred("the current PR could not be verified"),
        "worklink_run deferred: the current PR could not be verified", True, id="fixed-deferral",
    ),
    pytest.param(
        forge._StaleRemediationSource("the scoped feedback generation changed"),
        "worklink_run refused: the scoped feedback generation changed", True, id="fixed-stale-refusal",
    ),
    pytest.param(
        forge._StaleRemediationSource("the PR remediation offer is no longer current"),
        "worklink_run refused: the PR remediation offer is no longer current", True, id="ended-offer",
    ),
    *(pytest.param(
        forge._UnverifiedRemediationBase(reason), f"worklink_run deferred: {reason}", True, id=case,
    ) for case, reason in (
        ("rewritten-base", "the live PR base is not a verified descendant of the offered base"),
        ("moving-base", "the PR base tip kept moving during verification"),
    )),
    pytest.param(
        forge.PRRemediationDeferred("the current PR could not be verified: provider diagnostic"),
        "worklink_run deferred: the current PR could not be verified: provider diagnostic", False,
        id="unknown-deferral",
    ),
    pytest.param(
        forge._StaleRemediationSource("provider diagnostic"),
        "worklink_run refused: provider diagnostic", False, id="unknown-stale-refusal",
    ),
    pytest.param(
        forge.ForgeError("provider diagnostic"),
        "worklink_run deferred: PR admission evidence or protected state could not be verified", True,
        id="masked-provider-error",
    ),
])
async def test_pr_remediation_attests_only_fixed_visible_errors(tmp_path, monkeypatch, error, message, attested):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))

    def refuse(*_args):
        raise error

    monkeypatch.setattr(policy, "pr_remediation_dispatch_state", refuse)
    capture = begin_protected_result_capture()
    try:
        result = await worklink_run.ainvoke({
            "name": "worklink_run", "type": "tool_call", "id": "worklink_run",
            "args": {"pr_remediation": {"candidate_id": CANDIDATE_ID, "decision": "attach_only"}},
        })
    finally:
        provenance = end_protected_result_capture(capture)

    assert result.status == "error"
    assert result.content == message
    assert provenance == (ProtectedResultProvenance((), content_free_error=message) if attested else None)


@pytest.mark.asyncio
@pytest.mark.parametrize(("deferral", "message"), [
    (True, "worklink_run shed: resource pressure TIGHT (priority=normal)"),
    (False, "worklink_run refused: the PR remediation offer is no longer current"),
    (PermissionError("not for display"), "worklink_run deferred: could not record the resource pressure deferral"),
], ids=["recorded", "ended_offer", "store_error"])
async def test_pr_remediation_pressure_refusal_attests_only_server_diagnostic(tmp_path, monkeypatch, deferral, message):
    from mimir._context import reset_current_turn, set_current_turn
    from mimir.billing import Severity
    from mimir.budget import FireDecision
    from mimir.models import TurnContext
    from mimir.tools import registry
    from mimir_cultivate import registration

    class Arbiter:
        def should_fire(self, *, priority, event_loop):
            return FireDecision(False, "not for display", Severity.TIGHT, priority)

    def defer(bound, priority):
        assert (bound, priority) == (binding, "normal")
        if isinstance(deferral, Exception):
            raise deferral
        return deferral

    binding = object()
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setitem(registry._STATE, "arbiter", Arbiter())
    monkeypatch.setattr(registration, "_submit_pr_remediation", lambda *args, **kwargs: binding)
    monkeypatch.setattr(forge, "defer_remediation_pressure", defer)
    turn = set_current_turn(TurnContext("test", "test", "poller", "test", 0, autonomous_priority="normal"))
    capture = begin_protected_result_capture()
    try:
        result = await worklink_run.ainvoke({
            "name": "worklink_run",
            "type": "tool_call",
            "id": "worklink_run",
            "args": {"pr_remediation": {
                "candidate_id": CANDIDATE_ID, "decision": "code_change", "requested_changes": REQUESTED_CHANGES,
            }},
        })
    finally:
        provenance = end_protected_result_capture(capture)
        reset_current_turn(turn)

    assert result.status == "error"
    assert result.content == message
    assert provenance == ProtectedResultProvenance((), content_free_error=result.content)
