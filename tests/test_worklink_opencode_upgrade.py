"""The new binary's observed API evidence, separate from historical fakes."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

pytest.importorskip("mimir_cultivate")

from mimir_cultivate.worklink import daemon_sessions
from mimir_cultivate.worklink.worker_client import WorkerClient
from mimir_cultivate.worklink.backends.base import SessionAdmissionError
from mimir_cultivate.worklink.backends.feature_factory import FACTORY_VERSION, parse_factory_status
from mimir_cultivate.worklink.factory_control_output import _status_projection
from mimir_cultivate.worklink.tool_pins import OPENCODE_VERSION

ROOT = Path(__file__).parent / "fixtures/worklink/opencode_2_4_3"


def load(name):
    return json.loads((ROOT / name).read_text())


def test_new_version_credential_and_no_refresh_contract():
    result = load("auth-import-result.json")
    assert result == {"version": OPENCODE_VERSION, "unauthenticated": 401, "import_stdout": "",
                      "create_status": 200, "replacement_method": "chatgpt-headless",
                      "replacement_status": 200, "remove_status": 204, "active_method_id": None}
    review = load("contract-review.json")
    assert ".expires!==0&&" in review["oauth_stale"]["source"]
    assert "return M.value;return yield*z(e.refresh" in review["oauth_resolve"]["source"]
    assert review["binary_version"] == OPENCODE_VERSION
    assert len(review["operations_checked"]) == 18 and review["schemas_checked"] == 270
    # Neither credential shapes nor inbox variants changed in the real schema.
    assert not any(p.startswith("/schemas/Credential.") for p in review["changed_paths"])
    assert not any(p.startswith("/schemas/Session.Inbox.") and not p.endswith("/description")
                   for p in review["changed_paths"])


def test_new_version_inbox_schema_matches_controller_payload_contract():
    schemas = load("contract-review.json")["schemas"]
    variants = schemas["Session.Inbox.Info"]["anyOf"]
    assert {v["$ref"].rsplit(".", 1)[-1].lower() for v in variants} == {
        "user", "synthetic", "compaction", "move"}
    for kind, (required, allowed) in daemon_sessions._INBOX_PAYLOAD_KEYS.items():
        payload = schemas[f"Session.Inbox.{kind.title()}Payload"]
        assert set(payload["required"]) == required
        assert set(payload["properties"]) == allowed
    assert schemas["Session.Inbox.CompactionPayload"] == {"not": {"type": "null"}}


def test_new_version_observed_queued_input_and_worker_admission_handle():
    record = load("probe-result.json")
    assert record["binary_version"] == OPENCODE_VERSION and record["server_awaited"] is True
    responses = record["responses"]
    inbox = json.loads(responses["GET inbox"]["body"])["data"]
    assert len(inbox) == 1
    row = inbox[0]
    sid = row["sessionID"]
    assert daemon_sessions._message(row, session_id=sid) == row
    handle = WorkerClient._admission_handle({"opencode_session_id": sid}, "generation")
    assert handle.substrate == "opencode_daemon" and handle.identifier == sid
    assert handle.launch_generation == "generation"
    with pytest.raises(SessionAdmissionError):
        WorkerClient._admission_handle({"opencode_session_id": "bad"}, "generation")
    log = json.loads(responses["GET log"]["body"].removeprefix("data: ").strip())
    assert log == {"type": "log.synced", "aggregateID": sid, "seq": 1}
    assert json.loads(responses["GET message"]["body"])["data"] == []
    assert responses["PUT environment"]["status"] == 204
    assert responses["POST interrupt"]["status"] == 200
    assert responses["DELETE inbox"]["status"] == 204


def test_published_factory_pair_registers_on_new_version():
    result = load("factory-result.json")
    assert result["binary_version"] == OPENCODE_VERSION
    assert result["server_awaited"] and result["active"] == ["feature-factory"]
    package = result["package"]
    assert package["version"] == package["dependencies"]["feature-factory"] == FACTORY_VERSION == "0.15.0"
    assert package["engines"] == {"node": ">=22"}
    assert package["peerDependencies"] == {"solid-js": "^1.9.0", "@opentui/solid": ">=0.5.17"}
    assert "feature" in result["skills"] and "feature" in result["commands"]
    assert {"feature-factory", "run-orchestrator", "backend-builder", "frontend-builder",
            "story-writer", "codebase-researcher", "design-interpreter",
            "spec-writer", "work-decomposer", "work-reviewer", "test-verifier",
            "implementation-validator"} <= set(result["agents"])
    assert "story-reader" not in result["agents"]


@pytest.mark.parametrize(("stage", "next_action"), [
    ("story", "gate:story"), ("brief", "gate:brief"), ("slice", "dispatch-slice:docs"),
])
def test_factory_upgrade_preserves_the_parked_run(stage, next_action):
    capture = json.loads((ROOT.parent / "feature_factory_0_14_3/resume.json").read_text())[stage]
    manifest = capture["manifest"]
    parked = parse_factory_status(_status_projection(capture["status"]))
    resumed = parse_factory_status(_status_projection(capture["resumed"]))
    assert parked.valid and parked.is_parked and parked.lock == "absent" and parked.lock_session is None
    assert parked.run_id == manifest["run_id"] == resumed.run_id
    assert parked.gates == manifest["gates"] == resumed.gates
    assert parked.slices == resumed.slices
    assert parked.slices_total == resumed.slices_total == len(manifest["slices"])
    slice_fields = ("id", "status", "attempts", "extra_attempts")
    assert [{key: row[key] for key in slice_fields} for row in parked.slices] == [
        {key: row[key] for key in slice_fields} for row in manifest["slices"]
    ]
    assert parked.terminal_result == manifest["terminal_result"] == resumed.terminal_result
    assert parked.require_recovery_next() == resumed.require_recovery_next() == next_action
    assert parked.park_snapshot == capture["snapshot"]["park_snapshot"]
    assert capture["snapshot"]["residual"] is None
    assert resumed.valid and resumed.status == "running" and resumed.park_snapshot is None
    assert resumed.lock == "fresh" and resumed.lock_session == "ses_fixture_new"
    decision = capture["decision"]
    assert decision["status"] == "needs-human"
    assert decision["operator_decision"] == capture["resumed"]["operator_decision"]
