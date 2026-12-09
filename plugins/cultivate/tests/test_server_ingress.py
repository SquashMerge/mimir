"""Selected-server callback registration and disabled-provider isolation."""

from __future__ import annotations

import json
import os

import pytest
from aiohttp import web

from mimir.plugins.manager import load_plugins
from mimir.plugins.registry import PolicyRegistrationError
from mimir.server import _capture_controller_source_commit, _handle_health


def test_server_callbacks_belong_to_selected_provider() -> None:
    selected = load_plugins(enable="cultivate").policy
    assert selected.frozen
    assert ("cultivate", "health") in selected.server_hooks
    assert ("cultivate", "shutdown_claims") in selected.server_hooks
    assert all(owner == "cultivate" for owner, _ in selected.server_hooks)

    disabled = load_plugins(enable="").policy
    assert not disabled.server_hooks


@pytest.mark.parametrize("source", ["home", "env", "both"])
@pytest.mark.parametrize("claimant", ["mimir-worklink", "cultivate-worklink"])
def test_selected_process_identity_preserves_tracker_identity(tmp_path, monkeypatch, source, claimant) -> None:
    if source in {"home", "both"}:
        agent = tmp_path / ".chainlink/agent.json"
        agent.parent.mkdir()
        agent.write_text(json.dumps({"agent_id": claimant, "machine_id": "test-machine", "description": ""}))
    configured = claimant if source in {"env", "both"} else None
    if configured is None:
        monkeypatch.delenv("MIMIR_WORKLINK_AGENT_ID", raising=False)
    else:
        monkeypatch.setenv("MIMIR_WORKLINK_AGENT_ID", configured)
    monkeypatch.setenv("MIMIR_WORKLINK_CLAIM_OWNER", "cultivate-worklink:previous-generation")
    policy = load_plugins(enable="cultivate").policy
    owner = policy.server_hooks["cultivate", "process_identity"]("session-123", tmp_path)

    assert owner == os.environ["MIMIR_WORKLINK_CLAIM_OWNER"] == f"{claimant}:session-123"
    assert os.environ.get("MIMIR_WORKLINK_AGENT_ID") == configured


@pytest.mark.parametrize("worklink_configured", [False, True])
def test_selected_process_identity_reports_missing_claimant(tmp_path, monkeypatch, caplog, worklink_configured):
    from mimir_cultivate.worklink.claims import worklink_lock_claimant

    monkeypatch.delenv("MIMIR_WORKLINK_AGENT_ID", raising=False)
    monkeypatch.setenv("MIMIR_WORKLINK_CLAIM_OWNER", "previous-generation")
    if worklink_configured:
        (tmp_path / "worklink.yaml").touch()
    policy = load_plugins(enable="cultivate").policy
    owner = policy.server_hooks["cultivate", "process_identity"]("session-123", tmp_path)

    assert owner == os.environ["MIMIR_WORKLINK_CLAIM_OWNER"] == "mimir-worklink:session-123"
    assert worklink_lock_claimant(tmp_path) is None
    assert ("Worklink lock claimant is not configured" in caplog.text) is worklink_configured
    if worklink_configured:
        assert "orphan lock reconciliation is skipped" in caplog.text


_LIVE_AGENT = '{"agent_id": "cultivate-worklink", "machine_id": "test-machine", "description": ""}'


@pytest.mark.parametrize(("configured", "agent_json", "diagnostic"), [
    ("mimir-worklink", _LIVE_AGENT, "Worklink agent identity mismatch"),
    ("", _LIVE_AGENT, "MIMIR_WORKLINK_AGENT_ID must be a nonempty"),
    ("cultivate-worklink", "{", "cannot read Chainlink agent identity"),
    ("cultivate-worklink", '{"agent_id": null}', "must have a nonempty string agent_id"),
    ("cultivate-worklink", '{"id": "cultivate-worklink"}', "must have a nonempty string agent_id"),
])
def test_selected_process_identity_refuses_invalid_config(
    tmp_path, monkeypatch, configured, agent_json, diagnostic,
):
    agent = tmp_path / ".chainlink/agent.json"
    agent.parent.mkdir()
    agent.write_text(agent_json)
    monkeypatch.setenv("MIMIR_WORKLINK_AGENT_ID", configured)
    monkeypatch.setenv("MIMIR_WORKLINK_CLAIM_OWNER", "previous-generation")
    policy = load_plugins(enable="cultivate").policy
    with pytest.raises(ValueError, match=diagnostic):
        policy.server_hooks["cultivate", "process_identity"]("session-123", tmp_path)
    assert os.environ["MIMIR_WORKLINK_CLAIM_OWNER"] == "previous-generation"


def test_server_callback_registration_is_owner_bound() -> None:
    selected = load_plugins(enable="cultivate").policy
    with pytest.raises(PolicyRegistrationError):
        selected.register_server_hook("health", lambda: None, owner="cultivate")


@pytest.mark.asyncio
async def test_disabled_health_does_not_call_worker(monkeypatch) -> None:
    from aiohttp.test_utils import make_mocked_request

    app = web.Application()
    app["plugin_manager"] = load_plugins(enable="")
    await _capture_controller_source_commit(app)
    request = make_mocked_request("GET", "/health", app=app)
    response = await _handle_health(request)
    assert response.status == 200
    assert b"worklink_" not in response.body
