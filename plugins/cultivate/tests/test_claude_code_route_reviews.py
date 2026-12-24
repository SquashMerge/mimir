"""Pull-request reviews on the ``claude-code:*`` route, against the real Claude Code process."""

from __future__ import annotations

import json
import subprocess
import sys
from dataclasses import replace
from types import SimpleNamespace

import pytest

pytest.importorskip("claude_agent_sdk")

from mimir import access_control  # noqa: E402
from mimir._context import get_current_turn  # noqa: E402
from mimir.access_control import (  # noqa: E402
    CapabilityTier, RepoBindingResolution, build_trigger_service_principal,
)
from mimir.models import (  # noqa: E402
    AgentEvent, InformationFlowLabels, NormalizedPullRequestSnapshot, SourceLabel,
)
from mimir.plugins.core import policy_scope  # noqa: E402
from mimir.plugins.manager import load_plugins  # noqa: E402
from mimir.tools import budget_gate  # noqa: E402
from mimir_cultivate import forge  # noqa: E402
from tests.claude_code_cli import PREFIX, claude, offered, results, text, use  # noqa: E402, F401
from tests.test_agent import _FakeSessionManager  # noqa: E402
from tests.test_agent_system_prompt_refresh import _make_agent  # noqa: E402
from tests.test_pr_checkout_lease import _repo_and_scope  # noqa: E402


async def test_a_scoped_pr_tool_sees_its_own_turns_grant(claude, tmp_path, monkeypatch):  # noqa: F811
    for name, value in {
        "MIMIR_PLUGINS": "cultivate", "MIMIR_ACCESS_CONTROL_ENFORCED": "1",
        "MIMIR_GITHUB_SELF_LOGIN": "reviewer", "GITHUB_REPOS": "SquashMerge/trellis",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(forge, "_github_identity_degraded", False)
    monkeypatch.setattr(forge, "_github_identity_degraded_error", None)
    # The builder's own CLI is a startup condition of the plugin on this route; nothing runs it here.
    monkeypatch.setattr("mimir_cultivate.claude_code.CLAUDE_EXECUTABLE", sys.executable)
    selected = load_plugins(enable="cultivate")
    repo, template = _repo_and_scope(tmp_path)
    subprocess.run(["git", "-C", str(repo), "push", "-q", "origin", "HEAD:refs/pull/35/head"], check=True)
    leases = tmp_path / "leases"
    leases.mkdir()
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(leases))
    monkeypatch.setattr(access_control, "_canonical_repo_binding_resolution", lambda _: RepoBindingResolution(
        (str(repo.resolve()), template.canonical_origin), (str(repo.resolve()),), 1))
    real_remote = access_control._github_repo_from_remote
    monkeypatch.setattr(access_control, "_github_repo_from_remote", lambda remote: (
        "squashmerge/trellis" if remote == template.canonical_origin else real_remote(remote)))
    monkeypatch.setattr(forge, "_github_origin_matches", lambda _: True)
    seen = []

    def get_pull_request(scope):
        turn = get_current_turn()
        seen.append((turn.turn_id, scope.canonical_repo, scope.pr_number))
        return forge.PullRequestProjection(
            scope.pr_number, "A title", "open", "author", False, "main", "worklink/7",
            template.observed_head_sha, True, "created", "updated")

    snapshot = NormalizedPullRequestSnapshot(
        repo="squashmerge/trellis", number=35, state="open", author="author",
        head_repo="squashmerge/trellis", head_remote="origin", head_ref=template.head_ref,
        head_sha=template.observed_head_sha, base_ref=template.base_ref, base_sha=template.observed_base_sha)
    client = SimpleNamespace(
        get_pull_request_snapshot=lambda repository, number: snapshot,
        get_pull_request_identity=lambda repository, number: snapshot,
        get_pull_request=get_pull_request, author_is_trusted=lambda *_: True)
    monkeypatch.setattr(forge, "_client_for_repository", lambda _: client)

    held = []
    real_hold = budget_gate._hold_scoped_pr_dispatch_async

    async def hold(call, stack):
        await real_hold(call, stack)
        held.append(call.tool_name)

    monkeypatch.setattr(budget_gate, "_hold_scoped_pr_dispatch_async", hold)

    agent = _make_agent(tmp_path, monkeypatch)
    agent._config = replace(agent._config, plugin_manager=selected)
    agent._session_manager = _FakeSessionManager()
    authority = build_trigger_service_principal(
        canonical="poller:github-activity", trigger="poller", profile="github",
        tier=CapabilityTier.CODE_EXECUTION, capabilities=("repo_checkout", "pr_metadata"),
        creation_path="test", policy=selected.policy, poller_owner="cultivate")
    event = AgentEvent(
        trigger="poller", channel_id=authority.canonical, source="poller",
        service_principal=authority.canonical, service_authority=authority, content="Review PR 35",
        extra={"poller_name": "github-activity", "items": [{
            "event_type": "pr_checks_completed", "repo": "SquashMerge/trellis", "number": 35,
            "author": "author", "pr_author_is_trusted": True, "head_repo": "SquashMerge/trellis",
            "head_remote": "origin", "head_ref": template.head_ref, "head_sha": template.observed_head_sha,
            "base_ref": template.base_ref, "base_sha": template.observed_base_sha,
        }]},
        ifc_labels=InformationFlowLabels().with_source(SourceLabel(
            principal=authority.canonical, domain="channel", resource_id=authority.canonical,
            bridge_instance="poller", sensitivity="internal", source_kind="service",
            authorized_principals=frozenset({authority.canonical}),
            integrity="trusted", integrity_effect="active_ingest")))
    answers = [
        [use("pr_metadata", "mine", repository="SquashMerge/trellis", pull_request=35),
         use("pr_metadata", "other", repository="SquashMerge/trellis", pull_request=36)],
        None,
        [text("reviewed")],
    ]
    api = claude.script(lambda body: answers[len(results(body))])
    with policy_scope(selected.policy):
        record = await agent.run_turn(event, turn_id="review-35", saga_session_id="session")

    assert record.error is None and record.output == "reviewed"
    assert {PREFIX + "pr_metadata", PREFIX + "repo_checkout"} <= offered(api.requests[0])
    found = results(api.requests[-1])
    assert "A title" in found["mine"] and "A title" not in found["other"], json.dumps(found)
    assert seen and set(seen) == {("review-35", "squashmerge/trellis", 35)}
    assert held == ["pr_metadata"] and len(claude.pids) == 1
