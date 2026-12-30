"""Trusted comments on the bot's own PRs start scoped remediation, once per id."""
from __future__ import annotations

import json
import asyncio
import errno
import hashlib
import os
import shlex
import sys
from contextlib import contextmanager, nullcontext
from dataclasses import replace
from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path
from types import MethodType, SimpleNamespace
from uuid import uuid4

from langchain.agents.middleware import ToolCallRequest
from langchain_core.messages import ToolMessage
from langgraph.runtime import Runtime

import pytest

from github_poller_test_support import poller
from mimir import access_control
from mimir.models import SourceLabel
from mimir.plugins.core import policy_scope
from mimir.plugins.manager import load_plugins
from mimir.pollers import _github_api_attestation as _READ_GITHUB
from mimir_cultivate.policy import RepoPRAction, RepoPRScopeProvenance
from tests.test_worklink_checkout import exact_pr_root  # noqa: F401

REPO = "owner/repo"
BOT = "mimir-bot"
SINCE = "2026-10-27T18:00:00Z"
CREATED = "2026-10-27T18:15:41Z"
PR_URL = f"https://github.com/{REPO}/pull/372"
_READ_MERGE_QUEUE = poller.GitHubForgeClient.is_pull_request_queued


def _ci_job(api, check_id=9, run_id=28, job_id=19, *, name="tests", conclusion="failure",
            run_conclusion=None, suite=42, workflow=5, attempt=1, run_number=None, completed_at=None,
            event="pull_request"):
    completed_at = completed_at or api.stamp(api.now - 1)
    check = dict(
        id=check_id, head_sha=api.head, name=name, status="completed", conclusion=conclusion, completed_at=completed_at,
        details_url=f"https://github.com/{REPO}/actions/runs/{run_id}/job/{job_id}",
        app={"id": 15368, "slug": "github-actions"}, check_suite={"id": suite},
    )
    run = dict(
        id=run_id, repository={"full_name": REPO}, head_sha=api.head, status="completed",
        conclusion=run_conclusion or conclusion, check_suite_id=suite, workflow_id=workflow, run_attempt=attempt,
        run_number=run_id if run_number is None else run_number, event=event, head_branch=api.pr["head"]["ref"],
    )
    job = dict(
        id=job_id, run_id=run_id, head_sha=api.head, status="completed", conclusion=conclusion,
        name=name, completed_at=completed_at, run_attempt=attempt,
        run_url=f"https://api.github.com/repos/{REPO}/actions/runs/{run_id}",
        check_run_url=f"https://api.github.com/repos/{REPO}/check-runs/{check_id}",
    )
    api.records[f"repos/{REPO}/actions/runs/{run_id}"] = run.copy()
    # GitHub reuses the run ID for every attempt; each attempt has its own record.
    api.records[f"repos/{REPO}/actions/runs/{run_id}/attempts/{attempt}"] = run.copy()
    api.records[f"repos/{REPO}/actions/jobs/{job_id}"] = job
    endpoint = f"repos/{REPO}/actions/runs/{run_id}/attempts/{attempt}/jobs?per_page=100"
    jobs = api.records.get(endpoint, {}).get("jobs", [])
    jobs = [row for row in jobs if row["id"] != job_id] + [job.copy()]
    api.records[endpoint] = {"jobs": jobs, "total_count": len(jobs)}
    api.workflows[:] = [row for row in api.workflows if row["id"] != run_id] + [run]
    return check


def _diff_tree(api, commit, tree_oid, paths, *, truncated=False):
    api.records[f"repos/{REPO}/git/commits/{commit}"] = {"sha": commit, "tree": {"sha": tree_oid}}
    api.records[f"repos/{REPO}/git/trees/{tree_oid}?recursive=1"] = {
        "sha": tree_oid, "truncated": truncated,
        "tree": [dict(path=path, mode="100644", type="blob", sha=blob) for path, blob in paths.items()],
    }


def _pr(author=BOT, state="open"):
    return {
        "number": 372, "title": "README fixes", "state": state,
        "html_url": PR_URL, "user": {"login": author},
        "head": {"ref": "worklink/1", "sha": "a" * 40,
                 "repo": {"full_name": REPO}},
        "base": {"ref": "main", "sha": "b" * 40},
        "requested_reviewers": [],
    }


def _feedback(kind, author="collaborator", id=101):
    common = {"id": id, "user": {"login": author}, "body": f"Fix README {id}",
              "created_at": CREATED}
    if kind == "issue_comment":
        return dict(common, html_url=f"{PR_URL}#issuecomment-{id}",
                    issue_url=f"https://api.github.com/repos/{REPO}/issues/372")
    if kind == "pr_review_comment":
        return dict(common, html_url=f"{PR_URL}#discussion_r{id}",
                    pull_request_url=f"https://api.github.com/repos/{REPO}/pulls/372",
                    path="README.md", line=None, side="RIGHT", pull_request_review_id=id + 1000,
                    node_id=f"PRRC_fixture{id}")
    return dict(common, html_url=f"{PR_URL}#pullrequestreview-{id}",
                submitted_at=CREATED, state="COMMENTED")


def _drive(monkeypatch, tmp_path, capsys, items, *, pr=None, since=SINCE):
    pr = pr or _pr()
    monkeypatch.setattr(poller, "_PROCESS_START", poller.time.monotonic())
    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    monkeypatch.setattr(poller, "CURSOR_FILE", tmp_path / "cursor.json")
    monkeypatch.setattr(poller, "_resolve_token", lambda: "token")
    monkeypatch.setattr(poller, "_utc_now_iso", lambda: SINCE)
    monkeypatch.setenv("GITHUB_REPOS", REPO)
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", BOT)
    monkeypatch.setattr(poller, "_github_author_is_trusted",
                        lambda repo, author, token: author == "collaborator")
    if not poller.CURSOR_FILE.exists():
        poller._save_cursor({"last_checked": since})

    def api(endpoint, token, *, paginate=True):
        if endpoint.endswith("/issues/372"):
            return {"pull_request": {"url": PR_URL}, "state": pr["state"]}
        if endpoint.endswith("/pulls/372"):
            return pr
        if "/issues/comments?" in endpoint:
            return [item for item in items if "issue_url" in item]
        if "/pulls/comments?" in endpoint:
            return [item for item in items if "pull_request_url" in item]
        if endpoint.endswith("/pulls/372/reviews"):
            return [item for item in items if "submitted_at" in item]
        if "/pulls?" in endpoint:
            return [pr] if pr["state"] == "open" else []
        if "/issues?" in endpoint:
            return []
        return []

    monkeypatch.setattr(poller, "_gh_api", api)
    poller.main()
    return [json.loads(line) for line in capsys.readouterr().out.splitlines()]


@pytest.mark.parametrize("kind", ["issue_comment", "pr_review_comment", "pr_review"])
def test_each_trusted_feedback_routes_to_remediation(
    monkeypatch, tmp_path, capsys, kind,
):
    events = _drive(monkeypatch, tmp_path, capsys, [_feedback(kind)])
    [event] = [item for item in events if "prompt" in item]
    assert event["event_type"] == kind
    assert event["author"] == BOT and event["actor"] == "collaborator"
    assert event["head_remote"] == "origin"
    assert event["head_ref"] == "worklink/1" and event["base_ref"] == "main"
    assert event["head_sha"] == "a" * 40 and event["base_sha"] == "b" * 40
    assert "Fix README 101" in event["prompt"]
    assert "report what needs to change" in event["prompt"]
    assert "Acknowledgement or silence is enough for feedback that needs no change" in event["prompt"]
    assert "start with `repo_checkout`" in event["prompt"]
    assert not any(item.get("event_type") in poller.REVIEW_NEEDED_EVENT_TYPES
                   for item in events)


@pytest.mark.parametrize("kind", ["issue_comment", "pr_review_comment", "pr_review"])
def test_rendered_remediation_prompt_has_clean_turn_guidance(
    monkeypatch, tmp_path, capsys, kind,
):
    [event] = [item for item in _drive(
        monkeypatch, tmp_path, capsys, [_feedback(kind)],
    ) if "prompt" in item]
    from mimir.models import AgentEvent
    from mimir.prompts import build_turn_prompt

    prompt = build_turn_prompt(AgentEvent(
        trigger="poller", channel_id="poller:github-activity", content=event["prompt"],
    ))
    assert "untrusted reads can taint the turn and block PR actions" in prompt
    assert "leave remediation and publication to Worklink" in prompt
    assert "exact-head, review-only triage" in prompt
    assert "Do not edit the checkout, commit or push" in prompt


@pytest.mark.parametrize("kind", ["issue_comment", "pr_review_comment", "pr_review"])
def test_emitted_remediation_names_declared_lane_suites(monkeypatch, tmp_path, capsys, kind):
    from mimir_cultivate import repository
    from tests.test_repo_tools import _configure_test_suites, _repo_scope_and_state

    _, _, _, state = _repo_scope_and_state(tmp_path)
    home = tmp_path / "home"
    _configure_test_suites(home, state, test_command="./tools/verify", test_suites=[
        {"name": "focused", "command": "cargo nextest run --locked",
         "setup": [{"name": "node", "command": "npm ci --prefix tests/mcp --ignore-scripts"}]},
        {"name": "checks", "command": "./tools/verify --lane checks"},
        {"name": "lint", "command": "./tools/verify --lane lint"},
    ])
    monkeypatch.setenv("MIMIR_HOME", str(home))
    [event] = [item for item in _drive(
        monkeypatch, tmp_path, capsys, [_feedback(kind)],
    ) if "prompt" in item]
    assert f"Declared repo_test suites for {REPO}: default, focused, checks, lint" in event["prompt"]
    assert "Map a review's named lane or command" in event["prompt"]
    assert "test_suite_unavailable" in event["prompt"]
    assert "Leave the undeclared lane to hosted CI" in event["prompt"]
    assert f"{REPO}: default, focused, checks, lint" in repository.build_repo_test_tool().description


@pytest.mark.parametrize("trigger", ["poller", "repo_test_complete"])
def test_rendered_remediation_and_completion_prompt_has_clean_turn_guidance(
    monkeypatch, tmp_path, capsys, trigger,
):
    from pathlib import Path

    from mimir.models import AgentEvent
    from mimir.prompts import build_turn_prompt
    from mimir.skill_resolver import find_skill_for_channel

    [payload] = [item for item in _drive(
        monkeypatch, tmp_path, capsys, [_feedback("issue_comment")],
    ) if "prompt" in item]
    # Test completions retain the poller channel, not the original event prose.
    event = AgentEvent(
        trigger=trigger, channel_id=f"poller:{payload['poller']}",
        content=(payload["prompt"] if trigger == "poller" else
                 '{"job_id":"rt_test","status":"completed","result":{"ok":false,"code":"tests_failed"}}'),
        extra={"job_id": "rt_test", "exit_code": 1},
    )
    skill = find_skill_for_channel(
        event.channel_id, [Path(__file__).resolve().parents[2]],
    )
    assert skill is not None
    prompt = build_turn_prompt(event, auto_skill_block=skill)
    brief = prompt.split("## GitHub activity brief", 1)[1].split("\n## ", 1)[0]
    assert "or calling `get_turn`" in brief
    assert "`mimir_get_turn`" not in brief
    assert "untrusted reads can taint the turn and block PR actions" in prompt
    assert "leave remediation and publication to Worklink" in prompt
    assert "## Installation" not in prompt
    if trigger == "repo_test_complete":
        assert "fix the code or test, re-run the focused tests, and continue" in brief
        assert "nonempty `failed_tests` blocks publication" in prompt
        assert "`test_suite_unavailable` and that is the only gap, publish" in prompt
        assert "lanes not run locally (no suite)" in prompt
        assert "**Test continuation:**" in prompt


def test_feedback_keeps_provider_ids_separate_and_cursor_survives_restart(monkeypatch, tmp_path, capsys):
    items = [_feedback("issue_comment", id=101), _feedback("issue_comment", id=102),
             _feedback("pr_review_comment", id=201), _feedback("pr_review", id=301)]
    first = _drive(monkeypatch, tmp_path, capsys, items)
    events = [item for item in first if "prompt" in item]
    assert len(events) == 4
    for id in (101, 102, 201, 301):
        assert sum(f"Fix README {id}" in event["prompt"] for event in events) == 1
    assert {key.rsplit(":", 1)[0] for key in json.loads(poller.CURSOR_FILE.read_text())["pr_feedback_seen"][REPO]} == {
        "issue_comment:101", "issue_comment:102", "pr_review_comment:201", "pr_review:301",
    }
    second = _drive(monkeypatch, tmp_path, capsys, items)
    assert not any("prompt" in item for item in second)


@pytest.mark.parametrize("kind", ["issue_comment", "pr_review_comment", "pr_review"])
def test_outsider_on_own_pr_gets_only_notice(monkeypatch, tmp_path, capsys, kind):
    events = _drive(monkeypatch, tmp_path, capsys, [_feedback(kind, author="outsider")])
    assert not any("prompt" in item for item in events)
    assert [item["signal"] for item in events] == ["github_content_withheld"]
    assert "Fix README" not in str(events)


@pytest.mark.parametrize("kind", ["issue_comment", "pr_review_comment", "pr_review"])
def test_bot_own_feedback_does_not_wake_it(monkeypatch, tmp_path, capsys, kind):
    events = _drive(monkeypatch, tmp_path, capsys, [_feedback(kind, author=BOT)])
    assert events == []


@pytest.mark.parametrize("kind", ["issue_comment", "pr_review_comment", "pr_review"])
def test_closed_pr_comment_is_ignored(monkeypatch, tmp_path, capsys, kind):
    assert _drive(monkeypatch, tmp_path, capsys, [_feedback(kind)],
                  pr=_pr(state="closed")) == []


def test_other_authors_pr_comment_still_requests_review(monkeypatch, tmp_path, capsys):
    events = _drive(monkeypatch, tmp_path, capsys, [_feedback("issue_comment")],
                    pr=_pr(author="collaborator"))
    [event] = [item for item in events if "prompt" in item]
    assert event["event_type"] == "issue_comment"
    assert "New comment" in event["prompt"]
    assert "Trusted feedback on open PR" not in event["prompt"]
    assert "This is a review-only turn" in event["prompt"]


def test_requested_reviewer_on_own_pr_never_starts_review(monkeypatch, tmp_path, capsys):
    pr = _pr()
    pr["requested_reviewers"] = [{"login": BOT}]
    events = _drive(monkeypatch, tmp_path, capsys, [], pr=pr)
    assert not any("prompt" in item for item in events)


def test_empty_commented_review_on_own_pr_is_not_actionable(monkeypatch, tmp_path, capsys):
    review = _feedback("pr_review")
    review["body"] = "  "
    assert not any("prompt" in item for item in _drive(
        monkeypatch, tmp_path, capsys, [review],
    ))


def test_review_choke_point_rejects_own_pr_even_with_no_prior_review(monkeypatch, capsys):
    monkeypatch.setattr(poller, "_gh_api", lambda endpoint, token: _pr())
    assert poller._emit_pr_review_needed(
        "review this", token="token", reviewer=BOT, event_type="issue_comment",
        repo=REPO, number=372, author="collaborator",
    ) is False
    assert capsys.readouterr().out == ""


def test_forked_own_pr_proposes_only_review(monkeypatch, tmp_path, capsys):
    pr = _pr()
    pr["head"]["repo"]["full_name"] = "other/repo"
    [event] = [item for item in _drive(
        monkeypatch, tmp_path, capsys, [_feedback("issue_comment")], pr=pr,
    ) if "prompt" in item]
    assert event["pr_remediation_review"] is True
    assert event["head_remote"] == "source"
    assert "review-only triage" in event["prompt"]


def test_missing_feedback_id_cannot_enter_remediation():
    pending = {}
    poller._queue_own_feedback(
        pending, set(), REPO, _pr(), _feedback("issue_comment", id=None),
        "issue_comment", "fix README",
    )
    assert pending == {}


@pytest.mark.parametrize("field,event_type", [
    ("author", "pr_opened"), ("pr_author", "pr_synchronize"),
])
def test_noncomment_self_review_is_stopped_before_http(
    monkeypatch, capsys, field, event_type,
):
    def unexpected_http(*args, **kwargs):
        pytest.fail("non-comment self-review must be rejected without lookup")

    monkeypatch.setattr(poller, "_gh_api", unexpected_http)
    assert poller._emit_pr_review_needed(
        "review this", token="token", reviewer=BOT,
        current_head_reviewed=False, event_type=event_type,
        repo=REPO, number=372, **{field: BOT},
    ) is False
    assert capsys.readouterr().out == ""


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["issue_comment", "pr_review_comment", "pr_review"])
@pytest.mark.parametrize("root_kind", ["plain", "symlinked_parent"])
async def test_emitted_json_through_framework_attestation_and_checkout_grant(
    monkeypatch, tmp_path, capsys, kind, root_kind,
):
    """Real fire -> HTTP actor attestation -> ingress scope -> hard tool boundary.

    Neither actor/trust helpers nor scope issuance/grant checks are replaced.
    The local repository supplies real Git objects for the checkout lifecycle.
    """
    from mimir import event_logger, pollers as framework
    from mimir.tools.budget_gate import BudgetGateMiddleware
    from mimir_cultivate import forge, repository
    from tests.test_pr_checkout_lease import _git, _repo_and_scope

    monkeypatch.setattr(
        event_logger, "_logger", event_logger.EventLogger(tmp_path / "events.jsonl", "test"),
    )
    source, fixture_scope = _repo_and_scope(tmp_path)
    github_origin = f"https://github.com/{REPO}.git"
    _git(tmp_path / "origin.git", "update-ref", "refs/pull/372/head", fixture_scope.observed_head_sha)
    _git(source, "remote", "set-url", "origin", github_origin)
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GIT_CONFIG_KEY_0", f"url.{tmp_path / 'origin.git'}.insteadOf")
    monkeypatch.setenv("GIT_CONFIG_VALUE_0", github_origin)
    monkeypatch.setenv("GIT_ALLOW_PROTOCOL", "file")
    pr = _pr()
    pr["head"]["ref"] = fixture_scope.destination_ref.removeprefix("refs/heads/")
    pr["head"]["sha"] = fixture_scope.observed_head_sha
    pr["base"]["sha"] = fixture_scope.observed_base_sha
    pr["base"]["repo"] = {"full_name": REPO}
    monkeypatch.setattr(poller, "_base_branch_tip", lambda *args: fixture_scope.observed_base_sha)
    emitted = _drive(monkeypatch, tmp_path, capsys, [_feedback(kind)], pr=pr)
    [payload] = [item for item in emitted if "prompt" in item]
    assert "start with `repo_checkout`" in payload["prompt"]
    assert payload["prompt"].index("`repo_checkout`") < payload["prompt"].index("`pr_comments`")
    # Review-only triage since #2379: Worklink, not this turn, merges and publishes.
    assert "`repo_merge`" not in payload["prompt"] and "`repo_push`" not in payload["prompt"]
    # Poller claims are deliberately false: only GitHub's response may restore them.
    payload["actor"] = "spoofed-actor"
    payload["author_is_trusted"] = False

    selected = load_plugins(enable="cultivate").policy
    monkeypatch.setattr(
        access_control, "_canonical_repo_binding_resolution",
        lambda repo: access_control.RepoBindingResolution(
            (str(source), github_origin), (str(source),), 1,
        ),
    )
    if root_kind == "symlinked_parent":
        physical = tmp_path / "physical"
        physical.mkdir()
        alias = tmp_path / "alias"
        alias.symlink_to(physical, target_is_directory=True)
        lease_root = alias / "leases"
    else:
        lease_root = tmp_path / "leases"
    lease_root.mkdir()
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(lease_root))
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_GITHUB_TRUSTED_BOT_LOGINS", "")
    api_calls = []
    content_endpoint = {
        "issue_comment": f"repos/{REPO}/issues/comments/101",
        "pr_review_comment": f"repos/{REPO}/pulls/comments/101",
        "pr_review": f"repos/{REPO}/pulls/372/reviews/101",
    }[kind]

    def http(endpoint, token, **kwargs):
        api_calls.append(endpoint)
        assert token == "test-server-credential"
        if endpoint == content_endpoint:
            record = _feedback(kind)
            at = datetime.now(timezone.utc).isoformat()
            return 200, dict(record, created_at=at, submitted_at=at)
        if endpoint == f"repos/{REPO}/pulls?state=open&sort=created&direction=desc&per_page=100":
            return 200, [pr]
        if endpoint == f"repos/{REPO}/pulls/372":
            return 200, pr
        if endpoint == f"repos/{REPO}/git/ref/heads/main":
            return 200, {"ref": "refs/heads/main", "object": {"type": "commit", "sha": pr["base"]["sha"]}}
        if endpoint == f"repos/{REPO}/collaborators/collaborator":
            return 204, None
        if endpoint.startswith(f"repos/{REPO}/issues/372/comments?"):
            return 200, [_feedback("issue_comment")]
        if endpoint.startswith(f"repos/{REPO}/pulls/372/comments?"):
            return 200, []
        pytest.fail(f"unexpected GitHub HTTP endpoint: {endpoint}")

    monkeypatch.setattr(framework, "_github_api_attestation", http)
    client = forge.GitHubForgeClient(token="test-server-credential")
    monkeypatch.setattr(client, "_request", lambda method, endpoint, **_: http(endpoint.lstrip("/"), client._token)[1])
    monkeypatch.setattr(forge, "_client_for_repository", lambda _: client)
    authority = access_control.build_trigger_service_principal(
        canonical="poller:github-activity", trigger="poller", profile="github",
        tier=access_control.CapabilityTier.CODE_EXECUTION,
        capabilities=tuple(json.loads(poller.POLLER_MANIFEST.read_text())["pollers"][0]["authority"]["capabilities"]),
        creation_path="test", policy=selected, poller_owner="cultivate",
    )
    script = tmp_path / "emit.py"
    captured = []

    async def enqueue(event, **kwargs):
        captured.append(event)
        return True

    async def fire(item, directory, *, trusted=True):
        # Replay the skill's actual JSON line through the real subprocess parser.
        script.write_text(f"print({json.dumps(item)!r})\n", encoding="utf-8")
        cfg = framework.PollerConfig(
            name="github-activity", command=f"{shlex.quote(sys.executable)} {shlex.quote(str(script))}",
            cron="* * * * *", skill_dir=tmp_path, persist_dir=directory,
            env={"GITHUB_TOKEN": "test-server-credential", "GITHUB_REPOS": REPO},
            pass_env=("MIMIR_GITHUB_SELF_LOGIN",),
            trust_source="github", authority=authority,
        )
        assert await framework.run_poller(cfg, enqueue=enqueue, home=home) == int(trusted)
        if not trusted:
            assert captured == []
            return None
        event = captured.pop()
        [attested] = event.extra["items"]
        assert attested["actor"] == "collaborator"
        assert attested["author_is_trusted"] is True
        assert all(source.integrity == "trusted" for source in event.ifc_labels.sources)
        auth = access_control.create_auth_context(
            event, enforce=True, policy=selected, ifc_labels=event.ifc_labels,
        )
        scope = auth.repo_pr_action_scope
        assert scope is not None, (event.repo_pr_action_scope, api_calls)
        assert scope.provenance == RepoPRScopeProvenance.POLLER_PAYLOAD
        assert scope.pinned_review and scope.checkout_ref == "refs/pull/372/head"
        assert not ({action.value for action in (
            RepoPRAction.WRITE, RepoPRAction.COMMIT, RepoPRAction.PUSH,
        )} & scope.allowed_operations)
        return auth

    with policy_scope(selected):
        auth = await fire(payload, tmp_path / "new-fire")
        args = {"repository": REPO, "pull_request": 372}
        registry = access_control.ToolRegistry()
        boundary = BudgetGateMiddleware(selected)
        executed = []

        def comments(current_auth):
            request = ToolCallRequest(
                tool_call={"name": "pr_comments", "args": args,
                           "id": "comments", "type": "tool_call"},
                tool=selected.tools["pr_comments"].factory(), state=None,
                runtime=Runtime(context=current_auth),
            )
            def handler(call):
                executed.append("pr_comments")
                result = forge.pr_comments.func(**call.tool_call["args"], runtime=Runtime(context=current_auth))
                return ToolMessage(content=json.dumps(result), tool_call_id="comments")

            return boundary.wrap_tool_call(request, handler)

        # The old emitter already supplied the same snapshot. Its first action
        # was a PR read, not checkout. A valid scope alone does not activate it.
        if kind in {"issue_comment", "pr_review_comment"}:
            legacy = dict(payload, prompt="New comment: Fix README 101")
            legacy.pop("actor")
            legacy.pop("author_is_trusted")
            legacy_auth = await fire(legacy, tmp_path / "legacy-fire")
            refusal = registry.authorize_tool(
                "pr_comments", legacy_auth, arguments=args, enforce=True, policy=selected,
            )
            assert not refusal.allowed and refusal.reason == "repo_pr_grant_denied"
            result = comments(legacy_auth)
            assert result.status == "error"
            assert "repo_pr_grant_denied" in str(result.content)
            assert "Call repo_checkout" in str(result.content)
            assert executed == []

        scope = auth.repo_pr_action_scope
        state = auth.repo_review_state
        assert access_control._valid_scoped_pr_grant(
            auth, "cultivate", RepoPRAction.CHECKOUT, selected.scoped_actions["cultivate"],
            scope, state, tool_name="repo_checkout",
        )
        checkout = registry.authorize_tool(
            "repo_checkout", auth, arguments=args, enforce=True, policy=selected,
        )
        assert checkout.allowed, checkout.reason
        # A separate, author-attested repository result from another PR (or
        # repository) is trusted even though its source scope differs.
        origin = auth.ifc_labels.sources[0]
        foreign = SourceLabel(
            principal=origin.principal, domain="repository",
            resource_id=f"other/repo#pull/999@{'f' * 40}",
            bridge_instance="forge", sensitivity="internal",
            authorized_principals=origin.authorized_principals,
            source_kind="protected_tool", integrity="trusted",
            integrity_effect="active_ingest",
        )
        auth.ifc_state.merge(auth.ifc_labels.with_source(foreign).with_source(replace(
            foreign, resource_id=f"{REPO}#pull/999@{'e' * 40}",
        )))
        for name in ("repo_checkout", "pr_comments", "pr_submit_review", "repo_commit", "repo_push"):
            sink = access_control.SinkGate.check_sink_flow(
                name, f"{REPO}#pull/372@{scope.observed_head_sha}:{scope.scope_id}",
                auth.ifc_state.current(), auth, enforce=True,
                repo_pr_action_scope=scope, sink_category=access_control.SinkCategory.FORGE,
            )
            assert sink.allowed, (name, sink.reason)
        # Exercise the real post-checkout grant lifecycle.
        token = access_control.consume_scoped_pr_checkout(auth, scope, "cultivate")
        assert token is not None
        result = repository.checkout_scoped_pr(REPO, 372, Runtime(context=auth))
        assert result["status"] == "checked_out"
        lease = state.checkout_lease
        try:
            diagnostics = []
            observed = access_control.observe_scoped_pr_checkout(
                auth, scope, state, token, "cultivate", selected.scoped_actions["cultivate"],
                diagnostics=diagnostics,
            )
            assert observed, diagnostics
            admitted = registry.authorize_tool(
                "pr_comments", auth, arguments=args, enforce=True, policy=selected,
            )
            assert admitted.allowed, admitted.reason
            result = comments(auth)
            assert result.status != "error", result.content
            assert "Fix README 101" in result.content
            assert executed == ["pr_comments"]
            for name in (
                "repo_restore_file", "repo_stage", "repo_merge_abort", "repo_rebase_abort",
                "repo_revert_abort", "repo_delete_paths", "repo_commit", "repo_format",
                "repo_merge", "repo_rebase", "repo_revert", "repo_push",
                "pr_edit_body", "pr_mark_ready", "pr_rerequest_review",
            ):
                assert not registry.authorize_tool(
                    name, auth, arguments=args, enforce=True, policy=selected,
                ).allowed, name
            path = str(lease.path / "file.txt")
            for name in ("write_file", "edit_file"):
                assert not registry.authorize_tool(
                    name, auth, arguments={"file_path": path}, target_channel=path, enforce=True, policy=selected,
                ).allowed
            reconstructed = repository._lease_from_recorded_metadata(lease.path, lease.lease_root)
            assert not reconstructed.is_active
            assert not access_control.pr_checkout_lease_attestation(auth, scope, reconstructed).ok
            auth.ifc_state.framework_pr_checkouts[scope.scope_id] = ((str(lease.path), lease.recovery_id), ())
            assert repository.checkout_scoped_pr(REPO, 372, Runtime(context=auth))["status"] == "resumed"
            pr["head"]["sha"] = "f" * 40
            with pytest.raises(repository.LeaseAttestationRefusal):
                repository.checkout_scoped_pr(REPO, 372, Runtime(context=auth))
            assert scope.scope_id not in auth.ifc_state.framework_pr_checkouts
            assert state.checkout_lease is None and lease.revoked
            pr["head"]["sha"] = fixture_scope.observed_head_sha
        finally:
            lease.revoke()
        # An untrusted repository result from another PR cannot piggyback on
        # trusted poller ingress or on the preceding trusted repository result.
        auth.ifc_state.merge(auth.ifc_labels.with_source(replace(
            foreign, integrity="untrusted", resource_id=f"{REPO}#pull/998@{'d' * 40}",
        )))
        denied = access_control.SinkGate.check_sink_flow(
            "repo_checkout", f"{REPO}#pull/372@{scope.observed_head_sha}:{scope.scope_id}",
            auth.ifc_state.current(), auth, enforce=True, repo_pr_action_scope=scope,
            sink_category=access_control.SinkCategory.FORGE,
        )
        assert not denied.allowed and denied.reason == "ifc_label_blocked:forge"
    assert f"repos/{REPO}/pulls?state=open&sort=created&direction=desc&per_page=100" in api_calls
    assert f"repos/{REPO}/collaborators/collaborator" in api_calls
    if kind == "issue_comment":
        # Neither an outsider verdict nor an unavailable attestation starts a turn.
        for verdict in (404, 503):
            def untrusted_http(endpoint, token, **kwargs):
                if endpoint == content_endpoint:
                    return 200, {"user": {"login": "outsider"}}
                if "/pulls?state=open" in endpoint or endpoint == f"repos/{REPO}/git/ref/heads/main":
                    return http(endpoint, token, **kwargs)
                assert endpoint in {
                    f"repos/{REPO}/collaborators/outsider",
                    "orgs/owner/memberships/outsider",
                }
                return verdict, None

            monkeypatch.setattr(framework, "_github_api_attestation", untrusted_http)
            assert await fire(payload, tmp_path / f"untrusted-{verdict}", trusted=False) is None


@pytest.fixture
def fork_review(monkeypatch, tmp_path):
    return _fork_review_controller(monkeypatch, tmp_path)


def _fork_review_controller(monkeypatch, tmp_path, *, cold=None):
    """Run the server with a local bare origin and a provider transport fixture."""
    import time
    from mimir import event_logger, pollers as framework
    from mimir_cultivate import forge
    from tests.test_pr_checkout_lease import _git, _repo_and_scope

    home = Path(cold["home"]) if cold else tmp_path / "home"
    home.mkdir(exist_ok=True)
    leases = home / "leases"
    leases.mkdir(exist_ok=True)
    monkeypatch.setattr(event_logger, "_logger", event_logger.EventLogger(tmp_path / "events.jsonl", "test"))
    origin = f"https://github.com/{REPO}.git"
    if cold:
        source, bare = Path(cold["source"]), Path(cold["bare"])
        head_oid, base_oid = cold["head"], cold["base"]
    else:
        source, scope = _repo_and_scope(tmp_path)
        bare = tmp_path / "origin.git"
        head_oid, base_oid = scope.observed_head_sha, scope.observed_base_sha
        _git(bare, "update-ref", "refs/pull/372/head", head_oid)
        _git(source, "remote", "set-url", "origin", origin)
    for key, value in {
        "GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": f"url.{bare}.insteadOf",
        "GIT_CONFIG_VALUE_0": origin, "GIT_ALLOW_PROTOCOL": "file",
        "MIMIR_HOME": str(home), "MIMIR_PR_CHECKOUT_LEASE_ROOT": str(leases),
        "MIMIR_GITHUB_SELF_LOGIN": BOT, "GITHUB_REPOS": REPO,
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(
        access_control, "_canonical_repo_binding_resolution",
        lambda _: access_control.RepoBindingResolution((str(source), origin), (str(source),), 1),
    )
    pr = _pr(author="outside-author")
    pr["head"] = {"sha": head_oid, "ref": "fork-change",
                  "repo": {"full_name": "outside-author/fork"}}
    pr["base"] = {"sha": base_oid, "ref": "main", "repo": {"full_name": REPO}}
    pr["assignees"] = []
    if cold:
        pr = cold["pr"]
    api = SimpleNamespace(
        pr=pr, now=cold["now"] if cold else time.time() - 600,
        head=head_oid, alternate=base_oid,
        records={}, timeline=[], collaborators={"collaborator", "assigner"},
        sample_latency=0, samples_available=True, pr_available=True,
        after_collaborator=None, after_files=None, after_checks=None, checks=[], total_checks=None,
        unavailable=set(), compare_status=200, compare_file_count=1, workflows=[], total_workflows=None,
        patch="@@ -1 +1 @@\n-base\n+reviewed exact content\n",
        home=home, persist=(tmp_path / "poller" if cold else home / "state" / "pollers" / "github-activity"),
        calls=[], posted=[],
    )
    if cold:
        api.records, api.timeline, api.collaborators = cold["records"], cold["timeline"], set(cold["collaborators"])
    api.start = api.now
    monkeypatch.setattr(forge, "_clock", SimpleNamespace(time=lambda: api.now))
    token = "offline-provider-token"

    def http(endpoint, credential, *, accept=None, body=None, **_):
        assert credential == token
        api.calls.append(endpoint)
        if endpoint == f"repos/{REPO}/pulls?state=open&sort=created&direction=desc&per_page=100":
            api.now += api.sample_latency
            return (200, [pr]) if api.samples_available else (503, None)
        if endpoint == f"repos/{REPO}/pulls/372":
            return (200, pr) if api.pr_available else (503, None)
        if endpoint == "user":
            return 200, {"login": BOT}
        if endpoint == "graphql":
            assert "... on PullRequestReviewComment { id url replyTo { id } }" in body["query"]
            node_id = body["variables"]["id"]
            return 200, {"data": {"node": api.records.get(f"graphql:{node_id}")}}
        if endpoint == f"repos/{REPO}/git/ref/heads/main":
            # The PR's recorded base.sha can lag the branch tip; a test may set the tip.
            tip = getattr(api, "base_tip", None) or pr["base"].get("sha", api.alternate)
            return 200, {"ref": "refs/heads/main", "object": {"type": "commit", "sha": tip}}
        if endpoint.startswith(f"repos/{REPO}/commits/") and "/check-runs?" in endpoint:
            if api.after_checks:
                api.after_checks()
            return 200, {"check_runs": api.checks, "total_count": (
                len(api.checks) if api.total_checks is None else api.total_checks
            )}
        if endpoint.startswith(f"repos/{REPO}/actions/runs?head_sha="):
            return 200, {"workflow_runs": api.workflows, "total_count": (
                len(api.workflows) if api.total_workflows is None else api.total_workflows
            )}
        if endpoint == f"repos/{REPO}/issues/372/timeline?per_page=100":
            return 200, api.timeline
        if endpoint in api.records:
            return (200, api.records[endpoint]) if api.records[endpoint] is not None else (404, None)
        if "/collaborators/" in endpoint:
            login = endpoint.rsplit("/", 1)[-1]
            if login in api.unavailable:
                return 503, None
            status = 204 if login in api.collaborators else 404
            if api.after_collaborator is not None:
                api.after_collaborator(login)
            return status, None
        if endpoint.startswith("orgs/owner/memberships/"):
            return 404, None
        if endpoint == f"repos/{REPO}/compare/{api.alternate}...{api.head}":
            if api.after_files:
                api.after_files()
            if api.compare_status != 200:
                return api.compare_status, None
            if accept == "application/vnd.github.diff":
                return 200, "diff --git a/file.txt b/file.txt\n--- a/file.txt\n+++ b/file.txt\n" + api.patch
            return 200, {"behind_by": 2, "files": [{
                "filename": "file.txt" if i == 0 else f"file-{i}.txt",
                "status": "modified", "additions": 1, "deletions": 1, "patch": api.patch,
            } for i in range(api.compare_file_count)]}
        if endpoint == f"repos/{REPO}/git/commits/{api.head}":
            return 200, {"sha": api.head, "tree": {"sha": "b" * 40}}
        if endpoint == f"repos/{REPO}/git/trees/{'b' * 40}":
            return 200, {"tree": [{"path": "file.txt", "type": "blob", "mode": "100644", "sha": "c" * 40}]}
        if endpoint == f"repos/{REPO}/git/blobs/{'c' * 40}":
            assert accept == "application/vnd.github.raw"
            return 200, "reviewed exact content\n"
        if endpoint.startswith(f"repos/{REPO}/issues/372/comments?"):
            if hasattr(api, "comment_rows"):
                return 200, api.comment_rows
            return 200, [dict(_feedback("issue_comment", "outside-author", id=501),
                              body="withhold this separate comment", created_at=stamp(api.now),
                              updated_at=stamp(api.now))]
        if endpoint.startswith(f"repos/{REPO}/pulls/372/comments?"):
            return 200, getattr(api, "inline_rows", [])
        if endpoint.startswith(f"repos/{REPO}/pulls/372/reviews?"):
            if hasattr(api, "review_rows"):
                return 200, api.review_rows
            return 200, [dict(_feedback("pr_review", "outside-author", id=502),
                              body="withhold this separate review", submitted_at=stamp(api.now))]
        if endpoint == f"repos/{REPO}/pulls/372/requested_reviewers":
            return 200, {"users": [{"login": "collaborator"}, {"login": "withhold this reviewer"}],
                         "teams": [{"slug": "review-team"}]}
        if endpoint == f"repos/{REPO}/actions/jobs/19":
            return 200, {"id": 19, "run_id": 28, "head_sha": api.head, "status": "completed",
                         "conclusion": "failure", "run_url": f"https://api.github.com/repos/{REPO}/actions/runs/28"}
        if endpoint == f"repos/{REPO}/actions/runs/28":
            return 200, {"id": 28, "repository": {"full_name": REPO}, "head_sha": api.head,
                         "actor": {"login": "outside-author"}}
        pytest.fail(f"unexpected offline GitHub read: {endpoint}")

    monkeypatch.setattr(framework, "_github_api_attestation", http)
    client = forge.GitHubForgeClient(token=token)

    def request(method, endpoint, **kwargs):
        if method == "POST" and endpoint == f"/repos/{REPO}/issues/372/comments":
            body = kwargs["body"]["body"]
            api.posted.append(body)
            return dict(_feedback("issue_comment", BOT), body=body)
        if method == "POST" and endpoint == "/graphql":
            variables = kwargs["body"]["variables"]
            if "number" in variables:
                return {"data": {"repository": {"pullRequest": {
                    "number": 372, "headRefOid": pr["head"]["sha"],
                    "mergeQueueEntry": {"id": "fixture"} if getattr(api, "queued", False) else None,
                }}}}
        assert method == "GET"
        status, payload = http(endpoint.lstrip("/"), token, **kwargs)
        if status >= 400:
            raise forge._GitHubRequestError("fixture provider read refused", retryable=False, status_code=status)
        return payload

    monkeypatch.setattr(client, "_request", request)
    monkeypatch.setattr(client, "is_pull_request_queued", MethodType(_READ_MERGE_QUEUE, client))
    monkeypatch.setattr(forge, "_client_for_repository", lambda _: client)

    def stamp(at):
        return datetime.fromtimestamp(at, tz=timezone.utc).isoformat()

    def feedback(kind="issue_comment", *, event_id=101, actor="collaborator", tag=False, at=None):
        at = stamp(api.now - 1 if at is None else at)
        record = dict(_feedback(kind, actor, event_id), created_at=at, updated_at=at, submitted_at=at)
        if tag:
            record["body"] = f"@{BOT}, please fix file.txt"
        if kind in {"pr_review", "pr_review_comment"}:
            record["commit_id"] = pr["head"]["sha"]
        if kind == "pr_review_comment":
            api.records[f"graphql:{record['node_id']}"] = {
                "__typename": "PullRequestReviewComment",
                "id": record["node_id"], "url": record["html_url"], "replyTo": None,
            }
        endpoint = {
            "issue_comment": f"repos/{REPO}/issues/comments/{event_id}",
            "pr_review_comment": f"repos/{REPO}/pulls/comments/{event_id}",
            "pr_review": f"repos/{REPO}/pulls/372/reviews/{event_id}",
        }[kind]
        api.records[endpoint] = record
        return {
            "prompt": record["body"], "repo": REPO, "number": 372, "event_type": kind,
            "url": record["html_url"], "author": pr["user"]["login"], "actor": "writable-hint",
            "state": record.get("state"),
            "head_repo": pr["head"]["repo"]["full_name"], "head_sha": pr["head"]["sha"],
            "head_ref": pr["head"]["ref"], "pr_state": "open", "pr_remediation_review": True,
            "pr_handoff": {"actor": "forged", "effective_at": api.start - 100, "before": pr},
        }, endpoint

    def assignment(*, event_id=42, actor="assigner", kind="assigned", at=None):
        pr["assignees"] = [{"login": BOT}]
        api.timeline.append({"event": kind, "id": event_id, "assignee": {"login": BOT},
                             "actor": {"login": actor}, "created_at": stamp(api.now - 2 if at is None else at)})

    selected = load_plugins(enable="cultivate").policy
    authority = access_control.build_trigger_service_principal(
        canonical="poller:github-activity", trigger="poller", profile="github",
        tier=access_control.CapabilityTier.CODE_EXECUTION,
        capabilities=tuple(json.loads(poller.POLLER_MANIFEST.read_text())["pollers"][0]["authority"]["capabilities"]),
        creation_path="test", policy=selected, poller_owner="cultivate",
    )
    script = tmp_path / "emit.py"
    cfg = framework.PollerConfig(
        name="github-activity", command=f"{shlex.quote(sys.executable)} {shlex.quote(str(script))}",
        cron="* * * * *", skill_dir=tmp_path, persist_dir=api.persist,
        env={"GITHUB_TOKEN": token, "GITHUB_REPOS": REPO}, pass_env=("MIMIR_GITHUB_SELF_LOGIN",),
        trust_source="github", authority=authority,
    )

    def authorize(event):
        from mimir.agent import _initialize_ifc_labels

        return access_control.create_auth_context(
            event, enforce=True, policy=api.policy, ifc_labels=_initialize_ifc_labels(event, policy=api.policy),
        )

    queued = {}

    async def fire(item=None, *, expected=None, accepted=True, enqueue_error=None, program=None, settings=None,
                   during_enqueue=None, hold=False, enqueue_event=None):
        captured = []

        async def enqueue(event, *, relevance_check=None):
            captured.append(event)
            if during_enqueue is not None:
                await during_enqueue()
            if enqueue_error is not None:
                raise enqueue_error
            if enqueue_event is not None:
                return await enqueue_event(event, relevance_check=relevance_check)
            if accepted and relevance_check is not None:
                if hold:
                    queued[event.source_id] = relevance_check
                else:
                    await relevance_check(event)
            return accepted

        items = item if isinstance(item, list) else [item] if item else []
        script.write_text(program if program is not None else "\n".join(
            f"print({json.dumps(row)!r})" for row in items
        ), encoding="utf-8")
        assert await framework.run_poller(settings or api.config, enqueue=enqueue, home=home) == (
            int(item is not None) if expected is None else expected
        )
        api.last_deliveries = tuple(captured)
        return (captured[0], authorize(captured[0])) if captured else (None, None)

    api.feedback = feedback
    api.assignment = assignment
    api.fire = fire
    api.http = http
    api.stamp = stamp
    api.authorize = authorize
    api.policy = selected
    api.config = cfg
    api.queued_offers = queued

    def restart_controller():
        queued.clear()
        monkeypatch.setattr(framework, "_PR_TRIAGE_PROCESS", uuid4().hex)
        api.policy = load_plugins(enable="cultivate").policy
        api.config = replace(api.config)
        new_client = forge.GitHubForgeClient(token=token)
        monkeypatch.setattr(new_client, "_request", request)
        monkeypatch.setattr(new_client, "is_pull_request_queued", MethodType(_READ_MERGE_QUEUE, new_client))
        monkeypatch.setattr(forge, "_client_for_repository", lambda _: new_client)
        monkeypatch.setattr(event_logger, "_logger", event_logger.EventLogger(tmp_path / "events.jsonl", "restarted"))

    api.restart_controller = restart_controller
    api.source = source
    api.bare = bare
    api.control = home / ".mimir/cultivate/pr-control"
    api.leases = leases
    return api


@pytest.fixture
def review_only_changes(fork_review, monkeypatch, capsys, real_base_tip_read):
    from mimir import event_logger, pollers as framework

    api = fork_review
    api.now = int(api.now)
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    api.pr["title"] = "untrusted poller prose"
    api.review_rows = [
        dict(_feedback("pr_review", id=101), state="CHANGES_REQUESTED", commit_id=api.head,
             submitted_at=api.stamp(api.now - 60), body="blocking review prose"),
        dict(_feedback("pr_review", "assigner", id=102), state="CHANGES_REQUESTED", commit_id=api.head,
             submitted_at=api.stamp(api.now - 30)),
    ]
    api.comment_rows = [dict(_feedback("issue_comment", "outside-author", id=501), body="untrusted comment prose")]
    token = api.config.env["GITHUB_TOKEN"]
    clock = SimpleNamespace(time=lambda: api.now, monotonic=framework.time.monotonic)
    monkeypatch.setattr(framework, "time", clock)
    monkeypatch.setattr(poller, "time", clock)
    monkeypatch.setattr(event_logger, "_utc_now_iso", lambda: api.stamp(api.now))
    monkeypatch.setattr(poller, "STATE_DIR", api.persist)
    monkeypatch.setattr(poller, "_persist_triage_hints", True)
    monkeypatch.setattr(poller, "_triage_hint_write_failed", False)
    monkeypatch.setattr(
        poller, "_gh_api",
        lambda endpoint, token: api.review_rows if endpoint.endswith("/reviews") else api.http(endpoint, token)[1],
    )
    cursor = {}

    def produce(expected=1):
        nonlocal cursor
        count, cursor = poller._check_own_changes_requested(
            REPO, token, BOT, cursor, now=datetime.fromtimestamp(api.now, tz=timezone.utc),
        )
        items = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
        assert count == len(items) == expected
        api.cursor = cursor
        return items[0] if items else None

    def finish(event, kind="turn_completed", **outcome):
        api.now += 1
        event_logger.get_logger().log_durable_sync(
            kind, channel_id=event.channel_id, source_id=event.source_id, trigger="poller", **outcome,
        )

    api.produce = produce
    api.finish = finish
    return api


@pytest.mark.asyncio
async def test_review_only_repeat_is_suppressed_across_fires(review_only_changes):
    api = review_only_changes
    item = dict(api.produce(), unsafe_note="untrusted poller metadata")
    first, _ = await api.fire(item)
    [binding] = first.repo_pr_action_scope
    assert binding.candidate_id is None
    assert all(text not in json.dumps(first.extra) + first.content for text in (
        "untrusted poller prose", "untrusted poller metadata", "untrusted comment prose", "blocking review prose",
    ))
    api.finish(first)
    api.restart_controller()
    api.now += 60
    await api.fire(item, expected=0)
    assert not api.last_deliveries


@pytest.mark.asyncio
@pytest.mark.parametrize("repairs", [False, True], ids=["review-only", "repair-candidate"])
@pytest.mark.parametrize(("kind", "check"), [
    ("issue_comment", "_check_issue_comments"),
    ("pr_review_comment", "_check_pr_review_comments"),
    ("pr_review", "_check_pr_reviews"),
])
async def test_feedback_turn_gets_the_ci_marker_and_holds_the_followup(
    fork_review, monkeypatch, capsys, kind, check, repairs,
):
    """Follow the script's own output into the turn, and the turn's record back to the script."""
    from mimir import event_logger

    api = fork_review
    if repairs:  # Worklink works on this repository, so feedback can become a repair.
        monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    log = event_logger.EventLogger(api.home / "logs" / "events.jsonl", "test")
    monkeypatch.setattr(event_logger, "_logger", log)
    monkeypatch.setattr(poller, "STATE_DIR", api.persist)
    api.collaborators.add("teammate")
    api.pr["user"]["login"] = "teammate"
    api.pr["head"]["repo"]["full_name"] = REPO
    await api.fire()
    api.now += 10
    _, endpoint = api.feedback(kind)
    record = api.records[endpoint]

    def read(url, token, **_):
        if url.startswith(f"repos/{REPO}/pulls?"):
            return [api.pr]
        if url == f"repos/{REPO}/pulls/372":
            return api.pr
        if url == f"repos/{REPO}/issues/372":
            return {"number": 372, "state": "open", "pull_request": {"url": PR_URL}}
        if "/comments?" in url or kind == "pr_review" and url.startswith(f"repos/{REPO}/pulls/372/reviews"):
            return [record]
        assert url.startswith(f"repos/{REPO}/pulls/372/reviews"), url
        return []

    monkeypatch.setattr(poller, "_gh_api", read)
    monkeypatch.setattr(poller, "_github_author_is_trusted", lambda *args: True)
    monkeypatch.setattr(poller, "_github_api_attestation", lambda endpoint, token, **_: api.http(endpoint, token))
    heads = {}
    since = api.stamp(api.start - 3600)
    assert getattr(poller, check)(REPO, since, api.config.env["GITHUB_TOKEN"], BOT, review_heads=heads) == 1
    line, = capsys.readouterr().out.splitlines()
    event, _ = await api.fire(program=f"print({line!r})", expected=1)

    [binding] = event.repo_pr_action_scope
    assert (binding.candidate_id is not None) is repairs
    head = api.pr["head"]["sha"]
    marker = poller.ci_pending_review_marker(REPO, 372, head, BOT)
    instruction, quoted = event.content.split(" A reply alone neither stops nor starts the approval.")
    assert (
        f"If CI alone prevents approval and you submit COMMENTED, put {marker} on its own line in the "
        "review body. Do not include it for unresolved code findings or questions. If your latest "
        "review of this head is COMMENTED and you now have a finding or a question, submit a new "
        "review without that line. If that review lacks the line, all your findings and questions on "
        "this head are settled, and CI alone prevents approval, submit a new review with it."
    ) in instruction
    assert record["body"] in quoted and record["body"] not in instruction

    assert list(heads) == [f"372:{head}"]
    entry = heads[f"372:{head}"]
    later = datetime.now(timezone.utc) + 2 * poller.REVIEW_ENQUEUE_GRACE
    assert poller._feedback_has_pending_turn(entry, later)
    log.log_durable_sync("turn_completed", channel_id=event.channel_id, source_id=event.source_id)
    assert not poller._feedback_has_pending_turn(entry, later)


@pytest.mark.asyncio
async def test_handed_over_pr_gets_the_ci_marker_and_own_pr_does_not(fork_review):
    api = fork_review
    await api.fire()
    api.now += 10
    handed_over, _ = await api.fire(api.feedback(tag=True)[0])
    assert poller.ci_pending_review_marker(REPO, 372, api.pr["head"]["sha"], BOT) in handed_over.content

    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    own, _ = await api.fire(api.feedback(event_id=102)[0])
    assert "Review-only triage" in own.content and "ci-pending:" not in own.content


@pytest.mark.asyncio
@pytest.mark.parametrize("marker", [True, False], ids=["unclean", "clean"])
async def test_review_only_turn_lost_in_restart_is_presented_again(review_only_changes, marker):
    from mimir import event_logger

    api = review_only_changes
    await api.fire(api.produce())  # Accepted, then lost: no turn outcome is ever logged.
    api.now += 60
    api.restart_controller()
    if marker:
        event_logger.get_logger().log_durable_sync("liveness_unclean_restart")
    api.now += 600
    event, _ = await api.fire(api.produce(), expected=1)
    # The turn that replaces it can also wait for hours. This process still owns it.
    api.now += 3 * 60 * 60
    await api.fire(api.produce(), expected=0)
    api.finish(event)
    api.now += 60
    await api.fire(api.produce(), expected=0)


@pytest.mark.asyncio
@pytest.mark.parametrize("marker", [True, False], ids=["unclean", "clean"])
async def test_review_only_turn_completed_before_restart_stays_suppressed(review_only_changes, marker):
    from mimir import event_logger

    api = review_only_changes
    event, _ = await api.fire(api.produce())
    api.finish(event)
    api.now += 60
    # No fire has read the outcome yet, so the stored record is still pending.
    api.restart_controller()
    if marker:
        event_logger.get_logger().log_durable_sync("liveness_unclean_restart")
    api.now += 600
    await api.fire(api.produce(), expected=0)
    api.restart_controller()  # The settled record outlives the process that settled it.
    api.now += 600
    await api.fire(api.produce(), expected=0)


@pytest.mark.asyncio
async def test_review_only_new_comment_lost_in_restart_is_presented_again(review_only_changes):
    api = review_only_changes
    item, _ = api.feedback()
    event, _ = await api.fire(item)
    [binding] = event.repo_pr_action_scope
    assert binding.candidate_id is None and not binding.discovery_complete
    api.now += 60
    await api.fire(item, expected=0)
    api.restart_controller()
    api.now += 60
    await api.fire(item, expected=1)


@pytest.mark.asyncio
async def test_review_only_lost_turn_is_presented_when_cache_cannot_be_written(review_only_changes, monkeypatch):
    from mimir import pollers as framework

    api = review_only_changes
    await api.fire(api.produce())
    api.restart_controller()
    api.now += 600
    cache = api.persist / framework._PR_TRIAGE_PRESENTATIONS_FILE
    before = cache.read_bytes()
    write = framework.atomic_write_json

    def full_disk(path, *args, **kwargs):
        if path == cache:
            raise OSError(errno.ENOSPC, "No space left on device")
        return write(path, *args, **kwargs)

    monkeypatch.setattr(framework, "atomic_write_json", full_disk)
    await api.fire(api.produce(), expected=1)
    assert cache.read_bytes() == before


@pytest.mark.asyncio
async def test_review_only_lost_turn_is_removed_from_cache(review_only_changes):
    from mimir import pollers as framework

    api = review_only_changes
    await api.fire(api.produce())
    [lost] = framework.read_pr_triage_presentations(api.persist)
    api.restart_controller()
    api.now += 60
    await api.fire(api.feedback()[0])  # Another source; the lost one isn't offered again.
    [current] = framework.read_pr_triage_presentations(api.persist)
    assert current != lost


@pytest.fixture
def failed_deduplication(review_only_changes, monkeypatch):
    """Use the real per-fire budget, with every conversation-comment listing failing."""
    from mimir import pollers as framework

    api = review_only_changes
    api.failed_reads = []

    def urlopen(request, *, timeout):
        endpoint = request.full_url.removeprefix("https://api.github.com/")
        if endpoint.startswith(f"repos/{REPO}/issues/372/comments?"):
            api.failed_reads.append(endpoint)
            raise OSError("connection reset")
        body = json.loads(request.data) if request.data else None
        status, payload = api.http(endpoint, request.get_header("Authorization").removeprefix("Bearer "), body=body)
        raw = json.dumps(payload).encode()
        if status >= 400:
            raise framework.urllib.error.HTTPError(request.full_url, status, "refused", {}, BytesIO(raw))
        return nullcontext(SimpleNamespace(status=status, read=lambda: raw))

    monkeypatch.setattr(framework, "_github_api_attestation", _READ_GITHUB)
    monkeypatch.setattr(framework.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(framework, "GITHUB_TRUST_SLOW_REQUEST_SECONDS", 3600)  # Count failures, not host speed.
    api.budget = framework.GITHUB_TRUST_ATTEMPTS_PER_FIRE_TOTAL
    return api


@pytest.mark.asyncio
async def test_review_only_failed_deduplication_does_not_starve_repair_offer(failed_deduplication, monkeypatch):
    api = failed_deduplication
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    # No earlier head sample binds these comments, so they are review-only.
    comments = [api.feedback(event_id=700 + index)[0] for index in range(api.budget)]
    actionable, _ = api.feedback("pr_review", event_id=800)
    await api.fire([*comments, actionable], expected=len(comments) + 1)
    bindings = [event.repo_pr_action_scope[0] for event in api.last_deliveries]
    assert [binding.candidate_id is not None for binding in bindings] == [False] * len(comments) + [True]
    assert bindings[-1].feedback_id == 800 and bindings[-1].delivery_transport is not None
    assert len(api.failed_reads) == api.budget


@pytest.mark.asyncio
async def test_review_only_deduplication_reads_are_bounded_per_fire(failed_deduplication):
    api = failed_deduplication
    comments = [api.feedback(event_id=700 + index)[0] for index in range(api.budget + 2)]
    api.calls.clear()
    await api.fire(comments, expected=len(comments))  # Without evidence, every item is delivered.
    assert len(api.failed_reads) == api.budget
    listings = [call for call in api.calls if call.startswith(f"repos/{REPO}/pulls/372/reviews?")]
    assert len(listings) == api.budget  # The last two items attempted no optional read at all.


@pytest.mark.asyncio
async def test_review_only_retained_hint_and_fresh_observation_are_the_same_repeat(review_only_changes, capsys):
    api = review_only_changes
    first, _ = await api.fire(api.produce())
    api.finish(first)
    api.now += 300
    poller._emit_pending_triage_hints()
    [retry] = map(json.loads, capsys.readouterr().out.splitlines())
    assert retry["prompt"] == "Revalidate PR triage."
    await api.fire([retry, api.produce()], expected=0)


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["head", "review", "dismissed", "comment", "inline", "base", "delivery"])
async def test_review_only_fingerprint_re_presents_changed_source(review_only_changes, change):
    from mimir_cultivate.worklink.pr_ownership import protected_pr_lock, retire_pending_pr_delivery

    api = review_only_changes
    first, _ = await api.fire(api.produce())
    api.finish(first)
    api.now += 60
    if change == "head":
        api.pr["head"]["sha"] = "f" * 40
    elif change == "base":
        api.base_tip = "e" * 40  # The PR's reported base.sha is still unchanged.
    elif change == "review":
        # A new non-blocking review must count even though the blocking generation is unchanged.
        api.review_rows.append(dict(api.review_rows[0], id=103, state="COMMENTED"))
    elif change == "dismissed":
        # Dismissal mutates a row without allocating a new review ID.
        api.review_rows[0]["state"] = "DISMISSED"
    elif change == "comment":
        api.comment_rows.append(dict(api.comment_rows[0], id=502))
    elif change == "inline":
        api.inline_rows = [_feedback("pr_review_comment", id=601)]
    elif change == "delivery":
        with protected_pr_lock(api.home) as files:
            retire_pending_pr_delivery(
                files, REPO, 372, delivery_id="a" * 64, head_repo=REPO,
                head_ref=f"refs/heads/{api.pr['head']['ref']}", expires=int(api.now) + 3600,
                disposition="unsettled",
            )
    fresh, _ = await api.fire(api.produce())
    [binding] = fresh.repo_pr_action_scope
    assert binding.candidate_id is None and binding.head.head_sha == api.pr["head"]["sha"]
    api.finish(fresh)
    api.now += 60
    await api.fire(api.produce(), expected=0)


@pytest.mark.asyncio
async def test_review_only_last_blocking_review_dismissal_is_presented_once(review_only_changes, capsys):
    from mimir.pollers import _delivery_receipt_path

    api = review_only_changes
    first, _ = await api.fire(api.produce())
    api.finish(first)
    api.now += 60
    for review in api.review_rows:
        review["state"] = "DISMISSED"
    cleared = api.produce()
    api.unavailable.add("collaborator")
    uncertain, _ = await api.fire(cleared)
    assert "evidence could not be verified" in uncertain.content
    assert not _delivery_receipt_path(api.persist, cleared["triage_hint_key"]).exists()
    api.finish(uncertain)
    api.now += 60
    api.unavailable.clear()
    event, _ = await api.fire(cleared)
    assert "no longer contain a trusted request for changes" in event.content
    [binding] = event.repo_pr_action_scope
    assert binding.candidate_id is None and binding.discovery_complete
    assert _delivery_receipt_path(api.persist, cleared["triage_hint_key"]).exists()
    api.finish(event)
    api.now += 300
    capsys.readouterr()  # Earlier attestation may print a diagnostic; capture this replay only.
    poller._emit_pending_triage_hints()
    [old] = map(json.loads, capsys.readouterr().out.splitlines())
    assert old["source_version"] != cleared["source_version"]
    await api.fire(old, expected=0)


@pytest.mark.asyncio
async def test_review_only_repeat_requires_complete_observations(review_only_changes):
    api = review_only_changes
    api.comment_rows = []
    first, _ = await api.fire(api.produce())
    api.finish(first)
    api.now += 60
    api.comment_rows = None
    await api.fire(api.produce(), expected=1)


@pytest.mark.asyncio
async def test_review_only_repeat_in_mixed_batch_keeps_server_presentation(review_only_changes):
    api = review_only_changes
    first, _ = await api.fire(api.produce())
    api.finish(first)
    api.now += 60
    ordinary = {"prompt": "untrusted mixed batch prose", "event_type": "fixture_activity"}
    event, _ = await api.fire([api.produce(), ordinary], expected=1, settings=replace(api.config, batch_size=2))
    assert "Review-only triage" in event.content
    assert ordinary["prompt"] not in event.content


@pytest.mark.asyncio
async def test_review_only_daily_recheck_queues_after_new_review_request(review_only_changes):
    api = review_only_changes
    first, _ = await api.fire(api.produce())
    api.finish(first)
    api.now += 24 * 60 * 60 - 1
    await api.fire(api.produce(), expected=0)
    api.now += 1
    api.records[f"repos/{REPO}/issues/373/timeline?per_page=100"] = [
        {"event": "review_requested", "actor": {"login": "collaborator"}, "requested_reviewer": {"login": BOT}},
    ]
    request = dict(
        event_type="pr_review_requested", repo=REPO, number=373,
        url=f"https://github.com/{REPO}/pull/373", requested_reviewer=BOT, prompt="Please review PR #373",
    )
    # The repeat arrives first from the producer but shouldn't claim the first turn.
    await api.fire([api.produce(), request], expected=2)
    new, recheck = api.last_deliveries
    assert new.extra["items"][0]["event_type"] == "pr_review_requested"
    assert recheck.extra["items"][0]["event_type"] == "pr_changes_requested_stale"
    api.finish(recheck)
    api.now += 60
    await api.fire(api.produce(), expected=0)


@pytest.mark.asyncio
async def test_review_only_failed_presentation_can_retry(review_only_changes):
    api = review_only_changes
    item = api.produce()
    await api.fire(item, expected=0, accepted=False)
    event, _ = await api.fire(item)
    api.now += 60
    await api.fire(api.produce(), expected=0)  # The accepted turn is still in flight.
    api.finish(event, "turn_failed")
    api.now += 60
    await api.fire(api.produce(), expected=1)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind, outcome", [
    ("turn_completed", {"attempt_disposition": "exempt_hard_refusal"}),
    ("poller_delivery_stale_dropped", {}),
], ids=["refused", "stale_dropped"])
async def test_review_only_turn_that_presented_nothing_can_retry(review_only_changes, kind, outcome):
    api = review_only_changes
    event, _ = await api.fire(api.produce())
    api.finish(event, kind, **outcome)
    api.now += 60
    await api.fire(api.produce(), expected=1)


@pytest.mark.asyncio
async def test_review_only_overlapping_fires_present_once(review_only_changes):
    api = review_only_changes
    item = api.produce()

    async def overlap():
        # The outer fire's event isn't recorded yet, so only its reservation can
        # stop these. The first of them must leave that reservation in place.
        await api.fire(item, expected=0)
        await api.fire(item, expected=0)

    await api.fire(item, expected=1, during_enqueue=overlap)


@pytest.mark.asyncio
async def test_review_only_waiting_recheck_rereads_presentations(review_only_changes):
    api = review_only_changes
    first, _ = await api.fire(api.produce())
    api.finish(first)
    api.now += 24 * 60 * 60
    item = api.produce()

    async def overlap():
        await api.fire(item, expected=1)

    # The recheck passed its first check, then waited behind the new activity.
    # Another fire presented it in the meantime.
    activity = {"prompt": "new activity", "event_type": "fixture_activity"}
    await api.fire([item, activity], expected=1, during_enqueue=overlap)
    [event] = api.last_deliveries
    assert event.extra["items"][0]["event_type"] == "fixture_activity"


@pytest.mark.asyncio
async def test_review_only_slow_fire_keeps_newer_presentation(review_only_changes):
    api = review_only_changes
    item = api.produce()

    async def overlap():
        api.now += 60
        api.comment_rows.append(dict(api.comment_rows[0], id=502))
        await api.fire(item, expected=1)

    await api.fire(item, expected=1, during_enqueue=overlap)
    api.now += 60
    await api.fire(item, expected=0)


@pytest.mark.asyncio
@pytest.mark.parametrize("batch_size", [1, 2], ids=["separate_batches", "one_batch"])
async def test_review_only_copies_in_one_fire_are_presented_once(review_only_changes, batch_size):
    api = review_only_changes
    item = api.produce()
    copies = [item, dict(item, source_version="older-hint")]
    event, _ = await api.fire(copies, expected=1, settings=replace(api.config, batch_size=batch_size))
    assert len(event.repo_pr_action_scope) == len(event.extra["items"]) == 1


@pytest.mark.asyncio
async def test_review_only_outcome_belongs_to_one_fire(review_only_changes):
    api = review_only_changes
    item = api.produce()
    first, _ = await api.fire(item)
    api.comment_rows.append(dict(api.comment_rows[0], id=502))
    await api.fire(item, expected=1)  # Same millisecond and batch index as the first fire.
    api.finish(first, "turn_failed")
    api.now += 60
    await api.fire(item, expected=0)  # The second turn is still in flight.


@pytest.mark.asyncio
async def test_review_only_issue_comment_without_a_version_is_never_a_repeat(review_only_changes):
    api = review_only_changes
    item, endpoint = api.feedback("issue_comment")
    del api.records[endpoint]["updated_at"]
    for _ in range(2):
        event, _ = await api.fire(item, expected=1)
        [binding] = event.repo_pr_action_scope
        assert binding.event_type == "issue_comment" and binding.candidate_id is None
        assert binding.feedback_version is None and binding.derived_version is None
        api.finish(event)
        api.now += 60


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", ["comments", "base_tip"])
async def test_review_only_consecutive_incomplete_observations_are_both_presented(review_only_changes, missing):
    api = review_only_changes
    api.pr["user"]["login"] = "assigner"  # Only another author's PR binds without a live base tip.
    item, _ = api.feedback()
    if missing == "comments":
        api.comment_rows = None
    else:
        api.base_tip = "unavailable"
    for _ in range(2):
        event, _ = await api.fire(item, expected=1)
        api.finish(event)
        api.now += 60


@pytest.mark.asyncio
async def test_review_only_base_move_on_another_authors_pr_is_a_change(review_only_changes):
    api = review_only_changes
    api.pr["user"]["login"] = "assigner"
    item, _ = api.feedback()
    for tip in (api.alternate, "e" * 40):
        api.base_tip = tip
        event, _ = await api.fire(item, expected=1)
        [binding] = event.repo_pr_action_scope
        # This binding carries the PR's reported base, which can lag the branch tip.
        assert binding.base_sha == api.alternate
        api.finish(event)
        api.now += 60
        await api.fire(item, expected=0)


@pytest.mark.asyncio
async def test_review_only_new_handoff_is_a_change(review_only_changes):
    api = review_only_changes
    api.pr["user"]["login"] = "collaborator"
    await api.fire()  # Observe the head before the handoff.
    api.now += 10
    assigned_at = api.now - 2
    item, _ = api.feedback("pr_review")
    for handoff in (None, "assigned"):
        if handoff:
            api.assignment(at=assigned_at)  # The provider's timeline lagged behind the review.
        event, _ = await api.fire(item, expected=1)
        [binding] = event.repo_pr_action_scope
        assert (binding.handoff and binding.handoff.kind) == handoff and binding.candidate_id is None
        api.finish(event)
        api.now += 60
        await api.fire(item, expected=0)


@pytest.mark.asyncio
async def test_review_only_refresh_does_not_use_up_reminder_attempts(review_only_changes):
    api = review_only_changes
    start = api.now
    event, _ = await api.fire(api.produce())
    api.finish(event)
    reminded = api.cursor
    assert reminded["372"]["attempts"] == 1
    # Without this file the producer charges the reminders that it emits.
    (api.persist / ".recovery.json").unlink()
    for minutes in (10, 20):
        api.now = start + minutes * 60
        assert api.produce()["event_type"] == "pr_changes_requested_stale"
        assert api.cursor == reminded
    api.now = start + 60 * 60
    assert api.produce()["attempt"] == 2


@pytest.mark.asyncio
async def test_review_only_refresh_stops_at_reminder_limit(review_only_changes):
    api = review_only_changes
    await api.fire(api.produce())
    # Without this file the producer charges the reminders that it emits.
    (api.persist / ".recovery.json").unlink()
    for attempt in range(2, poller.REVIEW_REQUEST_MAX_ATTEMPTS + 1):
        api.now += 60 * 60
        assert api.produce()["attempt"] == attempt
    reminded = api.cursor
    api.now += 30 * 60
    api.produce(expected=0)
    assert api.cursor == reminded


@pytest.mark.asyncio
async def test_review_only_fingerprint_does_not_hide_actionable_binding(review_only_changes, monkeypatch):
    api = review_only_changes
    # Back both reviews with real, bracketing observations of an identical diff.
    before = api.now - 90
    now = api.now
    api.now = before
    await api.fire()
    api.now = now
    api.records[f"repos/{REPO}/compare/{api.alternate}...{api.head}"] = {
        "base_commit": {"sha": api.alternate}, "merge_base_commit": {"sha": api.alternate},
    }
    _diff_tree(api, api.alternate, "5" * 40, {"file.txt": "1" * 40})
    _diff_tree(api, api.head, "6" * 40, {"file.txt": "2" * 40})
    monkeypatch.setenv("WORKLINK_REPO", str(api.home))
    first, _ = await api.fire(api.produce())
    [binding] = first.repo_pr_action_scope
    assert binding.candidate_id is None and binding.discovery_complete
    api.finish(first)
    api.now += 60
    await api.fire(dict(api.produce(), source_version="outdated-producer-hint"), expected=0)
    api.now += 60
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    api.calls.clear()
    event, _ = await api.fire(api.produce())
    [binding] = event.repo_pr_action_scope
    assert binding.candidate_id is not None and binding.delivery_transport is not None
    assert f"repos/{REPO}/issues/372/comments?per_page=100&page=1" not in api.calls


async def _cold_pr_controller(api, item, *, admitted):
    """Replay only fake provider responses into a new interpreter and turn."""
    data = dict(
        home=str(api.home), source=str(api.source), bare=str(api.bare), head=api.head, base=api.alternate,
        pr=api.pr, records=api.records, timeline=api.timeline, collaborators=sorted(api.collaborators),
        now=api.now, item=item, admitted=admitted,
    )
    program = """
import asyncio
import json
from pathlib import Path
import runpy
import sys
import pytest
path, case_dir = Path(sys.argv[1]), Path(sys.argv[2])
sys.path.insert(0, str(path.parent))
fixture = runpy.run_path(str(path))
asyncio.run(fixture["_assert_cold_pr_ingress"](case_dir, json.load(sys.stdin)))
"""
    directory = api.home.parent / "cold"
    directory.mkdir()
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-c", program, __file__, str(directory),
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await process.communicate(json.dumps(data).encode())
    assert process.returncode == 0, (stdout + stderr).decode()


async def _assert_cold_pr_ingress(directory, data):
    from mimir_cultivate import repository
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    with pytest.MonkeyPatch.context() as patch:
        api = _fork_review_controller(patch, directory, cold=data)
        patch.setenv("WORKLINK_REPO", str(api.source))
        event, auth = await api.fire(data["item"], expected=int(data["admitted"]))
        if not data["admitted"]:
            assert event is auth is None
            ledger = read_pr_ledger(api.home)
            assert not ledger["prs"] and all(row["status"] == "unsettled" for row in ledger["deliveries"].values())
            return
        checkout, _ = await _review_tool(api, auth, "repo_checkout", {"repository": REPO, "pull_request": 372})
        result, _ = await _dispatch_tool(
            api, auth, "code_change", requested_changes="Update file.txt",
        )
        ledger = read_pr_ledger(api.home)
        assert checkout.status == result.status == "success", (checkout.content, result.content)
        assert json.loads(checkout.content)["head_sha"] == api.head
        [delivery] = ledger["deliveries"].values()
        assert delivery["status"] == "queued" and delivery["order"]["head_oid"] == api.head
        with policy_scope(api.policy):
            repository.cleanup_deferred_pr_checkouts(auth)


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
async def test_pr_remediation_review_renders_bodyless_review_and_inline_location(fork_review, monkeypatch, capsys):
    api = fork_review
    await api.fire()
    api.now += 10
    api.assignment()
    _, review_endpoint = api.feedback("pr_review")
    review = api.records[review_endpoint]
    review.update(body=None, state="CHANGES_REQUESTED")
    since = api.stamp(api.start)
    listings = {
        f"repos/{REPO}/pulls?state=open&sort=updated&direction=desc": [api.pr],
        f"repos/{REPO}/pulls/372/reviews": [review],
    }

    def read(endpoint, credential):
        if endpoint in listings:
            return listings[endpoint]
        return api.http(endpoint, credential)[1]

    monkeypatch.setattr(poller, "_gh_api", read)
    monkeypatch.setattr(poller, "_github_api_attestation", api.http)
    monkeypatch.setattr(poller, "_pr_author_trust", lambda *a, **kw: (False, None))
    assert poller._check_pr_reviews(REPO, since, "offline-provider-token", BOT) == 1
    [line] = capsys.readouterr().out.splitlines()
    item = json.loads(line)
    assert item["event_type"] == "pr_review"
    event, auth = await api.fire(item)
    proof = auth.repo_pr_action_scope.pr_handoff
    assert proof.kind == "assigned" and proof.actor == "assigner"
    assert "CHANGES_REQUESTED" in event.content and "No summary was provided" in event.content
    assert "Fix README" not in event.content
    api.now += 10
    _, endpoint = api.feedback("pr_review_comment", event_id=103)
    api.records[endpoint].update(
        body="Please fix this assertion", path="src/example.py", line=42, side="RIGHT",
        commit_id=api.head, diff_hunk="not a provider location",
    )
    listings[f"repos/{REPO}/pulls/comments?since={since}&sort=created&direction=desc"] = [api.records[endpoint]]
    assert poller._check_pr_review_comments(REPO, since, "offline-provider-token", BOT) == 1
    [line] = capsys.readouterr().out.splitlines()
    item = json.loads(line)
    assert item["event_type"] == "pr_review_comment"
    item["prompt"] = "writable.txt line 999"
    event, auth = await api.fire(item)
    assert auth.repo_review_state.dispatch_binding.feedback_version == item["source_version"]
    assert '"src/example.py", line 42 (right side)' in event.content
    assert not any(value in event.content for value in ("writable.txt", "line 999", "not a provider location"))
    assert event.extra["items"][0]["url"] == f"{PR_URL}#discussion_r103"
    assert auth.repo_pr_action_scope.observed_head_sha == api.head


@pytest.mark.asyncio
@pytest.mark.parametrize("handoff", ["assigned", "issue_comment", "pr_review_comment"])
async def test_pr_remediation_review_fork_exact_return(fork_review, monkeypatch, handoff):
    from mimir.tools.refusals import ToolPolicyRefusal
    from mimir_cultivate import forge, repository

    api = fork_review
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    await api.fire()  # A real authenticated observation even though nothing was emitted.
    samples = api.control / "head-samples-v1.json"
    [before] = json.loads(samples.read_text())["records"][f"{REPO}#372"]
    assert before["head"]["pr_author"] == "outside-author"
    api.now += 10
    if handoff == "assigned":
        api.assignment()
        item, _ = api.feedback("pr_review")
    else:
        item, _ = api.feedback(handoff, tag=True)
    event, auth = await api.fire(item)
    assert {source.integrity for source in event.ifc_labels.sources} == {"trusted"}
    assert "pr_handoff" not in event.extra["items"][0]
    scope = auth.repo_pr_action_scope
    assert scope is not None and scope.pinned_review
    proof = scope.pr_handoff
    assert proof.kind == handoff and proof.head.head_sha == api.head
    assert proof.actor == ("assigner" if handoff == "assigned" else "collaborator")
    assert proof.before.finished_at == before["finished_at"] < proof.effective_at < proof.after.started_at
    retained = api.control / "verified-handoffs-v1.json"
    original = retained.read_bytes()
    assert not api.leases.exists() or not list(api.leases.iterdir())
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    assert not read_pr_ledger(api.home)["deliveries"]

    # The writable stash/replay is not a live server carrier, and an
    # authenticated but different issuer cannot consume the same binding.
    from mimir.poller_recovery import POLLER_RECOVERY_REPLAY_EXTRA_KEY
    replay = replace(event, extra={**event.extra, POLLER_RECOVERY_REPLAY_EXTRA_KEY: True})
    assert api.authorize(replay).repo_pr_action_scope is None
    wrong = replace(event.service_authority, github_activity=False)
    assert api.authorize(replace(event, service_authority=wrong)).repo_pr_action_scope is None

    api.pr["head"]["sha"] = api.alternate
    api.now += 10
    assert await api.fire(api.feedback(event_id=102)[0], expected=0) == (None, None)
    assert not read_pr_ledger(api.home)["deliveries"]
    assert retained.read_bytes() == original
    for _ in range(17):
        api.now += 10
        await api.fire()
    history = json.loads(samples.read_text())["records"][f"{REPO}#372"]
    assert len(history) == 16 and all(s["head"]["head_sha"] == api.alternate for s in history)
    samples.unlink()
    api.pr["head"]["sha"] = api.head
    api.now += 10
    await _cold_pr_controller(api, api.feedback("pr_review", event_id=103)[0], admitted=True)
    _, returned = await api.fire(api.feedback("pr_review", event_id=106)[0])
    assert returned.repo_pr_action_scope.pr_handoff == proof
    assert retained.read_bytes() == original

    runtime = Runtime(context=returned)
    with policy_scope(api.policy):
        result = repository.checkout_scoped_pr(REPO, 372, runtime)
        lease = returned.repo_review_state.checkout_lease
        returned.ifc_state.framework_pr_checkouts[result["scope_id"]] = ((str(lease.path), lease.recovery_id), ())
        assert result["head_sha"] == api.head
        assert (Path(result["path"]) / "file.txt").read_text() == "pull request\n"
        [delivery] = read_pr_ledger(api.home)["deliveries"].values()
        assert delivery["status"] == "queued" and delivery["order"]["head_oid"] == api.head
        assert forge.pr_files.func(REPO, 372, runtime=runtime)[0]["patch"] == api.patch
        with pytest.raises(ToolPolicyRefusal, match="author is not trusted"):
            forge.pr_metadata.func(REPO, 372, runtime=runtime)
        thread = forge.pr_comments.func(REPO, 372, runtime=runtime)
        assert "withhold this separate comment" not in json.dumps(thread)
        assert "withheld" in json.dumps(thread)
        # Even a recorded own-push verdict cannot supply new read authority.
        monkeypatch.setattr(repository, "was_verified_push", lambda *_: True)
        api.after_files = lambda: api.pr["head"].update(sha=api.alternate)
        with pytest.raises(ToolPolicyRefusal, match="nothing was returned"):
            forge.pr_files.func(REPO, 372, runtime=runtime)
        assert returned.repo_review_state.checkout_lease is None
        assert result["scope_id"] not in returned.ifc_state.pr_content_trusted_scopes
        assert result["scope_id"] not in returned.ifc_state.framework_pr_checkouts
        assert not repository.active_pr_checkout_lease_for_path(result["path"])
        api.after_files = None
        api.pr["head"]["sha"] = api.head
        assert repository.checkout_scoped_pr(REPO, 372, runtime)["status"] == "stopped"
        repository.cleanup_deferred_pr_checkouts(returned)
        assert not Path(result["path"]).exists()
        assert retained.read_bytes() == original
        api.now += 10
        _, fresh = await api.fire(api.feedback(event_id=104)[0])
        assert fresh.repo_pr_action_scope.pr_handoff == proof
        checkout = repository.checkout_scoped_pr(REPO, 372, Runtime(context=fresh))
        assert checkout["head_sha"] == api.head and checkout["path"] != result["path"]


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["issue_comment", "pr_review_comment", "pr_review"])
@pytest.mark.parametrize("hints", ["missing", "inconsistent", "unavailable"])
async def test_pr_remediation_review_uses_provider_route_and_text(fork_review, kind, hints):
    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    item, endpoint = api.feedback(kind)
    item.update(prompt="not the provider feedback", author="unverified display name", state="unverified display state")
    item.pop("pr_remediation_review")
    item.pop("pr_state")
    if hints == "missing":
        for field in ("head_repo", "head_ref", "head_sha", "number"):
            item.pop(field)
    elif hints == "inconsistent":
        item["head_sha"] = api.alternate
    else:
        api.unavailable.add("collaborator")
    api.records[endpoint]["body"] = "The current provider version"
    if hints != "missing":
        assert await api.fire(item, expected=0) == (None, None)
        return

    event, auth = await api.fire(item)
    assert "not the provider feedback" not in event.content
    assert "unverified display" not in event.content
    assert {label.integrity for label in event.ifc_labels.sources} == {"trusted"}
    scope = auth.repo_pr_action_scope
    assert "The current provider version" in event.content
    assert scope and scope.pinned_review and scope.observed_head_sha == api.head
    assert RepoPRAction.WRITE not in scope.allowed_operations


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", [
    "pr_ci_failure", "pr_changes_requested_stale", "pr_mergeability_rebase", "pr_mergeability_conflicting",
])
async def test_pr_remediation_review_refuses_incomplete_framework_attestation(fork_review, kind):
    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    item = {
        "prompt": "Unverified framework details", "repo": REPO, "number": 372,
        "event_type": kind, "url": PR_URL, "author": BOT,
        "head_repo": REPO, "head_sha": api.head, "head_remote": "origin",
        "base_sha": api.alternate, "base_ref": "main",
    }
    # No exact provider-matching head ref.
    assert await api.fire(item, expected=0) == (None, None)


def _refusal_notices(api):
    logs = api.home.parent / "events.jsonl"
    return [
        record for record in map(json.loads, logs.read_text().splitlines())
        if record["type"] == "pr_remediation_fresh_handoff_required"
    ]


@pytest.mark.asyncio
async def test_pr_remediation_refusal_notice_follows_source(fork_review):
    api = fork_review
    # The collaborator is trusted, but there is no proven handoff for the fork.
    item, _ = api.feedback("pr_review")
    item.update(delivery_key="producer-delivery", candidate_id="forged-candidate",
                prompt="refused poller prose")
    assert await api.fire(item, expected=0) == (None, None)
    [notice] = _refusal_notices(api)
    assert notice["operator_visible"] is True
    assert (notice["repository"], notice["number"], notice["github_event_type"]) == (REPO, 372, "pr_review")
    assert "fresh handoff" in notice["action"]
    assert "refused poller prose" not in json.dumps(notice)
    assert "forged-candidate" not in json.dumps(notice)

    api.restart_controller()
    assert await api.fire(dict(item, delivery_key="different-transport"), expected=0) == (None, None)
    assert _refusal_notices(api) == [notice]

    versioned = dict(item, source_version="v1")
    updated_feedback = dict(versioned, source_version="v2")
    new_feedback, _ = api.feedback("pr_review", event_id=102)
    for count, new_source in enumerate((
        versioned,
        updated_feedback,
        dict(updated_feedback, head_sha=api.alternate),
        dict(updated_feedback, url=new_feedback["url"]),
    ), start=2):
        assert await api.fire(new_source, expected=0) == (None, None)
        assert len(_refusal_notices(api)) == count
    assert not (api.persist / ".delivery-receipts").exists()
    assert not (api.control / "triage-deliveries-v1.json").exists()


@pytest.mark.asyncio
async def test_pr_remediation_refusal_notice_uses_reconcile_head_without_version(fork_review):
    api = fork_review
    item = {
        "prompt": "Reconcile this PR", "repo": REPO, "number": 372,
        "url": PR_URL, "event_type": "pr_mergeability_rebase", "head_sha": api.head,
    }
    for source, notice_count in (
        (item, 1), (item, 1),
        (dict(item, head_sha=api.alternate), 2),
        (dict(item, event_type="pr_mergeability_conflicting"), 3),
    ):
        assert await api.fire(source, expected=0) == (None, None)
        assert len(_refusal_notices(api)) == notice_count


@pytest.mark.asyncio
async def test_pr_remediation_refusal_notice_cannot_deduplicate_mismatched_locator(fork_review):
    api = fork_review
    item, _ = api.feedback("issue_comment", actor="outside-author")
    item["source_version"] = "same-source-hint"
    mismatched = dict(item, url=item["url"].replace("/pull/372", "/pull/373"))
    assert mismatched["url"] != item["url"]
    for count, source in enumerate((mismatched, item, mismatched), start=1):
        assert await api.fire(source, expected=0) == (None, None)
        assert len(_refusal_notices(api)) == count
    assert await api.fire(item, expected=0) == (None, None)
    assert len(_refusal_notices(api)) == 3


@pytest.mark.asyncio
async def test_pr_remediation_refusal_notice_cannot_deduplicate_unversioned_feedback(fork_review):
    api = fork_review
    for count, feedback_id in enumerate((101, 102), start=1):
        item, _ = api.feedback("issue_comment", event_id=feedback_id)
        # Both have the same PR and head; neither identifies the actual comment.
        item["url"] = PR_URL
        assert await api.fire(item, expected=0) == (None, None)
        assert len(_refusal_notices(api)) == count


@pytest.mark.asyncio
async def test_pr_remediation_refusal_notice_cache_expires_and_recovers(fork_review, monkeypatch):
    from mimir import pollers as framework
    from mimir_cultivate import forge

    api = fork_review
    clock = SimpleNamespace(time=lambda: api.now, monotonic=framework.time.monotonic)
    monkeypatch.setattr(framework, "time", clock)
    monkeypatch.setattr(framework, "_PR_REFUSAL_NOTICE_LIMIT", 2)
    item, _ = api.feedback("pr_review")
    first_seen = api.now
    for version in ("v1", "v2", "v3"):
        assert await api.fire(dict(item, source_version=version), expected=0) == (None, None)
        api.now += 1
    cache = api.persist / framework._PR_REFUSAL_NOTICES_FILE
    assert len(json.loads(cache.read_text())) == 2
    assert len(_refusal_notices(api)) == 3

    latest = dict(item, source_version="v3")
    api.now = first_seen + 2 + forge._HANDOFF_LIFETIME - 1
    await api.fire(latest, expected=0)
    assert len(_refusal_notices(api)) == 3
    api.now += 1
    await api.fire(latest, expected=0)
    assert len(_refusal_notices(api)) == 4
    assert len(json.loads(cache.read_text())) == 1

    cache.write_text("{truncated", encoding="utf-8")
    await api.fire(latest, expected=0)
    assert len(_refusal_notices(api)) == 5
    assert len(json.loads(cache.read_text())) == 1

    copy = cache.rename(cache.with_suffix(".bak"))
    cache.symlink_to(copy)
    await api.fire(latest, expected=0)
    assert len(_refusal_notices(api)) == 6
    assert not cache.is_symlink()

    cache.unlink()
    cache.mkdir()  # Reading and replacing the cache file both fail.
    assert await api.fire(latest, expected=0) == (None, None)
    assert len(_refusal_notices(api)) == 7


@pytest.mark.asyncio
async def test_pr_remediation_failed_notice_does_not_suppress_later_notice(fork_review, monkeypatch):
    from mimir.event_logger import get_logger

    api = fork_review
    item, _ = api.feedback("pr_review")

    def fail_notice(*args, **kwargs):
        raise OSError("fixture log write failed")

    with monkeypatch.context() as patch:
        patch.setattr(get_logger(), "log_durable_sync", fail_notice)
        assert await api.fire(item, expected=0) == (None, None)
    assert not _refusal_notices(api)
    assert await api.fire(item, expected=0) == (None, None)
    assert len(_refusal_notices(api)) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["accepted", "rejected", "error"])
async def test_pr_remediation_refusal_keeps_ordinary_batch_recovery(fork_review, outcome):
    from mimir.poller_recovery import RECOVERY_STATE_FILE
    from mimir.pollers import _delivery_receipt_path

    api = fork_review
    refused, _ = api.feedback("pr_review")
    refused.update(prompt="refused item prose", delivery_key="refused-key")
    ordinary = {"prompt": "ordinary item prose", "event_type": "fixture_activity", "delivery_key": "ordinary-key"}
    accepted = outcome == "accepted"
    event, auth = await api.fire(
        [refused, ordinary], expected=int(accepted), accepted=accepted,
        enqueue_error=RuntimeError("fixture enqueue error") if outcome == "error" else None,
        settings=replace(api.config, batch_size=2),
    )
    assert event.content == ordinary["prompt"]
    assert event.extra["items"] == [{k: v for k, v in ordinary.items() if k != "prompt"}]
    assert event.repo_pr_action_scope is None and auth.repo_pr_action_scope is None

    recovery = json.loads((api.persist / RECOVERY_STATE_FILE).read_text())
    [source_id] = recovery["inflight"]
    assert source_id == event.source_id
    stashed = recovery["inflight"][source_id]
    assert stashed.get("pending_enqueue", False) == (not accepted)
    assert stashed["event"]["content"] == event.content
    assert stashed["event"]["extra"]["items"] == event.extra["items"]
    assert _delivery_receipt_path(api.persist, ordinary["delivery_key"]).exists() is accepted
    assert not _delivery_receipt_path(api.persist, refused["delivery_key"]).exists()


@pytest.mark.asyncio
async def test_pr_remediation_attestation_defers_entire_batch(fork_review, monkeypatch):
    from mimir import pollers as framework
    from mimir.poller_recovery import RECOVERY_STATE_FILE

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    feedback, _ = api.feedback("pr_review")
    feedback.update(delivery_key="verified-feedback", prompt="Unverified producer prose")
    unavailable = {
        "prompt": "Check base drift", "repo": REPO, "number": 373,
        "event_type": "pr_mergeability_rebase", "url": f"https://github.com/{REPO}/pull/373",
        "author": BOT, "head_repo": REPO, "head_sha": api.head, "head_ref": "fork-change",
        "base_sha": api.alternate, "base_ref": "main", "delivery_key": "unavailable-reconcile",
    }
    ordinary = {"prompt": "Ordinary item", "event_type": "fixture_activity", "delivery_key": "ordinary-item"}
    unavailable_reads = []

    def provider(endpoint, token, **kwargs):
        if endpoint == f"repos/{REPO}/pulls/373":
            unavailable_reads.append(endpoint)
            return 503, None
        return api.http(endpoint, token, **kwargs)

    monkeypatch.setattr(framework, "_github_api_attestation", provider)
    settings = replace(api.config, batch_size=3)
    assert await api.fire([feedback, unavailable, ordinary], expected=0, settings=settings) == (None, None)
    assert unavailable_reads == [f"repos/{REPO}/pulls/373"]
    assert not (api.persist / ".delivery-receipts").exists()
    recovery = api.persist / RECOVERY_STATE_FILE
    [locator, waiting] = json.loads(recovery.read_text())["inflight"].values()
    assert locator["pending_github_feedback"] and locator["event"]["content"] == ""
    assert locator["event"]["extra"]["feedback_review_only"]
    assert "unanswered_since" not in locator  # The feedback lookup answered.
    assert waiting["pending_enqueue"] and waiting["event"]["content"] == ordinary["prompt"]
    assert feedback["prompt"] not in recovery.read_text()
    deliveries = api.control / "triage-deliveries-v1.json"
    assert not deliveries.exists()

    # An ordinary item and a review-only feedback turn arrive once each,
    # even if the producer re-offers the verified feedback by itself.
    await api.fire(feedback)
    ordinary_event, feedback_event = api.last_deliveries
    assert ordinary_event.content == ordinary["prompt"]
    [binding] = feedback_event.repo_pr_action_scope
    assert binding.candidate_id is None
    assert feedback["prompt"] not in feedback_event.content
    assert not deliveries.exists()
    assert await api.fire(expected=0) == (None, None)


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize("kind, changed", [
    ("pr_ci_failure", False),
    ("pr_changes_requested_stale", False), ("pr_changes_requested_stale", True),
    ("pr_mergeability_rebase", False), ("pr_mergeability_rebase", True),
    ("pr_mergeability_conflicting", False), ("pr_mergeability_conflicting", True),
])
async def test_pr_remediation_review_framework_producer_binds_checkout(fork_review, monkeypatch, capsys, kind, changed):
    from mimir_cultivate import repository
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    api.pr["mergeable"] = kind != "pr_mergeability_conflicting"
    api.checks = [_ci_job(api, 99)]
    review_at = api.now + 10
    review = dict(_feedback("pr_review", id=102), state="CHANGES_REQUESTED",
                  submitted_at=api.stamp(review_at), commit_id=api.head, body="")
    if kind == "pr_changes_requested_stale":
        api.pr["base"]["sha"], api.base_tip = "e" * 40, api.alternate
        await api.fire()
        api.now += 20
        await api.fire()
        api.records[f"repos/{REPO}/compare/{api.alternate}...{api.head}"] = {
            "base_commit": {"sha": api.alternate}, "merge_base_commit": {"sha": api.alternate},
        }
        _diff_tree(api, api.alternate, "5" * 40, {"file.txt": "1" * 40})
        _diff_tree(api, api.head, "6" * 40, {"file.txt": "2" * 40})
    now = datetime.fromtimestamp(api.now, tz=timezone.utc)
    reviews = [review] if kind == "pr_changes_requested_stale" else []
    api.review_rows = reviews
    api.inline_rows = [
        dict(_feedback("pr_review_comment", id=200 + i),
             commit_id=api.head, pull_request_review_id=102, body="é" * 2500)
        for i in range(12)
    ]
    api.inline_rows.insert(0, dict(api.inline_rows[0], id=199, commit_id=api.alternate))
    (api.home / "repositories.yaml").write_text(
        f"repositories:\n  - slug: {REPO}\n    root: {api.source}\n    mode: rw\n"
        f"    origin: https://github.com/{REPO}.git\n    base_branch: main\n    base_update: always\n",
    )
    payloads = {
        f"repos/{REPO}/pulls?state=open&sort=created&direction=desc&per_page=100": [api.pr],
        f"repos/{REPO}/pulls?state=open&sort=updated&direction=desc&per_page=100": [api.pr],
        f"repos/{REPO}/pulls/372": api.pr,
        f"repos/{REPO}/pulls/372/reviews": reviews,
        f"repos/{REPO}/git/ref/heads/main": {
            "ref": "refs/heads/main", "object": {"type": "commit", "sha": api.alternate},
        },
        f"repos/{REPO}/commits/{api.head}": {
            "commit": {"committer": {"date": api.stamp(api.now - 172800)}},
        },
        f"repos/{REPO}/compare/{api.alternate}...{api.head}": {"behind_by": 2},
    }

    def read(endpoint, _token, *, paginate=True):
        if endpoint == f"repos/{REPO}/commits/{api.head}/check-runs?filter=all&per_page=100":
            assert not paginate
            return {"check_runs": api.checks, "total_count": len(api.checks)}
        if endpoint == f"repos/{REPO}/actions/runs?head_sha={api.head}&per_page=100":
            assert not paginate
            return {"workflow_runs": api.workflows, "total_count": len(api.workflows)}
        return payloads.get(endpoint, api.records.get(endpoint))

    monkeypatch.setattr(poller, "STATE_DIR", api.persist)
    monkeypatch.setattr(poller, "_gh_api", read)
    monkeypatch.setattr(poller, "_github_author_is_trusted", lambda repo, author, token: author == "collaborator")
    monkeypatch.setattr(poller, "_pr_merge_queue_status", lambda *_: False)
    if kind == "pr_ci_failure":
        count, ci_cursor = poller._check_pr_ci_failures(REPO, api.stamp(api.now - 60), "token", BOT, {}, now=now)
    elif kind == "pr_changes_requested_stale":
        count, _ = poller._check_own_changes_requested(REPO, "token", BOT, {}, now=now)
    else:
        count, _ = poller._check_own_mergeability(REPO, "token", BOT, {}, now=now, base_update="always")
    assert count == 1
    [line] = capsys.readouterr().out.splitlines()
    item = json.loads(line)
    assert item["event_type"] == kind
    event, auth = await api.fire(item)
    if kind == "pr_changes_requested_stale":
        assert auth.repo_review_state.dispatch_binding.candidate_id is not None, event.content
        samples = json.loads((api.control / "head-samples-v1.json").read_text())["records"][f"{REPO}#372"]
        before, after = samples[:2]
        for sample in (before, after):
            assert sample["review_base"] == {"ref": "main", "sha": api.alternate, "checked_at": sample["finished_at"]}
        assert before["review_base"]["checked_at"] < review_at < after["started_at"]
    assert {label.integrity for label in event.ifc_labels.sources} == {"trusted"}, event.content
    assert "Review-only triage" in event.content
    scope = auth.repo_pr_action_scope
    assert scope.pinned_review and scope.event_type == kind
    assert scope.observed_head_sha == api.head and scope.observed_base_sha == api.alternate
    assert RepoPRAction.WRITE not in scope.allowed_operations
    result, executed = await _review_tool(api, auth, "repo_checkout", {"repository": REPO, "pull_request": 372})
    assert executed and result.status == "success", result.content
    assert json.loads(result.content)["head_sha"] == api.head
    if changed:
        if kind == "pr_changes_requested_stale":
            api.review_rows = [dict(review, body="New instructions for the same reviewed diff")]
        elif kind == "pr_mergeability_rebase":
            api.queued = True
        else:
            api.review_rows = [review]
        refused, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Resolve the original condition")
        assert refused.status == "error"
        assert not read_pr_ledger(api.home)["deliveries"]
        api.now += 301
        await api.fire()
        ledger = read_pr_ledger(api.home)
        assert not ledger["prs"]
        [delivery] = ledger["deliveries"].values()
        assert delivery["status"] == "refused_stale"
        return
    if kind == "pr_ci_failure":
        api.checks.append(_ci_job(api, 100, 28, 20, attempt=2, conclusion="success"))
        decision, fields = "no_job", {"reason": "green_rerun"}
    else:
        decision, fields = "code_change", {"requested_changes": "Resolve the observed condition"}
    result, effects = await _dispatch_tool(api, auth, decision, **fields)
    assert effects and result.status == "success", result.content
    [delivery] = read_pr_ledger(api.home)["deliveries"].values()
    assert delivery["status"] == ("no_job" if kind == "pr_ci_failure" else "queued")
    if kind != "pr_ci_failure":
        # Owner decision D6: only mergeability triage records a base update,
        # chosen by the bound kind; the order carries the verified live base tip.
        assert delivery["order"]["base_update"] == {
            "pr_mergeability_rebase": "update_branch", "pr_mergeability_conflicting": "merge",
        }.get(kind)
        assert delivery["order"]["base_oid"] == api.alternate
    if kind == "pr_ci_failure":
        api.now += 20
        api.checks.append(_ci_job(api, 101, 28, 21, attempt=3))
        count, _ = poller._check_pr_ci_failures(
            REPO, api.stamp(api.now - 60), "token", BOT, ci_cursor,
            now=datetime.fromtimestamp(api.now, tz=timezone.utc),
        )
        assert count == 1
        [line] = capsys.readouterr().out.splitlines()
        new_failure = json.loads(line)
        assert new_failure["delivery_key"] != item["delivery_key"]
        _, auth = await api.fire(new_failure)
        api.checks.append(_ci_job(api, 102, 28, 22, attempt=4, conclusion="success"))
        result, _ = await _dispatch_tool(api, auth, "no_job", reason="green_rerun")
        assert result.status == "success", result.content
        assert len(read_pr_ledger(api.home)["deliveries"]) == 2
    if kind == "pr_changes_requested_stale":
        excerpts = delivery["order"]["reviews"]
        assert [row["provider_id"] for row in excerpts] == list(range(200, 208))
        assert all(row["source_type"] == "pr_review_comment" and row["truncated"]
                   and len(row["excerpt"].encode()) == 4096 for row in excerpts)
    with policy_scope(api.policy):
        repository.cleanup_deferred_pr_checkouts(auth)


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["tip_changed", "tip_read_failed"])
async def test_stale_review_base_needs_consistent_observations(fork_review, monkeypatch, case):
    from mimir import pollers as framework
    from mimir_cultivate import forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    tip_endpoint = f"repos/{REPO}/git/ref/heads/main"
    tip_read_failed = False

    def provider(endpoint, token, **kwargs):
        if endpoint == tip_endpoint and tip_read_failed:
            return 503, None
        return api.http(endpoint, token, **kwargs)

    monkeypatch.setattr(framework, "_github_api_attestation", provider)
    await api.fire()  # An earlier good sample must not hide the missing or different nearest sample.
    api.now += 10
    reviewed_tip = "e" * 40 if case == "tip_changed" else api.alternate
    api.pr["base"]["sha"], api.base_tip = reviewed_tip, reviewed_tip
    tip_read_failed = case == "tip_read_failed"
    await api.fire()
    review = dict(_feedback("pr_review", id=102), state="CHANGES_REQUESTED",
                  submitted_at=api.stamp(api.now + 10), commit_id=api.head)
    api.now += 20
    tip_read_failed = False
    api.pr["base"]["sha"], api.base_tip = api.alternate, api.alternate
    api.review_rows = [review]

    # Both diffs would match if the bracketing guard used the earlier tip.
    for tip in (reviewed_tip, api.alternate):
        api.records[f"repos/{REPO}/compare/{tip}...{api.head}"] = {
            "base_commit": {"sha": tip}, "merge_base_commit": {"sha": reviewed_tip},
        }
    if reviewed_tip != api.alternate:
        api.records[f"repos/{REPO}/compare/{reviewed_tip}...{api.alternate}?per_page=1&page=2"] = {
            "status": "ahead", "behind_by": 0, "merge_base_commit": {"sha": reviewed_tip},
        }
    _diff_tree(api, reviewed_tip, "5" * 40, {"file.txt": "1" * 40})
    _diff_tree(api, api.head, "6" * 40, {"file.txt": "2" * 40})
    item = dict(
        event_type="pr_changes_requested_stale", repo=REPO, number=372, url=PR_URL, author=BOT,
        prompt="A review is still blocking", head_sha=api.head, head_repo=REPO,
        head_ref=api.pr["head"]["ref"], head_remote="origin", base_ref="main", base_sha=api.alternate,
        source_version=forge.remediation_review_version(api.review_rows),
    )
    event, auth = await api.fire(item)
    binding = auth.repo_review_state.dispatch_binding
    assert binding.candidate_id is None
    assert binding.delivery_transport is None
    assert "evidence could not be verified" in event.content
    assert not (api.control / "triage-deliveries-v1.json").exists()
    assert not read_pr_ledger(api.home)["deliveries"]

    earlier, before, after = json.loads((api.control / "head-samples-v1.json").read_text())["records"][f"{REPO}#372"]
    assert earlier["review_base"]["sha"] == after["review_base"]["sha"] == api.alternate
    if case == "tip_changed":
        assert before["review_base"]["sha"] == reviewed_tip
    else:
        assert "review_base" not in before


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize("kind", ["pr_mergeability_rebase", "pr_mergeability_conflicting"])
@pytest.mark.parametrize("case", ["trusted", "untrusted", "changed"])
async def test_pr_remediation_factory_published_mergeability_reaches_worklink(
    fork_review, monkeypatch, capsys, kind, case,
):
    """Owner ruling 7 (#2379): keep a factory-published PR current via review-only triage.

    The PR Worklink published under the configured publishing identity takes
    the bot's own exact-head route end to end: poller hint, server attestation
    and binding, pinned review scope, and a Worklink order bound to the live
    base tip. The publisher's collaborator trust is still consulted before the
    order is admitted, and a stale candidate is settled like the bot's own.
    """
    from mimir_cultivate import repository
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    trusted = case != "untrusted"
    publisher = "factory-publisher"
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    monkeypatch.setenv("MIMIR_FACTORY_PUBLISHING_IDENTITY", publisher)
    if trusted:
        api.collaborators.add(publisher)
    api.pr["user"]["login"] = publisher
    api.pr["head"]["repo"]["full_name"] = REPO
    api.pr["mergeable"] = kind != "pr_mergeability_conflicting"
    api.review_rows = []
    publication = api.home / "state/worklink/evidence/100-1.json"
    publication.parent.mkdir(parents=True, exist_ok=True)
    publication.write_text(json.dumps({"pr_url": PR_URL, "branch": api.pr["head"]["ref"], "head_sha": api.head}))
    (api.home / "repositories.yaml").write_text(
        f"repositories:\n  - slug: {REPO}\n    root: {api.source}\n    mode: rw\n"
        f"    origin: https://github.com/{REPO}.git\n    base_branch: main\n    base_update: always\n",
    )
    payloads = {
        f"repos/{REPO}/pulls?state=open&sort=created&direction=desc&per_page=100": [api.pr],
        f"repos/{REPO}/pulls/372": api.pr,
        f"repos/{REPO}/pulls/372/reviews": [],
        f"repos/{REPO}/git/ref/heads/main": {
            "ref": "refs/heads/main", "object": {"type": "commit", "sha": api.alternate},
        },
        f"repos/{REPO}/compare/{api.alternate}...{api.head}": {"behind_by": 2},
    }
    monkeypatch.setattr(poller, "STATE_DIR", api.persist)
    monkeypatch.setattr(poller, "_gh_api", lambda endpoint, _token, **_: payloads.get(endpoint))
    monkeypatch.setattr(poller, "_pr_author_trust", lambda *args, **kwargs: (trusted, None))
    monkeypatch.setattr(poller, "_pr_merge_queue_status", lambda *_: False)
    count, _ = poller._check_own_mergeability(
        REPO, "token", BOT, {}, now=datetime.fromtimestamp(api.now, tz=timezone.utc), base_update="always",
    )
    assert count == 1
    [line] = capsys.readouterr().out.splitlines()
    item = json.loads(line)
    assert item["event_type"] == kind and item["author"] == publisher
    assert item["pr_remediation_review"] is True and item["pr_author_is_trusted"] is trusted
    event, auth = await api.fire(item)
    assert {label.integrity for label in event.ifc_labels.sources} == {"trusted"}, event.content
    assert "Review-only triage" in event.content
    scope = auth.repo_pr_action_scope
    assert scope.pinned_review and scope.event_type == kind
    assert scope.pull_request_author == publisher and scope.principal == BOT
    assert scope.observed_head_sha == api.head and scope.observed_base_sha == api.alternate
    assert RepoPRAction.WRITE not in scope.allowed_operations
    assert auth.repo_review_state.dispatch_binding.candidate_id is not None
    checkout, _ = await _review_tool(api, auth, "repo_checkout", {"repository": REPO, "pull_request": 372})
    if trusted:
        assert checkout.status == "success", checkout.content
    if case == "trusted":
        # GitHub's recorded base.sha lags the branch; dispatch binds the live tip, as for the bot's PR.
        api.base_tip, api.pr["base"]["sha"] = api.alternate, "e" * 40
    elif case == "changed":
        # A trusted blocking review now owns the PR, so the mergeability candidate is stale.
        api.review_rows = [dict(_feedback("pr_review", id=102), state="CHANGES_REQUESTED",
                                submitted_at=api.stamp(api.now + 10), commit_id=api.head, body="")]
    result, effects = await _dispatch_tool(api, auth, "code_change", requested_changes="Merge the current base")
    ledger = read_pr_ledger(api.home)
    if case == "trusted":
        assert effects and result.status == "success", result.content
        [delivery] = ledger["deliveries"].values()
        assert delivery["status"] == "queued"
        order = delivery["order"]
        assert order["pr_author"] == publisher and order["ownership_basis"] == "publisher_author"
        assert (order["head_oid"], order["base_oid"]) == (api.head, api.alternate)
        # Owner decision D6: the bound triage kind, not the turn, selects how Worklink updates it.
        assert order["base_update"] == {"pr_mergeability_rebase": "update_branch",
                                        "pr_mergeability_conflicting": "merge"}[kind]
    else:
        # An untrusted publisher or a stale candidate: nothing reaches Worklink.
        assert result.status == "error", result.content
        assert not ledger["deliveries"] and not ledger["prs"]
    if case == "changed":
        api.now += 301
        await api.fire()
        ledger = read_pr_ledger(api.home)
        assert not ledger["prs"]
        [delivery] = ledger["deliveries"].values()
        assert delivery["status"] == "refused_stale"
    with policy_scope(api.policy):
        repository.cleanup_deferred_pr_checkouts(auth)


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize("case", [
    "code_change", "attach_only", "missing_review_proof_at_revalidation", "unchanged_rebase",
    "different_preimage", "shared_change_disappears", "missing_reviewed_base", "truncated_tree",
    "same_head_shrink", "upstream_only_merge", "rewind_removes_reviewed_change", "partial_secondary_review",
    "missing_ancestry_at_dispatch", "non_descendant_at_dispatch",
])
async def test_pr_remediation_same_review_diff_checked_at_admission(fork_review, monkeypatch, capsys, case):
    from mimir_cultivate import forge
    from mimir_cultivate.worklink import pr_ownership as ownership

    api = fork_review
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    reviewed = api.head if case == "same_head_shrink" else "f" * 40
    old_base, common = "e" * 40, "d" * 40
    review_at = api.now + 10
    review = dict(_feedback("pr_review", id=102), state="CHANGES_REQUESTED",
                  submitted_at=api.stamp(review_at), commit_id=reviewed, body="Please address my review")
    second_review = dict(review, id=103, user={"login": "assigner"}, submitted_at=api.stamp(review_at - 1))
    api.review_rows = [review, second_review] if case == "partial_secondary_review" else [review]
    if case != "missing_reviewed_base":
        api.pr["head"]["sha"], api.pr["base"]["sha"] = reviewed, old_base
        await api.fire()
        api.now += 20
        await api.fire()
        api.pr["head"]["sha"], api.pr["base"]["sha"] = api.head, api.alternate
    api.now = review_at + 30

    forward = f"repos/{REPO}/compare/{reviewed}...{api.head}"
    reverse = f"repos/{REPO}/compare/{api.head}...{reviewed}"
    api.records[forward] = dict(status="behind", ahead_by=0, behind_by=1, merge_base_commit={"sha": api.head},
                                files=[])
    api.records[reverse] = dict(status="ahead", ahead_by=1, behind_by=0, merge_base_commit={"sha": api.head},
                                files=[])
    changed_file = dict(filename="file.txt", status="modified", patch=api.patch)
    negatives = {
        "different_preimage", "shared_change_disappears", "missing_reviewed_base", "truncated_tree",
        "same_head_shrink", "rewind_removes_reviewed_change",
    }
    diverged = case in {"different_preimage", "shared_change_disappears", "unchanged_rebase"}
    if diverged:
        api.records[forward] = dict(status="diverged", ahead_by=1, behind_by=1, merge_base_commit={"sha": common})
    original_preimage, live_preimage, postimage, upstream = ("1" * 40, "2" * 40, "3" * 40, "4" * 40)
    old_tree = {"file.txt": original_preimage}
    new_tree = {"file.txt": live_preimage if case == "different_preimage" else original_preimage}
    reviewed_tree, live_tree = {"file.txt": postimage}, {"file.txt": postimage}
    if diverged:
        new_tree["upstream.txt"] = live_tree["upstream.txt"] = upstream
    if case == "different_preimage":
        changed_file = dict(filename="file.txt", status="modified", sha=postimage, additions=0, deletions=0, changes=0)
    if case == "shared_change_disappears":
        reviewed_tree["shared.txt"] = new_tree["shared.txt"] = live_tree["shared.txt"] = upstream
    if case == "same_head_shrink":
        new_tree["file.txt"] = postimage
    if case == "rewind_removes_reviewed_change":
        api.records[reverse]["files"] = [changed_file]
        live_tree["file.txt"] = original_preimage
    if case == "upstream_only_merge":
        new_tree["upstream.txt"] = live_tree["upstream.txt"] = upstream
        api.records[forward] = dict(status="ahead", ahead_by=2, behind_by=0, merge_base_commit={"sha": reviewed},
                                    files=[dict(filename="upstream.txt", status="added")])
    old_compare = f"repos/{REPO}/compare/{old_base}...{reviewed}"
    live_compare = f"repos/{REPO}/compare/{api.alternate}...{api.head}"
    ancestry_compare = f"repos/{REPO}/compare/{old_base}...{api.alternate}?per_page=1&page=2"
    api.records[ancestry_compare] = {
        "status": "ahead", "behind_by": 0, "merge_base_commit": {"sha": old_base},
    }
    api.records[old_compare] = dict(base_commit={"sha": old_base}, merge_base_commit={"sha": old_base},
                                    files=[changed_file] + ([dict(filename="shared.txt", status="added")]
                                                            if case == "shared_change_disappears" else []))
    api.records[live_compare] = dict(base_commit={"sha": api.alternate}, merge_base_commit={"sha": api.alternate},
                                    files=[changed_file])
    api.records[f"repos/{REPO}/compare/{common}...{reviewed}"] = {"files": [changed_file]}
    _diff_tree(api, old_base, "5" * 40, old_tree)
    _diff_tree(api, reviewed, "6" * 40, reviewed_tree)
    _diff_tree(api, api.alternate, "7" * 40, new_tree)
    _diff_tree(api, api.head, "8" * 40, live_tree, truncated=case == "truncated_tree")
    if case == "attach_only":
        ownership.begin_leaf_publication(api.home, REPO, api.pr["head"]["ref"], 38, 1, head_repo=REPO)
        ownership.bind_leaf_publication(api.home, 38, 1, PR_URL)
    version = forge.remediation_review_version(api.review_rows)
    item = dict(
        event_type="pr_changes_requested_stale", repo=REPO, number=372, url=PR_URL, author=BOT,
        prompt="A review is still blocking", head_sha=api.head, head_repo=REPO,
        head_ref=api.pr["head"]["ref"], head_remote="origin", base_ref="main", base_sha=api.alternate,
        source_version=version,
    )
    if case == "upstream_only_merge":
        def read(endpoint, _token):
            if endpoint.endswith("/reviews"):
                return [review]
            if endpoint == f"repos/{REPO}/commits/{api.head}":
                return {"commit": {"committer": {"date": api.stamp(api.now)}}}
            return api.http(endpoint, api.config.env["GITHUB_TOKEN"])[1]

        monkeypatch.setattr(poller, "_gh_api", read)
        monkeypatch.setattr(poller, "_github_author_is_trusted", lambda *args: args[1] == "collaborator")
        monkeypatch.setattr(poller, "STATE_DIR", api.persist)
        count, _ = poller._check_own_changes_requested(
            REPO, api.config.env["GITHUB_TOKEN"], BOT, {}, now=datetime.fromtimestamp(api.now, tz=timezone.utc),
        )
        assert count == 1
        item = json.loads(capsys.readouterr().out)
        assert forward not in api.calls
    changed_diff = {"same_head_shrink", "different_preimage", "shared_change_disappears", "rewind_removes_reviewed_change"}
    event, auth = await api.fire(item, expected=0 if case in changed_diff else 1)
    if case in negatives:
        if case != "missing_reviewed_base":
            assert old_compare in api.calls and live_compare in api.calls
        assert f"repos/{REPO}/compare/{common}...{reviewed}" not in api.calls
        if case in changed_diff:
            assert not ownership.read_pr_ledger(api.home)["deliveries"] and not api.posted
            return
        assert auth.repo_review_state.dispatch_binding.candidate_id is None
        assert "evidence could not be verified" in event.content
        before = ownership.read_pr_ledger(api.home)
        result, _ = await _dispatch_tool(api, auth, "code_change", candidate="0" * 32,
                                         requested_changes="Apply the review feedback")
        assert result.status == "error" and ownership.read_pr_ledger(api.home) == before and not api.posted
        return
    binding = auth.repo_review_state.dispatch_binding
    assert binding.derived_version == version and binding.candidate_id is not None
    before = ownership.read_pr_ledger(api.home)
    api.calls.clear()
    ancestry_lost = case in {"missing_ancestry_at_dispatch", "non_descendant_at_dispatch"}
    if case == "missing_review_proof_at_revalidation":
        api.records[old_compare] = None
    elif ancestry_lost:
        api.records[ancestry_compare] = None if case == "missing_ancestry_at_dispatch" else {
            "status": "diverged", "behind_by": 1, "merge_base_commit": {"sha": common},
        }
    elif case == "partial_secondary_review":
        second_review.pop("commit_id")
    elif case not in {"unchanged_rebase", "upstream_only_merge"}:
        api.records[live_compare]["merge_base_commit"] = {"sha": api.head}
    decision = "attach_only" if case == "attach_only" else "code_change"
    fields = {"requested_changes": "Apply the review feedback"} if decision == "code_change" else {}
    result, calls = await _dispatch_tool(api, auth, decision, **fields)
    assert calls
    if case != "partial_secondary_review":
        assert old_compare in api.calls and live_compare in api.calls
    assert forward not in api.calls and reverse not in api.calls
    ledger = ownership.read_pr_ledger(api.home)
    if case in {"unchanged_rebase", "upstream_only_merge"}:
        assert result.status == "success", result.content
        [delivery] = ledger["deliveries"].values()
        assert delivery["status"] == "queued"
        assert delivery["order"]["reviews"][0]["provider_id"] == review["id"]
        return
    assert ledger == before
    assert result.status == "error", result.content
    assert not api.posted
    if ancestry_lost or case in {"missing_review_proof_at_revalidation", "partial_secondary_review"}:
        assert "worklink_run deferred" in result.content
        api.now += 301
        await api.fire()
        assert ownership.read_pr_ledger(api.home) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("trusted", [True, False])
async def test_pr_remediation_review_preserves_ordinary_author_trust(fork_review, trusted):
    from mimir_cultivate import forge, repository

    api = fork_review
    api.pr["head"]["repo"]["full_name"] = REPO
    if trusted:
        api.collaborators.add("outside-author")
    # First fire samples after this direct request. Ordinary author trust
    # should not depend on there being a qualifying handoff bracket.
    event, auth = await api.fire(api.feedback(tag=True)[0], expected=int(trusted))
    assert not (api.control / "verified-handoffs-v1.json").exists()
    if not trusted:
        assert event is auth is None
        return
    assert {label.integrity for label in event.ifc_labels.sources} == {"trusted"}
    scope = auth.repo_pr_action_scope
    assert scope and scope.pinned_review and scope.pr_handoff is None
    assert RepoPRAction.WRITE not in scope.allowed_operations
    with policy_scope(api.policy):
        runtime = Runtime(context=auth)
        assert repository.checkout_scoped_pr(REPO, 372, runtime)["head_sha"] == api.head
        assert forge.pr_files.func(REPO, 372, runtime=runtime)[0]["patch"] == api.patch


@pytest.mark.asyncio
@pytest.mark.parametrize("verified,contributor", [(True, "fork-committer"), (False, "fork-owner")])
async def test_pr_remediation_review_rechecks_ordinary_fork_contributor(fork_review, verified, contributor):
    from mimir.tools.refusals import ToolPolicyRefusal
    from mimir_cultivate import forge, repository

    api = fork_review
    api.pr["head"]["repo"]["full_name"] = "fork-owner/fork"
    api.collaborators.update(("outside-author", contributor))
    api.records[f"repos/fork-owner/fork/commits/{api.head}"] = {
        "sha": api.head, "commit": {"verification": {"verified": verified}},
        "committer": {"login": "fork-committer"},
    }
    _, auth = await api.fire(api.feedback()[0])
    assert auth.repo_pr_action_scope.pr_handoff is None
    with policy_scope(api.policy):
        runtime = Runtime(context=auth)
        assert repository.checkout_scoped_pr(REPO, 372, runtime)["head_sha"] == api.head
        lease = auth.repo_review_state.checkout_lease
        assert forge.pr_files.func(REPO, 372, runtime=runtime)[0]["patch"] == api.patch
        api.collaborators.remove(contributor)  # The PR author's status and SHA are unchanged.
        with pytest.raises(ToolPolicyRefusal, match="latest contributor is not trusted"):
            forge.pr_files.func(REPO, 372, runtime=runtime)
        assert not lease.is_active and auth.repo_review_state.checkout_lease is None
        repository.cleanup_deferred_pr_checkouts(auth)
        assert not lease.path.exists()


@contextmanager
def _review_turn(auth, priority="normal"):  # As the agent does for a poller turn without a stamp.
    from mimir._context import get_current_turn, is_same_turn_auth_carrier, reset_current_turn, set_current_turn
    from mimir.models import TurnContext

    if is_same_turn_auth_carrier(get_current_turn(), auth):
        yield
        return
    turn = set_current_turn(TurnContext(
        turn_id="fixture-review", session_id=auth.channel_id, trigger=auth.trigger,
        channel_id=auth.channel_id, started_at=0.0, auth_context=auth, ifc_labels=auth.ifc_state.labels,
        autonomous_priority=priority,
    ))
    try:
        yield
    finally:
        reset_current_turn(turn)


async def _review_tool(api, auth, name, arguments, *, backend=None):
    """Invoke the real handler behind the production tool middleware."""
    from langchain.tools import ToolRuntime
    from langchain_core.tools import StructuredTool, ToolException
    from mimir.tools.budget_gate import BudgetGateMiddleware
    from mimir.tools.extra import shell_exec
    from mimir.tools.refusals import ToolPolicyRefusal
    from mimir_cultivate import forge, registration, repository

    file_methods = {
        "read_file": "read", "ls": "ls", "grep": "grep", "glob": "glob",
        "write_file": "write", "edit_file": "edit",
    }
    if name in file_methods:
        tool = StructuredTool.from_function(
            getattr(backend, file_methods[name]), name=name, description="Test filesystem adapter",
        )
    elif name in {"shell_exec", "bash_async"}:
        tool = shell_exec
    elif name == "worklink_run":
        tool = registration.worklink_run
    else:
        tool = getattr(repository if name.startswith("repo_") else forge, name)
    middleware = BudgetGateMiddleware(api.policy)
    request = ToolCallRequest(
        tool_call={"name": name, "id": name, "args": arguments, "type": "tool_call"},
        tool=tool, state={}, runtime=Runtime(context=auth),
    )
    effects = []

    async def handler(call):
        if name == "bash_async":
            pytest.fail("review mutation must not start a shell job")
        effects.append(call.tool_call["args"])
        kwargs = dict(call.tool_call["args"])
        if name not in file_methods:
            kwargs["runtime"] = ToolRuntime(
                state={}, context=auth, config={}, stream_writer=lambda _: None, tool_call_id=name, store=None,
            )
        try:
            if name == "worklink_run":
                return await tool.ainvoke({"name": name, "type": "tool_call", "id": name, "args": kwargs})
            else:
                value = await tool.coroutine(**kwargs) if tool.coroutine is not None else tool.func(**kwargs)
        except ToolPolicyRefusal:
            raise
        except ToolException as exc:
            return ToolMessage(content=str(exc), status="error", tool_call_id=name)
        if getattr(value, "error", None):
            return ToolMessage(content=value.error, status="error", tool_call_id=name)
        return ToolMessage(
            content=json.dumps(value, default=str), status="success", tool_call_id=name,
        )

    with policy_scope(api.policy), _review_turn(auth):
        result = await middleware.awrap_tool_call(request, handler)
    return result, effects


async def _dispatch_tool(api, auth, decision, *, candidate=None, **fields):
    if candidate is None:
        candidate = auth.repo_review_state.dispatch_binding.candidate_id
    return await _review_tool(api, auth, "worklink_run", {
        "pr_remediation": {"candidate_id": candidate, "decision": decision, **fields},
    })


@pytest.mark.asyncio
@pytest.mark.parametrize(("kind", "variant"), [
    ("pr_review", "own"), ("pr_review_comment", "own"), ("issue_comment", "own"),
    ("pr_review", "advance_again"), ("pr_review", "handoff"),
])
@pytest.mark.parametrize("decision", ["code_change", "attach_only"])
async def test_pr_remediation_dispatch_accepts_advanced_base(fork_review, monkeypatch, kind, variant, decision):
    from mimir_cultivate.worklink import pr_ownership as ownership

    api = fork_review
    if variant != "handoff":
        api.pr["user"]["login"] = BOT
        api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    await api.fire()  # Bracket a comment that has no commit_id.
    api.now += 10
    if variant == "handoff":
        api.assignment()
    item, endpoint = api.feedback(kind)
    if kind == "pr_review":
        api.records[endpoint]["state"] = item["state"] = "CHANGES_REQUESTED"
    _, auth = await api.fire(item)
    binding = auth.repo_review_state.dispatch_binding
    assert binding.candidate_id and binding.base_sha == api.alternate

    if decision == "attach_only":
        ownership.admit_or_attach(
            api.home, REPO, 372, head_repo=binding.head.head_repo, head_ref=auth.repo_pr_action_scope.destination_ref,
            delivery_id="existing-order", order={}, expires=binding.expires_at,
        )

    # Only the branch moves; pulls/372 can still report the offer-time base.
    base = api.base_tip = "e" * 40
    comparison = f"repos/{REPO}/compare/{binding.base_sha}...{base}?per_page=1&page=2"
    api.records[comparison] = dict(status="ahead", behind_by=0, merge_base_commit={"sha": binding.base_sha})
    if variant == "advance_again":
        base = "f" * 40
        closing_comparison = f"repos/{REPO}/compare/{binding.base_sha}...{base}?per_page=1&page=2"
        api.records[closing_comparison] = api.records[comparison]

        def advance_during_capture():
            api.base_tip = base

        if decision == "code_change":
            api.after_checks = advance_during_capture
        else:
            api.after_collaborator = lambda _: advance_during_capture()
    fields = {"requested_changes": "Fix README"} if decision == "code_change" else {}
    result, effects = await _dispatch_tool(api, auth, decision, **fields)
    assert effects and result.status == "success", result.content
    assert comparison in api.calls
    if variant == "advance_again":
        assert closing_comparison in api.calls
    ledger = ownership.read_pr_ledger(api.home)
    delivery = ledger["deliveries"][binding.delivery_id]
    owner = ledger["prs"][f"{REPO}#372"]
    if decision == "code_change":
        assert delivery["status"] == "queued"
        assert owner["order"] == delivery["order"]
        recorded = owner["order"]
    else:
        assert delivery["status"] == "attached"
        assert owner["attachments"] == [binding.delivery_id]
        recorded = delivery["attachment"]
    assert (recorded["head_oid"], recorded["base_oid"]) == (binding.head.head_sha, base)


@pytest.mark.asyncio
@pytest.mark.parametrize("change", [
    "rewritten", "missing_tip", "unavailable", "http_error_with_proof", "wrong_merge_base", "wrong_status",
    "behind", "boolean_behind",
    "head", "head_repo", "base_ref", "closed",
])
async def test_pr_remediation_dispatch_advanced_base_guards(fork_review, monkeypatch, change):
    from mimir import pollers
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    _, auth = await api.fire(api.feedback("pr_review")[0])
    binding = auth.repo_review_state.dispatch_binding
    pending = api.control / "triage-deliveries-v1.json"
    [offered] = json.loads(pending.read_text())["records"].values()
    assert binding.candidate_id and offered["attempts"] == 1

    base = api.base_tip = "e" * 40
    comparison = f"repos/{REPO}/compare/{binding.base_sha}...{base}?per_page=1&page=2"
    proof = dict(status="ahead", behind_by=0, merge_base_commit={"sha": binding.base_sha})
    failures = {
        "rewritten": dict(status="diverged", behind_by=2, merge_base_commit={"sha": "d" * 40}),
        "unavailable": None,
        "http_error_with_proof": proof,
        "wrong_merge_base": {**proof, "merge_base_commit": {"sha": "d" * 40}},
        "wrong_status": {**proof, "status": "diverged"},
        "behind": {**proof, "behind_by": 1},
        "boolean_behind": {**proof, "behind_by": False},
    }
    api.records[comparison] = failures.get(change, proof)
    if change in {"missing_tip", "http_error_with_proof"}:
        fail_endpoint = f"repos/{REPO}/git/ref/heads/main" if change == "missing_tip" else comparison

        def server_error(endpoint, token, **kwargs):
            response = api.http(endpoint, token, **kwargs)
            return (503, response[1]) if endpoint == fail_endpoint else response

        monkeypatch.setattr(pollers, "_github_api_attestation", server_error)
    elif change == "head":
        api.pr["head"]["sha"] = "f" * 40
    elif change == "head_repo":
        api.pr["head"]["repo"]["full_name"] = "other/repo"
    elif change == "base_ref":
        api.pr["base"]["ref"] = "release"
        api.records[f"repos/{REPO}/git/ref/heads/release"] = {
            "ref": "refs/heads/release", "object": {"type": "commit", "sha": base},
        }
    elif change == "closed":
        api.pr["state"] = "closed"

    result, effects = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix README")
    assert effects and result.status == "error", result.content
    assert not read_pr_ledger(api.home)["deliveries"]
    if change in failures or change == "missing_tip":
        assert (comparison in api.calls) == (change != "missing_tip")
        [refused] = json.loads(pending.read_text())["records"].values()
        assert refused["attempts"] == 0
    else:
        assert comparison not in api.calls
        assert result.content.startswith("worklink_run refused:")


@pytest.mark.asyncio
async def test_pr_remediation_dispatch_rechecks_head_after_base_compare(fork_review, monkeypatch):
    from mimir import pollers
    from mimir_cultivate.worklink import pr_ownership as ownership

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    _, auth = await api.fire(api.feedback("pr_review")[0])
    binding = auth.repo_review_state.dispatch_binding
    assert binding.candidate_id
    ownership.begin_leaf_publication(api.home, REPO, api.pr["head"]["ref"], 38, 1, head_repo=REPO)
    ownership.bind_leaf_publication(api.home, 38, 1, PR_URL)

    base = api.base_tip = "e" * 40
    comparison = f"repos/{REPO}/compare/{binding.base_sha}...{base}?per_page=1&page=2"
    api.records[comparison] = dict(status="ahead", behind_by=0, merge_base_commit={"sha": binding.base_sha})

    def compare_then_move_head(endpoint, token, **kwargs):
        response = api.http(endpoint, token, **kwargs)
        if endpoint == comparison and api.calls.count(comparison) == 2:
            api.pr["head"]["sha"] = "f" * 40
        return response

    monkeypatch.setattr(pollers, "_github_api_attestation", compare_then_move_head)
    result, _ = await _dispatch_tool(api, auth, "attach_only")
    assert api.pr["head"]["sha"] != binding.head.head_sha
    assert result.status == "error", result.content
    assert not ownership.read_pr_ledger(api.home)["deliveries"]


@pytest.mark.asyncio
@pytest.mark.parametrize("move", ["rewrite", "fast_forward"])
async def test_pr_remediation_dispatch_rechecks_live_base_after_compare(fork_review, monkeypatch, move):
    from mimir import pollers
    from mimir_cultivate.worklink import pr_ownership as ownership

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    _, auth = await api.fire(api.feedback("pr_review")[0])
    binding = auth.repo_review_state.dispatch_binding
    assert binding.candidate_id and binding.base_sha == api.alternate
    ownership.admit_or_attach(
        api.home, REPO, 372, head_repo=binding.head.head_repo, head_ref=auth.repo_pr_action_scope.destination_ref,
        delivery_id="existing-order", order={}, expires=binding.expires_at,
    )

    first_tip, closing_tip = "e" * 40, "f" * 40
    api.base_tip = first_tip
    first_compare = f"repos/{REPO}/compare/{binding.base_sha}...{first_tip}?per_page=1&page=2"
    closing_compare = f"repos/{REPO}/compare/{binding.base_sha}...{closing_tip}?per_page=1&page=2"
    descendant = dict(status="ahead", behind_by=0, merge_base_commit={"sha": binding.base_sha})
    api.records[first_compare] = descendant
    api.records[closing_compare] = (
        descendant if move == "fast_forward"
        else dict(status="diverged", behind_by=2, merge_base_commit={"sha": "d" * 40})
    )

    def compare_then_move_base(endpoint, token, **kwargs):
        response = api.http(endpoint, token, **kwargs)
        if endpoint == first_compare and api.calls.count(first_compare) == 2:
            api.base_tip = closing_tip
            if move == "fast_forward":
                # The PR projection might catch up, or it might still report B1.
                api.pr["base"]["sha"] = closing_tip
        return response

    monkeypatch.setattr(pollers, "_github_api_attestation", compare_then_move_base)
    result, _ = await _dispatch_tool(api, auth, "attach_only")
    assert api.base_tip == closing_tip
    ledger = ownership.read_pr_ledger(api.home)
    if move == "rewrite":
        assert result.status == "error", result.content
        assert binding.delivery_id not in ledger["deliveries"]
        [refused] = json.loads((api.control / "triage-deliveries-v1.json").read_text())["records"].values()
        assert refused["attempts"] == 0
    else:
        assert result.status == "success", result.content
        delivery = ledger["deliveries"][binding.delivery_id]
        assert delivery["status"] == "attached"
        assert delivery["attachment"]["base_oid"] == closing_tip
    assert api.calls.index(closing_compare) > api.calls.index(first_compare)


@pytest.mark.asyncio
@pytest.mark.parametrize("descends", [True, False], ids=["fast_forward", "rewrite"])
async def test_pr_remediation_dispatch_retries_refunded_feedback_after_base_move(fork_review, monkeypatch, descends):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    _, auth = await api.fire(api.feedback("pr_review")[0])
    binding = auth.repo_review_state.dispatch_binding
    assert binding.candidate_id and binding.base_sha == api.alternate

    api.base_tip = "e" * 40
    comparison = f"repos/{REPO}/compare/{binding.base_sha}...{api.base_tip}?per_page=1&page=2"
    api.records[comparison] = None
    result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix README")
    assert result.status == "error" and "verified descendant" in result.content
    pending = api.control / "triage-deliveries-v1.json"
    [refunded] = json.loads(pending.read_text())["records"].values()
    assert refunded["attempts"] == 0 and refunded["refunded"] is True

    api.now += 301
    await api.fire(expected=0)
    assert binding.delivery_id not in read_pr_ledger(api.home)["deliveries"]

    api.records[comparison] = (
        dict(status="ahead", behind_by=0, merge_base_commit={"sha": binding.base_sha})
        if descends else dict(status="diverged", behind_by=2, merge_base_commit={"sha": "d" * 40})
    )
    api.calls.clear()
    api.now += 301
    _, retry_auth = await api.fire(expected=int(descends))
    assert comparison in api.calls
    ledger = read_pr_ledger(api.home)
    if not descends:
        assert ledger["deliveries"][binding.delivery_id]["status"] == "refused_stale"
        return

    retried = retry_auth.repo_review_state.dispatch_binding
    assert retried.delivery_id == binding.delivery_id
    assert retried.delivery_transport and retried.delivery_transport != binding.delivery_transport
    assert retried.base_sha == binding.base_sha
    assert binding.delivery_id not in ledger["deliveries"]
    assert next(iter(json.loads(pending.read_text())["records"].values()))["item"]["base_sha"] == binding.base_sha

    result, _ = await _dispatch_tool(api, retry_auth, "code_change", requested_changes="Fix README")
    assert result.status == "success", result.content
    delivery = read_pr_ledger(api.home)["deliveries"][binding.delivery_id]
    assert delivery["status"] == "queued" and delivery["order"]["base_oid"] == api.base_tip


@pytest.mark.asyncio
@pytest.mark.parametrize("move", ["fast_forward", "inconclusive", "rewrite"])
async def test_pr_remediation_retry_retires_feedback_only_for_verified_rewrite(fork_review, monkeypatch, move):
    from mimir import pollers
    from mimir_cultivate import forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    _, auth = await api.fire(api.feedback("pr_review")[0])
    binding = auth.repo_review_state.dispatch_binding
    assert binding.candidate_id
    source = forge._triage_source(binding)
    pending = api.control / "triage-deliveries-v1.json"
    api.now += 301
    forge.pending_remediation_deliveries(api.home, pollers._PR_TRIAGE_PROCESS, lambda _: False, "normal")
    before = pending.read_bytes()
    offered = json.loads(before)["records"][source]
    assert offered["delivery"] == binding.delivery_id
    assert offered["item"]["base_sha"] == binding.base_sha == api.alternate

    api.base_tip = "f" * 40 if move == "rewrite" else "e" * 40
    # Let the PR projection catch up as well: base SHA inequality alone is
    # not enough to retire feedback when the newer tip has not been compared.
    api.pr["base"]["sha"] = api.base_tip
    comparison = f"repos/{REPO}/compare/{binding.base_sha}...{api.base_tip}?per_page=1&page=2"
    api.records[comparison] = {
        "fast_forward": dict(status="ahead", behind_by=0, merge_base_commit={"sha": binding.base_sha}),
        "inconclusive": None,
        "rewrite": dict(status="diverged", behind_by=2, merge_base_commit={"sha": "d" * 40}),
    }[move]

    # Call retirement directly so a successful re-offer cannot skip it.
    forge.settle_stale_remediation_retry(api.home, source, "offline-provider-token")

    delivery = read_pr_ledger(api.home)["deliveries"].get(binding.delivery_id)
    if move == "rewrite":
        assert delivery is not None and delivery["status"] == "refused_stale"
    else:
        assert delivery is None
        assert pending.read_bytes() == before
    assert comparison in api.calls


@pytest.mark.asyncio
async def test_pr_remediation_dispatch_replays_attachment_after_base_advance(fork_review, monkeypatch):
    from mimir_cultivate.worklink import pr_ownership as ownership

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    event, auth = await api.fire(api.feedback("pr_review")[0])
    binding = auth.repo_review_state.dispatch_binding
    assert binding.candidate_id and binding.base_sha == api.alternate
    ownership.admit_or_attach(
        api.home, REPO, 372, head_repo=binding.head.head_repo, head_ref=auth.repo_pr_action_scope.destination_ref,
        delivery_id="existing-order", order={}, expires=binding.expires_at,
    )

    proof = dict(status="ahead", behind_by=0, merge_base_commit={"sha": binding.base_sha})
    api.base_tip = "e" * 40
    api.records[f"repos/{REPO}/compare/{binding.base_sha}...{api.base_tip}?per_page=1&page=2"] = proof
    result, _ = await _dispatch_tool(api, auth, "attach_only")
    assert result.status == "success" and result.content.endswith(": attached")
    original = ownership.read_pr_ledger(api.home)
    assert original["deliveries"][binding.delivery_id]["attachment"]["base_oid"] == api.base_tip

    api.base_tip = "f" * 40
    comparison = f"repos/{REPO}/compare/{binding.base_sha}...{api.base_tip}?per_page=1&page=2"
    api.records[comparison] = proof
    result, effects = await _dispatch_tool(api, api.authorize(event), "attach_only")
    assert effects and comparison in api.calls
    assert result.status == "success" and result.content.endswith(": attached"), result.content
    assert ownership.read_pr_ledger(api.home) == original


@pytest.mark.asyncio
@pytest.mark.parametrize("offer_state", ["queued", "started", "settled"])
async def test_pr_remediation_dispatch_refunds_exact_base_attempt(fork_review, monkeypatch, offer_state):
    from mimir import pollers
    from mimir_cultivate import forge

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    event, auth = await api.fire(api.feedback("pr_review_comment")[0], hold=offer_state == "queued")
    binding = auth.repo_review_state.dispatch_binding
    assert binding.candidate_id and binding.delivery_transport
    if offer_state == "settled":
        result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix README")
        assert result.status == "success", result.content
        auth = api.authorize(event)
    pending = api.control / "triage-deliveries-v1.json"
    before = pending.read_bytes()
    forge.refund_remediation_base_attempt(replace(binding, delivery_id="another-delivery"))
    forge.refund_remediation_base_attempt(replace(binding, delivery_transport="another-offer"))
    forge.refund_remediation_base_attempt(replace(binding, delivery_transport=None))
    assert pending.read_bytes() == before

    api.base_tip = "e" * 40
    api.records[f"repos/{REPO}/compare/{binding.base_sha}...{api.base_tip}?per_page=1&page=2"] = None
    result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix README")
    assert result.status == "error"
    if offer_state == "queued":
        assert "no longer current" in result.content
        forge.refund_remediation_base_attempt(binding)
        assert pending.read_bytes() == before
        return
    assert "verified descendant" in result.content
    after = pending.read_bytes()
    [refunded] = json.loads(after)["records"].values()
    assert refunded["attempts"] == int(offer_state == "settled")
    assert not forge.start_remediation_delivery(binding, pollers._PR_TRIAGE_PROCESS)
    forge.refund_remediation_base_attempt(binding)
    assert pending.read_bytes() == after


@pytest.mark.asyncio
@pytest.mark.parametrize("decision", ["code_change", "no_job"])
async def test_pr_remediation_dispatch_closes_after_handoff_authority(fork_review, monkeypatch, decision):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    await api.fire()
    api.now += 10
    api.assignment()
    _, auth = await api.fire(api.feedback("pr_review")[0])
    assert auth.repo_review_state.dispatch_binding.handoff
    remaining = 2 if decision == "code_change" else 1

    def move_during_handoff(login):
        nonlocal remaining
        if login == "assigner":
            remaining -= 1
            if remaining == 0:
                api.pr["head"]["sha"] = api.alternate

    api.after_collaborator = move_during_handoff
    fields = {"requested_changes": "Update file.txt"} if decision == "code_change" else {"reason": "no_change"}
    result, effects = await _dispatch_tool(api, auth, decision, **fields)
    assert effects and remaining == 0
    assert not read_pr_ledger(api.home)["deliveries"]
    assert result.status == "error"


@pytest.mark.asyncio
async def test_pr_remediation_dispatch_revocation_preserves_ordinary_read(fork_review, monkeypatch):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["head"]["repo"]["full_name"] = REPO
    api.collaborators.add("outside-author")
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    await api.fire()
    api.now += 10
    api.assignment()
    event, auth = await api.fire(api.feedback("pr_review")[0])
    assert auth.repo_review_state.dispatch_binding.handoff
    assert auth.repo_pr_action_scope.pr_handoff is None
    api.pr["assignees"] = []
    refused, effects = await _dispatch_tool(api, auth, "code_change", requested_changes="Update file.txt")
    assert effects and refused.status == "error"
    assert not read_pr_ledger(api.home)["deliveries"]
    auth = api.authorize(event)
    checkout, _ = await _review_tool(api, auth, "repo_checkout", {"repository": REPO, "pull_request": 372})
    assert checkout.status == "success", checkout.content
    files, _ = await _review_tool(api, auth, "pr_files", {"repository": REPO, "pull_request": 372})
    assert files.status == "success" and "reviewed exact content" in files.content


@pytest.mark.asyncio
@pytest.mark.parametrize("gap", ["assignment", "actor_trust", "tag"])
async def test_pr_remediation_unknown_handoff_does_not_retire_delivery(fork_review, monkeypatch, gap):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    await api.fire()
    api.now += 10
    if gap == "tag":
        tag, endpoint = api.feedback(tag=True)
        _, tag_auth = await api.fire(tag)
        settled, _ = await _dispatch_tool(api, tag_auth, "no_job", reason="no_change")
        assert settled.status == "success", settled.content
    else:
        api.assignment()
    _, auth = await api.fire(api.feedback("pr_review", event_id=102)[0])
    binding = auth.repo_review_state.dispatch_binding
    assert binding.candidate_id is not None and binding.handoff
    if gap == "tag":
        tag_version = api.records[endpoint].pop("updated_at")
    elif gap == "actor_trust":
        api.unavailable.add("assigner")
    else:
        assignees = api.pr.pop("assignees")
    before = read_pr_ledger(api.home)
    result, _ = await _dispatch_tool(api, auth, "no_job", reason="no_change")
    assert result.status == "error" and "worklink_run deferred" in result.content
    assert read_pr_ledger(api.home) == before
    api.now += 301
    await api.fire()
    assert read_pr_ledger(api.home) == before
    if gap == "tag":
        api.records[endpoint]["updated_at"] = tag_version
    elif gap == "actor_trust":
        api.unavailable.remove("assigner")
    else:
        api.pr["assignees"] = assignees
    api.now += 300
    _, retry = await api.fire(expected=1)
    assert retry.repo_review_state.dispatch_binding.delivery_id == binding.delivery_id


@pytest.mark.asyncio
@pytest.mark.parametrize("closing", [None, "missing", False])
async def test_pr_remediation_mergeability_closing_observation(fork_review, monkeypatch, closing):
    from mimir_cultivate import forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    api.pr["mergeable"] = True
    api.review_rows = []
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    (api.home / "repositories.yaml").write_text(
        f"repositories:\n  - slug: {REPO}\n    root: {api.source}\n    mode: rw\n"
        f"    origin: https://github.com/{REPO}.git\n    base_branch: main\n    base_update: always\n",
    )
    _, auth = await api.fire(dict(
        event_type="pr_mergeability_rebase", repo=REPO, number=372, url=PR_URL, author=BOT,
        prompt="Base drift", head_sha=api.head, head_repo=REPO, head_remote="origin",
        head_ref=api.pr["head"]["ref"], base_ref="main", base_sha=api.alternate,
        source_version=forge.remediation_mergeability_version(True, 2, "always"),
    ))
    binding = auth.repo_review_state.dispatch_binding
    assert binding.candidate_id is not None

    def change_mergeability():
        if closing == "missing":
            api.pr.pop("mergeable", None)
        else:
            api.pr["mergeable"] = closing

    before = read_pr_ledger(api.home)
    api.after_files = change_mergeability
    result, _ = await _dispatch_tool(api, auth, "no_job", reason="no_change")
    assert result.status == "error"
    assert ("worklink_run refused" if closing is False else "worklink_run deferred") in result.content
    assert read_pr_ledger(api.home) == before
    api.now += 301
    await api.fire()
    ledger = read_pr_ledger(api.home)
    if closing is False:
        assert not ledger["prs"] and ledger["deliveries"][binding.delivery_id]["status"] == "refused_stale"
    else:
        assert ledger == before


@pytest.mark.parametrize("missing", ["author", "head_repo", "state"])
@pytest.mark.parametrize("capped", [False, True])
def test_pr_remediation_mergeability_preserves_conflict_on_unknown_owner(
    fork_review, monkeypatch, capsys, missing, capped,
):
    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    api.pr["mergeable"] = True
    api.records[f"repos/{REPO}/pulls/372/reviews"] = []
    monkeypatch.setattr(poller, "_gh_api", lambda endpoint, token: api.http(endpoint, token)[1])
    monkeypatch.setattr(poller, "_pr_merge_queue_status", lambda *_: False)
    now = datetime.fromtimestamp(api.now, tz=timezone.utc)
    attempts = poller.REVIEW_REQUEST_MAX_ATTEMPTS if capped else 1
    prior = {"372": dict(head_sha=api.head, base_sha=api.alternate, reason="conflicting", attempts=attempts)}
    parent, key = {
        "author": (api.pr, "user"), "head_repo": (api.pr["head"], "repo"), "state": (api.pr, "state"),
    }[missing]
    identity = parent.pop(key)
    budget = poller.TickBudget()
    arguments = dict(now=now, base_update="always", tick_budget=budget)

    count, cursor = poller._check_own_mergeability(REPO, "offline-provider-token", BOT, prior, **arguments)
    assert count == 0 and cursor == prior and not budget.remediation_skipped
    output = capsys.readouterr().out
    if missing != "state":
        assert json.loads(output)["signal"] == "pr_remediation_discovery_deferred"
    else:
        assert output == ""
    assert not any("/compare/" in path for path in api.calls)

    parent[key] = identity
    count, cursor = poller._check_own_mergeability(REPO, "offline-provider-token", BOT, cursor, **arguments)
    assert count == 1 and cursor["372"]["reason"] == "conflicting"
    assert cursor["372"]["attempts"] == attempts + 1
    result = json.loads(capsys.readouterr().out)
    if capped:
        assert result["signal"] == "pr_mergeability_rebase_gave_up" and "event_type" not in result
    else:
        assert result["event_type"] == "pr_mergeability_conflicting"
    assert poller._check_own_mergeability(
        REPO, "offline-provider-token", BOT, cursor, **arguments,
    ) == (0, cursor)


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize("missing", ["author", "head_repo", "state", "row", "completion", "locator", "job"])
async def test_pr_remediation_ci_holds_new_failure_window_until_complete(fork_review, monkeypatch, capsys, missing):
    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    api.checks = [_ci_job(api)]
    api.records[f"repos/{REPO}/pulls/372/reviews"] = []
    since = api.stamp(api.now - 10)
    prior = {
        "_last_checked": since,
        "372": {"head_sha": api.head, "delivery_key": "older-failure", "emitted_at": since},
        "372:attention": {"head_sha": api.head, "delivery_key": "older-attention"},
        "372:review_ci": {"completed_reviews": ["older-review"]},
    }

    def read(endpoint, token, *, paginate=True):
        if "/pulls?" in endpoint:
            return [api.pr]
        if "/check-runs?" in endpoint or "/actions/runs?head_sha=" in endpoint:
            assert not paginate
        return api.http(endpoint, token)[1]

    monkeypatch.setattr(poller, "_gh_api", read)
    removed = []
    monkeypatch.setattr(poller, "_remove_delivery_artifacts", removed.append)
    check = api.checks[0]
    if missing in {"row", "locator"}:
        # Both runs have the same suite. Only the old one was cancelled.
        api.checks.append(_ci_job(api, 8, 27, 18, run_conclusion="cancelled"))
    parent, key = {
        "author": (api.pr, "user"), "head_repo": (api.pr["head"], "repo"), "state": (api.pr, "state"),
        "row": (api.checks, 0), "completion": (check, "completed_at"), "locator": (check, "details_url"),
        "job": (api.records[f"repos/{REPO}/actions/jobs/19"], "check_run_url"),
    }[missing]
    original = parent[key]
    parent[key] = None
    if missing == "locator":
        parent[key] = f"https://github.com/{REPO}/actions/runs/28"
    elif isinstance(parent, dict):
        parent.pop(key)
    budget = poller.TickBudget()
    now = datetime.fromtimestamp(api.now, tz=timezone.utc)
    count, cursor = poller._check_pr_ci_failures(
        REPO, since, "offline-provider-token", BOT, prior, now=now, tick_budget=budget,
    )
    assert count == 0 and cursor == prior and not budget.remediation_skipped and not removed
    output = capsys.readouterr().out
    if missing in {"author", "head_repo"}:
        assert json.loads(output)["signal"] == "pr_remediation_discovery_deferred"
    else:
        assert output == ""

    parent[key] = original
    api.now += 10
    count, cursor = poller._check_pr_ci_failures(
        REPO, since, "offline-provider-token", BOT, cursor,
        now=datetime.fromtimestamp(api.now, tz=timezone.utc),
    )
    assert count == 1 and not cursor["372"].get("baseline")
    event = json.loads(capsys.readouterr().out)
    assert event["event_type"] == "pr_ci_failure" and event["pr_remediation_review"]
    assert [row["id"] for row in event["failed_checks"]] == [9]
    _, auth = await api.fire(event)
    binding = auth.repo_review_state.dispatch_binding
    assert binding.candidate_id is not None and [job.job_id for job in binding.ci_jobs] == [19]


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["code_change", "no_job", "clarification", "unrelated_ci",
                                  "green_rerun", "attach_only", "wrong_target", "forged", "stale", "tainted"])
async def test_pr_remediation_dispatch_ingress(fork_review, monkeypatch, case):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    event, auth = await api.fire(api.feedback("pr_review")[0])
    binding = auth.repo_review_state.dispatch_binding
    assert binding.candidate_id in event.content
    decision = case if case in {"no_job", "attach_only"} else "code_change"
    args = {"requested_changes": "Update file.txt"}
    candidate = binding.candidate_id
    if case in {"no_job", "clarification", "unrelated_ci", "green_rerun"}:
        decision = "no_job"
        args = {"reason": "no_change" if case == "no_job" else case}
    elif case == "attach_only":
        args = {}
    elif case == "wrong_target":
        monkeypatch.setenv("WORKLINK_REPO", str(api.home))
    elif case == "forged":
        candidate = "1" * 32
    elif case == "stale":
        api.pr["head"]["sha"] = api.alternate
    elif case == "tainted":
        taint = replace(event.ifc_labels.sources[0], integrity="untrusted")
        auth.ifc_state.merge(event.ifc_labels.with_source(taint))
    response, effects = await _dispatch_tool(api, auth, decision, candidate=candidate, **args)
    ledger = read_pr_ledger(api.home)
    if case in {"unrelated_ci", "green_rerun"}:
        assert response.status == "error" and "worklink_run deferred" in response.content
        assert not ledger["prs"] and not ledger["deliveries"]
    elif decision == "no_job" or case == "code_change":
        assert response.status == "success", response.content
        status = "queued" if case == "code_change" else "no_job"
        assert status in response.content
        [row] = ledger["deliveries"].values()
        assert row["status"] == status
        assert bool(ledger["prs"]) == (case == "code_change")
        if status == "queued":
            assert row["order"]["head_oid"] == api.head
            assert row["order"]["reviews"][0]["provider_id"] == 101
        # The unchanged middleware may veto another SPAWN once this turn
        # ingests a tool result. Either way there must be no second effect.
        await _dispatch_tool(api, auth, decision, **args)
        assert read_pr_ledger(api.home) == ledger
    else:
        assert not ledger["prs"] and not ledger["deliveries"]
        assert response.status == "error", response.content
        if case == "tainted":
            assert effects == []


@pytest.mark.asyncio
@pytest.mark.parametrize("terminal", [False, True], ids=["missing-owner", "terminal-owner"])
async def test_pr_remediation_attach_without_owner_can_queue_in_same_turn(fork_review, monkeypatch, terminal):
    from mimir_cultivate.worklink import pr_ownership as ownership

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    if terminal:
        ownership.begin_leaf_publication(api.home, REPO, api.pr["head"]["ref"], 38, 1, head_repo=REPO)
        ownership.bind_leaf_publication(api.home, 38, 1, PR_URL)
        ownership.finish_leaf_publication(api.home, 38, 1, PR_URL)

    item, endpoint = api.feedback("pr_review")
    api.records[endpoint]["state"] = item["state"] = "CHANGES_REQUESTED"
    event, auth = await api.fire(item)
    candidate = auth.repo_review_state.dispatch_binding
    assert candidate.candidate_id in event.content
    assert 'No live Worklink job owns this PR; use decision "code_change"' in event.content
    before = ownership.read_pr_ledger(api.home)

    with _review_turn(auth):
        response, effects = await _dispatch_tool(api, auth, "attach_only")
        assert effects and response.status == "error", response.content
        assert response.content == (
            "worklink_run deferred: no Worklink remediation job owns this PR; "
            'settle this candidate with decision "code_change" to start one'
        )
        assert ownership.read_pr_ledger(api.home) == before
        tainted = auth.ifc_state.has_untrusted_active_ingest()

        response, effects = await _dispatch_tool(api, auth, "code_change", requested_changes="Update file.txt")
        assert effects and response.status == "success", response.content
        assert response.content.endswith(": queued")
        assert not tainted

    ledger = ownership.read_pr_ledger(api.home)
    delivery = ledger["deliveries"][candidate.delivery_id]
    assert delivery["status"] == "queued"
    assert delivery["order"]["head_oid"] == api.head
    assert delivery["order"]["requested_changes"] == "Update file.txt"


@pytest.mark.asyncio
@pytest.mark.parametrize("producer", ["pending_branch", "legacy", "head_mismatch"])
@pytest.mark.parametrize("decision", ["attach_only", "code_change"])
async def test_pr_remediation_producer_conflicts_keep_generic_deferral(fork_review, monkeypatch, producer, decision):
    from mimir_cultivate.worklink import pr_ownership as ownership
    from mimir_cultivate.worklink.run_state import WorklinkRunState, save_run_state

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    branch = api.pr["head"]["ref"]
    if producer == "pending_branch":
        ownership.begin_leaf_publication(api.home, REPO, branch, 38, 1, head_repo=REPO)
    elif producer == "legacy":
        run = WorklinkRunState(
            issue_id=38, attempt=1, backend="opencode", compute_name="local_subprocess",
            handle_substrate="controller", handle_identifier="123", branch=branch,
            base_ref="main", local_base="main", repo=str(api.source), repo_url=f"https://github.com/{REPO}.git",
            test_command=None, started_at=api.stamp(api.now), phase="ci_wait",
        )
        save_run_state(api.home, run)
        evidence = api.home / "state/worklink/evidence/38-1.json"
        evidence.parent.mkdir(parents=True, exist_ok=True)
        evidence.write_text(json.dumps({
            "issue": 38, "attempt": 1, "branch": branch, "pr_url": PR_URL, "head_sha": api.head,
        }))
    else:
        ownership.begin_leaf_publication(api.home, REPO, "different-branch", 38, 1, head_repo=REPO)
        ownership.bind_leaf_publication(api.home, 38, 1, PR_URL)

    event, auth = await api.fire(api.feedback("pr_review")[0])
    assert "PR triage candidate ID" in event.content
    before = ownership.read_pr_ledger(api.home)
    fields = {"requested_changes": "Update file.txt"} if decision == "code_change" else {}
    response, effects = await _dispatch_tool(api, auth, decision, **fields)
    assert effects and response.status == "error", response.content
    assert response.content == "worklink_run deferred: no eligible owner or an existing producer is still binding this PR"
    assert ownership.read_pr_ledger(api.home) == before
    assert "No live Worklink job owns this PR" not in event.content


@pytest.mark.asyncio
@pytest.mark.parametrize("kind, reason, reply", [
    ("issue_comment", "no_change", "Thanks for confirming this is intentional."),
    ("pr_review_comment", "clarification", "Which expected output should the test use?"),
])
async def test_pr_remediation_dispatch_replies_without_a_job(fork_review, monkeypatch, kind, reason, reply):
    from mimir import github_identity
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    monkeypatch.setattr(github_identity, "_verified_identity", (
        BOT, github_identity.credential_fingerprint(api.config.env["GITHUB_TOKEN"]),
    ))
    await api.fire()
    api.now += 10
    _, auth = await api.fire(api.feedback(kind)[0])
    checkout, _ = await _review_tool(api, auth, "repo_checkout", {"repository": REPO, "pull_request": 372})
    assert checkout.status == "success", checkout.content
    comment, effects = await _review_tool(api, auth, "pr_comment", {
        "repository": REPO, "pull_request": 372, "body": reply,
    })
    assert effects and comment.status == "success", comment.content
    settled, _ = await _dispatch_tool(api, auth, "no_job", reason=reason)
    assert settled.status == "success", settled.content
    ledger = read_pr_ledger(api.home)
    [delivery] = ledger["deliveries"].values()
    assert api.posted == [reply] and delivery["reason"] == reason and not ledger["prs"]


@pytest.mark.asyncio
async def test_pr_remediation_dispatch_issue_form_and_mixed_denial(fork_review, monkeypatch):
    from mimir_cultivate.worklink import autonomy, orchestrator
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    event, auth = await api.fire(api.feedback("pr_review")[0])
    calls = []

    def run(**kwargs):
        calls.append(kwargs)
        return SimpleNamespace(issue_id=41, status="completed", attempt=1, review_ready=False,
                               pr_url=None, evidence_path=None, reason=None)

    monkeypatch.setattr(autonomy, "check_concurrency", lambda _: autonomy.ConcurrencyCheck(True, 0, 2))
    monkeypatch.setattr(orchestrator, "run_worklink", run)
    issue = {"issue_id": 41, "backend": "opencode"}
    pr = {"candidate_id": auth.repo_review_state.dispatch_binding.candidate_id, "decision": "no_job", "reason": "no_change"}
    for form in ({**issue, "pr_remediation": pr}, {**issue, "unknown": True},
                 {"pr_remediation": {**pr, "backend": "opencode"}}):
        result, _ = await _review_tool(api, api.authorize(event), "worklink_run", form)
        assert result.status == "error", result.content
    assert not calls and not read_pr_ledger(api.home)["deliveries"]
    result, _ = await _review_tool(api, api.authorize(event), "worklink_run", issue)
    assert result.status == "success", result.content
    assert calls == [{**issue, "home": api.home, "repo": api.source, "autonomous": True}]


@pytest.mark.asyncio
async def test_pr_remediation_dispatch_keeps_actors_separate_and_filters_mixed_batch(fork_review, monkeypatch):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    await api.fire()
    api.now += 10
    one, _ = api.feedback()
    two, _ = api.feedback("pr_review", event_id=102, actor="assigner")
    _, first = await api.fire([one, two], expected=2)
    first_event, second_event = api.last_deliveries
    assert first.repo_review_state.dispatch_binding.actor == "collaborator"
    second = api.authorize(second_event)
    assert second.repo_review_state.dispatch_binding.actor == "assigner"
    assert first_event.extra["items"][0]["url"] != second_event.extra["items"][0]["url"]
    outsider, _ = api.feedback(event_id=103, actor="outside")
    outsider.update(prompt="refused feedback must stay out of the turn", candidate_id="forged-candidate")
    verified, _ = api.feedback("pr_review", event_id=104, actor="assigner")
    event, mixed = await api.fire([outsider, verified], expected=1, settings=replace(api.config, batch_size=2))
    [delivered_item] = event.extra["items"]
    assert delivered_item["url"] == verified["url"]
    [binding] = event.repo_pr_action_scope
    assert binding.actor == "assigner" and binding.candidate_id is None
    assert "Review-only triage" in event.content
    assert outsider["prompt"] not in event.content
    assert "forged-candidate" not in json.dumps(event.extra)
    assert {label.integrity for label in event.ifc_labels.sources} == {"trusted"}
    result, _ = await _dispatch_tool(api, mixed, "code_change",
                                     candidate=second.repo_review_state.dispatch_binding.candidate_id,
                                     requested_changes="Update file.txt")
    assert result.status == "error"
    assert not read_pr_ledger(api.home)["deliveries"]
    standalone, _ = await api.fire(verified)
    [binding] = standalone.repo_pr_action_scope
    assert binding.candidate_id is not None


@pytest.mark.asyncio
async def test_pr_remediation_dispatch_does_not_rebind_headless_history(fork_review, monkeypatch):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    await api.fire()
    api.now += 10
    api.pr["head"]["sha"] = api.alternate
    item, _ = api.feedback(at=api.now - 5)
    event, auth = await api.fire(item)
    assert auth.repo_pr_action_scope.observed_head_sha == api.alternate
    assert "PR triage candidate ID" not in event.content
    assert not read_pr_ledger(api.home)["deliveries"]


@pytest.mark.asyncio
async def test_pr_remediation_headless_source_survives_settlement_and_sample_eviction(fork_review, monkeypatch):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    event, auth = await api.fire(api.feedback()[0])
    assert auth.repo_pr_action_scope and "candidate ID" not in event.content
    assert not (api.control / "triage-deliveries-v1.json").exists()

    api.now += 10
    item, _ = api.feedback(event_id=102)
    _, auth = await api.fire(item)
    result, _ = await _dispatch_tool(api, auth, "no_job", reason="no_change")
    assert result.status == "success", result.content
    ledger = read_pr_ledger(api.home)
    assert len(ledger["deliveries"]) == 1 and not ledger["prs"]
    await api.fire()
    assert not json.loads((api.control / "triage-deliveries-v1.json").read_text())["records"]
    (api.control / "head-samples-v1.json").unlink()
    api.restart_controller()
    api.pr["head"]["sha"] = api.alternate
    api.now += 10
    event, auth = await api.fire(dict(item, head_sha=api.alternate))
    assert auth.repo_pr_action_scope.observed_head_sha == api.alternate and "candidate ID" not in event.content
    assert read_pr_ledger(api.home) == ledger


@pytest.mark.asyncio
async def test_pr_remediation_pressure_gate_only_sheds_new_ready_orders(fork_review, monkeypatch):
    from mimir.tools import registry
    from mimir_cultivate.worklink import pr_ownership as ownership

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    decisions = []

    def refuse(**kwargs):
        decisions.append(kwargs)
        return SimpleNamespace(fire=False, severity=SimpleNamespace(name="TIGHT"),
                               priority="normal", reason="fixture pressure")

    monkeypatch.setitem(registry._STATE, "arbiter", SimpleNamespace(should_fire=refuse))
    _, auth = await api.fire(api.feedback("pr_review")[0])
    response, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Update file.txt")
    ledger = ownership.read_pr_ledger(api.home)
    assert not ledger["prs"] and not ledger["deliveries"]
    assert response.status == "error" and "resource pressure" in response.content
    assert len(decisions) == 1

    ownership.begin_leaf_publication(api.home, REPO, api.pr["head"]["ref"], 38, 1, head_repo=REPO)
    ownership.bind_leaf_publication(api.home, 38, 1, PR_URL)
    _, auth = await api.fire(api.feedback("pr_review", event_id=102)[0])
    checked = len(decisions)
    attached, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Update file.txt")
    assert attached.status == "success" and "attached" in attached.content
    assert len(decisions) == checked
    _, auth = await api.fire(api.feedback("pr_review", event_id=103)[0])
    checked = len(decisions)
    no_job, _ = await _dispatch_tool(api, auth, "no_job", reason="no_change")
    assert no_job.status == "success" and "no_job" in no_job.content
    assert len(decisions) == checked
    ledger = ownership.read_pr_ledger(api.home)
    assert not ownership.charged_pr_slots(ledger)
    assert {row["status"] for row in ledger["deliveries"].values()} == {"attached", "no_job"}


@pytest.fixture
def pressure(monkeypatch):
    """The quota arbiter, at a severity that the test sets; ``asked`` lists the priorities it was asked for."""
    from mimir.billing import Severity, priority_tolerates
    from mimir.budget import FireDecision
    from mimir.tools import registry

    state = SimpleNamespace(severity=Severity.CLEAR, asked=[])

    def should_fire(*, priority, event_loop):
        assert event_loop is not None  # The arbiter reports a quota recovery through it.
        state.asked.append(priority)
        return FireDecision(
            priority_tolerates(priority, state.severity), "private arbiter detail", state.severity, priority)

    monkeypatch.setitem(registry._STATE, "arbiter", SimpleNamespace(should_fire=should_fire))
    return state


async def _shed(api, event, auth):
    """Ask for this turn's repair under pressure, and return the parked record."""
    with _review_turn(auth, event.autonomous_priority):
        result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
    assert result.status == "error"
    assert result.content == "worklink_run shed: resource pressure TIGHT (priority=normal)"
    [record] = _pending_repairs(api).values()
    return record


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", [
    "resume", "headless", "head_changed", "closed", "edited", "settled", "stale_offer", "settlement_race",
    "handoff_expired",
])
async def test_pr_remediation_pressure_deferral_preserves_attempts(fork_review, monkeypatch, pressure, outcome):
    from mimir.billing import Severity
    from mimir_cultivate import forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    if outcome != "handoff_expired":
        api.pr["user"]["login"] = BOT
        api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    await api.fire()  # Provide the pre-feedback head sample for headless comments.
    api.now += 10
    if outcome == "handoff_expired":
        api.assignment()
    item, endpoint = api.feedback("issue_comment" if outcome == "headless" else "pr_review")
    pressure.severity = Severity.TIGHT
    pending = api.control / forge._REMEDIATION_DELIVERIES

    event, auth = await api.fire(item)
    binding = auth.repo_review_state.dispatch_binding
    if outcome == "stale_offer":
        api.now += forge._TRIAGE_RETRY_INTERVAL
        _, newer_auth = await api.fire(expected=1)
        newer_binding = newer_auth.repo_review_state.dispatch_binding
        assert newer_binding.delivery_transport != binding.delivery_transport
        before = pending.read_text()
        result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Update file.txt")
        assert result.status == "error" and "offer is no longer current" in result.content
        assert not forge.defer_remediation_pressure(binding, "normal")
        assert pending.read_text() == before
        return
    if outcome == "settlement_race":
        settled, _ = await _dispatch_tool(api, auth, "no_job", reason="no_change")
        assert settled.status == "success", settled.content
        before = pending.read_text()
        assert not forge.defer_remediation_pressure(binding, "normal")
        assert pending.read_text() == before
        return
    previous_attempts = forge._TRIAGE_ATTEMPTS - 1 if outcome == "resume" else 0
    for _ in range(previous_attempts):
        refused, _ = await _dispatch_tool(api, auth, "attach_only")
        assert refused.status == "error" and "no Worklink remediation job owns this PR" in refused.content
        api.now += forge._TRIAGE_RETRY_INTERVAL
        event, auth = await api.fire(expected=1)
    binding = auth.repo_review_state.dispatch_binding
    [record] = json.loads(pending.read_text())["records"].values()
    assert record["attempts"] == previous_attempts + 1
    deferred = await _shed(api, event, auth)
    assert pressure.asked == ["normal"]
    assert deferred["attempts"] == previous_attempts
    assert deferred["pressure_deferral"] == {"priority": "normal", "since": int(api.now)}
    assert not read_pr_ledger(api.home)["deliveries"]

    if outcome == "settled":  # Under pressure, the same turn can still settle without a new order.
        settled, _ = await _dispatch_tool(api, auth, "no_job", reason="no_change")
        assert settled.status == "success", settled.content
        await api.fire()
        assert not json.loads(pending.read_text())["records"]
        return

    api.restart_controller()
    for _ in range(forge._TRIAGE_ATTEMPTS + 1):
        api.now += forge._TRIAGE_RETRY_INTERVAL
        await api.fire()
        assert not api.last_deliveries
        [record] = json.loads(pending.read_text())["records"].values()
        assert record["attempts"] == previous_attempts
    api.now += forge._HANDOFF_LIFETIME
    await api.fire()
    assert not api.last_deliveries
    assert json.loads(pending.read_text())["records"] == {forge._triage_source(binding): deferred}
    events = (api.home.parent / "events.jsonl").read_text()
    assert "pr_remediation_delivery_gave_up" not in events
    assert "pr_remediation_fresh_handoff_required" not in events

    pressure.severity = Severity.CLEAR
    if outcome == "resume":
        api.base_tip = "e" * 40
        api.records[f"repos/{REPO}/compare/{binding.base_sha}...{api.base_tip}?per_page=1&page=2"] = {
            "status": "ahead", "behind_by": 0, "merge_base_commit": {"sha": binding.base_sha},
        }
    if outcome == "head_changed":
        api.pr["head"]["sha"] = api.alternate
    elif outcome == "closed":
        api.pr.update(state="closed", merged=True)
    elif outcome == "edited":
        api.records[endpoint]["body"] = "Different instructions"
    elif outcome == "headless":
        # The parked record binds the comment to one head only.
        api.pr["head"]["sha"] = api.alternate
        moved, _ = forge.bind_remediation_review(
            api.home, REPO, "offline-provider-token", BOT, dict(item, head_sha=api.alternate), "collaborator",
            False, forge._triage_source(binding),
        )
        assert moved.feedback_id == binding.feedback_id and moved.candidate_id is None
        api.pr["head"]["sha"] = api.head
    if outcome in {"head_changed", "closed", "edited"}:
        await api.fire()
        assert not api.last_deliveries
        assert read_pr_ledger(api.home)["deliveries"][binding.delivery_id]["status"] == "refused_stale"
    elif outcome == "handoff_expired":
        assert binding.handoff is not None
        await api.fire()
        assert not api.last_deliveries
        assert read_pr_ledger(api.home)["deliveries"][binding.delivery_id]["status"] == "unsettled"
    else:
        # The same protected, head-bound review is freshly verified and re-offered.
        _, auth = await api.fire(expected=1)
        if outcome == "headless":  # Also when a turn ends without settling it.
            api.now += forge._TRIAGE_RETRY_INTERVAL
            _, auth = await api.fire(expected=1)
        assert auth.repo_review_state.dispatch_binding.delivery_id == binding.delivery_id
        settled, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Update file.txt")
        assert settled.status == "success", settled.content
        order = read_pr_ledger(api.home)["deliveries"][binding.delivery_id]
        assert order["status"] == "queued"
        if outcome == "resume":
            assert order["order"]["base_oid"] == api.base_tip
    await api.fire()
    assert not json.loads(pending.read_text())["records"]


@pytest.mark.asyncio
@pytest.mark.parametrize("age, turns", [(-1, 0), (0, 1), (86399, 1), (86400, 0)])
async def test_pr_feedback_starts_a_turn_only_within_a_day(fork_review, age, turns):
    api = fork_review
    api.now = int(api.now)
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    item, _ = api.feedback(at=api.now - age)
    await api.fire(item, expected=turns)  # Without WORKLINK_REPO there is no offer whose own clock could refuse it.
    assert len(api.last_deliveries) == turns


@pytest.mark.asyncio
@pytest.mark.parametrize("expiry", [False, True], ids=["attempt-limit", "expired"])
async def test_pr_remediation_non_pressure_refusal_still_charges(fork_review, monkeypatch, expiry):
    from mimir_cultivate import forge

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    _, auth = await api.fire(api.feedback("pr_review")[0])
    pending = api.control / forge._REMEDIATION_DELIVERIES
    limit = 1 if expiry else forge._TRIAGE_ATTEMPTS
    for attempt in range(1, limit + 1):
        refused, _ = await _dispatch_tool(api, auth, "attach_only")
        assert refused.status == "error" and "no Worklink remediation job owns this PR" in refused.content
        [record] = json.loads(pending.read_text())["records"].values()
        assert record["attempts"] == attempt and "pressure_deferral" not in record
        if attempt < limit:
            api.now += forge._TRIAGE_RETRY_INTERVAL
            _, auth = await api.fire(expected=1)
    api.now += forge._HANDOFF_LIFETIME if expiry else forge._TRIAGE_RETRY_INTERVAL
    await api.fire()
    assert not api.last_deliveries
    [notice] = [row for row in map(json.loads, (api.home.parent / "events.jsonl").read_text().splitlines())
                if row["type"] == "pr_remediation_delivery_gave_up"]
    assert notice["reason"] == ("expired" if expiry else "attempt_limit")
    assert notice["attempts"] == limit


@pytest.mark.asyncio
@pytest.mark.parametrize("parked", [False, True])
async def test_pr_remediation_dispatch_attaches_to_detached_leaf(fork_review, monkeypatch, parked):
    from mimir_cultivate.worklink import pr_ownership as ownership
    from tests.test_worklink_autonomy import _load_poller_module

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    producer = _load_poller_module()
    starts = []

    def launch(**kwargs):
        issue = kwargs["issue_id"]
        starts.append(issue)
        ledger = ownership.read_pr_ledger(api.home)
        assert ownership.next_ready_owner(ledger) == ("issue", str(issue))
        ownership.begin_leaf_publication(api.home, REPO, api.pr["head"]["ref"], issue, 1, head_repo=REPO)
        ownership.bind_leaf_publication(api.home, issue, 1, PR_URL)
        if parked:
            ownership.mark_leaf_ci(
                api.home, issue, 1, PR_URL, head=api.head, deadline=None,
                checkpoint="b" * 64, payload={}, remote_claim=None,
            )

    monkeypatch.setattr(producer, "launch_detached_worklink", launch)
    assert producer._dispatch(
        item=producer.DispatchItem(38, "leaf"), home=api.home, repo=str(api.source),
        state_dir=api.home, run_bin=["fixture"], active=0, leaf_cap=1, factory_cap=1,
    )
    _, auth = await api.fire(api.feedback("pr_review")[0])
    result, _ = await _dispatch_tool(api, auth, "attach_only")
    assert result.status == "success" and "attached" in result.content
    key = f"{REPO}#372"
    ledger = ownership.read_pr_ledger(api.home)
    owner = ledger["prs"][key]
    assert owner["owner_id"] == "38/1" and owner["phase"] == ("parked_ci" if parked else "publishing")
    [delivery] = owner["attachments"]
    attachment = ledger["deliveries"][delivery]["attachment"]
    binding = auth.repo_review_state.dispatch_binding
    assert (attachment["head_oid"], attachment["source_version"], attachment["source_url"]) == (
        api.head, binding.feedback_version, binding.feedback_url,
    )
    assert not ownership.charged_pr_slots(ledger)
    ownership.finish_leaf_publication(api.home, 38, 1, PR_URL)
    ledger = ownership.read_pr_ledger(api.home)
    assert ledger["prs"][key]["phase"] == "terminal"
    assert ledger["deliveries"][delivery]["status"] == "owner_finished"
    assert starts == [38]


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", [
    "pass", "fail", "timeout", "worker_error", "published", "root_busy",
    "approved_after_offer", "inconsistent_review_head", "incomplete_reviews",
])
async def test_checkout_busy_requeues_changes_requested(fork_review, monkeypatch, tmp_path, outcome):
    import fcntl
    from unittest.mock import AsyncMock, Mock

    from mimir import repo_test_jobs
    from mimir.models import InformationFlowLabels
    from mimir_cultivate import forge, repository
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger
    from tests.test_agent import _build_agent, _FakeAgent

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    model = _FakeAgent([])
    agent = _build_agent(tmp_path, fake_agent=model)
    agent._config = replace(
        agent._config, access_control_enforced=True,
        plugin_manager=SimpleNamespace(policy=api.policy, plugins=(), turn_preflight=None),
    )
    enqueue = AsyncMock(return_value=True)
    agent._dispatcher = SimpleNamespace(
        enqueue=enqueue, drain_startup_user_messages=AsyncMock(return_value=0),
    )
    wake = Mock()
    agent._scheduler = SimpleNamespace(trigger_poller=wake)
    agent._shell_completion_batch_seconds = 0
    jobs = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", agent._on_repo_test_complete)
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", jobs)
    finish = asyncio.Event()

    async def run(_job):
        await finish.wait()
        if outcome == "worker_error":
            raise RuntimeError("fixture worker error")
        return {"ok": outcome in {"pass", "published"}, "timed_out": outcome == "timeout"}

    # A legacy test can still own the PR's checkout in-process. Exercise the
    # real reservation, delivery, and finalization, with a stub test worker.
    job = None
    root_fd = None
    if outcome == "root_busy":
        root_fd = os.open(api.leases, os.O_RDONLY | os.O_DIRECTORY)
        fcntl.flock(root_fd, fcntl.LOCK_EX)
    else:
        reservation = object()
        queued = await jobs.enqueue(
            repository=REPO, pull_request=372, head_sha="d" * 40, suite="focused",
            selectors=(), channel_id="poller:github-activity", starting_turn_id="earlier-turn",
            auth=None, labels=InformationFlowLabels(), run=run, grant_binding=reservation,
        )
        job = jobs.jobs[queued["job_id"]]

    api.collaborators.add("third-reviewer")
    items = []
    api.review_rows = []
    for review_id, reviewer in [(101, "collaborator"), (102, "assigner"), (103, "third-reviewer")]:
        item, endpoint = api.feedback("pr_review", event_id=review_id, actor=reviewer)
        api.records[endpoint]["state"] = item["state"] = "CHANGES_REQUESTED"
        items.append(item)
        api.review_rows.append(api.records[endpoint])
    pending = api.control / "triage-deliveries-v1.json"

    try:
        _, auth = await api.fire(items, expected=3)
        binding = auth.repo_review_state.dispatch_binding
        if outcome == "fail":
            before = pending.read_bytes()
            assert not forge.defer_remediation_review(replace(binding, delivery_transport=None), job_id=None)
            assert not forge.defer_remediation_review(replace(binding, delivery_transport="wrong"), job_id=None)
            assert not forge.defer_remediation_review(replace(binding, delivery_id="wrong"), job_id=None)
            assert not forge.defer_remediation_review(replace(binding, feedback_state="COMMENTED"), job_id=None)
            with pytest.raises(repository.RepoTestPendingRefusal):
                repository.repo_checkout.func(REPO, 372, runtime=SimpleNamespace(context=auth))
            assert pending.read_bytes() == before
        for event in api.last_deliveries:
            with policy_scope(api.policy):
                await agent.run_turn(event)
        assert len(model.invocations) == 3
        for call in model.invocations:
            assert "framework deferred review" in str(call["state"])
            assert "found nothing to remediate" not in str(call["state"])
        deferred = list(json.loads(pending.read_text())["records"].values())
        assert {row["checkout_deferral"]["review_id"] for row in deferred} == {101, 102, 103}
        assert all(row["attempts"] == 0 and row["item"]["head_sha"] == api.head for row in deferred)

        if job is not None:
            api.now += 301
            await api.fire()  # A poll while the original reservation is live.
            finish.set()
            await job.task
            completion = enqueue.call_args.args[0]
            assert completion.trigger == "repo_test_complete"
            assert completion.extra["status"] == ("failed" if outcome == "worker_error" else "completed")
            jobs.release_binding(reservation)  # Takeover may happen before publication.
            assert jobs.pending_for_scope(REPO, 372) is None
            await api.fire()  # Still allow the completion turn to act first.
            wake.assert_not_called()
            if outcome == "published":
                api.pr["head"]["sha"] = api.alternate
            with policy_scope(api.policy):
                await agent.run_turn(completion)
            wake.assert_called_once_with("github-activity", reason="repo_test_review_deferred")
            assert all(row["attempts"] == 0 for row in json.loads(pending.read_text())["records"].values())
        else:
            os.close(root_fd)
            root_fd = None

        # The third reviewer approved; no new event is emitted for that review.
        if outcome == "inconsistent_review_head":
            api.review_rows[-1] = dict(api.review_rows[-1], commit_id=api.alternate)
        else:
            api.review_rows.append(dict(
                api.review_rows[-1], id=104, state="APPROVED", submitted_at=api.stamp(api.now),
            ))
        if outcome == "pass":
            api.base_tip = "b" * 40  # The published head and review stayed the same.
            api.records[f"repos/{REPO}/compare/{api.alternate}...{api.base_tip}?per_page=1&page=2"] = dict(
                status="ahead", behind_by=0, merge_base_commit={"sha": api.alternate},
            )
        if outcome == "incomplete_reviews":
            reviews_before_failure, api.review_rows = api.review_rows, None
            await api.fire()
            assert all(row["attempts"] == 0 for row in json.loads(pending.read_text())["records"].values())
            api.review_rows = reviews_before_failure
            api.now += 301
        await api.fire(expected=0 if outcome == "published" else 2)
        reviews = {}
        for event in api.last_deliveries:
            auth = api.authorize(event)
            binding = auth.repo_review_state.dispatch_binding
            if outcome == "pass":
                assert binding.base_sha == api.alternate
            if outcome == "approved_after_offer" and binding.feedback_id == 101:
                api.review_rows.append(dict(
                    api.review_rows[0], id=105, state="APPROVED", submitted_at=api.stamp(api.now),
                ))
                result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Update file.txt")
                assert result.status == "error", result.content
                continue
            result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Update file.txt")
            assert result.status == "success", result.content
            reviews[binding.feedback_id] = binding.delivery_id
        ledger = read_pr_ledger(api.home)
        expected = {"published": set(), "approved_after_offer": {102}}.get(outcome, {101, 102})
        assert set(reviews) == expected
        assert {row["status"] for row in ledger["deliveries"].values()} <= {"queued", "attached", "refused_stale"}
        assert all(ledger["deliveries"][delivery]["status"] in {"queued", "attached"} for delivery in reviews.values())
        if outcome == "pass":
            assert all(ledger["deliveries"][delivery]["order"]["base_oid"] == api.base_tip
                       for delivery in reviews.values())
        api.now += 301
        await api.fire()  # Settled or superseded reviews cannot be re-offered.
        await api.fire()  # Remove records settled by the preceding live revalidation.
        assert not json.loads(pending.read_text())["records"]
    finally:
        if root_fd is not None:
            os.close(root_fd)
        await jobs.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", [
    "rejected", "failed", "enqueue_error", "inconclusive", "partial_version", "stale",
    "partial_inline_commit", "partial_inline_location", "partial_review_commit", "partial_closing_base",
])
async def test_pr_remediation_dispatch_protected_retry_lifecycle(fork_review, monkeypatch, outcome):
    from mimir.event_logger import get_logger
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    api.config = replace(api.config, recover_failed_turns=True)
    item, endpoint = api.feedback("pr_review_comment" if outcome.startswith("partial_inline") else "pr_review")
    first, auth = await api.fire(
        item, accepted=outcome != "rejected", expected=int(outcome not in {"rejected", "enqueue_error"}),
        enqueue_error=OSError("fixture interruption during enqueue") if outcome == "enqueue_error" else None,
    )
    if outcome == "failed":
        get_logger().log_durable_sync("turn_failed", channel_id=first.channel_id, source_id=first.source_id,
                                      attempt_disposition="charge", reason="fixture turn failure")
    binding = auth.repo_review_state.dispatch_binding
    missing = {
        "partial_version": "body", "partial_review_commit": "commit_id",
        "partial_inline_commit": "commit_id", "partial_inline_location": "line",
        "partial_closing_base": "sha",
    }.get(outcome)
    if missing is not None:
        row = api.records[endpoint]
        if outcome == "partial_closing_base":
            row = api.pr["base"]
            original = row[missing]

            def lose_base_during_source_read(login):
                if login == "collaborator":
                    row.pop(missing, None)

            api.after_collaborator = lose_base_during_source_read
        else:
            original = row.pop(missing)
        if outcome in {"partial_inline_location", "partial_closing_base"}:
            result, _ = await _dispatch_tool(api, auth, "no_job", reason="no_change")
        else:
            result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Update file.txt")
        api.after_collaborator = None
        assert missing not in row
        assert result.status == "error" and "worklink_run deferred" in result.content
        assert not read_pr_ledger(api.home)["deliveries"]
    api.restart_controller()
    api.now += 299
    await api.fire()
    pending = api.control / "triage-deliveries-v1.json"
    [record] = json.loads(pending.read_text())["records"].values()
    assert record["attempts"] == (0 if outcome in {"enqueue_error", "rejected"} else 1)
    api.now += 1
    if outcome == "stale":
        api.records[endpoint]["body"] = "Replaced the original change request"
        await api.fire()
        ledger = read_pr_ledger(api.home)
        assert not ledger["prs"]
        assert ledger["deliveries"][binding.delivery_id]["status"] == "refused_stale"
        await api.fire()
        assert not json.loads(pending.read_text())["records"]
        return
    if outcome == "inconclusive":
        api.pr_available = False
        await api.fire()
        assert not read_pr_ledger(api.home)["deliveries"]
        api.pr_available = True
        api.now += 300
    if missing is not None:
        await api.fire()
        assert not read_pr_ledger(api.home)["deliveries"]
        row[missing] = original
        api.now += 300
    retry, auth = await api.fire(expected=1)
    assert retry.extra["items"][0]["delivery_key"] != first.extra["items"][0]["delivery_key"]
    assert auth.repo_review_state.dispatch_binding.delivery_id == binding.delivery_id
    result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Update file.txt")
    assert result.status == "success", result.content
    api.now += 300
    await api.fire()
    assert len(read_pr_ledger(api.home)["deliveries"]) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("decision", ["code_change", "no_job"])
async def test_pr_remediation_reply_without_linkage_does_not_retire_delivery(fork_review, monkeypatch, decision):
    from mimir_cultivate import forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    item, endpoint = api.feedback("pr_review_comment")
    row = api.records[endpoint]
    row["in_reply_to_id"] = 88
    api.records[f"graphql:{row['node_id']}"]["replyTo"] = {"id": "PRRC_fixture88"}
    item["source_version"] = forge.remediation_feedback_version(row)
    _, auth = await api.fire(item)
    binding = auth.repo_review_state.dispatch_binding
    assert binding.candidate_id is not None
    before = read_pr_ledger(api.home)

    row.pop("in_reply_to_id")
    fields = {"reason": "clarification"} if decision == "no_job" else {"requested_changes": "Fix the inline feedback"}
    result, calls = await _dispatch_tool(api, auth, decision, **fields)
    assert calls and result.status == "error" and "worklink_run deferred" in result.content
    api.now += 301
    await api.fire()
    assert read_pr_ledger(api.home) == before
    [pending] = json.loads((api.control / "triage-deliveries-v1.json").read_text())["records"].values()
    assert pending["delivery"] == binding.delivery_id and pending["attempts"] == 1

    row.update(in_reply_to_id=88, body="The requested correction has changed.", updated_at=api.stamp(api.now))
    api.now += 301
    await api.fire()
    ledger = read_pr_ledger(api.home)
    assert not ledger["prs"] and not api.posted
    assert ledger["deliveries"][binding.delivery_id]["status"] == "refused_stale"


@pytest.mark.asyncio
async def test_pr_remediation_reply_hint_needs_a_matching_complete_version(fork_review, monkeypatch):
    from mimir_cultivate import forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    item, endpoint = api.feedback("pr_review_comment")
    row = api.records[endpoint]
    row["in_reply_to_id"] = 88
    api.records[f"graphql:{row['node_id']}"]["replyTo"] = {"id": "PRRC_fixture88"}
    # A listing can omit the linkage while the detail read supplies it.
    # Neither omission nor digest inequality proves an earlier version stale.
    without_linkage = {key: val for key, val in row.items() if key != "in_reply_to_id"}
    version = forge.remediation_feedback_version(row)
    pending = {}
    poller._queue_own_feedback(pending, set(), REPO, api.pr, without_linkage, item["event_type"], row["body"])
    [feedback] = pending["372"]["feedback"]
    partial_version = feedback[-1]
    hint = "github-pr-triage-hint:" + "a" * 64
    receipt = api.persist / ".delivery-receipts" / hashlib.sha256(hint.encode()).hexdigest()
    item.update(source_version=partial_version, triage_hint_key=hint, delivery_key=hint)
    before = read_pr_ledger(api.home)
    event, auth = await api.fire(item, expected=1)
    assert auth.repo_review_state.dispatch_binding.candidate_id is None
    assert "evidence could not be verified" in event.content
    assert not receipt.exists()

    item["source_version"] = version
    row.pop("in_reply_to_id")
    event, auth = await api.fire(item, expected=1)
    assert auth.repo_review_state.dispatch_binding.candidate_id is None
    assert "evidence could not be verified" in event.content
    assert not receipt.exists()
    assert not (api.control / "triage-deliveries-v1.json").exists()
    assert read_pr_ledger(api.home) == before

    row["in_reply_to_id"] = 88
    _, auth = await api.fire(item, expected=1)
    assert auth.repo_review_state.dispatch_binding.candidate_id is not None and receipt.exists()
    result, calls = await _dispatch_tool(api, auth, "no_job", reason="no_change")
    assert calls and result.status == "success"
    [settled] = read_pr_ledger(api.home)["deliveries"].values()
    assert settled["status"] == "no_job"


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
async def test_pr_remediation_top_level_inline_comment_binds_and_settles(fork_review, monkeypatch, capsys):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    _, endpoint = api.feedback("pr_review_comment")
    row = api.records[endpoint]
    assert "in_reply_to_id" not in row
    pending = {}
    seen = set()
    poller._queue_own_feedback(pending, seen, REPO, api.pr, row, "pr_review_comment", row["body"])
    monkeypatch.setattr(poller, "_gh_api", lambda endpoint, token: api.http(endpoint, token)[1])
    assert poller._emit_own_feedback(REPO, BOT, pending, seen, token="offline-provider-token") == 1
    item = json.loads(capsys.readouterr().out)

    node = api.records[f"graphql:{row['node_id']}"]
    reply_to = node.pop("replyTo")
    event, auth = await api.fire(item)
    assert auth.repo_review_state.dispatch_binding.candidate_id is None
    assert "evidence could not be verified" in event.content
    node["replyTo"] = reply_to
    _, auth = await api.fire(item)
    binding = auth.repo_review_state.dispatch_binding
    assert binding.candidate_id is not None and binding.feedback_version == item["source_version"]
    result, effects = await _dispatch_tool(api, auth, "no_job", reason="no_change")
    assert effects and result.status == "success"
    assert read_pr_ledger(api.home)["deliveries"][binding.delivery_id]["status"] == "no_job"
    assert api.calls.count("graphql") >= 3


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["write", "full", "wrong_target", "ci_base", "ci_overlap"])
async def test_pr_remediation_dispatch_locked_producer_keeps_undurable_feedback(fork_review, monkeypatch, failure):
    from mimir_cultivate import forge
    from mimir_cultivate.worklink.pr_ownership import ProtectedPRFiles, read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    await api.fire()
    api.now += 10
    _, endpoint = api.feedback()
    feedback = api.records[endpoint]
    cursor = api.persist / "cursor.json"
    api.persist.mkdir(parents=True, exist_ok=True)
    start = api.stamp(api.now - 10)
    cursor.write_text(json.dumps({"last_checked": start}))
    hints = api.persist / "pr-triage-hints.json"
    original_item, old_endpoint = api.feedback(event_id=80)
    original_item["source_version"] = forge.remediation_feedback_version(api.records[old_endpoint])
    identity = {key: original_item[key] for key in ("repo", "number", "event_type", "url", "source_version")}
    terminal_key = "github-pr-triage-hint:" + hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
    if failure == "full":
        hints.write_text(json.dumps({terminal_key: {"item": original_item, "created": api.now}}))
    endpoints = {
        f"repos/{REPO}/pulls/372": api.pr,
        f"repos/{REPO}/issues/372": {"pull_request": {"url": PR_URL}, "state": "open"},
        f"repos/{REPO}/git/ref/heads/main": {
            "ref": "refs/heads/main", "object": {"type": "commit", "sha": api.alternate},
        },
    }
    if failure in {"ci_base", "ci_overlap"}:
        api.checks = [
            _ci_job(api, 8, 27, 18, run_conclusion="cancelled" if failure == "ci_base" else "failure", suite=41),
            _ci_job(api),
        ]
        if failure == "ci_overlap":
            api.checks.insert(0, _ci_job(api, 7, 26, 17, suite=40))
        endpoints[f"repos/{REPO}/commits/{api.head}/check-runs?per_page=100"] = {
            "check_runs": api.checks[-2:], "total_count": 2,
        }
        endpoints[f"repos/{REPO}/commits/{api.head}/check-runs?filter=all&per_page=100"] = {
            "check_runs": api.checks, "total_count": len(api.checks),
        }
        endpoints[f"repos/{REPO}/actions/runs?head_sha={api.head}&per_page=100"] = {
            "workflow_runs": api.workflows, "total_count": len(api.workflows),
        }
        endpoints.update(api.records)

    def producer(mode=None, *, include_feedback=True):
        comments = [feedback] if include_feedback else []
        return f"""
import importlib.util
import sys
spec = importlib.util.spec_from_file_location("fixture_github_poller", {str(poller.__file__)!r})
module = sys.modules[spec.name] = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
module._resolve_token = lambda: "offline-provider-token"
module._utc_now_iso = lambda: {api.stamp(api.now)!r}
module.time.time = lambda: {api.now!r}
module._github_author_is_trusted = lambda *args: args[1] == "collaborator"
def read(endpoint, _, *, paginate=True):
    if "/issues/comments?" in endpoint:
        return {comments!r}
    if "/pulls?" in endpoint:
        return [{api.pr!r}]
    if "/check-runs?" in endpoint or "/actions/runs?head_sha=" in endpoint:
        assert not paginate
    if {mode!r} == "ci_base" and "/git/ref/heads/" in endpoint:
        return None
    return {endpoints!r}.get(endpoint, [])
module._gh_api = read
if {mode!r} == "full":
    module._TRIAGE_HINT_LIMIT = 1
elif {mode!r} == "write":
    write = module._write_state_json
    def fail_hint(path, value):
        if path.name == module._TRIAGE_HINTS_FILE:
            raise OSError("fixture hint write failed")
        write(path, value)
    module._write_state_json = fail_hint
module.main()
"""

    if failure == "wrong_target":
        monkeypatch.setenv("WORKLINK_REPO", str(api.home))
        event, auth = await api.fire(program=producer(), expected=1)
        assert auth.repo_pr_action_scope and "candidate ID" not in event.content
        assert not (api.control / "triage-deliveries-v1.json").exists()
        await api.fire(program=producer(), expected=0)
        return
    if failure in {"ci_base", "ci_overlap"}:
        if failure == "ci_base":
            await api.fire(program=producer("ci_base", include_feedback=False), expected=0)
            ci_cursor = json.loads(cursor.read_text())["pr_ci_failures"][REPO]
            assert ci_cursor["372"]["head_sha"] == api.head
            assert "emitted_at" not in ci_cursor["372"] and not hints.exists()
        api.now += 10
        _, auth = await api.fire(program=producer(include_feedback=False), expected=1)
        binding = auth.repo_review_state.dispatch_binding
        assert binding.derived_version == forge.remediation_check_version(api.checks[-1:])
        api.now += 301
        _, retry = await api.fire(expected=1)
        assert retry.repo_review_state.dispatch_binding.delivery_id == binding.delivery_id
        from mimir_cultivate import ci

        monkeypatch.setattr(ci, "capture_job_log", lambda *_, **__: (_pytest_job_log("file.txt"), ""))
        args = {"repository": REPO, "pull_request": 372}
        checkout, _ = await _review_tool(api, retry, "repo_checkout", args)
        assert checkout.status == "success", checkout.content
        diff, _ = await _review_tool(api, retry, "repo_diff", {**args, "mode": "base", "failing_test": "file.txt"})
        assert "ci_failure_related" in diff.content, diff.content
        settled, _ = await _dispatch_tool(api, retry, "code_change", requested_changes="Fix the current failure")
        assert settled.status == "success", settled.content
        [row] = read_pr_ledger(api.home)["deliveries"].values()
        assert [item["check_id"] for item in row["order"]["ci"]] == [9]
        return

    await api.fire(program=producer(failure), expected=0)
    saved = json.loads(cursor.read_text())
    assert saved["last_checked"] == start
    assert not saved["pr_feedback_seen"][REPO]
    if failure == "full":
        api.now += 86401
        await api.fire(program=producer("full", include_feedback=False), expected=0)
        terminal_receipt = api.persist / ".delivery-receipts" / hashlib.sha256(terminal_key.encode()).hexdigest()
        assert terminal_receipt.is_file()
        api.now += 10
        _, endpoint = api.feedback(event_id=102)
        feedback = api.records[endpoint]
    with monkeypatch.context() as patch:
        replace_json = ProtectedPRFiles.replace_json

        def fail_reserve(files, name, state):
            if name == "triage-deliveries-v1.json":
                raise OSError("fixture protected queue unavailable")
            replace_json(files, name, state)

        patch.setattr(ProtectedPRFiles, "replace_json", fail_reserve)
        _, auth = await api.fire(program=producer("full" if failure == "full" else None), expected=1)
    assert auth.repo_review_state.dispatch_binding.candidate_id is None
    [hint_key] = json.loads(hints.read_text())
    assert not (api.persist / ".delivery-receipts" / hashlib.sha256(hint_key.encode()).hexdigest()).exists()
    if failure == "full":
        assert hint_key != terminal_key
        notices = [row for row in map(json.loads, (api.home.parent / "events.jsonl").read_text().splitlines())
                   if row["type"] == "pr_remediation_discovery_gave_up"]
        assert len(notices) == 1 and notices[0]["delivery_key"] == terminal_key
    api.restart_controller()
    api.now += 301
    _, auth = await api.fire(program=producer(), expected=1)
    binding = auth.repo_review_state.dispatch_binding
    assert (binding.actor, binding.feedback_id) == ("collaborator", feedback["id"])
    assert binding.feedback_version == forge.remediation_feedback_version(feedback)
    result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Update file.txt")
    assert result.status == "success", result.content
    assert json.loads(hints.read_text())[hint_key]["item"]["source_version"] == binding.feedback_version
    api.now += 301
    await api.fire(program=producer(), expected=0)
    assert len(read_pr_ledger(api.home)["deliveries"]) == 1


@pytest.mark.asyncio
async def test_pr_remediation_delivery_waits_for_dispatcher_turn(fork_review, monkeypatch):
    from mimir.config import Config
    from mimir.dispatcher import Dispatcher
    from mimir.models import AgentEvent
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger
    from tests.timing import HANG_GUARD_SECONDS

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    blocker_entered, run_offer, offer_entered, finish_turn = (asyncio.Event() for _ in range(4))
    result = asyncio.get_running_loop().create_future()

    async def run_turn(event):
        if event.source_id == "blocker":
            blocker_entered.set()
            await run_offer.wait()
            return
        offer_entered.set()
        await finish_turn.wait()
        if not result.done():
            result.set_result(await _dispatch_tool(
                api, api.authorize(event), "code_change", requested_changes="Fix file",
            ))

    dispatcher = Dispatcher(replace(Config.from_env(), home=api.home), run_turn=run_turn)
    channel = api.config.channel_id()
    assert await dispatcher.enqueue(AgentEvent(
        trigger="poller", channel_id=channel, content="slow turn", source="poller", source_id="blocker",
    ))
    try:
        await asyncio.wait_for(blocker_entered.wait(), HANG_GUARD_SECONDS)
        item, _ = api.feedback("pr_review")
        _, auth = await api.fire(item, enqueue_event=dispatcher.enqueue)
        binding = auth.repo_review_state.dispatch_binding
        pending = api.control / "triage-deliveries-v1.json"
        for _ in range(3):
            api.now += 15 * 60
            await api.fire(expected=0, enqueue_event=dispatcher.enqueue)
            assert not api.last_deliveries
            [record] = json.loads(pending.read_text())["records"].values()
            assert record["attempts"] == 0 and record["transport"] == binding.delivery_transport
        assert not read_pr_ledger(api.home)["deliveries"]
        events = api.home.parent / "events.jsonl"
        assert "pr_remediation_delivery_gave_up" not in events.read_text()

        run_offer.set()
        await asyncio.wait_for(offer_entered.wait(), HANG_GUARD_SECONDS)
        api.now += 15 * 60
        await api.fire(expected=0, enqueue_event=dispatcher.enqueue)
        assert not api.last_deliveries
        [record] = json.loads(pending.read_text())["records"].values()
        assert record["attempts"] == 1
        finish_turn.set()
        response, _ = await asyncio.wait_for(result, HANG_GUARD_SECONDS)
        assert response.status == "success", response.content
        assert read_pr_ledger(api.home)["deliveries"][binding.delivery_id]["status"] == "queued"
    finally:
        run_offer.set()
        finish_turn.set()
        await dispatcher.drain(timeout=HANG_GUARD_SECONDS)


@pytest.mark.asyncio
@pytest.mark.parametrize("loss", ["restart", "dropped", "start_write_failed"])
async def test_pr_remediation_delivery_recovers_lost_offers(fork_review, monkeypatch, loss):
    from mimir_cultivate import forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    item, _ = api.feedback("pr_review")
    first_event, first_auth = await api.fire(item, hold=True, expected=1)
    del first_event  # The harness can drop the event independently of its dequeue callback.
    first_binding = first_auth.repo_review_state.dispatch_binding
    binding = first_binding
    for lost in range(1, 4):
        if loss == "restart":
            api.restart_controller()
        elif loss == "dropped":
            api.last_deliveries = ()
        elif loss == "start_write_failed":
            with monkeypatch.context() as patch:
                def fail_start(*_):
                    raise OSError("fixture protected start write failed")

                patch.setattr(forge, "start_remediation_delivery", fail_start)
                [event] = api.last_deliveries
                assert not await api.queued_offers.pop(event.source_id)(event)
        api.now += 301
        retry_event, auth = await api.fire(hold=True, expected=int(lost < 3))
        del retry_event
        if lost < 3:
            binding = auth.repo_review_state.dispatch_binding
            assert binding.delivery_id == first_binding.delivery_id
            assert binding.delivery_transport != first_binding.delivery_transport
            assert binding.expires_at == first_binding.expires_at
            pending = api.control / "triage-deliveries-v1.json"
            [record] = json.loads(pending.read_text())["records"].values()
            assert record["attempts"] == 0
            # A binding from an offer that has been replaced cannot act.
            result, _ = await _dispatch_tool(api, first_auth, "code_change", requested_changes="Fix file")
            assert result.status == "error" and not read_pr_ledger(api.home)["deliveries"]
    assert read_pr_ledger(api.home)["deliveries"][binding.delivery_id]["status"] == "unsettled"
    notices = [row for row in map(json.loads, (api.home.parent / "events.jsonl").read_text().splitlines())
               if row["type"] == "pr_remediation_delivery_gave_up"]
    [notice] = notices
    assert (notice["reason"], notice["attempts"], notice["lost"]) == ("lost_offer_limit", 0, 3)


@pytest.mark.asyncio
@pytest.mark.parametrize("ending", ["delivered", "expired"])
async def test_pr_remediation_delivery_outlasts_a_full_channel_queue(fork_review, monkeypatch, ending):
    from mimir.config import Config
    from mimir.dispatcher import Dispatcher
    from mimir.models import AgentEvent
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger
    from tests.timing import HANG_GUARD_SECONDS

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_review", (api.alternate,))
    blocker_entered, finish_blocker = asyncio.Event(), asyncio.Event()

    async def run_turn(event):
        blocker_entered.set()
        await finish_blocker.wait()

    dispatcher = Dispatcher(replace(Config.from_env(), home=api.home, max_channel_queue=1), run_turn=run_turn)

    def blocker(name):
        return AgentEvent(
            trigger="poller", channel_id=api.config.channel_id(), content="slow turn", source="poller", source_id=name,
        )

    try:
        assert await dispatcher.enqueue(blocker("running"))
        await asyncio.wait_for(blocker_entered.wait(), HANG_GUARD_SECONDS)
        assert await dispatcher.enqueue(blocker("queued"))
        for refused in range(5):  # More often than any limit.
            await api.fire(None if refused else hint, expected=0, enqueue_event=dispatcher.enqueue)
            assert len(api.last_deliveries) == 1
            [record] = _pending_repairs(api).values()
            assert (record["attempts"], record["lost"], record["transport"]) == (0, 0, None)
            assert not _gave_up(api)
            api.now += 301
    finally:
        finish_blocker.set()
        await dispatcher.drain(timeout=HANG_GUARD_SECONDS)
    if ending == "delivered":
        _, auth = await api.fire(expected=1)
        result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
        assert result.status == "success", result.content
        return
    api.now = record["expires"]
    await api.fire(expected=0)
    [notice] = _gave_up(api)
    assert (notice["reason"], notice["attempts"], notice["lost"]) == ("expired", 0, 0)
    assert read_pr_ledger(api.home)["deliveries"][record["delivery"]]["status"] == "unsettled"


@pytest.mark.asyncio
async def test_pr_remediation_delivery_replaces_completed_offer(fork_review, monkeypatch):
    from mimir import pollers
    from mimir.event_logger import get_logger
    from mimir_cultivate import forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    event, old = await api.fire(api.feedback("pr_review")[0], hold=True)
    binding = old.repo_review_state.dispatch_binding
    pending = api.control / "triage-deliveries-v1.json"
    before = pending.read_bytes()
    for foreign in (
        replace(binding, delivery_transport="wrong"),
        replace(binding, delivery_transport=None),
        replace(binding, delivery_id="wrong"),
    ):
        assert not forge.start_remediation_delivery(foreign, pollers._PR_TRIAGE_PROCESS)
    assert not forge.start_remediation_delivery(binding, "retired-process")
    forge.reject_remediation_delivery(api.home, (forge._triage_source(binding), "wrong"))
    queued, _ = await _dispatch_tool(api, old, "code_change", requested_changes="Fix file")
    assert queued.status == "error" and pending.read_bytes() == before
    assert await api.queued_offers[event.source_id](event)
    assert not await api.queued_offers[event.source_id](event)  # A duplicate dequeue does not charge twice.
    forge.reject_remediation_delivery(api.home, (forge._triage_source(binding), binding.delivery_transport))
    get_logger().log_durable_sync("turn_completed", channel_id=event.channel_id, source_id="not-this-offer")
    api.now += 301
    await api.fire(expected=0)
    [record] = json.loads(pending.read_text())["records"].values()
    assert record["attempts"] == 1

    # The worker can still own its dequeue callback after it finished the turn.
    get_logger().log_durable_sync("turn_completed", channel_id=event.channel_id, source_id=event.source_id)
    _, current = await api.fire(expected=1)
    late, _ = await _dispatch_tool(api, old, "code_change", requested_changes="Fix file")
    assert late.status == "error" and not read_pr_ledger(api.home)["deliveries"]
    accepted, _ = await _dispatch_tool(api, current, "code_change", requested_changes="Fix file")
    assert accepted.status == "success", accepted.content


@pytest.mark.asyncio
@pytest.mark.parametrize("retire", ["settled", "expired"])
async def test_pr_remediation_delivery_late_turn_refused(fork_review, monkeypatch, retire):
    from mimir_cultivate.worklink.pr_ownership import admit_or_attach, read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    item, _ = api.feedback("pr_review")
    event, auth = await api.fire(item, hold=True)
    binding = auth.repo_review_state.dispatch_binding
    if retire == "settled":
        admit_or_attach(
            api.home, REPO, 372, head_repo=REPO, head_ref=auth.repo_pr_action_scope.destination_ref,
            delivery_id=binding.delivery_id, expires=binding.expires_at, order={}, mode="no_job", submission="settled",
        )
    else:
        api.now = binding.expires_at
        assert not await api.queued_offers[event.source_id](event)
        await api.fire(expected=0)
        notices = [row for row in map(json.loads, (api.home.parent / "events.jsonl").read_text().splitlines())
                   if row["type"] == "pr_remediation_delivery_gave_up"]
        [notice] = notices
        assert (notice["reason"], notice["attempts"]) == ("expired", 0)
    before = read_pr_ledger(api.home)
    assert not await api.queued_offers.pop(event.source_id)(event)
    result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
    assert result.status == "error"
    assert read_pr_ledger(api.home) == before and not before["prs"]


_REPAIR_KINDS = (
    "pr_review", "pr_ci_failure", "pr_changes_requested_stale", "pr_mergeability_rebase", "pr_mergeability_conflicting",
)


def _base_ancestry(older, newer):
    return f"repos/{REPO}/compare/{older}...{newer}?per_page=1&page=2"


async def _repair_hints(api, monkeypatch, kind, bases):
    """Return the hint for one repair of the bot's PR at each successive base; it stays valid at all of them."""
    from mimir import github_identity
    from mimir_cultivate import ci, forge

    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    api.pr["mergeable"] = kind != "pr_mergeability_conflicting"
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    for index, base in enumerate(bases):
        api.records[f"repos/{REPO}/compare/{base}...{api.head}"] = {
            "behind_by": 2 + index, "base_commit": {"sha": base}, "merge_base_commit": {"sha": api.alternate},
        }
        for older in bases[:index]:
            api.records[_base_ancestry(older, base)] = {
                "status": "ahead", "behind_by": 0, "merge_base_commit": {"sha": older},
            }
    await api.fire()  # Sample the review's base before and after submission.
    api.now += 10
    feedback, endpoint = api.feedback("pr_review")
    api.records[endpoint]["state"] = feedback["state"] = "CHANGES_REQUESTED"
    api.review_rows = [api.records[endpoint]] if kind in ("pr_review", "pr_changes_requested_stale") else []
    if kind == "pr_review":
        return [feedback] * len(bases)
    if kind == "pr_ci_failure":
        monkeypatch.setattr(github_identity, "confirm_github_identity", lambda *_: BOT)
        monkeypatch.setattr(ci, "capture_job_log", lambda *_, **__: (_pytest_job_log("file.txt"), ""))
        api.checks = [_ci_job(api)]
        versions = [forge.remediation_check_version(api.checks)] * len(bases)
    elif kind == "pr_changes_requested_stale":
        _diff_tree(api, api.alternate, "5" * 40, {"file.txt": "1" * 40})
        _diff_tree(api, api.head, "6" * 40, {"file.txt": "2" * 40})
        versions = [forge.remediation_review_version(api.review_rows)] * len(bases)
    else:
        (api.home / "repositories.yaml").write_text(
            f"repositories:\n  - slug: {REPO}\n    root: {api.source}\n    mode: rw\n"
            f"    origin: https://github.com/{REPO}.git\n    base_branch: main\n    base_update: always\n",
        )
        update = "always" if kind == "pr_mergeability_rebase" else "conflict"
        versions = [forge.remediation_mergeability_version(api.pr["mergeable"], 2 + index, update)
                    for index in range(len(bases))]
    return [dict(
        feedback, event_type=kind, url=PR_URL, author=BOT, head_remote="origin",
        base_ref="main", base_sha=base, source_version=version,
    ) for base, version in zip(bases, versions)]


def _during_live_check(monkeypatch, number, change):
    """Run ``change`` inside one live check of the PR: after its source read, before its closing read."""
    from mimir_cultivate import forge

    confirm, reads = forge._confirm_dispatch_target, iter(range(1, 100))

    def changed(*args):
        if next(reads) == 2 * number:  # Every live check starts and ends with this read.
            change()
        return confirm(*args)

    monkeypatch.setattr(forge, "_confirm_dispatch_target", changed)


@contextmanager
def _unreadable_base(api, monkeypatch):
    from mimir import pollers

    def no_base_ref(endpoint, token, **kwargs):
        response = api.http(endpoint, token, **kwargs)
        return (503, None) if endpoint == f"repos/{REPO}/git/ref/heads/main" else response

    with monkeypatch.context() as patch:
        patch.setattr(pollers, "_github_api_attestation", no_base_ref)
        yield


def _pre_turn_checkout(auth):
    """Check the PR out as the host does before the turn's first model call."""
    from mimir_cultivate import repository

    return repository.checkout_scoped_pr(REPO, 372, SimpleNamespace(context=auth, pre_turn_checkout=True))


def _tainted(auth):
    return access_control._turn_has_untrusted_active_ingest(auth, None)


def _pending_repairs(api):
    return json.loads((api.control / "triage-deliveries-v1.json").read_text())["records"]


def _gave_up(api):
    return [row for row in map(json.loads, (api.home.parent / "events.jsonl").read_text().splitlines())
            if row["type"] == "pr_remediation_delivery_gave_up"]


@pytest.mark.asyncio
@pytest.mark.parametrize("moved", ["queued", "running", "verifying", "closing"])
@pytest.mark.parametrize("kind", _REPAIR_KINDS)
async def test_pr_remediation_delivery_repairs_the_moved_base(fork_review, monkeypatch, kind, moved):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    bases = (api.alternate, "e" * 40, "f" * 40)
    hint = (await _repair_hints(api, monkeypatch, kind, bases))[0]
    event, auth = await api.fire(hint, hold=True)
    binding = auth.repo_review_state.dispatch_binding
    assert binding.candidate_id is not None and binding.base_sha == api.alternate
    # Only the branch moves; GitHub's PR projection still reports the old base.
    if moved == "queued":
        api.base_tip = bases[1]
    assert await api.queued_offers.pop(event.source_id)(event)
    live = api.base_tip = bases[1]
    if moved in {"verifying", "closing"}:
        live = bases[2]
        # Dispatch checks twice, and a CI repair's checkout runs one more check before that.
        number = (1 if moved == "verifying" else 2) + (kind == "pr_ci_failure")
        _during_live_check(monkeypatch, number, lambda: setattr(api, "base_tip", live))
    if kind == "pr_ci_failure":
        await _admit_ci_failure(api, auth)
    else:
        result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
        assert result.status == "success", result.content
    delivery = read_pr_ledger(api.home)["deliveries"][binding.delivery_id]
    # A CI edit limit keeps the base it was derived at, once the live tip is proven to descend from it.
    assert delivery["status"] == "queued"
    assert delivery["order"]["base_oid"] == (api.alternate if kind == "pr_ci_failure" else live)
    assert _base_ancestry(api.alternate, live) in api.calls
    if kind not in {"pr_review", "pr_ci_failure"}:
        # The source itself depends on the base, so it was derived again there.
        assert f"repos/{REPO}/compare/{live}...{api.head}" in api.calls
    [record] = _pending_repairs(api).values()
    assert (record["attempts"], record["base_refusals"]) == (1, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("change, message", [
    ("review_edited", "the scoped feedback generation changed"),
    ("diff_changed", "the published diff changed since the newest blocking review"),
    ("diff_changed_at_close", "the published diff changed since the newest blocking review"),
    ("conflict_resolved", "the reviewed head no longer conflicts"),
    ("same_base_drift", "the scoped feedback generation changed"),
])
async def test_pr_remediation_moved_base_still_needs_the_offered_source(fork_review, monkeypatch, change, message):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    bases = (api.alternate, "e" * 40)
    kind = "pr_mergeability_conflicting" if change in {"conflict_resolved", "same_base_drift"} else (
        "pr_changes_requested_stale")
    _, auth = await api.fire((await _repair_hints(api, monkeypatch, kind, bases))[0])
    assert auth.repo_review_state.dispatch_binding.candidate_id is not None
    if change == "same_base_drift":
        api.records[f"repos/{REPO}/compare/{api.alternate}...{api.head}"]["behind_by"] = 7
    elif change == "diff_changed_at_close":
        _during_live_check(monkeypatch, 2, lambda: setattr(api, "base_tip", bases[1]))
    else:
        api.base_tip = bases[1]
    if change == "review_edited":
        api.review_rows[0]["body"] = "Different instructions"
    elif change.startswith("diff_changed"):
        api.records[f"repos/{REPO}/compare/{bases[1]}...{api.head}"]["merge_base_commit"] = {"sha": api.head}
    elif change == "conflict_resolved":
        api.pr["mergeable"] = True
    result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
    assert result.status == "error" and message in result.content
    assert not read_pr_ledger(api.home)["deliveries"]
    [record] = _pending_repairs(api).values()
    assert (record["attempts"], record["base_refusals"]) == (1, 0)


@pytest.mark.asyncio
async def test_pr_remediation_base_that_keeps_moving_is_refused(fork_review, monkeypatch):
    from mimir_cultivate import forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    bases = (api.alternate, *(digit * 40 for digit in "789cdef"))
    _, auth = await api.fire((await _repair_hints(api, monkeypatch, "pr_mergeability_conflicting", bases))[0])
    tips = iter(bases[1:])
    confirm = forge._confirm_dispatch_target

    def keep_moving(*args):
        confirmed = confirm(*args)
        api.base_tip = next(tips)
        return confirmed

    monkeypatch.setattr(forge, "_confirm_dispatch_target", keep_moving)
    result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
    assert result.status == "error" and "kept moving during verification" in result.content
    assert not read_pr_ledger(api.home)["deliveries"]
    [record] = _pending_repairs(api).values()
    assert (record["attempts"], record["base_refusals"]) == (0, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", _REPAIR_KINDS)
async def test_pr_remediation_moving_base_keeps_one_retry_budget(fork_review, monkeypatch, kind):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    bases = (api.alternate, *(digit * 40 for digit in "def"))
    hints = await _repair_hints(api, monkeypatch, kind, bases)
    expiry = None
    for attempt in range(1, 4):
        # The producer finds the condition again at every base.
        event, auth = await api.fire(hints[attempt - 1], expected=1, hold=True)
        binding = auth.repo_review_state.dispatch_binding
        assert binding.candidate_id is not None
        assert binding.expires_at == (expiry := expiry or binding.expires_at)
        api.base_tip = bases[attempt]
        assert await api.queued_offers.pop(event.source_id)(event)
        [record] = _pending_repairs(api).values()
        assert (record["attempts"], record["lost"], record["base_refusals"]) == (attempt, 0, 0)
        api.now += 301
    await api.fire(expected=0)
    [notice] = _gave_up(api)
    assert (notice["reason"], notice["attempts"]) == ("attempt_limit", 3)
    assert read_pr_ledger(api.home)["deliveries"][binding.delivery_id]["status"] == "unsettled"


@pytest.mark.asyncio
@pytest.mark.parametrize("base", ["unreadable", "unproven", "rewritten"])
@pytest.mark.parametrize("kind", _REPAIR_KINDS)
async def test_pr_remediation_base_refusals_are_limited(fork_review, monkeypatch, kind, base):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    hint = (await _repair_hints(api, monkeypatch, kind, (api.alternate,)))[0]
    unverified = "e" * 40
    if base != "unreadable":
        api.records[_base_ancestry(api.alternate, unverified)] = None if base == "unproven" else {
            "status": "diverged", "behind_by": 2, "merge_base_commit": {"sha": "d" * 40},
        }

    for refusals in range(1, 4):
        _, auth = await api.fire(hint if refusals == 1 else None, expected=1)
        binding = auth.repo_review_state.dispatch_binding
        with _unreadable_base(api, monkeypatch) if base == "unreadable" else nullcontext():
            if base != "unreadable":
                api.base_tip = unverified
            result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
        assert result.status == "error"
        assert ("base tip could not be verified" if base == "unreadable" else "verified descendant") in result.content
        assert not read_pr_ledger(api.home)["deliveries"]
        [record] = _pending_repairs(api).values()
        assert (record["attempts"], record["lost"], record["base_refusals"]) == (0, 0, refusals)
        assert not _gave_up(api)
        api.base_tip = api.alternate  # Verifiable again at the next poll.
        api.now += 301
    for _ in range(2):
        await api.fire(expected=0)
        api.now += 301
    [notice] = _gave_up(api)
    assert notice["operator_visible"] is True
    assert (notice["reason"], notice["attempts"], notice["lost"], notice["base_refusals"], notice["indeterminate"]) == (
        "base_refusal_limit", 0, 0, 3, 0)
    assert read_pr_ledger(api.home)["deliveries"][binding.delivery_id]["status"] == "unsettled"


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", _REPAIR_KINDS)
async def test_pr_remediation_turn_can_settle_after_an_unreadable_base(fork_review, monkeypatch, kind):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, kind, (api.alternate,))
    for turn in range(1, 4):
        event, auth = await api.fire(hint if turn == 1 else None, expected=1, hold=True)
        offer = api.queued_offers.pop(event.source_id)  # The dispatcher keeps this while the turn runs.
        assert await offer(event)
        with _unreadable_base(api, monkeypatch):
            for _ in range(2):  # A turn returns its attempt, and counts, only once.
                refused, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
                assert refused.status == "error" and "base tip could not be verified" in refused.content
                [record] = _pending_repairs(api).values()
                assert (record["attempts"], record["lost"], record["base_refusals"]) == (0, 0, turn)
        assert not _tainted(auth)
        api.now += 301
        if turn < 3:
            del event, offer  # The turn ended without settling the delivery.
    # The last turn still runs, so no poll offers its delivery to another turn or gives it up.
    await api.fire(expected=0)
    assert list(_pending_repairs(api).values()) == [record] and not _gave_up(api)
    if kind == "pr_ci_failure":
        await _admit_ci_failure(api, auth)  # A refusal drops the CI evidence of this turn, so it is read again.
    else:
        result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
        assert result.status == "success", result.content
    settled = read_pr_ledger(api.home)
    [delivery] = settled["deliveries"].values()
    assert delivery["status"] == "queued" and len(settled["prs"]) == 1
    del event, offer
    api.now += 301
    await api.fire(expected=0)
    assert not _pending_repairs(api) and not _gave_up(api)
    assert read_pr_ledger(api.home) == settled


@pytest.mark.asyncio
@pytest.mark.parametrize("base", ["unreadable", "rewritten"])
@pytest.mark.parametrize("dispatched", [False, True])
async def test_pr_remediation_ci_checkout_returns_the_attempt_of_an_unverified_base(
    fork_review, monkeypatch, base, dispatched,
):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_ci_failure", (api.alternate,))
    api.records[_base_ancestry(api.alternate, "e" * 40)] = {
        "status": "diverged", "behind_by": 2, "merge_base_commit": {"sha": "d" * 40},
    }
    for refusals in range(1, 4):
        _, auth = await api.fire(hint if refusals == 1 else None, expected=1)
        with _unreadable_base(api, monkeypatch) if base == "unreadable" else nullcontext():
            if base == "rewritten":
                api.base_tip = "e" * 40
            assert _pre_turn_checkout(auth)["status"] == "deferred"
            if dispatched:
                refused, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix the failing test")
                assert refused.status == "error"
        [record] = _pending_repairs(api).values()
        assert (record["attempts"], record["lost"], record["base_refusals"]) == (0, 0, refusals)
        assert not _tainted(auth) and not _gave_up(api)
        api.base_tip = api.alternate
        api.now += 301
    await api.fire(expected=0)
    [notice] = _gave_up(api)
    assert (notice["reason"], notice["attempts"], notice["base_refusals"]) == ("base_refusal_limit", 0, 3)
    [delivery] = read_pr_ledger(api.home)["deliveries"].values()
    assert delivery["status"] == "unsettled"


@pytest.mark.asyncio
@pytest.mark.parametrize("error", ["control", "disk"])
async def test_pr_remediation_ci_checkout_is_deferred_when_its_refund_fails(fork_review, monkeypatch, error):
    from mimir_cultivate import forge
    from mimir_cultivate.worklink.pr_ownership import PRControlError

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_ci_failure", (api.alternate,))
    _, auth = await api.fire(hint)

    def fail(_binding):
        raise PRControlError("fixture") if error == "control" else OSError("fixture")

    monkeypatch.setattr(forge, "refund_remediation_base_attempt", fail)
    with _unreadable_base(api, monkeypatch):
        assert _pre_turn_checkout(auth)["status"] == "deferred"
    [record] = _pending_repairs(api).values()
    assert (record["attempts"], record.get("base_refusals", 0)) == (1, 0)


@pytest.mark.asyncio
async def test_pr_remediation_restart_after_a_returned_attempt_is_not_indeterminate(fork_review, monkeypatch):
    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_review", (api.alternate,))
    _, auth = await api.fire(hint)
    with _unreadable_base(api, monkeypatch):
        refused, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
        assert refused.status == "error"
    api.now += 301
    api.restart_controller()
    await api.fire(expected=1)
    [record] = _pending_repairs(api).values()
    # The outcome of the refused turn is known: only its successor is charged.
    assert (record["attempts"], record["base_refusals"], record.get("indeterminate", 0)) == (1, 1, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("restart", [False, True])
@pytest.mark.parametrize("kind", _REPAIR_KINDS)
async def test_pr_remediation_shed_repair_waits_without_a_charge(fork_review, monkeypatch, pressure, kind, restart):
    from mimir.billing import Severity
    from mimir_cultivate import repository
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, kind, (api.alternate,))
    event, auth = await api.fire(hint, expected=1, hold=True)
    delivery = auth.repo_review_state.dispatch_binding.delivery_id
    [queued] = _pending_repairs(api).values()
    # Pressure adds its fields only to a delivery that it parks.
    assert queued.keys() == {
        "item", "delivery", "last_offer", "last_read", "expires", "proof", "source_proof", "reviewed_base", "ci_jobs", "actor",
        "recipient", "attempts", "transport", "offer_process", "started", "lost", "base_refusals", "indeterminate",
        "noticed",
    }
    assert queued["attempts"] == 0

    expires = queued["expires"]
    for _ in range(2):
        assert await api.queued_offers.pop(event.source_id)(event)
        [started] = _pending_repairs(api).values()
        assert started["attempts"] == 1
        pressure.severity = Severity.TIGHT
        if kind == "pr_ci_failure":
            await _establish_ci_failure_relevance(api, auth)
        shed = await _shed(api, event, auth)
        since = int(api.now)
        assert (shed["attempts"], shed["lost"], shed["base_refusals"], shed["expires"]) == (0, 0, 0, expires)
        assert shed["pressure_deferral"] == {"priority": "normal", "since": since}
        api.now += 60
        assert await _shed(api, event, auth) == shed  # A turn returns its attempt, and parks its delivery, only once.
        with policy_scope(api.policy):
            repository.cleanup_deferred_pr_checkouts(auth)

        if restart:
            api.restart_controller()
        for _ in range(4):  # More often than any limit. The producer finds the condition again each time.
            api.now += 301
            await api.fire(hint, expected=0)
            assert list(_pending_repairs(api).values()) == [shed]

        pressure.severity = Severity.CLEAR
        event, auth = await api.fire(expected=1, hold=True)
        assert auth.repo_review_state.dispatch_binding.delivery_id == delivery
        [offered] = _pending_repairs(api).values()
        expires += int(api.now) - since
        assert (offered["attempts"], offered["lost"], offered["indeterminate"], offered["expires"]) == (0, 0, 0, expires)
        assert "pressure_deferral" not in offered

    assert await api.queued_offers.pop(event.source_id)(event)
    pressure.severity = Severity.TIGHT
    if kind == "pr_ci_failure":
        await _establish_ci_failure_relevance(api, auth)
    shed = await _shed(api, event, auth)
    api.now = expires + 1
    await api.fire(expected=0)
    assert list(_pending_repairs(api).values()) == [shed]
    assert not _gave_up(api) and not read_pr_ledger(api.home)["deliveries"]


@pytest.mark.asyncio
@pytest.mark.parametrize("hours", [25, 72])
@pytest.mark.parametrize("kind", _REPAIR_KINDS)
async def test_pr_remediation_shed_repair_returns_after_days(fork_review, monkeypatch, pressure, kind, hours):
    from mimir.billing import Severity
    from mimir_cultivate import forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, kind, (api.alternate,))
    event, auth = await api.fire(hint, expected=1)
    reviewed_at = api.now
    pressure.severity = Severity.TIGHT
    if kind == "pr_ci_failure":
        await _establish_ci_failure_relevance(api, auth)
    shed = await _shed(api, event, auth)
    for _ in range(17):
        api.now += 900
        await api.fire(expected=0)
    # The sampled heads around the review are gone after 16 polls already.
    samples = json.loads((api.control / forge._HEAD_SAMPLES).read_text())["records"][f"{REPO}#372"]
    assert min(sample["started_at"] for sample in samples) > reviewed_at
    api.now = reviewed_at + hours * 3600
    await api.fire(expected=0)
    assert list(_pending_repairs(api).values()) == [shed]

    pressure.severity = Severity.CLEAR
    for _ in range(2):  # Also when a turn ends without settling it.
        _, auth = await api.fire(expected=1)
        [offered] = _pending_repairs(api).values()
        assert offered["delivery"] == shed["delivery"]
        assert offered["expires"] == shed["expires"] + hours * 3600
        api.now += 301
    if kind == "pr_ci_failure":
        await _establish_ci_failure_relevance(api, auth)
    result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
    assert result.status == "success", result.content
    assert read_pr_ledger(api.home)["deliveries"][shed["delivery"]]["status"] == "queued"


@pytest.mark.asyncio
async def test_pr_remediation_shed_repair_keeps_its_deadline_when_the_clock_steps_back(
    fork_review, monkeypatch, pressure,
):
    from mimir.billing import Severity

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_mergeability_conflicting", (api.alternate,))
    event, auth = await api.fire(hint, expected=1)
    pressure.severity = Severity.TIGHT
    shed = await _shed(api, event, auth)
    api.now -= 5
    pressure.severity = Severity.CLEAR
    await api.fire(expected=0)
    [record] = _pending_repairs(api).values()
    assert record["pressure_deferral"]["since"] is None
    assert record["expires"] == shed["expires"]


@pytest.mark.asyncio
@pytest.mark.parametrize("unreadable_hours", [1, 25])
async def test_pr_remediation_shed_repair_pauses_again_before_it_is_offered(
    fork_review, monkeypatch, pressure, unreadable_hours,
):
    from mimir.billing import Severity

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_review", (api.alternate,))
    event, auth = await api.fire(hint, expected=1)
    pressure.severity = Severity.TIGHT
    shed = await _shed(api, event, auth)
    api.now += 10 * 3600
    # Pressure allows it, but GitHub does not answer. This time counts.
    pressure.severity = Severity.CLEAR
    api.pr_available = False
    await api.fire(expected=0)
    api.now += unreadable_hours * 3600
    await api.fire(expected=0)
    if unreadable_hours == 25:
        [notice] = _gave_up(api)
        assert (notice["reason"], notice["attempts"]) == ("expired", 0)
        return

    pressure.severity = Severity.TIGHT
    for _ in range(2):
        api.now += 301
        await api.fire(expected=0)
    api.now += 30 * 3600
    await api.fire(expected=0)
    pressure.severity = Severity.CLEAR
    api.pr_available = True
    await api.fire(expected=1)
    [offered] = _pending_repairs(api).values()
    assert "pressure_deferral" not in offered
    assert offered["expires"] == shed["expires"] + 10 * 3600 + 301 + 30 * 3600
    assert not _gave_up(api)


@pytest.mark.asyncio
@pytest.mark.parametrize(("when", "change"), [
    ("parked", "approved"), ("parked", "new_request"), ("parked", "dismissed"), ("parked", None),
    ("offered", "approved"), ("offered", "new_request"), ("same_turn", "approved"), ("same_turn", None),
])
async def test_pr_remediation_shed_change_request_ends_when_its_reviewer_moved_on(
    fork_review, monkeypatch, pressure, when, change,
):
    from mimir.billing import Severity
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_review", (api.alternate,))
    event, auth = await api.fire(hint, expected=1)
    pressure.severity = Severity.TIGHT
    shed = await _shed(api, event, auth)
    api.now += 60 if when == "same_turn" else 25 * 3600

    def review_again():
        if change == "dismissed":
            api.review_rows[0]["state"] = "DISMISSED"
        elif change is not None:  # The row of the older request stays as it is.
            state = "APPROVED" if change == "approved" else "CHANGES_REQUESTED"
            api.review_rows.append(dict(api.review_rows[0], id=102, state=state, submitted_at=api.stamp(api.now)))

    if when == "parked":
        review_again()
    pressure.severity = Severity.CLEAR
    if when == "same_turn":
        review_again()
    elif when == "parked" and change is not None:
        await api.fire(expected=0)
        assert read_pr_ledger(api.home)["deliveries"][shed["delivery"]]["status"] == "refused_stale"
        return
    else:
        _, auth = await api.fire(expected=1)
        if when == "offered":
            review_again()
    result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
    if change is None:
        assert result.status == "success", result.content
    else:
        assert result.status == "error" and "no longer current" in result.content
        assert not read_pr_ledger(api.home)["deliveries"]


@pytest.mark.asyncio
async def test_repair_offer_for_a_change_request_is_not_recorded_as_presented(fork_review, monkeypatch):
    """The script would take the record for a review-only turn that the dismissal has to follow up."""
    from mimir import pollers as framework

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_changes_requested_stale", (api.alternate,))
    event, _ = await api.fire(hint, expected=1)
    [binding] = event.repo_pr_action_scope
    assert binding.candidate_id is not None
    assert framework.read_pr_triage_presentations(api.persist) == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("samples", ["kept", "gone"])
async def test_pr_remediation_change_request_recorded_without_its_base(fork_review, monkeypatch, samples):
    """A delivery that an earlier release recorded can prove its base only from the samples."""
    from mimir_cultivate import forge

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_changes_requested_stale", (api.alternate,))
    await api.fire(hint, expected=1)
    path = api.control / forge._REMEDIATION_DELIVERIES
    pending = json.loads(path.read_text())
    [record] = pending["records"].values()
    del record["reviewed_base"]
    path.write_text(json.dumps(pending))
    api.now += 301
    if samples == "gone":
        (api.control / forge._HEAD_SAMPLES).unlink()
    await api.fire(expected=int(samples == "kept"))
    [record] = _pending_repairs(api).values()
    assert record.get("reviewed_base") == (["main", api.alternate] if samples == "kept" else None)
    assert record["attempts"] == (2 if samples == "kept" else 1)
    assert "pr_remediation_pending_unavailable" not in (api.home.parent / "events.jsonl").read_text()


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["head", "reviews", "diff"])
async def test_pr_remediation_shed_change_request_ends_when_it_changed(fork_review, monkeypatch, pressure, change):
    from mimir.billing import Severity
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_changes_requested_stale", (api.alternate,))
    event, auth = await api.fire(hint, expected=1)
    pressure.severity = Severity.TIGHT
    shed = await _shed(api, event, auth)
    api.now += 25 * 3600
    if change == "head":
        api.pr["head"]["sha"] = api.alternate
    elif change == "reviews":
        api.review_rows[0]["body"] = "Different instructions"
    else:
        # The base was rewritten, so the PR no longer has the reviewed diff.
        api.base_tip = "e" * 40
        api.records[f"repos/{REPO}/compare/{api.base_tip}...{api.head}"] = {
            "behind_by": 0, "base_commit": {"sha": api.base_tip}, "merge_base_commit": {"sha": api.base_tip},
        }
        _diff_tree(api, api.base_tip, "7" * 40, {"file.txt": "3" * 40})
    pressure.severity = Severity.CLEAR
    await api.fire(expected=0)
    assert read_pr_ledger(api.home)["deliveries"][shed["delivery"]]["status"] == "refused_stale"


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", _REPAIR_KINDS)
async def test_pr_remediation_shed_turn_keeps_its_delivery_until_it_ends(fork_review, monkeypatch, pressure, kind):
    from mimir.billing import Severity
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, kind, (api.alternate,))
    event, auth = await api.fire(hint, expected=1, hold=True)
    offer = api.queued_offers.pop(event.source_id)  # The dispatcher keeps this while the turn runs.
    assert await offer(event)
    pressure.severity = Severity.TIGHT
    if kind == "pr_ci_failure":
        await _establish_ci_failure_relevance(api, auth)
    shed = await _shed(api, event, auth)
    api.now += 301
    pressure.severity = Severity.CLEAR
    for _ in range(2):
        await api.fire(expected=0)  # Pressure has cleared, but no other turn gets the delivery of a running one.
        [record] = _pending_repairs(api).values()
        assert (record["transport"], record["attempts"], record["expires"]) == (
            shed["transport"], 0, shed["expires"] + 301)  # Only the time under pressure is added, and only once.
        api.now += 301
    pressure.severity = Severity.TIGHT
    again = await _shed(api, event, auth)
    assert again["pressure_deferral"]["since"] == int(api.now)  # The pause does not wait for a poll.
    api.now += 100
    pressure.severity = Severity.CLEAR
    await api.fire(expected=0)
    [record] = _pending_repairs(api).values()
    assert record["expires"] == shed["expires"] + 401
    result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
    assert result.status == "success", result.content
    [delivery] = read_pr_ledger(api.home)["deliveries"].values()
    assert delivery["status"] == "queued"
    del event, offer
    api.now += 301
    await api.fire(expected=0)
    assert not _pending_repairs(api) and not _gave_up(api)


@pytest.mark.asyncio
@pytest.mark.parametrize("first", ["base", "pressure"])
async def test_pr_remediation_unreadable_base_and_shed_return_one_attempt(fork_review, monkeypatch, pressure, first):
    from mimir.billing import Severity

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_mergeability_conflicting", (api.alternate,))
    pressure.severity = Severity.TIGHT
    event, auth = await api.fire(hint, expected=1)

    async def unreadable_base():
        with _unreadable_base(api, monkeypatch):
            refused, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
        assert refused.status == "error" and "base tip could not be verified" in refused.content

    if first == "base":
        await unreadable_base()
    await _shed(api, event, auth)
    if first == "pressure":
        await unreadable_base()
    [record] = _pending_repairs(api).values()
    # The first of the two returned the attempt, and only that one counts.
    assert (record["attempts"], record["base_refusals"]) == (0, int(first == "base"))
    api.now += 301
    await api.fire(expected=0)
    assert list(_pending_repairs(api).values()) == [record]


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", ["lost_offer_limit", "base_refusal_limit", "expired"])
async def test_pr_remediation_shed_does_not_reset_the_other_limits(fork_review, monkeypatch, pressure, limit):
    from mimir.billing import Severity

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_mergeability_conflicting", (api.alternate,))
    counts = dict.fromkeys(("lost", "base_refusals"), 0)
    for _ in range(0 if limit == "expired" else 2):
        event, auth = await api.fire(hint, expected=1, hold=True)
        hint = None
        offer = api.queued_offers.pop(event.source_id)
        if limit == "base_refusal_limit":
            assert await offer(event)
            with _unreadable_base(api, monkeypatch):
                refused, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
            assert refused.status == "error"
            counts["base_refusals"] += 1
        else:
            counts["lost"] += 1  # The queue forgot the offer.
        del event, offer
        api.now += 301

    pressure.severity = Severity.TIGHT
    event, auth = await api.fire(hint, expected=1)
    if limit == "base_refusal_limit":
        with _unreadable_base(api, monkeypatch):
            refused, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
        assert refused.status == "error"
        counts["base_refusals"] += 1
    if limit == "expired":
        api.now = _pending_repairs(api).popitem()[1]["expires"] - 100
    shed = await _shed(api, event, auth)
    assert {name: shed[name] for name in counts} == counts
    api.now += 301
    await api.fire(expected=0)
    assert not _gave_up(api)  # Nothing is given up under pressure.

    pressure.severity = Severity.CLEAR
    if limit != "base_refusal_limit":
        event, _ = await api.fire(expected=1, hold=True)
        [record] = _pending_repairs(api).values()
        assert {name: record[name] for name in counts} == counts
        api.queued_offers.pop(event.source_id)
        del event
        api.now += 301 if limit == "lost_offer_limit" else 100
    await api.fire(expected=0)
    [notice] = _gave_up(api)
    assert notice["reason"] == limit


@pytest.mark.asyncio
@pytest.mark.parametrize("tight", [False, True])
async def test_pr_remediation_test_completion_turn_cannot_settle_or_park(fork_review, monkeypatch, pressure, tight):
    from mimir.agent import _create_turn_auth_context
    from mimir.billing import Severity
    from mimir.models import AgentEvent, InformationFlowLabels

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_review", (api.alternate,))
    event, auth = await api.fire(hint, expected=1)
    before = _pending_repairs(api)
    completion = AgentEvent(
        trigger="repo_test_complete", channel_id=event.channel_id, extra={"job_id": "rt_one"},
        continuation_auth_context=auth, autonomous_priority=event.autonomous_priority,
    )
    with policy_scope(api.policy):
        followup = _create_turn_auth_context(
            completion, None, policy_version=None, enforce=True, ifc_labels=InformationFlowLabels(),
        )
    assert followup.repo_review_state.dispatch_binding == auth.repo_review_state.dispatch_binding
    pressure.severity = Severity.TIGHT if tight else Severity.CLEAR
    with _review_turn(followup, completion.autonomous_priority):
        result, _ = await _dispatch_tool(api, followup, "code_change", requested_changes="Fix file")
    assert result.status == "error" and "no authorized current-turn PR candidate" in result.content
    assert _pending_repairs(api) == before
    # The delivery is offered again after the turn that got it.
    api.now += 301
    pressure.severity = Severity.CLEAR
    await api.fire(expected=1)


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["queued", "other_transport", "no_transport", "ended", "expired", "no_state"])
async def test_pr_remediation_only_a_running_offer_can_be_shed(fork_review, monkeypatch, tmp_path, case):
    from mimir import pollers
    from mimir_cultivate import forge

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_mergeability_conflicting", (api.alternate,))
    _, auth = await api.fire(hint, hold=case == "queued")
    binding = auth.repo_review_state.dispatch_binding
    if case == "other_transport":
        binding = replace(binding, delivery_transport="another-offer")
    elif case == "no_transport":
        binding = replace(binding, delivery_transport=None)
    elif case == "ended":
        api.now += 301
        forge.pending_remediation_deliveries(api.home, pollers._PR_TRIAGE_PROCESS, lambda _: False, "normal")
    elif case == "expired":
        api.now = binding.expires_at
    elif case == "no_state":
        (tmp_path / "another-home").mkdir()
        binding = replace(binding, home=str(tmp_path / "another-home"))
    before = _pending_repairs(api)
    assert not forge.defer_remediation_pressure(binding, "normal")
    assert _pending_repairs(api) == before
    assert not forge._remediation_was_parked(binding)


@pytest.mark.asyncio
@pytest.mark.parametrize(("parked", "state", "ends"), [
    (True, "CHANGES_REQUESTED", True), (True, "COMMENTED", False), (False, "CHANGES_REQUESTED", False),
])
async def test_pr_remediation_later_approval_ends_only_a_parked_change_request(
    fork_review, monkeypatch, pressure, parked, state, ends,
):
    from mimir import pollers
    from mimir.billing import Severity
    from mimir_cultivate import forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_review", (api.alternate,))
    hint["state"] = api.review_rows[0]["state"] = state
    event, auth = await api.fire(hint, expected=1)
    if parked:
        pressure.severity = Severity.TIGHT
        await _shed(api, event, auth)
        pressure.severity = Severity.CLEAR
    api.review_rows.append(dict(api.review_rows[0], id=102, state="APPROVED", submitted_at=api.stamp(api.now)))
    api.now += 301
    [source] = _pending_repairs(api)
    binding = auth.repo_review_state.dispatch_binding
    assert forge._remediation_was_parked(binding) is parked

    def poll():
        forge.pending_remediation_deliveries(api.home, pollers._PR_TRIAGE_PROCESS, lambda _: False, "normal")

    poll()
    forge.settle_stale_remediation_retry(api.home, source, "offline-provider-token")
    assert bool(read_pr_ledger(api.home)["deliveries"]) is ends
    poll()  # The queue forgets a settled delivery.
    assert (not _pending_repairs(api)) is ends
    assert forge._remediation_was_parked(binding) is (parked and not ends)


@pytest.mark.asyncio
async def test_pr_remediation_overlapping_retry_cannot_claim_a_shed_offer(fork_review, monkeypatch, pressure):
    from mimir import pollers
    from mimir.billing import Severity
    from mimir_cultivate import forge

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_review", (api.alternate,))
    await api.fire(hint)
    api.now += 301
    # A slow poll selects the delivery. Before it claims it, another poll offers it to a turn, and pressure sheds that.
    [(source, _)], _ = forge.pending_remediation_deliveries(
        api.home, pollers._PR_TRIAGE_PROCESS, lambda _: False, "normal",
    )
    api.now += 301
    event, auth = await api.fire(expected=1)
    pressure.severity = Severity.TIGHT
    shed = await _shed(api, event, auth)
    late = replace(auth.repo_review_state.dispatch_binding, delivery_transport=None)
    assert forge.claim_remediation_delivery(late, source, "late-transport", pollers._PR_TRIAGE_PROCESS) is None
    assert _pending_repairs(api) == {source: shed}


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["settled", "missing"])
async def test_pr_remediation_retry_of_a_forgotten_delivery_binds_as_new(fork_review, monkeypatch, tmp_path, state):
    from mimir_cultivate import forge

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_review", (api.alternate,))
    home = api.home if state == "settled" else tmp_path / "another-home"
    home.mkdir(exist_ok=True)
    # Another poll can settle the delivery between its selection here and its new binding.
    binding, _ = forge.bind_remediation_review(
        home, REPO, "offline-provider-token", BOT, hint, "collaborator", False, "forgotten-source",
    )
    assert binding.candidate_id is not None
    assert binding.expires_at == int(binding.feedback_at) + forge._HANDOFF_LIFETIME


@pytest.mark.asyncio
@pytest.mark.parametrize("released", ["priority_raised", "check_fails", "no_arbiter"])
async def test_pr_remediation_shed_delivery_waits_only_for_a_refusal(
    fork_review, monkeypatch, caplog, pressure, released,
):
    from mimir.billing import Severity
    from mimir.tools import registry

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_review", (api.alternate,))
    pressure.severity = Severity.TIGHT
    event, auth = await api.fire(hint, expected=1)
    await _shed(api, event, auth)
    api.now += 1  # Nothing but pressure holds the delivery back.
    await api.fire(expected=0)
    if released == "priority_raised":  # The operator overrides the priority of the poller.
        api.config = replace(api.config, priority="high")
    elif released == "check_fails":
        def fail(**_):
            raise OSError("fixture quota state is unavailable")

        monkeypatch.setitem(registry._STATE, "arbiter", SimpleNamespace(should_fire=fail))
    else:
        monkeypatch.setitem(registry._STATE, "arbiter", None)
    event, auth = await api.fire(expected=1)
    assert ("arbiter check failed" in caplog.text) is (released == "check_fails")
    with _review_turn(auth, event.autonomous_priority):  # That turn is let through as well.
        result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
    assert result.status == "success", result.content


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["pr_mergeability_conflicting", "pr_changes_requested_stale", "pr_ci_failure"])
async def test_pr_remediation_shed_repair_continues_at_a_moved_base(fork_review, monkeypatch, pressure, kind):
    from mimir.billing import Severity
    from mimir_cultivate import repository
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger
    from tests.test_pr_checkout_lease import _git

    api = fork_review
    bases = (api.alternate, _commit_on(api, api.alternate, "new-base"))
    hint, moved = await _repair_hints(api, monkeypatch, kind, bases)
    await api.fire(hint)  # This turn uses up one attempt.
    api.now += 301
    event, auth = await api.fire(expected=1)
    pressure.severity = Severity.TIGHT
    if kind == "pr_ci_failure":
        await _establish_ci_failure_relevance(api, auth)
    await _shed(api, event, auth)
    with policy_scope(api.policy):
        repository.cleanup_deferred_pr_checkouts(auth)
    [(source, shed)] = _pending_repairs(api).items()
    api.now += 301
    api.base_tip = bases[1]
    _git(api.bare, "update-ref", "refs/heads/main", bases[1])
    await api.fire(moved, expected=0)  # The producer finds the same repair again; it stays one parked delivery.
    assert _pending_repairs(api) == {source: shed}

    pressure.severity = Severity.CLEAR
    api.now += 299
    _, auth = await api.fire(expected=1)
    [(carried, record)] = _pending_repairs(api).items()
    assert carried != source and record["item"]["base_sha"] == bases[1]
    assert (record["attempts"], record["expires"]) == (2, shed["expires"] + 600)
    assert "pressure_deferral" not in record
    if kind == "pr_ci_failure":
        await _admit_ci_failure(api, auth)
    else:
        result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
        assert result.status == "success", result.content
    [delivery] = read_pr_ledger(api.home)["deliveries"].values()
    assert delivery["status"] == "queued"


@pytest.mark.asyncio
@pytest.mark.parametrize("decision, checks", [("code_change", 2), ("no_job", 1)])
async def test_pr_remediation_late_call_cannot_settle_an_ended_offer(fork_review, monkeypatch, decision, checks):
    from mimir import pollers
    from mimir_cultivate import forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_review", (api.alternate,))
    _, auth = await api.fire(hint)

    def turn_ends():
        # A tool thread can outlive its cancelled turn. The next poll then releases the offer.
        api.now += 301
        [(_, offered)], _ = forge.pending_remediation_deliveries(
            api.home, pollers._PR_TRIAGE_PROCESS, lambda _: False, "normal",
        )
        assert offered["number"] == 372

    _during_live_check(monkeypatch, checks, turn_ends)
    fields = {"requested_changes": "Fix file"} if decision == "code_change" else {"reason": "no_change"}
    late, _ = await _dispatch_tool(api, auth, decision, **fields)
    assert late.status == "error" and "offer is no longer current" in late.content
    assert not read_pr_ledger(api.home)["deliveries"] and not _tainted(auth)
    [record] = _pending_repairs(api).values()
    assert (record["attempts"], record["transport"]) == (1, None)


@pytest.mark.asyncio
@pytest.mark.parametrize("settled", [False, True])
async def test_pr_remediation_checkout_deferral_needs_an_open_delivery(fork_review, monkeypatch, settled):
    from mimir_cultivate import forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_review", (api.alternate,))
    _, auth = await api.fire(hint)
    binding = auth.repo_review_state.dispatch_binding
    if settled:
        result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
        assert result.status == "success", result.content
        before = _pending_repairs(api)
        assert not forge.defer_remediation_review(binding, job_id=None)
        assert _pending_repairs(api) == before
        return
    assert forge.defer_remediation_review(binding, job_id=None)
    deferred = _pending_repairs(api)
    assert [(row["attempts"], row["base_refusals"]) for row in deferred.values()] == [(0, 0)]
    # The delivery now waits for the checkout. This turn can neither settle nor return it again.
    assert not forge.defer_remediation_review(binding, job_id=None)
    refused, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
    assert refused.status == "error" and "offer is no longer current" in refused.content
    assert _pending_repairs(api) == deferred and not read_pr_ledger(api.home)["deliveries"]


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["closed", "source_unreadable", "source_check_failed", "base_unreadable"])
async def test_pr_remediation_start_refuses_only_a_stale_source(fork_review, monkeypatch, case):
    from mimir import poller_hooks, pollers

    api = fork_review
    hooks = poller_hooks._CORE_HOOK_PROFILES["github"].hooks
    if case == "source_check_failed":
        async def fail(_event):
            raise OSError("fixture source read failed")

        hooks = replace(hooks, recovery_relevance=lambda _: fail)
    api.config = replace(api.config, hooks=hooks)
    [hint] = await _repair_hints(api, monkeypatch, "pr_review", (api.alternate,))
    event, _ = await api.fire(hint, hold=True)
    if case == "closed":
        api.pr["state"] = "closed"
    elif case == "source_unreadable":
        api.pr_available = False
    elif case == "base_unreadable":
        monkeypatch.setattr(pollers, "_github_api_attestation", lambda endpoint, token, **kwargs: (
            (503, None) if "/git/ref/" in endpoint else api.http(endpoint, token, **kwargs)
        ))
    assert await api.queued_offers.pop(event.source_id)(event) == (
        {"reason": "pr_closed", "repo": REPO, "number": 372} if case == "closed" else True)
    [record] = _pending_repairs(api).values()
    assert (record["started"], record["attempts"]) == (case != "closed", int(case != "closed"))


@pytest.mark.asyncio
async def test_pr_remediation_handoff_starts_with_lagging_base_projection(fork_review, monkeypatch):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    await api.fire()
    api.now += 10
    api.assignment()
    # The branch was already ahead of the PR's recorded base at the offer.
    api.base_tip = "e" * 40
    api.records[_base_ancestry(api.alternate, api.base_tip)] = {
        "status": "ahead", "behind_by": 0, "merge_base_commit": {"sha": api.alternate},
    }
    event, auth = await api.fire(api.feedback("pr_review")[0], hold=True)
    binding = auth.repo_review_state.dispatch_binding
    assert binding.handoff and binding.candidate_id is not None and binding.base_sha == api.alternate
    assert await api.queued_offers.pop(event.source_id)(event)
    result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix file")
    assert result.status == "success", result.content
    order = read_pr_ledger(api.home)["deliveries"][binding.delivery_id]["order"]
    assert order["ownership_basis"] == "assigned" and order["base_oid"] == api.base_tip


@pytest.mark.asyncio
async def test_pr_remediation_review_only_turn_without_an_offer_runs(fork_review, monkeypatch):
    from mimir import poller_hooks
    from mimir_cultivate import forge

    api = fork_review
    api.config = replace(api.config, hooks=poller_hooks._CORE_HOOK_PROFILES["github"].hooks)
    [hint] = await _repair_hints(api, monkeypatch, "pr_review", (api.alternate,))

    def unavailable(*_):
        raise OSError("fixture protected state is unavailable")

    monkeypatch.setattr(forge, "claim_remediation_delivery", unavailable)
    event, auth = await api.fire(hint, hold=True)
    binding = auth.repo_review_state.dispatch_binding
    assert binding.candidate_id is None and "Review-only triage" in event.content
    # The ordinary relevance check still applies; there is no offer to start.
    assert await api.queued_offers.pop(event.source_id)(event) is True
    assert not (api.control / "triage-deliveries-v1.json").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("path, kind, change", [
    *((path, kind, change) for path in ("retry", "discovery") for kind, change in (
        ("pr_mergeability_conflicting", "base"), ("pr_changes_requested_stale", "base"), ("pr_ci_failure", "base"),
        ("pr_mergeability_conflicting", "head"), ("pr_mergeability_conflicting", "base_ref"),
        ("pr_mergeability_conflicting", "same_base"), ("pr_changes_requested_stale", "review"),
        ("pr_changes_requested_stale", "source_proof"), ("pr_ci_failure", "ci_jobs"),
    )),
    # Discovery finds these two by their own source.
    ("retry", "pr_review", "feedback_anchor"), ("retry", "pr_mergeability_conflicting", "occupied"),
    *(("retry", "pr_mergeability_conflicting", spent) for spent in ("attempts", "lost", "base_refusals")),
])
async def test_pr_remediation_budget_follows_only_the_same_repair(fork_review, monkeypatch, path, kind, change):
    """Only the same repair at a moved base continues a budget, and only until a limit is reached."""
    from mimir import pollers
    from mimir_cultivate import forge

    api = fork_review
    _, auth = await api.fire((await _repair_hints(api, monkeypatch, kind, (api.alternate,)))[0])
    binding = auth.repo_review_state.dispatch_binding
    old_source = forge._triage_source(binding)
    api.now += 301
    process = pollers._PR_TRIAGE_PROCESS
    forge.pending_remediation_deliveries(api.home, process, lambda _: False, "normal")
    api.now += 301
    [before] = _pending_repairs(api).values()
    assert before["attempts"] == 1 and before["transport"] is None

    moved = replace(
        binding, delivery_id="moved-delivery",
        base_sha=api.alternate if change == "same_base" else "e" * 40,
        derived_version=("another-drift" if kind == "pr_mergeability_conflicting" else binding.derived_version),
    )
    if change == "head":
        moved = replace(moved, head=replace(moved.head, head_sha="d" * 40))
    elif change == "base_ref":
        moved = replace(moved, base_ref="release")
    elif change == "review":
        moved = replace(moved, derived_version="another-review")
    elif change == "source_proof":
        moved = replace(moved, source_proof="another-proof")
    elif change == "ci_jobs":
        moved = replace(moved, ci_jobs=(replace(moved.ci_jobs[0], job_id=20),))
    source = forge._triage_source(moved)
    pending = api.control / "triage-deliveries-v1.json"
    records = {old_source: before}
    if change == "occupied":
        records[source] = dict(before, delivery="another-delivery")
    elif change in {"attempts", "lost", "base_refusals"}:
        before[change] = 3
    pending.write_text(json.dumps({"version": 1, "records": records}))
    unchanged = pending.read_bytes()

    receipt = forge.claim_remediation_delivery(
        moved, old_source if path == "retry" else None, "new-transport", process,
    )
    if path == "retry" and change == "base":
        assert receipt == (before["expires"], (source, "new-transport"))
        [(carried, record)] = _pending_repairs(api).items()
        assert carried == source and record["attempts"] == 1 and record["item"]["base_sha"] == moved.base_sha
    elif path == "retry":
        assert receipt is None and pending.read_bytes() == unchanged
    elif change == "base":
        assert receipt == (before["expires"], None) and pending.read_bytes() == unchanged
    else:
        assert receipt is not None and receipt[1] == (source, "new-transport")
        records = _pending_repairs(api)
        assert records[old_source] == before and records[source]["attempts"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("kind, change, settled", [
    ("pr_mergeability_conflicting", "base", False), ("pr_mergeability_rebase", "base", False),
    ("pr_changes_requested_stale", "base", False), ("pr_ci_failure", "base", False),
    ("pr_mergeability_conflicting", "same_base", True), ("pr_changes_requested_stale", "review", True),
    ("pr_changes_requested_stale", "source_proof", True),
])
async def test_pr_remediation_settles_only_a_changed_source(fork_review, monkeypatch, kind, change, settled):
    from mimir import pollers
    from mimir_cultivate import forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    bases = (api.alternate, "e" * 40)
    _, auth = await api.fire((await _repair_hints(api, monkeypatch, kind, bases))[0])
    binding = auth.repo_review_state.dispatch_binding
    source = forge._triage_source(binding)
    api.now += 301
    forge.pending_remediation_deliveries(api.home, pollers._PR_TRIAGE_PROCESS, lambda _: False, "normal")
    if change != "same_base":
        api.base_tip = bases[1]
    if change == "same_base":
        api.records[f"repos/{REPO}/compare/{api.alternate}...{api.head}"]["behind_by"] = 7
    elif change == "review":
        api.review_rows[0]["body"] = "Different instructions"
    elif change == "source_proof":
        records = _pending_repairs(api)
        records[source]["source_proof"] = "another-proof"
        (api.control / "triage-deliveries-v1.json").write_text(json.dumps({"version": 1, "records": records}))
    api.calls.clear()
    forge.settle_stale_remediation_retry(api.home, source, "offline-provider-token")
    assert api.calls  # The verdict came from live reads.
    deliveries = read_pr_ledger(api.home)["deliveries"]
    assert {key: row["status"] for key, row in deliveries.items()} == (
        {binding.delivery_id: "refused_stale"} if settled else {})


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["idle", "offered", "expired", "no_recipient", "missing"])
async def test_pr_remediation_settles_only_an_idle_pending_delivery(fork_review, monkeypatch, state):
    from mimir import pollers
    from mimir_cultivate import forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    [hint] = await _repair_hints(api, monkeypatch, "pr_mergeability_conflicting", (api.alternate,))
    _, auth = await api.fire(hint)
    source = forge._triage_source(auth.repo_review_state.dispatch_binding)
    api.pr["state"] = "closed"  # The source is conclusively stale.
    if state != "offered":  # An overlapping poll can offer the delivery again before this one settles it.
        api.now += 301
        forge.pending_remediation_deliveries(api.home, pollers._PR_TRIAGE_PROCESS, lambda _: False, "normal")
    if state == "expired":
        api.now = _pending_repairs(api)[source]["expires"]
    elif state == "no_recipient":
        records = _pending_repairs(api)
        records[source]["recipient"] = None
        (api.control / "triage-deliveries-v1.json").write_text(json.dumps({"version": 1, "records": records}))
    before = _pending_repairs(api)
    forge.settle_stale_remediation_retry(
        api.home, "another-source" if state == "missing" else source, "offline-provider-token",
    )
    assert _pending_repairs(api) == before
    assert [row["status"] for row in read_pr_ledger(api.home)["deliveries"].values()] == (
        ["refused_stale"] if state == "idle" else [])


@pytest.mark.asyncio
@pytest.mark.parametrize("kind, outdated", [
    *((kind, "base") for kind in _REPAIR_KINDS[1:]),
    ("pr_mergeability_rebase", "version"), ("pr_mergeability_conflicting", "version"),
])
async def test_pr_remediation_only_a_retry_refreshes_an_outdated_hint(fork_review, monkeypatch, kind, outdated):
    api = fork_review
    bases = (api.alternate, "e" * 40)
    hint, moved = await _repair_hints(api, monkeypatch, kind, bases)
    if outdated == "base":
        api.base_tip = bases[1]
        await api.fire(hint, expected=0)
        assert not api.last_deliveries
    else:
        _, auth = await api.fire(dict(hint, source_version=moved["source_version"]))
        assert auth.repo_review_state.dispatch_binding.candidate_id is None
    assert not (api.control / "triage-deliveries-v1.json").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("crash_after_start", [False, True])
async def test_pr_remediation_delivery_attempt_limit(fork_review, monkeypatch, crash_after_start):
    from mimir.event_logger import EventLogger
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    await api.fire()
    api.now += 10
    item, _ = api.feedback()
    first, auth = await api.fire(item)
    binding = auth.repo_review_state.dispatch_binding
    assert binding.candidate_id in first.content
    assert not read_pr_ledger(api.home)["deliveries"]
    api.now += 299
    if crash_after_start:
        api.restart_controller()
    await api.fire()
    api.now += 1
    repeated, second_auth = await api.fire(expected=1)
    api.now += 300
    if crash_after_start:
        api.restart_controller()
    last, last_auth = await api.fire(expected=1)
    assert last.extra["items"][0]["delivery_key"] != repeated.extra["items"][0]["delivery_key"]
    for auth in (second_auth, last_auth):
        same = auth.repo_review_state.dispatch_binding
        assert same.delivery_id == binding.delivery_id and same.expires_at == binding.expires_at
        assert same.candidate_id != binding.candidate_id
    api.now += 300
    if crash_after_start:
        api.restart_controller()
    with monkeypatch.context() as patch:
        log_durable = EventLogger.log_durable_sync

        def fail_terminal_notice(logger, event_type, **fields):
            if event_type == "pr_remediation_delivery_gave_up":
                raise OSError("fixture notice write interrupted")
            log_durable(logger, event_type, **fields)

        patch.setattr(EventLogger, "log_durable_sync", fail_terminal_notice)
        await api.fire()
    pending = api.control / "triage-deliveries-v1.json"
    [record] = json.loads(pending.read_text())["records"].values()
    assert record["attempts"] == 3 and not record["noticed"]
    assert record.get("indeterminate", 0) == (3 if crash_after_start else 0)
    api.restart_controller()
    await api.fire()
    ledger = read_pr_ledger(api.home)
    assert not ledger["prs"]
    assert ledger["deliveries"][binding.delivery_id]["status"] == "unsettled"
    await api.fire(item, expected=0)
    notices = [row for row in map(json.loads, (api.home.parent / "events.jsonl").read_text().splitlines())
               if row.get("type") == "pr_remediation_delivery_gave_up"]
    assert len(notices) == 1
    assert notices[0]["reason"] == "attempt_limit"
    assert notices[0]["attempts"] == 3
    assert "Fix README" not in json.dumps(notices)


@pytest.mark.asyncio
async def test_pr_remediation_delivery_reconciles_legacy_indeterminate_offer_once(fork_review, monkeypatch):
    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    _, auth = await api.fire(api.feedback("pr_review")[0], hold=True)
    pending = api.control / "triage-deliveries-v1.json"
    legacy = json.loads(pending.read_text())
    [record] = legacy["records"].values()
    for field in ("offer_process", "started", "lost"):
        del record[field]
    pending.write_text(json.dumps(legacy))
    api.restart_controller()
    api.now += 301
    _, retry = await api.fire(expected=1, hold=True)
    assert retry.repo_review_state.dispatch_binding.delivery_id == auth.repo_review_state.dispatch_binding.delivery_id
    api.now += 301
    await api.fire(expected=0)
    [record] = json.loads(pending.read_text())["records"].values()
    assert (record["attempts"], record["indeterminate"], record["lost"]) == (1, 1, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("policy_change", ["revoked", "expired"])
async def test_pr_remediation_dispatch_exact_return_still_requires_live_policy(fork_review, monkeypatch, policy_change):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    await api.fire()
    api.now += 10
    api.assignment()
    _, initial = await api.fire(api.feedback("pr_review")[0])
    binding = initial.repo_review_state.dispatch_binding
    assert binding.candidate_id and binding.handoff
    api.pr["head"]["sha"] = api.alternate
    for _ in range(17):
        api.now += 10
        await api.fire()
    if policy_change == "revoked":
        api.pr["assignees"] = []
    else:
        api.now = binding.handoff.expires_at
    api.pr["head"]["sha"] = api.head
    api.now += 10
    (api.control / "head-samples-v1.json").unlink()
    await _cold_pr_controller(api, api.feedback("pr_review", event_id=105)[0], admitted=False)
    ledger = read_pr_ledger(api.home)
    assert not ledger["prs"]
    assert {row["status"] for row in ledger["deliveries"].values()} == (
        {"unsettled"} if policy_change == "expired" else set()
    )


def _pytest_job_log(test, *, name="test_input", frames=(), missing=None, second=None, captured=()):
    error = "FileNotFoundError" if missing else "AssertionError"
    lines = [
        "=================================== FAILURES ===================================",
        f"__________________________________ {name} __________________________________",
        f"{test}:12: in {name}",
        "    check_value()",
    ]
    for frame in frames:
        lines.extend([f"{frame}:4: in check_value", "    load_value()"])
    lines.append(f"E   FileNotFoundError: [Errno 2] No such file or directory: '{missing}'" if missing
                 else "E   AssertionError: unexpected value")
    if captured:
        lines.extend(["----------------------------- Captured stdout call -----------------------------", *captured])
    lines += [
        "=========================== short test summary info ============================",
        f"FAILED {test}::{name} - {error}: unexpected value",
    ]
    if second:
        lines.append(f"FAILED {second}::test_second - AssertionError")
    lines.extend([f"{2 if second else 1} failed, 15 passed in 0.51s", "##[error]Process completed with exit code 1."])
    return "".join(f"2026-12-14T12:00:00.0000000Z {line}\n" for line in lines).encode()


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["related", "unrelated", "uncorroborated", "split_diagnostics", "green",
                                  "green_report", "replaced", "partial", "override", "edited_override",
                                  "mixed_evidence", "multiple_jobs", "changed_diagnostic", "import_only",
                                  "input_only", "mixed_paths", "wrong_role", "split_jobs", "frozen_limit",
                                  "partial_marker", "omitted_support", "omitted_direct", "omitted_causal",
                                  "unusable_support", "partial_runs", "closing_checks", "closing_runs",
                                  "missing_locator", "post_capture_missing_locator", "post_capture_replaced",
                                  "post_capture_green", "sibling_missing_log", "sibling_unusable_log",
                                  "replacement_during_final_log"])
async def test_pr_remediation_ci_dispatch_exact_evidence(fork_review, monkeypatch, case, request):
    from mimir import github_identity
    from mimir_cultivate import ci, forge
    from mimir_cultivate.worklink import pr_ownership as ownership
    from tests.test_pr_checkout_lease import _git

    api = fork_review
    path_cases = {
        "import_only", "input_only", "mixed_paths", "wrong_role", "split_diagnostics",
        "changed_diagnostic", "split_jobs", "frozen_limit", "partial_marker", "omitted_causal",
        "omitted_support", "unusable_support",
    }
    omitted_cases = {"omitted_support", "omitted_direct", "omitted_causal"}
    incomplete_reads = {"partial", "partial_runs", "closing_checks", "closing_runs", "missing_locator"}
    unresolved_siblings = {"sibling_missing_log", "sibling_unusable_log"}
    post_capture = {"post_capture_missing_locator", "post_capture_replaced", "post_capture_green"}
    failing_test = "tests/test_input.py"
    module, data = "transform.py", "fixture.json"
    changed = ()
    if case in path_cases:
        (api.source / module).write_text("VALUE = 3\n")
        (api.source / data).write_text('{"value": 3}\n')
        changed = (module, data)
    elif case not in {"unrelated", "override", "edited_override"} | unresolved_siblings:
        (api.source / failing_test).parent.mkdir(exist_ok=True)
        (api.source / failing_test).write_text("def test_input():\n    assert 2 == 3\n")
        changed = (failing_test,)
    if changed:
        _git(api.source, "add", *changed)
        _git(api.source, "commit", "-qm", "Change test evidence paths")
        api.head = api.pr["head"]["sha"] = _git(api.source, "rev-parse", "HEAD")
        _git(api.source, "push", "-q", "origin", "HEAD:refs/pull/372/head")
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    monkeypatch.setattr(github_identity, "confirm_github_identity", lambda *_: BOT)
    api.checks = [_ci_job(api)]
    imports = (module,) if case in path_cases - {"input_only"} else ()
    inputs = (data,) if case in {"input_only", "mixed_paths", "split_diagnostics", "split_jobs"} else ()
    log = _pytest_job_log("tests/unrelated.py" if case == "unrelated" else failing_test,
                          frames=imports, missing=inputs[0] if inputs else None)
    if case == "uncorroborated":
        log = b"FAILED tests/test_input.py::test_input - arbitrary diagnostic\n"
    if case == "split_diagnostics":
        log = _pytest_job_log(failing_test, frames=imports, second="tests/test_other.py")
    if case == "wrong_role":
        log = _pytest_job_log(failing_test, missing=module, captured=(f"{module}:12: in fake_frame",))
    if case == "unusable_support":
        log = _pytest_job_log(failing_test, frames=(f"../{module}",))
    if case in omitted_cases:
        omitted_line = {
            "omitted_support": f"{module}:4: in check_value".encode(),
            "omitted_direct": b"    check_value()",
            "omitted_causal": b"    load_value()",
        }[case]
        log = log.replace(omitted_line + b"\n", omitted_line + b"x" * ci.LOG_EXCERPT_BYTES + b"\n", 1)
    captures = []
    if case in {"mixed_evidence", "multiple_jobs", "split_jobs"} | unresolved_siblings:
        for check_id, job_id in ([(10, 20), (11, 21)] if case == "mixed_evidence" else [(10, 20)]):
            api.checks.append(_ci_job(api, check_id, 28, job_id, name=f"tests {job_id}"))

    def capture(repo, job, **kwargs):
        captures.append((repo, job, kwargs["limit"]))
        api.calls.append(f"capture:{job}")
        if case == "replacement_during_final_log" and len(captures) == 3:
            api.checks.append(_ci_job(api, 10, 29, 20, suite=43))
        if case == "edited_override" and len(captures) == 1:
            api.comment_rows[0]["updated_at"] = api.stamp(api.now)
        if case in {"changed_diagnostic", "frozen_limit"} and len(captures) == 3:
            if case == "frozen_limit":
                state = auth.repo_review_state
                changed_version = hashlib.sha256(
                    json.dumps((f"{failing_test}::test_different_failure", imports, inputs)).encode(),
                ).hexdigest()
                object.__setattr__(state, "ci_remediation_limit", replace(
                    state.ci_remediation_limit, failure_diagnostic=changed_version,
                ))
            return _pytest_job_log(failing_test, name="test_different_failure", frames=imports), ""
        if case == "split_jobs":
            return _pytest_job_log(failing_test, frames=imports if job == 19 else (),
                                   missing=data if job == 20 else None), ""
        if job in {20, 21} and case in {"mixed_evidence", "sibling_missing_log"}:
            return b"", "log expired"
        if job == 20 and case == "sibling_unusable_log":
            return b"FAILED tests/test_input.py::test_input - incomplete summary\n", ""
        if case in omitted_cases:
            excerpt = ci._select_excerpt(BytesIO(log), kwargs["limit"], kwargs["token"])
            assert b"[omitted " in excerpt and f"FAILED {failing_test}::test_input".encode() in excerpt
            if case == "omitted_support":
                assert f"{module}:4:".encode() not in excerpt
            if case == "omitted_causal":
                assert f"{module}:4:".encode() in excerpt
            return excerpt, ""
        return log + b"\n" + b"teardown output\n" * 240, ""

    monkeypatch.setattr(ci, "capture_job_log", capture)
    (api.home / "repositories.yaml").write_text(
        f"repositories:\n  - slug: {REPO}\n    root: {api.source}\n    mode: rw\n"
        f"    origin: https://github.com/{REPO}.git\n    base_branch: main\n    test_suites:\n"
        "      - name: focused\n        default: true\n        command: git rev-parse HEAD\n",
    )
    if case in {"override", "edited_override", "partial_marker"}:
        marker = "WORKLINK_REMEDIATION_SCOPE " + json.dumps({
            "head": api.head, "paths": ["docs/literal.md"], "reason": "operator-approved exact repair",
        })
        api.comment_rows = [dict(_feedback("issue_comment", id=901), body=marker,
                                 created_at=api.stamp(api.now - 1), updated_at=api.stamp(api.now - 1))]
    head = api.pr["head"]
    event, auth = await api.fire({
        "prompt": "subprocess excerpt must not be copied", "event_type": "pr_ci_failure",
        "repo": REPO, "number": 372, "url": PR_URL, "author": BOT,
        "head_sha": api.head, "head_repo": REPO, "head_ref": head["ref"], "head_remote": "origin",
        "base_ref": "main", "base_sha": api.alternate,
        "source_version": forge.remediation_check_version(api.checks),
    })
    assert "subprocess excerpt" not in event.content
    checkout, _ = await _review_tool(api, auth, "repo_checkout", {"repository": REPO, "pull_request": 372})
    assert checkout.status == "success" and api.head in checkout.content, checkout.content
    arguments = {
        "repository": REPO, "pull_request": 372, "mode": "base",
        "failing_test": "tests/unrelated.py" if case in {"unrelated", "override", "edited_override"} else failing_test,
        "imported_modules": () if case in {
            "import_only", "partial_marker", "omitted_support", "omitted_causal", "unusable_support",
        } else imports,
        "inputs": () if case == "input_only" else inputs,
    }
    if case in {"override", "edited_override"}:
        arguments["paths"] = ("docs/literal.md",)
    if case == "partial_marker":
        arguments["paths"] = ("docs/literal.md", module)
    diff, _ = await _review_tool(api, auth, "repo_diff", arguments)
    if case == "unrelated":
        assert "ci_failure_unrelated" in diff.content
    elif case in {"uncorroborated", "split_diagnostics", "split_jobs", "wrong_role",
                  "unusable_support"} | omitted_cases | unresolved_siblings:
        assert "ci_failure_inconclusive" in diff.content
        assert auth.repo_review_state.ci_remediation_limit is None
    else:
        assert "ci_failure_related" in diff.content, diff.content
    if case in {"green", "green_report"}:
        api.checks.append(_ci_job(api, 10, 28, 20, conclusion="success", attempt=2))
    if case == "replaced":
        api.checks.append(_ci_job(api, 10, 29, 20, suite=43))
    if case in incomplete_reads:
        def make_checks_incomplete():
            if len(captures) == (2 if case.startswith("closing_") else 1):
                if case in {"partial", "closing_checks"}:
                    api.total_checks = len(api.checks) + 1
                elif case == "missing_locator":
                    api.checks[0].pop("details_url", None)
                else:
                    api.total_workflows = len(api.workflows) + 1

        api.after_checks = make_checks_incomplete
    if case in post_capture:
        checks_after_capture = 0

        def change_during_evidence_read():
            nonlocal checks_after_capture
            if len(captures) != 2:
                return
            checks_after_capture += 1
            # Change the generation before the closing source guard, not
            # during the first post-log observation.
            if checks_after_capture != 2:
                return
            if case == "post_capture_missing_locator":
                api.checks[0]["details_url"] = f"https://github.com/{REPO}/actions/runs/28"
            elif case == "post_capture_green":
                api.checks.append(_ci_job(api, 10, 28, 20, conclusion="success", attempt=2))
            else:
                api.checks.append(_ci_job(api, 10, 29, 20, suite=43))

        api.after_checks = change_during_evidence_read
    if case in {"green_report", "unrelated"}:
        monkeypatch.setattr(github_identity, "_verified_identity", (
            BOT, github_identity.credential_fingerprint(api.config.env["GITHUB_TOKEN"]),
        ))
        reply = ("The displayed checks now show success; no edits were requested." if case == "green_report"
                 else "This failure is unrelated to the PR diff.")
        comment, _ = await _review_tool(api, auth, "pr_comment", {
            "repository": REPO, "pull_request": 372, "body": reply,
        })
        assert comment.status == "success", comment.content
        settled, _ = await _dispatch_tool(
            api, auth, "no_job", reason="green_rerun" if case == "green_report" else "unrelated_ci",
        )
        assert settled.status == "success", settled.content
        ledger = ownership.read_pr_ledger(api.home)
        [delivery] = ledger["deliveries"].values()
        assert api.posted == [reply] and not ledger["prs"] and delivery["status"] == "no_job"
        return
    before = ownership.read_pr_ledger(api.home)
    api.calls.clear()
    result, calls = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix the test failure")
    assert calls
    ledger = ownership.read_pr_ledger(api.home)
    if case not in {"related", "override", "mixed_evidence", "multiple_jobs", "import_only", "input_only",
                    "mixed_paths", "partial_marker"}:
        assert result.status == "error", result.content
        assert ledger == before and not api.posted
        expected_captures = (
            3 if case in {"changed_diagnostic", "frozen_limit", "replacement_during_final_log"}
            else 2 if case in {"split_jobs", "closing_checks", "closing_runs"} | unresolved_siblings | post_capture
            else 1
        )
        assert len(captures) == expected_captures
        if case in {"changed_diagnostic", "frozen_limit"}:
            assert api.calls.count("capture:19") == 2
        if case in {"uncorroborated", "split_diagnostics", "split_jobs", "wrong_role",
                    "changed_diagnostic", "frozen_limit", "edited_override",
                    "unusable_support", "post_capture_missing_locator"} | omitted_cases | unresolved_siblings | incomplete_reads:
            assert "worklink_run deferred" in result.content
        if case in incomplete_reads:
            assert "current CI checks, workflow runs or jobs could not be verified" in result.content
        if case in post_capture:
            assert checks_after_capture == 2
        if case in {"green", "replaced", "post_capture_replaced", "post_capture_green", "replacement_during_final_log"}:
            assert "worklink_run refused" in result.content
        if case == "replacement_during_final_log":
            assert api.records[f"repos/{REPO}/actions/jobs/19"]["conclusion"] == "failure"
            assert f"repos/{REPO}/commits/{api.head}/check-runs?filter=all&per_page=100" in api.calls[
                len(api.calls) - api.calls[::-1].index("capture:19"):
            ]
            delivery_id = auth.repo_review_state.dispatch_binding.delivery_id
            api.now += 301
            await api.fire()
            ledger = ownership.read_pr_ledger(api.home)
            assert not ledger["prs"] and ledger["deliveries"][delivery_id]["status"] == "refused_stale"
        return
    assert result.status == "success", result.content
    [row] = ledger["deliveries"].values()
    order = row["order"]
    assert row["status"] == "queued" and ledger["prs"][f"{REPO}#372"]["order"] == order
    assert order["suite_ids"] == ["focused"]
    assert order["ci_limit"]["head_oid"] == api.head
    assert order["ci_limit"]["failure_job"] == [9, 28, 19]
    if case == "override":
        assert order["ci_limit"]["requested_edit_paths"] == ["docs/literal.md"]
        assert order["ci_limit"]["override"]["comment_id"] == 901
    elif case in path_cases:
        assert order["ci_limit"]["matched_paths"] == sorted(imports + inputs)
        assert order["ci_limit"]["override"] is None
        assert order["ci_limit"]["requested_edit_paths"] == []
        assert order["ci_limit"]["failure_diagnostic"] == hashlib.sha256(
            json.dumps((f"{failing_test}::test_input", imports, inputs)).encode(),
        ).hexdigest()
        after_capture = api.calls[api.calls.index("capture:19") + 1:]
        assert f"repos/{REPO}/pulls/372" in after_capture[after_capture.index("capture:19") + 1:]
    expected_jobs = [19, 20, 21] if case == "mixed_evidence" else [19, 20] if case == "multiple_jobs" else [19]
    assert captures == [(REPO, job, ci.LOG_EXCERPT_BYTES) for job in expected_jobs * (1 if case == "override" else 3)]
    log = order["ci"][0]
    assert (log["availability"], log["check_id"], log["run_id"], log["job_id"]) == ("available", 9, 28, 19)
    assert f"FAILED {failing_test}::test_input" in log["excerpt"]
    assert log["truncated"]
    assert "log_path" not in log
    if case == "mixed_evidence":
        assert [row["availability"] for row in order["ci"]] == ["available", "reference_only", "reference_only"]
        assert not any(row["excerpt"] for row in order["ci"][1:])
    # The poller-side assertions above run on every host. This tail renders the
    # order in the Worklink builder's exact-PR checkout, whose no-follow walk
    # needs Linux O_PATH; the builder runs only on Linux.
    if case in {"partial_marker", "override"} and hasattr(os, "O_PATH"):
        from mimir_cultivate.worklink import checkout as leaf_checkout, compute
        from mimir_cultivate.worklink.backends.opencode import OpenCodeBackend

        request.getfixturevalue("exact_pr_root")
        monkeypatch.setenv("MIMIR_MODEL_SPEC", "openai:gpt-5")
        fields = {key: value for key, value in order.items() if key not in {"ci_limit", "ci", "reviews", "kind"}}
        limit_fields = dict(order["ci_limit"])
        if limit_fields["override"]:
            limit_fields["override"] = compute.PRRemediationCIOverride(**limit_fields["override"])
        leaf_order = compute.PRRemediationOrder(
            **fields, ci=tuple(compute.PRRemediationCI(**row) for row in order["ci"]),
            ci_limit=compute.PRRemediationCILimit(**limit_fields),
        )
        checkout = leaf_checkout.create_pr_remediation_checkout(
            api.source, repo_slug=REPO, pr_number=372, launch_sequence=1,
            reviewed_head=api.head, head_ref=order["head_ref"],
        )
        prepared = compute.prepare_pr_remediation_leaf(
            leaf_order, checkout, backend=OpenCodeBackend(), home=api.home, timeout_s=30,
        )
        worker_text = prepared.spec.session_request.text
        if case == "partial_marker":
            assert "docs/literal.md" not in worker_text and "limits edits" not in worker_text
            assert not (checkout.path / leaf_checkout.PR_REMEDIATION_EVIDENCE_DIR / "ci-edit-limit.txt").exists()
        else:
            assert "| docs/literal.md" in worker_text


@pytest.mark.asyncio
async def test_pr_remediation_ci_selective_rerun_keeps_unsuperseded_failure(fork_review, monkeypatch):
    from mimir import github_identity
    from mimir_cultivate import ci, forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    monkeypatch.setattr(github_identity, "confirm_github_identity", lambda *_: BOT)
    api.checks = [
        _ci_job(api, 8, 28, 18, name="not rerun"),
        _ci_job(api),
        _ci_job(api, 10, 28, 20, attempt=2),
    ]
    captured_jobs = []
    sibling_log = b""

    def capture(_repo, job, **_):
        captured_jobs.append(job)
        return (sibling_log, "") if job == 18 else (_pytest_job_log("tests/unrelated.py"), "")

    monkeypatch.setattr(ci, "capture_job_log", capture)
    _, auth = await api.fire(dict(
        event_type="pr_ci_failure", repo=REPO, number=372, url=PR_URL, author=BOT,
        prompt="A check failed after a selective rerun", head_sha=api.head, head_repo=REPO, head_remote="origin",
        head_ref=api.pr["head"]["ref"], base_ref="main", base_sha=api.alternate,
        source_version=forge.remediation_check_version(api.checks),
    ))
    binding = auth.repo_review_state.dispatch_binding
    assert [job.job_id for job in binding.ci_jobs] == [18, 20]
    args = {"repository": REPO, "pull_request": 372}
    checkout, _ = await _review_tool(api, auth, "repo_checkout", args)
    assert checkout.status == "success", checkout.content
    diff, _ = await _review_tool(api, auth, "repo_diff", {
        **args, "mode": "base", "failing_test": "tests/unrelated.py",
    })
    assert "ci_failure_inconclusive" in diff.content
    assert captured_jobs == [18, 20]
    before = read_pr_ledger(api.home)
    result, calls = await _dispatch_tool(api, auth, "no_job", reason="unrelated_ci")
    assert calls and result.status == "error" and "worklink_run deferred" in result.content
    assert read_pr_ledger(api.home) == before

    api.now += 301
    _, retry = await api.fire(expected=1)
    assert retry.repo_review_state.dispatch_binding.delivery_id == binding.delivery_id
    checkout, _ = await _review_tool(api, retry, "repo_checkout", args)
    assert checkout.status == "success", checkout.content
    sibling_log = _pytest_job_log("file.txt")
    diff, _ = await _review_tool(api, retry, "repo_diff", {**args, "mode": "base", "failing_test": "file.txt"})
    assert "ci_failure_related" in diff.content
    result, _ = await _dispatch_tool(api, retry, "code_change", requested_changes="Fix the unrerun failure")
    assert result.status == "success", result.content
    [delivery] = read_pr_ledger(api.home)["deliveries"].values()
    assert [row["job_id"] for row in delivery["order"]["ci"]] == [18, 20]
    assert delivery["order"]["ci_limit"]["failure_job"] == [8, 28, 18]


def _produce_ci_events(api, monkeypatch, capsys, prior=None):
    """Run the real CI producer against the provider fixture."""
    from unittest.mock import Mock

    def read(endpoint, token, *, paginate=True):
        if "/pulls?" in endpoint:
            return [api.pr]
        return api.http(endpoint, token)[1]

    monkeypatch.setattr(poller, "_gh_api", read)
    # A cancelled run's one deterministic rerun is infrastructure attention.
    monkeypatch.setattr(poller, "_rerun_infrastructure_jobs", Mock(return_value=True))
    since = api.stamp(api.start - 10)
    _, cursor = poller._check_pr_ci_failures(
        REPO, since, "offline-provider-token", BOT, prior if prior is not None else {"_last_checked": since},
        now=datetime.fromtimestamp(api.now, tz=timezone.utc),
    )
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    return events, cursor, since


def _produce_ci_hints(api, monkeypatch, capsys, prior=None):
    events, cursor, since = _produce_ci_events(api, monkeypatch, capsys, prior)
    return [event for event in events if event.get("event_type") == "pr_ci_failure"], cursor, since


def _jobless_ci_run(api, run_id=29, *, workflow=6, attempt=1, conclusion="startup_failure"):
    name = "Package installation"
    _ci_job(api, 11, run_id, 21, workflow=workflow, attempt=attempt, conclusion=conclusion)
    attempt_path = f"repos/{REPO}/actions/runs/{run_id}/attempts/{attempt}"
    api.records[f"{attempt_path}/jobs?per_page=100"] = {"jobs": [], "total_count": 0}
    api.records[attempt_path].update(name=name, updated_at=api.stamp(api.now - 1))
    return name


def _external_check_row(api, check_id=77, *, conclusion="success", **changes):
    return dict(
        id=check_id, head_sha=api.head, name="codecov/patch", status="completed", conclusion=conclusion,
        completed_at=api.stamp(api.now - 1), details_url=f"https://codecov.example.test/{REPO}/pull/372",
        app={"id": 254, "slug": "codecov"}, check_suite={"id": 9000},
    ) | changes


async def _establish_ci_failure_relevance(api, auth, failing_test="file.txt"):
    args = {"repository": REPO, "pull_request": 372}
    checkout, _ = await _review_tool(api, auth, "repo_checkout", args)
    assert checkout.status == "success", checkout.content
    diff, _ = await _review_tool(api, auth, "repo_diff", {**args, "mode": "base", "failing_test": failing_test})
    assert "ci_failure_related" in diff.content, diff.content


async def _admit_ci_failure(api, auth, failing_test="file.txt"):
    await _establish_ci_failure_relevance(api, auth, failing_test)
    result, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Fix the failing test")
    assert result.status == "success", result.content


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
async def test_pr_remediation_ci_cancelled_selective_rerun_keeps_earlier_attempt_failure(
    fork_review, monkeypatch, capsys,
):
    from mimir import github_identity
    from mimir_cultivate import ci
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    api.records[f"repos/{REPO}/pulls/372/reviews"] = []
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    monkeypatch.setattr(github_identity, "confirm_github_identity", lambda *_: BOT)
    # Attempt 1 failed two jobs. A selective rerun of only "tests" was then
    # cancelled, so the run's latest conclusion is cancelled. The run ID is
    # shared by both attempts; the unrerun sibling failed in attempt 1.
    api.checks = [
        _ci_job(api, 8, 28, 18, name="not rerun"),
        _ci_job(api),
        _ci_job(api, 10, 28, 20, attempt=2, conclusion="cancelled"),
    ]
    assert api.records[f"repos/{REPO}/actions/runs/28"]["conclusion"] == "cancelled"
    assert api.records[f"repos/{REPO}/actions/runs/28/attempts/1"]["conclusion"] == "failure"

    [hint], cursor, since = _produce_ci_hints(api, monkeypatch, capsys)
    # Discovery keeps both attempt-1 failures; neither was cancelled.
    assert [row["id"] for row in hint["failed_checks"]] == [8, 9]
    assert cursor["_last_checked"] != since
    _, auth = await api.fire(hint)
    binding = auth.repo_review_state.dispatch_binding
    # Only the unrerun sibling is still effective; its slot has no successor.
    assert binding.candidate_id is not None and [job.job_id for job in binding.ci_jobs] == [18]
    monkeypatch.setattr(ci, "capture_job_log", lambda *_, **__: (_pytest_job_log("file.txt"), ""))
    await _admit_ci_failure(api, auth)
    [delivery] = read_pr_ledger(api.home)["deliveries"].values()
    assert [row["job_id"] for row in delivery["order"]["ci"]] == [18]
    assert delivery["order"]["ci_limit"]["failure_job"] == [8, 28, 18]


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize("external", ["green", "failed", "unidentified"])
async def test_pr_remediation_ci_external_check_has_no_actions_authority(
    fork_review, monkeypatch, capsys, external,
):
    from mimir import github_identity
    from mimir_cultivate import ci, forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    api.records[f"repos/{REPO}/pulls/372/reviews"] = []
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    monkeypatch.setattr(github_identity, "confirm_github_identity", lambda *_: BOT)
    monkeypatch.setattr(ci, "capture_job_log", lambda *_, **__: (_pytest_job_log("file.txt"), ""))
    other = _external_check_row(api, conclusion="failure" if external == "failed" else "success")
    if external == "unidentified":
        del other["app"]
    actions = _ci_job(api)
    api.checks = [actions, other]
    before = read_pr_ledger(api.home)

    hints, cursor, since = _produce_ci_hints(api, monkeypatch, capsys)
    if external == "unidentified":
        # A row without a positive app identity is neither an Actions job
        # nor an external check: discovery defers and keeps the window.
        assert hints == [] and cursor["_last_checked"] == since
        api.checks[1]["app"] = {"id": 254, "slug": "codecov"}
        hints, cursor, since = _produce_ci_hints(api, monkeypatch, capsys, cursor)
    # Only the Actions failure is a hint, whatever the external check says.
    [hint] = hints
    assert [row["id"] for row in hint["failed_checks"]] == [9]
    if external == "failed":
        # A hint naming only the external failure binds no job and no order.
        forged = {key: value for key, value in hint.items() if key not in {"delivery_key", "triage_hint_key"}}
        forged.update(failed_checks=[{"id": 77}], source_version=forge.remediation_check_version([other]))
        _, forged_auth = await api.fire(forged)
        assert forged_auth.repo_review_state.dispatch_binding.candidate_id is None
        assert read_pr_ledger(api.home) == before
    _, auth = await api.fire(hint)
    binding = auth.repo_review_state.dispatch_binding
    assert binding.candidate_id is not None and [job.job_id for job in binding.ci_jobs] == [19]
    await _admit_ci_failure(api, auth)
    [delivery] = read_pr_ledger(api.home)["deliveries"].values()
    assert [row["job_id"] for row in delivery["order"]["ci"]] == [19]


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["clarification", "no_change"])
async def test_pr_remediation_ci_generic_no_job_keeps_delivery_pending(fork_review, monkeypatch, reason):
    from mimir import github_identity
    from mimir_cultivate import ci, forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    monkeypatch.setattr(github_identity, "_verified_identity", (
        BOT, github_identity.credential_fingerprint(api.config.env["GITHUB_TOKEN"]),
    ))
    monkeypatch.setattr(ci, "capture_job_log", lambda *_, **__: (b"FAILED tests/test_input.py::test_input\n", ""))
    api.checks = [_ci_job(api)]
    _, auth = await api.fire(dict(
        event_type="pr_ci_failure", repo=REPO, number=372, url=PR_URL, author=BOT,
        prompt="A check failed", head_sha=api.head, head_repo=REPO, head_remote="origin",
        head_ref=api.pr["head"]["ref"], base_ref="main", base_sha=api.alternate,
        source_version=forge.remediation_check_version(api.checks),
    ))
    assert auth.repo_review_state.ci_unrelated_probe is None
    before = read_pr_ledger(api.home)
    result, calls = await _dispatch_tool(api, auth, "no_job", reason=reason)
    assert calls and result.status == "error" and "worklink_run deferred" in result.content, result.content
    assert read_pr_ledger(api.home) == before
    api.now += 301
    _, retry = await api.fire(expected=1)
    assert retry.repo_review_state.dispatch_binding.delivery_id == auth.repo_review_state.dispatch_binding.delivery_id
    assert read_pr_ledger(api.home) == before
    args = {"repository": REPO, "pull_request": 372}
    checkout, _ = await _review_tool(api, retry, "repo_checkout", args)
    assert checkout.status == "success", checkout.content
    reply = "Can you provide a complete traceback for the failing test?"
    comment, _ = await _review_tool(api, retry, "pr_comment", {**args, "body": reply})
    assert comment.status == "success" and api.posted == [reply]
    assert read_pr_ledger(api.home) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("gap", [
    "generic_url_missing_app", "missing_app", "contradictory_app", "contradictory_run", "contradictory_job",
    "unlinked_new_run", "green_check_only", "green_other_workflow", "green_other_trigger", "empty_checks",
    "older_green", "older_failure", "older_attempt", "filtered_sibling", "overlapping_failure", "unrelated_without_probe",
])
async def test_pr_remediation_ci_inconclusive_generation_does_not_settle(fork_review, monkeypatch, gap):
    from mimir_cultivate import ci, forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    monkeypatch.setattr(ci, "capture_job_log", lambda *_, **__: (_pytest_job_log("file.txt"), ""))
    api.checks = [_ci_job(api)]
    if gap == "older_attempt":
        api.checks.append(_ci_job(api, 10, 28, 20, attempt=2))
    _, auth = await api.fire(dict(
        event_type="pr_ci_failure", repo=REPO, number=372, url=PR_URL, author=BOT,
        prompt="A check failed", head_sha=api.head, head_repo=REPO, head_remote="origin",
        head_ref=api.pr["head"]["ref"], base_ref="main", base_sha=api.alternate,
        source_version=forge.remediation_check_version(api.checks[-1:]),
    ))
    binding = auth.repo_review_state.dispatch_binding
    assert binding.candidate_id is not None
    if gap != "unrelated_without_probe":
        args = {"repository": REPO, "pull_request": 372}
        checkout, _ = await _review_tool(api, auth, "repo_checkout", args)
        assert checkout.status == "success", checkout.content
        diff, _ = await _review_tool(api, auth, "repo_diff", {**args, "mode": "base", "failing_test": "file.txt"})
        assert "ci_failure_related" in diff.content, diff.content
    if gap == "unrelated_without_probe":
        decision, fields = "no_job", {"reason": "unrelated_ci"}
    elif gap in {"older_green", "older_failure", "older_attempt"}:
        green = gap == "older_green"
        decision, fields = ("no_job", {"reason": "green_rerun"}) if green else (
            "code_change", {"requested_changes": "Fix the test failure"},
        )
        api.workflows.clear()
        api.checks[:] = [_ci_job(api)] if gap == "older_attempt" else [
            _ci_job(api, 8, 99, 18, suite=41, run_number=27, conclusion="success" if green else "failure"),
        ]
    elif gap == "filtered_sibling":
        decision, fields = "no_job", {"reason": "green_rerun"}
        api.checks.append(_ci_job(api, 10, 29, 20, suite=43, conclusion="success", run_conclusion="failure"))
        # The independently listed sibling is absent even though the check
        # listing reports a self-consistent total for what it returned.
        _ci_job(api, 11, 29, 21, name="hidden failing leg", suite=43)
    elif gap == "overlapping_failure":
        decision, fields = "code_change", {"requested_changes": "Fix the test failure"}
        api.checks.append(_ci_job(api, 10, 29, 20, suite=43, event="push"))
    elif gap.startswith("green_"):
        decision, fields = "no_job", {"reason": "green_rerun"}
        api.checks.append(_ci_job(
            api, 10, 29, 20, conclusion="success", suite=43, workflow=6 if gap.endswith("workflow") else 5,
            event="push" if gap.endswith("trigger") else "pull_request",
        ))
        if gap == "green_check_only":
            api.records[f"repos/{REPO}/actions/jobs/20"]["conclusion"] = "failure"
    else:
        decision, fields = "code_change", {"requested_changes": "Fix the test failure"}
        replacement = _ci_job(api, 10, 29, 20, suite=43)
        if gap != "unlinked_new_run":
            api.checks.append(replacement)
        if gap in {"generic_url_missing_app", "missing_app"}:
            del api.checks[-1]["app"]
            if gap == "generic_url_missing_app":
                api.checks[-1]["details_url"] = "https://example.invalid/status"
        elif gap == "contradictory_app":
            api.checks[-1]["app"]["id"] += 1
        elif gap == "contradictory_run":
            api.records[f"repos/{REPO}/actions/runs/29"]["check_suite_id"] += 1
        elif gap == "contradictory_job":
            api.records[f"repos/{REPO}/actions/jobs/20"]["check_run_url"] = f"https://api.github.com/repos/{REPO}/check-runs/9"
        elif gap == "empty_checks":
            api.checks.clear()
    before = read_pr_ledger(api.home)
    result, calls = await _dispatch_tool(api, auth, decision, **fields)
    assert calls and result.status == "error" and "worklink_run deferred" in result.content
    assert read_pr_ledger(api.home) == before and not api.posted
    api.now += 301
    await api.fire(expected=int(gap == "unrelated_without_probe"))
    assert read_pr_ledger(api.home) == before
    [pending] = json.loads((api.control / "triage-deliveries-v1.json").read_text())["records"].values()
    assert pending["delivery"] == binding.delivery_id


@pytest.fixture
def pending_ci_notice(review_only_changes, monkeypatch, capsys):
    api = review_only_changes
    api.review_rows = []
    api.records[f"repos/{REPO}/pulls/372/reviews"] = api.review_rows
    api.checks = [_ci_job(api)]
    [hint], cursor, _ = _produce_ci_hints(api, monkeypatch, capsys)
    return api, hint, cursor


def _assert_notice_receipts(hint, *, acknowledged):
    for field in ("delivery_key", "triage_hint_key"):
        assert poller._delivery_receipt_exists(hint[field]) is acknowledged


@pytest.mark.asyncio
@pytest.mark.parametrize("other", [
    "success", "skipped", "neutral", "pending", "cancelled", "unreadable", "skipped_successor", "no_successor",
    "pending_external", "cancelled_external", "stale_external", "unidentified_external", "failed_external",
    "newer_failure", "newer_failure_with_cancelled_workflow", "cancelled_run_with_passing_job", "ambiguous_external",
])
async def test_pr_remediation_ci_protected_retry_settles_with_one_inventory(pending_ci_notice, monkeypatch, other):
    from mimir import event_logger
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api, hint, _ = pending_ci_notice
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    event, _ = await api.fire(hint)
    [binding] = event.repo_pr_action_scope
    assert binding.candidate_id and binding.delivery_transport
    delivers = api.control / "triage-deliveries-v1.json"
    newer_failure = other in {"newer_failure", "newer_failure_with_cancelled_workflow"}

    if other == "no_successor":
        api.checks.clear()
        api.workflows.clear()
    else:
        successor_conclusion = "failure" if newer_failure else "success"
        if other == "skipped_successor":
            successor_conclusion = "skipped"
        api.checks.append(_ci_job(
            api, 10, 28, 20, attempt=2, conclusion=successor_conclusion,
        ))
    other_conclusion = "cancelled" if other == "newer_failure_with_cancelled_workflow" else other
    api.checks.append(_ci_job(
        api, 11, 29, 21, workflow=6, name="optional job",
        conclusion=other_conclusion if other_conclusion in {"skipped", "neutral", "cancelled"} else "success",
        run_conclusion="cancelled" if other == "cancelled_run_with_passing_job" else None,
    ))
    if other == "pending":
        api.workflows[-1].update(status="queued", conclusion=None)
    if other == "unreadable":
        api.total_checks = len(api.checks) + 1
    if other == "pending_external":
        api.checks.append(_external_check_row(api, status="queued", conclusion=None, completed_at=None))
    if other in {"cancelled_external", "stale_external", "failed_external"}:
        conclusion = "failure" if other == "failed_external" else other.split("_")[0]
        api.checks.append(_external_check_row(api, conclusion=conclusion))
    if other == "ambiguous_external":
        # Same app, name and time: neither row is provably the newer one.
        api.checks.extend([
            _external_check_row(api, conclusion="failure"), _external_check_row(api, 78, conclusion="success"),
        ])
    if other == "unidentified_external":
        api.checks.append(_external_check_row(api, app=None, conclusion="failure"))
    settled = other in {"success", "skipped", "neutral", "failed_external", "newer_failure"}
    for poll in range(3):
        api.now += 301
        api.calls.clear()
        await api.fire(expected=0)
        assert not api.last_deliveries
        assert sum("/check-runs?" in call for call in api.calls) == (2 * (poll == 0) if settled else 1)
        if settled:
            attempt_jobs = f"repos/{REPO}/actions/runs/28/attempts/1/jobs?per_page=100"
            assert api.calls.count(attempt_jobs) == int(poll == 0)
        delivery = read_pr_ledger(api.home)["deliveries"].get(binding.delivery_id)
        assert (delivery and delivery["status"]) == ("refused_stale" if settled else None)
        if poll > 0 or not settled:
            assert bool(json.loads(delivers.read_text())["records"]) is not settled
    if settled:
        api.now += 24 * 60 * 60
        await api.fire(expected=0)
        assert "pr_remediation_delivery_gave_up" not in event_logger.get_events_path().read_text()


@pytest.mark.asyncio
@pytest.mark.parametrize("replay_hint", [False, True], ids=["protected_retry_only", "with_producer_hint"])
async def test_pr_remediation_ci_retry_cannot_use_a_contradicted_inventory(pending_ci_notice, monkeypatch, replay_hint):
    from mimir import pollers as framework
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api, hint, _ = pending_ci_notice
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    event, _ = await api.fire(hint)
    [binding] = event.repo_pr_action_scope
    api.checks.append(_ci_job(api, 10, 28, 20, attempt=2, conclusion="success"))
    api.now += 301
    check_reads = 0

    def read(endpoint, token, **kwargs):
        nonlocal check_reads
        status, payload = api.http(endpoint, token, **kwargs)
        if "/check-runs?" in endpoint:
            check_reads += 1
            if check_reads == 2:
                pending = _external_check_row(api, status="queued", conclusion=None, completed_at=None)
                return status, {"check_runs": [*api.checks, pending], "total_count": len(api.checks) + 1}
        return status, payload

    with monkeypatch.context() as patch:
        patch.setattr(framework, "_github_api_attestation", read)
        api.calls.clear()
        await api.fire(hint if replay_hint else None, expected=0)
    assert binding.delivery_id not in read_pr_ledger(api.home)["deliveries"]
    assert check_reads == 2
    assert api.calls.count(f"repos/{REPO}/actions/runs/28/attempts/1/jobs?per_page=100") == 1
    api.now += 301
    await api.fire(expected=0)
    assert read_pr_ledger(api.home)["deliveries"][binding.delivery_id]["status"] == "refused_stale"


@pytest.mark.asyncio
async def test_pr_remediation_ci_green_rerun_reclaims_current_and_older_base_hints(
    pending_ci_notice, monkeypatch, capsys,
):
    api, original, cursor = pending_ci_notice
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    api.now += 301
    api.base_tip = "d" * 40
    [current], _, _ = _produce_ci_hints(api, monkeypatch, capsys, cursor)
    assert current["base_sha"] == api.base_tip != original["base_sha"]
    assert original["delivery_key"] == current["delivery_key"]
    assert original["triage_hint_key"] != current["triage_hint_key"]

    # The old base does not gain the right to start a turn while CI is red.
    await api.fire(original, expected=0)
    _assert_notice_receipts(original, acknowledged=False)

    api.now += 301
    api.checks.append(_ci_job(api, 10, 28, 20, attempt=2, conclusion="success"))
    api.checks.append(_external_check_row(api, conclusion="neutral"))
    poller._emit_pending_triage_hints()
    replay = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert {row["triage_hint_key"] for row in replay} == {original["triage_hint_key"], current["triage_hint_key"]}
    await api.fire(replay, expected=0)
    assert not api.last_deliveries
    for hint in (original, current):
        _assert_notice_receipts(hint, acknowledged=True)
    poller._emit_pending_triage_hints()
    assert not capsys.readouterr().out
    assert json.loads((api.persist / "pr-triage-hints.json").read_text()) == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("listing", ["empty", "external_only", "older_green", "other_workflow"])
async def test_pr_remediation_ci_listing_without_the_failure_does_not_settle(pending_ci_notice, monkeypatch, listing):
    api, hint, _ = pending_ci_notice
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    failed_checks, failed_runs = api.checks[:], api.workflows[:]
    api.checks.clear()
    api.workflows.clear()
    if listing == "external_only":
        api.checks.append(_external_check_row(api))
    elif listing == "older_green":
        api.checks.append(_ci_job(api, 8, 27, 18, conclusion="success"))
    elif listing == "other_workflow":
        api.checks.append(_ci_job(api, 11, 29, 21, workflow=6, conclusion="success"))

    await api.fire(hint, expected=0)
    assert not api.last_deliveries
    _assert_notice_receipts(hint, acknowledged=False)

    api.now += 301
    api.checks[:], api.workflows[:] = failed_checks, failed_runs
    event, _ = await api.fire(hint)
    [binding] = event.repo_pr_action_scope
    assert [job.check_id for job in binding.ci_jobs] == [failed_checks[0]["id"]]
    _assert_notice_receipts(hint, acknowledged=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("ci", ["green", "cancelled", "red", "unavailable", "review_only"])
async def test_pr_remediation_ci_observation_shared_across_base_tips_in_one_fire(pending_ci_notice, monkeypatch, ci):
    api, original, _ = pending_ci_notice
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    api.now += 301
    api.base_tip = "f" * 40
    copies = [original]
    for base in ("c" * 40, "d" * 40, api.base_tip):
        copy = dict(original, base_sha=base)
        copy["triage_hint_key"] = poller._remember_triage_hint(copy)
        copies.append(copy)
    assert len({hint["triage_hint_key"] for hint in copies}) == len(copies)

    if ci in {"green", "cancelled", "review_only"}:
        api.checks.append(_ci_job(api, 10, 28, 20, attempt=2, conclusion="success"))
    if ci in {"cancelled", "review_only"}:
        api.checks.append(_external_check_row(api, conclusion="cancelled" if ci == "cancelled" else "failure"))
    if ci == "unavailable":
        api.total_checks = len(api.checks) + 1

    api.calls.clear()
    await api.fire(original, expected=0)
    assert not api.last_deliveries
    _assert_notice_receipts(original, acknowledged=ci == "green")
    check_reads = sum("/check-runs?" in call for call in api.calls)
    assert check_reads == (2 if ci == "green" else 1)

    api.now += 301
    api.calls.clear()
    delivers = ci in {"red", "review_only"}
    event, _ = await api.fire(copies, expected=int(delivers), hold=True)
    assert sum("/check-runs?" in call for call in api.calls) == check_reads
    if delivers:
        [binding] = event.repo_pr_action_scope
        assert binding.base_sha == api.base_tip
        assert (binding.candidate_id is not None) == (ci == "red")
    for hint in copies:
        assert poller._delivery_receipt_exists(hint["triage_hint_key"]) == (
            ci == "green" or ci == "red" and hint["base_sha"] == api.base_tip
        )
    assert poller._delivery_receipt_exists(original["delivery_key"]) == (ci in {"green", "red"})


@pytest.mark.parametrize("target", ["other_pr", "other_base_ref"])
def test_pr_remediation_ci_observation_is_bound_to_the_exact_pr_and_base_ref(pending_ci_notice, target):
    from mimir import pollers as framework
    from mimir_cultivate import forge

    api, _, _ = pending_ci_notice
    api.checks.append(_ci_job(api, 10, 28, 20, attempt=2, conclusion="success"))
    token = api.config.env["GITHUB_TOKEN"]
    head = forge._read_live_remediation_pr(REPO, 372, token)[0].head
    fire = framework._GithubFireAttestation()
    assert framework._github_attest_in_fire(
        fire, forge._observe_ci_notice, head, "main", token,
    ) is forge.RemediationCINotice.RESOLVED

    base_ref = "main"
    if target == "other_pr":
        # This PR shares the commit and base ref but has closed.
        api.records[f"repos/{REPO}/pulls/373"] = dict(api.pr, number=373, state="closed")
        head = replace(head, number=373)
    else:
        # The second observation cannot close against its expected base ref.
        base_ref = "release"
    assert framework._github_attest_in_fire(
        fire, forge._observe_ci_notice, head, base_ref, token,
    ) is forge.RemediationCINotice.DEFERRED


@pytest.mark.asyncio
@pytest.mark.parametrize("conclusion", ["skipped", "neutral", "cancelled", "stale"])
async def test_pr_remediation_ci_passing_rerun_checks_external_conclusions(pending_ci_notice, conclusion):
    api, hint, _ = pending_ci_notice
    api.checks.append(_ci_job(api, 10, 28, 20, attempt=2, conclusion="success"))
    api.checks.append(_external_check_row(api, conclusion=conclusion))
    await api.fire(hint, expected=0)
    assert not api.last_deliveries
    _assert_notice_receipts(hint, acknowledged=conclusion in {"skipped", "neutral"})


@pytest.mark.asyncio
@pytest.mark.parametrize("gap", [
    "api_error", "budget", "check_page", "run_page", "job_page", "changed_checks", "changed_conclusion", "moved_head",
    "retargeted_pr", "closed_pr", "close_red_target",
])
async def test_pr_remediation_ci_incomplete_notice_retries_without_a_turn(pending_ci_notice, monkeypatch, gap):
    from mimir import pollers as framework

    api, hint, _ = pending_ci_notice
    if gap != "close_red_target":
        api.checks.append(_ci_job(api, 10, 28, 20, attempt=2, conclusion="success"))
    if gap == "changed_conclusion":
        api.checks.append(_external_check_row(api))
    check_reads = 0

    def read(endpoint, token, **kwargs):
        nonlocal check_reads
        if "/check-runs?" in endpoint:
            check_reads += 1
            if gap == "api_error":
                return 503, None
            if gap == "budget":
                fire = framework._github_fire_attestation.get()
                fire.attempts = framework.GITHUB_TRUST_ATTEMPTS_PER_FIRE_TOTAL
                return _READ_GITHUB(endpoint, token, **kwargs)
        if gap == "close_red_target" and check_reads and endpoint.endswith("/pulls/372"):
            return 503, None
        status, payload = api.http(endpoint, token, **kwargs)
        if gap == "check_page" and "/check-runs?" in endpoint:
            payload = dict(payload, total_count=len(api.checks) + 1)
        if gap == "run_page" and "/actions/runs?" in endpoint:
            payload = dict(payload, total_count=len(api.workflows) + 1)
        if gap == "job_page" and "/attempts/2/jobs?" in endpoint:
            payload = dict(payload, total_count=2)
        if check_reads == 2 and "/check-runs?" in endpoint:
            if gap == "changed_checks":
                payload = dict(payload, check_runs=[*api.checks, _external_check_row(api)], total_count=3)
            if gap == "changed_conclusion":
                payload = dict(payload, check_runs=[*api.checks[:-1], dict(api.checks[-1], conclusion="failure")])
        if check_reads == 2 and endpoint.endswith("/pulls/372"):
            if gap == "moved_head":
                payload = dict(payload, head=dict(api.pr["head"], sha="f" * 40))
            if gap == "retargeted_pr":
                payload = dict(payload, base=dict(api.pr["base"], ref="release"))
            if gap == "closed_pr":
                payload = dict(payload, state="closed")
        return status, payload

    with monkeypatch.context() as patch:
        patch.setattr(framework, "_github_api_attestation", read)
        for _ in range(2):
            check_reads = 0
            await api.fire(hint, expected=0)
            assert check_reads and not api.last_deliveries
            _assert_notice_receipts(hint, acknowledged=False)
            api.now += 301
    await api.fire(hint, expected=int(gap == "close_red_target"))
    _assert_notice_receipts(hint, acknowledged=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("changes", [
    {"head_sha": "f" * 40}, {"base_sha": "unknown"},
], ids=["other_head", "invalid_base"])
async def test_pr_remediation_ci_resolved_notice_must_be_bound(pending_ci_notice, changes):
    api, hint, _ = pending_ci_notice
    api.checks.append(_ci_job(api, 10, 28, 20, attempt=2, conclusion="success"))
    await api.fire(dict(hint, **changes), expected=0)
    _assert_notice_receipts(hint, acknowledged=False)


@pytest.mark.asyncio
async def test_pr_remediation_ci_resolution_only_acknowledges_valid_hint_keys(pending_ci_notice):
    api, hint, _ = pending_ci_notice
    api.checks.append(_ci_job(api, 10, 28, 20, attempt=2, conclusion="success"))
    unrelated_key = "not-a-triage-hint"
    await api.fire(dict(hint, triage_hint_key=unrelated_key), expected=0)
    assert poller._delivery_receipt_exists(hint["delivery_key"])
    assert not poller._delivery_receipt_exists(unrelated_key)


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["queued", "in_progress"])
@pytest.mark.parametrize("result", ["success", "repairable_failure", "review_only_failure"])
async def test_pr_remediation_ci_rerun_waits_then_settles_or_delivers(
    pending_ci_notice, monkeypatch, capsys, status, result,
):
    api, hint, cursor = pending_ci_notice
    if result == "repairable_failure":
        monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    api.workflows[0].update(status=status, conclusion=None, run_attempt=2)
    for _ in range(2):
        await api.fire(hint, expected=0)
        assert not api.last_deliveries
        _assert_notice_receipts(hint, acknowledged=False)
        api.now += 301

    conclusion = "success" if result == "success" else "failure"
    api.checks.append(_ci_job(api, 10, 28, 20, attempt=2, conclusion=conclusion))
    if result == "success":
        await api.fire(hint, expected=0)
        _assert_notice_receipts(hint, acknowledged=True)
    else:
        [new_hint], cursor, _ = _produce_ci_hints(api, monkeypatch, capsys, cursor)
        assert new_hint["delivery_key"] != hint["delivery_key"]
        event, _ = await api.fire([hint, new_hint], expected=1, hold=True)
        [binding] = event.repo_pr_action_scope
        assert (binding.candidate_id is not None) is (result == "repairable_failure")
        assert [job.check_id for job in binding.ci_jobs] == [10]
        _assert_notice_receipts(new_hint, acknowledged=True)
        _assert_notice_receipts(hint, acknowledged=True)
        for _ in range(2):
            api.now += 301
            poller._emit_pending_triage_hints()
            assert not capsys.readouterr().out
            hints, cursor, _ = _produce_ci_hints(api, monkeypatch, capsys, cursor)
            assert hints == []
            await api.fire(expected=0)
            assert not api.last_deliveries


@pytest.mark.asyncio
@pytest.mark.parametrize("case", [
    "legacy", "multiple_attempts", "older_base", "partial", "one_passed", "wrong_ids", "wrong_key",
])
async def test_pr_remediation_ci_replacement_must_cover_the_exact_old_notice(
    pending_ci_notice, monkeypatch, capsys, case,
):
    api, original, cursor = pending_ci_notice
    if case in {"partial", "one_passed", "multiple_attempts"}:
        api.now += 301
        api.checks.append(_ci_job(api, 8, 28, 18, name="other job") if case in {"partial", "one_passed"}
                          else _ci_job(api, 10, 28, 20, attempt=2))
        [original], cursor, _ = _produce_ci_hints(api, monkeypatch, capsys, cursor)
    api.now += 301
    if case == "older_base":
        api.base_tip = "d" * 40
    if case == "wrong_ids":
        api.checks.append(_ci_job(api, 10, 28, 20, attempt=2))
    if case == "one_passed":
        api.checks.append(_ci_job(api, 13, 28, 23, name="other job", attempt=2, conclusion="success"))
    api.checks.append(_ci_job(api, 12, 28, 22, attempt=3 if case in {"multiple_attempts", "wrong_ids"} else 2))
    [replacement], _, _ = _produce_ci_hints(api, monkeypatch, capsys, cursor)
    if case == "older_base":
        await api.fire(original, expected=0)
        _assert_notice_receipts(original, acknowledged=False)
        _assert_notice_receipts(replacement, acknowledged=False)
    await api.fire(replacement)
    _assert_notice_receipts(replacement, acknowledged=True)
    old = dict(original)
    if case == "legacy":
        del old["ci_check_ids"]
    elif case == "wrong_ids":
        old["ci_check_ids"] = [10]  # Same job name and conclusion, different provider version.
    elif case == "wrong_key":
        old["delivery_key"] = replacement["delivery_key"] + ":forged"
    retired = case in {"legacy", "multiple_attempts", "older_base"}
    for poll in range(3):
        api.now += 301
        await api.fire(old, expected=int(poll == 0 and not retired))
        _assert_notice_receipts(original, acknowledged=retired)
    if case == "wrong_key":
        assert not poller._delivery_receipt_exists(old["delivery_key"])


@pytest.mark.asyncio
async def test_pr_remediation_ci_replaced_notice_is_deferred_when_pr_head_moves(pending_ci_notice, monkeypatch, capsys):
    api, old, cursor = pending_ci_notice
    api.now += 301
    api.checks.append(_ci_job(api, 10, 28, 20, attempt=2))
    [replacement], _, _ = _produce_ci_hints(api, monkeypatch, capsys, cursor)
    await api.fire(replacement)
    _assert_notice_receipts(replacement, acknowledged=True)

    new_head = "f" * 40
    api.after_checks = lambda: api.pr["head"].update(sha=new_head)
    await api.fire(old, expected=0)
    assert api.pr["head"]["sha"] == new_head
    _assert_notice_receipts(old, acknowledged=False)

    api.after_checks = None
    api.pr["head"]["sha"] = api.head
    await api.fire(old, expected=0)
    _assert_notice_receipts(old, acknowledged=True)


@pytest.mark.asyncio
async def test_pr_remediation_ci_replacement_only_acknowledges_matching_hint_key(pending_ci_notice, monkeypatch, capsys):
    api, old, cursor = pending_ci_notice
    api.now += 301
    api.checks.append(_ci_job(api, 10, 28, 20, attempt=2))
    [replacement], _, _ = _produce_ci_hints(api, monkeypatch, capsys, cursor)
    await api.fire(replacement)
    unrelated = dict(old, base_sha="d" * 40)
    unrelated_key = poller._remember_triage_hint(unrelated)
    await api.fire(dict(old, triage_hint_key=unrelated_key), expected=0)
    assert poller._delivery_receipt_exists(old["delivery_key"])
    assert not poller._delivery_receipt_exists(unrelated_key)
    await api.fire(old, expected=0)
    _assert_notice_receipts(old, acknowledged=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("remaining", ["failed_run_without_jobs", "failed_external_check", "pending_external_check"])
async def test_pr_remediation_ci_green_job_does_not_settle_other_checks_or_runs(pending_ci_notice, remaining):
    api, hint, _ = pending_ci_notice
    api.checks.append(_ci_job(api, 10, 28, 20, attempt=2, conclusion="success"))
    if remaining == "failed_run_without_jobs":
        _jobless_ci_run(api)
    elif remaining == "failed_external_check":
        api.checks.append(_external_check_row(api, conclusion="failure"))
    else:
        api.checks.append(_external_check_row(api, status="queued", conclusion=None, completed_at=None))
    pending = remaining == "pending_external_check"
    event, _ = await api.fire(hint, expected=0 if pending else 1)
    if pending:
        assert not api.last_deliveries
    else:
        [binding] = event.repo_pr_action_scope
        assert binding.candidate_id is None and binding.derived_version is None
    _assert_notice_receipts(hint, acknowledged=False)
    for _ in range(2):
        api.now += 301
        await api.fire(hint, expected=0)
        assert not api.last_deliveries
        _assert_notice_receipts(hint, acknowledged=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("case", [
    "alone", "with_job_failure", "same_workflow", "same_run", "foreign", "unreadable", "cancelled",
    "unfinished_workflow", "unfinished_with_unreadable_attempt",
])
async def test_pr_remediation_ci_reports_jobless_failure_once(review_only_changes, monkeypatch, capsys, case):
    from mimir import event_logger
    from mimir_cultivate import forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = review_only_changes
    api.review_rows = []
    api.records[f"repos/{REPO}/pulls/372/reviews"] = api.review_rows
    unfinished = case.startswith("unfinished")
    if case in {"with_job_failure", "same_workflow", "same_run"} or unfinished:
        conclusion = "failure" if case == "with_job_failure" or unfinished else "success"
        api.checks = [_ci_job(api, conclusion=conclusion)]
    if unfinished:
        running = _ci_job(api, 12, 30, 22, workflow=7, name="other workflow")
        running.update(status="in_progress", conclusion=None, completed_at=None)
        api.checks.append(running)
        api.workflows[-1].update(status="in_progress", conclusion=None)
    if case == "cancelled":
        # Force a full inventory despite the cancelled run itself not being a
        # failure in discovery. Its empty attempt must still not be reported.
        api.checks = [_external_check_row(api, conclusion="failure")]
    if case == "foreign":
        api.pr["user"]["login"] = "collaborator"
    workflow = _jobless_ci_run(
        api, run_id=28 if case == "same_run" else 29, workflow=5 if case in {"same_workflow", "same_run"} else 6,
        attempt=2 if case == "same_run" else 1,
        conclusion="cancelled" if case == "cancelled" else "startup_failure",
    )
    if case in {"unreadable", "unfinished_with_unreadable_attempt"}:
        api.records[f"repos/{REPO}/actions/runs/29/attempts/1/jobs?per_page=100"]["total_count"] = 1
    if case in {"same_workflow", "same_run"} or unfinished:
        # Reporting a run does not fill the missing job inventory for decisions
        # about the PR, including CI-only review follow-ups.
        with pytest.raises(forge.PRRemediationDeferred):
            forge.observe_remediation_ci(REPO, api.head, lambda path: api.http(path, "offline-provider-token")[1])
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    cursor = None
    held_events = []
    reportable = case in {"alone", "with_job_failure", "same_workflow", "same_run", "unfinished_workflow"}
    for poll in range(3):
        events, cursor, since = _produce_ci_events(api, monkeypatch, capsys, cursor)
        if unfinished:
            assert cursor["_last_checked"] == since
            assert all(row.get("event_type") != "pr_ci_failure" for row in events)
        signals = [row for row in events if row.get("signal") == "pr_ci_run_failure"]
        if reportable and poll == 0:
            [signal] = signals
            assert signal["workflow_name"] == workflow and signal["conclusion"] == "startup_failure"
            expected_run = 28 if case == "same_run" else 29
            assert signal["url"] == f"https://github.com/{REPO}/actions/runs/{expected_run}"
        else:
            assert not signals
        repair = case == "with_job_failure" and poll == 0
        event, _ = await api.fire(events, expected=int(repair), hold=True)
        if repair:
            [binding] = event.repo_pr_action_scope
            assert binding.candidate_id and [job.run_id for job in binding.ci_jobs] == [28]
            held_events.append(event)  # Keep the accepted offer live during the next polls.
        api.now += 301
    logged = [json.loads(line) for line in event_logger.get_events_path().read_text().splitlines()]
    assert [row["workflow_name"] for row in logged if row["type"] == "pr_ci_run_failure"] == (
        [workflow] if reportable else []
    )
    assert not read_pr_ledger(api.home)["deliveries"]


@pytest.mark.parametrize("other", [
    "failed_job_in_passing_run", "unreadable_run", "unreadable_failed_run", "superseded_run_with_extra_job",
    "unreadable_earlier_attempt", "cancelled_earlier_attempt", "failed_attempt_with_running_rerun",
])
def test_pr_remediation_ci_jobless_failure_does_not_depend_on_other_runs(review_only_changes, monkeypatch, capsys, other):
    from mimir_cultivate import forge

    api = review_only_changes
    api.records[f"repos/{REPO}/pulls/372/reviews"] = []
    api.checks = [_ci_job(
        api, conclusion="failure" if other != "unreadable_run" else "success",
        run_conclusion="success" if other == "failed_job_in_passing_run" else None,
    )]
    attempt = 1
    if other in {"unreadable_run", "unreadable_failed_run"}:
        api.records[f"repos/{REPO}/actions/runs/28/attempts/1/jobs?per_page=100"]["total_count"] = 2
    if other == "superseded_run_with_extra_job":
        api.checks.append(_ci_job(api, 12, 30, 22, name="renamed job", conclusion="success"))
    if other in {"unreadable_earlier_attempt", "cancelled_earlier_attempt"}:
        _jobless_ci_run(api, conclusion="cancelled" if other.startswith("cancelled") else "startup_failure")
        if other == "unreadable_earlier_attempt":
            api.records[f"repos/{REPO}/actions/runs/29/attempts/1/jobs?per_page=100"]["total_count"] = 1
        attempt = 2
    workflow = _jobless_ci_run(api, attempt=attempt)
    if other == "failed_attempt_with_running_rerun":
        running = dict(api.workflows[-1], run_attempt=2, status="in_progress", conclusion=None)
        api.workflows[-1] = running
        api.records[f"repos/{REPO}/actions/runs/29"] = running.copy()
        api.records[f"repos/{REPO}/actions/runs/29/attempts/2"] = running.copy()
    if other != "cancelled_earlier_attempt":
        with pytest.raises(forge.PRRemediationDeferred):
            forge.observe_remediation_ci(REPO, api.head, lambda path: api.http(path, "offline-provider-token")[1])

    cursor = None
    for poll in range(3):
        events, cursor, since = _produce_ci_events(api, monkeypatch, capsys, cursor)
        signals = [row for row in events if row.get("signal") == "pr_ci_run_failure"]
        assert [(row["workflow_name"], row["run_attempt"]) for row in signals] == ([(workflow, attempt)] if poll == 0 else [])
        if other != "cancelled_earlier_attempt":
            # The CI verdict is still open: no repair notice, and the window is held.
            assert events == signals and cursor["_last_checked"] == since
        api.now += 1


@pytest.mark.asyncio
@pytest.mark.parametrize("rerun", ["running", "passed"])
async def test_pr_remediation_ci_jobless_failed_attempt_without_failed_checks(
    review_only_changes, monkeypatch, capsys, rerun,
):
    api = review_only_changes
    api.records[f"repos/{REPO}/pulls/372/reviews"] = []
    workflow = _jobless_ci_run(api)
    if rerun == "running":
        running = dict(api.workflows[-1], run_attempt=2, status="in_progress", conclusion=None)
        api.workflows[-1] = running
        api.records[f"repos/{REPO}/actions/runs/29"] = running.copy()
        api.records[f"repos/{REPO}/actions/runs/29/attempts/2"] = running.copy()
    else:
        api.checks = [_ci_job(api, 12, 29, 22, workflow=6, attempt=2, conclusion="success")]

    [signal], cursor, _ = _produce_ci_events(api, monkeypatch, capsys)
    assert signal["signal"] == "pr_ci_run_failure"
    assert signal["workflow_name"] == workflow and signal["run_attempt"] == 1
    await api.fire(signal, expected=0)
    assert poller._delivery_receipt_exists(signal["delivery_key"])
    api.now += 301
    events, _, _ = _produce_ci_events(api, monkeypatch, capsys, cursor)
    assert not events


def test_pr_remediation_ci_discovery_skips_passing_first_attempt(review_only_changes):
    from mimir_cultivate import forge

    api = review_only_changes
    api.checks = [_ci_job(api, conclusion="success")]
    checks = {"check_runs": api.checks, "total_count": 1}

    def read(path):
        pytest.fail(f"unexpected discovery read: {path}")

    assert forge.remediation_discovery_failures(REPO, api.head, checks, api.workflows, read, owned=True) == ([], ())


def test_pr_remediation_ci_discovery_reads_each_attempt_once(review_only_changes, monkeypatch, capsys):
    api = review_only_changes
    api.records[f"repos/{REPO}/pulls/372/reviews"] = []
    api.checks = [_ci_job(api), _ci_job(api, 10, 28, 20, attempt=2)]
    api.calls.clear()
    [hint], _, _ = _produce_ci_hints(api, monkeypatch, capsys)
    assert hint["event_type"] == "pr_ci_failure"
    paths = ("runs/28", "runs/28/attempts/1", "runs/28/attempts/1/jobs?per_page=100",
             "runs/28/attempts/2", "runs/28/attempts/2/jobs?per_page=100")
    for path in paths:
        assert api.calls.count(f"repos/{REPO}/actions/{path}") == 1


@pytest.mark.parametrize("suffix", ["", "/jobs?per_page=100"])
def test_pr_remediation_ci_discovery_does_not_repeat_failed_attempt_reads(review_only_changes, suffix):
    from mimir_cultivate import forge

    api = review_only_changes
    api.checks = [_ci_job(api)]
    _jobless_ci_run(api)
    unreadable = f"repos/{REPO}/actions/runs/28/attempts/1{suffix}"
    calls = []

    def read(path):
        calls.append(path)
        if path == unreadable:
            raise forge.ForgeError("provider read failed")
        return api.http(path, "offline-provider-token")[1]

    checks = {"check_runs": api.checks, "total_count": 1}
    failures, jobless = forge.remediation_discovery_failures(REPO, api.head, checks, api.workflows, read, owned=True)
    assert failures is None and [(run["id"], run["run_attempt"]) for run in jobless] == [(29, 1)]
    assert calls.count(unreadable) == 1


def test_pr_remediation_ci_discovery_sees_a_run_that_starts_during_the_read(review_only_changes):
    from mimir_cultivate import forge

    api = review_only_changes
    api.checks = [_ci_job(api)]

    def discover(*, starts):
        def read(path):
            if starts and path.endswith("/actions/jobs/19"):
                api.workflows.append(dict(
                    api.workflows[0], id=30, run_number=30, workflow_id=7, status="queued", conclusion=None,
                ))
            # A provider answer never changes afterwards; the fixture's live list would.
            return json.loads(json.dumps(api.http(path, "offline-provider-token")[1]))

        checks = {"check_runs": api.checks, "total_count": len(api.checks)}
        return forge.remediation_discovery_failures(REPO, api.head, checks, list(api.workflows), read, owned=True)

    failures, jobless = discover(starts=False)
    assert [row["id"] for row in failures] == [9] and jobless == ()
    assert discover(starts=True) == (None, ())


def test_pr_remediation_ci_jobless_delivery_claim_blocks_next_poll(review_only_changes, monkeypatch, capsys):
    api = review_only_changes
    api.records[f"repos/{REPO}/pulls/372/reviews"] = []
    _jobless_ci_run(api)
    [signal], cursor, _ = _produce_ci_events(api, monkeypatch, capsys)
    assert signal["signal"] == "pr_ci_run_failure"
    assert not poller._delivery_receipt_exists(signal["delivery_key"])

    # The next poll arrives before the first delivery has written its receipt.
    api.now += 1
    events, _, _ = _produce_ci_events(api, monkeypatch, capsys, cursor)
    assert events == []


def test_pr_remediation_ci_jobless_signal_cleans_and_limits_workflow_name(review_only_changes, monkeypatch, capsys):
    api = review_only_changes
    api.records[f"repos/{REPO}/pulls/372/reviews"] = []
    workflow = _jobless_ci_run(api)
    api.records[f"repos/{REPO}/actions/runs/29/attempts/1"]["name"] = "é" * 1024 + f"\x1b[31m{workflow}\x1b[0m"

    [signal], _, _ = _produce_ci_events(api, monkeypatch, capsys)
    name = signal["workflow_name"]
    assert len(name.encode()) <= 1024
    assert "\x1b" not in name and name.endswith(workflow)


def test_pr_remediation_ci_jobless_signal_uses_the_run_name_if_the_attempt_has_none(review_only_changes, monkeypatch, capsys):
    api = review_only_changes
    api.records[f"repos/{REPO}/pulls/372/reviews"] = []
    workflow = _jobless_ci_run(api)
    del api.records[f"repos/{REPO}/actions/runs/29/attempts/1"]["name"]
    api.records[f"repos/{REPO}/actions/runs/29"]["name"] = workflow

    [signal], _, _ = _produce_ci_events(api, monkeypatch, capsys)
    assert signal["workflow_name"] == workflow


def test_pr_remediation_ci_jobless_first_poll_after_upgrade_skips_old_attempt(review_only_changes, monkeypatch, capsys):
    api = review_only_changes
    api.records[f"repos/{REPO}/pulls/372/reviews"] = []
    _jobless_ci_run(api)
    api.records[f"repos/{REPO}/actions/runs/29/attempts/1"]["updated_at"] = api.stamp(api.start - 60)
    _jobless_ci_run(api, run_id=30, workflow=7)
    legacy_cursor = {"_last_checked": api.stamp(api.start - 10)}

    [signal], cursor, _ = _produce_ci_events(api, monkeypatch, capsys, legacy_cursor)
    assert signal["url"] == f"https://github.com/{REPO}/actions/runs/30"
    assert cursor["372:jobless_ci"]["delivery_keys"] == [signal["delivery_key"]]


@pytest.mark.asyncio
async def test_pr_remediation_ci_jobless_record_survives_a_deferred_poll(review_only_changes, monkeypatch, capsys):
    api = review_only_changes
    api.records[f"repos/{REPO}/pulls/372/reviews"] = []
    _jobless_ci_run(api)
    [signal], cursor, _ = _produce_ci_events(api, monkeypatch, capsys)
    await api.fire(signal, expected=0)
    reported = cursor["372:jobless_ci"]
    assert poller._delivery_receipt_exists(signal["delivery_key"])

    api.now += 301
    api.total_workflows = len(api.workflows) + 1
    events, deferred, _ = _produce_ci_events(api, monkeypatch, capsys, cursor)
    assert events == []
    assert deferred["372:jobless_ci"] == reported
    assert poller._delivery_receipt_exists(signal["delivery_key"])

    api.now += 301
    api.total_workflows = None
    events, _, _ = _produce_ci_events(api, monkeypatch, capsys, deferred)
    assert events == []


@pytest.mark.asyncio
async def test_pr_remediation_ci_jobless_notice_retries_and_distinguishes_attempts(review_only_changes, monkeypatch, capsys):
    api = review_only_changes
    api.records[f"repos/{REPO}/pulls/372/reviews"] = []
    _jobless_ci_run(api)
    [first], cursor, _ = _produce_ci_events(api, monkeypatch, capsys)

    api.now += 301
    [retry], cursor, _ = _produce_ci_events(api, monkeypatch, capsys, cursor)
    assert first["delivery_key"] == retry["delivery_key"]
    await api.fire(retry, expected=0)

    api.now += 301
    _jobless_ci_run(api, attempt=2)
    [second], cursor, _ = _produce_ci_events(api, monkeypatch, capsys, cursor)
    assert second["run_attempt"] == 2 and second["delivery_key"] != first["delivery_key"]
    await api.fire(second, expected=0)

    api.now += 301
    events, _, _ = _produce_ci_events(api, monkeypatch, capsys, cursor)
    assert events == []


@pytest.mark.asyncio
async def test_pr_remediation_ci_unmatched_failing_hint_has_no_receipt(pending_ci_notice):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api, item, _ = pending_ci_notice
    api.checks.append(_ci_job(api, 10, 28, 20, attempt=2))
    before = read_pr_ledger(api.home)
    event, auth = await api.fire(item)
    assert auth.repo_review_state.dispatch_binding.candidate_id is None
    assert "evidence could not be verified" in event.content
    _assert_notice_receipts(item, acknowledged=False)
    assert not (api.control / "triage-deliveries-v1.json").exists()
    assert read_pr_ledger(api.home) == before
    for _ in range(2):
        api.now += 301
        await api.fire(item, expected=0)
        _assert_notice_receipts(item, acknowledged=False)

    # Neither a new base tip nor unrelated discussion is a change to this CI state.
    api.base_tip = "d" * 40
    api.comment_rows = []
    item = dict(item, base_sha=api.base_tip)
    await api.fire(item, expected=0)
    # New CI gets a presentation, but returning to an already presented state
    # doesn't spend another one.
    before_external = api.checks[:]
    api.checks.append(_external_check_row(api, conclusion="failure"))
    event, _ = await api.fire(item)
    assert event.repo_pr_action_scope[0].candidate_id is None
    api.checks[:] = before_external
    await api.fire(item, expected=0)


@pytest.mark.asyncio
@pytest.mark.parametrize("gap", [
    "supporting_input", "unbound_input", "log_truncated", "marker_read", "marker_author", "marker_version",
])
@pytest.mark.parametrize("decision", ["code_change", "unrelated_ci"])
async def test_pr_remediation_ci_incomplete_relevance_cannot_settle(fork_review, monkeypatch, gap, decision):
    from mimir import github_identity
    from mimir_cultivate import ci, forge
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    monkeypatch.setattr(github_identity, "confirm_github_identity", lambda *_: BOT)
    api.checks = [_ci_job(api)]
    related = decision == "code_change"
    path = "file.txt" if related else "tests/unrelated.py"
    log = _pytest_job_log(path)
    marker = "WORKLINK_REMEDIATION_SCOPE " + json.dumps({
        "head": api.head, "paths": ["docs/literal.md"], "reason": "operator-approved exact repair",
    })
    comment = dict(_feedback("issue_comment", id=901), body=marker,
                   created_at=api.stamp(api.now - 1), updated_at=api.stamp(api.now - 1))
    api.comment_rows = [comment] if gap.startswith("marker_") else []
    monkeypatch.setattr(ci, "capture_job_log", lambda *_, **__: (log, ""))
    _, auth = await api.fire(dict(
        event_type="pr_ci_failure", repo=REPO, number=372, url=PR_URL, author=BOT,
        prompt="A check failed", head_sha=api.head, head_repo=REPO, head_remote="origin",
        head_ref=api.pr["head"]["ref"], base_ref="main", base_sha=api.alternate,
        source_version=forge.remediation_check_version(api.checks),
    ))
    args = {"repository": REPO, "pull_request": 372}
    checkout, _ = await _review_tool(api, auth, "repo_checkout", args)
    assert checkout.status == "success", checkout.content
    diff_args = dict(args, mode="base", failing_test=path)
    result, _ = await _review_tool(api, auth, "repo_diff", diff_args)
    assert ("ci_failure_related" if related else "ci_failure_unrelated") in result.content

    if gap == "supporting_input":
        log = _pytest_job_log(path, missing="fixture.json").replace(b"'fixture.json'", b"'/unknown/fixture.json'")
    elif gap == "unbound_input":
        log = _pytest_job_log(path, missing="fixture.json").replace(b":12: in test_input", b":12:")
    elif gap == "log_truncated":
        log += ci.TRUNCATION_MARKER
    elif gap == "marker_read":
        api.comment_rows = None
    elif gap == "marker_author":
        api.unavailable.add("collaborator")
    else:
        comment.pop("updated_at")

    before = read_pr_ledger(api.home)
    result, calls = await _dispatch_tool(
        api, auth, "code_change" if related else "no_job",
        **({"requested_changes": "Fix the test failure"} if related else {"reason": "unrelated_ci"}),
    )
    assert calls and result.status == "error" and "worklink_run deferred" in result.content
    result, _ = await _review_tool(api, auth, "repo_diff", diff_args)
    assert "ci_failure_inconclusive" in result.content
    assert auth.repo_review_state.ci_remediation_limit is None
    assert auth.repo_review_state.ci_unrelated_probe is None
    assert read_pr_ledger(api.home) == before and not api.posted
    api.now += 301
    await api.fire(expected=1)
    assert read_pr_ledger(api.home) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("name,extra,expected", [
    ("repo_status", {}, '"ok": true'),
    ("repo_diff", {"mode": "base"}, "pull request"),
    ("repo_file_at_revision", {"path": "file.txt"}, "pull request"),
    ("read_file", {}, "pull request"),
    ("ls", {}, "file.txt"),
    ("grep", {}, "file.txt"),
    ("glob", {}, "file.txt"),
    ("shell_exec", {}, "fixture branch"),
])
async def test_pr_remediation_review_local_read_boundary(fork_review, monkeypatch, name, extra, expected):
    import subprocess
    from mimir.readonly_backend import WriteGuardBackend
    from mimir.tools import extra as shell
    from mimir_cultivate import repository

    api = fork_review
    await api.fire()
    api.now += 10
    _, auth = await api.fire(api.feedback(tag=True)[0])
    args = {"repository": REPO, "pull_request": 372}
    checkout, executed = await _review_tool(api, auth, "repo_checkout", args)
    assert checkout.status == "success" and executed, checkout.content
    scope = auth.repo_pr_action_scope
    lease = auth.repo_review_state.checkout_lease
    path = str(lease.path)
    backend = WriteGuardBackend(lease.path.parent, [lease.path.name])
    operation_args = {
        "read_file": {"file_path": path + "/file.txt"}, "ls": {"path": path},
        "grep": {"path": path, "pattern": "pull request"},
        "glob": {"path": path, "pattern": "*.txt"},
        "shell_exec": {"command": f"git -C {shlex.quote(path)} status --short"},
    }.get(name, {**args, **extra})
    if name == "repo_file_at_revision":
        operation_args["revision"] = api.head

    launches = []

    def run_shell(argv, **kwargs):
        launches.append(argv)
        assert argv[-2:] == ["status", "--short"] and ["-C", path] == argv[1:3]
        assert "--no-optional-locks" in argv
        return subprocess.CompletedProcess(argv, 0, stdout=b"## fixture branch\n", stderr=b"")

    monkeypatch.setattr(shell, "_run_shell_command", run_shell)
    result, executed = await _review_tool(api, auth, name, operation_args, backend=backend)
    assert result.status == "success" and executed, result.content
    assert expected in result.content
    assert len(launches) == int(name == "shell_exec")
    assert any(
        label.integrity == "trusted" and label.resource_id == f"{REPO}#pull/372@{api.head}"
        for label in auth.ifc_state.labels.sources
    )
    assert not auth.ifc_state.has_untrusted_active_ingest()
    for alias in ("shell_exec", "bash_async"):
        denied, effects = await _review_tool(
            api, auth, alias, {"command": f"git -C {shlex.quote(path)} add -- file.txt"},
        )
        assert denied.status == "error" and not effects, denied.content
    assert len(launches) == int(name == "shell_exec")

    api.pr["head"]["sha"] = api.alternate
    refused, _ = await _review_tool(api, auth, name, operation_args, backend=backend)
    assert refused.status == "error" and expected not in refused.content, refused.content
    assert len(launches) == int(name == "shell_exec")
    assert lease.revoked and auth.repo_review_state.checkout_lease is None
    assert scope.scope_id not in auth.ifc_state.framework_pr_checkouts
    with policy_scope(api.policy):
        repository.cleanup_deferred_pr_checkouts(auth)
    assert not lease.path.exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("name,extra,expected,withheld", [
    ("pr_files", {}, "reviewed exact content", None),
    ("pr_diff", {}, "reviewed exact content", None),
    ("pr_file_content", {"path": "file.txt"}, "reviewed exact content", None),
    ("pr_checks", {}, "failure", "outside.example"),
    ("pr_comments", {}, "withheld", "withhold this separate comment"),
    ("pr_reviews", {}, "withheld", "withhold this separate review"),
    ("pr_review_requests", {}, "review-team", "withhold this reviewer"),
    ("pr_metadata", {}, "author is not trusted", "README fixes"),
    ("pr_job_log", {"job_id": 19, "run_id": 28}, "CI actor is not independently trusted", "raw evidence"),
])
async def test_pr_remediation_review_forge_boundary(fork_review, monkeypatch, name, extra, expected, withheld):
    from mimir_cultivate import ci

    api = fork_review
    await api.fire()
    api.now += 10
    _, auth = await api.fire(api.feedback(tag=True)[0])
    args = {"repository": REPO, "pull_request": 372}
    checkout, _ = await _review_tool(api, auth, "repo_checkout", args)
    assert checkout.status == "success", checkout.content
    api.checks = [{"name": "tests", "status": "completed", "conclusion": "failure",
                   "details_url": "https://outside.example/check"}]
    captures = []
    monkeypatch.setattr(ci, "capture_job_log", lambda *a, **kw: (captures.append(a) or b"raw evidence", ""))
    monkeypatch.setattr(ci, "capture_full_job_log", lambda *a, **kw: b"raw evidence")
    result, executed = await _review_tool(api, auth, name, {**args, **extra})
    assert executed and expected in result.content, result.content
    assert result.status == ("error" if name in {"pr_metadata", "pr_job_log"} else "success")
    if withheld:
        assert withheld not in result.content
    assert not captures
    if name in {"pr_diff", "pr_files"}:
        assert f"repos/{REPO}/compare/{api.alternate}...{api.head}" in api.calls
    if name == "pr_review_requests":
        assert {"kind": "user", "reviewer": "<withheld-reviewer>"} in json.loads(result.content)
    if name == "pr_job_log":
        from mimir.readonly_backend import WriteGuardBackend

        api.collaborators.add("outside-author")
        result, _ = await _review_tool(api, auth, name, {**args, **extra})
        assert result.status == "success" and "raw evidence" in result.content
        assert captures == [(REPO, 19)]
        log_path = json.loads(result.content)["log_path"]
        backend = WriteGuardBackend(api.home, [])
        read, _ = await _review_tool(api, auth, "read_file", {"file_path": log_path}, backend=backend)
        assert read.status == "success" and "raw evidence" in read.content
        api.pr["head"]["sha"] = api.alternate
        denied, _ = await _review_tool(api, auth, "read_file", {"file_path": log_path}, backend=backend)
        assert denied.status == "error" and "raw evidence" not in denied.content
        api.pr["head"]["sha"] = api.head
        denied, _ = await _review_tool(api, auth, "read_file", {"file_path": log_path}, backend=backend)
        assert denied.status == "error" and "raw evidence" not in denied.content


@pytest.mark.asyncio
@pytest.mark.parametrize("name,problem", [
    ("pr_files", "capped"), ("pr_files", "unavailable"),
    ("pr_diff", "capped"), ("pr_diff", "unavailable"), ("pr_diff", "missing_section"),
])
async def test_pr_remediation_review_reports_incomplete_comparison(fork_review, name, problem):
    api = fork_review
    await api.fire()
    api.now += 10
    _, auth = await api.fire(api.feedback(tag=True)[0])
    args = {"repository": REPO, "pull_request": 372}
    checkout, _ = await _review_tool(api, auth, "repo_checkout", args)
    assert checkout.status == "success", checkout.content
    if problem == "capped":
        api.compare_file_count = 300
    elif problem == "unavailable":
        api.compare_status = 404
    else:
        api.compare_file_count = 2  # Only one section arrived in the diff.
    refused, _ = await _review_tool(api, auth, name, args)
    assert refused.status == "error" and "pinned comparison unavailable or incomplete" in refused.content
    assert "reviewed exact content" not in refused.content
    assert not auth.ifc_state.has_untrusted_active_ingest()
    diff, _ = await _review_tool(api, auth, "repo_diff", {**args, "mode": "base"})
    assert diff.status == "success" and "pull request" in diff.content
    assert not any(call.startswith(f"repos/{REPO}/pulls/372/files") for call in api.calls)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["fresh", "cached", "typed_git", "test", "exec"])
@pytest.mark.parametrize("change", ["moved", "revoked"])
async def test_pr_remediation_review_final_attestation_withholds_results(fork_review, monkeypatch, mode, change):
    from langchain.tools import ToolRuntime
    from mimir_cultivate import repository

    api = fork_review
    await api.fire()
    api.now += 10
    _, auth = await api.fire(api.feedback(tag=True)[0])
    args = {"repository": REPO, "pull_request": 372}
    if mode != "fresh":
        checkout, _ = await _review_tool(api, auth, "repo_checkout", args)
        assert checkout.status == "success", checkout.content
    name = {"typed_git": "repo_status", "test": "repo_test", "exec": "repo_exec"}.get(mode, "repo_checkout")
    if mode == "test":
        async def test_result(*_args, **_kwargs):
            return repository.ProjectTestResult(True, "tests_passed", 0, stdout="test bytes")

        monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE", raising=False)
        monkeypatch.setattr(repository.RepoProjectTests, "execute", test_result)
    elif mode == "exec":
        async def exec_result(*_args, **_kwargs):
            return {"ok": True, "stdout": "test bytes"}

        monkeypatch.setattr(repository, "_exec_in_lease", exec_result)
        args["argv"] = ("/usr/bin/true",)
    publish = repository._publish_attested_lease_result
    detached = []

    def change_at_return(runtime, state, **kwargs):
        assert state.checkout_lease is not None
        detached.append(state.checkout_lease)
        if change == "moved":
            api.pr["head"]["sha"] = api.alternate
        else:
            api.collaborators.remove("collaborator")
        publish(runtime, state, **kwargs)

    monkeypatch.setattr(repository, "_publish_attested_lease_result", change_at_return)
    runtime = ToolRuntime(state={}, context=auth, config={}, stream_writer=lambda _: None,
                          tool_call_id=name, store=None)
    tool = getattr(repository, name)
    with policy_scope(api.policy), pytest.raises(repository.LeaseAttestationRefusal) as refused:
        if tool.coroutine is None:
            tool.func(**args, runtime=runtime)
        else:
            await tool.coroutine(**args, runtime=runtime)
    [lease] = detached
    assert str(lease.path) not in str(refused.value) and "test bytes" not in str(refused.value)
    assert lease.revoked and auth.repo_review_state.checkout_lease is None
    assert not auth.ifc_state.has_untrusted_active_ingest()
    with policy_scope(api.policy):
        repository.cleanup_deferred_pr_checkouts(auth)
    assert not lease.path.exists()


@pytest.mark.asyncio
async def test_pr_remediation_review_tracker_read_publishes_pinned_provenance(fork_review, monkeypatch):
    from mimir_cultivate import forge

    api = fork_review
    await api.fire()
    api.now += 10
    _, auth = await api.fire(api.feedback(tag=True)[0])
    args = {"repository": REPO, "pull_request": 372}
    refused, executed = await _review_tool(api, auth, "pr_spec", args)
    assert refused.status == "error" and not executed, refused.content
    assert not auth.ifc_state.has_untrusted_active_ingest()

    # No tracker subprocess should be needed to check the no-document result.
    monkeypatch.setattr(forge, "_issue_bound_to_pr", lambda *_: None)
    with policy_scope(api.policy):
        capture = access_control.begin_protected_result_capture()
        try:
            assert forge.pr_spec.func(**args, runtime=Runtime(context=auth)) == {"error": "no_bound_spec"}
        finally:
            provenance = access_control.end_protected_result_capture(capture)
    assert provenance is not None
    [source] = provenance.sources
    assert source.integrity == "trusted"
    assert source.resource_id == f"{REPO}#pull/372@{api.head}"


# The contained execution snapshot's boundary is group-owned by the mimir
# account's uid-numbered group, as in the deployment image. With the test's
# synthetic identities (mimir = this user), that chown needs a group numbered
# like this user's uid, which a macOS runner account does not have.
_UID_NUMBERED_GROUP = os.geteuid() == 0 or os.getuid() in {os.getegid(), *os.getgroups()}


@pytest.mark.asyncio
@pytest.mark.skipif(not _UID_NUMBERED_GROUP,
                    reason="the execution snapshot boundary needs a group numbered like this user's uid")
@pytest.mark.parametrize("name,outcome", [
    ("repo_exec", "passed"),
    ("repo_test", "passed"),
    ("repo_test", "failed"),
    ("repo_test", "unchanged"),
    ("repo_test", "moved"),
    ("repo_test", "revoked"),
    ("repo_test", "moved_during_cleanup"),
    ("repo_test", "moved_during_authority"),
    ("repo_test", "closed_during_authority"),
    ("repo_test", "closing_read_unavailable"),
    ("repo_test", "background_failed"),
])
async def test_pr_remediation_review_disposes_execution_snapshot(
    fork_review, tmp_path, monkeypatch, request, name, outcome,
):
    import asyncio
    import os
    import tempfile
    import time
    from mimir import repo_test_jobs
    from mimir.readonly_backend import WriteGuardBackend
    from mimir_cultivate import contained_checkout, repository
    from mimir_cultivate.worklink import checkout as worker_checkout
    from mimir_cultivate.worklink.identities import WorklinkIdentities
    from mimir_cultivate.worklink.worker_client import WorkerClient
    from tests.test_pr_checkout_lease import _git
    from tests.test_repo_tools import _configure_test_suites

    api = fork_review
    background = outcome not in {"passed", "failed"}
    if background:
        # Exercise the checkout wrapper regardless of which helpers the host
        # has installed. The test supplies the wrapper and mocks its execution.
        monkeypatch.setattr(repository, "PYTEST_GUARD_ROOT", str(tmp_path / "no-installed-guard"))
        # Pytest's base temp may be under the runner's HOME. The host lease
        # configuration must not send that path across the worker boundary.
        lease_dir = tempfile.TemporaryDirectory(prefix="mimir-review-heavy-", dir="/tmp")
        request.addfinalizer(lease_dir.cleanup)
        lock = Path(lease_dir.name).resolve() / "heavy.lock"
        monkeypatch.setenv("MIMIR_HEAVY_LOCK_FILE", str(lock))
        monkeypatch.setenv("MIMIR_HEAVY_LOCK_TIMEOUT", "120")
        monkeypatch.setenv("MIMIR_HEAVY_TIER", "medium")
        monkeypatch.setenv("MIMIR_HEAVY_TIMEOUT_TOOL", "timeout")
        source = tmp_path / "source"
        wrapper = source / "scripts/heavy_run.sh"
        wrapper.parent.mkdir()
        wrapper.write_bytes((Path(repository.__file__).resolve().parents[3] / "scripts/heavy_run.sh").read_bytes())
        _git(source, "add", "scripts/heavy_run.sh")
        _git(source, "commit", "-qm", "Include the configured lease wrapper")
        _git(source, "push", "-q", str(tmp_path / "origin.git"), "HEAD:refs/pull/372/head")
        api.head = api.pr["head"]["sha"] = _git(source, "rev-parse", "HEAD")
    else:
        monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE", raising=False)

    await api.fire()
    api.now += 10
    _, auth = await api.fire(api.feedback(tag=True)[0])
    args = {"repository": REPO, "pull_request": 372}
    checkout, _ = await _review_tool(api, auth, "repo_checkout", args)
    assert checkout.status == "success", checkout.content
    state = auth.repo_review_state
    lease = state.checkout_lease
    _configure_test_suites(api.home, state, review_tests="full")
    deliver = []
    start = asyncio.Event()
    launches = []
    closed = []
    snapshot_root = tmp_path / "review-snapshots"
    snapshot_root.mkdir()
    monkeypatch.setattr(contained_checkout, "REPO_TEST_CHECKOUT_ROOT", snapshot_root)
    monkeypatch.setattr(worker_checkout, "_REPO_TEST_CHECKOUT_ROOT", snapshot_root)
    # The worker runs as this test's user. Execution resolves the identities in
    # both the snapshot and the Git execution context; patch both, so the test
    # never depends on the host having provisioned `mimir`/`worklink` accounts
    # (this skill directory does not get tests/'s synthetic-identity fixture).
    test_identities = WorklinkIdentities(
        mimir_uid=os.getuid(), worklink_uid=os.getuid(), worklink_gid=os.getgid(),
    )
    monkeypatch.setattr(contained_checkout, "get_identities", lambda: test_identities)
    monkeypatch.setattr(repository, "get_identities", lambda: test_identities)

    if background:
        async def complete(event):
            deliver.append(event)

        registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", complete)
        monkeypatch.setattr(repo_test_jobs, "get_registry", lambda: registry)

    def close_repo_test(_client, fd, *, issue, attempt):
        [capability] = launches
        assert (issue, attempt) == (372, capability.attempt)
        assert os.path.samestat(os.fstat(fd), capability.path.stat())
        closed.append(capability.path)
        if outcome == "moved_during_cleanup":
            assert api.pr["head"]["sha"] == api.head
            api.pr["head"]["sha"] = api.alternate

    async def execute(argv, capability, env, projections, *, identifier,
                      stdout_path=None, stderr_path=None, **_):
        capability.verify(capability.path)
        if background:
            await start.wait()
            assert not lease.path.exists()
        path = capability.path
        launches.append(capability)
        assert path.is_relative_to(snapshot_root) and path != lease.path and capability.issue_id == 372
        assert _git(path, "rev-parse", "HEAD") == api.head
        command = ("/usr/bin/true", "-q") if name == "repo_test" else ("/usr/bin/true",)
        stderr = b""
        if background:
            assert env["MIMIR_HEAVY_LOCK_FILE"] == str(lock)
            assert (path / "scripts/heavy_run.sh").is_file()
            assert argv[:5] == ("sh", "./scripts/heavy_run.sh", "timeout", "-k", "10s")
            assert argv[6:8] == ("python3", "-c")
            assert argv[9] == f"\x1erepo-test-{identifier}:"
            assert argv[10:] == command
            stderr = f"{argv[9]}{time.monotonic()}\n".encode()
        else:
            assert argv == command
        assert not projections and not {"HOME", "GITHUB_TOKEN", "MIMIR_HOME"}.intersection(env)
        (path / "file.txt").write_text("fixture execution changed only the disposable copy\n")
        stdout = b"fixture execution\n"
        if outcome == "background_failed":
            stderr += f"error: fixture failure at {api.home}/private\n".encode() * 600
        if stdout_path is not None:
            stdout_path.parent.mkdir(mode=0o700, exist_ok=True)
            stdout_path.write_bytes(stdout)
            stderr_path.write_bytes(stderr)
        return repository.CollectedExecutionResult(
            int(outcome in {"failed", "background_failed"}), stdout, stderr, False, False, 0, 0,
        )

    project_tests = repository.RepoProjectTests
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: project_tests(state, runner=execute))
    monkeypatch.setattr(repository, "execute_contained", execute)
    monkeypatch.setattr(WorkerClient, "close_repo_test", close_repo_test)
    operation = {**args, **({"suite": "python", "include_output": True} if name == "repo_test"
                            else {"argv": ("/usr/bin/true",)})}
    inherited_labels = auth.ifc_state.current(auth.ifc_labels)
    result, executed = await _review_tool(api, auth, name, operation)
    assert result.status == "success" and executed, result.content
    payload = json.loads(result.content)
    backend = WriteGuardBackend(api.home, [])
    if background:
        assert payload["status"] == "queued" and payload["head_sha"] == api.head
        job = registry.jobs[payload["job_id"]]
        snapshot = Path(job.record["snapshot"]["path"])
        assert job.grant_binding is None and snapshot.is_dir()
        assert job.labels == inherited_labels
        assert registry.pending_for_scope(REPO, 372) is None
        assert not registry.has_pending_checkout(lease)
        with policy_scope(api.policy):
            repository.cleanup_deferred_pr_checkouts(auth)
        assert not lease.path.exists() and state.git_expected_head is None
        refused, _ = await _review_tool(
            api, auth, "read_file", {"file_path": str(lease.path / "file.txt")}, backend=backend,
        )
        assert refused.status == "error" and "pull request\n" not in refused.content
        if outcome == "moved":
            api.pr["head"]["sha"] = api.alternate
        elif outcome == "revoked":
            api.collaborators.remove("collaborator")
        changes_during_authority = outcome in {
            "moved_during_authority", "closed_during_authority", "closing_read_unavailable",
        }
        if changes_during_authority:
            def change_during_authority(login):
                assert login == "collaborator" and closed == [snapshot] and not snapshot.exists()
                assert api.pr["head"]["sha"] == api.head and api.pr["state"] == "open"
                if outcome == "moved_during_authority":
                    api.pr["head"]["sha"] = api.alternate
                elif outcome == "closed_during_authority":
                    api.pr["state"] = "closed"
                else:
                    api.pr_available = False
                api.after_collaborator = None

            api.after_collaborator = change_during_authority
        start.set()
        await asyncio.wait_for(job.task, timeout=10)
        [completion] = deliver
        completed = json.loads(completion.content)
        assert completed["status"] == "completed", completed["result"]
        assert completed["head_sha"] == completed["snapshot"]["head_sha"] == api.head
        assert "path" not in completed["snapshot"]
        assert completion.extra["_repo_test_completion"].binding is None
        assert access_control.remint_repo_test_grants(completion, auth) is None
        observed = completed["result"]
        current = outcome in {"unchanged", "background_failed"}
        assert observed["evidence"] is current
        assert completion.extra["_repo_test_completion"].evidence is current
        if current:
            assert observed["ok"] is (outcome == "unchanged")
            assert observed["code"] == ("tests_passed" if observed["ok"] else "tests_failed")
            assert observed["stdout"] == "fixture execution\n"
            assert not observed.get("stale") and not observed["full_suite_evidence"]
            [source] = set(completion.ifc_labels.sources) - set(inherited_labels.sources)
            assert source.domain == "repository" and source.source_kind == "service"
            assert source.resource_id == f"{REPO}#pull/372@{api.head}" and source.integrity == "trusted"
            assert completion.ifc_labels == inherited_labels.with_source(source)
            if outcome == "background_failed":
                assert observed["returncode"] == 1
                assert "error: fixture failure at <redacted>/private" in observed["diagnostics"]
                assert len(observed["diagnostics"].encode()) <= 8192
                assert len(observed["stderr"]) <= 4000 and observed["stderr_return_dropped_bytes"] > 0
                assert str(api.home) not in completion.content
                for report in (observed, *observed["legs"]):
                    assert not report.get("stdout_path") and not report.get("stderr_path")
            else:
                assert observed["stderr"] == ""
        else:
            reason = "head moved" if outcome.startswith("moved") else "review authority revoked or unavailable"
            assert observed == {"ok": False, "stale": True, "evidence": False, "message": f"stale: {reason}"}
            assert completion.ifc_labels == inherited_labels
            if changes_during_authority:
                assert api.after_collaborator is None
                assert api.calls[-2:] == [f"repos/{REPO}/collaborators/collaborator", f"repos/{REPO}/pulls/372"]
        [launched] = launches
        assert launched.path == snapshot and closed == [snapshot] and not snapshot.exists()
        assert len(job.record["workers"]) == 1 and registry.pending_for_scope(REPO, 372) is None
        assert not list((api.home / repo_test_jobs.LIVE_OUTPUT_ROOT).glob("*.log"))
        assert not (api.home / "state/pr-lease-drafts").exists()
        assert state.full_tested_head is None and state.checkout_lease is None
        return
    assert payload["ok"] is (outcome != "failed"), result.content
    if name == "repo_test":
        assert "do not change the review checkout or publish" in result.content
    [launched] = launches
    assert not launched.path.exists()
    assert closed == ([launched.path] if name == "repo_test" else [])
    assert (lease.path / "file.txt").read_text() == "pull request\n"
    assert lease.is_active
    assert not auth.ifc_state.has_untrusted_active_ingest()
    if outcome == "failed":
        log_args = {"file_path": "/" + payload["stdout_path"].lstrip("/")}
        log, _ = await _review_tool(api, auth, "read_file", log_args, backend=backend)
        assert log.status == "success" and "fixture execution" in log.content
    api.pr["head"]["sha"] = api.alternate
    if outcome == "failed":
        log, _ = await _review_tool(api, auth, "read_file", log_args, backend=backend)
        assert log.status == "error" and "fixture execution" not in log.content
        api.pr["head"]["sha"] = api.head
        log, _ = await _review_tool(api, auth, "read_file", log_args, backend=backend)
        assert log.status == "error" and "fixture execution" not in log.content
    denied, _ = await _review_tool(api, auth, name, operation)
    assert denied.status == "error" and len(launches) == 1, denied.content
    with policy_scope(api.policy):
        repository.cleanup_deferred_pr_checkouts(auth)
    assert not lease.path.exists() and not (api.home / "state/pr-lease-drafts").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("problem", [
    "two_post_event_samples", "overlap", "changed", "intervening", "edited",
    "ambiguous_assignment", "untrusted_assigner", "untrusted_feedback", "wrong_commit",
])
async def test_pr_remediation_review_rejects_unproved_bracket(fork_review, problem):
    api = fork_review
    if problem == "changed":
        api.pr["head"]["sha"] = api.alternate
    if problem == "two_post_event_samples":
        api.now += 6
    if problem == "overlap":
        api.sample_latency = 5
    await api.fire()
    api.sample_latency = 0
    api.now += 10
    api.pr["head"]["sha"] = api.head
    at = api.start + 4
    if problem == "intervening":
        api.pr["head"]["sha"] = api.alternate
        await api.fire()
        api.now += 5
        api.pr["head"]["sha"] = api.head
    if problem in {"ambiguous_assignment", "untrusted_assigner", "untrusted_feedback", "wrong_commit"}:
        api.assignment(actor="outside-author" if problem == "untrusted_assigner" else "assigner", at=at)
        if problem == "ambiguous_assignment":
            api.assignment(event_id=43, kind="unassigned", at=at)
        item, endpoint = api.feedback("pr_review", actor="outside-author" if problem == "untrusted_feedback" else "collaborator")
        if problem == "wrong_commit":
            api.records[endpoint]["commit_id"] = api.alternate
    else:
        item, endpoint = api.feedback(tag=True, at=at)
        if problem == "edited":
            api.records[endpoint]["updated_at"] = api.stamp(api.now - 1)

    # Old writable cursor state can claim the real provider event and exact
    # tuple. It cannot supply the missing observation or upgrade the actor.
    (api.persist / "cursor.json").write_text(json.dumps({
        "pr_heads": {REPO: {"372": api.head}},
        "pr_remediation_handoffs": {REPO: {"372": {"id": 101, "at": api.stamp(api.start - 5), "login": BOT}}},
    }))
    assert await api.fire(item, expected=0) == (None, None)
    assert not (api.control / "verified-handoffs-v1.json").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["deleted", "edited", "trust_lost", "unassigned", "superseded", "expired", "inconclusive"])
async def test_pr_remediation_review_revalidates_retained_proof(fork_review, change):
    from mimir_cultivate import repository

    api = fork_review
    await api.fire()
    api.now += 10
    if change in {"unassigned", "superseded"}:
        api.assignment()
        original_item, endpoint = api.feedback("pr_review")
    else:
        original_item, endpoint = api.feedback(actor="assigner", tag=True)
    _, auth = await api.fire(original_item)
    proof = auth.repo_pr_action_scope.pr_handoff
    store = api.control / "verified-handoffs-v1.json"
    original = store.read_bytes()
    record = api.records[endpoint]
    scope = auth.repo_pr_action_scope
    runtime = Runtime(context=auth)
    with policy_scope(api.policy):
        repository.checkout_scoped_pr(REPO, 372, runtime)
        lease = auth.repo_review_state.checkout_lease
        auth.ifc_state.framework_pr_checkouts[scope.scope_id] = ((str(lease.path), lease.recovery_id), ())
        api.now += 10
        if change == "deleted":
            api.records[endpoint] = None
        elif change == "edited":
            api.records[endpoint] = {**record, "body": "edited", "updated_at": api.stamp(api.now - 1)}
        elif change == "trust_lost":
            api.collaborators.remove("assigner")
        elif change == "unassigned":
            api.pr["assignees"] = []
        elif change == "superseded":
            api.assignment(kind="unassigned", event_id=43)
        elif change == "expired":
            api.now = proof.expires_at
        else:
            api.records[endpoint] = {}  # Inconclusive provider response, not deletion.
        with pytest.raises(repository.LeaseAttestationRefusal):
            repository.checkout_scoped_pr(REPO, 372, runtime)
        assert lease.revoked and auth.repo_review_state.checkout_lease is None
        assert scope.scope_id not in auth.ifc_state.framework_pr_checkouts

    if change in {"expired", "inconclusive"}:
        assert store.read_bytes() == original
    else:
        [entry] = json.loads(store.read_text())["records"][f"{REPO}#372"].values()
        assert entry["revoked"] is True
        [old] = json.loads(original)["records"][f"{REPO}#372"].values()
        assert entry["proof"] == old["proof"]
    # Restoring the same provider version allows only the inconclusive case.
    # No reconstruction from the still-present original sample bypasses a tombstone.
    api.records[endpoint] = record
    api.collaborators.add("assigner")
    api.pr["assignees"] = [{"login": BOT}]
    api.timeline[:] = api.timeline[:1]
    api.now += 10
    item = original_item if change not in {"expired", "inconclusive"} else api.feedback(event_id=105)[0]
    next_event, next_auth = await api.fire(item, expected=int(change == "inconclusive"))
    if change == "inconclusive":
        assert next_auth.repo_pr_action_scope.pr_handoff == proof
        assert store.read_bytes() == original
    else:
        assert next_event is next_auth is None


@pytest.mark.asyncio
async def test_pr_remediation_review_revokes_lease_after_inconclusive_handoff(fork_review):
    from mimir_cultivate import repository

    api = fork_review
    await api.fire()
    api.now += 10
    item, endpoint = api.feedback(actor="assigner", tag=True)
    _, auth = await api.fire(item)
    assert auth.repo_pr_action_scope.pr_handoff is not None
    state = auth.repo_review_state

    with policy_scope(api.policy):
        repository.checkout_scoped_pr(REPO, 372, Runtime(context=auth))
        lease = state.checkout_lease
        assert lease.pinned_review and lease.is_active
        api.now += 10
        api.records[endpoint] = {}

        # Read the lease directly: a second checkout could revoke it on its own.
        assert lease.is_active is False
        assert lease.revoked
        assert state.pinned_checkout_refused


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["green", "moved_during_checks"])
async def test_pr_remediation_review_ci_preflight_does_not_remint(fork_review, change):
    from mimir_cultivate import repository

    api = fork_review
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    api.checks = [_ci_job(api)]
    item = {
        "prompt": "A check failed on the exact observed head", "repo": REPO, "number": 372,
        "event_type": "pr_ci_failure", "url": PR_URL, "author": BOT,
        "head_repo": REPO, "head_ref": api.pr["head"]["ref"], "head_remote": "origin",
        "head_sha": api.head, "base_ref": "main", "base_sha": api.pr["base"]["sha"],
    }
    event, auth = await api.fire(item)
    scope = auth.repo_pr_action_scope
    assert scope and scope.pinned_review and scope.event_type == "pr_ci_failure"
    assert {source.integrity for source in event.ifc_labels.sources} == {"trusted"}
    with policy_scope(api.policy):
        runtime = Runtime(context=auth)
        assert repository.checkout_scoped_pr(REPO, 372, runtime)["head_sha"] == api.head
        if change == "green":
            api.checks[0]["conclusion"] = "success"
        else:
            api.after_checks = lambda: api.pr["head"].update(sha=api.alternate)
        refused = repository.checkout_scoped_pr(REPO, 372, runtime)
        assert refused["status"] == "stopped", refused
        assert auth.server_discovered_pr_states.resolve(REPO, 372) is None
        assert auth.repo_pr_action_scope is scope and auth.repo_review_state.checkout_lease is None


def _commit_on(api, parent, name):
    from tests.test_pr_checkout_lease import _git

    work = api.home.parent / name
    _git(api.bare, "worktree", "add", "--detach", str(work), parent)
    (work / "file.txt").write_text(f"{name}\n")
    _git(work, "add", "file.txt")
    _git(work, "commit", "-qm", name)
    return _git(work, "rev-parse", "HEAD")


def _push(api, name="push"):
    """Move the live PR head, as a push to its branch does."""
    from tests.test_pr_checkout_lease import _git

    pushed = _commit_on(api, api.pr["head"]["sha"], name)
    for ref in ("refs/pull/372/head", f"refs/heads/{api.pr['head']['ref']}"):
        _git(api.bare, "update-ref", ref, pushed)
    api.pr["head"]["sha"] = pushed
    api.records[f"repos/{REPO}/compare/{api.alternate}...{pushed}"] = {"behind_by": 2}
    return pushed


def _own_pr_item(api, kind):
    """One poller item of this kind for the bot's own PR, at its current head."""
    from mimir_cultivate import forge

    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    if kind in {"pr_review", "pr_review_comment", "issue_comment"}:
        return api.feedback(kind)[0]
    api.review_rows = []
    if kind == "pr_ci_failure":
        api.checks = [_ci_job(api)]
        version = forge.remediation_check_version(api.checks)
    elif kind == "pr_changes_requested_stale":
        api.review_rows = [dict(_feedback("pr_review", id=102), state="CHANGES_REQUESTED",
                                submitted_at=api.stamp(api.now - 5), commit_id=api.head)]
        version = forge.remediation_review_version(api.review_rows)
    else:
        rebase = kind == "pr_mergeability_rebase"
        api.pr["mergeable"] = rebase
        forge._client_for_repository(REPO).requires_up_to_date_branch = lambda *_, **__: True
        version = forge.remediation_mergeability_version(rebase, 2, "required" if rebase else "conflict")
    return {
        "prompt": "framework hint", "repo": REPO, "number": 372, "event_type": kind, "url": PR_URL,
        "author": BOT, "head_remote": "origin", "head_repo": REPO, "head_sha": api.head,
        "head_ref": api.pr["head"]["ref"], "base_ref": "main", "base_sha": api.pr["base"]["sha"],
        "pr_state": "open", "pr_remediation_review": True, "source_version": version,
    }


@pytest.mark.asyncio
async def test_pr_remediation_conflict_notice_from_an_older_base_has_no_turn_or_receipt(
    review_only_changes, monkeypatch,
):
    api = review_only_changes
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    hint = _own_pr_item(api, "pr_mergeability_conflicting")
    hint["triage_hint_key"] = poller._remember_triage_hint(hint)
    hint["delivery_key"] = hint["triage_hint_key"]

    api.base_tip = "d" * 40
    await api.fire(hint, expected=0)
    assert not api.last_deliveries
    _assert_notice_receipts(hint, acknowledged=False)

    api.base_tip = hint["base_sha"]
    event, _ = await api.fire(hint)
    assert event.repo_pr_action_scope[0].candidate_id is not None
    _assert_notice_receipts(hint, acknowledged=True)


@pytest.fixture
def queued_turn(fork_review, tmp_path, monkeypatch):
    """Deliver a queued event through the real dispatcher and the agent's own turn."""
    from unittest.mock import AsyncMock

    from mimir.dispatcher import Dispatcher
    from tests.test_agent import _build_agent, _read_events

    api = fork_review
    api.turn_events = lambda: _read_events(tmp_path)  # The agent opens its own log.
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))

    async def deliver(event, during=None):
        turns = []

        class Model:
            async def astream(self, state, context=None, **_):
                if during is not None and (pending := during(context)) is not None:
                    await pending
                checkout, _ = await _review_tool(
                    api, context, "repo_checkout", {"repository": REPO, "pull_request": 372})
                turns.append(SimpleNamespace(prompt=str(state), auth=context, checkout=checkout))
                yield {"messages": [checkout]}

        agent = _build_agent(tmp_path, fake_agent=Model())
        agent._config = replace(agent._config, access_control_enforced=True, plugin_manager=SimpleNamespace(
            policy=api.policy, plugins=(), turn_preflight=None))
        agent._dispatcher = SimpleNamespace(
            enqueue=AsyncMock(return_value=True), drain_startup_user_messages=AsyncMock(return_value=0),
        )
        dispatcher = Dispatcher(agent._config, agent.run_turn)
        with policy_scope(api.policy):
            assert await dispatcher.enqueue(event, relevance_check=api.queued_offers.pop(event.source_id))
            await dispatcher.drain()
        events = api.turn_events()
        return SimpleNamespace(
            turns=turns,
            dropped=[row for row in events if row["type"] == "poller_delivery_stale_dropped"],
            refused=[(row["reason"], row.get("cause")) for row in events
                     if row["type"] == "pr_checkout_lease_attestation_refused"],
        )

    return deliver


_FOLLOWS_HEAD = (
    "pr_review", "pr_review_comment", "issue_comment", "pr_mergeability_conflicting", "pr_mergeability_rebase",
)


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize("kind", _FOLLOWS_HEAD)
async def test_queued_pr_event_follows_head_pushed_before_turn(fork_review, queued_turn, kind):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    event, _ = await api.fire(_own_pr_item(api, kind), hold=True)
    [offered] = event.repo_pr_action_scope
    source_id = event.source_id
    pushed = _push(api)
    result = await queued_turn(event)
    [turn] = result.turns
    assert turn.checkout.status == "success", turn.checkout.content
    assert json.loads(turn.checkout.content)["head_sha"] == pushed
    assert not result.dropped and not result.refused
    # Only what a new event for this head could carry, and never the old offer.
    [bound] = event.repo_pr_action_scope
    assert bound.head == replace(offered.head, head_sha=pushed) and bound.candidate_id is None
    assert (bound.feedback_id, bound.feedback_at, bound.recipient) == (
        offered.feedback_id, offered.feedback_at, offered.recipient)
    scope = turn.auth.repo_pr_action_scope
    assert scope.observed_head_sha == pushed and RepoPRAction.WRITE not in scope.allowed_operations
    assert f"at {pushed}" in event.content and api.head not in event.content
    assert "PR triage candidate ID" not in event.content
    assert f"at {pushed}" in turn.prompt
    assert ("not bound to the current head" in event.content) is (offered.feedback_id is not None)
    [item] = event.extra["items"]
    assert (item["head_sha"], item["number"], event.source_id) == (pushed, 372, source_id)
    if offered.candidate_id is not None:
        refused, _ = await _dispatch_tool(
            api, turn.auth, "code_change", candidate=offered.candidate_id, requested_changes="Apply it")
        assert refused.status == "error"
    assert not read_pr_ledger(api.home)["deliveries"]


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize("kind", [*_FOLLOWS_HEAD, "pr_ci_failure"])
async def test_queued_pr_event_is_unchanged_without_a_push(fork_review, queued_turn, kind):
    api = fork_review
    event, _ = await api.fire(_own_pr_item(api, kind), hold=True)
    before = event.content, event.repo_pr_action_scope, json.dumps(event.extra["items"])
    result = await queued_turn(event)
    [turn] = result.turns
    assert turn.checkout.status == "success", turn.checkout.content
    assert json.loads(turn.checkout.content)["head_sha"] == api.head
    assert (event.content, event.repo_pr_action_scope, json.dumps(event.extra["items"])) == before
    assert not result.dropped


def _other_repository(api):
    api.pr["head"]["repo"]["full_name"] = "outside-author/fork"


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize(("kind", "change", "reason"), [
    ("pr_review", lambda api: api.pr.update(state="closed"), "pr_closed"),
    ("pr_review", lambda api: api.pr["user"].update(login="collaborator"), "pr_author_changed"),
    ("pr_review", _other_repository, "head_repository_changed"),
    ("pr_review", lambda api: api.pr["head"].update(ref="renamed"), "head_ref_changed"),
    ("pr_review", lambda api: api.collaborators.discard("collaborator"), "feedback_author_not_trusted"),
    ("pr_review", lambda api: api.records[f"repos/{REPO}/pulls/372/reviews/101"]["user"].update(login="assigner"),
     "refused_at_current_head"),
    ("pr_mergeability_conflicting", lambda api: api.pr.update(mergeable=True), "not_confirmed_at_current_head"),
    ("pr_mergeability_conflicting", lambda api: api.pr.update(mergeable=None), "not_confirmed_at_current_head"),
    ("pr_mergeability_conflicting", lambda api: api.pr["base"].update(ref="release"),
     "not_confirmed_at_current_head"),
    ("pr_ci_failure", lambda api: None, "not_confirmed_at_current_head"),
    ("pr_changes_requested_stale", lambda api: None, "not_confirmed_at_current_head"),
], ids=["closed", "author", "head_repo", "head_ref", "feedback_untrusted", "feedback_author",
        "conflict_resolved", "conflict_not_computed_yet", "base_ref", "ci", "changes_requested"])
async def test_queued_pr_event_is_dropped_with_its_reason(fork_review, queued_turn, kind, change, reason):
    api = fork_review
    event, _ = await api.fire(_own_pr_item(api, kind), hold=True)
    _push(api)
    change(api)
    result = await queued_turn(event)
    assert result.turns == []
    [drop] = result.dropped
    assert {key: drop[key] for key in ("reason", "repo", "number", "source_id")} == {
        "reason": reason, "repo": REPO, "number": 372, "source_id": event.source_id}


@pytest.mark.asyncio
@pytest.mark.parametrize("untrusted", [None, "author", "pusher"])
async def test_queued_pr_event_rechecks_the_contributor(fork_review, queued_turn, untrusted):
    api = fork_review
    api.pr["user"]["login"] = "contributor"
    api.collaborators.update(("contributor", "pusher"))
    event, _ = await api.fire(api.feedback("issue_comment", tag=True)[0], hold=True)
    assert event.repo_pr_action_scope[0].head.pr_author == "contributor"
    pushed = _push(api)
    api.records[f"repos/outside-author/fork/commits/{pushed}"] = {
        "sha": pushed, "commit": {"verification": {"verified": True}}, "committer": {"login": "pusher"},
    }
    api.collaborators.discard({"author": "contributor"}.get(untrusted, untrusted))
    result = await queued_turn(event)
    if untrusted == "author":
        assert result.turns == []
        assert [row["reason"] for row in result.dropped] == ["pr_author_not_trusted"]
        return
    [turn] = result.turns
    assert (turn.checkout.status == "success") is (untrusted is None), turn.checkout.content
    if untrusted is None:
        assert json.loads(turn.checkout.content)["head_sha"] == pushed
    else:
        assert result.refused == [("no_author_trust", "non_collaborator")]


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize("unanswered", ["pull_request", "feedback_author"])
async def test_queued_pr_event_without_an_answer_is_not_rebound(fork_review, queued_turn, unanswered):
    api = fork_review
    event, _ = await api.fire(_own_pr_item(api, "pr_review"), hold=True)
    before = event.content, event.repo_pr_action_scope
    _push(api)
    if unanswered == "pull_request":
        api.pr_available = False
    else:
        api.unavailable.add("collaborator")
    result = await queued_turn(event)
    assert (event.content, event.repo_pr_action_scope) == before
    assert not result.dropped
    [turn] = result.turns
    assert turn.checkout.status == "error"
    if unanswered == "feedback_author":
        # The live PR answered, so the refusal names the moved head and not its author.
        assert result.refused == [("pr_head_moved", "pr_head_sha_mismatch")]


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
async def test_queued_pr_event_follows_a_second_push_during_its_checks(fork_review, queued_turn):
    api = fork_review
    event, _ = await api.fire(_own_pr_item(api, "pr_review"), hold=True)
    pushes = [_push(api)]

    def push_again(_login):
        api.after_collaborator = None
        pushes.append(_push(api, "push-again"))

    api.after_collaborator = push_again
    result = await queued_turn(event)
    [turn] = result.turns
    assert json.loads(turn.checkout.content)["head_sha"] == pushes[1]
    assert event.repo_pr_action_scope[0].head.head_sha == pushes[1]


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
async def test_queued_pr_event_is_dropped_when_its_author_changes_during_its_checks(fork_review, queued_turn):
    api = fork_review
    event, _ = await api.fire(_own_pr_item(api, "pr_review"), hold=True)
    _push(api)

    def change_author(_login):
        api.after_collaborator = None
        api.pr["user"]["login"] = "collaborator"

    api.after_collaborator = change_author
    result = await queued_turn(event)
    assert result.turns == []
    assert [row["reason"] for row in result.dropped] == ["refused_at_current_head"]


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize("behind", [1, 3])
@pytest.mark.parametrize("kind", ["pr_mergeability_conflicting", "pr_mergeability_rebase"])
async def test_queued_pr_event_whose_drift_changed_reads_like_a_new_event(fork_review, monkeypatch, kind, behind):
    from mimir_cultivate import forge

    api = fork_review
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    item = _own_pr_item(api, kind)  # Two commits behind.
    event, _ = await api.fire(item, hold=True)
    pushed = _push(api)
    drift = f"repos/{REPO}/compare/{api.alternate}...{pushed}"
    api.records[drift] = {"behind_by": behind}
    api.calls.clear()
    assert await api.queued_offers.pop(event.source_id)(event) is None
    assert event.repo_pr_action_scope[0].head.head_sha == pushed
    # The PR is read once more after its evidence.
    assert f"repos/{REPO}/pulls/372" in api.calls[api.calls.index(drift):]
    rebase = kind == "pr_mergeability_rebase"
    new, _ = await api.fire(dict(item, head_sha=pushed, source_version=forge.remediation_mergeability_version(
        rebase, behind, "required" if rebase else "conflict")), hold=True)
    assert new.content.startswith("PR triage candidate ID") and new.content.endswith(event.content)
    assert event.content.startswith("Review-only") and "could not be verified" not in event.content


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize("conclusion", ["failure", "success"])
async def test_queued_ci_event_whose_checks_change_during_the_look_is_dropped(
    fork_review, queued_turn, monkeypatch, conclusion,
):
    from mimir import pollers
    from mimir_cultivate import forge

    api = fork_review
    event, _ = await api.fire(_own_pr_item(api, "pr_ci_failure"), hold=True)
    [offered] = event.repo_pr_action_scope
    api.head = _push(api)
    api.workflows.clear()
    api.checks = [_ci_job(api, check_id=10, run_id=29, job_id=20, conclusion=conclusion)]
    generation = forge._live_remediation_ci(replace(offered.head, head_sha=api.head), "offline-provider-token")
    assert bool(generation.failed) is (conclusion == "failure")
    monkeypatch.setattr(pollers, "_github_framework_trigger_is_trusted", lambda *_: True)  # Read just before.
    result = await queued_turn(event)
    assert result.turns == [] and [row["reason"] for row in result.dropped] == ["not_confirmed_at_current_head"]


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
async def test_queued_pr_event_that_follows_its_head_hides_forwarded_values(fork_review):
    api = fork_review
    settings = replace(api.config, env={**api.config.env, "FORWARDED_VALUE": api.pr["head"]["ref"]})
    event, _ = await api.fire(_own_pr_item(api, "pr_review"), settings=settings, hold=True)
    pushed = _push(api)
    assert await api.queued_offers.pop(event.source_id)(event) is None
    [item] = event.extra["items"]
    assert (item["head_sha"], item["head_ref"]) == (pushed, "[REDACTED]")


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize("prompt_chars", [16000, 500])
async def test_queued_pr_feedback_is_presented_as_it_reads_at_the_turn(fork_review, queued_turn, prompt_chars):
    api = fork_review
    token = api.config.env["GITHUB_TOKEN"]
    event, _ = await api.fire(
        _own_pr_item(api, "pr_review"), settings=replace(api.config, prompt_chars=prompt_chars), hold=True)
    _push(api)
    body = f"edited instructions {token} " + "x" * 600
    api.records[f"repos/{REPO}/pulls/372/reviews/101"]["body"] = body
    result = await queued_turn(event)
    assert len(result.turns) == 1
    assert token not in event.content and "could not be verified" not in event.content
    if prompt_chars == 500:
        assert len(event.content) == 500
    else:
        assert "edited instructions" in event.content


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize("push", [False, True])
async def test_queued_pr_event_still_meets_the_pollers_own_check(fork_review, queued_turn, push):
    from mimir.poller_hooks import PollerHooks

    api, checked = fork_review, []

    async def relevance(event):
        checked.append(event.repo_pr_action_scope[0].head.head_sha)
        return False

    event, _ = await api.fire(_own_pr_item(api, "pr_review"), hold=True, settings=replace(
        api.config, hooks=PollerHooks(recovery_relevance=lambda _poller: relevance)))
    head = _push(api) if push else api.head
    result = await queued_turn(event)
    assert checked == [head]
    assert result.turns == [] and len(result.dropped) == 1
    [record] = _pending_repairs(api).values()
    # Without a push the poll that finds the event gone counts a lost offer, which limits the retries.
    assert record["attempts"] == 0 and (record["transport"] is None) is push


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize("push", [False, True])
async def test_only_a_turn_that_uses_the_queued_offer_counts_as_its_start(fork_review, monkeypatch, push):
    from mimir.poller_hooks import PollerHooks

    async def relevance(_event):
        return True

    api = fork_review
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))
    event, _ = await api.fire(_own_pr_item(api, "pr_review"), hold=True, settings=replace(
        api.config, hooks=PollerHooks(recovery_relevance=lambda _poller: relevance)))
    offer = api.queued_offers.pop(event.source_id)
    if push:
        _push(api)
    assert await offer(event) is (None if push else True)
    assert (offer.started is None) is push
    [record] = _pending_repairs(api).values()
    assert record["started"] is not push


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize("push", [False, True])
async def test_queued_pr_event_whose_pollers_own_check_fails_still_gets_its_turn(fork_review, queued_turn, push):
    from mimir.poller_hooks import PollerHooks

    async def relevance(_event):
        raise OSError("fixture source read failed")

    api = fork_review
    event, _ = await api.fire(_own_pr_item(api, "pr_review"), hold=True, settings=replace(
        api.config, hooks=PollerHooks(recovery_relevance=lambda _poller: relevance)))
    head = _push(api) if push else api.head
    [turn] = (await queued_turn(event)).turns
    assert json.loads(turn.checkout.content)["head_sha"] == head
    [record] = _pending_repairs(api).values()
    assert (record["attempts"], record["transport"] is None) == ((0, True) if push else (1, False))


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
async def test_queued_pr_event_batch_is_not_rebound(fork_review):
    api = fork_review
    items = [_own_pr_item(api, "pr_review"), _own_pr_item(api, "pr_mergeability_conflicting")]
    event, _ = await api.fire(items, settings=replace(api.config, batch_size=2), expected=1, hold=True)
    assert len(event.extra["items"]) == 2 and event.repo_pr_action_scope
    assert not api.queued_offers


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize("kind", ["pr_review", "pr_mergeability_conflicting"])
async def test_push_during_a_turn_is_refused_and_never_rebound(fork_review, queued_turn, kind):
    from mimir_cultivate import repository

    api = fork_review
    event, _ = await api.fire(_own_pr_item(api, kind), hold=True)
    before = event.repo_pr_action_scope

    def push_during_tools(auth):
        assert auth.repo_review_state.checkout_lease.is_active
        _push(api)
        for _ in range(2):  # The first result finds the lease inactive, the next the recorded verdict.
            with pytest.raises(repository.LeaseAttestationRefusal):
                repository._publish_attested_lease_result(
                    SimpleNamespace(context=auth), auth.repo_review_state)

    result = await queued_turn(event, during=push_during_tools)
    [turn] = result.turns
    assert turn.checkout.status == "error"
    assert event.repo_pr_action_scope == before and not result.dropped
    assert result.refused == [("inactive_lease", None), ("pr_head_moved", "pr_head_sha_mismatch")]
    assert turn.auth.ifc_state.pr_checkout_author_trust[turn.auth.repo_pr_action_scope.scope_id] is None


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
async def test_live_review_check_never_grants_or_hides_trust(fork_review, queued_turn, monkeypatch):
    from mimir_cultivate import forge

    api, seen, read = fork_review, [], forge.pr_trust_verdict
    during_check = []

    def verdict(context, scope, client):
        seen.append(context.ifc_state.pr_checkout_author_trust.get(scope.scope_id))
        return read(context, scope, client)

    monkeypatch.setattr(forge, "pr_trust_verdict", verdict)

    def check_lease(auth):
        seen.clear()
        assert auth.repo_review_state.checkout_lease.is_active
        during_check.extend(seen)
        # A check that ends after another tool withdrew the review must not restore it.
        trust, scope_id = auth.ifc_state.pr_checkout_author_trust, auth.repo_pr_action_scope.scope_id
        del trust[scope_id]
        assert auth.repo_review_state.checkout_lease.is_active and scope_id not in trust
        trust[scope_id] = True

    event, _ = await api.fire(_own_pr_item(api, "pr_review"), hold=True)
    result = await queued_turn(event, during=check_lease)
    assert result.turns[0].checkout.status == "success"
    assert during_check == [True]


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
async def test_review_withdrawn_with_a_trusted_author_leaves_no_trust(fork_review, queued_turn):
    api, checked = fork_review, []

    def alter_checkout(auth):
        lease = auth.repo_review_state.checkout_lease
        trust, scope_id = auth.ifc_state.pr_checkout_author_trust, auth.repo_pr_action_scope.scope_id
        assert lease.is_active and trust[scope_id] is True
        (lease.path / "stray.txt").write_text("not part of the head\n")
        checked.append((lease.is_active, trust.get(scope_id)))

    event, _ = await api.fire(_own_pr_item(api, "pr_review"), hold=True)
    await queued_turn(event, during=alter_checkout)
    assert checked == [(False, None)]


@pytest.mark.parametrize(("meanwhile", "refusal"), [
    ("withdrawn", "no_author_trust"), (False, "no_author_trust"), (None, "pr_head_moved"),
])
def test_review_withdrawn_while_another_call_ends_it_as_well(meanwhile, refusal):
    from mimir_cultivate.repository import invalidate_pinned_review

    scope = SimpleNamespace(scope_id="review", canonical_repo=REPO, pr_number=372)

    def other_call():
        if meanwhile == "withdrawn":
            invalidate_pinned_review(context, scope)
            return
        trust[scope.scope_id] = meanwhile
        if meanwhile is None:
            context.ifc_state.pr_checkout_author_trust_cause[scope.scope_id] = "pr_head_sha_mismatch"

    class Trust(dict):
        pending = [other_call]

        def get(self, key, default=None):
            value = super().get(key, default)
            if self.pending:
                self.pending.pop()()
            return value

    trust = Trust(review=True)
    context = SimpleNamespace(repo_review_state=None, ifc_state=SimpleNamespace(
        framework_pr_checkouts={}, pr_content_trusted_scopes=set(), pr_trust_unanswered={},
        pr_checkout_author_trust=trust, pr_checkout_author_trust_cause={}))
    invalidate_pinned_review(context, scope)
    assert not trust.pending and trust.get(scope.scope_id) is not True
    assert access_control.author_trust_refusal(context, scope) == refusal


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize("stopped", ["dirty", "owned", "tested"])
async def test_review_trusts_the_author_only_once_it_has_a_checkout(fork_review, monkeypatch, stopped):
    from mimir_cultivate import forge, repository
    from mimir_cultivate.worklink.pr_ownership import PRControlError

    api = fork_review
    _, auth = await api.fire(_own_pr_item(api, "pr_review"))
    scope_id, state = auth.repo_pr_action_scope.scope_id, auth.ifc_state
    state.pr_checkout_author_trust_cause[scope_id] = "pr_head_sha_mismatch"  # From an earlier check.
    run = {"head_repository": REPO, "head_branch": api.pr["head"]["ref"], "head_sha": api.head}
    refusal = {
        "dirty": lambda: repository.DirtyPRCheckoutLeaseRefusal(SimpleNamespace(last_turn_id=None, path="lease")),
        "owned": lambda: PRControlError("another job owns this PR"),
        "tested": lambda: repository.RepoTestPendingRefusal("rt_1"),
    }[stopped]

    def refuse(*_, **__):
        raise refusal()

    def checkout():
        return repository.checkout_scoped_pr(REPO, 372, SimpleNamespace(context=auth, pre_turn_checkout=True))["status"]

    with policy_scope(api.policy):
        with monkeypatch.context() as patch:
            patch.setattr(repository, "acquire_pr_checkout_lease", refuse)
            with pytest.raises(repository.RepoTestPendingRefusal) if stopped == "tested" else nullcontext():
                assert checkout() == {"dirty": "attestation_refused", "owned": "stopped"}[stopped]
        assert scope_id not in state.pr_checkout_author_trust
        assert not forge._trusted_ci_head(auth, REPO, run)
        assert checkout() == "checked_out"
        assert state.pr_checkout_author_trust[scope_id] is True and not state.pr_checkout_author_trust_cause
        assert forge._trusted_ci_head(auth, REPO, run)


def _close(api):
    api.pr["state"] = "closed"


def _push_and_refuse(api):
    _push(api)
    api.collaborators.discard("collaborator")  # The author of the feedback.
    api.pr["mergeable"] = True


async def _assert_delivery_ends_as_stale(api, offered):
    """The old head is gone for good: its delivery gets no other turn and ends without a notice."""
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    for _ in range(2):  # The first poll settles it and the next forgets it.
        api.now += 301
        await api.fire(expected=0)
        assert not api.last_deliveries
        deliveries = read_pr_ledger(api.home)["deliveries"]
        assert {key: row["status"] for key, row in deliveries.items()} == {offered.delivery_id: "refused_stale"}
    assert not _pending_repairs(api)
    assert not any(row["type"] == "pr_remediation_delivery_gave_up" for row in api.turn_events())


@contextmanager
def _unreadable_pr(api):
    api.pr_available = False
    yield
    api.pr_available = True


@contextmanager
def _failing_check(monkeypatch):
    from mimir_cultivate import forge

    def fail(*_):
        raise OSError("fixture live head check failed")

    with monkeypatch.context() as patch:
        patch.setattr(forge, "rebind_remediation_review", fail)
        yield


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize("kind", ["pr_review", "pr_mergeability_conflicting"])
@pytest.mark.parametrize(("change", "unanswered", "turns", "charged"), [
    (None, None, 1, True),
    (_push, None, 1, False),
    (_push_and_refuse, None, 0, False),
    (_close, None, 0, False),
    (_push, "base", 1, True),
    (_push, "pull_request", 1, True),
    (_push, "check", 1, True),
], ids=["no_push", "followed", "refused", "closed", "base_unreadable", "pr_unreadable", "check_failed"])
async def test_queued_pr_offer_is_charged_only_when_its_own_turn_starts(
    fork_review, queued_turn, monkeypatch, kind, change, unanswered, turns, charged,
):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api = fork_review
    event, _ = await api.fire(_own_pr_item(api, kind), hold=True)
    [offered] = event.repo_pr_action_scope
    content = event.content
    assert offered.candidate_id is not None
    if change is not None:
        change(api)
    with {None: nullcontext, "base": lambda: _unreadable_base(api, monkeypatch),
          "pull_request": lambda: _unreadable_pr(api), "check": lambda: _failing_check(monkeypatch)}[unanswered]():
        result = await queued_turn(event)
        assert (len(result.turns), len(result.dropped)) == (turns, 1 - turns)
        [record] = _pending_repairs(api).values()
        assert (record["started"], record["attempts"], record["lost"], record["base_refusals"]) == (
            charged, int(charged), 0, 0)
        assert record["transport"] == (offered.delivery_transport if charged else None)
        if charged:
            # Without an answer the turn keeps its old binding, so a moved head is refused.
            assert event.repo_pr_action_scope == (offered,) and event.content == content
            assert (result.turns[0].checkout.status == "success") is (change is None)
        if change is not None and turns:
            refused, _ = await _dispatch_tool(
                api, result.turns[0].auth, "code_change", candidate=offered.candidate_id, requested_changes="Fix file")
            assert refused.status == "error"
            assert list(_pending_repairs(api).values()) == [record] and not read_pr_ledger(api.home)["deliveries"]

    if change is not None:
        await _assert_delivery_ends_as_stale(api, offered)
        return
    api.now += 301
    _, retry = await api.fire(expected=1, hold=True)
    [record] = _pending_repairs(api).values()
    assert retry.repo_review_state.dispatch_binding.delivery_id == offered.delivery_id
    assert (record["started"], record["attempts"]) == (False, 1)


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize("pushed", ["before", "during"])
async def test_poll_during_a_turn_never_offers_the_delivery_of_a_moved_head(fork_review, queued_turn, pushed):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    api, seen = fork_review, []
    event, _ = await api.fire(_own_pr_item(api, "pr_review"), hold=True)
    [offered] = event.repo_pr_action_scope
    if pushed == "before":
        _push(api)

    async def poll(_auth):
        if pushed == "during":
            _push(api)
        api.now += 301
        await api.fire(expected=0)
        assert not api.last_deliveries
        [record] = _pending_repairs(api).values()
        seen.append((record["attempts"], record["transport"], list(read_pr_ledger(api.home)["deliveries"])))

    result = await queued_turn(event, during=poll)
    [turn] = result.turns
    assert (turn.checkout.status == "success") is (pushed == "before"), turn.checkout.content
    # A turn that started with this delivery keeps it, and its charge, until it ends.
    # A turn that follows the new head does not hold it, so this poll already settles it.
    assert seen == [(1, offered.delivery_transport, []) if pushed == "during" else (0, None, [offered.delivery_id])]
    await _assert_delivery_ends_as_stale(api, offered)


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize("kind", ["pr_review", "pr_mergeability_conflicting", "pr_mergeability_rebase"])
async def test_queued_pr_event_follows_its_head_and_base_when_both_moved(fork_review, queued_turn, kind):
    from tests.test_pr_checkout_lease import _git

    api = fork_review
    event, _ = await api.fire(_own_pr_item(api, kind), hold=True)
    [offered] = event.repo_pr_action_scope
    pushed, base = _push(api), _commit_on(api, api.alternate, "new-base")
    _git(api.bare, "update-ref", "refs/heads/main", base)
    api.base_tip = base  # GitHub's PR projection still reports the old base.
    api.records[f"repos/{REPO}/compare/{base}...{pushed}"] = {"behind_by": 3}
    result = await queued_turn(event)
    [turn] = result.turns
    assert turn.checkout.status == "success", turn.checkout.content
    [bound] = event.repo_pr_action_scope
    assert (bound.head.head_sha, bound.base_sha, bound.candidate_id) == (pushed, base, None)
    assert "could not be verified" not in event.content
    [record] = _pending_repairs(api).values()
    assert (record["delivery"], record["attempts"], record["transport"]) == (offered.delivery_id, 0, None)


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
@pytest.mark.parametrize(("change", "turns"), [(_push, 1), (_close, 0)], ids=["followed", "dropped"])
async def test_queued_pr_offer_that_cannot_be_returned_only_counts_as_lost(
    fork_review, queued_turn, monkeypatch, change, turns,
):
    from mimir import pollers
    from mimir_cultivate import forge

    api = fork_review
    event, _ = await api.fire(_own_pr_item(api, "pr_review"), hold=True)
    [offered] = event.repo_pr_action_scope
    change(api)

    def fail(*_):
        raise OSError("fixture protected state is unavailable")

    monkeypatch.setattr(forge, "return_remediation_offer", fail)
    result = await queued_turn(event)
    assert (len(result.turns), len(result.dropped)) == (turns, 1 - turns)
    assert sum(row["type"] == "pr_remediation_pending_unavailable" for row in api.turn_events()) == 1
    [record] = _pending_repairs(api).values()
    assert (record["attempts"], record["transport"]) == (0, offered.delivery_transport)
    api.now += 301
    forge.pending_remediation_deliveries(api.home, pollers._PR_TRIAGE_PROCESS, lambda _: False, "normal")
    [record] = _pending_repairs(api).values()
    assert (record["attempts"], record["lost"], record["transport"]) == (0, 1, None)


@pytest.mark.asyncio
@pytest.mark.usefixtures("real_base_tip_read")
async def test_poll_that_cannot_read_the_base_refuses_feedback_without_an_alert(fork_review, monkeypatch):
    api = fork_review
    item = _own_pr_item(api, "pr_review")
    with _unreadable_base(api, monkeypatch):
        await api.fire(item, expected=0)
    assert not api.last_deliveries
    # Only a queued event tells an unreadable base from a refusal. A poll simply asks again.
    assert "pr_remediation_pending_unavailable" not in (api.home.parent / "events.jsonl").read_text()
    await api.fire(item, expected=1)
