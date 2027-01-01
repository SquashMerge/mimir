"""Cultivate's independently owned, scoped forge tool surface."""

from __future__ import annotations

import ast
import json
import os
from pathlib import Path
import subprocess
import sys
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
import requests
from langchain.tools import ToolRuntime

from mimir import access_control
from mimir_cultivate.forge import (
    CheckProjection, CommentProjection, FileProjection, IssueTarget,
    PullRequestProjection, PullRequestSummary, ReviewProjection,
    ReviewRequestProjection, ReviewVerdict,
)
from mimir.models import AuthContext, InformationFlowLabels, NormalizedPullRequestSnapshot
from mimir_cultivate.policy import (
    RepoPRAction, RepoPRActionScope, RepoPRScopeRegistry, RepoReviewState,
)
from mimir.tools.refusals import ToolPolicyRefusal
from mimir_cultivate import forge


@pytest.mark.parametrize("read_step", [1, -1], ids=["later", "clock-went-backwards"])
def test_head_sample_review_base_ref_guards(tmp_path, monkeypatch, read_step):
    repo = "owner/repo"
    live_tip = "b" * 40
    refs = ("main", "main", "fork-base", "invalid..ref", "release1", "release2", "release3", "release4")
    pulls = [
        {
            "number": number, "state": "open", "user": {"login": "bot"},
            "head": {"repo": {"full_name": "contributor/fork" if ref == "fork-base" else repo},
                     "ref": "change", "sha": "a" * 40},
            "base": {"repo": {"full_name": repo}, "ref": ref, "sha": "c" * 40},
        }
        for number, ref in enumerate(refs, start=1)
    ]
    now = 100
    monkeypatch.setattr(forge, "_clock", SimpleNamespace(time=lambda: now))
    ref_reads = []

    def provider(endpoint, token):
        nonlocal now
        assert token == "test-token"
        if endpoint == f"repos/{repo}/pulls?state=open&sort=created&direction=desc&per_page=100":
            now += 10
            return 200, pulls
        ref = endpoint.removeprefix(f"repos/{repo}/git/ref/heads/")
        ref_reads.append(ref)
        now += read_step
        return 200, {"ref": f"refs/heads/{ref}", "object": {"type": "commit", "sha": live_tip}}

    monkeypatch.setattr(forge, "_api_pr_read", provider)
    forge.sample_remediation_pr_heads(tmp_path, repo, "test-token")

    assert ref_reads == ["main", "release1", "release2", "release3"]
    history = tmp_path / ".mimir/cultivate/pr-control/head-samples-v1.json"
    records = json.loads(history.read_text())["records"]
    expected = {ref: 111 + i for i, ref in enumerate(ref_reads)} if read_step > 0 else {}
    for number, ref in enumerate(refs, start=1):
        [sample] = records[f"{repo}#{number}"]
        assert sample["finished_at"] == 110
        if ref in expected:
            assert sample["review_base"] == {"ref": ref, "sha": live_tip, "checked_at": expected[ref]}
        else:
            assert "review_base" not in sample


def _observed_ci(repo, head, *workflow_runs, external_checks=()):
    """Read successive runs of the same workflow from an offline GitHub inventory."""
    records = _ci_records(repo, head, *workflow_runs, external_checks=external_checks)
    return forge.observe_remediation_ci(repo, head, records.__getitem__)


def _ci_records(repo, head, *workflow_runs, external_checks=()):
    base = f"repos/{repo}"
    completed_at = "2026-12-14T12:00:00Z"
    runs, checks, records = [], [], {}
    for run_id, (conclusion, job_conclusions) in enumerate(workflow_runs, start=1):
        run = {
            "id": run_id, "workflow_id": 12, "run_number": run_id, "run_attempt": 1,
            "check_suite_id": run_id, "head_sha": head, "head_branch": "change", "event": "pull_request",
            "repository": {"full_name": repo}, "status": "completed", "conclusion": conclusion,
        }
        runs.append(run)
        path = f"{base}/actions/runs/{run_id}"
        records[path] = records[f"{path}/attempts/1"] = run
        jobs = []
        for name, result in job_conclusions.items():
            check_id = len(checks) + 1
            job_id = check_id + 100
            check = {"head_sha": head, "name": name, "status": "completed",
                     "conclusion": result, "completed_at": completed_at}
            job = dict(check, id=job_id, run_id=run_id, run_attempt=1,
                       run_url=f"https://api.github.com/{path}",
                       check_run_url=f"https://api.github.com/{base}/check-runs/{check_id}")
            jobs.append(job)
            records[f"{base}/actions/jobs/{job_id}"] = job
            checks.append(dict(
                check, id=check_id, details_url=f"https://github.com/{repo}/actions/runs/{run_id}/job/{job_id}",
                app={"id": 15368, "slug": "github-actions"}, check_suite={"id": run_id},
            ))
        records[f"{path}/attempts/1/jobs?per_page=100"] = {"jobs": jobs, "total_count": len(jobs)}
    for name, result in external_checks:
        checks.append({"id": len(checks) + 1, "head_sha": head, "name": name, "status": "completed",
                       "conclusion": result, "completed_at": completed_at, "app": {"id": 174, "slug": "ci-app"}})
    records[f"{base}/commits/{head}/check-runs?filter=all&per_page=100"] = {
        "check_runs": checks, "total_count": len(checks),
    }
    records[f"{base}/actions/runs?head_sha={head}&per_page=100"] = {
        "workflow_runs": runs, "total_count": len(runs),
    }
    return records


@pytest.mark.parametrize("status", [200, 403, 500, None])
def test_required_checks_only_use_fallback_after_a_404(tmp_path, monkeypatch, status):
    endpoint = "repos/owner/repo/branches/release%2Fnext/protection/required_status_checks"

    def read(path, token):
        assert (path, token) == (endpoint, "test-token")
        return None if status is None else (status, {
            "contexts": ["tests"], "checks": [{"context": "lint", "app_id": 15368}],
        })

    monkeypatch.setattr(forge, "_api_pr_read", read)
    provider = forge.GitHubPRPublishProvider("test-token", home=tmp_path)
    expected = forge.PRRequiredChecks(frozenset({"tests", "lint"}), veto_only=False) if status == 200 else None
    assert provider.required_checks("owner/repo", "release/next") == expected


@pytest.mark.parametrize("data", [None, [], {"contexts": None}, {"contexts": [1]}])
def test_required_checks_defers_on_malformed_branch_protection(tmp_path, monkeypatch, data):
    monkeypatch.setattr(forge, "_api_pr_read", lambda path, token: (200, data))
    provider = forge.GitHubPRPublishProvider("test-token", home=tmp_path)
    assert provider.required_checks("owner/repo", "main") is None


@pytest.mark.parametrize("page_limit", [1, 2], ids=["incomplete_rules", "all_rules"])
def test_required_checks_combines_read_only_sources_and_quotes_branch(tmp_path, monkeypatch, page_limit):
    branch = "repos/owner/repo/branches/release%2Fnext"
    rules = "repos/owner/repo/rules/branches/release%2Fnext?per_page=100"
    records = {
        f"{branch}/protection/required_status_checks": (404, {"message": "Not Found"}),
        branch: (200, {"name": "release/next", "protected": True, "protection": {"required_status_checks": {
            "contexts": ["tests"], "checks": [{"context": "lint", "app_id": 15368}],
        }}}),
        f"{rules}&page=1": (200, [{"type": "non_fast_forward"}] * 100),
        f"{rules}&page=2": (200, [
            {"type": "required_status_checks", "parameters": {"required_status_checks": [{"context": "lint"}]}},
            {"type": "required_status_checks", "parameters": {"required_status_checks": [{"context": "build"}]}},
        ]),
    }

    def read(path, token):
        assert token == "test-token"
        return records.pop(path)

    monkeypatch.setattr(forge, "_api_pr_read", read)
    monkeypatch.setattr(forge, "_MAX_PAGES", page_limit)
    provider = forge.GitHubPRPublishProvider("test-token", home=tmp_path)
    result = provider.required_checks("owner/repo", "release/next")
    if page_limit == 1:
        assert result is None
        assert list(records) == [f"{rules}&page=2"]
    else:
        assert result == forge.PRRequiredChecks(frozenset({"tests", "lint", "build"}), veto_only=True)
        assert not records


@pytest.mark.parametrize(("branch_data", "rules_data"), [
    ([], []),
    ({}, []),
    ({"protected": True, "protection": []}, []),
    ({"protected": True, "protection": {"required_status_checks": []}}, []),
    ({"protected": True, "protection": {"required_status_checks": {"contexts": None}}}, []),
    ({"protected": True, "protection": {"required_status_checks": {"contexts": [1]}}}, []),
    ({"protected": True, "protection": {"required_status_checks": {"checks": [{"name": "lint"}]}}}, []),
    ({"protected": False}, {}),
    ({"protected": False}, [{"type": "non_fast_forward"}] * 101),
    ({"protected": False}, [{}]),
    ({"protected": False}, [{"type": "required_status_checks", "parameters": {}}]),
    ({"protected": False}, [{"type": "required_status_checks", "parameters": {"required_status_checks": [{}]}}]),
])
def test_required_checks_defers_on_malformed_fallback(tmp_path, monkeypatch, branch_data, rules_data):
    records = {
        "repos/owner/repo/branches/main/protection/required_status_checks": (404, None),
        "repos/owner/repo/branches/main": (200, branch_data),
        "repos/owner/repo/rules/branches/main?per_page=100&page=1": (200, rules_data),
    }
    monkeypatch.setattr(forge, "_api_pr_read", lambda path, token: records[path])
    provider = forge.GitHubPRPublishProvider("test-token", home=tmp_path)
    assert provider.required_checks("owner/repo", "main") is None


@pytest.mark.parametrize(("run", "jobs", "failed"), [
    pytest.param("success", ("skipped", "skipped"), [], id="all-skipped"),
    pytest.param("success", ("success", "stale"), [], id="stale-job"),
    pytest.param("neutral", ("success", "neutral"), [], id="neutral-run"),
    pytest.param("failure", ("success", "failure"), ["optional"], id="failed-job"),
    pytest.param("cancelled", ("success", "cancelled"), [], id="cancelled-job"),
    pytest.param("timed_out", ("success", "timed_out"), ["optional"], id="timed-out-job"),
])
def test_remediation_ci_non_green_generations(run, jobs, failed):
    job_conclusions = dict(zip(("tests", "optional"), jobs, strict=True))
    generation = _observed_ci("owner/repo", "a" * 40, (run, job_conclusions))
    assert not generation.green
    assert [row["name"] for row in generation.failed] == failed
    assert [row["name"] for row in generation.listed_failures] == failed


def test_require_current_ci_accepts_green_successor_with_skipped_job():
    repo, head = "owner/repo", "a" * 40
    failure = ("failure", {"tests": "failure", "optional": "skipped"})
    original = _observed_ci(repo, head, failure)
    successor = _observed_ci(repo, head, failure, ("success", {"tests": "success", "optional": "skipped"}))

    assert not successor.failed
    assert successor.listed_failures == original.listed_failures
    forge._require_current_ci(successor, original.proof, original.failing_jobs, green=True)
    with pytest.raises(forge._StaleRemediationSource, match="the scoped CI has passed"):
        forge._require_current_ci(successor, original.proof, original.failing_jobs)


@pytest.mark.parametrize("green", [False, True])
@pytest.mark.parametrize(("original_jobs", "run", "jobs"), [
    pytest.param(("failure", "success"), "success", ("skipped", "success"), id="skipped"),
    pytest.param(("failure", "success"), "success", ("neutral", "success"), id="neutral"),
    pytest.param(("failure", "failure"), "success", ("success", "skipped"), id="one-of-two-skipped"),
    pytest.param(("failure", "success"), "failure", ("success", "failure"), id="other-job-fails"),
])
def test_require_current_ci_needs_green_ci_and_success_from_every_failed_job(original_jobs, run, jobs, green):
    repo, head, names = "owner/repo", "a" * 40, ("tests", "lint")
    failure = ("failure", dict(zip(names, original_jobs, strict=True)))
    original = _observed_ci(repo, head, failure)
    successor = _observed_ci(repo, head, failure, (run, dict(zip(names, jobs, strict=True))))

    assert successor.green is (run == "success")
    with pytest.raises(forge.PRRemediationDeferred, match="no conclusive failing or green CI replacement"):
        forge._require_current_ci(successor, original.proof, original.failing_jobs, green=green)


def _runtime() -> ToolRuntime[AuthContext]:
    scope = RepoPRActionScope(
        provenance="poller_payload", canonical_repo="owner/repo",
        canonical_root="/tmp/repo", canonical_origin="ssh://forge.invalid/owner/repo",
        principal="reviewer", event_type="pr_review_requested",
        allowed_operations=frozenset(action.value for action in RepoPRAction),
        pr_number=17, head_repo="contributor/repo", head_remote="source",
        destination_ref="refs/heads/change", observed_head_sha="a" * 40,
        base_ref="main", observed_base_sha="b" * 40, pull_request_author="author",
    )
    state = RepoReviewState(scope)
    context = AuthContext(
        principal="service:poller", canonical_principal="poller", roles=("service",),
        event_ingress=None, trigger="poller", channel_id="poller:forge",
        interactivity=None, enforcement_enabled=True,
        ifc_labels=InformationFlowLabels(),
        repo_pr_scope_registry=RepoPRScopeRegistry((state,)),
        repo_review_state=state, repo_pr_action_scope=scope,
        ci_run_targets=frozenset({("owner/repo", 42)}),
        ci_branch_targets=frozenset({("owner/repo", "main", 7)}),
    )
    return ToolRuntime(
        state={}, context=context, config={}, stream_writer=lambda _: None,
        tool_call_id="cultivate-forge-test", store=None,
    )


class _Forge:
    # The unsigned fork head is attributed to its owner, ``contributor``, and
    # the PR text to its author; only those pre-fetch verdicts are decided
    # here, so every write result keeps an untrusted label.
    contributor_trusted = True

    def __init__(self) -> None:
        self.calls: list[tuple[str, object]] = []

    def get_pull_request_identity(self, repository, number):
        self.calls.append(("identity", (repository, number)))
        return NormalizedPullRequestSnapshot(
            repo=repository, state="open", number=number, author="author",
            head_repo="contributor/repo", head_remote="source", head_ref="change",
            head_sha="a" * 40, base_ref="main", base_sha="b" * 40,
        )

    _text_attestation = False

    def get_head_commit_identity(self, scope):
        self.calls.append(("head_identity", scope.observed_head_sha))
        self._text_attestation = True
        return (False, None)

    def get_pull_request(self, scope: RepoPRActionScope) -> PullRequestProjection:
        self.calls.append(("metadata", scope))
        return PullRequestProjection(
            17, "Title", "open", "author", False, "main", "change",
            "a" * 40, True, "created", "updated",
        )

    def author_is_trusted(self, repository: str, author: str) -> bool:
        self.calls.append(("attest", (repository, author)))
        # The PR author is attested only for the text read the head verdict
        # armed, so write results keep their untrusted PR-author label.
        if author == "author":
            text_author, self._text_attestation = self._text_attestation, False
            return text_author and self.contributor_trusted
        return author == "contributor" and self.contributor_trusted

    def add_pull_request_comment(self, scope: RepoPRActionScope, body: str):
        self.calls.append(("comment", (scope, body)))
        return CommentProjection("1", "author", body, "now", "now")

    def list_pull_requests(self, repository, **filters):
        self.calls.append(("list", repository))
        return (PullRequestSummary(
            17, "Title", "open", "author", "change", "main", "a" * 40,
            "created", None, "https://github.com/owner/repo/pull/17",
        ),)

    def list_files(self, scope):
        self.calls.append(("files", scope))
        return (FileProjection("src/app.py", "modified", 2, 1, 3, "@@ patch"),)

    def get_diff(self, scope):
        self.calls.append(("diff", scope))
        return "diff --git a/src/app.py b/src/app.py"

    def get_file_content(self, scope, path):
        self.calls.append(("file_content", (scope, path)))
        return "file at scoped head"

    def list_checks(self, scope):
        self.calls.append(("checks", scope))
        return (CheckProjection("test", "completed", "success", "now", "now"),)

    def get_job_log(self, scope, job_id, run_id):
        self.calls.append(("job_log", (scope, job_id, run_id)))
        return "redacted excerpt"

    def get_run(self, repository, run_id):
        self.calls.append(("run", (repository, run_id)))
        return {"id": run_id, "name": "CI"}

    def list_run_jobs(self, repository, run_id):
        self.calls.append(("jobs", (repository, run_id)))
        return [{"id": 1, "name": "test"}]

    def list_runs(self, repository, branch, workflow_id, limit):
        self.calls.append(("runs", (repository, branch, workflow_id, limit)))
        return [{"id": 42, "name": "CI", "head_branch": branch, "workflow_id": workflow_id}]

    def list_reviews(self, scope):
        self.calls.append(("reviews", scope))
        return (ReviewProjection("1", "author", "COMMENTED", "review text", "now", "a" * 40),)

    def list_comments(self, scope):
        self.calls.append(("comments", scope))
        return (CommentProjection("1", "author", "comment text", "now", "now"),)

    def list_review_requests(self, scope):
        self.calls.append(("requests", scope))
        return (ReviewRequestProjection("reviewer", "user"),)

    def submit_review(self, scope, verdict, body):
        self.calls.append(("review", (scope, verdict, body)))
        return ReviewProjection("2", "author", verdict.value, body, "now", "a" * 40)

    def add_inline_review_comment(self, scope, *, path, line, body):
        self.calls.append(("inline", (scope, path, line, body)))
        return CommentProjection("2", "author", body, "now", "now", path, line)

    def edit_pull_request_body(self, scope, body):
        self.calls.append(("edit", (scope, body)))

    def get_open_issue_target(self, repository, issue):
        self.calls.append(("issue_target", (repository, issue)))
        return IssueTarget(repository, issue)

    def add_issue_comment(self, repository, issue, body):
        self.calls.append(("issue_comment", (repository, issue, body)))
        return CommentProjection("2", "author", body, "now", "now")

    def rerequest_review(self, scope, reviewer):
        self.calls.append(("rerequest", (scope, reviewer)))


def test_forge_surface_has_all_scoped_tools() -> None:
    assert [item.name for item in forge.FORGE_TOOLS] == [
        "pr_list", "pr_metadata", "pr_spec", "pr_files", "pr_diff",
        "pr_file_content", "pr_checks", "pr_job_log", "ci_run_jobs", "ci_run",
        "ci_recent_runs", "pr_reviews", "pr_comments", "pr_review_requests",
        "pr_submit_review", "pr_inline_review_comment", "pr_comment",
        "pr_edit_body", "pr_mark_ready", "issue_comment", "pr_rerequest_review",
        "unsupported_operation",
    ]
    assert all(callable(item.func) and callable(item.coroutine) for item in forge.FORGE_TOOLS)


def test_registered_forge_writes_all_publish_provenance() -> None:
    """Inventory writes from the adapter's HTTP verbs, not a maintained tool list."""
    tree = ast.parse(Path(forge.__file__).read_text(encoding="utf-8"))
    adapter = next(node for node in tree.body if isinstance(node, ast.ClassDef)
                   and node.name == "GitHubForgeClient")
    mutations = set()
    for node in adapter.body:
        if not isinstance(node, ast.FunctionDef):
            continue
        for call in ast.walk(node):
            if not (isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute)
                    and call.func.attr == "_request"):
                continue
            # A variable verb must not silently disappear from this inventory.
            assert call.args and isinstance(call.args[0], ast.Constant), node.name
            assert call.args[0].value in {"GET", "POST", "PATCH", "PUT", "DELETE"}, node.name
            if (len(call.args) > 1 and isinstance(call.args[1], ast.Constant)
                    and call.args[1].value == "/graphql"):
                # GraphQL queries use POST without mutating GitHub. Exempt only
                # a literal query operation; mutations remain inventoried writes.
                assert call.args[0].value == "POST", node.name
                body = next(kw.value for kw in call.keywords if kw.arg == "body")
                assert isinstance(body, ast.Dict), node.name
                query = next(value for key, value in zip(body.keys, body.values)
                             if isinstance(key, ast.Constant) and key.value == "query")
                assert isinstance(query, ast.Constant) and isinstance(query.value, str), node.name
                operation = query.value.lstrip()
                if operation.startswith("query("):
                    assert "mutation" not in query.value, node.name
                    continue
                assert operation.startswith("mutation("), node.name
            if call.args[0].value != "GET":
                mutations.add(node.name)
    assert mutations
    registered = {item.name for item in forge.FORGE_TOOLS}
    handlers = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
    covered = set()
    for name in registered & handlers.keys():
        calls = {call.func.attr if isinstance(call.func, ast.Attribute) else call.func.id
                 for call in ast.walk(handlers[name]) if isinstance(call, ast.Call)
                 and isinstance(call.func, (ast.Attribute, ast.Name))}
        writes = calls & mutations
        if writes:
            covered.update(writes)
            expected = "_publish_issue_write_projection" if name == "issue_comment" else "_publish_write_projection"
            assert expected in calls, f"{name} writes via {writes} without attestation"
            # Require a top-level attestation after every write-containing statement
            # and before the return, not merely an unreachable/conditional call.
            statements = handlers[name].body
            attestations = [index for index, statement in enumerate(statements)
                            if isinstance(statement, ast.Expr)
                            and isinstance(statement.value, ast.Call)
                            and isinstance(statement.value.func, ast.Name)
                            and statement.value.func.id == expected]
            write_statements = [index for index, statement in enumerate(statements)
                                if any(isinstance(call, ast.Call)
                                       and isinstance(call.func, ast.Attribute)
                                       and call.func.attr in writes
                                       for call in ast.walk(statement))]
            returns = [index for index, statement in enumerate(statements)
                       if any(isinstance(node, ast.Return) for node in ast.walk(statement))]
            assert len(attestations) == 1, name
            assert max(write_statements) < attestations[0] < min(returns), name
    assert covered == mutations, f"unregistered forge writes: {mutations - covered}"


def test_provider_forge_has_no_core_repository_fallback() -> None:
    tree = ast.parse(Path(forge.__file__).read_text(encoding="utf-8"))
    imports = (
        node.module for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom)
    )
    assert "mimir.repo_tools" not in imports


def test_provider_refuses_accidental_pr_body_shrink(monkeypatch) -> None:
    monkeypatch.setenv("GITHUB_REPOS", "owner/repo")
    client = _Forge()
    original = client.get_pull_request

    def current(scope):
        return replace(original(scope), body="Existing description and Closes #1949" * 4)

    client.get_pull_request = current
    forge.set_forge_client(client)
    try:
        args = ("owner/repo", 17, "replacement")
        with pytest.raises(ToolPolicyRefusal, match="under 50%"):
            forge.pr_edit_body.func(*args, runtime=_runtime())
        assert not any(name == "edit" for name, _ in client.calls)
        assert forge.pr_edit_body.func(*args, allow_shrink=True, runtime=_runtime()) == {
            "status": "body_updated",
        }
        assert any(name == "edit" for name, _ in client.calls)
    finally:
        forge.set_forge_client(None)


def test_provider_pr_metadata_bounds_body_and_preserves_merged_at(monkeypatch) -> None:
    class Session:
        def request(self, *args, **kwargs):
            payload = {
                "number": 17, "merged_at": "2026-10-19T12:00:00Z",
                "body": "é" * 60_000,
            }
            return SimpleNamespace(
                status_code=200, headers={"Content-Type": "application/json"},
                iter_content=lambda **_: (json.dumps(payload).encode("utf-8"),),
                close=lambda: None,
            )

    scope = _runtime().context.repo_pr_action_scope
    monkeypatch.setattr(forge.GitHubForgeClient, "_target", lambda self, _: ("owner/repo", 17))
    result = forge.GitHubForgeClient(token="token", session=Session()).get_pull_request(scope)
    assert result.merged_at == "2026-10-19T12:00:00Z"
    assert len(result.body.encode("utf-8")) <= forge._MAX_BODY_BYTES
    assert result.body and result.body.endswith("é")


def _branch_protection_response(*, classic, nodes=(), end_cursor=None):
    return {"data": {"repository": {"ref": {
        "name": "main", "prefix": "refs/heads/", "target": {"oid": "b" * 40},
        "branchProtectionRule": classic,
        "rules": {"nodes": list(nodes), "pageInfo": {
            "hasNextPage": end_cursor is not None, "endCursor": end_cursor,
        }},
    }}}}


_LOOSE_CLASSIC_RULE = {"requiresStatusChecks": True, "requiresStrictStatusChecks": False}
_STRICT_STATUS_RULE = {
    "type": "REQUIRED_STATUS_CHECKS",
    "parameters": {
        "strictRequiredStatusChecksPolicy": True,
        "requiredStatusChecks": [{"context": "ci"}],
    },
}
_CLASSIC_RULE_PATH = ["repository", "ref", "branchProtectionRule"]


def test_branch_protection_rejects_non_forbidden_classic_error(monkeypatch):
    response = _branch_protection_response(classic=None, nodes=[_STRICT_STATUS_RULE])
    response["errors"] = [{"type": "INTERNAL", "path": _CLASSIC_RULE_PATH}]
    monkeypatch.setattr(forge.GitHubForgeClient, "_request", lambda *a, **kw: response)

    with pytest.raises(forge.ForgeError, match="unavailable branch protection metadata"):
        forge.GitHubForgeClient(token="token").requires_up_to_date_branch(
            "owner/repo", "main", expected_tip="b" * 40,
        )


def test_branch_protection_rejects_forbidden_error_with_visible_classic_rule(monkeypatch):
    strict_classic = {**_LOOSE_CLASSIC_RULE, "requiresStrictStatusChecks": True}
    response = _branch_protection_response(classic=strict_classic)
    response["errors"] = [{"type": "FORBIDDEN", "path": _CLASSIC_RULE_PATH}]
    monkeypatch.setattr(forge.GitHubForgeClient, "_request", lambda *a, **kw: response)

    with pytest.raises(forge.ForgeError, match="unavailable branch protection metadata"):
        forge.GitHubForgeClient(token="token").requires_up_to_date_branch(
            "owner/repo", "main", expected_tip="b" * 40,
        )


def test_branch_protection_finds_strict_ruleset_on_second_page(monkeypatch):
    pages = {
        None: _branch_protection_response(
            classic=_LOOSE_CLASSIC_RULE, nodes=[{"type": "DELETION"}], end_cursor="page-1",
        ),
        "page-1": _branch_protection_response(classic=_LOOSE_CLASSIC_RULE, nodes=[_STRICT_STATUS_RULE]),
    }
    cursors = []

    def request(self, method, endpoint, *, body):
        assert (method, endpoint) == ("POST", "/graphql")
        assert "rules(first: 100, after: $after)" in body["query"]
        after = body["variables"]["after"]
        cursors.append(after)
        return pages[after]

    monkeypatch.setattr(forge.GitHubForgeClient, "_request", request)
    assert forge.GitHubForgeClient(token="token").requires_up_to_date_branch(
        "owner/repo", "main", expected_tip="b" * 40,
    ) is True
    assert cursors == [None, "page-1"]


def test_non_pr_number_refusal_names_issue_remedy() -> None:
    class Session:
        def request(self, *args, **kwargs):
            return SimpleNamespace(
                status_code=404, iter_content=lambda **_: (b'{"message":"Not Found"}',),
                close=lambda: None,
            )

    client = forge.GitHubForgeClient(token="token", session=Session())
    with pytest.raises(forge.ForgeError) as error:
        client._request("GET", "/repos/owner/repo/pulls/358")
    assert "issue, not a PR" in str(error.value)
    assert "issues aren't handled on service turns yet" in str(error.value)


@pytest.mark.parametrize("url", [
    "https://github.com/other/trellis/actions/runs/40411654556/job/1",
    "https://github.com/SquashMerge/other/actions/runs/40411654556/job/1",
    "https://github.com.evil/SquashMerge/trellis/actions/runs/1",
    "https://api.github.com/SquashMerge/trellis/actions/runs/1",
    "http://github.com/SquashMerge/trellis/actions/runs/1",
    " HTTPS://github.com/SquashMerge/trellis/actions/runs/1",
    "https://x@github.com/SquashMerge/trellis/actions/runs/1",
    "https://github.com/SquashMerge/trellis/../other/actions/runs/1",
    "https://github.com/SquashMerge/trellis/%2e%2e/other/actions/runs/1",
    "https://github.com/SquashMerge/trellis/%252e%252e/other/actions/runs/1",
    "https://github.com/SquashMerge/trellis/%2e%2e%2fother/actions/runs/1",
    "https://github.com/SquashMerge/trellis.evil/actions/runs/1",
])
def test_check_url_outside_exact_repo_is_unsafe(url) -> None:
    scope = replace(_runtime().context.repo_pr_action_scope,
                    canonical_repo="squashmerge/trellis")
    check = CheckProjection("test (ubuntu-latest)", "completed", "success", None, None, url)
    assert forge._safe_check_projection(check, scope, 0)["details_url"] is None


def test_check_url_preserves_path_case_and_allows_repo_case() -> None:
    scope = replace(_runtime().context.repo_pr_action_scope,
                    canonical_repo="squashmerge/trellis")
    url = "https://github.com/SquashMerge/trellis/actions/runs/40411654556/job/123"
    check = CheckProjection("test (macos-latest)", "completed", "success", None, None, url)
    assert forge._safe_check_projection(check, scope, 0)["details_url"] == url
    assert check.details_url == url


def test_github_origin_repo_comparison_ignores_slug_case() -> None:
    scope = replace(_runtime().context.repo_pr_action_scope,
                    canonical_repo="squashmerge/trellis",
                    canonical_origin="https://github.com/SquashMerge/trellis.git")
    assert forge._github_origin_matches(scope)
    assert not forge._github_origin_matches(replace(
        scope, canonical_origin="https://github.com/SquashMerge/other.git",
    ))


@pytest.mark.parametrize("url", [
    "https://github.com/other/repo/actions/runs/1",
    "https://github.com.evil/owner/repo/actions/runs/1",
    "https://api.github.com/owner/repo/actions/runs/1",
    "http://github.com/owner/repo/actions/runs/1",
    "https://x@github.com/owner/repo/actions/runs/1",
    "https://github.com/owner/repo/../other/actions/runs/1",
    "https://github.com/owner/repo/%2e%2e/other/actions/runs/1",
])
def test_pr_checks_unsafe_url_is_withheld_without_downgrading_attestation(url, monkeypatch) -> None:
    import mimir.event_logger as event_logger

    events = []
    monkeypatch.setattr(event_logger, "log_event_sync", lambda *a, **kw: events.append((a, kw)))
    runtime = _runtime()
    client = _Forge()
    client.author_is_trusted = lambda *_: True
    client.list_checks = lambda _: (
        CheckProjection("test", "completed", "success", None, None, url),
    )
    forge.set_forge_client(client)
    try:
        token = access_control.begin_protected_result_capture()
        try:
            result = forge.pr_checks.func("owner/repo", 17, runtime=runtime)
        finally:
            provenance = access_control.end_protected_result_capture(token)
    finally:
        forge.set_forge_client(None)
    assert result[0]["details_url"] is None
    assert url not in str(result)
    assert [source.integrity for source in provenance.sources] == ["trusted"]
    assert events == [(("pr_checks_field_withheld",), {"field": "details_url", "check_index": 0})]


@pytest.mark.parametrize("name", [
    "candidate\nunsafe", "candidate:unsafe", "candidate`unsafe", "candidate<unsafe",
    "a" * 129,
])
def test_pr_checks_withholds_invalid_name_without_taint(name, monkeypatch) -> None:
    import mimir.event_logger as event_logger

    events = []
    monkeypatch.setattr(event_logger, "log_event_sync", lambda *a, **kw: events.append((a, kw)))
    runtime = _runtime()
    client = _Forge()
    client.author_is_trusted = lambda *_: True
    client.list_checks = lambda _: (
        CheckProjection("valid", "completed", "success", None, None),
        CheckProjection(name, "completed", "unexpected conclusion", None, None),
    )
    forge.set_forge_client(client)
    try:
        token = access_control.begin_protected_result_capture()
        try:
            result = forge.pr_checks.func("owner/repo", 17, runtime=runtime)
        finally:
            provenance = access_control.end_protected_result_capture(token)
        # The following write can still proceed after ingesting the checks.
        assert forge.pr_submit_review.func(
            "owner/repo", 17, ReviewVerdict.COMMENT, "reviewed", runtime=runtime,
        )["body"] == "reviewed"
    finally:
        forge.set_forge_client(None)
    assert result[0]["name"] == "valid"
    assert result[1]["name"] == "<withheld-check-name>"
    assert result[1]["conclusion"] == "unknown"
    assert name not in str(result)
    assert "unexpected conclusion" not in str(result)
    assert [source.integrity for source in provenance.sources] == ["trusted"]
    assert events == [
        (("pr_checks_field_withheld",), {"field": "name", "check_index": 1}),
        (("pr_checks_field_withheld",), {"field": "conclusion", "check_index": 1}),
    ]


def test_pr_checks_unknown_status_is_withheld(monkeypatch) -> None:
    import mimir.event_logger as event_logger

    events = []
    monkeypatch.setattr(event_logger, "log_event_sync", lambda *a, **kw: events.append((a, kw)))
    client = _Forge()
    client.author_is_trusted = lambda *_: True
    client.list_checks = lambda _: (CheckProjection("valid", "invalid status", None, None, None),)
    forge.set_forge_client(client)
    try:
        token = access_control.begin_protected_result_capture()
        try:
            result = forge.pr_checks.func("owner/repo", 17, runtime=_runtime())
        finally:
            provenance = access_control.end_protected_result_capture(token)
    finally:
        forge.set_forge_client(None)
    assert result[0]["status"] == "unknown"
    assert "invalid status" not in str(result)
    assert [source.integrity for source in provenance.sources] == ["trusted"]
    assert events == [(("pr_checks_field_withheld",), {"field": "status", "check_index": 0})]


@pytest.mark.parametrize("method,warning", [
    ("GET", False), ("POST", True), ("PATCH", True),
])
def test_provider_transport_warning_distinguishes_ambiguous_writes(method, warning) -> None:
    class FailingSession:
        def request(self, *args, **kwargs):
            raise requests.ConnectionError("private transport detail")

    client = forge.GitHubForgeClient(token="token", session=FailingSession())
    with pytest.raises(forge.ForgeError) as error:
        client._request(method, "/repos/owner/repo/pulls/17")
    assert ("write may have been applied" in str(error.value)) is warning
    assert "private transport detail" not in str(error.value)


@pytest.mark.parametrize("full", [b"complete scrubbed CI evidence\n", None])
def test_pr_job_log_returns_optional_retained_path(monkeypatch, tmp_path, full):
    from mimir import ci_job_logs

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    client = _Forge()
    monkeypatch.setattr(client, "get_job_log", lambda *a: forge.CIJobLog("same excerpt", full))
    runtime = _runtime()
    forge.set_forge_client(client)
    try:
        result = forge.pr_job_log.func("owner/repo", 17, 12, runtime=runtime)
        assert result["excerpt"] == "same excerpt"
        if full is None:
            assert "log_path" not in result
        else:
            assert result["log_path"].startswith("/state/ci-job-logs/")
            physical = tmp_path / result["log_path"].lstrip("/")
            assert physical.read_bytes() == full
            assert physical in ci_job_logs._receipts
    finally:
        forge.set_forge_client(None)


@pytest.mark.parametrize("boundary", ["untrusted", "head_move", "write_failure", "superseded"])
def test_pr_job_log_retention_fails_closed(monkeypatch, tmp_path, boundary):
    from mimir import ci_job_logs

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    client = _Forge()
    fetched = []
    monkeypatch.setattr(client, "get_job_log", lambda *a: fetched.append(a) or
                        forge.CIJobLog("excerpt survives", b"full evidence"))
    if boundary == "untrusted":
        client.contributor_trusted = False
    elif boundary == "head_move":
        original = client.get_pull_request_identity
        calls = []
        def identity(*args):
            calls.append(args)
            result = original(*args)
            return replace(result, head_sha="b" * 40) if len(calls) > 1 else result
        monkeypatch.setattr(client, "get_pull_request_identity", identity)
    elif boundary == "write_failure":
        def failed(*a, **kw):
            raise OSError("private state-write failure")
        monkeypatch.setattr(ci_job_logs, "_directory", failed)
    else:
        from mimir_cultivate import repository

        monkeypatch.setattr(repository, "was_superseded_by_own_push", lambda *a: True)
    forge.set_forge_client(client)
    try:
        if boundary in {"write_failure", "superseded"}:
            assert forge.pr_job_log.func("owner/repo", 17, 12, runtime=_runtime()) == {
                "excerpt": "excerpt survives",
            }
        else:
            with pytest.raises(ToolPolicyRefusal):
                forge.pr_job_log.func("owner/repo", 17, 12, runtime=_runtime())
        assert bool(fetched) == (boundary != "untrusted")
        assert not (tmp_path / ci_job_logs.LOG_ROOT).exists()
    finally:
        forge.set_forge_client(None)


def test_pr_job_log_superseded_publication_mutation_fails(monkeypatch, tmp_path):
    import inspect

    source = inspect.getsource(forge.pr_job_log.func)
    before = (
        "was_superseded_by_own_push(\n"
        "            scope.canonical_repo, scope.pr_number, scope.observed_head_sha,\n"
        "        )"
    )
    assert before in source
    namespace = dict(vars(forge))
    exec(source.replace(before, "False"), namespace)
    monkeypatch.setattr(forge, "pr_job_log", namespace["pr_job_log"])
    with pytest.raises(AssertionError):
        test_pr_job_log_retention_fails_closed(monkeypatch, tmp_path, "superseded")


@pytest.mark.parametrize("name,arguments,operation,expected", [
    ("pr_list", {"repository": "owner/repo"}, "list", "withheld"),
    ("pr_metadata", {"pull_request": 17}, "metadata", "Title"),
    ("pr_spec", {"pull_request": 17}, None, "no_bound_spec"),
    ("pr_files", {"pull_request": 17}, "files", "src/app.py"),
    ("pr_diff", {"pull_request": 17}, "diff", "diff --git"),
    ("pr_file_content", {"pull_request": 17, "path": "src/app.py"}, "file_content", "file at scoped head"),
    ("pr_checks", {"pull_request": 17}, "checks", "success"),
    ("pr_job_log", {"pull_request": 17, "job_id": 12}, "job_log", "redacted excerpt"),
    ("ci_run_jobs", {"run_id": 42}, "jobs", "test"),
    ("ci_run", {"run_id": 42}, "run", "CI"),
    ("ci_recent_runs", {"branch": "main", "workflow_id": 7}, "runs", "42"),
    ("pr_reviews", {"pull_request": 17}, "reviews", "withheld"),
    ("pr_comments", {"pull_request": 17}, "comments", "withheld"),
    ("pr_review_requests", {"pull_request": 17}, "requests", "reviewer"),
    ("pr_submit_review", {"pull_request": 17, "verdict": ReviewVerdict.COMMENT, "body": "posted"}, "review", "posted"),
    ("pr_inline_review_comment", {"pull_request": 17, "path": "src/app.py", "line": 2, "body": "posted"}, "inline", "posted"),
    ("pr_comment", {"pull_request": 17, "body": "posted"}, "comment", "posted"),
    ("pr_edit_body", {"pull_request": 17, "body": "posted"}, "edit", "body_updated"),
    ("issue_comment", {"issue": 23, "body": "posted"}, "issue_comment", "posted"),
    ("pr_rerequest_review", {"pull_request": 17, "reviewer": "reviewer"}, "rerequest", "review_rerequested"),
    ("unsupported_operation", {"pull_request": 17, "description": "unavailable"}, None, "MIMIR_HOME"),
])
def test_every_plugin_forge_tool_executes_scoped_behavior(
    monkeypatch, name, arguments, operation, expected,
) -> None:
    monkeypatch.setenv("GITHUB_REPOS", "owner/repo")
    monkeypatch.delenv("MIMIR_HOME", raising=False)
    client = _Forge()
    runtime = _runtime()
    forge.set_forge_client(client)
    tool = next(item for item in forge.FORGE_TOOLS if item.name == name)
    inputs = {"repository": "owner/repo", **arguments, "runtime": runtime}
    try:
        token = access_control.begin_protected_result_capture()
        try:
            if name == "unsupported_operation":
                with pytest.raises(ToolPolicyRefusal, match=expected):
                    tool.func(**inputs)
            else:
                result = tool.func(**inputs)
                assert expected in str(result)
        finally:
            provenance = access_control.end_protected_result_capture(token)
        if name in {"pr_metadata", "pr_files", "pr_diff", "pr_file_content", "pr_job_log",
                    "pr_checks", "pr_review_requests"}:
            # PR reads are fetched only after the identity verdict trusts them.
            assert provenance.sources[0].resource_id == "owner/repo#pull/17@" + "a" * 40
            assert provenance.sources[0].integrity == "trusted"
        if name in {"pr_comment", "pr_edit_body", "pr_inline_review_comment",
                    "pr_submit_review", "pr_rerequest_review"}:
            # Our own write echo is trusted whoever wrote the PR (#2119).
            assert provenance.sources[0].resource_id == "owner/repo#pull/17@" + "a" * 40
            assert provenance.sources[0].integrity == "trusted"
        if name == "issue_comment":
            assert provenance.sources[0].resource_id == "owner/repo#issue/23"
            assert provenance.sources[0].integrity == "trusted"
        if operation is not None:
            assert operation in [call[0] for call in client.calls]
        if "pull_request" in arguments and name not in {"pr_spec", "unsupported_operation"}:
            assert any(
                call[1] is runtime.context.repo_pr_action_scope
                or isinstance(call[1], tuple) and runtime.context.repo_pr_action_scope in call[1]
                for call in client.calls if call[0] == operation
            )
        before = list(client.calls)
        if "pull_request" in arguments:
            with pytest.raises(ToolPolicyRefusal, match="outside this turn's scope"):
                tool.func(**{**inputs, "pull_request": 18})
        elif name == "issue_comment":
            with pytest.raises(ToolPolicyRefusal, match="positive integer"):
                tool.func(**{**inputs, "issue": 0})
        elif name == "pr_list":
            with pytest.raises(ToolPolicyRefusal, match="not configured"):
                tool.func(**{**inputs, "repository": "other/repo"})
        else:
            with pytest.raises(ToolPolicyRefusal, match="outside this turn's poller scope"):
                tool.func(**{**inputs, "run_id": 43} if name != "ci_recent_runs" else
                          {**inputs, "branch": "other"})
        assert client.calls == before
    finally:
        forge.set_forge_client(None)


@pytest.mark.asyncio
async def test_plugin_call_site_preserves_scope_head_and_untrusted_taint() -> None:
    client = _Forge()
    client.contributor_trusted = False
    forge.set_forge_client(client)
    runtime = _runtime()
    metadata = next(tool for tool in forge.FORGE_TOOLS if tool.name == "pr_metadata")
    comment = next(tool for tool in forge.FORGE_TOOLS if tool.name == "pr_comment")
    token = access_control.begin_protected_result_capture()
    try:
        # Fail closed is not fetching: the untrusted PR's text is never read.
        with pytest.raises(ToolPolicyRefusal, match="not trusted; no content was fetched"):
            await metadata.coroutine("owner/repo", 17, runtime=runtime)
    finally:
        provenance = access_control.end_protected_result_capture(token)
    assert client.calls == [
        ("identity", ("owner/repo", 17)),
        ("head_identity", "a" * 40),
        ("attest", ("owner/repo", "contributor")),
    ]
    assert provenance is None or not provenance.sources
    assert not runtime.context.ifc_state.has_untrusted_active_ingest()
    try:
        assert comment.func("owner/repo", 17, "posted", runtime=runtime)["body"] == "posted"
        with pytest.raises(ToolPolicyRefusal, match="not configured"):
            comment.func("other/repo", 18, "no", runtime=runtime)
        assert [call for call in client.calls if call[0] == "comment"] == [
            ("comment", (runtime.context.repo_pr_action_scope, "posted")),
        ]
    finally:
        forge.set_forge_client(None)


def test_disabled_provider_is_not_imported_by_host() -> None:
    program = (
        "import json, sys; from mimir.plugins.manager import load_plugins; "
        "manager = load_plugins(enable=sys.argv[1]); "
        "print(json.dumps([p.candidate.name for p in manager.plugins])); "
        "print('mimir_cultivate' in sys.modules)"
    )
    for selection, names, imported in (("", [], False), ("cultivate", ["cultivate"], True)):
        env = dict(os.environ, MIMIR_PLUGINS=selection)
        result = subprocess.run(
            [sys.executable, "-c", program, selection], env=env,
            capture_output=True, text=True, check=True,
        )
        actual_names, actual_imported = result.stdout.strip().splitlines()
        assert json.loads(actual_names) == names
        assert (actual_imported == "True") is imported


def test_forge_provider_loads_without_retired_forge_sources() -> None:
    program = """
import importlib.abc
import os
import sys
os.environ.pop('MIMIR_HOME', None)
os.environ['GITHUB_REPOS'] = 'owner/repo'

class RetiredSources(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'mimir.forge' or fullname.startswith('mimir.forge.') or fullname == 'mimir.tools.forge':
            raise ImportError(f'retired source imported: {fullname}')

sys.meta_path.insert(0, RetiredSources())
from mimir_cultivate import forge
assert len(forge.FORGE_TOOLS) == 22
assert forge.pr_mark_ready in forge.FORGE_TOOLS
assert forge._issue_bound_to_pr is not None
class Client:
    def list_pull_requests(self, repository, **filters):
        assert repository == 'owner/repo'
        return ()
forge.set_forge_client(Client())
assert forge.pr_list.func('owner/repo') == []
"""
    result = subprocess.run(
        [sys.executable, "-c", program], env=os.environ.copy(), capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stderr


def test_github_identity_binding_and_degraded_latch(monkeypatch) -> None:
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", "reviewer")
    monkeypatch.setattr(forge, "_github_identity_degraded", False)
    monkeypatch.setattr(forge, "_github_identity_degraded_error", None)
    monkeypatch.setattr(forge, "_github_identity_degraded_callback", None)
    monkeypatch.setattr(forge, "_default_client", None)
    verified = []

    class IdentityClient:
        def verify_identity(self, login):
            verified.append(login)

    monkeypatch.setattr(forge, "GitHubForgeClient", IdentityClient)
    assert forge.initialize_github_forge_identity()
    assert verified == ["reviewer"]
    assert isinstance(forge._client_for_repository("owner/repo"), IdentityClient)
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", "")
    failures = []
    forge.set_github_identity_degraded_callback(failures.append)
    assert not forge.initialize_github_forge_identity()
    assert forge.github_identity_is_degraded()
    assert isinstance(failures[0], forge.GitHubIdentityVerificationError)
    with pytest.raises(ToolPolicyRefusal, match="disabled"):
        forge.confirm_github_tool_identity("reviewer")


def test_armed_spec_is_bound_to_server_evidence_and_scoped_head(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setenv("GITHUB_REPOS", "owner/repo")
    evidence = tmp_path / "state" / "worklink" / "evidence"
    evidence.mkdir(parents=True)
    (evidence / "1949-run.json").write_text(json.dumps({
        "pr_url": "https://github.com/owner/repo/pull/17",
    }), encoding="utf-8")
    payload = {
        "id": 1949, "title": "Build safely", "status": "open",
        "labels": ["worklink:armed"], "description": "Authoritative spec",
    }

    def show_issue(args, *, cwd, stdout, **kwargs):
        assert args[1:] == ["issue", "show", "1949", "--json"]
        assert cwd == str(tmp_path)
        stdout.write(json.dumps(payload).encode())
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(forge.subprocess, "run", show_issue)
    runtime = _runtime()
    tool = forge.pr_spec
    token = access_control.begin_protected_result_capture()
    try:
        assert tool.func("owner/repo", 17, runtime=runtime) == payload
    finally:
        provenance = access_control.end_protected_result_capture(token)
    assert provenance.sources[0].resource_id == "owner/repo#pull/17@" + "a" * 40
    with pytest.raises(ToolPolicyRefusal, match="outside this turn's scope"):
        tool.func("owner/repo", 18, runtime=runtime)
    (evidence / "1949-run.json").write_text(json.dumps({
        "pr_url": "https://github.com/other/repo/pull/17",
    }), encoding="utf-8")
    assert tool.func("owner/repo", 17, runtime=runtime) == {"error": "no_bound_spec"}


def test_unsupported_operation_escalates_once_and_persists(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setenv("GITHUB_REPOS", "owner/repo")
    events = []
    import mimir.event_logger as event_logger

    monkeypatch.setattr(event_logger, "log_durable_event_sync", lambda *a, **kw: events.append((a, kw)))
    runtime = _runtime()
    arguments = {
        "repository": "owner/repo", "pull_request": 17,
        "description": "Need a new operation", "attempted_operations": ["Checked review"],
        "runtime": runtime,
    }
    result = forge.unsupported_operation.func(**arguments)
    assert result["status"] == "unsupported_operation"
    assert result["escalated"] is True
    assert set(result) == {"status", "escalated", "repository", "pull_request"}
    operation = forge._operation_key("Need a new operation")
    assert events == [(('unsupported_operation',), {
        "repository": "owner/repo", "pull_request": 17,
        "operation": operation, "description": "Need a new operation",
        "attempted_operations": ["Checked review"],
        "scope_id": runtime.context.repo_pr_action_scope.scope_id,
        "operator_visible": True,
    })]
    persisted = tmp_path / "state" / "unsupported_operations.json"
    assert json.loads(persisted.read_text(encoding="utf-8")) == {
        "owner/repo#17": (
            runtime.context.repo_pr_action_scope.observed_head_sha + ":" + operation
        ),
    }
    assert forge.unsupported_operation.func(**arguments)["escalated"] is False
    assert len(events) == 1
    with pytest.raises(ToolPolicyRefusal, match="outside this turn's scope"):
        forge.unsupported_operation.func(**{**arguments, "pull_request": 18})
    assert len(events) == 1


def test_pr_spec_strips_external_record(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setenv("GITHUB_REPOS", "owner/repo")
    evidence = tmp_path / "state" / "worklink" / "evidence"
    evidence.mkdir(parents=True)
    (evidence / "1949-run.json").write_text(json.dumps({
        "pr_url": "https://github.com/owner/repo/pull/17",
    }), encoding="utf-8")
    plain = "Goal: x\n\nAcceptance criteria:\n- [ ] y"

    def spec(description: str):
        payload = {
            "id": 1949, "title": "Build safely", "status": "open",
            "labels": ["worklink:armed"], "description": description,
        }

        def show_issue(args, *, cwd, stdout, **kwargs):
            stdout.write(json.dumps(payload).encode())
            return SimpleNamespace(returncode=0)

        monkeypatch.setattr(forge.subprocess, "run", show_issue)
        return forge.pr_spec.func("owner/repo", 17, runtime=_runtime())

    record = "External: linear:ENG-1 https://linear.app/a/issue/ENG-1"
    stripped = spec(f"{plain}\n\n{record}")
    assert "External:" not in stripped["description"]
    assert stripped == {
        "id": 1949, "title": "Build safely", "status": "open",
        "labels": ["worklink:armed"], "description": plain,
    }
    assert spec(plain)["description"] == plain


class _StarvedReview:
    prefix = "/repos/owner/repo"
    head = "a" * 40
    qualifier = "d" * 40
    platforms = ["checks (ubuntu-latest)", "tests (ubuntu-latest)", "checks (macos-latest)"]
    user = {"login": "supervisor", "id": 7}

    def __init__(self, home, *, head=None):
        self.home = home
        self.head = head or self.head
        self.live_head = self.head
        self.live_pr = {"number": 17, "state": "open", "user": {"login": "author"}}
        self.checks = [
            {"head_sha": self.head, "name": name, "status": "completed", "conclusion": "success",
             "app": {"slug": "github-actions"}}
            for name in self.platforms
        ]
        self.jobs = {}
        for job_id, name in [(42, "browser (macos-latest)"), (43, "tests (macos-latest)")]:
            self.checks.append({
                "head_sha": self.head, "name": name, "status": "queued", "conclusion": None,
                "id": job_id, "details_url": f"https://github.com/owner/repo/actions/runs/81/job/{job_id}",
            })
            self.jobs[job_id] = {
                "id": job_id, "run_id": 81, "head_sha": self.head, "status": "queued", "conclusion": None,
                "check_run_url": f"https://api.github.com{self.prefix}/check-runs/{job_id}",
                "created_at": self.queued_at(100), "steps": [], "runner_id": 0, "runner_name": "",
            }
        self.pending = self.checks[-1]
        self.job = self.jobs[43]
        self.older_checks = []
        self.statuses = {"sha": self.head, "statuses": [], "total_count": 0}
        self.comment = {"id": 123, "user": dict(self.user), "author_association": "OWNER"}
        self.permission = {"permission": "admin", "user": dict(self.user)}
        self.compare = {"status": "ahead", "merge_base_commit": {"sha": self.head}}
        self.comments = [self.comment]
        self.trusted = True
        self.attest_to(self.qualifier)
        self.on_compare = lambda: None
        self.calls = []
        self.posts = []

    @staticmethod
    def queued_at(minutes):
        return (datetime.now(timezone.utc) - timedelta(minutes=minutes)).isoformat()

    def attest_to(self, qualifier):
        self.qualifier = qualifier
        self.comment["body"] = (
            "**Supervisor local-verify attestation**\n\n"
            f"- **Qualifier:** `{qualifier}`\n"
            "- **Local verify:** `./tools/verify` passed (CARGO_INCREMENTAL=0, medium lease)."
        )

    def configure(self, *, opted_in="owner/repo", min_minutes=90, required=None, checkout=None):
        entries = [
            {"slug": f"owner/{name}", "root": str(self.home / name), "mode": "rw",
             "origin": f"https://github.com/owner/{name}.git", "base_branch": "main"}
            for name in ("repo", "other")
        ]
        for entry in entries:
            if entry["slug"] == "owner/repo" and checkout is not None:
                entry["root"] = str(checkout)
            if entry["slug"] == opted_in:
                entry["review"] = {"starved_ci_exception": {
                    "min_queued_minutes": min_minutes,
                    "required_passing_checks": self.platforms if required is None else required,
                }}
        (self.home / "repositories.yaml").write_text(json.dumps({"repositories": entries}))

    def collaborator(self, path, token, **kwargs):
        login = self.comment["user"]["login"]
        assert token == "test"
        assert path in {f"repos/owner/repo/collaborators/{login}", f"orgs/owner/memberships/{login}"}
        return (204, None) if self.trusted else (404, None)

    def request(self, method, path, **kwargs):
        self.calls.append((method, path))
        if (method, path) == ("POST", f"{self.prefix}/pulls/17/reviews"):
            self.posts.append(kwargs["body"])
            verdict = {"APPROVE": "APPROVED", "COMMENT": "COMMENTED"}[kwargs["body"]["event"]]
            return {"id": 1, "user": {"login": "reviewer"}, "state": verdict, **kwargs["body"]}
        assert method == "GET"
        if path == f"{self.prefix}/pulls/17":
            return {**self.live_pr, "head": {**self.live_pr.get("head", {}), "sha": self.live_head}}
        if path == f"{self.prefix}/commits/{self.head}":
            return {"sha": self.head, "commit": {"verification": {"verified": False}}}
        if path == f"{self.prefix}/commits/{self.head}/check-runs?per_page=100":
            return {"check_runs": self.checks, "total_count": len(self.checks)}
        if path == f"{self.prefix}/commits/{self.head}/check-runs?per_page=100&filter=all":
            checks = self.checks + self.older_checks
            return {"check_runs": checks, "total_count": len(checks)}
        if path == f"{self.prefix}/commits/{self.head}/status":
            return self.statuses
        for job_id, job in self.jobs.items():
            if path == f"{self.prefix}/actions/jobs/{job_id}":
                return job
        if path == f"{self.prefix}/issues/17/comments?per_page=50&page=1":
            return self.comments
        if path == f"{self.prefix}/collaborators/{self.comment['user']['login']}/permission":
            return self.permission
        if path == f"{self.prefix}/compare/{self.head}...{self.qualifier}?per_page=1&page=2":
            self.on_compare()
            return self.compare
        pytest.fail(f"unexpected request: {method} {path}")

    def approve(self):
        return self.client.submit_review(_runtime().context.repo_pr_action_scope, ReviewVerdict.APPROVE, "reviewed")

    def assert_refused(self, reason):
        with pytest.raises(forge._ContentFreeForgeError, match=reason) as error:
            self.approve()
        assert "next ordinary review event retries" in str(error.value)
        assert "secret upstream data" not in str(error.value)
        assert not self.posts


@pytest.fixture
def starved_review(tmp_path, monkeypatch):
    from mimir import pollers

    state = _StarvedReview(tmp_path)
    state.configure()
    state.client = forge.GitHubForgeClient(token="test")
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setattr(state.client, "_confirm_effect_identity", lambda scope: None)
    monkeypatch.setattr(state.client, "_request", state.request)
    monkeypatch.setattr(pollers, "_github_api_attestation", state.collaborator)
    return state


@pytest.mark.parametrize("same_commit", [False, True])
def test_pr_submit_review_records_the_starved_exception(monkeypatch, starved_review, same_commit):
    state = starved_review
    if same_commit:
        state.attest_to(state.head)
        state.compare["status"] = "identical"
    monkeypatch.setattr(forge, "_client", lambda scope: state.client)
    result = forge.pr_submit_review.func("owner/repo", 17, ReviewVerdict.APPROVE, "reviewed", runtime=_runtime())
    body = f"reviewed\n\nci-exception: starved-attested qualifier={state.qualifier} attestation=123"
    assert result["body"] == body
    assert state.posts == [{"commit_id": state.head, "event": "APPROVE", "body": body}]
    assert ("GET", f"{state.prefix}/compare/{state.head}...{state.qualifier}?per_page=1&page=2") in state.calls
    assert state.calls[-2:] == [
        ("GET", f"{state.prefix}/pulls/17"), ("POST", f"{state.prefix}/pulls/17/reviews"),
    ]


@pytest.mark.asyncio
@pytest.mark.usefixtures("stub_opencode")
@pytest.mark.parametrize(("refusal", "reason"), [
    (None, None),
    ("missing attestation", "CI exception requires a passing local verify attestation"),
    ("queue too young", "CI job has not been queued for the required time"),
], ids=["approved", "missing-attestation", "too-young"])
async def test_starved_ci_review_turn_submits_approval_or_comments_refusal(tmp_path, monkeypatch, refusal, reason):
    from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
    from langchain_core.messages import AIMessage, ToolMessage
    from pydantic import Field

    from mimir import pollers
    from mimir.models import AgentEvent, SourceLabel
    from mimir.plugins.core import policy_scope
    from mimir.plugins.manager import load_plugins
    from tests.test_agent import _FakeSessionManager
    from tests.test_agent_system_prompt_refresh import _make_agent
    from tests.test_pr_checkout_lease import _git, _repo_and_scope

    for key, value in {
        "MIMIR_PLUGINS": "cultivate", "MIMIR_MODEL_SPEC": "openai:test",
        "MIMIR_ACCESS_CONTROL_ENFORCED": "1", "MIMIR_GITHUB_SELF_LOGIN": "reviewer",
        "GITHUB_REPOS": "owner/repo", "MIMIR_PR_CHECKOUT_LEASE_ROOT": str(tmp_path / "leases"),
    }.items():
        monkeypatch.setenv(key, value)
    (tmp_path / "leases").mkdir()
    monkeypatch.setattr(forge, "_github_identity_degraded", False)
    monkeypatch.setattr(forge, "_github_identity_degraded_error", None)
    repo, template = _repo_and_scope(tmp_path)
    _git(repo, "push", "-q", "origin", "HEAD:refs/pull/17/head")
    monkeypatch.setattr(access_control, "_canonical_repo_binding_resolution", lambda _:
        access_control.RepoBindingResolution((str(repo.resolve()), template.canonical_origin),
                                             (str(repo.resolve()),), 1))
    monkeypatch.setattr(forge, "_github_origin_matches", lambda _: True)
    monkeypatch.setattr(access_control, "_github_repo_from_remote", lambda _: "owner/repo")

    selected = load_plugins(enable="cultivate")
    agent = _make_agent(tmp_path, monkeypatch)
    agent._config = replace(agent._config, plugin_manager=selected)
    agent._session_manager = _FakeSessionManager()
    state = _StarvedReview(agent._config.home, head=template.observed_head_sha)
    state.configure(checkout=repo)
    state.live_pr.update(
        head={"repo": {"full_name": "owner/repo"}, "ref": template.head_ref},
        base={"repo": {"full_name": "owner/repo"}, "ref": template.base_ref, "sha": template.observed_base_sha},
    )
    if refusal == "missing attestation":
        state.comments.clear()
    elif refusal == "queue too young":
        state.job["created_at"] = state.queued_at(5)
    client = forge.GitHubForgeClient(token="test")
    monkeypatch.setattr(client, "_request", state.request)
    monkeypatch.setattr(client, "_confirm_effect_identity", lambda _: None)
    monkeypatch.setattr(forge, "_client_for_repository", lambda _: client)
    monkeypatch.setattr(pollers, "_github_api_attestation", lambda endpoint, token, **kwargs:
        (204, None) if endpoint == "repos/owner/repo/collaborators/author"
        else state.collaborator(endpoint, token, **kwargs))

    args = {"repository": "owner/repo", "pull_request": 17}
    marker = "ci-pending:0123456789abcdef"

    def call(verdict, body):
        return AIMessage(content="", tool_calls=[{
            "name": "pr_submit_review", "args": {**args, "verdict": verdict, "body": body},
            "id": verdict, "type": "tool_call",
        }])

    class ReviewModel(GenericFakeChatModel):
        requests: list = Field(default_factory=list)

        def bind_tools(self, tools, **kwargs):
            return self

        def _generate(self, messages, *args, **kwargs):
            self.requests.append(messages)
            return super()._generate(messages, *args, **kwargs)

    def responses():
        assert "all unfinished checks on the exact reviewed head are queued, submit `APPROVE`" in str(model.requests[0])
        yield call("approve", "Source review found no blockers.")
        result = next(m for m in model.requests[-1] if isinstance(m, ToolMessage) and m.tool_call_id == "approve")
        if reason:
            assert result.status == "error" and reason in result.content
            yield call("comment", f"Source review found no blockers. Approval deferred:\n\n{reason}\n{marker}")
        else:
            assert result.status != "error" and "ci-exception: starved-attested" in result.content
        yield AIMessage(content="Review delivered")

    model = ReviewModel(messages=responses(), disable_streaming=True)
    agent._agent_model = model
    authority = access_control.build_trigger_service_principal(
        canonical="poller:github-activity", trigger="poller", profile="github",
        tier=access_control.CapabilityTier.CODE_EXECUTION, capabilities=("repo_checkout", "pr_submit_review"),
        creation_path="test", policy=selected.policy, poller_owner="cultivate",
    )
    item = {
        "event_type": "pr_ci_starved_retry" if refusal is None else "pr_opened",
        "repo": "owner/repo", "number": 17, "author": "author", "pr_author_is_trusted": True,
        "head_repo": "owner/repo", "head_remote": "origin", "head_ref": template.head_ref,
        "head_sha": state.head, "base_ref": template.base_ref, "base_sha": template.observed_base_sha,
    }
    with policy_scope(selected.policy):
        record = await agent.run_turn(AgentEvent(
            trigger="poller", channel_id=authority.canonical, source="poller",
            service_principal=authority.canonical, service_authority=authority,
            content=f"Review PR 17. If CI alone blocks approval, use {marker}.",
            extra={"poller_name": "github-activity", "items": [item]},
            ifc_labels=InformationFlowLabels().with_source(SourceLabel(
                principal=authority.canonical, domain="channel", resource_id=authority.canonical,
                bridge_instance="poller", sensitivity="internal", source_kind="service",
                authorized_principals=frozenset({authority.canonical}),
                integrity="trusted", integrity_effect="active_ingest",
            )),
        ), turn_id="starved-ci-review", saga_session_id="starved-ci-test")
    assert record.error is None
    posted, = state.posts
    assert posted["commit_id"] == state.head
    if reason:
        assert posted["event"] == "COMMENT" and marker in posted["body"]
        assert reason in posted["body"].splitlines()
        assert "ci-exception:" not in posted["body"]
    else:
        assert posted["event"] == "APPROVE"
        assert f"ci-exception: starved-attested qualifier={state.qualifier} attestation=123" in posted["body"]


@pytest.mark.parametrize("other_repo_opted_in", [False, True])
def test_starved_exception_is_off_by_default_and_scoped(starved_review, other_repo_opted_in, monkeypatch):
    state = starved_review
    enabled = state.client._starved_ci_policy("owner/repo")
    state.configure(opted_in="owner/other" if other_repo_opted_in else None)

    def assert_default_block():
        with pytest.raises(forge.ForgeError, match="CI checks not green"):
            state.approve()
        assert all("/commits/" in path or path.endswith("/pulls/17") for _, path in state.calls)
        assert not state.posts

    assert enabled is not None
    assert_default_block()
    # A permissive fallback or policy taken from another repository would approve.
    if other_repo_opted_in:
        from mimir_cultivate.repository import RepositoryInventory

        original = RepositoryInventory.repository
        monkeypatch.setattr(RepositoryInventory, "repository", lambda self, _: original(self, "owner/other"))
    else:
        monkeypatch.setattr(state.client, "_starved_ci_policy", lambda _: enabled)
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        assert_default_block()


def test_opted_in_repository_does_not_use_the_exception_when_ci_is_green(starved_review):
    state = starved_review
    for row in state.checks[-2:]:
        row.update(status="completed", conclusion="success")
    assert state.approve().body == "reviewed"
    assert [path for _, path in state.calls if path.startswith(f"{state.prefix}/issues/")] == []


def test_starved_approval_missing_attestation_refuses_and_retries(starved_review):
    state = starved_review
    state.comments.clear()
    state.assert_refused("requires a passing local verify attestation")
    state.comments.append(state.comment)
    assert "ci-exception: starved-attested" in state.approve().body


def test_starved_approval_refuses_the_pr_authors_say_so(starved_review):
    state = starved_review
    state.comment["user"]["login"] = "author"
    state.permission = {"permission": "write", "user": dict(state.comment["user"])}
    state.assert_refused("requires a trusted repository admin")
    assert not any("/compare/" in path for _, path in state.calls)


@pytest.mark.parametrize("target, field, value, reason, method, old, new", [
    ("permission", "permission", "maintain", "trusted repository admin",
     "_attestor_is_admin", 'permission.get("permission") == "admin"', "True"),
    ("permission", "user", {"id": 8, "login": "supervisor"}, "trusted repository admin",
     "_attestor_is_admin", 'and user.get("id") == user_id', ""),
    ("permission", "user", {"id": 7, "login": "different"}, "trusted repository admin",
     "_attestor_is_admin", 'and user["login"].casefold() == login.casefold()', ""),
    ("compare", "merge_base_commit", {"sha": "e" * 40}, "qualifier ancestry",
     "_qualifier_contains_head", 'and merge_base.get("sha") == head', ""),
    ("compare", "status", "diverged", "qualifier ancestry",
     "_qualifier_contains_head", 'and comparison.get("status") == ("identical" if head == qualifier else "ahead")', ""),
    ("pending", "details_url", "https://github.com/other/repo/actions/runs/81/job/43", "repository Actions job",
     "_queued_review_job_blocker", "{re.escape(repository)}", "{'(?:owner|other)/repo'}"),
    ("job", "id", 44, "not bound to the repository check and authorized head",
     "_queued_review_job_blocker", 'or job.get("id") != job_id', ""),
    ("job", "run_id", 84, "not bound to the repository check and authorized head",
     "_queued_review_job_blocker", 'or job.get("run_id") != run_id', ""),
    ("job", "head_sha", "e" * 40, "not bound to the repository check and authorized head",
     "_queued_review_job_blocker", 'or job.get("head_sha") != head', ""),
    ("job", "check_run_url", "https://api.github.com/repos/other/repo/check-runs/43",
     "not bound to the repository check and authorized head",
     "_queued_review_job_blocker",
     'or check_url.casefold() != f"https://api.github.com/repos/{repository}/check-runs/{check_id}".casefold()', ""),
    ("comment", "id", None, "passing local verify attestation",
     "_local_verify_attestation", " or type(comment_id) is not int or comment_id < 1", ""),
])
def test_starved_approval_forge_identity_and_ancestry_mutants(
    monkeypatch, starved_review, target, field, value, reason, method, old, new,
):
    from test_ci_live_guards import mutate

    getattr(starved_review, target)[field] = value
    starved_review.assert_refused(reason)
    mutate(monkeypatch, forge.GitHubForgeClient, method, old, new)
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        starved_review.assert_refused(reason)


def test_starved_approval_requires_existing_collaborator_trust(starved_review, monkeypatch):
    from test_ci_live_guards import mutate

    state = starved_review
    state.trusted = False
    state.assert_refused("trusted repository admin")
    mutate(monkeypatch, forge.GitHubForgeClient, "_attestor_is_admin",
           "and self.author_is_trusted(repository, login) is True", "")
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        state.assert_refused("trusted repository admin")


@pytest.mark.parametrize("path,method,reason", [
    ("/collaborators/", "_attestor_is_admin", "trusted repository admin"),
    ("/compare/", "_qualifier_contains_head", "qualifier ancestry"),
])
def test_starved_approval_refuses_unavailable_forge_attestation(
    monkeypatch, starved_review, path, method, reason,
):
    from test_ci_live_guards import mutate

    def request(http_method, endpoint, **kwargs):
        if path in endpoint:
            raise forge.ForgeError("secret upstream data")
        return starved_review.request(http_method, endpoint, **kwargs)

    monkeypatch.setattr(starved_review.client, "_request", request)
    starved_review.assert_refused(reason)
    mutate(monkeypatch, forge.GitHubForgeClient, method, "return False", "return True")
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        starved_review.assert_refused(reason)


@pytest.mark.parametrize("evidence,field", [("pending", "head_sha"), ("statuses", "sha")])
def test_starved_approval_cannot_default_missing_head_to_authorized_head(
    monkeypatch, starved_review, evidence, field,
):
    from mimir_cultivate import review_checks
    from test_ci_live_guards import mutate

    del getattr(starved_review, evidence)[field]
    reason = "does not match the authorized head"
    starved_review.assert_refused(reason)
    mutate(monkeypatch, review_checks, "approval_decision",
           "head_default = expected_head if starved_ci is None else None", "head_default = expected_head")
    monkeypatch.setattr(forge, "approval_decision", review_checks.approval_decision)
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        starved_review.assert_refused(reason)


@pytest.mark.parametrize("field,value,reason,fn,old,new", [
    ("runner_id", 321, "has a runner", "_runner_starved", 'and job["runner_id"] == 0', ""),
    ("runner_id", False, "has a runner", "_runner_starved", 'type(job.get("runner_id")) is int and ', ""),
    ("runner_name", "self-hosted", "has a runner", "_runner_starved", 'and job.get("runner_name") in ("", None)', ""),
    ("steps", [{"status": "queued", "started_at": "2026-12-16T00:00:00Z"}], "has run steps",
     "_runner_starved", "return False", "return True"),
    ("steps", None, "lacks runner starvation evidence", "_runner_starved",
     "and isinstance(steps, list) and all(", "or steps is None or isinstance(steps, list) and all("),
    ("steps", [{"status": "queued", "completed_at": "2026-12-16T00:00:00Z"}], "has run steps",
     "_runner_starved", 'and step.get("completed_at") is None', ""),
    ("steps", [{"status": "queued", "conclusion": "failure"}], "has run steps",
     "_runner_starved", 'and step.get("conclusion") is None', ""),
    ("steps", [{"status": "unknown"}], "lacks runner starvation evidence",
     "_runner_starved", 'step.get("status") == "queued" and ', ""),
    ("steps", [{"status": []}], "runner starvation evidence is malformed",
     "queued_runner_starvation_blocker", 'return "CI job runner starvation evidence is malformed"', "return None"),
    ("status", "in_progress", "no longer queued", "queued_runner_starvation_blocker",
     'job.get("status") != "queued" or ', ""),
    ("conclusion", "failure", "no longer queued", "queued_runner_starvation_blocker",
     ' or job.get("conclusion") is not None', ""),
])
def test_starved_approval_requires_live_unassigned_job_with_no_steps_run(
    monkeypatch, starved_review, field, value, reason, fn, old, new,
):
    from mimir_cultivate.worklink import ci_gate
    from test_ci_live_guards import mutate

    starved_review.job[field] = value
    starved_review.assert_refused(reason)
    mutate(monkeypatch, ci_gate, fn, old, new)
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        starved_review.assert_refused(reason)


@pytest.mark.parametrize("min_minutes,age", [(90, 89), (120, 100)])
def test_starved_approval_uses_configured_queue_threshold(starved_review, monkeypatch, min_minutes, age):
    from mimir_cultivate.worklink import ci_gate
    from test_ci_live_guards import mutate

    state = starved_review
    state.configure(min_minutes=min_minutes)
    for job in state.jobs.values():
        job["created_at"] = state.queued_at(age)
    state.assert_refused("not been queued for the required time")
    mutate(monkeypatch, ci_gate, "queued_runner_starvation_blocker",
           "if queued_seconds < min_queued_minutes * 60:", "if False:")
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        state.assert_refused("not been queued for the required time")


@pytest.mark.parametrize("conclusion", ["failure", "cancelled", "timed_out", "startup_failure"])
def test_starved_approval_rechecks_for_failures_after_attestation(starved_review, monkeypatch, conclusion):
    from test_ci_live_guards import mutate

    state = starved_review
    state.pending["name"] = "secret upstream data"
    state.on_compare = lambda: state.pending.update(status="completed", conclusion=conclusion)
    state.assert_refused("non-passing completed check")
    state.pending.update(status="queued", conclusion=None)
    mutate(monkeypatch, forge.GitHubForgeClient, "_starved_approval",
           "if decision.attestation is not None:", "if False:")
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        state.assert_refused("non-passing completed check")


def test_queued_rerun_does_not_hide_a_failed_check(starved_review, monkeypatch):
    from test_ci_live_guards import mutate

    state = starved_review
    state.older_checks.append({**state.pending, "id": 40, "status": "completed", "conclusion": "failure"})
    state.assert_refused("non-passing completed check")
    mutate(monkeypatch, forge.GitHubForgeClient, "_review_ci", "if all_check_runs:", "if False:")
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        state.assert_refused("non-passing completed check")


@pytest.mark.parametrize("change", ["head", "status"])
def test_starved_approval_rechecks_live_pr_and_commit_status(starved_review, change):
    state = starved_review
    if change == "head":
        state.on_compare = lambda: setattr(state, "live_head", "e" * 40)
        with pytest.raises(forge._ContentFreeForgeError, match="reviewed PR head is no longer current"):
            state.approve()
        assert not state.posts
    else:
        state.on_compare = lambda: state.statuses.update(
            statuses=[{"context": "secret upstream data", "state": "error"}], total_count=1,
        )
        state.assert_refused("non-passing commit status")


@pytest.mark.parametrize("minimum,required", [(89, None), (True, None), (90, []), (90, [" "])])
def test_starved_ci_exception_configuration_rejects_invalid_minimum_or_platforms(
    starved_review, minimum, required,
):
    starved_review.configure(min_minutes=minimum, required=required)
    starved_review.assert_refused("repository review policy could not be read")


@pytest.mark.parametrize("minimum,required,old,new", [
    (89, None, "if type(minutes) is not int or minutes < 90:", "if False:"),
    (90, [], " or not required or any(", " or any("),
])
def test_starved_ci_config_mutants(monkeypatch, starved_review, minimum, required, old, new):
    from mimir_cultivate import repository
    from test_ci_live_guards import mutate

    starved_review.configure(min_minutes=minimum, required=required)
    reason = "repository review policy could not be read"
    starved_review.assert_refused(reason)
    mutate(monkeypatch, repository, "_parse_starved_ci_exception", old, new)
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        starved_review.assert_refused(reason)
