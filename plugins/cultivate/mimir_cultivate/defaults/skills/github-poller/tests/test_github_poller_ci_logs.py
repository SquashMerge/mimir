"""Offline log reachability through the real remediation emission paths."""
from __future__ import annotations

import json
import subprocess
import unicodedata
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from github_poller_test_support import poller
from mimir_cultivate import forge

HEAD = "a" * 40
NOW = datetime(2026, 9, 8, 12, tzinfo=timezone.utc)
SINCE = "2026-09-08T10:00:00Z"


@pytest.fixture
def ci(monkeypatch, tmp_path):
    pr = {
        "number": 42, "state": "open", "title": "Fix tests",
        "html_url": "https://github.com/o/r/pull/42",
        "user": {"login": "bot"},
        "head": {"sha": HEAD, "ref": "fix", "repo": {"full_name": "o/r"}},
        "base": {"sha": "b" * 40, "ref": "main"},
    }
    check = {
        "id": 99, "head_sha": HEAD, "name": "\x1b[31mpytest\x1b[0m\x00\u202e", "status": "completed",
        "conclusion": "failure", "completed_at": "2026-09-08T11:00:00Z",
        "details_url": "https://github.com/o/r/actions/runs/50/job/101",
        "app": {"id": 15368, "slug": "github-actions"}, "check_suite": {"id": 1050},
    }
    job = {
        "id": 101, "run_id": 50, "head_sha": HEAD, "conclusion": "failure", "status": "completed",
        "run_url": "https://api.github.com/repos/o/r/actions/runs/50",
        "check_run_url": "https://api.github.com/repos/o/r/check-runs/99",
        "run_attempt": 1, "completed_at": check["completed_at"],
        "name": check["name"],
    }
    run = {
        "id": 50, "head_sha": HEAD, "repository": {"full_name": "o/r"},
        "head_repository": {"full_name": "o/r"},
        "status": "completed", "conclusion": "failure", "workflow_id": 7,
        "run_number": 23, "run_attempt": 1, "check_suite_id": 1050,
        "head_branch": "fix", "event": "pull_request",
    }
    review = {
        "id": 77, "user": {"login": "reviewer"}, "state": "CHANGES_REQUESTED",
        "html_url": "https://github.com/o/r/pull/42#pullrequestreview-77", "body": "Fix the failed assertion.",
        "submitted_at": "2026-09-08T11:00:00Z", "commit_id": HEAD,
    }
    payload = (
        b"useful output\n" * 6000 + b"\x1b]0;" + b"hidden" * 20000
        + b"\x1b\\\x1b[31mFAILED sentinel\x1b[0m\x00\x08\r\x7f\t\n"
        + "\u009dhidden\u009c\u202e".encode() + b"password=x ghp_ci_secret\n"
    )
    calls = []
    log_timeouts = []

    def read(endpoint):
        if endpoint.startswith("repos/o/r/pulls?"):
            return [pr]
        if endpoint == "repos/o/r/pulls/42":
            return pr
        if endpoint == "repos/o/r/pulls/42/reviews":
            return [review]
        if endpoint == f"repos/o/r/commits/{HEAD}":
            return {"commit": {"committer": {"date": "2026-09-08T09:00:00Z"}}}
        if endpoint == f"repos/o/r/commits/{HEAD}/status":
            return {"statuses": []}
        if endpoint in (
            f"repos/o/r/commits/{HEAD}/check-runs?per_page=100",
            f"repos/o/r/commits/{HEAD}/check-runs?filter=all&per_page=100",
        ):
            return {"check_runs": [check], "total_count": 1}
        if endpoint == f"repos/o/r/actions/runs?head_sha={HEAD}&per_page=100":
            return {"workflow_runs": [run], "total_count": 1}
        if endpoint == "repos/o/r/actions/jobs/101":
            return job
        if endpoint in ("repos/o/r/actions/runs/50", "repos/o/r/actions/runs/50/attempts/1"):
            return run
        if endpoint == "repos/o/r/actions/runs/50/attempts/1/jobs?per_page=100":
            return {"jobs": [job], "total_count": 1}
        pytest.fail(f"unexpected API read: {endpoint}")

    def gh(argv, **kwargs):
        calls.append(argv)
        assert kwargs["env"]["GH_TOKEN"] == "test-token"
        if "--allow-escape-sequences" in argv:
            log_timeouts.append(kwargs.get("timeout"))
            assert argv == ["gh", "api", "--allow-escape-sequences", "repos/o/r/actions/jobs/101/logs"]
            kwargs["stdout"].write(payload)
            return SimpleNamespace(returncode=0, stderr=b"")
        endpoint = argv[2]
        if "/check-runs?" in endpoint:
            assert ("--paginate" not in argv) == ("filter=all" in endpoint)
        if "/actions/runs?head_sha=" in endpoint:
            assert ("--paginate" not in argv) == (pr["user"]["login"] == "bot")
        return SimpleNamespace(returncode=0, stdout=json.dumps(read(endpoint)), stderr="")

    client = forge.GitHubForgeClient(token="test-token")

    def request(method, path, **_):
        assert method == "GET"
        calls.append([method, path])
        return read(path.lstrip("/"))

    monkeypatch.setattr(poller, "STATE_DIR", tmp_path)
    monkeypatch.setattr(poller, "POLLER_NAME", "github-activity")
    monkeypatch.setenv("MIMIR_GITHUB_SELF_LOGIN", "bot")
    monkeypatch.delenv("MIMIR_HOME", raising=False)  # Exercise the excerpt, not optional full-log persistence.
    monkeypatch.setenv("GH_TOKEN", "ambient-token")
    monkeypatch.setattr(poller.subprocess, "run", gh)
    monkeypatch.setattr(client, "_request", request)
    return SimpleNamespace(pr=pr, check=check, job=job, run=run, review=review, client=client,
                           calls=calls, log_timeouts=log_timeouts)


def _event_scope(event):
    # The poller does not grant authority. Exercise the provider adapter
    # with the head selected for the review; ingress and tool grants are
    # exercised independently by the own-feedback integration tests.
    return SimpleNamespace(canonical_repo=event["repo"], pr_number=event["number"],
                           observed_head_sha=event["head_sha"], pr_handoff=None)


def _event_job_log(ci, event):
    return ci.client.get_job_log(_event_scope(event), 101, 50).excerpt


@pytest.mark.parametrize("path", [
    "changes_requested", "stale", "rearmed", "ci_failure", "ci_attention",
])
def test_remediation_log_read_reachable(ci, monkeypatch, capsys, path):
    if path == "changes_requested":
        poller._check_pr_reviews("o/r", SINCE, "test-token", "bot")
    elif path in {"stale", "rearmed"}:
        prior = {} if path == "stale" else {"42": {
            "head_sha": HEAD, "base_sha": "b" * 40, "attempts": poller.REVIEW_REQUEST_MAX_ATTEMPTS + 1,
            "last_reminded_at": "2026-09-06T12:00:00Z",
        }}
        poller._check_own_changes_requested("o/r", "test-token", "bot", prior, now=NOW)
    else:
        if path == "ci_attention":
            _untrusted_attention(ci, monkeypatch)
            ci.run.update(status="completed", conclusion="cancelled", workflow_id=7,
                          created_at=SINCE, updated_at="2026-09-08T11:00:00Z")
            ci.check["conclusion"] = ci.job["conclusion"] = "cancelled"
        poller._check_pr_ci_failures("o/r", SINCE, "test-token", "bot", {}, now=NOW)
    event = json.loads(capsys.readouterr().out)
    prompt = event["prompt"]
    assert event["head_sha"] == HEAD and event["repo"] == "o/r"
    if path == "ci_failure":
        assert event["failed_checks"][0]["name"] == "pytest"
        assert event["source_version"] == poller.remediation_check_version([ci.check])
        assert ["gh", "api", f"repos/o/r/commits/{HEAD}/check-runs?filter=all&per_page=100"] in ci.calls
        inventory = ci.client.remediation_ci_evidence(_event_scope(event), capture_logs=False)
        [job] = inventory.jobs
        assert inventory.all_jobs_sampled and (job.check_id, job.run_id, job.job_id) == (99, 50, 101)
    if path == "ci_attention":
        assert event["event_type"] == "pr_ci_attention"
        assert set(event) == {
            "poller", "source_platform", "prompt", "subject_type", "event_type",
            "repo", "number", "url", "head_sha", "cancelled_run_ids", "delivery_key",
            "pr_author_is_trusted", "pr_author_trust_cause",
        }
        assert "https://github.com/o/r/actions/runs/50" in prompt
        assert "does not authorize remediation" in prompt
        assert "untrusted third-party content" in prompt
        assert f"CI evidence for o/r at immutable head {HEAD}" in prompt
        evidence, _ = json.JSONDecoder().raw_decode(prompt.split("before changing anything.\n", 1)[1])
        assert "Job 101 (pytest), run 50:" in evidence
        assert len(evidence.encode()) < 2200
    else:
        assert event["event_type"] == {
            "changes_requested": "pr_review", "stale": "pr_changes_requested_stale",
            "rearmed": "pr_changes_requested_stale", "ci_failure": "pr_ci_failure",
        }[path]
        assert event["pr_remediation_review"] is True and event["source_version"]
        assert "FAILED sentinel" not in prompt and not ci.log_timeouts
        evidence = _event_job_log(ci, event)
        assert len(evidence.encode()) <= forge.LOG_EXCERPT_BYTES
    assert "FAILED sentinel" in evidence and "hidden" not in evidence
    assert all(c in "\t\n" or unicodedata.category(c) not in {"Cc", "Cf"} for c in evidence)
    assert "test-token" not in prompt
    assert "password=x" not in evidence and "ghp_ci_secret" not in evidence
    assert "[REDACTED]" in evidence
    assert sum("--allow-escape-sequences" in call for call in ci.calls) == 1


def _untrusted_attention(ci, monkeypatch):
    """Exercise legacy content-only attention after an admission/trust change."""
    ci.pr["user"]["login"] = "outsider"
    monkeypatch.setattr(poller, "_trusted_pr", lambda *a, **kw: True)
    monkeypatch.setattr(poller, "_pr_author_trust", lambda *a, **kw: (False, None))


@pytest.mark.parametrize("unavailable", ["checks", "job", "logs", "binding"])
def test_attention_keeps_run_link_and_limitation_without_evidence(ci, monkeypatch, capsys, unavailable):
    _untrusted_attention(ci, monkeypatch)
    ci.run.update(status="completed", conclusion="cancelled", workflow_id=7,
                  created_at=SINCE, updated_at="2026-09-08T11:00:00Z")
    ci.check["conclusion"] = ci.job["conclusion"] = "cancelled"
    if unavailable == "binding":
        ci.job["head_sha"] = "c" * 40
    original = poller.subprocess.run

    def gh(argv, **kwargs):
        if unavailable == "checks" and "/check-runs?" in argv[2]:
            return SimpleNamespace(returncode=0, stdout=json.dumps({"check_runs": [], "total_count": 0}), stderr="")
        if unavailable == "job" and argv[2] == "repos/o/r/actions/jobs/101":
            return SimpleNamespace(returncode=1, stdout="", stderr="unavailable")
        if unavailable == "logs" and "--allow-escape-sequences" in argv:
            return SimpleNamespace(returncode=1, stderr=b"unavailable")
        return original(argv, **kwargs)

    monkeypatch.setattr(poller.subprocess, "run", gh)
    count, _ = poller._check_pr_ci_failures("o/r", SINCE, "test-token", "bot", {}, now=NOW)
    event = json.loads(capsys.readouterr().out)
    assert count == 1 and event["event_type"] == "pr_ci_attention"
    assert "https://github.com/o/r/actions/runs/50" in event["prompt"]
    assert "CI log limitation:" in event["prompt"]
    assert "FAILED sentinel" not in event["prompt"]
    assert not {"signal", "failed_checks", "head_repo", "head_ref", "base_sha"} & event.keys()


def test_attention_evidence_excludes_silenced_run_checks(ci, monkeypatch, capsys):
    _untrusted_attention(ci, monkeypatch)
    ci.run.update(status="completed", conclusion="cancelled", workflow_id=7,
                  created_at=SINCE, updated_at="2026-09-08T11:00:00Z")
    # The unknown run's failed job is evidence, not remediation authority.
    other_run = dict(ci.run, id=60, workflow_id=8, check_suite_id=1060, run_number=24)
    replacement = dict(other_run, id=61, status="in_progress", conclusion=None, check_suite_id=1061, run_number=25)
    other_check = dict(ci.check, id=100, conclusion="cancelled",
                       check_suite={"id": 1060},
                       details_url="https://github.com/o/r/actions/runs/60/job/102")
    original = poller.subprocess.run

    def gh(argv, **kwargs):
        if argv[2] == f"repos/o/r/actions/runs?head_sha={HEAD}&per_page=100":
            data = {"workflow_runs": [ci.run, other_run, replacement], "total_count": 3}
            return SimpleNamespace(returncode=0, stdout=json.dumps(data), stderr="")
        if "/check-runs?" in argv[2]:
            data = {"check_runs": [other_check, ci.check], "total_count": 2}
            return SimpleNamespace(returncode=0, stdout=json.dumps(data), stderr="")
        return original(argv, **kwargs)  # Unexpected job/run reads fail in the fixture.

    monkeypatch.setattr(poller.subprocess, "run", gh)
    count, _ = poller._check_pr_ci_failures("o/r", SINCE, "test-token", "bot", {}, now=NOW)
    event = json.loads(capsys.readouterr().out)
    assert count == 1 and event["event_type"] == "pr_ci_attention"
    assert event["cancelled_run_ids"] == [50]
    assert "FAILED sentinel" in event["prompt"]
    assert "/actions/runs/60" not in event["prompt"]


def test_cancelled_evidence_reachable_for_independently_authorized_review(ci, capsys):
    ci.check["conclusion"] = ci.job["conclusion"] = "cancelled"
    ci.run["conclusion"] = "cancelled"
    poller._check_pr_reviews("o/r", SINCE, "test-token", "bot")
    event = json.loads(capsys.readouterr().out)
    assert event["event_type"] == "pr_review"
    assert "FAILED sentinel" not in event["prompt"] and not ci.log_timeouts
    assert "FAILED sentinel" in _event_job_log(ci, event)
    assert sum("--allow-escape-sequences" in call for call in ci.calls) == 1


@pytest.mark.parametrize("removed", [
    "approved_urls", "fetch_url", "job_scope", "invalid_urls", "prefix_boundary",
    "job_metadata_scope", "run_metadata_scope", "other_poller",
])
def test_capture_requires_declared_authority(ci, monkeypatch, tmp_path, removed):
    manifest = json.loads(poller.POLLER_MANIFEST.read_text())
    authority = manifest["pollers"][0]["authority"]
    if removed == "fetch_url":
        authority["capabilities"].remove("fetch_url")
    elif removed == "job_scope":
        authority["approved_urls"] = [f"https://api.github.com/repos/o/r/commits/{HEAD}/"]
    elif removed == "invalid_urls":
        authority["approved_urls"] = {"https://api.github.com/repos/": True}
    elif removed == "prefix_boundary":
        authority["approved_urls"] = ["https://api.github.com/repo"]
    elif removed == "other_poller":
        manifest["pollers"].insert(0, {
            **manifest["pollers"][0], "name": "other-poller", "authority": dict(authority),
        })
        authority["approved_urls"] = []
    elif removed in {"job_metadata_scope", "run_metadata_scope"}:
        authority["approved_urls"] = [
            f"https://api.github.com/repos/o/r/commits/{HEAD}/",
            "https://api.github.com/repos/o/r/actions/jobs/101/logs"
            if removed == "job_metadata_scope" else "https://api.github.com/repos/o/r/actions/jobs/101",
        ]
        if removed == "job_metadata_scope":
            authority["approved_urls"].append("https://api.github.com/repos/o/r/actions/runs/50")
    else:
        authority.pop("approved_urls", None)
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest))
    monkeypatch.setattr(poller, "POLLER_MANIFEST", path)
    result = poller._remediation_logs("o/r", ci.pr, "test-token")
    assert "authority" in result and "FAILED sentinel" not in result
    assert not any("/actions/" in " ".join(call) for call in ci.calls)
    if removed not in {"job_scope", "job_metadata_scope", "run_metadata_scope"}:
        assert ci.calls == []  # Discovery is an authorized read too, not just the download.


@pytest.mark.parametrize("target", [
    "third_party", "other_repo", "userinfo", "query", "encoded_path",
    "check_head", "job_head", "run_head", "run_repo", "run_head_repo", "job_run", "fork",
    "job_id", "run_id", "check_status", "job_conclusion", "check_conclusion",
])
@pytest.mark.parametrize("conclusion", ["failure", "cancelled"])
def test_rejects_unbound_log_targets(ci, target, conclusion):
    ci.check["conclusion"] = ci.job["conclusion"] = conclusion
    urls = {
        "third_party": "https://example.com/o/r/actions/runs/50/job/101",
        "other_repo": "https://github.com/o/other/actions/runs/50/job/101",
        "userinfo": "https://github.com@evil.test/o/r/actions/runs/50/job/101",
        "query": "https://github.com/o/r/actions/runs/50/job/101?redirect=evil",
        "encoded_path": "https://github.com/o/r/actions/runs/50/job/%31%30%31",
    }
    if target in urls:
        ci.check["details_url"] = urls[target]
    elif target == "check_head":
        ci.check["head_sha"] = "c" * 40
    elif target == "job_head":
        ci.job["head_sha"] = "c" * 40
    elif target == "run_head":
        ci.run["head_sha"] = "c" * 40
    elif target == "run_repo":
        ci.run["repository"]["full_name"] = "o/other"
    elif target == "run_head_repo":
        ci.run["head_repository"]["full_name"] = "o/fork"
    elif target == "job_run":
        ci.job["run_id"] = 51
    elif target == "job_id":
        ci.job["id"] = 102
    elif target == "run_id":
        ci.run["id"] = 51
    elif target == "check_status":
        ci.check["status"] = "in_progress"
    elif target == "job_conclusion":
        ci.job["conclusion"] = "success"
    elif target == "check_conclusion":
        ci.check["conclusion"] = "success"
    else:
        ci.pr["head"]["repo"]["full_name"] = "o/fork"
    result = poller._remediation_logs("o/r", ci.pr, "test-token")
    assert "limitation" in result and "FAILED sentinel" not in result
    assert not any("--allow-escape-sequences" in call for call in ci.calls)


@pytest.mark.parametrize("failure", ["http", "timeout", "empty"])
def test_capture_failure_keeps_remediation_without_private_diagnostics(ci, monkeypatch, capsys, failure):
    original = poller.subprocess.run

    def gh(argv, **kwargs):
        if "--allow-escape-sequences" not in argv:
            return original(argv, **kwargs)
        if failure == "timeout":
            raise subprocess.TimeoutExpired(argv, 1)
        if failure == "http":
            kwargs["stdout"].write(b"partial response is not a successful log")
            kwargs["stderr"].write(b"HTTP 403 private signed-url token")
        return SimpleNamespace(returncode=1 if failure == "http" else 0)

    monkeypatch.setattr(poller.subprocess, "run", gh)
    poller._check_pr_reviews("o/r", SINCE, "test-token", "bot")
    event = json.loads(capsys.readouterr().out)
    assert event["pr_remediation_review"] is True and not ci.log_timeouts
    with pytest.raises(forge.ForgeError) as exc:
        _event_job_log(ci, event)
    message = str(exc.value)
    assert {"http": "HTTP 403", "timeout": "log fetch timed out", "empty": "empty log response"}[failure] in message
    assert all(token not in message for token in ("private", "signed-url", "partial response"))


def test_exhausted_budget_does_not_fetch(ci, monkeypatch):
    # Exercise the actual metadata-call budget too; a partial budget stub would
    # fail with AttributeError when an equivalent early-out is removed.
    monkeypatch.setattr(poller, "_ACTIVE_TICK_BUDGET", poller.TickBudget(hard_deadline_seconds=0))
    assert "limitation" in poller._remediation_logs("o/r", ci.pr, "test-token")
    assert ci.calls == []


def test_external_review_does_not_capture(ci, capsys):
    ci.pr["user"]["login"] = "contributor"
    poller._check_pr_reviews("o/r", SINCE, "test-token", "bot")
    assert "FAILED sentinel" not in json.loads(capsys.readouterr().out)["prompt"]
    assert not any("/actions/" in " ".join(call) for call in ci.calls)


@pytest.mark.parametrize(("state", "body"), [
    ("APPROVED", "Looks good."), ("COMMENTED", ""), ("COMMENTED", "A follow-up question."),
])
def test_nonblocking_review_does_not_capture(ci, capsys, state, body):
    ci.review["state"] = state
    ci.review["body"] = body
    poller._check_pr_reviews("o/r", SINCE, "test-token", "bot")
    output = capsys.readouterr().out
    if state == "COMMENTED" and not body:
        assert output == ""  # an empty COMMENTED review is not feedback
    else:
        assert "FAILED sentinel" not in json.loads(output)["prompt"]
    assert not any("/actions/" in " ".join(call) for call in ci.calls)


@pytest.mark.parametrize("repo,sha", [
    ("o/r/extra", HEAD), ("o/..", HEAD), ("o/r", "main"),
])
def test_invalid_binding_does_not_start_discovery(ci, monkeypatch, repo, sha):
    ci.pr["head"]["repo"]["full_name"] = repo
    ci.pr["head"]["sha"] = sha
    calls = []
    # Do not manufacture a successful GitHub response for an invalid identifier.
    monkeypatch.setattr(poller, "_gh_api", lambda *args: calls.append(args))
    assert "limitation" in poller._remediation_logs(repo, ci.pr, "test-token")
    assert calls == []


@pytest.mark.parametrize("remaining,expected", [(2.0, 2.0), (60.0, 15.0)])
def test_log_subprocess_timeout_is_bounded(ci, monkeypatch, remaining, expected):
    budget = poller.TickBudget()
    monkeypatch.setattr(budget, "hard_remaining", lambda: remaining)
    monkeypatch.setattr(poller, "_ACTIVE_TICK_BUDGET", budget)
    assert "FAILED sentinel" in poller._remediation_logs("o/r", ci.pr, "test-token")
    assert ci.log_timeouts == [expected]


@pytest.mark.parametrize("metadata,limit", [("job", 200), ("check", 1024)])
def test_metadata_names_are_bounded(ci, monkeypatch, capsys, metadata, limit):
    getattr(ci, metadata)["name"] = "x" * 10000
    if metadata == "job":
        _untrusted_attention(ci, monkeypatch)
        ci.run.update(conclusion="cancelled", updated_at=ci.check["completed_at"])
        ci.check["conclusion"] = ci.job["conclusion"] = "cancelled"
    else:
        ci.job["name"] = ci.check["name"]
    poller._check_pr_ci_failures("o/r", SINCE, "test-token", "bot", {}, now=NOW)
    event = json.loads(capsys.readouterr().out)
    assert event["event_type"] == ("pr_ci_attention" if metadata == "job" else "pr_ci_failure")
    prompt = event["prompt"]
    assert "x" * limit in prompt
    assert "x" * (limit + 1) not in prompt


@pytest.mark.parametrize("jobs", ["distinct", "duplicate"])
def test_capture_is_bounded_and_deduplicated(ci, monkeypatch, jobs):
    ids = [101, 102, 103, 104] if jobs == "distinct" else [101] * 4
    checks = [dict(ci.check, details_url=f"https://github.com/o/r/actions/runs/50/job/{job}") for job in ids]
    captures = []

    def metadata(endpoint, token):
        if "/jobs/" in endpoint:
            return dict(ci.job, id=int(endpoint.rsplit("/", 1)[1]))
        assert endpoint == "repos/o/r/actions/runs/50"
        return ci.run

    def capture(repo, job_id, **kwargs):
        captures.append(job_id)
        return b"bounded log", ""

    monkeypatch.setattr(poller, "_gh_api", metadata)
    monkeypatch.setattr(poller, "capture_job_log", capture)
    result = poller._remediation_logs("o/r", ci.pr, "test-token", checks)
    assert captures == ([101, 102, 103] if jobs == "distinct" else [101])
    if jobs == "distinct":
        assert "additional failing jobs omitted" in result


def _ci_followup_state(ci, monkeypatch, author):
    """Serve CI from mutable state so a test can move it during the real log read."""
    ci.pr["user"]["login"] = author
    if author != "bot":
        monkeypatch.setattr(poller, "_trusted_pr", lambda *a, **kw: True)
    # The bot's own COMMENTED review on the head defers its verdict to CI.
    ci.review.update(user={"login": "bot"}, state="COMMENTED", body="")
    state = SimpleNamespace(
        checks=[ci.check], runs=[ci.run], attempts={(50, 1): ci.run}, jobs={(50, 1): [ci.job]},
        job_rows={101: ci.job}, incomplete=False, log=b"FAILED tests/test_x.py::test_x - assert 1\n",
        during_log=None, posts=[], statuses=[],
    )

    def respond(data):
        return SimpleNamespace(returncode=0, stdout=json.dumps(data), stderr="")

    original = poller.subprocess.run

    def gh(argv, **kwargs):
        if "--allow-escape-sequences" in argv:
            ci.calls.append(argv)
            kwargs["stdout"].write(state.log)
            if state.during_log is not None:
                state.during_log()
                state.during_log = None
            return SimpleNamespace(returncode=0, stderr=b"")
        if "--method" in argv:
            state.posts.append(argv)
            return SimpleNamespace(returncode=0, stdout="{}", stderr="")
        endpoint = argv[2]
        if endpoint == f"repos/o/r/commits/{HEAD}/status":
            return respond({"statuses": state.statuses})
        if endpoint == f"repos/o/r/commits/{HEAD}/check-runs?filter=all&per_page=100":
            return respond({"check_runs": state.checks, "total_count": len(state.checks)})
        if endpoint == f"repos/o/r/commits/{HEAD}/check-runs?per_page=100":
            latest = {}
            for row in state.checks:
                latest[row["name"]] = row  # GitHub's default listing keeps the latest per name.
            return respond({"check_runs": list(latest.values()), "total_count": len(latest)})
        if endpoint == f"repos/o/r/actions/runs?head_sha={HEAD}&per_page=100":
            total = len(state.runs) + int(state.incomplete)
            return respond({"workflow_runs": state.runs, "total_count": total})
        for (run_id, attempt), record in state.attempts.items():
            if endpoint == f"repos/o/r/actions/runs/{run_id}/attempts/{attempt}":
                return respond(record)
            if endpoint == f"repos/o/r/actions/runs/{run_id}/attempts/{attempt}/jobs?per_page=100":
                rows = state.jobs[run_id, attempt]
                return respond({"jobs": rows, "total_count": len(rows)})
        if endpoint.startswith("repos/o/r/actions/jobs/") and int(endpoint.rsplit("/", 1)[1]) in state.job_rows:
            return respond(state.job_rows[int(endpoint.rsplit("/", 1)[1])])
        for run in state.runs:
            if endpoint == f"repos/o/r/actions/runs/{run['id']}":
                return respond(run)
        return original(argv, **kwargs)

    monkeypatch.setattr(poller.subprocess, "run", gh)
    monkeypatch.setattr(poller, "_review_has_pending_turn", lambda *_: False)

    def rerun_succeeds():
        # A same-head rerun of the failed job: the run ID is reused by attempt 2.
        rerun = dict(ci.run, run_attempt=2, conclusion="success")
        check = dict(ci.check, id=98, conclusion="success", completed_at="2026-09-08T11:30:00Z",
                     details_url="https://github.com/o/r/actions/runs/50/job/102")
        job = dict(ci.job, id=102, run_attempt=2, conclusion="success", completed_at=check["completed_at"],
                   check_run_url="https://api.github.com/repos/o/r/check-runs/98")
        state.runs[:] = [rerun]
        state.attempts.update({(50, 1): dict(ci.run), (50, 2): rerun})
        state.jobs[50, 2] = [job]
        state.job_rows[102] = job
        state.checks[:] = [ci.check, check]

    def external_fails():
        # Another GitHub App's check completes red; it is not an Actions job.
        state.checks.append({
            "id": 77, "head_sha": HEAD, "name": "codecov/patch", "status": "completed", "conclusion": "failure",
            "completed_at": "2026-09-08T11:30:00Z", "details_url": "https://codecov.example.test/o/r/pull/42",
            "app": {"id": 254, "slug": "codecov"}, "check_suite": {"id": 9000},
        })

    def run_cancelled():
        # A new workflow run on the head, cancelled before starting any job.
        cancelled = dict(ci.run, id=60, workflow_id=9, run_number=30, check_suite_id=1060,
                         conclusion="cancelled", updated_at="2026-09-08T11:30:00Z")
        state.runs.append(cancelled)
        state.attempts[60, 1] = cancelled
        state.jobs[60, 1] = []

    def status_fails():
        state.statuses.append({"context": "deploy/preview", "state": "failure"})

    state.rerun_succeeds = rerun_succeeds
    state.external_fails = external_fails
    state.run_cancelled = run_cancelled
    state.status_fails = status_fails
    return state


def _followups(capsys):
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    return [event for event in events if event.get("event_type") == "pr_checks_completed"]


@pytest.mark.parametrize("author", ["bot", "contributor"])
@pytest.mark.parametrize("change", [
    "replaced", "replaced_infrastructure", "inconclusive", "external_failed", "run_cancelled", "status_failed",
])
def test_ci_followup_reobserves_after_bounded_log_read(ci, monkeypatch, capsys, author, change):
    state = _ci_followup_state(ci, monkeypatch, author)
    if change == "replaced_infrastructure":
        state.log = b"Error: toomanyrequests: HTTP 429 from the registry\n"
    state.during_log = {
        "inconclusive": lambda: setattr(state, "incomplete", True),
        "external_failed": state.external_fails, "run_cancelled": state.run_cancelled,
        "status_failed": state.status_fails,
    }.get(change, state.rerun_succeeds)

    _, cursor = poller._check_pr_ci_failures("o/r", SINCE, "test-token", "bot", {}, now=NOW)
    # The old job log stayed readable, but the verdict it would support is
    # obsolete or unproven: no review prompt, rerun request or marker.
    assert _followups(capsys) == [] and state.posts == []
    assert sum("--allow-escape-sequences" in call for call in ci.calls) == 1
    assert "42:review_ci" not in cursor

    state.incomplete = False
    _, cursor = poller._check_pr_ci_failures("o/r", SINCE, "test-token", "bot", cursor, now=NOW)
    followups = _followups(capsys)
    if change == "run_cancelled":
        # A cancellation is infrastructure attention, not a CI-only verdict.
        assert followups == [] and "42:review_ci" not in cursor
        return
    [followup] = followups
    if change in {"inconclusive", "external_failed", "status_failed"}:
        # Acted on only after a complete, unchanged re-observation.
        assert "Request changes naming failed checks" in followup["prompt"]
        assert sum("--allow-escape-sequences" in call for call in ci.calls) == 2
        if change == "external_failed":
            assert "codecov/patch" in followup["prompt"]
    else:
        assert "CI is green; approve without a full re-review" in followup["prompt"]
        assert state.posts == []
    assert cursor["42:review_ci"]["completed_reviews"] == [followup["delivery_key"]]


@pytest.mark.parametrize("owned", [True, False])
def test_ci_followup_unproven_observation_never_matches(monkeypatch, owned):
    # Two incomplete observations are not the same generation.
    monkeypatch.setattr(poller, "_gh_api", lambda *_a, **_k: None)
    generation = SimpleNamespace(review_version="v") if owned else None

    def unavailable(_endpoint):
        raise poller.PRRemediationDeferred("unavailable")

    monkeypatch.setattr(poller, "observe_remediation_ci", lambda *_a: SimpleNamespace(review_version=None))
    assert poller._ci_followup_snapshot(None, None, None) is None
    assert not poller._ci_followup_still_current("o/r", HEAD, "t", unavailable, generation, None)
