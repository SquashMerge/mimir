from __future__ import annotations

import asyncio
from datetime import UTC, datetime
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

pytest.importorskip("mimir_cultivate", reason="Worklink publication belongs to Cultivate")

from mimir.cli import main
from mimir_cultivate.worklink.claims import ChainlinkClaims, ClaimRecord
from mimir_cultivate.worklink.orchestrator import WorklinkError, _leaf_publication
from mimir_cultivate.worklink.publication_release import publication_release_path
from mimir_cultivate.worklink.run_state import WorklinkRunState, save_run_state

PR_URL = "https://github.com/example/project/pull/214"


@pytest.fixture
def release(tmp_path, monkeypatch):
    from mimir_cultivate.worklink import control, autonomy

    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    monkeypatch.setattr(autonomy, "chainlink_bin", lambda: "chainlink")
    evidence = tmp_path / "state/worklink/evidence/441-1.json"
    evidence.parent.mkdir(parents=True)
    # Release requires terminal evidence that names its own attempt (#2379, 5c1bc0122).
    evidence.write_text(json.dumps({"issue": 441, "attempt": 1, "status": "blocked", "pr_url": PR_URL}))
    forge = {
        "number": 214, "html_url": PR_URL, "state": "closed", "merged": False,
        "merged_at": None, "base": {"repo": {"full_name": "example/project"}, "ref": "main"},
    }
    calls = []
    controls = {"forge_error": None, "comment_error": False, "locks": []}

    def run(args):
        calls.append(list(args))
        if args == ["chainlink", "locks", "list", "--json"]:
            return subprocess.CompletedProcess(args, 0, json.dumps(controls["locks"]), "")
        if args == ["gh", "api", "repos/example/project/pulls/214"]:
            error = controls["forge_error"]
            if isinstance(error, Exception):
                raise error
            if error == "exit":
                return subprocess.CompletedProcess(args, 1, "", "forge unavailable")
            return subprocess.CompletedProcess(args, 0, error or json.dumps(forge), "")
        if args[:3] == ["chainlink", "issue", "comment"]:
            return subprocess.CompletedProcess(args, int(controls["comment_error"]), "", "")
        raise AssertionError(args)

    monkeypatch.setattr(control, "_runner", lambda *args: run)

    def invoke(*, issue=441, attempt=1, reason="Earlier PR conflicts with merged work"):
        with pytest.raises(SystemExit) as exc:
            main([
                "worklink", "release-publication", str(issue), "--attempt", str(attempt),
                "--reason", reason, "--home", str(tmp_path),
            ])
        return exc.value.code

    return invoke, evidence, forge, calls, controls


@pytest.mark.parametrize("status", ["blocked", "failed", "completed"])
def test_release_closed_unmerged_publication_is_audited(tmp_path, release, status):
    invoke, evidence, _, calls, _ = release
    evidence.write_text(json.dumps({"issue": 441, "attempt": 1, "status": status, "pr_url": PR_URL}))
    original = evidence.read_bytes()
    with pytest.raises(WorklinkError, match="publication already recorded"):
        with _leaf_publication(tmp_path, 441, 2):
            pytest.fail("unreleased publication passed")
    assert invoke() == 0
    record = json.loads(publication_release_path(tmp_path, evidence).read_text())
    assert record["issue_id"] == 441
    assert record["attempt"] == 1
    assert record["pr_url"] == PR_URL
    assert record["reason"] == "Earlier PR conflicts with merged work"
    assert datetime.fromisoformat(record["released_at"]).tzinfo is not None
    events = [json.loads(line) for line in (tmp_path / "logs/events.jsonl").read_text().splitlines()]
    event = next(e for e in events if e["type"] == "worklink_publication_released")
    assert all(event[k] == v for k, v in record.items())
    comment = next(c[-1] for c in calls if c[:3] == ["chainlink", "issue", "comment"])
    assert json.loads(comment.removeprefix("WORKLINK_PUBLICATION_RELEASED ")) == record
    assert evidence.read_bytes() == original
    assert ChainlinkClaims(agent_id="test", home_path=tmp_path).review_ready_evidence(441) is None
    with _leaf_publication(tmp_path, 441, 2):
        pass


@pytest.mark.parametrize("state,merged", [("open", False), ("closed", True)], ids=["open", "merged"])
def test_release_publication_refuses_open_or_merged(tmp_path, release, state, merged):
    invoke, evidence, forge, calls, _ = release
    forge.update(state=state, merged=merged)
    if merged:
        forge.update(merged_at="2026-11-26T21:00:00Z", merge_commit_sha="a" * 40)
    assert invoke() == 1
    assert not publication_release_path(tmp_path, evidence).exists()
    assert not any(c[:3] == ["chainlink", "issue", "comment"] for c in calls)
    with pytest.raises(WorklinkError, match="publication already recorded"):
        with _leaf_publication(tmp_path, 441, 2):
            pass


@pytest.mark.parametrize("error", [
    "exit", "invalid json", "[]", "{}", OSError("unreachable"),
    subprocess.TimeoutExpired("gh", 10),
])
def test_release_publication_forge_read_fails_closed(tmp_path, release, error):
    invoke, evidence, _, calls, controls = release
    controls["forge_error"] = error
    assert invoke() == 1
    assert not publication_release_path(tmp_path, evidence).exists()
    assert not any(c[:3] == ["chainlink", "issue", "comment"] for c in calls)


@pytest.mark.parametrize("field,value", [
    ("state", None), ("merged", None), ("merged", "false"),
    ("html_url", "https://github.com/other/project/pull/214"), ("number", 215),
])
def test_release_publication_invalid_forge_state(tmp_path, release, field, value):
    invoke, evidence, forge, _, _ = release
    forge[field] = value
    assert invoke() == 1
    assert not publication_release_path(tmp_path, evidence).exists()


def test_release_publication_refuses_running_attempt(tmp_path, release):
    invoke, evidence, _, calls, _ = release
    save_run_state(tmp_path, WorklinkRunState(
        issue_id=441, attempt=2, backend="fake", compute_name="local_subprocess",
        handle_substrate="local_subprocess", handle_identifier=str(os.getpid()),
        branch="worklink/441-2", base_ref="main", local_base="main",
        repo=str(tmp_path), repo_url="", test_command=None,
        started_at=datetime.now(UTC).isoformat(),
    ))
    assert invoke() == 1
    assert not publication_release_path(tmp_path, evidence).exists()
    assert calls == []


@pytest.mark.parametrize("locks", [[{"issue_id": 441}], {"locks": None}])
def test_release_publication_refuses_active_or_unknown_claim(tmp_path, release, locks):
    invoke, evidence, _, _, controls = release
    controls["locks"] = locks
    assert invoke() == 1
    assert not publication_release_path(tmp_path, evidence).exists()


@pytest.mark.parametrize("failure", ["event", "comment", "write"])
def test_release_publication_requires_audit_and_durable_record(tmp_path, monkeypatch, capsys, release, failure):
    """The audit precedes the ledger commit, and the ledger commit is the release (#2379 D5).

    A failed audit refuses with nothing committed. A failed write of the
    derived release marker after the commit is a warning on a successful
    release: readers already honor the ledger, and a retry writes the marker.
    """
    import mimir._atomic as atomic
    import mimir_cultivate.commands as commands
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    invoke, evidence, _, calls, controls = release
    evidence.write_text(json.dumps({"issue": 441, "attempt": 1, "status": "completed", "pr_url": PR_URL}))
    claims = ChainlinkClaims(agent_id="test", home_path=tmp_path)
    assert claims.review_ready_evidence(441) is not None
    marker = publication_release_path(tmp_path, evidence)

    def fail(*args, **kwargs):
        raise OSError("audit unavailable")

    with monkeypatch.context() as patch:
        if failure == "event":
            patch.setattr(commands, "log_durable_event_sync", fail)
        elif failure == "comment":
            controls["comment_error"] = True
        else:
            patch.setattr(atomic, "atomic_write_json", fail)
        code = invoke()
    released = read_pr_ledger(tmp_path)["publication_releases"]
    if failure != "write":
        assert code == 1
        assert "release-publication refused" in capsys.readouterr().err
        assert released == {} and not marker.exists()
        assert claims.review_ready_evidence(441) is not None
        with pytest.raises(WorklinkError, match="publication already recorded"):
            with _leaf_publication(tmp_path, 441, 2):
                pass
        return
    assert code == 0
    output = capsys.readouterr()
    assert "worklink #441 attempt 1: publication released" in output.out
    assert f"release-publication warning: release marker {marker} was not written" in output.err
    assert "rerun the same command" in output.err
    # The ledger committed and finished the release; only the marker is missing.
    assert released["441/1"]["pr_url"] == PR_URL and released["441/1"]["retired"] is True
    assert not marker.exists()
    assert claims.review_ready_evidence(441) is None
    with _leaf_publication(tmp_path, 441, 2):
        pass
    # A retry completes the derived marker from the committed record, idempotently.
    assert invoke() == 0
    assert "warning" not in capsys.readouterr().err
    record = json.loads(marker.read_text())
    assert record == {key: released["441/1"][key]
                      for key in ("issue_id", "attempt", "pr_url", "reason", "released_at")}
    assert invoke() == 0
    assert json.loads(marker.read_text()) == record
    # The marker is derived: a retry restores it from the committed record.
    marker.write_text(json.dumps({**record, "pr_url": "https://github.com/example/project/pull/999"}))
    assert invoke() == 0
    assert json.loads(marker.read_text()) == record
    assert len([c for c in calls if c[:3] == ["chainlink", "issue", "comment"]]) == 1


def test_release_readers_follow_the_ledger_not_the_marker(tmp_path, release):
    """The derived marker is neither required nor sufficient for a release (#2379 D5)."""
    from mimir_cultivate.worklink.publication_release import publication_is_released

    invoke, evidence, _, _, _ = release
    evidence.write_text(json.dumps({"issue": 441, "attempt": 1, "status": "completed", "pr_url": PR_URL}))
    claims = ChainlinkClaims(agent_id="test", home_path=tmp_path)
    marker = publication_release_path(tmp_path, evidence)
    marker.parent.mkdir(parents=True)
    marker.write_text(json.dumps({"issue_id": 441, "attempt": 1, "pr_url": PR_URL, "reason": "unaudited",
                                  "released_at": "2026-12-15T00:00:00+00:00"}))
    assert not publication_is_released(tmp_path, evidence, PR_URL)
    assert claims.review_ready_evidence(441) is not None
    with pytest.raises(WorklinkError, match="publication already recorded"):
        with _leaf_publication(tmp_path, 441, 2):
            pass
    marker.unlink()
    assert invoke() == 0
    marker.unlink()
    assert publication_is_released(tmp_path, evidence, PR_URL)
    assert not publication_is_released(tmp_path, evidence, "https://github.com/example/project/pull/215")
    assert not publication_is_released(tmp_path, evidence.with_name("441-2.json"), PR_URL)
    assert claims.review_ready_evidence(441) is None
    with _leaf_publication(tmp_path, 441, 2):
        pass
    # An unreadable ledger is not evidence of a release.
    from mimir_cultivate.worklink import pr_ownership as ownership

    (ownership.pr_control_directory(tmp_path) / ownership.LEDGER).write_text("{")
    assert not publication_is_released(tmp_path, evidence, PR_URL)
    assert claims.review_ready_evidence(441) is not None


def test_committed_ledger_read_verifies_the_held_lock(tmp_path, release):
    """Reading through the held lock still refuses a lock file replaced underneath it."""
    from mimir_cultivate.worklink import pr_ownership as ownership
    from mimir_cultivate.worklink.publication_release import publication_is_released

    invoke, evidence, _, _, _ = release
    assert invoke() == 0
    with ownership.protected_pr_lock(tmp_path) as files:
        assert publication_is_released(tmp_path, evidence, PR_URL)
        lock = files.directory / ownership._LOCK
        lock.unlink()
        lock.write_text("")
        assert not publication_is_released(tmp_path, evidence, PR_URL)


def test_committed_release_is_read_under_the_held_ledger_lock(tmp_path, release):
    """Ordinary admission runs the tracker claim, and with it this reader, under the ledger lock.

    The reader must use the lock its own context holds rather than wait on it,
    and only for the same ledger. A child process bounds a self-deadlock.
    """
    from tests.timing import SUBPROCESS_HANG_GUARD_SECONDS

    invoke, evidence, _, _, _ = release
    evidence.write_text(json.dumps({"issue": 441, "attempt": 1, "status": "completed", "pr_url": PR_URL}))
    assert invoke() == 0
    publication_release_path(tmp_path, evidence).unlink()
    other = tmp_path / "other-home"
    other.mkdir()
    script = "\n".join([
        "import sys",
        "from pathlib import Path",
        "from mimir_cultivate.worklink.claims import ChainlinkClaims",
        "from mimir_cultivate.worklink.pr_ownership import protected_pr_lock",
        "home, other = Path(sys.argv[1]), Path(sys.argv[2])",
        "claims = ChainlinkClaims(agent_id='test', home_path=home)",
        "with protected_pr_lock(home):",
        "    print(claims.review_ready_evidence(441))",
        "with protected_pr_lock(other):",
        "    print(claims.review_ready_evidence(441))",
    ])
    child = subprocess.run([sys.executable, "-c", script, str(tmp_path), str(other)],
                           capture_output=True, text=True, timeout=SUBPROCESS_HANG_GUARD_SECONDS)
    assert child.returncode == 0, child.stderr
    assert child.stdout.split() == ["None", "None"]


@pytest.mark.usefixtures("authorized_fake_backend_gate")
def test_marker_write_failure_next_attempt_publishes_once(tmp_path, monkeypatch, release):
    """With the marker missing, admission and the publication fence both honor the ledger."""
    import mimir._atomic as atomic

    invoke, evidence, _, _, _ = release
    evidence.write_text(json.dumps({"issue": 441, "attempt": 1, "status": "completed", "pr_url": PR_URL}))

    def fail(*args, **kwargs):
        raise OSError("marker storage unavailable")

    with monkeypatch.context() as patch:
        patch.setattr(atomic, "atomic_write_json", fail)
        assert invoke() == 0
    assert not publication_release_path(tmp_path, evidence).exists()
    _assert_next_attempt_publishes_once(tmp_path, monkeypatch)


@pytest.mark.parametrize("payload", [
    {"status": "running", "pr_url": PR_URL}, {}, [], {"status": "blocked"},
    {"status": "blocked", "pr_url": "https://evil.invalid/pull/214"},
    {"issue": 441, "attempt": 2, "status": "blocked", "pr_url": PR_URL},
])
def test_release_publication_requires_terminal_pr_evidence(tmp_path, release, payload):
    invoke, evidence, _, _, _ = release
    evidence.write_text(json.dumps(payload))
    assert invoke() == 1
    assert not publication_release_path(tmp_path, evidence).exists()


@pytest.mark.parametrize("issue,attempt,reason", [(0, 1, "reason"), (441, 0, "reason"), (441, 1, " ")])
def test_release_publication_requires_explicit_identity_and_reason(release, issue, attempt, reason):
    invoke, _, _, calls, _ = release
    assert invoke(issue=issue, attempt=attempt, reason=reason) == 1
    assert calls == []


@pytest.mark.parametrize("marker", ["{", "[]", "{}", '{"pr_url":"https://github.com/example/project/pull/999"}'])
def test_release_publication_invalid_marker_does_not_release(tmp_path, release, marker):
    _, evidence, _, _, _ = release
    path = publication_release_path(tmp_path, evidence)
    path.parent.mkdir(parents=True)
    path.write_text(marker)
    with pytest.raises(WorklinkError, match="publication already recorded"):
        with _leaf_publication(tmp_path, 441, 2):
            pass


def test_release_publication_does_not_cover_other_attempt(tmp_path, release):
    invoke, evidence, _, _, _ = release
    assert invoke() == 0
    evidence.with_name("441-2.json").write_bytes(evidence.read_bytes())
    with pytest.raises(WorklinkError, match="publication already recorded"):
        with _leaf_publication(tmp_path, 441, 3):
            pass


def test_release_publication_retained_intent_is_unchanged(tmp_path, release):
    invoke, _, _, _, _ = release
    path = tmp_path / "state/worklink/publications/441.json"
    path.parent.mkdir(parents=True)
    path.write_text('{"issue":441,"attempt":1}')
    original = path.read_bytes()
    assert invoke() == 0
    assert path.read_bytes() == original
    # #2379 (b02414ba5) refuses an existing marker before preparing an intent.
    with pytest.raises(WorklinkError, match="unreconciled ordinary publication marker"):
        with _leaf_publication(tmp_path, 441, 2):
            pass


@pytest.mark.usefixtures("authorized_fake_backend_gate")
def test_released_publication_next_attempt_publishes(tmp_path, monkeypatch, release):
    invoke, _, _, _, _ = release
    assert invoke() == 0
    _assert_next_attempt_publishes_once(tmp_path, monkeypatch)


def _assert_next_attempt_publishes_once(tmp_path, monkeypatch):
    from tests.test_worklink_orchestrator import (
        ISSUE_JSON, TRACKER_LOCK_CLAIMANT, FakeBackend, _launching_registry, _orchestrator_runner,
    )
    from mimir_cultivate.worklink import daemon_health
    from mimir_cultivate.worklink.orchestrator import WorklinkRunner

    monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(tmp_path / ".worklink"))
    # The orchestrator fakes' tracker identity (#2379 binds admission to it).
    monkeypatch.setenv("MIMIR_WORKLINK_AGENT_ID", TRACKER_LOCK_CLAIMANT)
    monkeypatch.setattr(daemon_health, "daemon_health", lambda env: {"ok": True})
    repo = tmp_path / "repo"
    issue = json.loads(ISSUE_JSON)
    issue["comments"] = [ClaimRecord(
        441, 1, "earlier", datetime(2020, 1, 1, tzinfo=UTC),
    ).to_comment()]
    calls, runner = _orchestrator_runner(
        repo, tmp_path / ".worklink/repo/441-2", issue_json=json.dumps(issue),
    )
    # A builder compute that launches: publication needs a committed worker handoff.
    registry = _launching_registry()
    registry.register(FakeBackend())
    result = asyncio.run(WorklinkRunner(
        home=tmp_path, repo=repo, runner=runner, registry=registry,
    ).run(441, backend_name="fake", test_command="echo ok"))
    assert result.status == "completed", result.reason
    assert result.attempt == 2
    assert sum(c[:3] == ["gh", "pr", "create"] for c in calls if isinstance(c, list)) == 1


# -- #2379 D1: --no-pr releases a sent PR request that GitHub shows opened no PR ---------------------

NO_PR_BRANCH = "worklink/441-1"
NO_PR_CLAIM = ClaimRecord(441, 1, "earlier", datetime(2020, 1, 1, tzinfo=UTC))


@pytest.fixture
def no_pr_release(tmp_path, monkeypatch):
    """A sent leaf PR request whose outcome is unknown, fenced by its protected pending open."""
    from dataclasses import replace
    from mimir_cultivate.worklink import autonomy, control
    from mimir_cultivate.worklink import pr_ownership as ownership
    from mimir_cultivate.worklink.run_state import process_start_ticks

    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    monkeypatch.setattr(autonomy, "chainlink_bin", lambda: "chainlink")
    evidence = tmp_path / "state/worklink/evidence/441-1.json"
    evidence.parent.mkdir(parents=True)
    # The failed request recorded no PR: its evidence does not fence the retry.
    evidence.write_text(json.dumps({"issue": 441, "attempt": 1, "status": "failed", "pr_url": None}))
    # The original controller is gone: its PID now names a different process.
    state = WorklinkRunState(
        issue_id=441, attempt=1, backend="fake", compute_name="local_subprocess",
        handle_substrate="controller", handle_identifier=str(os.getpid()),
        process_start_ticks=(process_start_ticks(os.getpid()) or 0) + 1,
        branch=NO_PR_BRANCH, base_ref="main", local_base="main",
        repo=str(tmp_path / "repo"), repo_url="", test_command=None,
        started_at=datetime(2020, 1, 1, tzinfo=UTC).isoformat(), phase="ci_wait",
    )
    ownership.begin_leaf_publication(
        tmp_path, "example/project", NO_PR_BRANCH, 441, 1, head_repo="example/project",
        recovery={"state": state.to_json(), "claim": NO_PR_CLAIM.to_comment()},
    )
    ownership.set_leaf_open_stage(tmp_path, 441, 1, "sending")
    pointer = replace(state, phase="claiming", ci_deadline_at=None)
    save_run_state(tmp_path, pointer)
    marker = tmp_path / "state/worklink/publications/441.json"
    marker.parent.mkdir(parents=True)
    marker.write_text('{"issue":441,"attempt":1}')
    calls = []
    controls = {"locks": [], "pulls": [[]], "pulls_error": None, "user_error": False,
                "comments": [NO_PR_CLAIM.to_comment()], "comment_error": False}

    def run(args, **_):
        calls.append(list(args))
        if args == ["chainlink", "locks", "list", "--json"]:
            return subprocess.CompletedProcess(args, 0, json.dumps(controls["locks"]), "")
        if args == ["chainlink", "issue", "show", "441", "--json"]:
            payload = {"id": 441, "labels": [], "comments": controls["comments"]}
            return subprocess.CompletedProcess(args, 0, json.dumps(payload), "")
        if args == ["gh", "api", "user"]:
            if controls["user_error"]:
                return subprocess.CompletedProcess(args, 1, "", "gh: authentication required")
            return subprocess.CompletedProcess(args, 0, '{"login":"worklink-bot"}', "")
        if args[:2] == ["gh", "api"] and args[2].startswith("repos/example/project/pulls?"):
            assert "state=all" in args[2] and "head=example%3Aworklink%2F441-1" in args[2]
            assert args[3:] == ["--paginate", "--slurp"]
            error = controls["pulls_error"]
            if isinstance(error, Exception):
                raise error
            if error == "exit":
                return subprocess.CompletedProcess(args, 1, "", "forge unavailable")
            return subprocess.CompletedProcess(args, 0, error or json.dumps(controls["pulls"]), "")
        if args[:3] == ["chainlink", "issue", "comment"]:
            return subprocess.CompletedProcess(args, int(controls["comment_error"]), "", "")
        raise AssertionError(args)

    monkeypatch.setattr(control, "_runner", lambda *args: run)

    def invoke(*flags, attempt=1):
        with pytest.raises(SystemExit) as exc:
            main([
                "worklink", "release-publication", "441", "--attempt", str(attempt), "--no-pr",
                "--reason", "GitHub lists no PR for the failed request", "--home", str(tmp_path), *flags,
            ])
        return exc.value.code

    return invoke, marker, pointer, calls, controls


def _assert_still_fenced(tmp_path, marker, calls):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger
    from mimir_cultivate.worklink.run_state import load_run_state

    assert read_pr_ledger(tmp_path)["pending_leaves"]["441/1"]["open_stage"] == "sending"
    assert marker.exists()
    assert load_run_state(tmp_path, 441) is not None
    assert not any(c[:3] == ["chainlink", "issue", "comment"] for c in calls)
    events = tmp_path / "logs/events.jsonl"
    assert not events.exists() or "worklink_publication_released" not in events.read_text()


def test_no_pr_release_discards_exact_pending_open_with_audit(tmp_path, monkeypatch, no_pr_release):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger
    from mimir_cultivate.worklink.run_state import load_run_state

    invoke, marker, _, calls, _ = no_pr_release
    assert invoke() == 0
    ledger = read_pr_ledger(tmp_path)
    assert ledger["pending_leaves"] == {} and ledger["publication_releases"] == {}
    assert not marker.exists()
    assert load_run_state(tmp_path, 441) is None
    [comment] = [c[-1] for c in calls if c[:3] == ["chainlink", "issue", "comment"]]
    record = json.loads(comment.removeprefix("WORKLINK_PUBLICATION_RELEASED "))
    assert record == {
        "issue_id": 441, "attempt": 1, "pr_url": None, "no_pr": True,
        "repository": "example/project", "head_repo": "example/project",
        "head_ref": f"refs/heads/{NO_PR_BRANCH}", "reason": "GitHub lists no PR for the failed request",
        "released_at": record["released_at"],
    }
    assert datetime.fromisoformat(record["released_at"]).tzinfo is not None
    events = [json.loads(line) for line in (tmp_path / "logs/events.jsonl").read_text().splitlines()]
    event = next(e for e in events if e["type"] == "worklink_publication_released")
    assert all(event[k] == v for k, v in record.items())
    # The provider lookup precedes every effect.
    first_effect = next(i for i, c in enumerate(calls) if c[:3] == ["chainlink", "issue", "comment"])
    assert any(c[:2] == ["gh", "api"] and "pulls?" in c[2] for c in calls[:first_effect])
    # A retry finds nothing pending and changes nothing.
    assert invoke() == 1
    assert len([c for c in calls if c[:3] == ["chainlink", "issue", "comment"]]) == 1


@pytest.mark.usefixtures("authorized_fake_backend_gate")
def test_no_pr_release_next_attempt_publishes_once(tmp_path, monkeypatch, no_pr_release):
    invoke, _, _, _, _ = no_pr_release
    with pytest.raises(WorklinkError, match="unreconciled ordinary publication marker"):
        with _leaf_publication(tmp_path, 441, 2):
            pass
    assert invoke() == 0
    _assert_next_attempt_publishes_once(tmp_path, monkeypatch)


@pytest.mark.parametrize("state,merged", [
    ("open", False), ("closed", False), ("closed", True),
], ids=["open", "closed-unmerged", "merged"])
@pytest.mark.parametrize("identity", ["exact", "foreign"])
def test_no_pr_release_refuses_any_listed_pr(tmp_path, no_pr_release, state, merged, identity):
    invoke, marker, _, calls, controls = no_pr_release
    pr = {
        "number": 214, "state": state, "merged": merged, "user": {"login": "worklink-bot"},
        "head": {"repo": {"full_name": "example/project"}, "ref": NO_PR_BRANCH,
                 "sha": ("b" if identity == "foreign" else "a") * 40},
        "base": {"repo": {"full_name": "example/project"}, "ref": "main"},
    }
    # A later page alone may list it.
    controls["pulls"] = [[], [pr]] if identity == "foreign" else [[pr]]
    assert invoke() == 1
    _assert_still_fenced(tmp_path, marker, calls)


@pytest.mark.parametrize("error", [
    "exit", "invalid json", "[]", "[{}]", '{"message":"Not Found"}', "user",
    OSError("unreachable"), subprocess.TimeoutExpired("gh", 60),
])
def test_no_pr_release_refuses_unreadable_listing(tmp_path, no_pr_release, error):
    invoke, marker, _, calls, controls = no_pr_release
    if error == "user":
        controls["user_error"] = True
    else:
        controls["pulls_error"] = error
    assert invoke() == 1
    _assert_still_fenced(tmp_path, marker, calls)


@pytest.mark.parametrize("liveness", [
    "lock", "unknown-locks", "live-pointer", "session", "recovered-session", "other-pointer", "newer-claim",
    "open-lock", "issue-lease",
])
def test_no_pr_release_refuses_live_claim(tmp_path, no_pr_release, liveness):
    from dataclasses import replace
    from mimir_cultivate.worklink import pr_ownership as ownership
    from mimir_cultivate.worklink.factory_state import factory_issue_resource_lock
    from mimir_cultivate.worklink.run_state import process_start_ticks

    invoke, marker, pointer, calls, controls = no_pr_release
    if liveness == "lock":
        controls["locks"] = [{"issue_id": 441}]
    elif liveness == "unknown-locks":
        controls["locks"] = {"locks": None}
    elif liveness == "live-pointer":
        save_run_state(tmp_path, replace(pointer, handle_substrate="local_subprocess",
                                         handle_identifier=str(os.getpid()),
                                         process_start_ticks=process_start_ticks(os.getpid())))
    elif liveness == "session":
        save_run_state(tmp_path, replace(pointer, opencode_session_id="ses_retained", launch_generation="g1"))
    elif liveness == "recovered-session":
        # Even the request's own pointer is not quiescent while it names a session.
        session = {"opencode_session_id": "ses_retained", "launch_generation": "g1"}
        with ownership.pr_ledger_transaction(tmp_path) as ledger:
            ledger["pending_leaves"]["441/1"]["recovery"]["state"].update(session)
        save_run_state(tmp_path, replace(pointer, **session))
    elif liveness == "other-pointer":
        save_run_state(tmp_path, replace(pointer, attempt=2, branch="worklink/441-2"))
    elif liveness == "newer-claim":
        controls["comments"].append(ClaimRecord(441, 2, "later", datetime(2021, 1, 1, tzinfo=UTC)).to_comment())
    if liveness == "open-lock":
        # A controller, or an inherited gh process, may still be sending the request.
        with ownership.leaf_provider_open_lock(tmp_path, 441):
            assert invoke() == 1
    elif liveness == "issue-lease":
        with factory_issue_resource_lock(tmp_path, 441) as acquired:
            assert acquired
            assert invoke() == 1
    else:
        assert invoke() == 1
    _assert_still_fenced(tmp_path, marker, calls)
    assert not any(c[:2] == ["gh", "api"] and "pulls?" in c[2] for c in calls)


@pytest.mark.parametrize("case,refusal", [
    ("unsent", "requires a sent PR request"),
    ("not-started", "requires a sent PR request"),
    ("no-recovery", "requires a sent PR request"),
    ("state-attempt", "pending publication claim differs from requested attempt"),
    ("no-pending", "no pending leaf PR request"),
    ("bound", "no pending leaf PR request"),
    ("other-attempt", "ordinary publication marker differs from protected attempt"),
    ("marker", ""),
    ("comment", "Chainlink release comment failed"),
])
def test_no_pr_release_refuses_other_publication_states(tmp_path, capsys, no_pr_release, case, refusal):
    from mimir_cultivate.worklink import pr_ownership as ownership
    from mimir_cultivate.worklink.run_state import run_state_path

    invoke, marker, _, calls, controls = no_pr_release
    attempt = 1
    if case in {"unsent", "not-started", "no-recovery", "state-attempt"}:
        with ownership.pr_ledger_transaction(tmp_path) as ledger:
            pending = ledger["pending_leaves"]["441/1"]
            if case == "unsent":
                # Recovery itself retires a request that was never sent.
                pending["open_stage"] = "prepared"
            elif case == "not-started":
                pending["not_started"] = True
            elif case == "no-recovery":
                pending["recovery"] = None
            else:
                # No retained pointer is left to contradict the recorded state.
                pending["recovery"]["state"]["attempt"] = 2
                run_state_path(tmp_path, 441).unlink()
    elif case == "no-pending":
        attempt = 2
    elif case == "other-attempt":
        marker.write_text('{"issue":441,"attempt":2}')
    elif case == "bound":
        ownership.bind_leaf_publication(tmp_path, 441, 1, "https://github.com/example/project/pull/214")
    elif case == "marker":
        marker.write_text("{corrupt")
    else:
        controls["comment_error"] = True
    assert invoke(attempt=attempt) == 1
    assert refusal in capsys.readouterr().err
    ledger = ownership.read_pr_ledger(tmp_path)
    assert "441/1" in ledger["leaf_bindings" if case == "bound" else "pending_leaves"]
    if case == "comment":
        # Nothing committed: the derived marker is gone but the pending open
        # still fences; a retry, once the tracker accepts the audit, completes.
        assert not marker.exists()
        controls["comment_error"] = False
        assert invoke() == 0
        assert ownership.read_pr_ledger(tmp_path)["pending_leaves"] == {}
    else:
        assert marker.exists()
        assert not any(c[:3] == ["chainlink", "issue", "comment"] for c in calls)


def test_no_pr_release_is_exclusive_of_ci_release(tmp_path, no_pr_release, capsys):
    invoke, marker, _, calls, _ = no_pr_release
    assert invoke("--from-ci-wait") == 2
    assert "not allowed with argument" in capsys.readouterr().err
    _assert_still_fenced(tmp_path, marker, calls)


def test_no_pr_discard_requires_the_exact_pending_open(tmp_path, no_pr_release):
    from mimir_cultivate.worklink import pr_ownership as ownership

    state = ownership.read_pr_ledger(tmp_path)
    pending = dict(state["pending_leaves"]["441/1"])
    with pytest.raises(ownership.PRControlError, match="differs from the verified no-PR release"):
        ownership.discard_unopened_leaf_open(state, 441, 1, {**pending, "open_stage": "prepared"})
    with pytest.raises(ownership.PRControlError, match="differs from the verified no-PR release"):
        ownership.discard_unopened_leaf_open(state, 441, 2, pending)
    state["leaf_bindings"]["441/1"] = {"key": "example/project#214", "checkpoint": None}
    with pytest.raises(ownership.PRControlError, match="differs from the verified no-PR release"):
        ownership.discard_unopened_leaf_open(state, 441, 1, pending)
    del state["leaf_bindings"]["441/1"]
    ownership.discard_unopened_leaf_open(state, 441, 1, pending)
    assert state["pending_leaves"] == {}
