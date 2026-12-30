"""Cultivate's repository operations must remain independent of core wrappers."""

from __future__ import annotations

import ast
import asyncio
from contextlib import ExitStack
from dataclasses import replace
from datetime import UTC, datetime, timedelta
import errno
import fcntl
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import threading
import time
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from langchain_core.messages import ToolMessage

from mimir_cultivate import repository
from mimir.contained_snapshot import SnapshotSourceChanged, SnapshotUnreadableEntry
from mimir._context import get_current_turn, reset_current_turn, set_current_turn
from mimir_cultivate.policy import RepoPRAction, RepoPRScopeRegistry, RepoReviewState, _REVIEW_ACTIONS
from mimir.plugins.manager import load_plugins
from mimir.tools.budget_gate import BudgetGateMiddleware
from tests.test_budget_gate_and_alias import (
    _ifc_turn, _make_request, _repo_granted_auth, _untainted_ifc_auth,
)
from tests.test_repo_tools import (
    _configure_test_suites, _configure_worklink_test, _fixture_git_env,
    _git, _history_runtime, _lineage_turn, _repo_scope_and_state, _test_checkout_factory,
)
from tests.lease_attestation_helper import assert_lease_attested
from tests.timing import HANG_GUARD_SECONDS


@pytest.mark.parametrize("args, stderr, transport", [
    (["git", "-C", "/x", "fetch", "--no-tags", "origin", "main"],
     "fatal: unable to access 'https://github.com/o/r/': Could not resolve host: github.com", True),
    (["git", "-C", "/x", "fetch", "--no-tags", "origin", "main"],
     "error: RPC failed; HTTP 503 curl 22 The requested URL returned error: 503", True),
    (["git", "-C", "/x", "fetch", "--no-tags", "origin", "main"],
     "fatal: couldn't find remote ref refs/pull/9/head", False),
    (["git", "-C", "/x", "rev-parse", "--verify", "HEAD"],
     "fatal: Could not resolve host: github.com", False),
])
def test_git_fetch_transport_failures_are_typed(args, stderr, transport) -> None:
    from mimir._provider_errors import TransientTransportError

    def runner(_args):
        return subprocess.CompletedProcess(_args, 128, stdout="", stderr=stderr)

    with pytest.raises(RuntimeError) as raised:
        repository._run(runner, args, "fetch failed")
    assert isinstance(raised.value, TransientTransportError) is transport
    assert isinstance(raised.value, repository.GitTransportError) is transport


@pytest.mark.parametrize("test_path,modules,action", [
    ("tests/test_viability.py", ("mimir/viability.py",), "report"),
    ("tracked.txt", ("mimir/viability.py",), "remediate"),
    ("tests/test_viability.py", ("tracked.txt",), "remediate"),
])
def test_ci_failure_scope_reports_unrelated_and_remediates_related(
    tmp_path, test_path, modules, action,
):
    _, _, scope, state = _repo_scope_and_state(tmp_path, event_type="pr_ci_failure")
    lease = state.checkout_lease
    # A local draft cannot manufacture relevance; nor can a path filter hide it.
    (lease.path / "tests").mkdir()
    (lease.path / "tests/test_viability.py").write_text("unrelated draft\n")
    before = _git(lease.path, "status", "--porcelain=v1")
    from mimir.plugins.core import policy_scope
    with policy_scope(load_plugins(enable="cultivate").policy):
        result = repository.RepoGitTools(state).execute(
            repository.GitDiff("base", ("not-in-pr.txt",), test_path, modules),
        )
    assert result.ok
    decision = json.loads(result.stdout)
    assert decision["action"] == action
    assert decision["edit_allowed"] is (action == "remediate")
    assert result.code == ("ci_failure_related" if action == "remediate" else "ci_failure_unrelated")
    if action == "report":
        assert "pr_comment or operator escalation" in decision["guidance"]
        assert "leave the PR unchanged" in decision["guidance"]
    assert _git(lease.path, "status", "--porcelain=v1") == before


@pytest.mark.parametrize("entry", ["acquire", "recover"])
@pytest.mark.parametrize("legacy", [False, True])
def test_review_only_lease_edits_discarded_at_next_acquisition(tmp_path, monkeypatch, entry, legacy):
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "review-turn")
    # Grants, not an event-name heuristic, decide whether this is review-only.
    _, _, scope, state = _repo_scope_and_state(
        tmp_path, allowed_operations=_REVIEW_ACTIONS, pull_request_author="owner",
        base_files={"deleted.txt": b"keep\n", "renamed.txt": b"rename\n"},
    )
    lease = state.checkout_lease
    if legacy:
        metadata = lease.path / repository._METADATA
        raw = json.loads(metadata.read_text())
        raw.pop("last_turn_id")
        raw.pop("review_only")
        metadata.write_text(json.dumps(raw))
    (lease.path / "tracked.txt").write_text("staged review edit\n")
    _git(lease.path, "add", "tracked.txt")
    (lease.path / "tracked.txt").write_text("unstaged review edit\n")
    (lease.path / "deleted.txt").unlink()
    _git(lease.path, "mv", "renamed.txt", "new name.txt")
    (lease.path / " review\nnotes.txt").write_text("untracked review edit\n")
    (lease.path / "link").symlink_to("tracked.txt")
    events = []
    monkeypatch.setattr("mimir.event_logger.log_event_sync", lambda kind, **kw: events.append((kind, kw)))
    def unavailable(*_):
        pytest.fail("review edits must not depend on draft archival")
    monkeypatch.setattr(repository, "_archive_prior_turn_draft", unavailable)
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "next-review-turn")
    run = lambda args: subprocess.run(args, capture_output=True, text=True, env=_fixture_git_env())
    if legacy:
        # Since #2379 a lease without the review marker (pre-upgrade metadata)
        # is never adopted by a review scope: in-flight legacy work defers
        # rather than importing authority. The next review turn still sees no
        # prior edits: acquisition allocates a fresh exact checkout, and
        # recovery of the unmarked lease refuses.
        if entry == "acquire":
            fresh, candidates = repository.acquire_pr_checkout_lease(
                scope, owner=scope.principal, lease_root=lease.lease_root,
                review_state=state, runner=run,
            )
            assert candidates == () and fresh.path != lease.path and fresh.review_only
            assert _git(fresh.path, "status", "--porcelain=v1") == ""
            assert _git(fresh.path, "rev-parse", "HEAD") == scope.observed_head_sha
            assert (fresh.path / "tracked.txt").read_text() == "pull request\n"
        else:
            with pytest.raises(RuntimeError, match="scope mismatch"):
                repository.recover_pr_checkout_lease(
                    lease.path, scope, owner=scope.principal, lease_root=lease.lease_root,
                    review_state=state, runner=run,
                )
        # The unmarked lease itself is left untouched for its own owner.
        assert (lease.path / "tracked.txt").read_text() == "unstaged review edit\n"
        return
    if entry == "acquire":
        resumed, candidates = repository.acquire_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=lease.lease_root,
            review_state=state, runner=run,
        )
        assert candidates == ()
    else:
        resumed = repository.recover_pr_checkout_lease(
            lease.path, scope, owner=scope.principal, lease_root=lease.lease_root,
            review_state=state, runner=run,
        )
    assert resumed.path == lease.path
    assert resumed.last_turn_id == "next-review-turn"
    assert resumed.recovery_id != lease.recovery_id
    assert _git(resumed.path, "status", "--porcelain=v1") == ""
    assert _git(resumed.path, "rev-parse", "HEAD") == scope.observed_head_sha
    assert (resumed.path / "tracked.txt").read_text() == "pull request\n"
    assert (resumed.path / "deleted.txt").read_text() == "keep\n"
    assert (resumed.path / "renamed.txt").read_text() == "rename\n"
    discarded, = [fields for kind, fields in events if kind == "pr_checkout_review_edits_discarded"]
    assert discarded == {
        "repository": scope.canonical_repo, "pull_request": scope.pr_number,
        "scope_id": scope.scope_id, "path": str(lease.path),
        "prior_turn_id": None if legacy else "review-turn",
        "paths": [" review\nnotes.txt", "deleted.txt", "link", "new name.txt", "renamed.txt", "tracked.txt"],
    }
    assert state.checkout_recovery_notices == []


@pytest.mark.parametrize("advance_head", [False, True])
def test_review_only_edits_discarded_across_scopes(tmp_path, monkeypatch, advance_head):
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "prior-review")
    _, source, scope, state = _repo_scope_and_state(tmp_path, allowed_operations=_REVIEW_ACTIONS)
    lease = state.checkout_lease
    (lease.path / "tracked.txt").write_text("abandoned review edit\n")
    if advance_head:
        (source / "tracked.txt").write_text("author's next revision\n")
        _git(source, "commit", "-am", "author revision")
        _git(source, "push", "origin", "HEAD:worklink/7")
        scope = replace(scope, observed_head_sha=_git(source, "rev-parse", "HEAD"))
    else:
        scope = replace(scope, event_type="pr_review_requested")
    assert scope.scope_id != lease.scope_id
    events = []
    monkeypatch.setattr("mimir.event_logger.log_event_sync", lambda kind, **kw: events.append((kind, kw)))
    monkeypatch.setattr(repository, "_observe_current_pr_head", lambda _: scope.observed_head_sha)
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "next-review")
    def unavailable(*_):
        pytest.fail("review-only scope changes must not require archival")
    monkeypatch.setattr(repository, "_archive_prior_turn_draft", unavailable)
    next_state = RepoReviewState(scope)
    run = lambda args: subprocess.run(args, capture_output=True, text=True, env=_fixture_git_env())
    resumed, _ = repository.acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=lease.lease_root, review_state=next_state, runner=run,
    )
    assert resumed.scope_id == scope.scope_id
    assert resumed.review_only is True
    assert _git(resumed.path, "status", "--porcelain=v1") == ""
    assert _git(resumed.path, "rev-parse", "HEAD") == scope.observed_head_sha
    discarded, = [fields for kind, fields in events if kind == "pr_checkout_review_edits_discarded"]
    assert discarded["paths"] == ["tracked.txt"]
    assert discarded["prior_turn_id"] == "prior-review"


@pytest.mark.parametrize("grant", [
    RepoPRAction.COMMIT.value, RepoPRAction.WRITE.value, RepoPRAction.PUSH.value, "no_review",
])
def test_non_review_only_lease_keeps_dirty_refusal(tmp_path, monkeypatch, grant):
    operations = (_REVIEW_ACTIONS - {RepoPRAction.PR_REVIEW.value}
                  if grant == "no_review" else _REVIEW_ACTIONS | {grant})
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "prior")
    _, _, scope, state = _repo_scope_and_state(tmp_path, allowed_operations=operations)
    lease = state.checkout_lease
    (lease.path / "tracked.txt").write_text("repair draft\n")
    metadata = (lease.path / repository._METADATA).read_bytes()
    events = []
    monkeypatch.setattr("mimir.event_logger.log_event_sync", lambda kind, **kw: events.append(kind))
    def unavailable(*_):
        raise OSError("archive store unavailable")
    monkeypatch.setattr(repository, "_archive_prior_turn_draft", unavailable)
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "next")
    run = lambda args: subprocess.run(args, capture_output=True, text=True, env=_fixture_git_env())
    with pytest.raises(repository.DirtyPRCheckoutLeaseRefusal) as caught:
        repository.acquire_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=lease.lease_root, runner=run,
        )
    assert caught.value.signal["reason"] == "dirty_lease_from_prior_turn"
    assert caught.value.signal["disposition"] == "operator_required"
    assert (lease.path / "tracked.txt").read_text() == "repair draft\n"
    assert (lease.path / repository._METADATA).read_bytes() == metadata
    assert "pr_checkout_review_edits_discarded" not in events


@pytest.mark.parametrize("failure", ["status", "cleanup"])
def test_review_only_discard_fails_closed(draft_disposal, failure):
    case = draft_disposal
    before = case.snapshot()
    def runner(args):
        if failure == "status" and "-z" in args:
            return subprocess.CompletedProcess(args, 1, stdout="", stderr="status unavailable")
        if failure == "cleanup" and args[3] in {"reset", "clean"}:
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
        return case.runner(args)
    with pytest.raises(RuntimeError, match=(
        "review checkout status inspection failed" if failure == "status"
        else "review checkout lease is not clean"
    )):
        repository._discard_review_edits(case.lease, case.scope, runner)
    assert case.snapshot() == before
    assert case.events == []
    if failure == "status":
        assert not any(command[0] in {"reset", "clean"} for command in case.commands)


def test_review_only_discard_never_resets_local_commits(draft_disposal):
    case = draft_disposal
    _git(case.lease.path, "-c", "user.name=test", "-c", "user.email=test@example.com",
         "-c", "commit.gpgSign=false", "commit", "-m", "stranded local commit")
    head = _git(case.lease.path, "rev-parse", "HEAD")
    assert head != case.scope.observed_head_sha
    repository._discard_review_edits(case.lease, case.scope, case.runner)
    assert _git(case.lease.path, "rev-parse", "HEAD") == head
    assert _git(case.lease.path, "status", "--porcelain=v1") == ""


@pytest.mark.parametrize("marker", [None, False, 1, "true"])
def test_review_scope_cannot_discard_another_scopes_repair_draft(draft_disposal, monkeypatch, marker):
    case = draft_disposal
    scope = replace(case.scope, allowed_operations=_REVIEW_ACTIONS)
    metadata = case.lease.path / repository._METADATA
    raw = json.loads(metadata.read_text())
    if marker is None:
        raw.pop("review_only")
    else:
        raw["review_only"] = marker
    metadata.write_text(json.dumps(raw))
    lease = repository._lease_from_recorded_metadata(case.lease.path, case.lease.lease_root)
    before = case.snapshot()
    def unavailable(*_):
        raise OSError("archive store unavailable")
    monkeypatch.setattr(repository, "_archive_prior_turn_draft", unavailable)
    with pytest.raises(repository.DirtyPRCheckoutLeaseRefusal):
        repository._dispose_prior_turn_draft(lease, scope, case.runner)
    assert case.snapshot() == before
    assert not any(command[0] in {"reset", "clean"} for command in case.commands)
    assert case.events == []


@pytest.mark.parametrize("dirty_kind", ["tracked", "staged", "untracked", "legacy", "no_context"])
@pytest.mark.parametrize("entry", ["acquire", "recover"])
def test_prior_turn_dirty_lease_refused_and_signalled(tmp_path, monkeypatch, dirty_kind, entry):
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "prior-turn-2193")
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    def unavailable(*_):
        raise OSError("archive store unavailable")
    monkeypatch.setattr(repository, "_archive_prior_turn_draft", unavailable)
    _, _, scope, state = _repo_scope_and_state(tmp_path)
    lease = state.checkout_lease
    metadata = lease.path / repository._METADATA
    if dirty_kind in {"legacy", "no_context"}:
        raw = json.loads(metadata.read_text())
        raw.pop("last_turn_id")
        metadata.write_text(json.dumps(raw))
    path = lease.path / ("draft.txt" if dirty_kind in {"untracked", "legacy"} else "tracked.txt")
    path.write_text("abandoned draft\n")
    if dirty_kind == "staged":
        _git(lease.path, "add", "tracked.txt")
    before = metadata.read_bytes()
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "next-turn-2193")
    if dirty_kind == "no_context":
        monkeypatch.setattr(repository, "_lease_turn_id", lambda: None)
    run = lambda args: subprocess.run(
        args, capture_output=True, text=True, env=_fixture_git_env(),
    )
    with pytest.raises(repository.DirtyPRCheckoutLeaseRefusal) as caught:
        if entry == "acquire":
            repository.acquire_pr_checkout_lease(
                scope, owner=scope.principal, lease_root=lease.lease_root, runner=run,
            )
        else:
            repository.recover_pr_checkout_lease(
                lease.path, scope, owner=scope.principal, lease_root=lease.lease_root, runner=run,
            )
    signal = caught.value.signal
    assert signal["reason"] == "dirty_lease_from_prior_turn"
    assert signal["prior_turn_id"] == (
        None if dirty_kind in {"legacy", "no_context"} else "prior-turn-2193"
    )
    assert signal["mutation_allowed"] is False
    assert signal["disposition"] == "operator_required"
    assert signal["path"] == str(lease.path)
    assert "dirty lease from prior turn" in signal["message"]
    assert path.read_text() == "abandoned draft\n"
    assert metadata.read_bytes() == before  # no renewal or authority attachment


@pytest.mark.parametrize("legacy", [False, True])
@pytest.mark.parametrize("entry", ["acquire", "recover"])
def test_prior_turn_draft_artifact_round_trip_and_next_mutation(tmp_path, monkeypatch, legacy, entry):
    import tarfile
    from mimir.models import AgentEvent
    from mimir.prompts import build_turn_prompt

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "old-draft-turn")
    _, _, scope, state = _repo_scope_and_state(tmp_path)
    lease = state.checkout_lease
    if legacy:
        metadata_path = lease.path / repository._METADATA
        raw = json.loads(metadata_path.read_text())
        raw.pop("last_turn_id")
        metadata_path.write_text(json.dumps(raw))
    tracked = lease.path / "tracked.txt"
    tracked.write_bytes(b"staged\0binary\xff\n")
    _git(lease.path, "add", "tracked.txt")
    staged = _git(lease.path, "write-tree")
    tracked.write_bytes(b"unstaged\0binary\xfe\n")
    (lease.path / "new staged.txt").write_text("staged addition\n")
    (lease.path / "new staged.txt").write_bytes(b"staged CRLF\r\nsecond\r\n")
    _git(lease.path, "add", "new staged.txt")
    staged = _git(lease.path, "write-tree")
    (lease.path / "new staged.txt").write_bytes(b"unstaged CRLF\r\nsecond\r\n")
    (lease.path / "untracked\nname.txt").write_bytes(b"untracked\0\xff")
    (lease.path / "link").symlink_to("tracked.txt")
    events = []
    monkeypatch.setattr("mimir.event_logger.log_event_sync", lambda kind, **kw: events.append((kind, kw)))
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "new-draft-turn")
    run = lambda args: subprocess.run(args, capture_output=True, text=True, env=_fixture_git_env())
    # OrbStack's 0000 umask must not make artifacts public, even transiently.
    old_umask = os.umask(0)
    try:
        if entry == "acquire":
            resumed, _ = repository.acquire_pr_checkout_lease(
                scope, owner=scope.principal, lease_root=lease.lease_root,
                review_state=state, runner=run,
            )
        else:
            resumed = repository.recover_pr_checkout_lease(
                lease.path, scope, owner=scope.principal, lease_root=lease.lease_root,
                review_state=state, runner=run,
            )
    finally:
        os.umask(old_umask)
    assert _git(resumed.path, "status", "--porcelain=v1") == ""
    assert _git(resumed.path, "rev-parse", "HEAD") == scope.observed_head_sha
    notice, = state.checkout_recovery_notices
    artifact = Path(notice["artifact"])
    assert artifact.is_relative_to(tmp_path / "state/pr-lease-drafts")
    assert artifact.stat().st_mode & 0o777 == 0o700
    assert artifact.parent.stat().st_mode & 0o777 == 0o700
    assert all(p.stat().st_mode & 0o777 == 0o600 for p in artifact.iterdir())
    metadata = json.loads((artifact / "metadata.json").read_text())
    assert metadata["prior_turn_id"] == (None if legacy else "old-draft-turn")
    assert metadata["lease_path"] == str(lease.path)
    assert metadata["head_sha"] == scope.observed_head_sha
    assert datetime.fromisoformat(metadata["timestamp"]).tzinfo is not None
    assert {kind for kind, _ in events} >= {
        "pr_checkout_prior_turn_draft_archived", "pr_checkout_prior_turn_draft_disposed",
    }
    prompt = build_turn_prompt(
        AgentEvent(trigger="poller", channel_id="test", content="review"),
        prechecked_pr_leases=[{
            "path": str(resumed.path), "head_sha": resumed.head_sha,
            "preserved_prior_work": state.checkout_recovery_notices,
        }],
    )
    assert str(artifact) in prompt and "prior_turn_draft_archived" in prompt
    # Prove the next scoped mutation works on a clean, newly bound lease.
    (resumed.path / "tracked.txt").write_text("new turn fix\n")
    from mimir.plugins.core import policy_scope
    with policy_scope(load_plugins(enable="cultivate").policy):
        result = repository.RepoGitTools(state).execute(repository.GitStage(("tracked.txt",)))
    assert result.ok, result
    _git(resumed.path, "reset", "--hard", scope.observed_head_sha)
    # Restore patches in order to retain the index/worktree distinction, not
    # merely the final text. Binary patches must retain their last newline.
    _git(resumed.path, "apply", "--index", str(artifact / "staged.patch"))
    assert _git(resumed.path, "write-tree") == staged
    _git(resumed.path, "apply", str(artifact / "worktree.patch"))
    assert tracked.read_bytes() == b"unstaged\0binary\xfe\n"
    assert (resumed.path / "new staged.txt").read_bytes() == b"unstaged CRLF\r\nsecond\r\n"
    with tarfile.open(artifact / "untracked.tar") as archive:
        assert archive.extractfile("untracked\nname.txt").read() == b"untracked\0\xff"
        assert archive.getmember("link").issym()
        archive.extractall(resumed.path, filter="data")
    assert (resumed.path / "link").is_symlink()
    assert (resumed.path / "untracked\nname.txt").read_bytes() == b"untracked\0\xff"
    _git(resumed.path, "bundle", "verify", str(artifact / "history.bundle"))


@pytest.fixture
def draft_disposal(tmp_path, monkeypatch):
    """Real Git/archive control, observed at the destructive boundary itself.

    Calling acquire/recover here would let their later identity checks hide a
    missing disposal guard. Every negative case shares this successful setup.
    """
    from mimir_cultivate import scheduler

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "old")
    _, source, scope, state = _repo_scope_and_state(tmp_path)
    lease = state.checkout_lease
    (lease.path / "tracked.txt").write_bytes(b"staged\x00draft\n")
    _git(lease.path, "add", "tracked.txt")
    (lease.path / "tracked.txt").write_bytes(b"unstaged\x00draft\n")
    (lease.path / "untracked.txt").write_bytes(b"untracked\x00draft\n")
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "new")
    monkeypatch.setattr(scheduler, "active_pr_checkout_lease_paths", lambda: set())
    events, commands, archives, notices = [], [], [], []
    monkeypatch.setattr("mimir.event_logger.log_event_sync", lambda kind, **kw: events.append(kind))
    real_archive = repository._archive_prior_turn_draft

    def archive(candidate, runner):
        artifact = real_archive(candidate, runner)
        archives.append(artifact)
        return artifact

    monkeypatch.setattr(repository, "_archive_prior_turn_draft", archive)

    def runner(args):
        commands.append(tuple(args[3:]))
        return subprocess.run(args, capture_output=True, text=True, env=_fixture_git_env())

    def snapshot():
        return (
            _git(lease.path, "rev-parse", "HEAD"),
            _git(lease.path, "write-tree"),
            _git(lease.path, "status", "--porcelain=v1", "--untracked-files=all"),
            (lease.path / "tracked.txt").read_bytes(),
            (lease.path / "untracked.txt").read_bytes(),
            (lease.path / repository._METADATA).read_bytes(),
        )

    return SimpleNamespace(
        lease=lease, scope=scope, source=source, runner=runner,
        archive=archive, archives=archives, events=events,
        commands=commands, notices=notices, snapshot=snapshot,
    )


def test_prior_turn_draft_disposal_success_control(draft_disposal):
    case = draft_disposal
    repository._dispose_prior_turn_draft(case.lease, case.scope, case.runner, case.notices)
    assert len(case.archives) == 1
    assert case.events == [
        "pr_checkout_prior_turn_draft_archived", "pr_checkout_prior_turn_draft_disposed",
    ]
    assert ("reset", "--hard", case.scope.observed_head_sha) in case.commands
    assert ("clean", "-fd") in case.commands
    assert _git(case.lease.path, "status", "--porcelain=v1") == ""
    notice, = case.notices
    assert notice["artifact"] == str(case.archives[0])
    assert notice["prior_turn_id"] == "old"


@pytest.mark.parametrize("blocker", [
    "live", "canonical_repo", "owner", "source_root", "destination_ref",
    "canonical_origin", "origin", "branch", "stale_head", "rebase",
])
def test_prior_turn_draft_disposition_refuses_before_reset(draft_disposal, monkeypatch, blocker):
    from mimir_cultivate import scheduler

    case = draft_disposal
    lease = case.lease
    expected_type = RuntimeError
    expected_message = "^prior-turn draft checkout identity mismatch$"
    if blocker == "live":
        monkeypatch.setattr(scheduler, "active_pr_checkout_lease_paths", lambda: {lease.path})
        expected_type = repository.DirtyPRCheckoutLeaseRefusal
    elif blocker in {"canonical_repo", "owner", "source_root", "destination_ref", "canonical_origin"}:
        replacements = {
            "canonical_repo": "other/repo", "owner": "other-owner",
            "source_root": lease.path, "destination_ref": "refs/heads/other",
            "canonical_origin": str(case.source),
        }
        lease = replace(lease, **{blocker: replacements[blocker]})
    elif blocker == "origin":
        # A reachable repository containing the scoped branch: without D3 this
        # must not fail later merely because fetch has no usable remote.
        _git(lease.path, "remote", "set-url", "origin", str(case.source))
    elif blocker == "branch":
        _git(lease.path, "checkout", "-b", "unrelated")
    elif blocker == "stale_head":
        (case.source / "tracked.txt").write_text("new remote\n")
        _git(case.source, "commit", "-am", "remote advanced")
        _git(case.source, "push", "origin", "HEAD:worklink/7")
        expected_message = "^prior-turn draft scoped head is stale$"
    else:
        git_dir = lease.path / ".git"
        if blocker == "merge":
            (git_dir / "MERGE_HEAD").write_text(case.scope.observed_base_sha + "\n")
        else:
            directory = git_dir / "rebase-merge"
            directory.mkdir()
            (directory / "head-name").write_text(f"refs/heads/{case.scope.head_ref}\n")
            (directory / "orig-head").write_text(case.scope.observed_head_sha + "\n")
        operation = repository.interrupted_pr_checkout(lease, case.scope, runner=case.runner)
        assert operation.kind == blocker  # valid, attributable operation, not malformed metadata
        expected_type = repository.DirtyPRCheckoutLeaseRefusal
    if expected_type is repository.DirtyPRCheckoutLeaseRefusal:
        expected_message = "dirty lease from prior turn"
    before = case.snapshot()
    with pytest.raises(expected_type, match=expected_message) as caught:
        repository._dispose_prior_turn_draft(lease, case.scope, case.runner, case.notices)
    assert type(caught.value) is expected_type
    assert caught.value.__cause__ is None  # not an archival error masking the missing guard
    assert case.archives == []
    assert case.events == []
    assert case.notices == []
    assert not any(command[0] in {"reset", "clean"} for command in case.commands)
    assert case.snapshot() == before


@pytest.mark.parametrize("corruption", ["manifest", "lease_path", "prior_turn_id"])
def test_prior_turn_draft_artifact_identity_checked_before_reset(draft_disposal, monkeypatch, corruption):
    case = draft_disposal

    def corrupt_archive(lease, runner):
        artifact = case.archive(lease, runner)
        if corruption == "manifest":
            manifest = artifact / "complete.json"
            names = json.loads(manifest.read_text())
            manifest.write_text(json.dumps([name for name in names if name != "history.bundle"]))
        else:
            metadata = artifact / "metadata.json"
            values = json.loads(metadata.read_text())
            values[corruption] = "different-identity"
            metadata.write_text(json.dumps(values))
        return artifact

    monkeypatch.setattr(repository, "_archive_prior_turn_draft", corrupt_archive)
    before = case.snapshot()
    with pytest.raises(repository.DirtyPRCheckoutLeaseRefusal) as caught:
        repository._dispose_prior_turn_draft(case.lease, case.scope, case.runner, case.notices)
    expected = "draft artifact is incomplete" if corruption == "manifest" else "draft artifact identity mismatch"
    assert type(caught.value.__cause__) is RuntimeError
    assert str(caught.value.__cause__) == expected
    assert len(case.archives) == 1
    assert case.events == []
    assert case.notices == []
    assert not any(command[0] in {"reset", "clean"} for command in case.commands)
    assert case.snapshot() == before


def test_prior_turn_draft_disposal_requires_clean_status(draft_disposal):
    case = draft_disposal

    def ineffective_cleanup(args):
        if args[3] in {"reset", "clean"}:
            case.commands.append(tuple(args[3:]))
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
        return case.runner(args)

    before = case.snapshot()
    with pytest.raises(RuntimeError, match="^archived prior-turn draft lease is not clean$"):
        repository._dispose_prior_turn_draft(case.lease, case.scope, ineffective_cleanup, case.notices)
    assert len(case.archives) == 1
    assert ("reset", "--hard", case.scope.observed_head_sha) in case.commands
    assert ("clean", "-fd") in case.commands
    assert case.events == ["pr_checkout_prior_turn_draft_archived"]
    assert case.notices == []
    assert case.snapshot() == before


def test_prior_turn_draft_archival_event_failure_cannot_reset(draft_disposal, monkeypatch):
    case = draft_disposal

    def broken_event(kind, **_kw):
        case.events.append(kind)
        raise RuntimeError("event unavailable")

    monkeypatch.setattr("mimir.event_logger.log_event_sync", broken_event)
    before = case.snapshot()
    with pytest.raises(RuntimeError, match="^event unavailable$"):
        repository._dispose_prior_turn_draft(case.lease, case.scope, case.runner, case.notices)
    assert len(case.archives) == 1
    assert case.events == ["pr_checkout_prior_turn_draft_archived"]
    assert case.notices == []
    assert not any(command[0] in {"reset", "clean"} for command in case.commands)
    assert case.snapshot() == before


@pytest.mark.parametrize("pre_turn", [False, True])
def test_prior_turn_draft_notice_reaches_real_checkout(tmp_path, monkeypatch, pre_turn):
    from mimir_cultivate import forge
    from mimir.plugins.core import policy_scope

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "old")
    _, _, scope, prior = _repo_scope_and_state(tmp_path)
    lease = prior.checkout_lease
    (lease.path / "tracked.txt").write_text("draft\n")
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "new")
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(lease.lease_root))
    monkeypatch.setattr("mimir.event_logger.log_event_sync", lambda *_a, **_kw: None)
    state = RepoReviewState(scope)
    auth = replace(
        _untainted_ifc_auth(), repo_review_state=state, repo_pr_action_scope=scope,
        repo_pr_scope_registry=RepoPRScopeRegistry((state,)),
    )
    monkeypatch.setattr(forge, "_client", lambda *_: SimpleNamespace())
    monkeypatch.setattr(forge, "pr_trust_verdict", lambda *_: True)
    monkeypatch.setattr(forge, "remediation_checkout_preflight", lambda *_: (state, None))
    with policy_scope(load_plugins(enable="cultivate").policy):
        result = repository.checkout_scoped_pr(
            scope.canonical_repo, scope.pr_number,
            SimpleNamespace(context=auth, pre_turn_checkout=pre_turn),
        )
    notice, = result["preserved_prior_work"]
    assert Path(notice["artifact"]).is_dir()
    assert notice["prior_turn_id"] == "old"
    assert state.checkout_lease is not None
    assert _git(state.checkout_lease.path, "status", "--porcelain=v1") == ""


def test_prior_turn_draft_skipped_artifact_cannot_reset(tmp_path, monkeypatch):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "old")
    _, _, scope, state = _repo_scope_and_state(tmp_path)
    lease = state.checkout_lease
    (lease.path / "tracked.txt").write_text("must survive\n")
    before = (lease.path / repository._METADATA).read_bytes()
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "new")
    # Simulate a permissive capture helper that claims success without writing.
    monkeypatch.setattr(repository, "_archive_prior_turn_draft", lambda *_: tmp_path / "missing")
    with pytest.raises(repository.DirtyPRCheckoutLeaseRefusal):
        repository.acquire_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=lease.lease_root,
        )
    assert (lease.path / "tracked.txt").read_text() == "must survive\n"
    assert (lease.path / repository._METADATA).read_bytes() == before


@pytest.mark.parametrize("same_turn", [False, True])
def test_clean_prior_lease_and_same_turn_draft_unaffected(tmp_path, monkeypatch, same_turn):
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "first-turn")
    _, _, scope, state = _repo_scope_and_state(tmp_path)
    lease = state.checkout_lease
    if same_turn:
        (lease.path / "tracked.txt").write_text("active draft\n")
    else:
        monkeypatch.setattr(repository, "_lease_turn_id", lambda: "second-turn")
    resumed, _ = repository.acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=lease.lease_root,
        runner=lambda args: subprocess.run(args, capture_output=True, text=True, env=_fixture_git_env()),
    )
    assert resumed.path == lease.path
    assert resumed.last_turn_id == ("first-turn" if same_turn else "second-turn")


@pytest.mark.parametrize("pre_turn", [False, True])
def test_dirty_lease_signal_reaches_checkout_and_model(tmp_path, monkeypatch, pre_turn):
    from mimir.models import AgentEvent
    from mimir.prompts import build_turn_prompt
    from mimir_cultivate import forge

    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "abandoned-turn-2193")
    def unavailable(*_):
        raise OSError("archive store unavailable")
    monkeypatch.setattr(repository, "_archive_prior_turn_draft", unavailable)
    _, _, scope, old_state = _repo_scope_and_state(tmp_path)
    lease = old_state.checkout_lease
    (lease.path / "draft.txt").write_text("retain this draft\n")
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "next-turn-2193")
    state = RepoReviewState(scope)
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(lease.lease_root))
    monkeypatch.setattr(forge, "remediation_checkout_preflight", lambda *_: (state, None))
    auth = replace(
        _untainted_ifc_auth(), repo_review_state=state, repo_pr_action_scope=scope,
        repo_pr_scope_registry=RepoPRScopeRegistry((state,)),
    )
    result = repository.checkout_scoped_pr(
        scope.canonical_repo, scope.pr_number,
        SimpleNamespace(context=auth, pre_turn_checkout=pre_turn),
    )
    assert result["status"] == "attestation_refused"
    assert result["reason"] == "checkout_state_mismatch"
    assert result["details"]["prior_turn_id"] == "abandoned-turn-2193"
    assert result["details"]["mutation_allowed"] is False
    assert state.checkout_lease is None
    prompt = build_turn_prompt(
        AgentEvent(trigger="poller", channel_id="test", content="CI failed"),
        prechecked_pr_refusals=[{
            "repository": scope.canonical_repo, "pull_request": scope.pr_number,
            "reason": result["reason"], "details": result["details"],
        }],
    )
    assert "dirty_lease_from_prior_turn" in prompt
    assert "abandoned-turn-2193" in prompt
    assert "operator_required" in prompt


def test_repository_implementation_is_owned_by_provider() -> None:
    root = Path(__file__).resolve().parents[3] / "mimir"
    for retired in (
        "repository_config.py", "repo_tools.py", "project_tests.py",
        "tools/repo.py", "pr_checkout_lease.py",
    ):
        assert not (root / retired).exists()
    assert {tool.name for tool in repository.REPO_TOOLS} == {
        "repo_checkout", "repo_cleanup", "repo_fetch", "repo_status", "repo_test", "repo_format", "repo_exec",
        "repo_diff", "repo_file_at_revision", "repo_restore_file", "repo_delete_paths", "repo_unmerged", "repo_stage", "repo_commit", "repo_merge",
        "repo_merge_abort", "repo_rebase", "repo_rebase_abort", "repo_revert",
        "repo_revert_abort", "repo_push",
    }

    tree = ast.parse(Path(repository.__file__).read_text(encoding="utf-8"))
    forbidden = {
        "mimir.repo_tools", "mimir.project_tests", "mimir.pr_checkout_lease",
        "mimir.repository_config", "mimir.repo_pr_parity", "mimir.tools.repo",
    }
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module in forbidden:
            pytest.fail(f"provider imports retired core repository module: {node.module}")


def test_surviving_core_shell_does_not_import_provider() -> None:
    root = Path(__file__).resolve().parents[3]
    tree = ast.parse((root / "mimir/tools/_shell_env.py").read_text(encoding="utf-8"))
    modules = [node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)]
    modules.extend(
        alias.name for node in ast.walk(tree) if isinstance(node, ast.Import)
        for alias in node.names
    )
    assert all(not (module or "").startswith("mimir_cultivate") for module in modules)


def test_repository_config_and_parity_are_provider_owned(tmp_path: Path) -> None:
    assert not (Path(__file__).resolve().parents[3] / "mimir" / "repo_pr_parity.py").exists()
    assert repository.RepositoryInventory.load(tmp_path / "absent.yaml").declared is False
    report = repository.run_parity(repository.offline_canary_probes())
    assert report["cutover_blocked"] is False
    assert report["counts"]["operations_total"] > 0


def _suite_declarations(*names: str, default: bool = False) -> list[dict]:
    return [
        {"name": name, "command": "/usr/bin/true", "default": default and index == 0}
        for index, name in enumerate(names)
    ]


def test_repo_test_rendered_suite_guidance(tmp_path, monkeypatch) -> None:
    from langchain_core.utils.function_calling import convert_to_openai_tool

    _, _, scope, state = _repo_scope_and_state(tmp_path)
    home = tmp_path / "home"
    _configure_test_suites(
        home, state, test_suites=_suite_declarations("python", "cultivate", "frontend"),
    )
    monkeypatch.setenv("MIMIR_HOME", str(home))
    selected = load_plugins(enable="cultivate").policy
    factory = selected.tools["repo_test"].factory
    tool = factory()
    rendered = convert_to_openai_tool(tool)["function"]
    assert "more than one test suite, pass exactly one" in rendered["description"]
    assert f"{scope.canonical_repo}: python, cultivate, frontend" in rendered["description"]
    parameter = rendered["parameters"]["properties"]["suite"]
    assert "more than one test suite, pass exactly one" in parameter["description"]
    assert "$MIMIR_HOME/repositories.yaml" in parameter["description"]
    assert "test_suites" in parameter["description"]
    assert "suite" not in rendered["parameters"].get("required", [])
    assert "runtime" not in rendered["parameters"]["properties"]

    # Materialization reads current declarations, not an import-time snapshot,
    # and never leaks the first deployment's hints into the shared tool.
    _configure_test_suites(home, state, test_suites=_suite_declarations("unit", default=True))
    assert f"{scope.canonical_repo}: unit" in factory().description
    assert "python, cultivate, frontend" not in factory().description
    assert "Configured suites by repository" not in repository.repo_test.description


@pytest.mark.parametrize("configuration", ["missing", "invalid", "no_home"])
def test_repo_test_unknown_suites_keep_generic_guidance(tmp_path, monkeypatch, configuration):
    home = tmp_path / "home"
    home.mkdir()
    if configuration == "invalid":
        (home / "repositories.yaml").write_text("repositories: not-a-list\n")
    monkeypatch.setenv("MIMIR_HOME", str(home) if configuration != "no_home" else "")
    tool = repository.build_repo_test_tool()
    assert "more than one test suite, pass exactly one" in tool.description
    assert "$MIMIR_HOME/repositories.yaml" in tool.description
    assert "Configured suites by repository" not in tool.description


@pytest.mark.parametrize("legacy", [False, True])
def test_repo_test_single_suite_can_be_omitted(tmp_path, monkeypatch, legacy):
    _, _, scope, state = _repo_scope_and_state(tmp_path)
    home = tmp_path / "home"
    _configure_test_suites(
        home, state,
        test_suites=[] if legacy else _suite_declarations("unit", default=True),
    )
    monkeypatch.setenv("MIMIR_HOME", str(home))
    command, _, _, suite, _ = repository._configured_command(scope.canonical_repo)
    assert command[0] == "/usr/bin/true"
    assert suite == ("default" if legacy else "unit")
    assert f"{scope.canonical_repo}: {suite}" in repository.build_repo_test_tool().description


@pytest.mark.asyncio
@pytest.mark.parametrize("scoped", [False, True])
async def test_repo_test_suite_refusal_logging_has_no_publication_verdict(
    tmp_path, monkeypatch, scoped,
):
    from mimir.tools import budget_gate
    from mimir.tools.refusals import ToolPolicyRefusal

    _, _, scope, state = _repo_scope_and_state(tmp_path)
    home = tmp_path / "home"
    _configure_test_suites(
        home, state, test_suites=_suite_declarations("python", "cultivate", "frontend"),
    )
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setattr(repository, "_state", lambda *args: state)

    def forbidden(*args, **kwargs):
        pytest.fail("suite selection refusal must precede snapshot creation")

    real_runner = repository.RepoProjectTests
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real_runner(
        state, checkout_factory=forbidden,
    ))
    events = []
    monkeypatch.setattr(
        budget_gate, "_emit_event_sync",
        lambda kind, **fields: events.append((kind, fields)),
    )
    selectors = ("unmatched/",) if scoped else ()
    with pytest.raises(ToolPolicyRefusal, match="test_suite_selection_refused") as raised:
        await repository.repo_test.coroutine(
            scope.canonical_repo, scope.pr_number, selectors,
        )
    assert raised.value.__cause__.execution_started is False
    assert "python, cultivate, frontend" in str(raised.value)
    assert "No tests ran. Retry with exactly one declared suite" in str(raised.value)
    assert "Hold publication" not in str(raised.value)
    assert state.full_tested_head is None
    # Exercise the real event formatter used by the tool exception middleware.
    budget_gate._record_tool_outcome("repo_test", refused_reason=str(raised.value))
    hard = next(fields for kind, fields in events if kind == "hard_boundary_denied")
    assert "test_suite_selection_refused" in hard["reason"]
    assert "No tests ran" in hard["reason"]
    assert "Hold publication" not in json.dumps(events)


def test_repository_git_path_validation_stays_closed() -> None:
    with pytest.raises(repository.GitRefusal, match="repository-relative"):
        repository._validated_paths(("../outside",), required=True)


@pytest.fixture
def repository_git_policy():
    from mimir.plugins.core import policy_scope

    with policy_scope(load_plugins(enable="cultivate").policy):
        yield


@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.asyncio
@pytest.mark.parametrize("background,configured_run", [
    (False, "passed"), (True, "passed"),
    (False, "failed"), (True, "failed"),
    (False, "incomplete"), (True, "incomplete"),
    (False, None), (True, None),
    (False, "dirty_pass"), (False, "stale_failure"), (False, "failed_without_missing"),
])
async def test_remediation_publish_with_unavailable_lane(
    tmp_path, monkeypatch, background, configured_run,
):
    from unittest.mock import AsyncMock, Mock

    from mimir import event_logger, repo_test_jobs
    from mimir_cultivate import forge
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    origin, _, scope, state = _repo_scope_and_state(tmp_path, event_type="pr_ci_failure")
    original = scope.observed_head_sha
    auth = replace(
        _untainted_ifc_auth(), principal=scope.principal,
        channel_id="repo-test-missing-lane", enforcement_enabled=False,
        repo_pr_scope_registry=RepoPRScopeRegistry((state,)),
    )
    runtime = SimpleNamespace(context=auth)
    target = (scope.canonical_repo, scope.pr_number)
    (state.checkout_lease.path / "tracked.txt").write_text("repair browser fixture\n")
    assert repository.repo_commit.func(*target, ("tracked.txt",), "repair", runtime=runtime)["ok"]
    repair = state.git_expected_head
    assert repair != original
    home = tmp_path / "home"
    _configure_test_suites(home, state, test_suites=_suite_declarations("unit", default=True))
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("HOME", str(home))
    if background:
        monkeypatch.setenv("MIMIR_HEAVY_LOCK_FILE", str(tmp_path / "heavy.lock"))
        # Exercise lease handling without depending on the host's installed helper.
        guard = tmp_path.resolve() / "pytest-guard"
        installed_wrapper = _copy_lease_helpers(guard)
        monkeypatch.setattr(repository, "PYTEST_GUARD_ROOT", str(guard))
        for name in ("MIMIR_HEAVY_LOCK_TIMEOUT", "MIMIR_HEAVY_TIER",
                     "MIMIR_HEAVY_TIMEOUT_TOOL", "MIMIR_HEAVY_GTIMEOUT"):
            monkeypatch.delenv(name, raising=False)
    else:
        monkeypatch.setattr(repository, "heavy_lock_environment", lambda: None)
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    monkeypatch.setattr(repository, "_ancestral_verified_pushes", type(repository._ancestral_verified_pushes)())
    monkeypatch.setattr(forge, "_live_pr_head", lambda *_: original)
    comment = Mock(side_effect=lambda scope, body: forge.CommentProjection(
        "1", scope.principal, body, "now", "now",
    ))
    monkeypatch.setattr(forge, "_client", lambda _: SimpleNamespace(add_pull_request_comment=comment))
    monkeypatch.setattr(forge, "_publish_write_projection", lambda *_: None)
    audit = Mock()
    monkeypatch.setattr(event_logger, "log_event_sync", audit)
    checkout_file = state.checkout_lease.path / "tracked.txt"

    async def run_configured_suite(argv, *args, **kwargs):
        if background:
            assert argv[:2] == ("sh", str(installed_wrapper))
            stderr = _lease_start(kwargs["identifier"], time.monotonic())
        else:
            stderr = b""
        if configured_run == "stale_failure":
            checkout_file.write_text("repair supersedes the test snapshot\n")
            assert repository.repo_commit.func(
                *target, ("tracked.txt",), "supersede repair", runtime=runtime,
            )["ok"]
        failed = configured_run in {"failed", "stale_failure", "failed_without_missing"}
        return CollectedExecutionResult(
            int(failed), b"", stderr, configured_run == "incomplete", False, 0, 0,
        )

    runner = AsyncMock(side_effect=run_configured_suite)
    real_tests = repository.RepoProjectTests
    monkeypatch.setattr(repository, "RepoProjectTests", lambda review: real_tests(
        review, runner=runner, checkout_factory=_test_checkout_factory,
    ))

    async def request_browser_lane():
        with pytest.raises(repository.ToolPolicyRefusal, match="test_suite_unavailable") as unavailable:
            await repository.repo_test.coroutine(*target, suite="browser", runtime=runtime)
        assert "missing suite for requested lane 'browser'" in str(unavailable.value)
        assert "Not run locally (no suite)" in str(unavailable.value)

    if configured_run != "failed_without_missing":
        await request_browser_lane()
    runner.assert_not_called()
    assert not registry.jobs
    assert state.full_tested_head is None

    if configured_run is not None:
        if configured_run == "dirty_pass":
            checkout_file.write_text("not part of the committed repair\n")
        tested = await repository.repo_test.coroutine(
            *target, selectors=("tracked.txt",), suite="unit", runtime=runtime,
        )
        if background:
            job = registry.jobs[tested["job_id"]]
            pending = repository.repo_push.func(*target, runtime=runtime)
            assert pending["code"] == "remediation_tests_not_passed"
            try:
                await job.task
            finally:
                registry.release_binding(job.grant_binding)
            tested = job.record["result"]
        assert tested["ok"] is (configured_run in {"passed", "dirty_pass"}), tested
        runner.assert_awaited_once()

    if configured_run == "stale_failure":
        assert state.git_expected_head != repair
        repair = state.git_expected_head
        await request_browser_lane()

    publication = repository.repo_push.func(*target, runtime=runtime)
    if configured_run in {"failed", "incomplete", "dirty_pass", "failed_without_missing"}:
        assert publication["code"] == "remediation_tests_not_passed", "configured run must block publication"
        assert "unit" in publication["stderr"]
        assert "publication_comment" not in publication
        assert _git(origin, "rev-parse", scope.destination_ref) == original
        assert not any(call.args == ("pr_remediation_published_ci_only",) for call in audit.call_args_list)
        comment.assert_not_called()
        return

    assert publication["ok"] is True, "committed repair with only a missing lane should publish"
    assert _git(origin, "rev-parse", scope.destination_ref) == repair
    evidence = {
        "head_sha": repair,
        "passed_locally": ["unit"] if configured_run == "passed" else [],
        "not_run_locally_no_suite": ["browser"],
    }
    assert publication["test_evidence"] == evidence
    audit.assert_any_call(
        "pr_remediation_published_ci_only",
        repository=target[0], pull_request=target[1], **evidence,
    )
    assert state.full_tested_head is None
    forge.pr_comment.func(*target, publication["publication_comment"], runtime=runtime)
    comment.assert_called_once()
    body = comment.call_args.args[1]
    assert f"Published repair `{repair}`" in body
    assert f"Passed locally: {'`unit`' if configured_run == 'passed' else 'none'}" in body
    assert "Not run locally (no suite); hosted CI only: `browser`" in body
    assert "Review readiness waits for green hosted CI at this head" in body


@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.parametrize("already_staged", [False, True])
@pytest.mark.parametrize("name", ["deleted.txt", "literal[1]*\nfile.txt"])
def test_stage_and_commit_deletion(tmp_path: Path, already_staged: bool, name: str) -> None:
    _, _, scope, state = _repo_scope_and_state(tmp_path, base_files={name: b"retired\n"})
    checkout = state.checkout_lease.path
    tools = repository.RepoGitTools(state)
    (checkout / name).unlink()
    if already_staged:
        _git(checkout, "rm", "--cached", "--quiet", "--", f":(literal){name}")
    else:
        assert _git(checkout, "ls-files", "-z", "--", f":(literal){name}") == name + "\x00"

    assert tools.execute(repository.GitStage((name,))).ok
    assert _git(checkout, "diff", "--cached", "--name-only", "-z") == name + "\x00"
    assert tools.execute(repository.GitCommit((name,), "remove retired file")).ok
    assert name not in _git(checkout, "ls-tree", "-r", "--name-only", "-z", "HEAD").split("\x00")
    assert _git(checkout, "rev-parse", "HEAD^") == scope.observed_head_sha


@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.parametrize("replacement", ["file", "dangling_symlink"])
def test_stage_recreated_file_after_staged_deletion(tmp_path: Path, replacement: str) -> None:
    name = "deleted.txt"
    _, _, _, state = _repo_scope_and_state(tmp_path, base_files={name: b"retired\n"})
    checkout = state.checkout_lease.path
    tools = repository.RepoGitTools(state)
    _git(checkout, "rm", "--quiet", "--", name)
    if replacement == "file":
        (checkout / name).write_text("replacement\n", encoding="utf-8")
    else:
        (checkout / name).symlink_to("missing-target")

    assert tools.execute(repository.GitStage((name,))).ok
    assert tools.execute(repository.GitCommit((name,), "replace retired file")).ok
    assert _git(checkout, "show", f"HEAD:{name}") == (
        "replacement" if replacement == "file" else "missing-target"
    )


@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.parametrize("path", ["tracked.txt", "./tracked.txt"])
def test_stage_already_staged_rename_deletion(tmp_path: Path, path: str) -> None:
    _, _, _, state = _repo_scope_and_state(tmp_path)
    checkout = state.checkout_lease.path
    _git(checkout, "mv", "tracked.txt", "renamed.txt")
    tools = repository.RepoGitTools(state)

    assert tools.execute(repository.GitStage((path,))).ok
    assert tools.execute(repository.GitCommit(("tracked.txt", "renamed.txt"), "rename file")).ok
    assert _git(checkout, "ls-tree", "HEAD", "--", "tracked.txt") == ""
    assert _git(checkout, "show", "HEAD:renamed.txt") == "pull request"


@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.parametrize("commit", [False, True])
@pytest.mark.parametrize("with_deletion", [False, True])
def test_stage_never_existing_path_is_refused(
    tmp_path: Path, commit: bool, with_deletion: bool,
) -> None:
    _, _, scope, state = _repo_scope_and_state(tmp_path)
    checkout = state.checkout_lease.path
    tools = repository.RepoGitTools(state)
    paths = ("never-existed.txt",)
    if with_deletion:
        # A real staged deletion cannot make an unrelated missing path acceptable.
        _git(checkout, "rm", "--quiet", "--", "tracked.txt")
        paths = ("tracked.txt", *paths)
    operation = repository.GitCommit(paths, "invalid commit") if commit else repository.GitStage(paths)
    with pytest.raises(repository.GitRefusal) as refusal:
        tools.execute(operation)
    assert refusal.value.code == "git_failed"
    assert "did not match any files" in str(refusal.value)
    assert _git(checkout, "rev-parse", "HEAD") == scope.observed_head_sha


@pytest.mark.usefixtures("repository_git_policy")
def test_merge_deletion_stages_and_commits_with_two_parents(tmp_path: Path) -> None:
    name = "retired.txt"
    origin, source, scope, old_state = _repo_scope_and_state(
        tmp_path, base_files={name: b"retired\n"},
    )
    _git(source, "checkout", "-q", "main")
    _git(source, "rm", "--quiet", "--", name)
    (source / "tracked.txt").write_text("advanced base\n", encoding="utf-8")
    _git(source, "commit", "-qam", "delete retired file and advance base")
    base = _git(source, "rev-parse", "HEAD")
    _git(source, "push", "-q", "origin", "HEAD:main")
    scope = replace(scope, observed_base_sha=base)
    state = RepoReviewState(scope)
    repository.create_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=old_state.checkout_lease.lease_root,
        review_state=state,
    )
    checkout = state.checkout_lease.path
    tools = repository.RepoGitTools(state)
    with pytest.raises(repository.GitRefusal) as conflict:
        tools.execute(repository.GitMerge())
    assert conflict.value.code == "merge_conflict"
    assert not (checkout / name).exists()
    assert _git(checkout, "ls-files", "--", name) == ""
    assert _git(checkout, "diff", "--cached", "--diff-filter=D", "--name-only") == name

    # The auto-staged deletion cannot bypass the unmerged-index proof rule.
    with pytest.raises(repository.GitRefusal) as refusal:
        tools.execute(repository.GitStage((name,)))
    assert refusal.value.code == "unproven_conflict_path"
    (checkout / "tracked.txt").write_text("resolved base and head\n", encoding="utf-8")
    assert tools.execute(repository.GitStage(("tracked.txt",))).ok
    assert tools.execute(repository.GitStage((name,))).ok
    assert tools.execute(repository.GitCommit(("tracked.txt", name), "merge main deletion")).ok

    assert _git(checkout, "log", "-1", "--format=%P").split() == [scope.observed_head_sha, base]
    assert _git(checkout, "ls-tree", "HEAD", "--", name) == ""
    assert _git(checkout, "show", "HEAD:tracked.txt") == "resolved base and head"
    assert _git(checkout, "status", "--porcelain") == ""
    assert _git(origin, "rev-parse", scope.destination_ref) == scope.observed_head_sha


def _pending_base_merge(
    tmp_path: Path, *, path_count: int = 2, local_commit: bool = False,
    event_type: str = "pr_changes_requested_stale",
):
    origin, source, scope, old_state = _repo_scope_and_state(
        tmp_path, base_files={"retired.txt": b"retired\n"},
    )
    _git(source, "checkout", "-q", "main")
    for index in range(path_count):
        (source / f"incoming-{index}.txt").write_text("incoming base work\n")
    (source / "literal[1]*\nfile.txt").write_text("literal base path\n")
    (source / "tracked.txt").write_text("advanced base\n")
    _git(source, "rm", "--quiet", "retired.txt")
    _git(source, "add", ".")
    _git(source, "commit", "-qm", "advance base")
    base = _git(source, "rev-parse", "HEAD")
    _git(source, "push", "-q", "origin", "HEAD:main")
    scope = replace(scope, observed_base_sha=base, event_type=event_type)
    state = RepoReviewState(scope)
    assert repository.cleanup_pr_checkout_lease(old_state.checkout_lease, review_state=old_state)
    repository.create_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=tmp_path / "leases",
        review_state=state,
    )
    turn = _lineage_turn(scope, state)
    tools = repository.RepoGitTools(state, auth_context=turn)
    if local_commit:
        (state.checkout_lease.path / "repair.txt").write_text("prior turn repair\n")
        assert tools.execute(repository.GitCommit(("repair.txt",), "local repair")).ok
    with pytest.raises(repository.GitRefusal) as conflict:
        tools.execute(repository.GitMerge())
    assert conflict.value.code == "merge_conflict"
    checkout = state.checkout_lease.path
    (checkout / "tracked.txt").write_text("resolved base and head\n")
    assert tools.execute(repository.GitStage(("tracked.txt",))).ok
    return origin, scope, state, tools, turn


@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.parametrize("finish", ["commit", "abort"])
@pytest.mark.parametrize("local_commit", [False, True])
@pytest.mark.parametrize("new_scope", [False, True])
def test_interrupted_merge_next_turn_checkout_and_finish(
    tmp_path, monkeypatch, finish, local_commit, new_scope,
):
    from mimir import access_control as ac
    from mimir.plugins.core import selected_policy_registry
    from mimir_cultivate import forge
    from mimir_cultivate.policy import _live_scoped_pr_lease

    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "prior-merge-turn")
    origin, prior_scope, prior, _, _ = _pending_base_merge(tmp_path, local_commit=local_commit)
    old = prior.checkout_lease
    head = _git(old.path, "rev-parse", "HEAD")
    index = _git(old.path, "write-tree")
    merge_target = _git(old.path, "rev-parse", "--verify", "MERGE_HEAD")
    assert merge_target == prior_scope.observed_base_sha
    recorded_base = _git(old.path, "merge-base", head, merge_target)
    # Model a retained lease whose lineage still uses an older verified base.
    # With the target already recorded, omitting it at commit time is invisible.
    base_side_commits = _git(
        old.path, "rev-list", merge_target, "--not", head, recorded_base,
    ).splitlines()
    assert base_side_commits == [merge_target]
    prior_lineage = {head: True} if local_commit else {}
    assert old.lineage == prior_lineage
    metadata_path = old.path / repository._METADATA
    record = json.loads(metadata_path.read_text(encoding="utf-8"))
    record.update(base_sha=recorded_base, verified_base_sha=recorded_base)
    metadata_path.write_text(json.dumps(record), encoding="utf-8")
    scope = replace(prior_scope, event_type="pr_ci_failure") if new_scope else prior_scope
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(old.lease_root))
    monkeypatch.setattr(repository, "_observe_current_pr_head", lambda _: scope.observed_head_sha)
    monkeypatch.setattr(forge, "_client", lambda *_: SimpleNamespace())
    monkeypatch.setattr(forge, "pr_trust_verdict", lambda *_: True)
    # Two renewals prove the first checkout did not erase conflict diagnostics.
    for turn_id in ("next-merge-turn", "another-merge-turn"):
        monkeypatch.setattr(repository, "_lease_turn_id", lambda: turn_id)
        state = RepoReviewState(scope)
        runtime = _history_runtime(scope, state)
        policy = selected_policy_registry()
        runtime.context = replace(runtime.context, scoped_pr_grants=ac.ScopedPRGrants(
            scope.principal, (scope,), protocols=policy.scoped_actions, _issuer=ac._SCOPED_PR_ISSUER,
        ))
        monkeypatch.setattr(forge, "remediation_checkout_preflight", lambda *_: (state, None))
        result = repository.checkout_scoped_pr(scope.canonical_repo, scope.pr_number, runtime)
        assert result["status"] == "recovery", result
        assert result["interrupted_operation"]["kind"] == "merge"
        assert result["interrupted_operation"]["target"] == merge_target
        assert "repo_commit" in result["message"]
        lease = state.checkout_lease
        assert lease.path == old.path
        assert lease.base_sha == lease.verified_base_sha == recorded_base
        assert lease.lineage == prior_lineage
        assert state.conflict_merge is not None
        assert _git(lease.path, "write-tree") == index
        assert ac.pr_checkout_lease_attestation(runtime.context, scope, lease).ok
        token = ac.consume_scoped_pr_checkout(runtime.context, scope, "cultivate")
        assert ac.observe_scoped_pr_checkout(
            runtime.context, scope, state, token, "cultivate", policy.scoped_actions["cultivate"],
        )
        for tool_name in ("repo_status", "repo_unmerged", "repo_commit", "repo_merge_abort"):
            tool = policy.tools[tool_name]
            assert ac._valid_scoped_pr_grant(
                runtime.context, "cultivate", tool.typed_action,
                policy.scoped_actions["cultivate"], scope, state, tool_name=tool_name,
            ), tool_name
        assert _live_scoped_pr_lease(scope, state, tool_name="repo_commit") is lease
        assert ac._recovery_tool_refusal(state, "repo_commit") is None
        assert ac._recovery_tool_refusal(state, "repo_push") is not None
        assert repository.repo_status.func(scope.canonical_repo, scope.pr_number, runtime=runtime)["ok"]
        assert repository.repo_unmerged.func(scope.canonical_repo, scope.pr_number, runtime=runtime)["ok"]
    if finish == "commit":
        result = repository.repo_commit.func(
            scope.canonical_repo, scope.pr_number, ("tracked.txt",), "finish interrupted merge",
            runtime=runtime,
        )
        assert result["ok"], result
        assert _git(lease.path, "log", "-1", "--format=%P").split() == [head, merge_target]
        assert _git(lease.path, "show", "HEAD:tracked.txt") == "resolved base and head"
        merge_commit = _git(lease.path, "rev-parse", "HEAD")
        expected_lineage = {**prior_lineage, merge_commit: True}
        assert lease.lineage == expected_lineage
        assert lease.base_sha == lease.verified_base_sha == merge_target
        persisted = json.loads(metadata_path.read_text(encoding="utf-8"))
        assert persisted["lineage"] == expected_lineage
        assert persisted["base_sha"] == persisted["verified_base_sha"] == merge_target
    else:
        assert repository.repo_merge_abort.func(
            scope.canonical_repo, scope.pr_number, runtime=runtime,
        )["ok"]
        assert _git(lease.path, "rev-parse", "HEAD") == head
    assert lease.interrupted_operation is None
    assert not (lease.path / ".git/MERGE_HEAD").exists()
    assert not _git(lease.path, "status", "--porcelain")
    assert ac.pr_checkout_lease_attestation(runtime.context, scope, lease).ok
    assert _git(origin, "rev-parse", scope.destination_ref) == scope.observed_head_sha


@pytest.mark.usefixtures("repository_git_policy")
def test_interrupted_merge_recovery_allowance_mutation_is_killed(tmp_path, monkeypatch):
    import inspect

    original = repository._dispose_prior_turn_draft
    source = inspect.getsource(original)
    allowance = 'interrupted is not None and interrupted.kind == "merge"'
    assert source.count(allowance) == 1
    monkeypatch.setattr(repository, "_dispose_prior_turn_draft", original)
    exec("from __future__ import annotations\n" + source.replace(allowance, "False"),
         vars(repository))
    with pytest.raises(AssertionError, match="attestation_refused"):
        test_interrupted_merge_next_turn_checkout_and_finish(
            tmp_path, monkeypatch, "commit", False, False,
        )


@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.parametrize("tamper", ["head", "merge_head", "owner", "pr"])
def test_interrupted_merge_next_turn_refuses_foreign_state(tmp_path, monkeypatch, tamper):
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "prior")
    _, scope, prior, _, _ = _pending_base_merge(tmp_path)
    lease = prior.checkout_lease
    metadata = lease.path / repository._METADATA
    if tamper == "head":
        _git(lease.path, "update-ref", scope.destination_ref, scope.observed_base_sha)
    elif tamper == "merge_head":
        (lease.path / ".git/MERGE_HEAD").write_text(scope.observed_head_sha + "\n")
    else:
        raw = json.loads(metadata.read_text())
        raw["owner" if tamper == "owner" else "pr_number"] = "foreign" if tamper == "owner" else 99
        metadata.write_text(json.dumps(raw))
    before = metadata.read_bytes()
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "next")
    next_state = RepoReviewState(scope)
    with pytest.raises(RuntimeError):
        repository.recover_pr_checkout_lease(
            lease.path, scope, owner=scope.principal, lease_root=lease.lease_root,
            review_state=next_state,
        )
    assert next_state.checkout_lease is None
    assert metadata.read_bytes() == before
    assert (lease.path / ".git/MERGE_HEAD").exists()


@pytest.mark.usefixtures("repository_git_policy")
def test_interrupted_merge_recovery_refuses_other_writes(tmp_path, monkeypatch):
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "prior")
    _, scope, prior, _, _ = _pending_base_merge(tmp_path)
    old = prior.checkout_lease
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "next")
    state = RepoReviewState(scope)
    repository.recover_pr_checkout_lease(
        old.path, scope, owner=scope.principal, lease_root=old.lease_root, review_state=state,
    )
    with pytest.raises(repository.GitRefusal) as refused:
        repository.RepoGitTools(state).execute(repository.GitStage(("tracked.txt",)))
    assert refused.value.code == "checkout_recovery_required"


@pytest.mark.usefixtures("repository_git_policy")
def test_interrupted_merge_resume_still_requires_clean_lineage(tmp_path, monkeypatch):
    from mimir.access_control import pr_checkout_lease_attestation

    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "prior")
    _, scope, prior, _, _ = _pending_base_merge(tmp_path, local_commit=True)
    old = prior.checkout_lease
    metadata = old.path / repository._METADATA
    raw = json.loads(metadata.read_text())
    raw["lineage"][old.head_sha] = False
    metadata.write_text(json.dumps(raw))
    before = metadata.read_bytes()
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "next")
    state = RepoReviewState(scope)
    auth = _lineage_turn(scope, state)

    def attest(candidate):
        verdict = pr_checkout_lease_attestation(auth, scope, candidate)
        assert not verdict.ok
        assert verdict.reason == "lineage_commit_mismatch"
        raise repository.LeaseAttestationRefusal(verdict.reason)

    with pytest.raises(repository.LeaseAttestationRefusal):
        repository.acquire_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=old.lease_root,
            review_state=state, attest_resume=attest,
        )
    assert state.checkout_lease is None
    assert metadata.read_bytes() == before


@pytest.mark.usefixtures("repository_git_policy")
def test_interrupted_conflicting_merge_next_turn_preserves_evidence_rule(tmp_path, monkeypatch):
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "prior")
    _, scope, prior, _, _ = _pending_base_merge(
        tmp_path, event_type="pr_mergeability_conflicting",
    )
    old = prior.checkout_lease
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "next")
    state = RepoReviewState(scope)
    lease = repository.recover_pr_checkout_lease(
        old.path, scope, owner=scope.principal, lease_root=old.lease_root, review_state=state,
    )
    tools = repository.RepoGitTools(state, auth_context=_lineage_turn(scope, state))
    with pytest.raises(repository.GitRefusal) as refused:
        tools.execute(repository.GitCommit(("tracked.txt",), "resolve"))
    assert refused.value.code == "conflict_evidence_required"
    evidence = repository.ConflictResolutionEvidence(
        "tracked.txt", "base retained", "base check", "head retained", "head check",
    )
    assert tools.execute(repository.GitCommit(("tracked.txt",), "resolve", (evidence,))).ok
    assert state.conflict_evidence_head == _git(lease.path, "rev-parse", "HEAD")
    assert lease.interrupted_operation is None


@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.parametrize("tamper", ["head", "merge_head", "malformed", "symlink", "oversized", "owner", "pr"])
def test_interrupted_merge_observer_refuses_foreign_state(tmp_path, tamper):
    _, scope, state, _, _ = _pending_base_merge(tmp_path)
    lease = state.checkout_lease
    marker = lease.path / ".git/MERGE_HEAD"
    if tamper == "head":
        _git(lease.path, "update-ref", scope.destination_ref, scope.observed_base_sha)
    elif tamper == "merge_head":
        marker.write_text(scope.observed_head_sha + "\n")
    elif tamper == "malformed":
        marker.write_text("not-a-commit\n")
    elif tamper == "oversized":
        marker.write_text(scope.observed_base_sha + "\n" * 1024)
    elif tamper == "symlink":
        target = tmp_path / "target"
        target.write_bytes(marker.read_bytes())
        marker.unlink()
        marker.symlink_to(target)
    else:
        lease = replace(lease, **{"owner" if tamper == "owner" else "pr_number":
                                 "foreign" if tamper == "owner" else 99})
    with pytest.raises(repository.InterruptedCheckoutRefusal):
        repository.interrupted_pr_checkout(lease, scope)


@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.parametrize("tamper", ["head", "base", "pr_paths", "conflicted_paths", "path_type"])
def test_interrupted_merge_resume_proof_binding(tmp_path, tamper):
    _, scope, state, _, _ = _pending_base_merge(tmp_path)
    lease = state.checkout_lease
    lease = replace(lease, interrupted_operation=repository.interrupted_pr_checkout(lease, scope))
    path = lease.path / repository._METADATA
    assert "conflict_merge" in repository._resume_merge_metadata(lease)
    raw = json.loads(path.read_text())
    proof = raw["conflict_merge"]
    if tamper in {"head", "base"}:
        proof["original_head" if tamper == "head" else "base"] = "0" * 40
    elif tamper == "path_type":
        proof["conflicted_paths"] = [1]
    else:
        proof[tamper] = "tracked.txt"
    path.write_text(json.dumps(raw))
    assert "conflict_merge" not in repository._resume_merge_metadata(lease)


@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.parametrize("tamper", ["head", "merge_head", "other_bound_base"])
def test_interrupted_merge_attestation_rechecks_heads(tmp_path, monkeypatch, tamper):
    from mimir.access_control import pr_checkout_lease_attestation

    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "prior")
    _, scope, prior, _, _ = _pending_base_merge(tmp_path)
    old = prior.checkout_lease
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "next")
    state = RepoReviewState(scope)
    auth = _lineage_turn(scope, state)
    lease = repository.recover_pr_checkout_lease(
        old.path, scope, owner=scope.principal, lease_root=old.lease_root, review_state=state,
    )
    assert pr_checkout_lease_attestation(auth, scope, lease).ok
    if tamper == "head":
        _git(lease.path, "update-ref", scope.destination_ref, scope.observed_base_sha)
    elif tamper == "other_bound_base":
        # Both tips are individually bound, but a recovered operation must keep
        # its exact admitted target even on a cached author-attestation verdict.
        ancestor = _git(lease.path, "rev-parse", f"{scope.observed_base_sha}^")
        object.__setattr__(lease, "base_sha", ancestor)
        (lease.path / ".git/MERGE_HEAD").write_text(ancestor + "\n")
    else:
        (lease.path / ".git/MERGE_HEAD").write_text(scope.observed_head_sha + "\n")
    verdict = pr_checkout_lease_attestation(auth, scope, lease)
    assert not verdict.ok
    assert verdict.reason == "checkout_state_mismatch"


@pytest.mark.usefixtures("repository_git_policy")
def test_merge_commit_unproven_conflict_path_names_extra_edit(tmp_path):
    _, source, scope, state = _repo_scope_and_state(tmp_path)
    _git(source, "checkout", "main")
    (source / "tracked.txt").write_text("base conflict\n")
    _git(source, "commit", "-am", "advance")
    _git(source, "push", "origin", "HEAD:main")
    scope = replace(scope, observed_base_sha=_git(source, "rev-parse", "HEAD"))
    next_state = RepoReviewState(scope)
    repository.create_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=state.checkout_lease.lease_root,
        review_state=next_state,
    )
    tools = repository.RepoGitTools(next_state)
    with pytest.raises(repository.GitRefusal, match="merge conflict"):
        tools.execute(repository.GitMerge())
    checkout = next_state.checkout_lease.path
    (checkout / "version.txt").write_text("next version\n")
    _git(checkout, "add", "version.txt")
    with pytest.raises(repository.GitRefusal) as refused:
        tools.execute(repository.GitCommit(("tracked.txt", "version.txt"), "merge plus bump"))
    assert refused.value.code == "unproven_conflict_path"
    assert "'version.txt'" in str(refused.value)
    assert "commit the merge with only the resolved paths" in str(refused.value)
    assert "then commit other edits separately" in str(refused.value)


@pytest.mark.usefixtures("repository_git_policy")
def test_merge_commit_more_than_256_base_paths_and_push(tmp_path: Path) -> None:
    origin, scope, state, _, turn = _pending_base_merge(tmp_path, path_count=300)
    checkout = state.checkout_lease.path
    original_head = scope.observed_head_sha
    assert len(_git(checkout, "diff", "--cached", "--name-only", "-z").split("\x00")) > 256
    # Each tool dispatch constructs a new executor; proof must live in turn state.
    tools = repository.RepoGitTools(state, auth_context=turn)
    assert tools.execute(repository.GitCommit(("tracked.txt",), "merge advanced base")).ok
    head = _git(checkout, "rev-parse", "HEAD")
    assert _git(checkout, "log", "-1", "--format=%P").split() == [
        original_head, scope.observed_base_sha,
    ]
    assert _git(checkout, "show", "HEAD:incoming-299.txt") == "incoming base work"
    assert _git(checkout, "show", "HEAD:literal[1]*\nfile.txt") == "literal base path"
    assert _git(checkout, "ls-tree", "HEAD", "--", "retired.txt") == ""
    assert _git(checkout, "status", "--porcelain") == ""
    assert state.checkout_lease.lineage[head] is True
    assert_lease_attested(turn, scope, state.checkout_lease)
    assert tools.execute(repository.GitPush()).ok
    assert _git(origin, "rev-parse", scope.destination_ref) == head


@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.parametrize("late", [False, True])
def test_merge_commit_refuses_unrelated_staged_path(tmp_path: Path, monkeypatch, late: bool) -> None:
    _, scope, state, tools, _ = _pending_base_merge(tmp_path)
    checkout = state.checkout_lease.path
    staged_resolution = _git(checkout, "show", ":tracked.txt")
    (checkout / "tracked.txt").write_text("later explicit edit\n")
    (checkout / "outside.txt").write_text("unrelated staged work\n")
    if late:
        stage = tools._stage

        def stage_with_extra(paths):
            stage(paths)
            _git(checkout, "add", "outside.txt")

        monkeypatch.setattr(tools, "_stage", stage_with_extra)
    else:
        _git(checkout, "add", "outside.txt")
    with pytest.raises(repository.GitRefusal) as refused:
        tools.execute(repository.GitCommit(("tracked.txt",), "merge base"))
    assert refused.value.code == "dirty_out_of_scope"
    assert "'outside.txt'" in str(refused.value)
    if not late:
        assert _git(checkout, "show", ":tracked.txt") == staged_resolution
    assert _git(checkout, "rev-parse", "HEAD") == scope.observed_head_sha
    assert _git(checkout, "rev-parse", "MERGE_HEAD") == scope.observed_base_sha


@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.parametrize("control", ["missing_proof", "untyped_proof", "old_head", "other_base", "no_merge"])
def test_merge_commit_scope_requires_own_pending_merge(tmp_path: Path, control: str) -> None:
    _, scope, state, tools, _ = _pending_base_merge(tmp_path)
    checkout = state.checkout_lease.path
    proof = state.conflict_merge
    if control == "missing_proof":
        object.__setattr__(state, "conflict_merge", None)
    elif control == "untyped_proof":
        object.__setattr__(state, "conflict_merge", SimpleNamespace(**vars(proof)))
    elif control == "old_head":
        ancestor = _git(checkout, "rev-parse", f"{scope.observed_head_sha}^")
        object.__setattr__(state, "conflict_merge", replace(proof, original_head=ancestor))
    elif control == "other_base":
        (checkout / ".git" / "MERGE_HEAD").write_text(scope.observed_head_sha + "\n")
    else:
        # External abort, then an ordinary staged edit of an incoming path.
        _git(checkout, "merge", "--abort")
        (checkout / "incoming-0.txt").write_text("not from a pending merge\n")
        _git(checkout, "add", "incoming-0.txt")
        (checkout / "tracked.txt").write_text("ordinary edit\n")
    with pytest.raises(repository.GitRefusal) as refused:
        tools.execute(repository.GitCommit(("tracked.txt",), "unproven merge"))
    assert refused.value.code == "dirty_out_of_scope"
    assert "'incoming-0.txt'" in str(refused.value)
    assert _git(checkout, "rev-parse", "HEAD") == scope.observed_head_sha


@pytest.mark.usefixtures("repository_git_policy")
def test_merge_commit_agent_paths_still_capped(tmp_path: Path) -> None:
    _, scope, state, tools, _ = _pending_base_merge(tmp_path)
    with pytest.raises(repository.GitRefusal) as refused:
        tools.execute(repository.GitCommit(
            tuple(f"explicit-{index}.txt" for index in range(257)), "too many paths",
        ))
    assert refused.value.code == "invalid_paths"
    assert _git(state.checkout_lease.path, "rev-parse", "HEAD") == scope.observed_head_sha


@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.parametrize("failure", ["timeout", "output_limit"])
def test_merge_commit_scope_inspection_failure_is_not_ignored(tmp_path: Path, monkeypatch, failure: str) -> None:
    _, _, _, tools, _ = _pending_base_merge(tmp_path)
    command = tools._command

    def fail_merge_head(arguments, **kwargs):
        if arguments == ("rev-parse", "--verify", "MERGE_HEAD"):
            raise repository.GitRefusal(failure, "cannot inspect merge head")
        return command(arguments, **kwargs)

    monkeypatch.setattr(tools, "_command", fail_merge_head)
    with pytest.raises(repository.GitRefusal) as refused:
        tools.execute(repository.GitCommit(("tracked.txt",), "merge base"))
    assert refused.value.code == failure


@pytest.mark.usefixtures("repository_git_policy")
def test_merge_commit_proof_is_not_recorded_for_other_merge_head(tmp_path: Path, monkeypatch) -> None:
    _, scope, state, tools, _ = _pending_base_merge(tmp_path)
    assert tools.execute(repository.GitMergeAbort()).ok
    command = tools._command

    def other_merge_head(arguments, **kwargs):
        if arguments == ("rev-parse", "--verify", "MERGE_HEAD"):
            return repository.GitProcessResult(0, scope.observed_head_sha + "\n")
        return command(arguments, **kwargs)

    monkeypatch.setattr(tools, "_command", other_merge_head)
    with pytest.raises(repository.GitRefusal) as refused:
        tools.execute(repository.GitMerge())
    assert refused.value.code == "unverified_base"
    assert state.conflict_merge is None
    assert _git(state.checkout_lease.path, "rev-parse", "HEAD") == scope.observed_head_sha


def test_project_test_failure_summary_requires_source_inventory(tmp_path: Path) -> None:
    path = tmp_path / "test_sample.py"
    path.write_text("def test_known():\n    assert False\n", encoding="utf-8")
    inventory = repository.pytest_node_inventory(tmp_path)
    result = repository.pytest_failure_summary(
        b"= short test summary info =\nFAILED test_sample.py::test_known - failure\n"
        b"FAILED test_sample.py::test_forged - failure\n= 2 failed in 0.1s =\n",
        inventory,
    )
    assert result["failing"] == ["test_sample.py::test_known"]
    assert result["failing_dropped"] == 1


def test_provider_reacquires_and_inspects_an_exact_pr_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mimir.tools.budget_gate import _hold_scoped_pr_dispatch
    from mimir.plugins.core import policy_scope

    selected = load_plugins(enable="cultivate").policy
    _origin, _source, scope, state = _repo_scope_and_state(tmp_path)
    previous = state.checkout_lease
    assert previous is not None
    acquired = repository.recover_pr_checkout_lease(
        previous.path, scope, owner=scope.principal,
        lease_root=previous.lease_root, review_state=state,
        runner=lambda args: subprocess.run(args, capture_output=True, text=True, check=False),
    )
    assert type(acquired) is repository.PRCheckoutLease
    assert acquired.recovery_id != previous.recovery_id
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(acquired.lease_root))
    with pytest.raises(RuntimeError, match="no longer live"):
        with repository.hold_pr_checkout_lease(previous):
            pass
    with policy_scope(selected), repository.hold_pr_checkout_lease(acquired):
        result = repository.RepoGitTools(state).execute(repository.GitStatus())
    assert result.ok is True
    assert result.code == "ok"
    call = SimpleNamespace(
        tool_name="repo_status", policy=selected,
        authorization=SimpleNamespace(repo_pr_action_scope=scope),
        auth_context=SimpleNamespace(
            server_discovered_pr_states=None,
            repo_pr_scope_registry=SimpleNamespace(resolve=lambda *_: state),
        ),
        arguments={"repository": scope.canonical_repo, "pull_request": scope.pr_number},
    )
    with ExitStack() as stack:
        _hold_scoped_pr_dispatch(call, stack)
        assert repository.active_pr_checkout_lease_for_path(acquired.path) is not None
    object.__setattr__(acquired, "expires_at", datetime.now(UTC) - timedelta(seconds=1))
    with pytest.raises(RuntimeError, match="no longer live"):
        repository.assert_live_pr_checkout_lease(acquired)


def test_provider_creates_and_cleans_up_checkout(tmp_path: Path) -> None:
    _origin, _source, scope, state = _repo_scope_and_state(tmp_path)
    fresh_root = tmp_path / "provider-leases"
    fresh_root.mkdir()
    def run(argv):
        return subprocess.run(
            argv, capture_output=True, text=True, check=False, env=_fixture_git_env(),
        )
    lease = repository.create_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=fresh_root, runner=run,
    )
    assert isinstance(lease, repository.PRCheckoutLease)
    assert (lease.path / ".git/mimir-pr-checkout-lease.json").is_file()
    assert repository.RepoGitTools(state).validated_checkout_root() == state.checkout_lease.path
    assert repository.cleanup_pr_checkout_lease(lease, runner=run) is True
    assert not os.path.lexists(lease.path)


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("cleanup_by", ["parent", "turn_end"])
@pytest.mark.parametrize("acquire_by", ["parent", "delegate"])
def test_delegated_cleanup_preserves_parent_pr_grants_until_turn_end(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, async_mode: bool, cleanup_by: str,
    acquire_by: str,
) -> None:
    from deepagents.middleware.subagents import _build_task_tool
    from langchain_core.messages import AIMessage
    from langchain_core.runnables import Runnable
    from mimir._deepagents_subagent_auth import _AuthContextRunnable, _wrap_task_tool
    from mimir.access_control import ToolRegistry
    from mimir.plugins.core import policy_scope
    from mimir_cultivate import forge
    from mimir_cultivate.forge import ReviewProjection, ReviewVerdict
    from tests.test_structured_subagents import _task_runtime

    selected = load_plugins(enable="cultivate").policy
    _origin, _source, scope, state = _repo_scope_and_state(
        tmp_path, event_type="pr_review_requested",
        allowed_operations=frozenset({"repo.inspect", "repo.checkout", "pr.review"}),
    )
    lease = state.checkout_lease
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(lease.lease_root))
    auth = replace(
        _untainted_ifc_auth(), principal=scope.principal, canonical_principal=scope.principal,
        repo_pr_scope_registry=RepoPRScopeRegistry((state,)),
        repo_review_state=state, repo_pr_action_scope=scope,
    )
    auth = _repo_granted_auth(auth, scope, state, follow_on=acquire_by == "parent", policy=selected)
    if acquire_by == "delegate":
        # Start with neither an attached nor an on-disk checkout for this PR.
        assert repository.cleanup_pr_checkout_lease(lease, review_state=state)
        assert state.checkout_lease is None and not lease.path.exists()
        acquire = repository.acquire_pr_checkout_lease

        def local_acquire(*args, **kwargs):
            return acquire(*args, **kwargs, runner=lambda argv: subprocess.run(
                argv, capture_output=True, text=True, check=False, env=_fixture_git_env(),
            ))

        monkeypatch.setattr(repository, "acquire_pr_checkout_lease", local_acquire)
        monkeypatch.setattr(forge, "pr_trust_verdict", lambda *_: True)
    submitted = []

    def submit_review(bound, verdict, body):
        submitted.append((bound, verdict, body))
        return ReviewProjection("review", "mimir-bot", "COMMENTED", body, "now", bound.observed_head_sha)

    client = SimpleNamespace(
        submit_review=submit_review,
        get_pull_request_snapshot=lambda *_: SimpleNamespace(
            repo=scope.canonical_repo, number=scope.pr_number, state="open",
            head_sha=scope.observed_head_sha,
        ),
    )
    monkeypatch.setattr(forge, "_client", lambda _: client)
    monkeypatch.setattr(forge, "_client_for_repository", lambda _: client)
    cleanup_results = []

    class Reviewer(Runnable):
        def invoke(self, input, config=None, *, context=None, **kwargs):
            nonlocal lease
            assert context.repo_review_state is state
            if acquire_by == "delegate":
                assert state.checkout_lease is None
                args = {"repository": scope.canonical_repo, "pull_request": scope.pr_number}

                def checkout_handler(request):
                    result = repository.repo_checkout.func(
                        **args, runtime=SimpleNamespace(context=context),
                    )
                    assert result["status"] == "checked_out"
                    # The fixture uses a local bare origin, not github.com.
                    # Supply its trusted transport provenance, as in the
                    # checkout-classification test below; grants and the real
                    # acquired lease still pass through BudgetGate unchanged.
                    from mimir.access_control import publish_protected_result
                    from mimir.models import SourceLabel

                    publish_protected_result((SourceLabel(
                        principal=context.canonical_principal, domain="repository",
                        resource_id=f"{scope.canonical_repo}#pull/{scope.pr_number}@{scope.observed_head_sha}",
                        bridge_instance="forge", sensitivity="internal",
                        authorized_principals=frozenset({context.canonical_principal}),
                        source_kind="protected_tool", integrity="trusted", integrity_effect="active_ingest",
                    ),))
                    return ToolMessage(content=json.dumps(result), tool_call_id=request.tool_call["id"])

                result = BudgetGateMiddleware(policy=selected).wrap_tool_call(
                    _make_request("repo_checkout", "delegate-checkout", context, args), checkout_handler,
                )
                assert result.status == "success", result.content
                lease = state.checkout_lease
                assert lease is not None and lease.is_active and lease.path.is_dir()
            cleanup_results.append(repository.repo_cleanup.func(
                scope.canonical_repo, scope.pr_number, runtime=SimpleNamespace(context=context),
            ))
            return {"messages": [AIMessage(content="Read-only review complete")]}

        async def ainvoke(self, input, config=None, *, context=None, **kwargs):
            # Match LangChain's thread-offloaded sync repository tools.
            return await asyncio.to_thread(self.invoke, input, config, context=context)

    task = _wrap_task_tool(_build_task_tool([{
        "name": "reviewer", "description": "Read-only reviewer",
        "runnable": _AuthContextRunnable(Reviewer()),
    }]))
    turn = _ifc_turn(auth)
    token = set_current_turn(turn)
    try:
        with policy_scope(selected):
            kwargs = dict(description="Review this PR", subagent_type="reviewer", runtime=_task_runtime(auth))
            if async_mode:
                asyncio.run(task.coroutine(**kwargs))
            else:
                task.func(**kwargs)

            # Check the real scoped-grant boundary first: restoring eager
            # revocation must fail with the incident's repo_pr_grant_denied,
            # not merely a different cleanup status.
            args = {"repository": scope.canonical_repo, "pull_request": scope.pr_number}
            for name in ("pr_metadata", "pr_inline_review_comment", "pr_submit_review"):
                decision = ToolRegistry().authorize_tool(name, auth, enforce=True, arguments=args, policy=selected)
                assert decision.allowed, decision.reason

            gate = BudgetGateMiddleware(policy=selected)

            def handler(request):
                result = forge.pr_submit_review.func(
                    **args, verdict=ReviewVerdict.COMMENT, body="Reviewed; no findings",
                    runtime=SimpleNamespace(context=auth),
                )
                return ToolMessage(content=json.dumps(result), tool_call_id=request.tool_call["id"])

            result = gate.wrap_tool_call(_make_request(
                "pr_submit_review", "parent-review", auth,
                {**args, "verdict": "comment", "body": "Reviewed; no findings"},
            ), handler)
            assert result.status == "success", result.content
            assert submitted == [(scope, ReviewVerdict.COMMENT, "Reviewed; no findings")]
            assert cleanup_results == [{"status": "deferred", "scope_id": scope.scope_id}]
            assert state.checkout_lease is lease and lease.is_active and lease.path.is_dir()
            if cleanup_by == "parent":
                assert repository.repo_cleanup.func(
                    **args, runtime=SimpleNamespace(context=auth),
                )["removed"] is True
            else:
                selected.turn_hooks[("cultivate", "pr_checkout_cleanup")](auth)
            assert state.checkout_lease is None and not lease.is_active
            assert not lease.path.exists()
            # Repeated turn-end cleanup is harmless.
            selected.turn_hooks[("cultivate", "pr_checkout_cleanup")](auth)
    finally:
        reset_current_turn(token)


def test_deferred_cleanup_only_drains_requested_states(tmp_path: Path) -> None:
    from mimir_cultivate.policy import ServerDiscoveredPRStates

    states = []
    for name in ("requested", "unrequested"):
        root = tmp_path / name
        root.mkdir()
        states.append(_repo_scope_and_state(root)[3])
    requested, unrequested = states
    leases = [state.checkout_lease for state in states]
    requested.defer_checkout_cleanup()
    discovered = ServerDiscoveredPRStates()
    discovered.remember(requested)
    # Deduplicate the requested state's aliases and keep an unrequested lease.
    auth = replace(
        _untainted_ifc_auth(), repo_review_state=requested,
        server_discovered_pr_states=discovered,
        repo_pr_scope_registry=RepoPRScopeRegistry((unrequested,)),
    )
    repository.cleanup_deferred_pr_checkouts(auth)
    assert requested.checkout_lease is None and not leases[0].path.exists()
    assert not requested.checkout_cleanup_deferred
    assert unrequested.checkout_lease is leases[1] and leases[1].is_active
    assert leases[1].path.exists()


def test_failed_deferred_cleanup_does_not_strand_other_requests(tmp_path: Path, monkeypatch) -> None:
    states = []
    for name in ("failed", "cleaned"):
        root = tmp_path / name
        root.mkdir()
        state = _repo_scope_and_state(root)[3]
        state.defer_checkout_cleanup()
        states.append(state)
    failed, cleaned = states
    failed_lease, cleaned_lease = (state.checkout_lease for state in states)
    cleanup = repository.cleanup_pr_checkout_lease

    def fail_one(lease, **kwargs):
        if lease is failed_lease:
            raise OSError("cleanup unavailable")
        return cleanup(lease, **kwargs)

    monkeypatch.setattr(repository, "cleanup_pr_checkout_lease", fail_one)
    # Separate carriers exercise all turn-end state sources, even though these
    # independent fixture checkouts deliberately share a repository/PR number.
    from mimir_cultivate.policy import ServerDiscoveredPRStates

    discovered = ServerDiscoveredPRStates()
    discovered.remember(cleaned)
    auth = replace(
        _untainted_ifc_auth(), repo_review_state=failed,
        server_discovered_pr_states=discovered,
    )
    repository.cleanup_deferred_pr_checkouts(auth)
    assert failed.checkout_lease is failed_lease and failed_lease.is_active
    assert failed.checkout_cleanup_deferred and failed_lease.path.exists()
    assert cleaned.checkout_lease is None and not cleaned_lease.path.exists()
    # A subsequent host cleanup can still reclaim the unchanged failed lease.
    monkeypatch.setattr(repository, "cleanup_pr_checkout_lease", cleanup)
    repository.cleanup_deferred_pr_checkouts(auth)
    assert failed.checkout_lease is None and not failed_lease.path.exists()


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("carrier", ["direct", "registry", "discovered"])
def test_delegate_cannot_reacquire_and_revoke_parent_checkout(
    tmp_path: Path, monkeypatch, async_mode: bool, carrier: str,
) -> None:
    from mimir._deepagents_subagent_auth import _wrap_task_tool
    from mimir.tools.refusals import ToolPolicyRefusal
    from mimir_cultivate import forge

    _origin, _source, scope, state = _repo_scope_and_state(tmp_path)
    lease = state.checkout_lease
    from mimir_cultivate.policy import ServerDiscoveredPRStates

    discovered = ServerDiscoveredPRStates()
    if carrier == "discovered":
        discovered.remember(state)
    auth = replace(
        _untainted_ifc_auth(), repo_pr_action_scope=scope,
        repo_review_state=state if carrier == "direct" else None,
        repo_pr_scope_registry=RepoPRScopeRegistry((state,)) if carrier == "registry" else None,
        server_discovered_pr_states=discovered,
    )

    def preflight(*_):
        # This entry point can replace/revoke the shared lease.
        lease.revoke()
        state.revoke_checkout_lease(lease)
        pytest.fail("delegate entered lease-replacing checkout preflight")

    def checkout(**kwargs):
        return repository.checkout_scoped_pr(scope.canonical_repo, scope.pr_number, kwargs["runtime"])

    async def acheckout(**kwargs):
        return await asyncio.to_thread(checkout, **kwargs)

    monkeypatch.setattr(forge, "remediation_checkout_preflight", preflight)
    task = _wrap_task_tool(SimpleNamespace(func=checkout, coroutine=acheckout))
    with pytest.raises(ToolPolicyRefusal, match="checkout lifecycle belongs to the parent"):
        if async_mode:
            asyncio.run(task.coroutine(runtime=SimpleNamespace(context=auth)))
        else:
            task.func(runtime=SimpleNamespace(context=auth))
    assert state.checkout_lease is lease and lease.is_active


@pytest.mark.asyncio
@pytest.mark.parametrize("ending", ["success", "error", "cancel"])
async def test_parent_turn_end_drains_delegated_cleanup(
    tmp_path: Path, monkeypatch, ending: str,
) -> None:
    from langchain_core.messages import AIMessage
    from mimir._context import get_current_turn
    from mimir._deepagents_subagent_auth import _wrap_task_tool
    from mimir.models import AgentEvent
    from tests.test_agent import _build_agent, _FakeAgent, _FakeSaga

    manager = load_plugins(enable="cultivate")
    _origin, _source, scope, state = _repo_scope_and_state(tmp_path)
    lease = state.checkout_lease
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(lease.lease_root))

    class Parent(_FakeAgent):
        async def astream(self, input, *, config, context=None, stream_mode="values"):
            turn = get_current_turn()
            turn.auth_context = replace(
                context, repo_pr_scope_registry=RepoPRScopeRegistry((state,)),
                repo_review_state=state, repo_pr_action_scope=scope,
            )
            task = _wrap_task_tool(SimpleNamespace(
                func=lambda **kwargs: repository.repo_cleanup.func(
                    scope.canonical_repo, scope.pr_number, kwargs["runtime"],
                ), coroutine=None,
            ))
            assert task.func(runtime=SimpleNamespace(context=turn.auth_context))["status"] == "deferred"
            assert lease.is_active and lease.path.exists()
            if ending == "error":
                raise RuntimeError("parent failed after delegation")
            if ending == "cancel":
                raise asyncio.CancelledError
            async for item in super().astream(input, config=config, context=context, stream_mode=stream_mode):
                yield item

    agent = _build_agent(tmp_path, fake_agent=Parent([AIMessage(content="Done")]), fake_saga=_FakeSaga())
    agent._config = replace(agent._config, plugin_manager=manager)
    event = AgentEvent(trigger="user_message", channel_id="ch-1", content="Review this PR")
    if ending == "cancel":
        with pytest.raises(asyncio.CancelledError):
            await agent.run_turn(event)
    else:
        await agent.run_turn(event)
    assert state.checkout_lease is None and not lease.is_active
    assert not lease.path.exists()


@pytest.mark.parametrize("async_mode", [False, True])
def test_trusted_pr_checkout_and_cleanup_do_not_taint_or_prompt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, async_mode: bool,
) -> None:
    from mimir import trust_approval
    from mimir.access_control import SinkCategory, SinkGate, publish_protected_result
    from mimir.models import SourceLabel
    from mimir.plugins.core import policy_scope

    selected = load_plugins(enable="cultivate").policy
    _origin, _source, scope, state = _repo_scope_and_state(tmp_path)
    lease = state.checkout_lease
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(lease.lease_root))
    auth = replace(
        _untainted_ifc_auth(), repo_pr_scope_registry=RepoPRScopeRegistry((state,)),
        repo_review_state=state, repo_pr_action_scope=scope,
    )
    auth = _repo_granted_auth(auth, scope, state, follow_on=False, policy=selected)
    auth.ifc_state.pr_checkout_author_trust[scope.scope_id] = True
    trusted_source = SourceLabel(
        principal=auth.canonical_principal, domain="repository",
        resource_id=f"{scope.canonical_repo}#pull/{scope.pr_number}@{scope.observed_head_sha}",
        bridge_instance="forge", sensitivity="internal",
        authorized_principals=frozenset({auth.canonical_principal}),
        source_kind="protected_tool", integrity="trusted", integrity_effect="active_ingest",
    )
    prompts = []
    monkeypatch.setattr(trust_approval, "register_chat_request", lambda *args: prompts.append(args))
    turn = _ifc_turn(auth)
    middleware = BudgetGateMiddleware(selected)
    calls = []

    def handler(request):
        nonlocal lease
        operation = request.tool_call["name"]
        calls.append(operation)
        if operation == "repo_checkout":
            # The local Git transport fixture supplies the trusted server scope;
            # production classification and the live checkout lease stay real.
            lease, _ = repository.acquire_pr_checkout_lease(
                scope, owner=scope.principal, lease_root=lease.lease_root, review_state=state,
                runner=lambda argv: subprocess.run(
                    argv, capture_output=True, text=True, check=False, env=_fixture_git_env(),
                ),
            )
            assert_lease_attested(auth, scope, lease)
            publish_protected_result((trusted_source,))
            content = {"status": "checked_out", "path": str(lease.path)}
        elif operation == "repo_cleanup":
            content = repository.repo_cleanup.func(
                scope.canonical_repo, scope.pr_number, runtime=SimpleNamespace(context=auth),
            )
        return ToolMessage(content=json.dumps(content), tool_call_id=request.tool_call["id"])

    async def async_handler(request):
        return handler(request)

    token = set_current_turn(turn)
    try:
        with policy_scope(selected):
            for operation in ("repo_checkout", "repo_cleanup"):
                request = _make_request(
                    operation, operation, auth,
                    {"repository": scope.canonical_repo, "pull_request": scope.pr_number},
                )
                result = (
                    asyncio.run(middleware.awrap_tool_call(request, async_handler)) if async_mode
                    else middleware.wrap_tool_call(request, handler)
                )
                assert result.status != "error", result.content
                if operation == "repo_checkout":
                    assert trusted_source in turn.ifc_labels.sources
                assert not turn.ifc_labels.has_untrusted_active_ingest
            forge_flow = SinkGate.check_sink_flow(
                "pr_comment", scope.canonical_repo, turn.ifc_labels, auth, enforce=True,
                sink_category=SinkCategory.FORGE, repo_pr_action_scope=scope,
            )
            assert forge_flow.allowed, forge_flow.reason
    finally:
        reset_current_turn(token)
    assert calls == ["repo_checkout", "repo_cleanup"]
    assert state.checkout_lease is None and not os.path.lexists(lease.path)
    assert not auth.ifc_state.current().has_untrusted_active_ingest
    assert prompts == []


@pytest.mark.parametrize("message", [False, True], ids=["raw", "tool_message"])
@pytest.mark.parametrize("invalid", [
    None, "extra_key", "missing_key", "removed_int", "scope_type", "wrong_scope_id",
    "wrong_status", "other_owner", "would_block", "disallowed", "wrong_decision",
    "wrong_repository", "wrong_pr", "missing_state", "failed", "refusal", "exception",
    "error_message", "malformed_message", "untrusted_provenance", "untrusted_artifact",
])
def test_repo_cleanup_exempts_only_exact_server_success(tmp_path, monkeypatch, message, invalid) -> None:
    from copy import copy
    from mimir.access_control import (
        OperationDecision, ProtectedResultProvenance, ToolAuthorization, classify_protected_result,
    )
    from mimir.models import SourceLabel
    from mimir.tools.refusals import ToolPolicyRefusal

    selected = load_plugins(enable="cultivate").policy
    _origin, _source, scope, state = _repo_scope_and_state(tmp_path)
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(state.checkout_lease.lease_root))
    auth = replace(
        _untainted_ifc_auth(), repo_pr_scope_registry=RepoPRScopeRegistry((state,)),
        repo_review_state=state, repo_pr_action_scope=scope,
    )
    auth.ifc_state.pr_checkout_author_trust[scope.scope_id] = True
    repository.acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=state.checkout_lease.lease_root, review_state=state,
        runner=lambda argv: subprocess.run(
            argv, capture_output=True, text=True, check=False, env=_fixture_git_env(),
        ),
    )
    from mimir.plugins.core import policy_scope
    with policy_scope(selected):
        assert_lease_attested(auth, scope, state.checkout_lease)
    arguments = {"repository": scope.canonical_repo, "pull_request": scope.pr_number}
    authorization = ToolAuthorization(
        "repo_cleanup", OperationDecision.RESOURCE_SCOPED, True,
        policy=selected, repo_pr_action_scope=scope,
    )
    payload = {"status": "cleaned", "removed": True, "scope_id": scope.scope_id}
    # A positive control with the same live state prevents earlier admission
    # failures from masking shape/owner regressions.
    assert classify_protected_result(
        "repo_cleanup", arguments, auth, authorization, result=payload,
    ) is None
    failed = False
    refusal = None
    provenance = None
    if invalid == "extra_key":
        payload["content"] = "untrusted content"
    elif invalid == "missing_key":
        payload.pop("removed")
    elif invalid == "removed_int":
        payload["removed"] = 1
    elif invalid == "scope_type":
        payload["scope_id"] = 7
    elif invalid == "wrong_scope_id":
        payload["scope_id"] = "another_scope"
    elif invalid == "wrong_status":
        payload["status"] = "refused"
    elif invalid == "other_owner":
        selected = copy(selected)
        selected._tools = dict(selected.tools)
        selected._tools["repo_cleanup"] = replace(selected.tools["repo_cleanup"], owner="other_plugin")
        authorization = replace(authorization, policy=selected)
    elif invalid == "would_block":
        authorization = replace(authorization, would_block=True)
    elif invalid == "disallowed":
        authorization = replace(authorization, allowed=False)
    elif invalid == "wrong_decision":
        authorization = replace(authorization, decision=OperationDecision.OPEN)
    elif invalid == "wrong_repository":
        arguments["repository"] = "other/repository"
    elif invalid == "wrong_pr":
        arguments["pull_request"] += 1
    elif invalid == "missing_state":
        auth = replace(auth, repo_review_state=None, repo_pr_scope_registry=None)
    elif invalid == "failed":
        failed = True
    elif invalid == "refusal":
        refusal = ToolPolicyRefusal("refused cleanup")
    if message:
        payload = ToolMessage(content=json.dumps(payload), tool_call_id="cleanup")
    if invalid == "exception":
        payload = RuntimeError("cleanup failed with untrusted content")
        failed = True
    elif invalid == "refusal":
        payload = ToolMessage(content=str(refusal), tool_call_id="cleanup", status="error")
    elif invalid == "error_message":
        payload = ToolMessage(content=json.dumps({"status": "cleaned", "removed": True,
                                                "scope_id": scope.scope_id}),
                              tool_call_id="cleanup", status="error")
    elif invalid == "malformed_message":
        payload = ToolMessage(content="untrusted text", tool_call_id="cleanup")
    elif invalid in {"untrusted_provenance", "untrusted_artifact"}:
        provenance = ProtectedResultProvenance((SourceLabel(
            principal=None, domain="web", resource_id="external", bridge_instance=None,
            sensitivity="public", source_kind="protected_tool", integrity="untrusted",
            integrity_effect="active_ingest",
        ),))
        if invalid == "untrusted_artifact":
            payload = ToolMessage(content=json.dumps({"status": "cleaned", "removed": True,
                                                    "scope_id": scope.scope_id}),
                                  tool_call_id="cleanup", artifact=provenance)
            provenance = None
    labels = classify_protected_result(
        "repo_cleanup", arguments, auth, authorization, result=payload,
        failed=failed, policy_refusal=refusal, provenance=provenance,
    )
    if invalid is None:
        assert labels is None
    else:
        assert labels is not None and labels.has_untrusted_active_ingest
        if invalid not in {"untrusted_provenance", "untrusted_artifact"}:
            assert any(source.resource_id == "<unresolved-resource:protected_tool:repo_cleanup>"
                       for source in labels.sources)


def _rebased_divergent_lease(tmp_path: Path, *, production_clone: bool = False):
    origin, source, scope, state = _repo_scope_and_state(tmp_path)
    lease = state.checkout_lease
    _git(source, "checkout", "-q", "main")
    (source / "base-update.txt").write_text("advanced base\n")
    _git(source, "add", "base-update.txt")
    _git(source, "commit", "-qm", "advance base")
    advanced = _git(source, "rev-parse", "HEAD")
    _git(source, "push", "-q", "origin", "HEAD:main")
    if production_clone:
        _git(source, "tag", "fixture-release")
        # Create the lease with the canonical source on main and tagged, using
        # the real clone path. Remove the unused fixture lease first.
        repository.cleanup_pr_checkout_lease(lease)
        lease = repository.create_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=lease.lease_root,
        )
        assert _git(lease.path, "rev-parse", "refs/heads/main") == advanced
        assert _git(lease.path, "rev-parse", "refs/tags/fixture-release") == advanced
    _git(lease.path, "fetch", "origin", "main")
    _git(lease.path, "-c", "user.name=Test", "-c", "user.email=test@example.com",
         "rebase", "origin/main")
    assert _git(lease.path, "rev-parse", "HEAD") != scope.observed_head_sha
    assert _git(origin, "rev-parse", scope.destination_ref) == scope.observed_head_sha
    return source, scope, replace(scope, observed_base_sha=advanced), lease


@pytest.mark.parametrize("production_clone", [False, True])
def test_divergent_patch_equivalent_lease_is_discarded_before_renewal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, production_clone: bool,
) -> None:
    source, original_scope, scope, lease = _rebased_divergent_lease(
        tmp_path, production_clone=production_clone,
    )
    metadata = lease.path / repository._METADATA
    original_expiry = json.loads(metadata.read_text())["expires_at"]
    with pytest.raises(RuntimeError, match="cannot be renewed"):
        repository.recover_pr_checkout_lease(
            lease.path, original_scope, owner=scope.principal, lease_root=lease.lease_root,
        )
    assert json.loads(metadata.read_text())["expires_at"] == original_expiry
    events = []
    monkeypatch.setattr(repository, "_report_retained_candidates",
                        lambda event, *_, **_details: events.append(event))
    monkeypatch.setattr(repository, "_observe_current_pr_head",
                        lambda _scope: scope.observed_head_sha)
    fresh_state = RepoReviewState(scope)
    fresh, candidates = repository.acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=lease.lease_root,
        review_state=fresh_state,
    )
    assert "pr_checkout_lease_discarded_equivalent" in events
    assert not lease.path.exists()
    assert fresh.path != lease.path and candidates == ()
    assert _git(fresh.path, "rev-parse", "HEAD") == scope.observed_head_sha
    from mimir.plugins.core import policy_scope
    with policy_scope(load_plugins(enable="cultivate").policy):
        assert_lease_attested(_lineage_turn(scope, fresh_state), scope, fresh)


def test_divergent_unique_work_is_preserved_and_fresh_lease_acquired(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    source, _original_scope, scope, lease = _rebased_divergent_lease(tmp_path)
    (lease.path / "unique.txt").write_text("unpublished work\n")
    _git(lease.path, "add", "unique.txt")
    _git(lease.path, "-c", "user.name=Test", "-c", "user.email=test@example.com",
         "commit", "-qm", "unique fix")
    unique_head = _git(lease.path, "rev-parse", "HEAD")
    events = []
    monkeypatch.setattr(repository, "_report_retained_candidates",
                        lambda event, *_, **_details: events.append(event))
    monkeypatch.setattr(repository, "_observe_current_pr_head",
                        lambda _scope: scope.observed_head_sha)
    fresh, candidates = repository.acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=lease.lease_root,
        review_state=RepoReviewState(scope),
    )
    ref = f"refs/worklink-lease/{scope.pr_number}/{lease.recovery_id}"
    patch = lease.lease_root / ".recovery" / f"{lease.path.name}-{lease.recovery_id}.patch"
    assert _git(source, "rev-parse", ref) == unique_head
    assert "unique.txt" in patch.read_text()
    assert "pr_checkout_lease_preserved_divergent" in events
    assert "pr_checkout_lease_discarded_equivalent" not in events
    assert ref in caplog.text and str(patch) in caplog.text
    assert not lease.path.exists()
    assert fresh.path != lease.path and candidates == ()
    assert _git(fresh.path, "rev-parse", "HEAD") == scope.observed_head_sha


def test_repo_rebase_records_unpublished_replay_and_next_turn_discards_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Consume the live base before issuance/checkout. Moving it afterwards is a
    # base_advanced_since_event refusal, not a successful replay to record.
    origin, source, scope, state = _repo_scope_and_state(tmp_path, advance_base=True)
    lease = state.checkout_lease
    advanced = scope.observed_base_sha
    from mimir.plugins.core import policy_scope
    with policy_scope(load_plugins(enable="cultivate").policy):
        repository.RepoGitTools(
            state, auth_context=_lineage_turn(scope, state),
        ).execute(repository.GitRebase())
    rebased = _git(lease.path, "rev-parse", "HEAD")
    assert rebased != scope.observed_head_sha
    assert _git(lease.path, "merge-base", "HEAD", advanced) == advanced
    assert json.loads((lease.path / repository._METADATA).read_text())["lineage"][rebased] is True
    assert _git(origin, "rev-parse", scope.destination_ref) == scope.observed_head_sha
    next_scope = replace(scope, observed_base_sha=advanced, event_type="pr_review_requested")
    monkeypatch.setattr(repository, "_observe_current_pr_head",
                        lambda _scope: next_scope.observed_head_sha)
    fresh, candidates = repository.acquire_pr_checkout_lease(
        next_scope, owner=scope.principal, lease_root=lease.lease_root,
        review_state=RepoReviewState(next_scope),
    )
    assert fresh.path != lease.path and candidates == ()
    assert not lease.path.exists()


def test_dirty_equivalent_checkout_is_preserved_not_discarded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "active-recovery-turn")
    _source, _original, scope, lease = _rebased_divergent_lease(tmp_path)
    (lease.path / "draft.txt").write_text("working tree draft\n")
    events = []
    monkeypatch.setattr(repository, "_report_retained_candidates",
                        lambda event, *_, **_details: events.append(event))
    monkeypatch.setattr(repository, "_observe_current_pr_head",
                        lambda _scope: scope.observed_head_sha)
    fresh, _ = repository.acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=lease.lease_root,
        review_state=RepoReviewState(scope),
    )
    archive = (lease.lease_root / ".recovery" /
               f"{lease.path.name}-{lease.recovery_id}.checkout.tar.gz")
    assert archive.is_file()
    assert "pr_checkout_lease_preserved_divergent" in events
    assert "pr_checkout_lease_discarded_equivalent" not in events
    assert fresh.path != lease.path


@pytest.mark.parametrize("content", ["pull\trequest\n", "    pull request\n", "pullrequest\n"])
def test_divergent_whitespace_is_unique_work(tmp_path: Path, content: str) -> None:
    source, _original, scope, lease = _rebased_divergent_lease(tmp_path)
    (lease.path / "tracked.txt").write_text(content)
    _git(lease.path, "-c", "user.name=Test", "-c", "user.email=test@example.com",
         "commit", "--amend", "-qam", "whitespace resolution")
    head = _git(lease.path, "rev-parse", "HEAD")
    notices = []
    assert repository._discard_divergent_candidate(
        lease, scope, runner=repository._default_runner, notices=notices,
    )
    shown = subprocess.run(
        ["git", "-C", str(source), "show", f"{notices[0]['ref']}:tracked.txt"],
        capture_output=True, text=True, check=True, env=_fixture_git_env(),
    )
    assert shown.stdout == content
    assert _git(source, "rev-parse", notices[0]["ref"]) == head
    assert Path(notices[0]["bundle"]).is_file()
    assert Path(notices[0]["archive"]).is_file()


@pytest.mark.parametrize("ref", ["refs/heads/main", "refs/tags/fixture-release"])
def test_modified_inherited_clone_ref_forces_preservation(tmp_path: Path, ref: str) -> None:
    source, _original, scope, lease = _rebased_divergent_lease(tmp_path, production_clone=True)
    head = _git(lease.path, "rev-parse", "HEAD")
    _git(lease.path, "update-ref", ref, head)
    assert _git(source, "rev-parse", ref) != head
    notices = []
    assert repository._discard_divergent_candidate(
        lease, scope, runner=repository._default_runner, notices=notices,
    )
    assert notices and Path(notices[0]["bundle"]).is_file()


@pytest.mark.parametrize("ref", ["refs/heads/main", "refs/tags/fixture-release"])
@pytest.mark.parametrize("reachable_from", ["source", "origin"])
def test_moved_source_ref_does_not_force_preservation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ref: str, reachable_from: str,
) -> None:
    source, _original, scope, lease = _rebased_divergent_lease(tmp_path, production_clone=True)
    inherited = _git(lease.path, "rev-parse", ref)
    (source / "later.txt").write_text("source advanced again\n")
    _git(source, "add", "later.txt")
    _git(source, "commit", "-qm", "advance source refs")
    _git(source, "update-ref", ref, "HEAD")
    if reachable_from == "source":
        # Remove origin reachability to isolate the source-current-refs lane.
        _git(lease.path, "update-ref", "-d", "refs/remotes/origin/main")
    else:
        # Move source refs to unrelated history. The inherited tip is now
        # redundant solely through the lease's published origin tracking ref.
        _git(source, "update-ref", "refs/heads/main", scope.observed_head_sha)
        _git(source, "update-ref", "refs/tags/fixture-release", scope.observed_head_sha)
    assert _git(source, "rev-parse", ref) != inherited
    events = []
    monkeypatch.setattr(repository, "_report_retained_candidates",
                        lambda event, *_, **_details: events.append(event))
    monkeypatch.setattr(repository, "_observe_current_pr_head",
                        lambda _scope: scope.observed_head_sha)
    fresh, candidates = repository.acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=lease.lease_root,
        review_state=RepoReviewState(scope),
    )
    assert events == ["pr_checkout_lease_discarded_equivalent"]
    assert not lease.path.exists() and fresh.path != lease.path and candidates == ()
    assert not (lease.lease_root / ".recovery").exists()


@pytest.mark.parametrize("ref", ["refs/heads/main", "refs/tags/fixture-release"])
@pytest.mark.parametrize("control", ["missing_name", "unreachable_source_object"])
def test_inherited_ref_without_source_reachability_is_preserved(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ref: str, control: str,
) -> None:
    source, _original, scope, lease = _rebased_divergent_lease(tmp_path, production_clone=True)
    inherited = _git(lease.path, "rev-parse", ref)
    if control == "missing_name":
        _git(source, "update-ref", "-d", ref)
        # Published reachability alone must not exempt a name absent in source.
        assert not _git(lease.path, "rev-list", inherited, "--not", "--remotes=origin", "--")
    else:
        _git(lease.path, "update-ref", "-d", "refs/remotes/origin/main")
        _git(source, "update-ref", "refs/heads/main", scope.observed_head_sha)
        _git(source, "update-ref", "refs/tags/fixture-release", scope.observed_head_sha)
        _git(source, "update-ref", "-d", "refs/remotes/origin/main")
        assert _git(source, "cat-file", "-t", inherited) == "commit"
        assert _git(source, "rev-parse", ref) != inherited
        assert _git(source, "rev-list", inherited, "--not", "--branches", "--tags",
                    "--remotes=origin", "--")
        assert _git(lease.path, "rev-list", inherited, "--not", "--remotes=origin", "--")
    monkeypatch.setattr(repository, "_observe_current_pr_head",
                        lambda _scope: scope.observed_head_sha)
    events = []
    monkeypatch.setattr(repository, "_report_retained_candidates",
                        lambda event, *_, **_details: events.append(event))
    state = RepoReviewState(scope)
    fresh, candidates = repository.acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=lease.lease_root, review_state=state,
    )
    notice, = [item for item in state.checkout_recovery_notices if "ref" in item]
    unverified, = [item for item in state.checkout_recovery_notices
                   if item.get("reason") == "recovery_bundle_unverified"]
    assert "operator action required:" in unverified["message"]
    assert events == ["pr_checkout_lease_preserved_divergent", "recovery_bundle_unverified"]
    assert fresh.path != lease.path and not lease.path.exists() and candidates == ()
    assert _git(fresh.path, "rev-parse", "HEAD") == scope.observed_head_sha
    import shutil
    import tarfile

    restored = tmp_path / "restored"
    restored.mkdir()
    with tarfile.open(notice["archive"]) as archive:
        archive.extractall(restored, filter="data")
    tree = restored / "worktree"
    seed = tmp_path / "published.git"
    subprocess.run(["git", "clone", "--bare", scope.canonical_origin, str(seed)],
                   check=True, capture_output=True, env=_fixture_git_env())
    _git(seed, "bundle", "unbundle", notice["bundle"])
    shutil.copytree(seed / "objects", tree / ".git/objects")
    assert _git(tree, "rev-parse", ref) == inherited
    assert _git(tree, "show", f"{ref}:base-update.txt") == "advanced base"


@pytest.mark.parametrize("reflog_state", ["expired", "replay", "unique_commit"])
def test_behind_head_with_untracked_file_recovers_empty_incremental_bundle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reflog_state: str,
) -> None:
    import shutil
    import tarfile

    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "active-recovery-turn")
    source, original, scope, lease = _rebased_divergent_lease(tmp_path, production_clone=True)
    replay = _git(lease.path, "rev-parse", "HEAD")
    reflog_commits = [replay]
    if reflog_state == "unique_commit":
        (lease.path / "reflog-only.txt").write_text("unique reflog draft\n")
        _git(lease.path, "add", "reflog-only.txt")
        _git(lease.path, "-c", "user.name=Test", "-c", "user.email=test@example.com",
             "commit", "-qm", "reflog-only work")
        reflog_commits.append(_git(lease.path, "rev-parse", "HEAD"))
    _git(lease.path, "reset", "--hard", original.observed_base_sha)
    if reflog_state == "expired":
        _git(lease.path, "reflog", "expire", "--expire=now", "--all")
        reflog_commits = []
    # Every advertised ref tip is published, regardless of reflog-only work.
    assert not _git(lease.path, "rev-list", "--all", "HEAD",
                    "--not", "--remotes=origin", "--")
    unpublished = _git(lease.path, "rev-list", "--all", "HEAD", "--reflog",
                       "--not", "--remotes=origin", "--").splitlines()
    assert set(reflog_commits) <= set(unpublished)
    if reflog_state == "expired":
        assert not unpublished
    (lease.path / "draft.txt").write_text("untracked draft survives\n")
    monkeypatch.setattr(repository, "_observe_current_pr_head",
                        lambda _scope: scope.observed_head_sha)
    state = RepoReviewState(scope)
    fresh, candidates = repository.acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=lease.lease_root, review_state=state,
    )
    notice, = [item for item in state.checkout_recovery_notices if "ref" in item]
    unverified, = [item for item in state.checkout_recovery_notices
                   if item.get("reason") == "recovery_bundle_unverified"]
    assert "operator action required:" in unverified["message"]
    assert fresh.path != lease.path and not lease.path.exists() and candidates == ()
    assert _git(fresh.path, "rev-parse", "HEAD") == scope.observed_head_sha
    assert _git(source, "rev-parse", notice["ref"]) == original.observed_base_sha
    assert Path(notice["patch"]).is_file()
    bundle = Path(notice["bundle"])
    assert bundle.is_file()
    # Full fallback must be self-contained, not an empty placeholder.
    header = bundle.read_bytes().split(b"\n\n", 1)[0]
    assert not any(line.startswith(b"-") for line in header.splitlines())
    restored = tmp_path / "restored"
    restored.mkdir()
    with tarfile.open(notice["archive"]) as archive:
        archive.extractall(restored, filter="data")
    tree = restored / "worktree"
    seed = tmp_path / "empty.git"
    seed.mkdir()
    _git(seed, "init", "--bare")
    _git(seed, "bundle", "verify", str(bundle))
    _git(seed, "bundle", "unbundle", str(bundle))
    # Verify object presence in an empty object store, not the original lease
    # or an origin clone that could mask missing bundle contents.
    for commit in reflog_commits:
        assert _git(seed, "cat-file", "-t", commit) == "commit"
    shutil.copytree(seed / "objects", tree / ".git/objects")
    for commit in reflog_commits:
        assert commit in _git(tree, "reflog", "show", "--format=%H", "HEAD").splitlines()
        assert _git(tree, "show", f"{commit}:tracked.txt") == "pull request"
    if reflog_state == "unique_commit":
        assert _git(tree, "show", f"{reflog_commits[-1]}:reflog-only.txt") == "unique reflog draft"
    assert (tree / "draft.txt").read_text() == "untracked draft survives\n"
    assert _git(tree, "rev-parse", "HEAD") == original.observed_base_sha
    assert _git(tree, "show", "HEAD:tracked.txt")
    from mimir.plugins.core import policy_scope
    with policy_scope(load_plugins(enable="cultivate").policy):
        assert_lease_attested(_lineage_turn(scope, state), scope, fresh)


@pytest.mark.parametrize("state_kind", ["stash", "two_stashes", "ignored", "branch", "tag"])
def test_divergent_hidden_state_is_recoverable(tmp_path: Path, state_kind: str) -> None:
    import tarfile

    _source, _original, scope, lease = _rebased_divergent_lease(tmp_path)
    if state_kind == "ignored":
        (lease.path / ".git/info/exclude").write_text("secret-draft.txt\n")
        (lease.path / "secret-draft.txt").write_text("ignored work\n")
    else:
        (lease.path / "tracked.txt").write_text("hidden work\n")
        if state_kind in {"stash", "two_stashes"}:
            _git(lease.path, "-c", "user.name=Test", "-c", "user.email=test@example.com",
                 "stash", "push", "-m", "saved draft")
            if state_kind == "two_stashes":
                (lease.path / "tracked.txt").write_text("newer hidden work\n")
                _git(lease.path, "-c", "user.name=Test", "-c", "user.email=test@example.com",
                     "stash", "push", "-m", "second draft")
        else:
            _git(lease.path, "-c", "user.name=Test", "-c", "user.email=test@example.com",
                 "commit", "-qam", "hidden work")
            _git(lease.path, "branch" if state_kind == "branch" else "tag", "saved-draft")
            _git(lease.path, "reset", "--hard", "HEAD~1")
    assert not _git(lease.path, "status", "--porcelain")
    notices = []
    assert repository._discard_divergent_candidate(
        lease, scope, runner=repository._default_runner, notices=notices,
    )
    restored = tmp_path / "restored"
    restored.mkdir()
    with tarfile.open(notices[0]["archive"]) as archive:
        archive.extractall(restored, filter="data")
    tree = restored / "worktree"
    assert not (tree / ".git/objects").exists()
    # Seed objects through a separate origin clone: fetching directly into the
    # restored metadata would negotiate using refs whose objects are absent.
    import shutil
    seed = tmp_path / "published.git"
    subprocess.run(["git", "clone", "--bare", scope.canonical_origin, str(seed)],
                   check=True, capture_output=True, env=_fixture_git_env())
    # Incremental recovery must actually exclude published objects, not merely
    # pass the flag: its header advertises prerequisite commits from origin.
    header = Path(notices[0]["bundle"]).read_bytes().split(b"\n\n", 1)[0]
    assert any(line.startswith(b"-") for line in header.splitlines())
    imported = subprocess.run(
        ["git", "-C", str(seed), "bundle", "unbundle", notices[0]["bundle"]],
        capture_output=True, text=True, env=_fixture_git_env(),
    )
    assert imported.returncode == 0, imported.stderr
    shutil.copytree(seed / "objects", tree / ".git/objects")
    if state_kind == "ignored":
        assert (tree / "secret-draft.txt").read_text() == "ignored work\n"
    else:
        ref = "refs/stash" if state_kind in {"stash", "two_stashes"} else (
            "refs/heads/saved-draft" if state_kind == "branch" else "refs/tags/saved-draft"
        )
        expected = "newer hidden work" if state_kind == "two_stashes" else "hidden work"
        assert _git(tree, "show", f"{ref}:tracked.txt") == expected
        if state_kind == "two_stashes":
            assert _git(tree, "show", "stash@{1}:tracked.txt") == "hidden work"
        heads = _git(tree, "bundle", "list-heads", notices[0]["bundle"])
        assert ref in heads


@pytest.mark.parametrize("gate", [
    "scoped", "base", "substitution", "recovery_ref", "diff",
    "recovery_revisions", "bundle_create", "bundle_verify",
])
def test_divergent_probe_errors_preserve_lease(tmp_path: Path, gate: str) -> None:
    _source, original, scope, lease = _rebased_divergent_lease(tmp_path)
    if gate in {"recovery_ref", "recovery_revisions", "bundle_create", "bundle_verify"}:
        (lease.path / "draft.txt").write_text("draft")
    before = (lease.path / repository._METADATA).read_bytes()
    head = _git(lease.path, "rev-parse", "HEAD")
    reached = []
    base_probes = []

    def runner(argv):
        is_base_probe = argv[3:] == ["merge-base", "--is-ancestor", scope.observed_base_sha, head]
        if is_base_probe:
            base_probes.append(argv)
        fail = (
            (gate == "scoped" and argv[3:] == ["merge-base", "--is-ancestor", scope.observed_head_sha, head])
            or (gate == "base" and is_base_probe and len(base_probes) == 2)
            or (gate == "substitution" and argv[3:] == ["merge-base", "--is-ancestor", lease.base_sha, scope.observed_base_sha])
            or (gate == "recovery_ref" and argv[3:5] == ["rev-parse", "--verify"] and argv[-1].startswith("refs/worklink-lease/"))
            or (gate == "diff" and "diff-tree" in argv)
            or (gate == "recovery_revisions" and argv[3:] == [
                "rev-list", "--objects", "--no-object-names", "--max-count=1",
                "--all", "HEAD", "--not", "--remotes=origin", "--",
            ])
            or (gate == "bundle_create" and argv[3:5] == ["bundle", "create"])
            or (gate == "bundle_verify" and argv[3:5] == ["bundle", "verify"])
        )
        if fail:
            reached.append(argv)
            return subprocess.CompletedProcess(argv, 128, stdout="", stderr="injected probe failure")
        return repository._default_runner(argv)

    expected = "base ancestry inspection failed" if gate == "base" else None
    with pytest.raises(RuntimeError, match=expected):
        repository._discard_divergent_candidate(lease, scope, runner=runner)
    assert reached
    if gate == "base":
        assert len(base_probes) == 2  # substitution passed; final ancestry failed
    assert lease.path.is_dir()
    assert (lease.path / repository._METADATA).read_bytes() == before


@pytest.mark.parametrize("probe_error", [False, True])
def test_foreign_rebind_ancestry_gate_does_not_renew(tmp_path: Path, probe_error: bool) -> None:
    _source, _original, scope, lease = _rebased_divergent_lease(tmp_path)
    # Keep the event within the recorded base bracket to isolate HEAD ancestry.
    scope = replace(scope, observed_base_sha=_original.observed_base_sha)
    before = (lease.path / repository._METADATA).read_bytes()
    head = _git(lease.path, "rev-parse", "HEAD")
    reached = []
    def runner(argv):
        if argv[3:] == ["merge-base", "--is-ancestor", scope.observed_head_sha, head]:
            reached.append(argv)
            if probe_error:
                return subprocess.CompletedProcess(argv, 128, stdout="", stderr="probe failed")
        return repository._default_runner(argv)
    with pytest.raises(RuntimeError, match="cannot be rebound"):
        repository._rebind_foreign_candidate(
            lease, scope, head=head, ttl=timedelta(hours=2), review_state=None,
            runner=runner,
        )
    assert reached
    assert (lease.path / repository._METADATA).read_bytes() == before


@pytest.mark.parametrize("control", ["alternates", "cap", "merge", "old_base", "nonancestor_base"])
def test_divergent_equivalence_guards(tmp_path: Path, control: str) -> None:
    _source, original, scope, lease = _rebased_divergent_lease(tmp_path)
    if control == "alternates":
        (lease.path / ".git/objects/info/alternates").write_text("/missing/objects\n")
        with pytest.raises(RuntimeError):
            repository._discard_divergent_candidate(lease, scope, runner=repository._default_runner)
        assert lease.path.is_dir()
        return
    if control == "nonancestor_base":
        # The published PR head is not an ancestor of the rebased checkout.
        scope = replace(scope, observed_base_sha=original.observed_head_sha)
    if control == "old_base":
        scope = original
    if control == "merge":
        _git(lease.path, "checkout", "-b", "side", scope.observed_base_sha)
        (lease.path / "side.txt").write_text("merge resolution\n")
        _git(lease.path, "add", "side.txt")
        _git(lease.path, "-c", "user.name=Test", "-c", "user.email=test@example.com",
             "commit", "-qm", "side")
        _git(lease.path, "checkout", scope.head_ref)
        _git(lease.path, "-c", "user.name=Test", "-c", "user.email=test@example.com",
             "merge", "--no-ff", "side", "-m", "merge resolution")
        _git(lease.path, "branch", "-D", "side")
    reached = []
    def runner(argv):
        result = repository._default_runner(argv)
        if control == "cap" and argv[3:5] == ["rev-list", "--max-count=501"]:
            reached.append(argv)
            commit = result.stdout.splitlines()[0]
            return subprocess.CompletedProcess(argv, 0, stdout=(commit + "\n") * 501, stderr="")
        return result
    notices = []
    assert repository._discard_divergent_candidate(lease, scope, runner=runner, notices=notices)
    assert notices and Path(notices[0]["bundle"]).is_file()
    if control == "cap":
        assert reached


def test_divergent_live_recheck_prevents_retirement(tmp_path: Path, monkeypatch) -> None:
    from mimir_cultivate import scheduler

    _source, _original, scope, lease = _rebased_divergent_lease(tmp_path)
    calls = []
    def active():
        calls.append(True)
        return set() if len(calls) == 1 else {lease.path}
    monkeypatch.setattr(scheduler, "active_pr_checkout_lease_paths", active)
    with pytest.raises(RuntimeError, match="live PR checkout"):
        repository._discard_divergent_candidate(lease, scope, runner=repository._default_runner)
    assert len(calls) == 2 and lease.path.is_dir()


def test_preserved_notice_reaches_real_checkout_result(tmp_path: Path, monkeypatch) -> None:
    from mimir.plugins.core import policy_scope
    from langgraph.prebuilt import ToolRuntime

    monkeypatch.setattr(repository, "_lease_turn_id", lambda: "active-recovery-turn")
    _source, _original, scope, lease = _rebased_divergent_lease(tmp_path)
    (lease.path / "draft.txt").write_text("recover me\n")
    state = RepoReviewState(scope)
    monkeypatch.setattr(repository, "_observe_current_pr_head", lambda _scope: scope.observed_head_sha)
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(lease.lease_root))
    auth = replace(
        _untainted_ifc_auth(), repo_review_state=state, repo_pr_action_scope=scope,
        repo_pr_scope_registry=RepoPRScopeRegistry((state,)),
    )
    from mimir_cultivate import forge
    monkeypatch.setattr(forge, "_client", lambda _scope: SimpleNamespace())
    monkeypatch.setattr(forge, "remediation_checkout_preflight", lambda *_: (state, None))
    with policy_scope(load_plugins(enable="cultivate").policy):
        result = repository.checkout_scoped_pr(
            scope.canonical_repo, scope.pr_number,
            ToolRuntime(state={}, context=auth, config={}, stream_writer=lambda _: None,
                        tool_call_id="checkout", store=None),
        )
    notices = result["preserved_prior_work"]
    assert len(notices) == 2
    notice, = [item for item in notices if "ref" in item]
    unverified, = [item for item in notices
                   if item.get("reason") == "recovery_bundle_unverified"]
    assert notice["ref"] == f"refs/worklink-lease/{scope.pr_number}/{lease.recovery_id}"
    assert Path(notice["bundle"]).is_file() and Path(notice["archive"]).is_file()
    assert unverified["bundle_id"] == Path(notice["bundle"]).stem
    assert "operator action required:" in unverified["message"]
    assert f"restore --unverified {unverified['bundle_id']}" in unverified["message"]
    assert result["candidate_commits"] == ()
    assert result["path"] != str(lease.path)


@pytest.mark.asyncio
@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.parametrize("disposition", [
    "turn_end", "next_checkout", "bundle", "authored", "edited_merge", "explicit_restore",
])
async def test_unpublished_maintenance_merge_disposition(tmp_path, monkeypatch, disposition):
    from mimir.git_bootstrap import DEFAULT_USER_EMAIL, DEFAULT_USER_NAME
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    origin, _, scope, state = _repo_scope_and_state(
        tmp_path, event_type="pr_mergeability_rebase", advance_base=True,
    )
    auth = _lineage_turn(scope, state)
    tools = repository.RepoGitTools(state, auth_context=auth)
    assert tools.execute(repository.GitMerge()).ok
    held = state.checkout_lease
    if disposition == "authored":
        (held.path / "fix.txt").write_text("Authored repair\n")
        assert tools.execute(repository.GitCommit(("fix.txt",), "Authored repair")).ok
    if disposition == "edited_merge":
        # Same two parents, but an authored edit was included in the merge tree.
        (held.path / "fix.txt").write_text("Authored repair\n")
        _git(held.path, "add", "fix.txt")
        _git(held.path, "-c", f"user.name={DEFAULT_USER_NAME}", "-c", f"user.email={DEFAULT_USER_EMAIL}",
             "commit", "--amend", "--no-edit")
        edited = _git(held.path, "rev-parse", "HEAD")
        held = replace(held, head_sha=edited, lineage={edited: True})
        state.attach_checkout_lease(held)
        state.record_git_head(scope.scope_id, edited)
        repository._write_recovery_record(held.path / repository._METADATA, repository._metadata(held))
    candidate = _git(held.path, "rev-parse", "HEAD")
    root = held.lease_root
    home = tmp_path / "home"
    _configure_test_suites(home, state, test_suites=[
        {"name": "checks", "default": True, "command": "/usr/bin/false"},
    ])
    monkeypatch.setenv("MIMIR_HOME", str(home))

    async def runner(*args, **kwargs):
        return CollectedExecutionResult(1, b"", b"validation failed", False, False, 0, 0)

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ).execute()
    assert not result.ok and result.code == "tests_failed" and result.failed_leg == "checks"
    assert not result.full_suite_evidence and state.full_tested_head is None
    assert _git(origin, "rev-parse", scope.destination_ref) == scope.observed_head_sha

    if disposition == "bundle":
        bundle = repository._preserve_checkout_head(held, candidate, repository._default_runner)
        repository._record_reclaimed_bundle(held, bundle, repository._default_runner)
        held.path.rename(tmp_path / "pre-existing-bundle-source")
        assert repository.list_pr_lease_recovery(root)[0]["status"] == "available"
    elif disposition != "next_checkout":
        repository.cleanup_deferred_pr_checkouts(auth)
        if disposition in {"turn_end", "explicit_restore"}:
            assert not held.path.exists()
            assert state.checkout_lease.head_sha == scope.observed_head_sha
            assert _git(state.checkout_lease.path, "rev-parse", "HEAD") == scope.observed_head_sha
            [entry] = repository.list_pr_lease_recovery(root)
            assert entry["status"] == "superseded"
            if disposition == "explicit_restore":
                _, commits = repository._restore_reclaimed_bundles(
                    state.checkout_lease, scope, review_state=state, runner=repository._default_runner,
                    attest_resume=lambda lease: assert_lease_attested(auth, scope, lease),
                    bundle_id=entry["bundle_id"],
                )
                assert commits == (candidate,)

    later = replace(scope, event_type="pr_changes_requested_stale")
    later_state = RepoReviewState(later)
    later_auth = _lineage_turn(later, later_state)
    monkeypatch.setattr(repository, "_observe_current_pr_head", lambda _: later.observed_head_sha)
    fresh, candidates = repository.acquire_pr_checkout_lease(
        later, owner=later.principal, lease_root=root, review_state=later_state,
        attest_resume=lambda lease: assert_lease_attested(later_auth, later, lease),
    )
    if disposition == "explicit_restore":
        assert candidates == (candidate,)
        assert fresh.head_sha == _git(fresh.path, "rev-parse", "HEAD") == candidate
    elif disposition in {"authored", "edited_merge"}:
        assert candidates == (candidate,)
        assert _git(fresh.path, "show", "HEAD:fix.txt") == "Authored repair"
        assert repository.list_pr_lease_recovery(root) == []
    else:
        assert candidates == () and fresh.path != held.path
        assert fresh.head_sha == _git(fresh.path, "rev-parse", "HEAD") == later.observed_head_sha
        [entry] = [item for item in repository.list_pr_lease_recovery(root) if item["head"] == candidate]
        assert entry["head"] == candidate and entry["status"] == "superseded"
        assert repository.pending_pr_checkout_lease_wakes(root) == []
        restored, commits = repository._restore_reclaimed_bundles(
            fresh, later, review_state=later_state, runner=repository._default_runner,
            attest_resume=lambda lease: assert_lease_attested(later_auth, later, lease),
            bundle_id=entry["bundle_id"],
        )
        assert commits == (candidate,) and restored.head_sha == candidate


@pytest.fixture
def mechanical_maintenance_merge(tmp_path, monkeypatch, repository_git_policy):
    from mimir_cultivate import scheduler

    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setattr(scheduler, "active_pr_checkout_lease_paths", lambda: set())
    _, _, scope, state = _repo_scope_and_state(
        tmp_path, event_type="pr_mergeability_rebase", advance_base=True,
    )
    auth = _lineage_turn(scope, state)
    assert repository.RepoGitTools(state, auth_context=auth).execute(repository.GitMerge()).ok
    lease = state.checkout_lease
    return scope, state, auth, lease


def test_mechanical_maintenance_merge_requires_parent_order(mechanical_maintenance_merge):
    from mimir.git_bootstrap import DEFAULT_USER_EMAIL, DEFAULT_USER_NAME

    scope, _, _, lease = mechanical_maintenance_merge
    head, base = scope.observed_head_sha, scope.observed_base_sha
    tree = _git(lease.path, "rev-parse", "HEAD^{tree}")
    swapped = _git(
        lease.path, "-c", f"user.name={DEFAULT_USER_NAME}", "-c", f"user.email={DEFAULT_USER_EMAIL}",
        "commit-tree", tree, "-p", base, "-p", head, "-m", "Same tree, reversed parents",
    )
    assert _git(lease.path, "show", "-s", "--format=%P%n%T", swapped) == f"{base} {head}\n{tree}"
    assert repository._maintenance_only_merge(lease.path, scope, lease.head_sha, head)
    assert not repository._maintenance_only_merge(lease.path, scope, swapped, head)


def test_mechanical_merge_requires_maintenance_scope(mechanical_maintenance_merge):
    scope, _, _, lease = mechanical_maintenance_merge
    published = scope.observed_head_sha
    assert repository._maintenance_only_merge(lease.path, scope, lease.head_sha, published)
    remediation_scope = replace(scope, event_type="pr_changes_requested_stale")
    assert not repository._maintenance_only_merge(lease.path, remediation_scope, lease.head_sha, published)


@pytest.mark.parametrize("path,content", [
    ("tracked.txt", "Uncommitted tracked work\n"),
    ("notes.txt", "Untracked work\n"),
])
def test_dirty_maintenance_checkout_stays_in_place(mechanical_maintenance_merge, path, content):
    scope, _, _, lease = mechanical_maintenance_merge
    assert repository._maintenance_only_merge(lease.path, scope, lease.head_sha, scope.observed_head_sha)
    edited = lease.path / path
    edited.write_text(content, encoding="utf-8")

    assert not repository.cleanup_pr_checkout_lease(lease, maintenance_only=True)
    assert _git(lease.path, "rev-parse", "HEAD") == lease.head_sha
    assert edited.read_text(encoding="utf-8") == content
    assert repository.list_pr_lease_recovery(lease.lease_root) == []


def test_live_maintenance_checkout_stays_in_place(mechanical_maintenance_merge, monkeypatch):
    from mimir_cultivate import scheduler

    scope, _, _, lease = mechanical_maintenance_merge
    assert repository._maintenance_only_merge(lease.path, scope, lease.head_sha, scope.observed_head_sha)
    assert not _git(lease.path, "status", "--porcelain=v1", "--untracked-files=all")
    monkeypatch.setattr(scheduler, "active_pr_checkout_lease_paths", lambda: {lease.path})

    # No review state is attached here: another turn holds the lease.
    assert not repository.cleanup_pr_checkout_lease(lease, maintenance_only=True)
    assert _git(lease.path, "rev-parse", "HEAD") == lease.head_sha
    assert repository.list_pr_lease_recovery(lease.lease_root) == []


def test_explicitly_restored_maintenance_merge_survives_reclaim(mechanical_maintenance_merge, monkeypatch):
    scope, state, auth, original = mechanical_maintenance_merge
    candidate = original.head_sha
    root = original.lease_root
    repository.cleanup_deferred_pr_checkouts(auth)
    [archived] = repository.list_pr_lease_recovery(root)
    assert (archived["head"], archived["status"]) == (candidate, "superseded")

    restored, candidates = repository._restore_reclaimed_bundles(
        state.checkout_lease, scope, review_state=state, runner=repository._default_runner,
        attest_resume=lambda lease: assert_lease_attested(auth, scope, lease),
        bundle_id=archived["bundle_id"],
    )
    assert candidates == (candidate,) and restored.explicit_restore_head == candidate
    # Restore into the same maintenance scope; otherwise the event-type guard
    # alone would protect the subsequent bundle.
    assert repository._maintenance_only_merge(restored.path, scope, candidate, scope.observed_head_sha)
    [reclaimed] = repository.reclaim_expired_pr_checkout_leases(
        root, now=restored.expires_at + timedelta(seconds=1), event_logger=lambda *_a, **_kw: None,
    )
    assert reclaimed.reclaimed and not restored.path.exists()
    bundle = reclaimed.recovery_bundle
    assert bundle is not None and not bundle.with_suffix(".worktree.tar.gz").exists()
    record = repository._read_recovery_record(bundle, root)
    assert record["head"] == record["lease"]["explicit_restore_head"] == candidate
    assert record["lease"]["action_scope"]["event_type"] == scope.event_type

    monkeypatch.setattr(repository, "_observe_current_pr_head", lambda _: scope.observed_head_sha)
    fresh_state = RepoReviewState(scope)
    fresh_auth = _lineage_turn(scope, fresh_state)
    fresh, candidates = repository.acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=fresh_state,
        attest_resume=lambda lease: assert_lease_attested(fresh_auth, scope, lease),
    )
    assert candidates == (candidate,)
    assert _git(fresh.path, "rev-parse", "HEAD") == fresh.explicit_restore_head == candidate
    assert repository._read_recovery_record(bundle, root)["consumed"] is True


def test_maintenance_bundle_with_worktree_snapshot_is_not_superseded(mechanical_maintenance_merge, monkeypatch):
    import tarfile

    scope, _, _, original = mechanical_maintenance_merge
    candidate = original.head_sha
    root = original.lease_root
    assert repository._maintenance_only_merge(original.path, scope, candidate, scope.observed_head_sha)
    dirty_bytes = b"Unsaved review notes\n"
    (original.path / "notes.txt").write_bytes(dirty_bytes)
    [reclaimed] = repository.reclaim_expired_pr_checkout_leases(
        root, now=original.expires_at + timedelta(seconds=1), event_logger=lambda *_a, **_kw: None,
    )
    assert reclaimed.reclaimed and not original.path.exists()
    bundle = reclaimed.recovery_bundle
    assert bundle is not None
    archive = bundle.with_suffix(".worktree.tar.gz")
    [entry] = repository.list_pr_lease_recovery(root)
    assert (entry["head"], entry["status"]) == (candidate, "available")
    assert repository._read_recovery_record(bundle, root)["lease"]["explicit_restore_head"] is None

    monkeypatch.setattr(repository, "_observe_current_pr_head", lambda _: scope.observed_head_sha)
    fresh_state = RepoReviewState(scope)
    fresh_auth = _lineage_turn(scope, fresh_state)
    fresh, candidates = repository.acquire_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=root, review_state=fresh_state,
        attest_resume=lambda lease: assert_lease_attested(fresh_auth, scope, lease),
    )
    assert candidates == (candidate,)
    assert _git(fresh.path, "rev-parse", "HEAD") == candidate
    # Auto-resume restores the commit; dirty bytes remain in the private snapshot.
    with tarfile.open(archive, "r:gz") as snapshot:
        with snapshot.extractfile("worktree/notes.txt") as notes:
            assert notes.read() == dirty_bytes
    record = repository._read_recovery_record(bundle, root)
    assert record["consumed"] is True and not record.get("superseded_by")


def test_abandon_authored_candidate_from_framework_checkout(tmp_path, monkeypatch):
    from mimir.git_bootstrap import DEFAULT_USER_EMAIL, DEFAULT_USER_NAME
    from mimir.plugins.core import policy_scope
    from mimir_cultivate import forge, scheduler

    origin, _, prior, before = _repo_scope_and_state(
        tmp_path, event_type="pr_mergeability_rebase", advance_base=True,
    )
    held = before.checkout_lease
    root = held.lease_root
    _git(held.path, "-c", f"user.name={DEFAULT_USER_NAME}", "-c", f"user.email={DEFAULT_USER_EMAIL}",
         "merge", "--no-ff", "--no-edit", prior.observed_base_sha)
    merge = _git(held.path, "rev-parse", "HEAD")
    (held.path / "fix.txt").write_text("authored repair\n")
    _git(held.path, "add", "fix.txt")
    _git(held.path, "-c", f"user.name={DEFAULT_USER_NAME}", "-c", f"user.email={DEFAULT_USER_EMAIL}",
         "commit", "-m", "authored repair")
    candidate = _git(held.path, "rev-parse", "HEAD")
    # Authored work still requires explicit abandonment.
    held = replace(held, head_sha=candidate, lineage={merge: True, candidate: True})
    repository._write_recovery_record(held.path / repository._METADATA, repository._metadata(held))
    scope = replace(prior, event_type="pr_changes_requested_stale")
    state = RepoReviewState(scope)
    selected = load_plugins(enable="cultivate").policy
    auth = replace(
        _untainted_ifc_auth(), principal=scope.principal, canonical_principal=scope.principal,
        repo_pr_scope_registry=RepoPRScopeRegistry((state,)), repo_review_state=state,
        repo_pr_action_scope=scope,
    )
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(root))
    monkeypatch.setattr(repository, "_observe_current_pr_head", lambda _: scope.observed_head_sha)
    client = SimpleNamespace(get_pull_request_snapshot=lambda *_: SimpleNamespace(
        state="open", head_sha=scope.observed_head_sha,
    ))
    monkeypatch.setattr(forge, "_client_for_repository", lambda _: client)
    monkeypatch.setattr(forge, "_client", lambda _: client)
    monkeypatch.setattr(forge, "pr_trust_verdict", lambda *_: True)

    args = {"repository": scope.canonical_repo, "pull_request": scope.pr_number}
    with policy_scope(selected):
        prechecked = repository.checkout_scoped_pr(**args, runtime=SimpleNamespace(context=auth))
        assert prechecked["status"] == "resumed"
        assert prechecked["candidate_head"] == candidate
        assert prechecked["published_head"] == scope.observed_head_sha
        assert "from_published_head=true" in prechecked["abandon"]
        resumed = state.checkout_lease
        assert resumed.path == held.path
        auth = _repo_granted_auth(auth, scope, state, follow_on=True, policy=selected)
        identity = (str(resumed.path), resumed.recovery_id)
        auth.ifc_state.framework_pr_checkouts[scope.scope_id] = (identity, (candidate,))
        monkeypatch.setattr(scheduler, "active_pr_checkout_lease_paths", lambda: {resumed.path})
        (resumed.path / "local-draft.txt").write_text("preserve the checkout, including drafts\n")

        abandon = {**args, "from_published_head": True}

        def handler(request):
            result = repository.repo_checkout.func(**abandon, runtime=SimpleNamespace(context=auth))
            return ToolMessage(content=json.dumps(result), tool_call_id=request.tool_call["id"])

        turn = set_current_turn(_ifc_turn(auth))
        try:
            result = BudgetGateMiddleware(policy=selected).wrap_tool_call(
                _make_request("repo_checkout", "abandon-merge", auth, abandon), handler,
            )
        finally:
            reset_current_turn(turn)
    assert result.status == "success", result.content
    checkout = json.loads(result.content)
    assert checkout["status"] == "checked_out"
    assert checkout["head_sha"] == state.git_expected_head == scope.observed_head_sha
    assert (checkout["path"], state.checkout_lease.recovery_id) == identity
    assert _git(state.checkout_lease.path, "rev-parse", "HEAD") == scope.observed_head_sha
    assert _git(origin, "rev-parse", scope.destination_ref) == scope.observed_head_sha
    notice, = checkout["preserved_prior_work"]
    archive = Path(notice["archive"])
    assert _git(archive, "rev-parse", "HEAD") == candidate
    assert (archive / "local-draft.txt").read_text() == "preserve the checkout, including drafts\n"
    entry, = repository.list_pr_lease_recovery(root)
    assert entry["head"] == candidate and entry["status"] == "superseded"


@pytest.mark.parametrize("boundary", ["foreign_pr", "review_only", "delegate"])
def test_checkout_abandon_requires_remediation_scope_and_parent_turn(tmp_path, monkeypatch, boundary):
    from mimir import access_control
    from mimir_cultivate import forge

    review_only = boundary == "review_only"
    _origin, _, scope, state = _repo_scope_and_state(
        tmp_path,
        event_type="pr_opened" if review_only else "pr_changes_requested_stale",
        allowed_operations=_REVIEW_ACTIONS if review_only else None,
    )
    lease = state.checkout_lease
    auth = replace(
        _untainted_ifc_auth(), principal=scope.principal, canonical_principal=scope.principal,
        repo_pr_scope_registry=RepoPRScopeRegistry((state,)), repo_review_state=state,
        repo_pr_action_scope=scope,
    )
    pull_request = scope.pr_number
    if boundary == "foreign_pr":
        pull_request += 1
        monkeypatch.setattr(access_control, "is_configured_github_repo", lambda _: False)
        error = "not configured"
    elif review_only:
        error = "abandonment requires a remediation scope"
    else:
        monkeypatch.setattr(forge, "remediation_checkout_preflight", lambda *_: (state, None))
        monkeypatch.setattr(forge, "_client", lambda _: object())
        monkeypatch.setattr(forge, "pr_trust_verdict", lambda *_: True)
        monkeypatch.setattr("mimir._deepagents_subagent_auth.is_delegated_execution", lambda: True)
        state.revoke_checkout_lease(lease)
        error = "only the parent turn"
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(lease.lease_root))
    with pytest.raises(repository.ToolPolicyRefusal, match=error):
        repository.repo_checkout.func(
            scope.canonical_repo, pull_request, runtime=SimpleNamespace(context=auth),
            from_published_head=True,
        )
    assert lease.path.is_dir()
    assert not repository.list_pr_lease_recovery(lease.lease_root)


@pytest.mark.parametrize("boundary,guard,mutant", [
    ("review_only", "if from_published_head and RepoPRAction.WRITE.value not in scope.allowed_operations:",
     "if False:"),
    ("delegate", "if from_published_head:\n            raise ToolPolicyRefusal(",
     "if False:\n            raise ToolPolicyRefusal("),
])
def test_checkout_abandon_scope_guard_mutation(tmp_path, monkeypatch, boundary, guard, mutant):
    import inspect

    original = repository.checkout_scoped_pr
    source = inspect.getsource(original)
    assert guard in source
    monkeypatch.setattr(repository, "checkout_scoped_pr", original)
    exec("from __future__ import annotations\n" + source.replace(guard, mutant, 1), vars(repository))
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        test_checkout_abandon_requires_remediation_scope_and_parent_turn(tmp_path, monkeypatch, boundary)


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("operation", ["repo_checkout", "repo_status"])
@pytest.mark.parametrize("expiry_point", [None, "handler", "classification", "label_merge"])
def test_provider_checkout_handoff_and_live_result_observation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    async_mode: bool, operation: str, expiry_point: str | None,
) -> None:
    from mimir.tools import budget_gate

    selected = load_plugins(enable="cultivate").policy
    _origin, _source, scope, state = _repo_scope_and_state(tmp_path)
    root = state.checkout_lease.lease_root
    if operation == "repo_checkout":
        root = tmp_path / "provider-leases"
        root.mkdir()
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(root))
    auth = replace(
        _untainted_ifc_auth(), repo_pr_scope_registry=RepoPRScopeRegistry((state,)),
        repo_review_state=state, repo_pr_action_scope=scope,
    )
    auth = _repo_granted_auth(
        auth, scope, state, follow_on=operation != "repo_checkout", policy=selected,
    )
    calls: list[str] = []
    completed = threading.Event()
    competitor_ready = threading.Event()
    release_competitor = threading.Event()
    rebound = []
    threads = []
    original_finish = budget_gate._finish_tool_result
    original_classify = budget_gate._result_labels_for_call
    original_merge = budget_gate._merge_result_labels_from_result
    clock: dict[str, datetime | None] = {"now": None}

    class LeaseClock:
        @staticmethod
        def now(tz):
            return clock["now"] or datetime.now(tz)

    def classify(*args, **kwargs):
        labels = original_classify(*args, **kwargs)
        if expiry_point == "classification":
            clock["now"] = state.checkout_lease.expires_at + timedelta(seconds=1)
        return labels

    def merge(*args, **kwargs):
        original_merge(*args, **kwargs)
        if expiry_point == "label_merge":
            clock["now"] = state.checkout_lease.expires_at + timedelta(seconds=1)

    monkeypatch.setattr(budget_gate, "_result_labels_for_call", classify)
    monkeypatch.setattr(budget_gate, "_merge_result_labels_from_result", merge)

    def run(argv):
        return subprocess.run(
            argv, capture_output=True, text=True, check=False, env=_fixture_git_env(),
        )

    def competitor(lease):
        assert lock_is_held()
        competitor_ready.set()
        assert release_competitor.wait(10)
        rebound.append(repository.recover_pr_checkout_lease(
            lease.path, scope, owner=scope.principal, lease_root=root, runner=run,
        ))
        completed.set()

    def lock_is_held():
        fd = os.open(root, os.O_RDONLY)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return True
            fcntl.flock(fd, fcntl.LOCK_UN)
            return False
        finally:
            os.close(fd)

    def handler(req):
        if operation == "repo_checkout":
            lease, _ = repository.acquire_pr_checkout_lease(
                scope, owner=scope.principal, lease_root=root,
                review_state=state, runner=run,
            )
        else:
            lease = state.checkout_lease
            assert repository.RepoGitTools(state).execute(repository.GitStatus()).ok
        assert lock_is_held()
        if expiry_point is not None:
            monkeypatch.setattr(repository, "datetime", LeaseClock)
            clock["now"] = lease.expires_at + timedelta(
                seconds=(1 if expiry_point == "handler" else -1),
            )
        else:
            thread = threading.Thread(target=competitor, args=(lease,))
            threads.append(thread)
            thread.start()
            assert competitor_ready.wait(5)
        calls.append("handler")
        return ToolMessage(content='{"ok": true}', tool_call_id=req.tool_call["id"])

    def finish(call, capture, result, **kwargs):
        assert lock_is_held()
        assert not completed.is_set()
        calls.append("observed")
        return original_finish(call, capture, result, **kwargs)

    monkeypatch.setattr(budget_gate, "_finish_tool_result", finish)
    ctx = _ifc_turn(auth)
    token = set_current_turn(ctx)
    try:
        request = _make_request(
            operation, "provider", auth,
            {"repository": scope.canonical_repo, "pull_request": scope.pr_number},
        )
        if async_mode:
            async def async_handler(req):
                return handler(req)

            result = asyncio.run(BudgetGateMiddleware(selected).awrap_tool_call(request, async_handler))
        else:
            result = BudgetGateMiddleware(selected).wrap_tool_call(request, handler)
    finally:
        release_competitor.set()
        reset_current_turn(token)
    if expiry_point is not None:
        assert result.status == "error"
        assert "expired or changed" in str(result.content)
        assert calls == (["handler"] if expiry_point == "handler" else ["handler", "observed"])
        if expiry_point == "label_merge":
            assert ctx.ifc_labels.has_untrusted_active_ingest
    else:
        assert result.status != "error", result.content
        assert calls == ["handler", "observed"]
        assert completed.wait(10)
        assert rebound[0].recovery_id != state.checkout_lease.recovery_id
        threads[0].join(timeout=10)


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["factory", "cleanup", "config_refusal_cleanup"])
async def test_repo_test_checkout_io_keeps_event_loop_progressing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stage: str,
) -> None:
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    _origin, _source, scope, state = _repo_scope_and_state(tmp_path)
    lease = state.checkout_lease
    home = tmp_path / "home"
    command = "/usr/bin/true"
    if stage == "config_refusal_cleanup":
        command += f" {lease.path}"
    _configure_worklink_test(home, command)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    release = threading.Event()
    finished = threading.Event()
    factory_arguments = []

    def blocking_io():
        loop.call_soon_threadsafe(entered.set)
        try:
            # A finite guard lets the synchronous mutation fail without hanging.
            assert release.wait(3), "checkout IO blocked the event-loop ticker"
        finally:
            finished.set()

    def checkout(source, **kwargs):
        factory_arguments.append((source, kwargs))
        if stage == "factory":
            blocking_io()
        return SimpleNamespace(
            path=source, capability=SimpleNamespace(path=source),
            close=blocking_io if stage != "factory" else lambda: None,
        )

    async def runner(*args, **kwargs):
        return CollectedExecutionResult(0, b"ok", b"", False, False, 0, 0)

    task = asyncio.create_task(repository.RepoProjectTests(
        state, runner=runner, checkout_factory=checkout,
    ).execute())
    try:
        await asyncio.wait_for(entered.wait(), 5)
        # This coroutine is the ticker: it must run while IO is still blocked,
        # not merely after a queued callback finally runs on a stalled loop.
        assert not finished.is_set()
    finally:
        release.set()
        if stage == "config_refusal_cleanup":
            with pytest.raises(repository.ProjectTestRefusal) as refusal:
                await task
            assert refusal.value.code == "test_config_invalid"
        else:
            assert (await task).ok
    assert factory_arguments == [(lease.path, {
        "scope_id": scope.scope_id, "pr_number": scope.pr_number, "known_sensitive": (),
        "shared_execution": True,
        "build_output_dirs": (b"target", b"node_modules"),
    })]
    assert state.checkout_lease is lease
    assert lease.path.exists()


@pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="requires Linux procfs")
@pytest.mark.asyncio
@pytest.mark.parametrize("exit_code", [0, 7])
async def test_repo_test_cleanup_rpc_failure_preserves_result_and_sweep_reclaims_tree(
    tmp_path, monkeypatch, caplog, exit_code,
):
    from mimir_cultivate import contained_checkout
    from mimir_cultivate.contained_execution import CollectedExecutionResult
    from mimir_cultivate.worklink import checkout, worker_exec
    from mimir_cultivate.worklink.worker_client import WorkerClient
    from tests.test_contained_checkout import _roots

    _origin, _source, _scope, state = _repo_scope_and_state(tmp_path)
    home = tmp_path / "home"
    _configure_worklink_test(home)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    root, _ = _roots(tmp_path, monkeypatch)
    homes = tmp_path / "worker-homes"
    homes.mkdir()
    ids = SimpleNamespace(mimir_uid=os.getuid(), worklink_uid=os.getuid(), worklink_gid=os.getgid())
    for module in (contained_checkout, checkout, worker_exec):
        monkeypatch.setattr(module, "get_identities", lambda: ids)
    monkeypatch.setattr(worker_exec, "REPO_TEST_CHECKOUT_ROOT", root)
    monkeypatch.setattr(worker_exec, "HOME_ROOT", homes)
    issued, trees, close_calls = [], [], []

    def factory(source, **kwargs):
        result = contained_checkout.create_repo_test_checkout(source, **kwargs)
        issued.append(result)
        return result

    def fail_close(_client, fd, **kwargs):
        close_calls.append(True)
        assert issued[0].path.exists()
        independent = os.open(".", os.O_RDONLY | os.O_DIRECTORY, dir_fd=fd)
        try:
            fcntl.flock(independent, fcntl.LOCK_EX | fcntl.LOCK_NB)
        finally:
            os.close(independent)
        raise RuntimeError("executor cleanup unavailable")

    monkeypatch.setattr(WorkerClient, "close_repo_test", fail_close)

    async def runner(argv, capability, *args, **kwargs):
        fd = capability.duplicate_fd()
        try:
            execution = worker_exec._execution_checkout_fd(
                list(argv), fd, homes / "unused", checkout_root=root,
            )
            os.close(execution)
            trees.append(worker_exec._repo_test_execution_boundary(fd))
        finally:
            os.close(fd)
        return CollectedExecutionResult(exit_code, b"actual test output", b"actual diagnostics", False, False, 0, 0)

    result = await repository.RepoProjectTests(state, runner=runner, checkout_factory=factory).execute()
    assert result.returncode == exit_code
    assert result.ok is (exit_code == 0)
    assert "actual test output" in result.stdout
    assert "actual diagnostics" in result.stderr
    assert close_calls == [True]
    assert not issued[0].path.parent.exists()
    with pytest.raises(ValueError, match="closed"):
        issued[0].authorization.duplicate_fd()
    assert "execution-tree cleanup deferred to sweeper" in caplog.text
    assert trees and all(tree.exists() for tree in trees)
    worker_exec._sweep_repo_test_execution_trees()
    assert all(not tree.exists() for tree in trees)


@pytest.mark.asyncio
@pytest.mark.parametrize("during", ["factory", "runner", "cleanup"])
async def test_repo_test_cancellation_settles_checkout_and_removes_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, during: str,
) -> None:
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    _origin, _source, _scope, state = _repo_scope_and_state(tmp_path)
    lease = state.checkout_lease
    home = tmp_path / "home"
    _configure_worklink_test(home)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    loop = asyncio.get_running_loop()
    factory_entered = asyncio.Event()
    runner_entered = asyncio.Event()
    cleanup_entered = asyncio.Event()
    release_factory = threading.Event()
    release_cleanup = threading.Event()
    path = tmp_path / "snapshots" / "attempt" / "checkout"
    closed = []

    def checkout(source, **kwargs):
        path.mkdir(parents=True)
        (path / "partial").write_text("half-created snapshot")
        loop.call_soon_threadsafe(factory_entered.set)
        assert release_factory.wait(5)
        contained = repository.ContainedCheckout(
            path, SimpleNamespace(close=lambda: closed.append(True)),
            SimpleNamespace(destination=path),
        )

        def close():
            loop.call_soon_threadsafe(cleanup_entered.set)
            assert release_cleanup.wait(5)
            contained.close()

        return SimpleNamespace(path=path, capability=contained.capability, close=close)

    async def runner(*args, **kwargs):
        assert during != "factory", "cancelled snapshot must not launch a worker"
        runner_entered.set()
        if during == "runner":
            await asyncio.Event().wait()
        return CollectedExecutionResult(0, b"ok", b"", False, False, 0, 0)

    task = asyncio.create_task(repository.RepoProjectTests(
        state, runner=runner, checkout_factory=checkout,
    ).execute())
    try:
        await asyncio.wait_for(factory_entered.wait(), 5)
        assert path.exists()
        if during == "factory":
            task.cancel()
            await asyncio.sleep(0)
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
        release_factory.set()
        if during == "runner":
            await asyncio.wait_for(runner_entered.wait(), 5)
            task.cancel()
        await asyncio.wait_for(cleanup_entered.wait(), 5)
        task.cancel()
        await asyncio.sleep(0)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done(), "cancellation must wait for checkout removal"
        assert path.exists()
    finally:
        release_factory.set()
        release_cleanup.set()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert closed == [True]
    assert not path.parent.exists()
    assert state.checkout_lease is lease
    assert lease.path.exists()
    assert state.full_tested_head is None


@pytest.mark.asyncio
@pytest.mark.parametrize("failure, code, reason, message", [
    (repository.SnapshotCredentialsRefused(1), "test_snapshot_credentials_refused",
     "snapshot_credentials", "project test snapshot contains credential-like material"),
    (repository.SnapshotEmbeddedRepository(), "test_snapshot_embedded_repository",
     "snapshot_embedded_repository", "project test snapshot source contains an embedded Git repository"),
    (OSError("private path"), "test_snapshot_unavailable",
     "snapshot_unavailable", "project test snapshot is unavailable"),
])
async def test_repo_test_threaded_factory_preserves_refusals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    failure: Exception, code: str, reason: str, message: str,
) -> None:
    _origin, _source, scope, state = _repo_scope_and_state(tmp_path)
    home = tmp_path / "home"
    _configure_worklink_test(home)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    events = []

    async def log_event(name, **fields):
        events.append((name, fields))

    monkeypatch.setattr(repository, "safe_log_event", log_event)

    def refused(*args, **kwargs):
        raise failure

    async def runner(*args, **kwargs):
        pytest.fail("refused snapshot must never launch a worker")

    with pytest.raises(repository.ProjectTestRefusal) as refusal:
        await repository.RepoProjectTests(
            state, runner=runner, checkout_factory=refused,
        ).execute()
    assert refusal.value.code == code
    assert str(refusal.value) == message
    assert refusal.value.__cause__ is failure
    assert refusal.value.execution_started and refusal.value.fixed_message
    assert events == [("repo_test_containment_refused", {
        "reason_code": reason, "repository": scope.canonical_repo,
        "pull_request": scope.pr_number,
        "detail": "other:" + type(failure).__name__,
    })]


@pytest.mark.asyncio
async def test_provider_project_tests_run_fixed_command_in_contained_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    _origin, _source, _scope, state = _repo_scope_and_state(tmp_path)
    home = tmp_path / "home"
    _configure_worklink_test(home)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    calls = []

    async def run(argv, capability, environment, projections, **kwargs):
        calls.append((argv, capability, environment, projections, kwargs))
        return CollectedExecutionResult(0, b"ok", b"", False, False, 0, 0)

    def checkout(source, **kwargs):
        capability = SimpleNamespace(path=source)
        return SimpleNamespace(path=source, capability=capability, close=lambda: None)

    result = await repository.RepoProjectTests(
        state, runner=run, checkout_factory=checkout,
    ).execute()
    assert result.ok is True
    argv, capability, environment, projections, _kwargs = calls[0]
    assert argv == ("/usr/bin/true", "-q")
    assert capability.path == state.checkout_lease.path
    assert environment["GIT_CONFIG_KEY_0"] == "safe.directory"
    assert "GITHUB_TOKEN" not in environment
    assert projections == ()


@pytest.mark.asyncio
@pytest.mark.parametrize("runner_kind", ["relative", "bare", "absolute"])
async def test_repo_test_runner_executes_from_validated_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, runner_kind: str,
) -> None:
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    _origin, _source, _scope, state = _repo_scope_and_state(tmp_path)
    root = state.checkout_lease.path
    tools = root / "tools"
    tools.mkdir()
    script = tmp_path / "absolute-verify" if runner_kind == "absolute" else tools / "verify"
    script.write_text('#!/bin/sh\npwd > "$1"\nprintf "%s\\n" "$@" >> "$1"\n')
    script.chmod(0o755)
    marker = tmp_path / "invoked"
    if runner_kind == "bare":
        # A bare name still uses the fixed system PATH, not tools/verify.
        command = "git --version"
    elif runner_kind == "absolute":
        command = str(script)
    else:
        command = "./tools/verify"
    home = tmp_path / "home"
    _configure_worklink_test(home, f"{command} {marker} argument" if runner_kind != "bare" else command)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.chdir(tmp_path)
    calls = []

    async def run(argv, capability, environment, projections, **kwargs):
        calls.append(argv)
        completed = subprocess.run(
            argv, cwd=capability.path, env=environment, capture_output=True, check=False,
        )
        return CollectedExecutionResult(
            completed.returncode, completed.stdout, completed.stderr, False, False, 0, 0,
        )

    def checkout(source, **kwargs):
        return SimpleNamespace(
            path=source, capability=SimpleNamespace(path=source), close=lambda: None,
        )

    result = await repository.RepoProjectTests(
        state, runner=run, checkout_factory=checkout,
    ).execute()
    assert result.ok, result
    assert len(calls) == 1
    if runner_kind == "bare":
        assert calls[0] == ("/usr/bin/git", "--version")
        assert not marker.exists()
    else:
        assert calls[0] == (("./tools/verify" if runner_kind == "relative" else str(script)),
                            str(marker), "argument")
        assert marker.read_text().splitlines() == [str(root), str(marker), "argument"]


@pytest.mark.asyncio
@pytest.mark.parametrize("case", [
    "parent", "relative_symlink", "absolute_symlink", "directory", "nonexecutable", "missing",
])
async def test_repo_test_relative_runner_refuses_unresolvable_or_escaping_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str,
) -> None:
    _origin, _source, _scope, state = _repo_scope_and_state(tmp_path)
    root = state.checkout_lease.path
    tools = root / "tools"
    tools.mkdir()
    marker = tmp_path / "invoked"
    outside = root.parent / "outside-verify"
    outside.write_text(f'#!/bin/sh\n: > "{marker}"\n')
    outside.chmod(0o755)
    runner_path = tools / "verify"
    if case == "parent":
        command = "../outside-verify"
    else:
        command = "./tools/verify"
        if case == "relative_symlink":
            runner_path.symlink_to("../../outside-verify")
        elif case == "absolute_symlink":
            runner_path.symlink_to(outside)
        elif case == "directory":
            runner_path.mkdir()
        elif case == "nonexecutable":
            runner_path.write_text(f'#!/bin/sh\n: > "{marker}"\n')
            runner_path.chmod(0o644)
    home = tmp_path / "home"
    _configure_worklink_test(home, command)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.chdir(tmp_path)
    calls = []

    async def forbidden(*args, **kwargs):
        calls.append(args)
        pytest.fail("refused runner must not execute")

    def checkout(source, **kwargs):
        pytest.fail("refused runner must not create a snapshot")

    with pytest.raises(repository.ProjectTestRefusal) as error:
        await repository.RepoProjectTests(
            state, runner=forbidden, checkout_factory=checkout,
        ).execute()
    assert error.value.code == "test_command_unresolvable"
    assert not error.value.execution_started
    assert not calls and not marker.exists()


def _two_leg_suites(command: str) -> list[dict]:
    return [{
        "name": "python", "default": True, "selector_prefixes": ["tests/"],
        "legs": [
            {"name": "core", "command": command},
            {"name": "cultivate", "command": command,
             "env": {"MIMIR_PLUGINS": "cultivate"},
             "default_paths": ["tests", "plugins/cultivate/tests"]},
        ],
    }]


@pytest.mark.asyncio
@pytest.mark.parametrize("selectors", [(), ("tests/native_records.rs::native_records",)])
async def test_repo_test_node_setup_once_before_mapped_nextest_legs(tmp_path, monkeypatch, selectors):
    import os
    from mimir_cultivate.worklink import worker_exec
    from mimir_cultivate.contained_execution import CollectedExecutionResult
    from tests.test_repo_tools import _snapshot_checkout_factory

    _fake_compile_scheduler(monkeypatch)
    _, _, _, state = _repo_scope_and_state(tmp_path)
    root = state.checkout_lease.path
    _nextest_fixture(root)
    binaries = tmp_path / "bin"
    binaries.mkdir()
    npm = binaries / "npm"
    npm.write_text(
        '#!/bin/sh\n'
        'test "$*" = "ci --prefix tests/mcp --ignore-scripts" || exit 42\n'
        'mkdir -p tests/mcp/node_modules\n'
        'echo installed > tests/mcp/node_modules/ajv\n'
        'echo "${MIMIR_PLUGINS-unset}"\n'
    )
    cargo = binaries / "cargo"
    cargo.write_text(
        '#!/bin/sh\ntest -f tests/mcp/node_modules/ajv || exit 43\n'
        'echo "        PASS [   0.001s] fixture::native_records native_records" >&2\n'
    )
    for executable in (npm, cargo):
        executable.chmod(0o755)
    monkeypatch.setattr(repository, "_PATH", f"{binaries}:{repository._PATH}")
    monkeypatch.setenv("MIMIR_PLUGINS", "ambient")
    monkeypatch.setenv("NODE_OPTIONS", "--require=/controller/evil")
    monkeypatch.setenv("NPM_TOKEN", "controller-secret")
    home = tmp_path / "home"
    _configure_test_suites(home, state, test_suites=[{
        "name": "focused", "default": True, "selector_suffixes": [".rs"],
        "setup": [
            {"name": "node", "command": "npm ci --prefix tests/mcp --ignore-scripts",
             "env": {"MIMIR_PLUGINS": "cultivate"}},
            {"name": "ready", "command": "/usr/bin/true"},
        ],
        "legs": [
            {"name": "core", "command": "cargo nextest run --locked",
             "default_paths": ["tests/native_records.rs"]},
            {"name": "second", "command": "cargo nextest run --locked",
             "default_paths": ["tests/native_records.rs"]},
        ],
    }])
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE", raising=False)
    if selectors:
        monkeypatch.setenv("MIMIR_HEAVY_LOCK_FILE", str(tmp_path / "heavy.lock"))
        (root / "scripts").mkdir()
        (root / "scripts/heavy_run.sh").write_text("#!/bin/sh\nexit 99\n")
    calls, issued = [], []
    homes = tmp_path / "worker-homes"
    homes.mkdir()
    monkeypatch.setattr(worker_exec, "HOME_ROOT", homes)
    monkeypatch.setattr(worker_exec, "get_identities", lambda: SimpleNamespace(
        mimir_uid=os.getuid(), worklink_uid=os.getuid(), worklink_gid=os.getgid(),
    ))

    async def runner(argv, capability, environment, projections, **kwargs):
        calls.append(argv)
        assert capability.path == issued[0] != root
        assert not {"HOME", "MIMIR_HOME", "NODE_OPTIONS", "NPM_TOKEN"} & environment.keys()
        assert not any(key.startswith("MIMIR_HEAVY_") for key in environment)
        assert projections == ()
        assert environment.get("MIMIR_PLUGINS") == ("cultivate" if len(calls) == 1 else None)
        # Use the executor's real copy selection and per-launch HOME cleanup.
        # Running directly in capability.path hid the production per-leg copy bug.
        leg_home = homes / kwargs["identifier"]
        leg_home.mkdir()
        source_fd = os.open(capability.path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            execution_fd = worker_exec._execution_checkout_fd(
                list(argv), source_fd, leg_home,
                checkout_root=worker_exec.REPO_TEST_CHECKOUT_ROOT,
            )
            try:
                process = subprocess.run(
                    argv, cwd=f"/proc/self/fd/{execution_fd}", env=environment,
                    pass_fds=(execution_fd,), capture_output=True,
                )
            finally:
                os.close(execution_fd)
        finally:
            os.close(source_fd)
            worker_exec._cleanup_home(leg_home)
        return CollectedExecutionResult(
            process.returncode, process.stdout, process.stderr, False, False, 0, 0,
        )

    def checkout_factory(source, **kwargs):
        checkout = _snapshot_checkout_factory(tmp_path, issued)(source, **kwargs)
        snapshot_close = checkout.close

        def close():
            # Model the checkout-scoped cleanup hook as well as per-leg cleanup.
            fd = os.open(checkout.path, os.O_RDONLY | os.O_DIRECTORY)
            try:
                boundary = worker_exec._repo_test_execution_boundary(fd)
            finally:
                os.close(fd)
            worker_exec.rmtree_missing_ok(boundary)
            snapshot_close()

        checkout.close = close
        return checkout

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=checkout_factory,
    ).execute(selectors)
    assert not list(homes.iterdir())
    assert result.returncode == 0
    expression = "(package(=fixture) & kind(test) & binary(=native_records)"
    expression += " & test(=native_records))" if selectors else ")"
    expected_leg = (str(cargo), "nextest", "run", "--locked", "-p", "fixture", "-E", expression)
    assert calls == [
        (str(npm), "ci", "--prefix", "tests/mcp", "--ignore-scripts"),
        ("/usr/bin/true",), expected_leg, expected_leg,
    ]
    assert result.ok and result.code == "tests_passed" and result.suite == "focused"
    assert [step["name"] for step in result.setup] == ["node", "ready"]
    assert [leg["name"] for leg in result.legs] == ["core", "second"]
    assert result.command == expected_leg
    assert [leg["command"] for leg in result.legs] == [expected_leg, expected_leg]
    assert result.setup[0]["stdout"] == "cultivate\n"
    assert not (root / "tests/mcp/node_modules").exists()
    assert not issued[0].exists()
    assert state.full_tested_head == (None if selectors else state.git_expected_head)


@pytest.mark.asyncio
@pytest.mark.parametrize("selectors", [(), ("tests/test_changed.py",)])
@pytest.mark.parametrize("exit_code,timed_out,overflow", [
    (1, False, False), (None, True, False), (0, False, True),
])
async def test_repo_test_setup_failure_never_runs_legs(
    tmp_path, monkeypatch, selectors, exit_code, timed_out, overflow,
):
    from mimir_cultivate.contained_execution import CollectedExecutionResult
    from tests.test_repo_tools import _snapshot_checkout_factory

    _, _, scope, state = _repo_scope_and_state(tmp_path)
    root = state.checkout_lease.path
    (root / "tests").mkdir()
    (root / "tests/test_changed.py").write_text("def test_changed(): pass\n")
    suites = _two_leg_suites("/usr/bin/true")
    suites[0]["setup"] = [
        {"name": "node", "command": "/usr/bin/false ci --prefix tests/mcp --ignore-scripts"},
        {"name": "second", "command": "/usr/bin/true"},
    ]
    home = tmp_path / "home"
    _configure_test_suites(home, state, test_suites=suites)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE", raising=False)
    # All fallback paths are validated before setup, too.
    (root / "plugins/cultivate/tests").mkdir(parents=True)
    calls, issued = [], []

    async def runner(argv, *args, **kwargs):
        calls.append(argv)
        return CollectedExecutionResult(
            exit_code, b"1 passed in 0.01s\n" + (b"x" * 99 + b"\n") * 90,
            b"error context\n" * 500,
            timed_out, overflow, 0, 0,
        )

    real = repository.RepoProjectTests
    monkeypatch.setattr(repository, "_state", lambda *args: state)
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=_snapshot_checkout_factory(tmp_path, issued),
    ))
    result = await repository.repo_test.coroutine(scope.canonical_repo, scope.pr_number, selectors)
    assert result["code"] == "test_setup_failed" and result["ok"] is False
    assert result["returncode"] == exit_code
    assert result["command"] == ("/usr/bin/false", "ci", "--prefix", "tests/mcp", "--ignore-scripts")
    assert result["failed_setup"] == "node" and result["failed_leg"] is None
    assert result["legs"] == () and len(result["setup"]) == 1
    assert "pytest_summary" not in result and result["failing_node_ids"] == []
    assert result["setup"][0]["pytest_summary"] is None
    assert len(result["stdout"]) == 8000 and len(result["stderr"]) == 4000
    assert result["output_limited"] and not result["full_suite_evidence"]
    assert "suite setup failed" in result["remediation_guidance"]
    assert len(calls) == 1 and state.full_tested_head is None
    assert not issued[0].exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("elapsed", [3.0, 10.0])
async def test_repo_test_setup_has_own_timeout_budget(tmp_path, monkeypatch, elapsed):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    suites = _two_leg_suites("/usr/bin/true")
    suites[0]["setup"] = [{"name": "node", "command": "/usr/bin/true ci"}]
    _configure_test_suites(tmp_path / "home", state, test_suites=suites)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    now = [100.0]
    monkeypatch.setattr(repository, "time", SimpleNamespace(monotonic=lambda: now[0]))
    commands, budgets, workers = [], [], []

    async def runner(argv, capability, environment, projections, **kwargs):
        commands.append(argv)
        workers.append(kwargs["identifier"])
        assert argv[:2] == ("sh", "./scripts/heavy_run.sh")
        assert environment["MIMIR_HEAVY_LOCK_FILE"] == str(tmp_path / "heavy.lock")
        budgets.append(float(argv[5].removesuffix("s")))
        queued = 20.0
        now[0] += queued
        started = now[0]
        now[0] += elapsed if len(commands) == 1 else 1.0
        return CollectedExecutionResult(
            0, b"", _lease_start(kwargs["identifier"], started), False, False, 0, 0,
        )

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory, timeout=10.0,
    ).execute(job_checkpoint=lambda *, worker: None)
    assert commands[0][10:] == ("/usr/bin/true", "ci")
    assert result.ok and budgets == [10.0, 10.0, 10.0]
    assert len(set(workers)) == 3
    assert [step["name"] for step in result.setup] == ["node"]
    assert [leg["name"] for leg in result.legs] == ["core", "cultivate"]
    assert [leg["command"] for leg in result.legs] == [argv[10:] for argv in commands[1:]]
    assert result.command == commands[-1][10:]


@pytest.mark.asyncio
@pytest.mark.parametrize("setup_exit", [0, 1])
@pytest.mark.parametrize("lane_timeout", [False, True])
async def test_repo_test_setup_command_suite_background_completion(tmp_path, monkeypatch, setup_exit, lane_timeout):
    from mimir import repo_test_jobs
    from mimir_cultivate import forge
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    scope = state.action_scope
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    _configure_test_suites(tmp_path / "home", state, test_suites=[{
        "name": "checks", "default": True, "command": "/usr/bin/true --lane checks",
        "timeout_s": 5400, "ci_gated": True,
        "setup": [{"name": "node", "command": "/usr/bin/true ci --ignore-scripts"}],
    }])
    events = []

    async def complete(event):
        events.append(event)
        return True

    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", complete)
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    monkeypatch.setattr(repository, "_state", lambda *args: state)
    monkeypatch.setattr(forge, "_client", lambda scope: object())
    monkeypatch.setattr(forge, "_live_pr_head", lambda *args: scope.observed_head_sha)
    monkeypatch.setattr(repository, "was_superseded_by_own_push", lambda *args: False)
    calls = []

    async def runner(argv, *args, **kwargs):
        calls.append(argv[10:])
        timed_out = len(calls) > 1 and lane_timeout
        return CollectedExecutionResult(
            setup_exit if len(calls) == 1 else (143 if timed_out else 0),
            b"" if timed_out else b"output", _lease_start(
                kwargs["identifier"], repository.time.monotonic(),
            ), timed_out, False, 0, 0,
        )

    real = repository.RepoProjectTests
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    runtime = SimpleNamespace(context=replace(
        _untainted_ifc_auth(), principal=scope.principal, channel_id="repo-test-setup",
        repo_review_state=state,
    ))
    queued = await repository.repo_test.coroutine(scope.canonical_repo, scope.pr_number, runtime=runtime)
    assert queued["status"] == "queued"
    job = registry.jobs[queued["job_id"]]
    await job.task
    [event] = events
    result = json.loads(event.content)["result"]
    assert result["code"] == (
        "test_setup_failed" if setup_exit else "test_timeout" if lane_timeout else "tests_passed"
    )
    passed = setup_exit == 0 and not lane_timeout
    assert result["ok"] is passed
    assert result["setup"][0]["returncode"] == setup_exit
    assert result["ci_gated"] is True
    assert result["timeout_s"] == (1800 if setup_exit else 5400)
    assert "local run is advisory" in result["remediation_guidance"]
    if not setup_exit and lane_timeout:
        assert result["timeout_phase"] == "unknown"
        assert "this lane could not complete within 5400s; it is not a failed check." in result["remediation_guidance"]
    assert result["full_suite_evidence"] is passed
    assert calls == (
        [("/usr/bin/true", "ci", "--ignore-scripts")] if setup_exit else
        [("/usr/bin/true", "ci", "--ignore-scripts"), ("/usr/bin/true", "--lane", "checks")]
    )
    assert state.full_tested_head == (state.git_expected_head if passed else None)
    assert len(job.record["workers"]) == (1 if setup_exit else 2)
    assert len(result["legs"]) == (0 if setup_exit else 1)
    if not setup_exit:
        assert result["command"] == result["legs"][0]["command"] == ["/usr/bin/true", "--lane", "checks"]


@pytest.mark.asyncio
async def test_repo_test_missing_setup_cannot_supply_full_suite_evidence(tmp_path, monkeypatch):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    _, _, _, state = _repo_scope_and_state(tmp_path)
    home = tmp_path / "home"
    _configure_test_suites(home, state, test_suites=[{
        "name": "checks", "default": True, "command": "/usr/bin/true",
        # Setup/leg names are separate namespaces: equal names ensure the
        # coverage guard, not merely the name-equality guard, catches omission.
        "setup": [{"name": "checks", "command": "/usr/bin/true"}],
    }])
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE", raising=False)
    real_zip = zip

    def skip_setup(*items):
        rows = real_zip(*items)
        # Fault-inject a worker path skipping setup. Successful test legs alone
        # must not authorize the default-suite push gate.
        return iter(list(rows)[1:]) if len(items) == 4 else rows

    monkeypatch.setattr(repository, "zip", skip_setup, raising=False)

    async def runner(*args, **kwargs):
        return CollectedExecutionResult(0, b"", b"", False, False, 0, 0)

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ).execute()
    assert result.setup == () and len(result.legs) == 1
    assert not result.full_suite_evidence and state.full_tested_head is None


@pytest.mark.asyncio
@pytest.mark.parametrize("selectors", [(), ("tests/test_changed.py", "tests/test_related.py")])
async def test_repo_test_legs_process_env_and_selectors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, selectors: tuple[str, ...],
) -> None:
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    _origin, _source, _scope, state = _repo_scope_and_state(tmp_path)
    root = state.checkout_lease.path
    (root / "tools").mkdir()
    script = root / "tools" / "verify"
    script.write_text('#!/bin/sh\nprintf "%s|%s\\n" "${MIMIR_PLUGINS-unset}" "$*"\n')
    script.chmod(0o755)
    (root / "tests").mkdir()
    (root / "tests/test_changed.py").write_text("def test_changed(): pass\n")
    (root / "tests/test_related.py").write_text("def test_related(): pass\n")
    (root / "plugins/cultivate/tests").mkdir(parents=True)
    home = tmp_path / "home"
    _configure_test_suites(home, state, test_suites=_two_leg_suites("./tools/verify"))
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_PLUGINS", "ambient")
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE", raising=False)
    calls = []

    async def runner(argv, capability, environment, projections, **kwargs):
        calls.append(argv)
        process = subprocess.run(argv, cwd=capability.path, env=environment, capture_output=True, check=False)
        return CollectedExecutionResult(process.returncode, process.stdout, process.stderr,
                                        False, False, 0, 0)

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ).execute(selectors)
    assert result.ok and result.failed_leg is None
    expected = selectors or ()
    assert calls[0] == ("./tools/verify", *expected)
    assert calls[1] == ("./tools/verify", *(selectors or ("tests", "plugins/cultivate/tests")))
    assert result.command == calls[1]
    assert [leg["command"] for leg in result.legs] == calls
    assert result.command_args_omitted == 0
    assert [leg["command_args_omitted"] for leg in result.legs] == [0, 0]
    assert result.legs[0]["stdout"] == f"unset|{' '.join(expected)}\n"
    assert result.legs[1]["stdout"] == (
        f"cultivate|{' '.join(selectors or ('tests', 'plugins/cultivate/tests'))}\n"
    )
    assert state.full_tested_head == (state.git_expected_head if not selectors else None)


@pytest.mark.asyncio
async def test_repo_test_parametrized_selector_runs_exact_pytest_case(tmp_path, monkeypatch):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    _, _, scope, state = _repo_scope_and_state(tmp_path)
    root = state.checkout_lease.path
    (root / "tests").mkdir()
    (root / "tests/test_cases.py").write_text(
        "import pytest\n"
        "\n"
        "class TestCases:\n"
        "    @pytest.mark.parametrize('case', ['wanted-case', 'other-case'])\n"
        "    def test_case(self, case):\n"
        "        assert case == 'wanted-case'\n",
    )
    selector = "tests/test_cases.py::TestCases::test_case[wanted-case]"
    (root / "tools").mkdir()
    pytest_launcher = root / "tools/pytest"
    pytest_launcher.write_text(f'#!/bin/sh\nexec {shlex.quote(sys.executable)} -m pytest "$@"\n')
    pytest_launcher.chmod(0o755)
    command = ("./tools/pytest", "-q", "--disable-plugin-autoload")
    home = tmp_path / "home"
    _configure_test_suites(home, state, test_suites=[{
        "name": "python", "command": shlex.join(command), "default": True,
        "selector_suffixes": [".py"],
    }])
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE", raising=False)
    calls = []

    async def runner(argv, capability, env, projections, **kwargs):
        calls.append(argv)
        process = await asyncio.to_thread(
            subprocess.run, argv, cwd=capability.path, env=env, capture_output=True, timeout=30,
        )
        return CollectedExecutionResult(
            process.returncode, process.stdout, process.stderr, False, False, 0, 0,
        )

    project_tests = repository.RepoProjectTests
    monkeypatch.setattr(repository, "_state", lambda *args: state)
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: project_tests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    result = await repository.repo_test.coroutine(scope.canonical_repo, scope.pr_number, (selector,))

    assert result["ok"], result
    assert result["pytest_summary"]["passed"] == 1
    assert calls == [(*command, selector)]
    assert result["command"] == result["legs"][0]["command"] == calls[0]


@pytest.mark.parametrize("selector", [
    "tests/test_[cases].py",
    "tests/test_[cases].py::test_case[wanted-case]",
    "tests/test_cases.py::test_case[with space]",
    "tests/test_cases.py::test_case[single'quote]",
    'tests/test_cases.py::test_case[double"quote]',
    "tests/test_cases.py::test_case[dollar$sign]",
])
def test_repo_test_selector_refuses_bracketed_paths_and_invalid_node_characters(tmp_path, selector):
    path = tmp_path / selector.partition("::")[0]
    path.parent.mkdir()
    path.touch()

    with pytest.raises(repository.ProjectTestRefusal) as refusal:
        repository._validated_selectors(tmp_path, (selector,))

    assert refusal.value.code == "test_selector_invalid"
    assert not refusal.value.execution_started


@pytest.mark.asyncio
async def test_repo_test_command_reports_omitted_selector_arguments(tmp_path, monkeypatch):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch, wrapper=False)
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE")
    selectors = tuple(f"tests/test_{index:02d}_{'x' * 210}.py" for index in range(16))
    for selector in selectors:
        (state.checkout_lease.path / selector).touch()
    calls = []

    async def runner(argv, *args, **kwargs):
        calls.append(argv)
        return CollectedExecutionResult(0, b"", b"", False, False, 0, 0)

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ).execute(selectors)
    executed = ("/usr/bin/true", *selectors)
    assert result.ok and calls == [executed, executed]
    assert 1 < len(result.command) < len(executed)
    assert result.command == executed[:len(result.command)]
    assert len(json.dumps(result.command[1:])) <= repository._RETURN_TEST_SELECTOR_ARG_BYTES
    assert result.command_args_omitted == len(executed) - len(result.command)
    for leg in result.legs:
        assert leg["command"] == result.command
        assert leg["command_args_omitted"] == result.command_args_omitted


@pytest.mark.asyncio
async def test_repo_test_legs_stop_at_first_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    _origin, _source, _scope, state = _repo_scope_and_state(tmp_path)
    home = tmp_path / "home"
    _configure_test_suites(home, state, test_suites=_two_leg_suites("/usr/bin/false"))
    monkeypatch.setenv("MIMIR_HOME", str(home))
    (state.checkout_lease.path / "tests").mkdir()
    (state.checkout_lease.path / "tests/test_changed.py").touch()
    (state.checkout_lease.path / "plugins/cultivate/tests").mkdir(parents=True)
    calls = []

    async def runner(argv, *args, **kwargs):
        calls.append(argv)
        return CollectedExecutionResult(1, b"failed", b"", False, False, 0, 0)

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ).execute(("tests/test_changed.py",))
    assert result.code == "tests_failed" and result.failed_leg == "core"
    assert [leg["name"] for leg in result.legs] == ["core"]
    assert calls == [("/usr/bin/false", "tests/test_changed.py")]
    assert result.command == result.legs[0]["command"] == calls[0]
    assert state.full_tested_head is None


@pytest.mark.asyncio
@pytest.mark.parametrize("first_elapsed", [6.0, 10.0, 11.0])
async def test_repo_test_focused_legs_share_timeout_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, first_elapsed: float,
) -> None:
    from types import SimpleNamespace

    from mimir_cultivate.contained_execution import CollectedExecutionResult

    _origin, _source, _scope, state = _repo_scope_and_state(tmp_path)
    home = tmp_path / "home"
    _configure_test_suites(home, state, test_suites=_two_leg_suites("/usr/bin/true"))
    monkeypatch.setenv("MIMIR_HOME", str(home))
    (state.checkout_lease.path / "tests").mkdir()
    (state.checkout_lease.path / "tests/test_changed.py").touch()
    (state.checkout_lease.path / "plugins/cultivate/tests").mkdir(parents=True)
    now = [100.0]
    # Replace only this module's clock, not asyncio's process-global clock.
    monkeypatch.setattr(repository, "time", SimpleNamespace(monotonic=lambda: now[0]))
    timeouts = []

    async def runner(argv, *args, timeout_s, **kwargs):
        timeouts.append(timeout_s)
        elapsed = first_elapsed if len(timeouts) == 1 else 6.0
        now[0] += min(elapsed, timeout_s)
        timed_out = len(timeouts) > 1 and elapsed > timeout_s
        return CollectedExecutionResult(
            None if timed_out else 0, b"", b"", timed_out, False, 0, 0,
        )

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory, timeout=10.0,
    ).execute(("tests/test_changed.py",))
    assert timeouts == ([10.0, 4.0] if first_elapsed == 6.0 else [10.0])
    assert not result.ok and result.code == "test_timeout"
    assert result.failed_leg == "cultivate"
    assert [leg["name"] for leg in result.legs] == ["core", "cultivate"]
    assert [leg["timed_out"] for leg in result.legs] == [False, True]
    if first_elapsed == 6.0:
        assert result.command == result.legs[1]["command"] == (
            "/usr/bin/true", "tests/test_changed.py",
        )
    else:
        assert result.legs[1]["command"] == ()
        assert result.command == result.legs[0]["command"] == ("/usr/bin/true", "tests/test_changed.py")
    assert state.full_tested_head is None


def _repo_test_lock_file(tmp_path):
    return str(tmp_path / "heavy.lock")


def _copy_lease_helpers(directory):
    directory.mkdir()
    source = Path(__file__).resolve().parents[3] / "scripts"
    for name in ("heavy_run.sh", "heavy_run.py"):
        (directory / name).write_bytes((source / name).read_bytes())
    return directory / "heavy_run.sh"


def _repo_test_lease_fixture(
    tmp_path, monkeypatch, *, command="/usr/bin/true", wrapper=True,
    event_type="pr_changes_requested_stale", advance_base=False, conflicting=False,
):
    if conflicting:
        from tests.test_repo_tools import _two_sided_conflict_tools

        _, scope, _, _ = _two_sided_conflict_tools(tmp_path)
        state = RepoReviewState(replace(scope, event_type=event_type))
        lease_root = tmp_path / "test-leases"
        lease_root.mkdir()
        repository.create_pr_checkout_lease(
            state.action_scope, owner=scope.principal,
            lease_root=lease_root, review_state=state,
        )
    else:
        _, _, _, state = _repo_scope_and_state(
            tmp_path, event_type=event_type, advance_base=advance_base,
        )
    root = state.checkout_lease.path
    (root / "tests").mkdir()
    (root / "tests/test_changed.py").write_text("def test_changed(): pass\n")
    (root / "plugins/cultivate/tests").mkdir(parents=True)
    if wrapper:
        _copy_lease_helpers(root / "scripts")
    monkeypatch.setattr(repository, "PYTEST_GUARD_ROOT", str(tmp_path.resolve() / "pytest-guard"))
    home = tmp_path / "home"
    _configure_test_suites(home, state, test_suites=_two_leg_suites(command))
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_HEAVY_LOCK_FILE", _repo_test_lock_file(tmp_path))
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_TIMEOUT", raising=False)
    monkeypatch.delenv("MIMIR_HEAVY_TIER", raising=False)
    monkeypatch.delenv("MIMIR_HEAVY_EXCLUSIVE_CLASS", raising=False)
    monkeypatch.delenv("MIMIR_HEAVY_MAIN_SLOTS", raising=False)
    monkeypatch.delenv("MIMIR_HEAVY_TIMEOUT_TOOL", raising=False)
    monkeypatch.delenv("MIMIR_HEAVY_GTIMEOUT", raising=False)
    return state


def _lease_start(identifier, started, stderr=b""):
    return f"\x1erepo-test-{identifier}:{started}\n".encode() + stderr


def _focused_compile_fixture(tmp_path, monkeypatch, *, tier="medium"):
    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    root = state.checkout_lease.path
    _nextest_fixture(root)
    (root / "tests/core.rs").write_text("#[test] fn works() {}\n")
    binaries = tmp_path / "bin"
    binaries.mkdir()
    cargo = binaries / "cargo"
    cargo.write_text("#!/bin/sh\nexit 0\n")
    cargo.chmod(0o755)
    _configure_test_suites(tmp_path / "home", state, test_suites=[{
        "name": "focused", "default": True, "tier": tier, "selector_suffixes": [".rs"],
        "legs": [{"name": name, "command": f"{cargo} nextest run --locked"}
                 for name in ("first", "second")],
    }])
    return state


def _fake_compile_scheduler(monkeypatch):
    """Replace the socket transport and record admissions for this test only."""
    from mimir_cultivate.worklink import jobs

    real_slot = jobs.LocalJobSlot
    scheduler = jobs.LocalScheduler()
    key = "test-compile"
    slots = []

    def refuse_connection(_slot, _key):
        raise ConnectionRefusedError(errno.ECONNREFUSED, "Connection refused")

    class Slot:
        def __init__(self, requested_key, tier="medium"):
            assert requested_key == key
            self.tier = tier
            self.position = 0
            self.acquisitions = 0
            self.closed = False
            scheduler.entries[self] = {"weight": 2 if tier == "large" else 1, "running": False}
            slots.append(self)

        def poll(self):
            status = scheduler.status(self)
            self.position = status["queue_position"]
            return status["state"] == "running"

        async def acquire(self, checkpoint=None):
            await real_slot.acquire(self, checkpoint)
            self.acquisitions += 1

        def close(self):
            scheduler.entries.pop(self, None)
            self.closed = True

    # An accidental use of the real client must fail even if a broker is reachable.
    monkeypatch.setattr(real_slot, "_connect", refuse_connection)
    monkeypatch.setattr(jobs, "LocalJobSlot", Slot)
    monkeypatch.setattr(jobs, "local_job_key", lambda environment=None: key)
    return slots


@pytest.mark.asyncio
@pytest.mark.parametrize("cancelled,connector_error", [
    pytest.param(False, None, id="ready"),
    pytest.param(True, None, id="cancelled"),
    pytest.param(True, TimeoutError, id="cancelled-then-timeout"),
    pytest.param(False, RuntimeError, id="connector-runtime-error"),
])
async def test_repo_test_prepare_slow_scheduler_remains_responsive(
    tmp_path, monkeypatch, cancelled, connector_error,
):
    from unittest.mock import AsyncMock, Mock
    from mimir_cultivate.worklink import jobs

    state = _focused_compile_fixture(tmp_path, monkeypatch)
    slots = _fake_compile_scheduler(monkeypatch)
    available_slot = jobs.LocalJobSlot
    loop = asyncio.get_running_loop()
    loop_thread = threading.get_ident()
    started = asyncio.Event()
    release = threading.Event()
    closed = Mock()
    scheduler_failed = AsyncMock()
    error = connector_error("connector failed") if connector_error else None
    monkeypatch.setattr(repository, "_compile_scheduler_failed", scheduler_failed)
    monkeypatch.setattr(repository, "_COMPILE_SCHEDULER_FAILURES", 2)

    def connect(key, tier):
        loop.call_soon_threadsafe(started.set)
        assert threading.get_ident() != loop_thread, "scheduler startup blocked the event loop"
        assert release.wait(HANG_GUARD_SECONDS)
        if error is not None:
            raise error
        return available_slot(key, tier)

    def checkout_factory(*args, **kwargs):
        checkout = _test_checkout_factory(*args, **kwargs)
        checkout.close = closed
        return checkout

    monkeypatch.setattr(jobs, "LocalJobSlot", connect)
    executor = repository.RepoProjectTests(state, checkout_factory=checkout_factory)
    task = asyncio.create_task(executor.prepare(("tests/core.rs",)))
    try:
        await asyncio.wait_for(started.wait(), HANG_GUARD_SECONDS)
        assert not task.done()
        closed.assert_not_called()
        if cancelled:
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done(), "prepare returned before the connector finished"
        release.set()
        if cancelled:
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, HANG_GUARD_SECONDS)
        elif error is not None:
            with pytest.raises(type(error)) as raised:
                await asyncio.wait_for(task, HANG_GUARD_SECONDS)
            assert raised.value is error
        else:
            prepared = await asyncio.wait_for(task, HANG_GUARD_SECONDS)
            assert slots == [prepared.local_slot]
    finally:
        release.set()
        outcome, = await asyncio.gather(task, return_exceptions=True)
        if isinstance(outcome, repository._PreparedProjectTest):
            await executor.close_prepared(outcome)
    scheduler_failed.assert_not_awaited()
    closed.assert_called_once_with()
    if error is None:
        assert len(slots) == 1 and slots[0].closed
    else:
        assert not slots
    assert repository._COMPILE_SCHEDULER_FAILURES == (2 if cancelled or error is not None else 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("exception", [OSError, ValueError])
async def test_repo_test_scheduler_refusal_has_redacted_cause_and_event(
    tmp_path, monkeypatch, exception,
):
    from unittest.mock import AsyncMock, Mock
    from mimir_cultivate.worklink import jobs

    _fake_compile_scheduler(monkeypatch)
    state = _focused_compile_fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(repository, "_COMPILE_SCHEDULER_FAILURES", 0)
    event = AsyncMock()
    monkeypatch.setattr(repository, "safe_log_event", event)
    cause = exception(
        f"scheduler failed at {state.checkout_lease.path} "
        "https://user:private-pass@example.com token=private-token\n"
        + "x" * 1000
    )
    def fail(*args):
        raise cause
    monkeypatch.setattr(jobs, "LocalJobSlot", fail)
    cleanups = []
    def checkout_factory(*args, **kwargs):
        checkout = _test_checkout_factory(*args, **kwargs)
        checkout.close = Mock(wraps=checkout.close)
        cleanups.append(checkout.close)
        return checkout
    executor = repository.RepoProjectTests(state, checkout_factory=checkout_factory)
    with pytest.raises(repository.ProjectTestRefusal) as raised:
        await executor.prepare(("tests/core.rs",))
    refusal = raised.value
    assert refusal.code == "test_scheduler_unavailable"
    assert not refusal.execution_started
    assert "retry" in str(refusal) and "3 attempts" in str(refusal)
    assert refusal.__cause__ is cause
    assert refusal.detail.startswith(f"{exception.__name__}: scheduler failed")
    assert len(refusal.detail) <= 512
    assert "\n" not in refusal.detail
    tool_refusal = repository._project_test_refusal(refusal, ("tests/core.rs",))
    assert f"Scheduler cause: {refusal.detail}" in str(tool_refusal)
    for secret in ("private-pass", "private-token", str(state.checkout_lease.path)):
        assert secret not in refusal.detail, "scheduler detail leaked sensitive material"
        assert secret not in str(tool_refusal)
    event.assert_awaited_once_with(
        "repo_test_scheduler_unavailable", detail=refusal.detail, failures=1,
        repository=state.action_scope.canonical_repo, pull_request=state.action_scope.pr_number,
    )
    assert len(cleanups) == 1
    cleanups[0].assert_called_once_with()


@pytest.mark.asyncio
@pytest.mark.parametrize("delivered", [True, False, RuntimeError("notice unavailable")])
async def test_repo_test_scheduler_persistent_failure_escalates_and_success_resets(
    tmp_path, monkeypatch, delivered,
):
    from unittest.mock import AsyncMock
    import importlib
    from mimir_cultivate.worklink import jobs

    operator_alert = importlib.import_module("mimir.tools.operator_alert")
    state = _focused_compile_fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(repository, "_COMPILE_SCHEDULER_FAILURES", 0)
    event = AsyncMock()
    notice = AsyncMock(return_value=delivered)
    if isinstance(delivered, Exception):
        notice.side_effect = delivered
    monkeypatch.setattr(repository, "safe_log_event", event)
    monkeypatch.setattr(operator_alert, "send_operator_notice", notice)
    _fake_compile_scheduler(monkeypatch)
    available_slot = jobs.LocalJobSlot
    cause = ConnectionRefusedError(errno.ECONNREFUSED, "Connection refused token=private-token")

    def fail(*args):
        raise cause

    monkeypatch.setattr(jobs, "LocalJobSlot", fail)
    executor = repository.RepoProjectTests(state, checkout_factory=_test_checkout_factory)
    for attempt in range(1, 4):
        with pytest.raises(repository.ProjectTestRefusal) as raised:
            await executor.prepare(("tests/core.rs",))
        assert raised.value.code == "test_scheduler_unavailable"
        assert raised.value.__cause__ is cause
        assert notice.await_count == (1 if attempt == 3 else 0)
    message = notice.call_args.args[0]
    assert f"after 3 attempts: ConnectionRefusedError: [Errno {errno.ECONNREFUSED}] Connection refused" in message
    assert "private-token" not in message
    assert event.call_args.args == ("repo_test_scheduler_operator_alert",)
    assert event.call_args.kwargs["delivered"] is (delivered is True)

    monkeypatch.setattr(jobs, "LocalJobSlot", available_slot)
    prepared = await executor.prepare(("tests/core.rs",))
    try:
        assert prepared.local_slot.poll()
        assert repository._COMPILE_SCHEDULER_FAILURES == 0
    finally:
        await executor.close_prepared(prepared)
    monkeypatch.setattr(jobs, "LocalJobSlot", fail)
    with pytest.raises(repository.ProjectTestRefusal):
        await executor.prepare(("tests/core.rs",))
    assert repository._COMPILE_SCHEDULER_FAILURES == 1
    assert notice.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("before,after", [
    ("_redact_git_output(", "str("),
    ('scrubber.scrub_text(f"{type(exc).__name__}: {exc}")', 'f"{type(exc).__name__}: {exc}"'),
])
async def test_repo_test_scheduler_diagnostic_redaction_mutations_killed(
    tmp_path, monkeypatch, before, after,
):
    monkeypatch.setattr(repository, "_compile_scheduler_failed", _compile_repo_test_mutant(
        repository._compile_scheduler_failed, before, after,
    ))
    with pytest.raises(AssertionError, match="scheduler detail leaked sensitive material"):
        await test_repo_test_scheduler_refusal_has_redacted_cause_and_event(
            tmp_path, monkeypatch, OSError,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("tier, occupied", [("medium", False), ("large", False), ("medium", True)])
async def test_repo_test_focused_compile_bound(tmp_path, monkeypatch, tier, occupied):
    """Prove overlap/admission, not timing; one slot spans both suite legs."""
    from mimir_cultivate.contained_execution import CollectedExecutionResult
    from mimir_cultivate.worklink import jobs

    _fake_compile_scheduler(monkeypatch)
    state = _focused_compile_fixture(tmp_path, monkeypatch, tier=tier)
    occupying = jobs.LocalJobSlot(jobs.local_job_key()) if occupied else None
    if occupying is not None:
        assert occupying.poll()
    release = asyncio.Event()
    entered = [asyncio.Event(), asyncio.Event()]
    observed = asyncio.Event()
    calls = [0, 0]
    checkpoints = []

    def runner(index):
        async def run(*args, **kwargs):
            calls[index] += 1
            entered[index].set()
            if index == 1:
                observed.set()
            await release.wait()
            assert kwargs["timeout_s"] > 0
            return CollectedExecutionResult(
                0, b"", b"        PASS [   0.001s] fixture::core works\n", False, False, 0, 0,
            )
        return run

    def checkpoint(**updates):
        checkpoints.append(updates)
        if updates.get("state") == "queued":
            observed.set()

    executors = [repository.RepoProjectTests(
        state, runner=runner(i), checkout_factory=_test_checkout_factory,
    ) for i in range(2)]
    prepared = [await executor.prepare(("tests/core.rs",)) for executor in executors]
    assert all(item.local_slot.tier == tier for item in prepared)
    tasks = []
    try:
        tasks.append(asyncio.create_task(executors[0].execute_prepared(prepared[0])))
        await asyncio.wait_for(entered[0].wait(), 5)
        tasks.append(asyncio.create_task(executors[1].execute_prepared(
            prepared[1], job_checkpoint=checkpoint,
        )))
        await asyncio.wait_for(observed.wait(), 5)
        if tier == "large" or occupied:
            assert not entered[1].is_set()
            assert checkpoints[-1] == {"state": "queued", "queue_position": 1, "tier": tier}
        else:
            assert entered[1].is_set()
        release.set()
        results = await asyncio.wait_for(asyncio.gather(*tasks), 5)
        assert all(result.ok for result in results)
        assert calls == [2, 2]
        assert all(item.local_slot.closed for item in prepared)
    finally:
        release.set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for executor, item in zip(executors, prepared):
            await executor.close_prepared(item)
        if occupying is not None:
            occupying.close()


@pytest.mark.asyncio
async def test_repo_test_focused_builder_shares_compile_bound(tmp_path, monkeypatch):
    from unittest.mock import AsyncMock
    from mimir_cultivate.worklink import jobs
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    slots = _fake_compile_scheduler(monkeypatch)
    state = _focused_compile_fixture(tmp_path, monkeypatch, tier="large")
    # Run the builder's real admission and retirement in-process, with an
    # owned process stand-in instead of a host listener, lease, or child process.
    service = jobs.JobService(
        policy=[sys.executable], checkout=tmp_path, logs=tmp_path, environment={}, token="test",
    )
    builder_started = asyncio.Event()
    output = asyncio.StreamReader()
    output.feed_eof()
    process = SimpleNamespace(pid=123, returncode=None, stdout=output, wait=AsyncMock())

    async def spawn(*args, **kwargs):
        builder_started.set()
        return process

    monkeypatch.setattr(jobs.asyncio, "create_subprocess_exec", spawn)
    monkeypatch.setattr(service, "reap_adopted_children", AsyncMock())
    monkeypatch.setattr(service, "command_descendants", lambda: [])
    monkeypatch.setattr(jobs, "terminate_descendants", AsyncMock(return_value=[]))
    admission_observed = asyncio.Event()
    entered = asyncio.Event()

    async def run(*args, **kwargs):
        entered.set()
        return CollectedExecutionResult(
            0, b"", b"        PASS [   0.001s] fixture::core works\n", False, False, 0, 0,
        )

    def checkpoint(**updates):
        if updates.get("state") == "queued":
            assert updates == {"state": "queued", "queue_position": 1, "tier": "large"}
            admission_observed.set()

    task = None
    builder = service.start([sys.executable], str(tmp_path), "medium")
    try:
        await asyncio.wait_for(builder_started.wait(), HANG_GUARD_SECONDS)
        executor = repository.RepoProjectTests(
            state, runner=run, checkout_factory=_test_checkout_factory,
        )
        task = asyncio.create_task(executor.execute(("tests/core.rs",), job_checkpoint=checkpoint))
        task.add_done_callback(lambda _: admission_observed.set())
        await asyncio.wait_for(admission_observed.wait(), HANG_GUARD_SECONDS)
        if task.done():
            task.result()
        assert builder.state == "running"
        assert not entered.is_set()
        builder.task.cancel()
        await asyncio.wait_for(builder.done.wait(), HANG_GUARD_SECONDS)
        assert builder.exit_code == 130
        assert (await asyncio.wait_for(task, HANG_GUARD_SECONDS)).ok
        assert entered.is_set()
        assert [(slot.tier, slot.acquisitions, slot.closed) for slot in slots] == [
            ("medium", 1, True), ("large", 1, True),
        ]
    finally:
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        await service.close_jobs()


@pytest.mark.asyncio
async def test_repo_test_local_queue_excluded_from_suite_timeout(tmp_path, monkeypatch):
    from mimir_cultivate.contained_execution import CollectedExecutionResult
    from mimir_cultivate.worklink import jobs

    _fake_compile_scheduler(monkeypatch)
    state = _focused_compile_fixture(tmp_path, monkeypatch)
    occupying = jobs.LocalJobSlot(jobs.local_job_key(), "large")
    assert occupying.poll()
    now = [100.0]
    timeouts = []

    async def runner(*args, timeout_s, **kwargs):
        timeouts.append(timeout_s)
        now[0] += 1
        return CollectedExecutionResult(
            0, b"", b"        PASS [   0.001s] fixture::core works\n", False, False, 0, 0,
        )

    executor = repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory, timeout=7,
    )
    prepared = await executor.prepare(("tests/core.rs",))
    monkeypatch.setattr(repository, "time", SimpleNamespace(monotonic=lambda: now[0]))

    def checkpoint(**updates):
        if updates.get("state") == "queued":
            now[0] += 10000
            occupying.close()

    try:
        assert (await asyncio.wait_for(executor.execute_prepared(
            prepared, job_checkpoint=checkpoint,
        ), 5)).ok
        assert timeouts == [7, 6]
    finally:
        occupying.close()
        await executor.close_prepared(prepared)


@pytest.mark.parametrize("tier", ["unknown", "", True, ["medium"]])
def test_repo_test_suite_tier_fails_closed(tier):
    with pytest.raises(ValueError, match="tier"):
        repository._parse_test_suites(
            [{"name": "focused", "command": "cargo nextest run", "tier": tier}], "suites", None,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("returncode, stderr, timed_out, expected, signame", [
    (-9, b"", False, "test_killed", "SIGKILL"),
    (137, b"Killed", False, "test_killed", "SIGKILL"),
    (-15, b"", False, "test_killed", "SIGTERM"),
    (101, b"process didn't exit successfully (signal: 9, SIGKILL: kill)", False, "test_killed", "SIGKILL"),
    (101, b"could not compile: type error", False, "tests_failed", None),
    (1, b"assertion failed", False, "tests_failed", None),
    (137, b"", True, "leg_deadline_exceeded", None),
])
async def test_repo_test_killed_leg(tmp_path, monkeypatch, returncode, stderr, timed_out, expected, signame):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)

    async def run(argv, *args, **kwargs):
        output = (_lease_start(kwargs["identifier"], repository.time.monotonic(), stderr)
                  if argv[0] == "sh" else stderr)
        return CollectedExecutionResult(returncode, b"", output, timed_out, False, 0, 0)

    result = await repository.RepoProjectTests(
        state, runner=run, checkout_factory=_test_checkout_factory,
    ).execute()
    assert not result.ok and result.code == expected
    assert result.signal == signame
    assert state.full_tested_head is None
    if signame:
        assert "memory pressure" in result.hint
        assert "concurrency bound" in result.hint
        assert result.failure_summary is None and result.failing_node_ids == []
        assert result.legs[0]["signal"] == signame


def _compile_repo_test_mutant(function, before, after):
    import inspect
    import textwrap

    source = textwrap.dedent(inspect.getsource(function))
    assert source.count(before) == 1
    namespace = dict(function.__globals__)
    exec(compile(source.replace(before, after), "<repo-test-mutant>", "exec"), namespace)
    return namespace[function.__name__]


@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.asyncio
@pytest.mark.parametrize("owner,name,before,after,configured_run,assertion", [
    pytest.param(
        repository, "_record_unavailable_suite",
        "state._remediation_unavailable_lanes.add(suite)",
        "state._remediation_test_results[suite, ()] = 'failed'",
        None, "only a missing lane should publish", id="missing-as-red",
    ),
    pytest.param(
        repository.RepoGitTools, "execute", "if blockers:", "if False:",
        "failed", "configured run must block publication", id="allow-red",
    ),
    pytest.param(
        repository.RepoGitTools, "execute",
        '\n                or (status != "passed" and self._state._remediation_unavailable_lanes)',
        "",
        "incomplete", "configured run must block publication", id="ignore-incomplete-run",
    ),
    pytest.param(
        repository, "_record_remediation_test", "prepared.clean_snapshot and ", "",
        "dirty_pass", "configured run must block publication", id="trust-dirty-snapshot",
    ),
    pytest.param(
        repository, "_record_remediation_test",
        "\n        or state.git_expected_head != prepared.tested_head", "",
        "stale_failure", "only a missing lane should publish", id="trust-old-head",
    ),
])
async def test_remediation_publish_lane_mutations(
    tmp_path, monkeypatch, owner, name, before, after, configured_run, assertion,
):
    mutant = _compile_repo_test_mutant(getattr(owner, name), before, after)
    monkeypatch.setattr(owner, name, mutant)
    with pytest.raises(AssertionError, match=assertion):
        await test_remediation_publish_with_unavailable_lane(
            tmp_path, monkeypatch, background=False, configured_run=configured_run,
        )


@pytest.mark.parametrize("timeout_s", [59, 10801, 0, -1, True, False, 60.0, "5400", None, []])
def test_repo_test_suite_timeout_fails_closed(timeout_s):
    with pytest.raises(ValueError, match="timeout_s"):
        repository._parse_test_suites(
            [{"name": "lint", "command": "/usr/bin/true", "timeout_s": timeout_s}],
            "suites", None,
        )


@pytest.mark.parametrize("timeout_s", [59, 10801, True, 60.0, "4200", None])
def test_repo_test_leg_timeout_fails_closed(timeout_s):
    with pytest.raises(ValueError, match=r"legs\[0\]\.timeout_s"):
        repository._parse_test_suites(
            [{"name": "python", "legs": [
                {"name": "core", "command": "/usr/bin/true", "timeout_s": timeout_s},
            ]}], "suites", None,
        )


@pytest.mark.parametrize("ci_gated", ["true", 1, 0, None, []])
def test_repo_test_suite_ci_gated_fails_closed(ci_gated):
    with pytest.raises(ValueError, match="ci_gated"):
        repository._parse_test_suites(
            [{"name": "lint", "command": "/usr/bin/true", "ci_gated": ci_gated}],
            "suites", None,
        )


def test_repo_test_suite_timeout_and_ci_defaults():
    suite, = repository._parse_test_suites(
        [{"name": "lint", "command": "/usr/bin/true"}], "suites", None,
    )
    assert suite.timeout_s == repository._TIMEOUT_SECONDS == 1800
    assert suite.ci_gated is False


@pytest.mark.parametrize("timeout_s", [59, 10801, 0, -1, True, False, 60.0, "5400", None, [], {}])
def test_inventory_default_test_timeout_fails_closed(tmp_path, timeout_s):
    with pytest.raises(ValueError, match=r"repositories\[0\]\.test_timeout_s must be an integer between 60 and 10800"):
        repository._parse_repositories([{
            "slug": "owner/repo", "root": str(tmp_path), "mode": "rw",
            "origin": "https://github.com/owner/repo.git", "base_branch": "main",
            "test_command": "./tools/verify", "test_timeout_s": timeout_s,
        }])


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout_s", [None, 60, 5400, 10800])
@pytest.mark.parametrize("declared_suite", [False, True])
@pytest.mark.parametrize("leased", [False, True])
async def test_repo_test_default_timeout_honored(
    tmp_path, monkeypatch, timeout_s, declared_suite, leased,
):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    options = {} if timeout_s is None else {"test_timeout_s": timeout_s}
    _configure_test_suites(
        tmp_path / "home", state, test_command="/usr/bin/true",
        test_suites=[{"name": "lint", "command": "/usr/bin/true", "timeout_s": 120}]
        if declared_suite else [],
        **options,
    )
    if not leased:
        monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE")
    budgets, waits = [], []

    async def runner(argv, *args, **kwargs):
        waits.append(kwargs["timeout_s"])
        budgets.append(float(argv[5].removesuffix("s")) if leased else kwargs["timeout_s"])
        return CollectedExecutionResult(
            0, b"", _lease_start(kwargs["identifier"], repository.time.monotonic()) if leased else b"",
            False, False, 0, 0,
        )

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ).execute(suite="default" if declared_suite else None)
    limit = 1800 if timeout_s is None else timeout_s
    assert result.ok and result.suite == "default" and result.timeout_s == limit
    assert budgets == [limit]
    extra = repository._LEASE_TIMEOUT_SECONDS + 2 * repository._LEASE_KILL_GRACE_SECONDS if leased else 0
    assert waits == [limit + extra]
    if declared_suite:
        commands, _, _, name, is_default = repository._configured_command(
            state.repo, suite="lint",
        )
        assert name == "lint" and not is_default
        assert commands[0].timeout_s == 120


@pytest.mark.asyncio
async def test_repo_test_default_timeout_ignored_mutation_killed(tmp_path, monkeypatch):
    monkeypatch.setattr(repository, "_configured_command", _compile_repo_test_mutant(
        repository._configured_command,
        "record.test_timeout_s if record is not None else None", "None",
    ))
    with pytest.raises(AssertionError):
        await test_repo_test_default_timeout_honored(tmp_path, monkeypatch, 5400, False, False)


@pytest.mark.parametrize("before,after,value", [
    ("type(test_timeout_s) is not int", "False", 60.0),
    ("not 60 <= test_timeout_s <= 10800", "False", 10801),
])
def test_inventory_default_test_timeout_guard_mutations_killed(tmp_path, monkeypatch, before, after, value):
    monkeypatch.setattr(repository, "_parse_repositories", _compile_repo_test_mutant(
        repository._parse_repositories, before, after,
    ))
    with pytest.raises(pytest.fail.Exception):
        test_inventory_default_test_timeout_fails_closed(tmp_path, value)


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout_s", [None, 60, 5400, 10800])
@pytest.mark.parametrize("multi_leg", [False, True])
@pytest.mark.parametrize("leased", [False, True])
async def test_repo_test_suite_timeout_honored(tmp_path, monkeypatch, timeout_s, multi_leg, leased):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    suite = _two_leg_suites("/usr/bin/true")[0] if multi_leg else {
        "name": "lint", "default": True, "command": "/usr/bin/true --lane lint",
    }
    if timeout_s is not None:
        suite["timeout_s"] = timeout_s
    _configure_test_suites(tmp_path / "home", state, test_suites=[suite])
    if not leased:
        monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE")
    now, budgets, waits = [100.0], [], []
    monkeypatch.setattr(repository, "time", SimpleNamespace(monotonic=lambda: now[0]))

    async def runner(argv, *args, **kwargs):
        waits.append(kwargs["timeout_s"])
        budgets.append(float(argv[5].removesuffix("s")) if leased else kwargs["timeout_s"])
        now[0] += 20 if leased else 0
        started = now[0]
        now[0] += 1
        return CollectedExecutionResult(
            0, b"", _lease_start(kwargs["identifier"], started) if leased else b"",
            False, False, 0, 0,
        )

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ).execute()
    limit = 1800 if timeout_s is None else timeout_s
    assert budgets == ([max(limit, 3000), max(limit, 4200)] if multi_leg else [limit])
    assert result.ok and result.timeout_s == budgets[-1]
    extra = repository._LEASE_TIMEOUT_SECONDS + 2 * repository._LEASE_KILL_GRACE_SECONDS if leased else 0
    assert waits == [budget + extra for budget in budgets]


@pytest.mark.asyncio
@pytest.mark.parametrize("overrides", [False, True])
async def test_repo_test_leg_deadlines_after_loaded_core(tmp_path, monkeypatch, overrides):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    suite = _two_leg_suites("/usr/bin/true")[0]
    suite["timeout_s"] = 3600
    if overrides:
        suite["legs"][0]["timeout_s"] = 3100
        suite["legs"][1]["timeout_s"] = 4350
    _configure_test_suites(tmp_path / "home", state, test_suites=[suite])
    now, budgets = [100.0], []
    monkeypatch.setattr(repository, "time", SimpleNamespace(monotonic=lambda: now[0]))

    async def runner(argv, *args, **kwargs):
        budget = float(argv[5].removesuffix("s"))
        budgets.append(budget)
        now[0] += 100
        started = now[0]
        elapsed = 1920 if len(budgets) == 1 else 2700
        now[0] += min(budget, elapsed)
        return CollectedExecutionResult(
            0 if elapsed <= budget else 124, b"", _lease_start(kwargs["identifier"], started),
            False, False, 0, 0,
        )

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ).execute()
    assert result.ok and budgets == ([3100, 4350] if overrides else [3600, 4200])
    assert [leg["timeout_s"] for leg in result.legs] == budgets


@pytest.mark.asyncio
async def test_repo_test_suite_timeout_setup_independent(tmp_path, monkeypatch):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    suite = _two_leg_suites("/usr/bin/true")[0]
    suite.update(timeout_s=5400, setup=[
        {"name": "first", "command": "/usr/bin/true"},
        {"name": "second", "command": "/usr/bin/true"},
    ])
    _configure_test_suites(tmp_path / "home", state, test_suites=[suite])
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE")
    now, budgets = [100.0], []
    monkeypatch.setattr(repository, "time", SimpleNamespace(monotonic=lambda: now[0]))

    async def runner(*args, timeout_s, **kwargs):
        budgets.append(timeout_s)
        now[0] += 1000 if len(budgets) <= 2 else 1
        return CollectedExecutionResult(0, b"", b"", False, False, 0, 0)

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ).execute()
    assert result.ok and budgets == [1800, 1800, 5400, 5400]
    assert [step["timeout_s"] for step in result.setup] == [1800, 1800]


@pytest.mark.asyncio
@pytest.mark.parametrize("ci_gated", [False, True])
@pytest.mark.parametrize("compile_command", [False, True])
async def test_repo_test_empty_output_lane_timeout_diagnosis(tmp_path, monkeypatch, ci_gated, compile_command):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    scope = state.action_scope
    command = "/usr/bin/true --lane lint"
    if compile_command:
        cargo = tmp_path / "cargo"
        cargo.write_text("#!/bin/sh\nexit 0\n")
        cargo.chmod(0o755)
        command = f"{cargo} clippy"
    _configure_test_suites(tmp_path / "home", state, test_suites=[{
        "name": "lint", "command": command,
        "timeout_s": 5400, "ci_gated": ci_gated,
    }])

    async def runner(argv, *args, **kwargs):
        # The contained timeout may terminate with 143; explicit telemetry wins.
        return CollectedExecutionResult(
            143, b"", _lease_start(kwargs["identifier"], repository.time.monotonic()),
            True, False, 0, 0,
        )

    real = repository.RepoProjectTests
    monkeypatch.setattr(repository, "_state", lambda *args: state)
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    result = await repository.repo_test.coroutine(scope.canonical_repo, scope.pr_number, suite="lint")
    assert result["code"] == "test_timeout" and not result["ok"]
    # An empty cargo invocation is not proof that compilation began.
    assert result["timeout_phase"] == "unknown"
    assert result["timeout_s"] == 5400
    assert result["stdout"] == result["stderr"] == ""
    assert result["signal"] is None and result["failing_node_ids"] == []
    assert not result["full_suite_evidence"] and state.full_tested_head is None
    assert result["ci_gated"] is ci_gated
    guidance = result["remediation_guidance"]
    assert "this lane could not complete within 5400s; it is not a failed check." in guidance
    assert "Raise the suite's `timeout_s`, or rely on hosted CI for this lane, if operator guidance allows." in guidance
    assert ("local run is advisory" in guidance) is ci_gated
    assert "push and rely on CI" not in guidance


@pytest.mark.asyncio
@pytest.mark.parametrize("progress", [
    b"PASS fixture::test\n", b"FAIL fixture::test\n",
    b"Starting 2 tests across 1 binary\n", b"running 2 tests\n",
    b"tests/test_x.py .", b"tests/test_x.py::test_one PASSED\n",
    b"tests/test_x.py .F [ 50%]\n", b".F", b"=== 1 passed in 0.1s ===\n",
    b"test fixture ... ok\n", b"\x1b[32m PASS fixture::test\x1b[0m\n",
])
@pytest.mark.parametrize("stderr_progress", [False, True])
@pytest.mark.parametrize("ci_gated", [False, True])
async def test_repo_test_lane_timeout_after_progress(
    tmp_path, monkeypatch, progress, stderr_progress, ci_gated,
):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE", raising=False)
    _configure_test_suites(tmp_path / "home", state, test_suites=[{
        "name": "lint", "command": "/usr/bin/true", "timeout_s": 5400,
        "ci_gated": ci_gated,
    }])

    async def runner(*args, **kwargs):
        return CollectedExecutionResult(
            None, b"" if stderr_progress else progress,
            progress if stderr_progress else b"", True, False, 0, 0,
        )

    real = repository.RepoProjectTests
    monkeypatch.setattr(repository, "_state", lambda *args: state)
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    scope = state.action_scope
    result = await repository.repo_test.coroutine(scope.canonical_repo, scope.pr_number, suite="lint")
    assert result["code"] == "test_timeout" and not result["ok"]
    assert result["timeout_phase"] == "test" and result["timeout_s"] == 5400
    assert "5400s" in result["hint"]
    for guidance in (result["hint"], result["remediation_guidance"]):
        assert "a test may hang; investigate before relying on CI" in guidance
        assert "not a failed check" not in guidance
        assert "push and rely on CI" not in guidance
    assert not result["full_suite_evidence"] and state.full_tested_head is None
    assert ("local run is advisory" in result["remediation_guidance"]) is ci_gated


@pytest.mark.parametrize("overflow,dropped", [(True, 0), (False, 1)])
def test_repo_test_lane_timeout_missing_output_is_not_empty(overflow, dropped):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    result = CollectedExecutionResult(None, b"", b"", True, overflow, dropped, 0)
    assert repository._test_runner_started(result)
    assert not repository._rust_compile_timeout(
        ("src/lib.rs",), repository._ResolvedTestLeg("test", ("cargo", "test")), result,
    )


@pytest.mark.parametrize("ci_gated", [False, True])
def test_repo_test_suite_ci_coverage_guidance(tmp_path, monkeypatch, ci_gated):
    _, _, scope, state = _repo_scope_and_state(tmp_path)
    _configure_test_suites(tmp_path / "home", state, test_command="/usr/bin/true", test_suites=[
        {"name": "lint", "command": "/usr/bin/true", "ci_gated": ci_gated},
        {"name": "checks", "command": "/usr/bin/true"},
    ])
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path / "home"))
    expected = (
        "lint: hosted CI covers the same lane; local run advisory (ci_gated: true)"
        if ci_gated else "lint: hosted CI coverage not declared; local run not advisory"
    )
    for guidance in (
        repository.repository_test_suite_guidance(scope.canonical_repo),
        repository.build_repo_test_tool().description,
    ):
        assert expected in guidance
        assert "checks: hosted CI coverage not declared; local run not advisory" in guidance
        assert "default: hosted CI coverage not declared; local run not advisory" in guidance


@pytest.mark.asyncio
async def test_repo_test_suite_timeout_honor_mutation_killed(tmp_path, monkeypatch):
    monkeypatch.setattr(repository, "_configured_command", _compile_repo_test_mutant(
        repository._configured_command, "if independent_deadlines else chosen.timeout_s",
        "if independent_deadlines else 1800",
    ))
    with pytest.raises(AssertionError):
        await test_repo_test_suite_timeout_honored(tmp_path, monkeypatch, 5400, False, False)


@pytest.mark.parametrize("before,after,check", [
    ("if type(timeout_s) is not int or not 60 <= timeout_s <= 10800:", "if False:", "timeout"),
    ("if type(ci_gated) is not bool:", "if False:", "ci_type"),
    ('ci_gated = item.get("ci_gated", False)', 'ci_gated = item.get("ci_gated", True)', "ci_default"),
])
def test_repo_test_suite_policy_mutations_killed(monkeypatch, before, after, check):
    monkeypatch.setattr(repository, "_parse_test_suites", _compile_repo_test_mutant(
        repository._parse_test_suites, before, after,
    ))
    if check == "ci_default":
        with pytest.raises(AssertionError):
            test_repo_test_suite_timeout_and_ci_defaults()
    else:
        with pytest.raises(pytest.fail.Exception):
            if check == "timeout":
                test_repo_test_suite_timeout_fails_closed(10801)
            else:
                test_repo_test_suite_ci_gated_fails_closed("true")


def test_repo_test_suite_ci_coverage_mutation_killed(tmp_path, monkeypatch):
    monkeypatch.setattr(repository, "_test_suite_ci_coverage", _compile_repo_test_mutant(
        repository._test_suite_ci_coverage,
        "if suite is not None and suite.ci_gated else", "if suite is not None else",
    ))
    with pytest.raises(AssertionError):
        test_repo_test_suite_ci_coverage_guidance(tmp_path, monkeypatch, False)


def test_repo_test_lane_timeout_scoped_guidance():
    guidance = repository._project_test_result_guidance({
        "code": "test_timeout", "timeout_phase": "unknown",
        "hint": "this lane could not complete within 5400s; it is not a failed check.",
        "ci_gated": True,
    }, scoped=True)
    assert "Diagnose what interrupted it and re-run it" in guidance
    assert "scoped tests must pass before pushing" in guidance
    assert not guidance.startswith("Hold publication")
    assert "local run is advisory" in guidance
    assert "does not authorize publication" in guidance


@pytest.mark.parametrize("ci_gated", [None, False, True])
def test_repo_test_lane_advisory_requires_flag(ci_gated):
    result = {} if ci_gated is None else {"ci_gated": ci_gated}
    assert bool(repository._advisory_test_guidance(result)) is (ci_gated is True)


@pytest.mark.parametrize("mutation", ["scoped_retry", "advisory_default"])
def test_repo_test_lane_guidance_mutations_killed(monkeypatch, mutation):
    if mutation == "scoped_retry":
        name, before = "_project_test_result_guidance", "if scoped:"
        check = test_repo_test_lane_timeout_scoped_guidance
    else:
        name, before = "_advisory_test_guidance", 'if not result.get("ci_gated"):'
        check = lambda: test_repo_test_lane_advisory_requires_flag(None)
    monkeypatch.setattr(repository, name, _compile_repo_test_mutant(
        getattr(repository, name), before, "if False:",
    ))
    with pytest.raises(AssertionError):
        check()


@pytest.mark.asyncio
@pytest.mark.parametrize("counter", ["increased", "unchanged", "missing", "unreadable"])
@pytest.mark.parametrize("exit_code", [0, 101])
async def test_repo_test_oom_diagnostic(tmp_path, monkeypatch, memory_events, counter, exit_code):
    from pathlib import Path
    from mimir_cultivate import oom
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    monkeypatch.setenv("HOME", str(tmp_path / "controller-home"))
    state = _sccache_compile_fixture(tmp_path, monkeypatch)

    async def runner(*args, **kwargs):
        if counter == "increased":
            memory_events.write_text("oom_kill 5\n")
        stderr = b"sccache rustc (exit status: 254)\n"
        if exit_code == 0:
            stderr += b"        PASS [   0.001s] fixture::core works\n"
        return CollectedExecutionResult(exit_code, b"", stderr, False, False, 0, 0)

    if counter == "missing":
        memory_events.unlink()
    elif counter == "unreadable":
        original = Path.read_text

        def unreadable(path, *args, **kwargs):
            if path == memory_events:
                raise PermissionError("fixture")
            return original(path, *args, **kwargs)

        monkeypatch.setattr(Path, "read_text", unreadable)
    real = repository.RepoProjectTests
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    monkeypatch.setattr(repository, "_state", lambda *args: state)
    result = await repository._repo_test_unlocked("owner/repo", 7, ("tests/core.rs",))
    assert result["ok"] is (exit_code == 0)
    assert state.full_tested_head is None
    if counter == "increased":
        assert result["oom_killed"] == 2
        assert result["diagnostics"] == result["summary"]
        assert result["diagnostics"].startswith(oom.OOM_DIAGNOSTIC)
        if exit_code:
            assert "exit status: 254" in result["diagnostics"]
        assert oom.OOM_REMEDIATION in result["remediation_guidance"]
        leg, *later = result["legs"]
        assert leg["oom_killed"] == 2
        assert leg["diagnostics"] == result["diagnostics"]
        assert all("oom_killed" not in item for item in later)
        assert result["code"] == ("tests_passed" if exit_code == 0 else "test_oom")
    else:
        assert "oom_killed" not in result
        assert all("oom_killed" not in leg for leg in result["legs"])
        assert result["code"] == ("tests_passed" if exit_code == 0 else "tests_failed")


@pytest.mark.asyncio
@pytest.mark.parametrize("diagnostic_kind", ["rendered", "text", "pytest", "generic"])
@pytest.mark.parametrize("setup", [False, True])
@pytest.mark.parametrize("include_output", [False, True])
async def test_repo_test_oom_preserves_own_failure(
    tmp_path, monkeypatch, memory_events, diagnostic_kind, setup, include_output,
):
    from mimir_cultivate import oom
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    monkeypatch.setenv("HOME", str(tmp_path / "controller-home"))
    state = _sccache_compile_fixture(tmp_path, monkeypatch)
    if setup:
        _configure_test_suites(tmp_path / "home", state, test_suites=[{
            "name": "focused", "default": True, "selector_suffixes": [".rs"],
            "setup": [{"name": "prepare", "command": "/usr/bin/true"}],
            "command": "/usr/bin/true",
        }])
    own_error = "error[E0308]: mismatched types"
    stdout = b""
    stderr = b"error: could not compile `fixture` (lib)\n"
    if diagnostic_kind == "rendered":
        stdout = (json.dumps({
            "reason": "compiler-message",
            "message": {"level": "error", "rendered": own_error + "\n  expected u32, found &str\n"},
        }) + "\n").encode()
    elif diagnostic_kind == "text":
        stderr = (own_error + "\n  expected u32, found &str\n").encode() + stderr
    elif diagnostic_kind == "pytest":
        own_error = "FAILED tests/test_unit.py::test_value - AssertionError: wrong value"
        stdout = (own_error + "\n1 failed in 0.10s\n").encode()
    else:
        own_error = "could not compile"
        stderr += b"Caused by:\n  process didn't exit successfully: rustc (exit status: 254)\n"

    async def runner(*args, **kwargs):
        memory_events.write_text("oom_kill 5\n")
        return CollectedExecutionResult(101, stdout, stderr, False, False, 0, 0)

    real = repository.RepoProjectTests
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    monkeypatch.setattr(repository, "_state", lambda *args: state)
    result = await repository._repo_test_unlocked(
        "owner/repo", 7, ("tests/core.rs",), include_output=include_output,
    )
    expected_code = "test_oom" if diagnostic_kind == "generic" else (
        "test_setup_failed" if setup else "tests_failed"
    )
    assert result["code"] == expected_code
    assert not result["ok"] and result["oom_killed"] == 2
    assert result["diagnostics"].startswith(oom.OOM_DIAGNOSTIC)
    assert own_error in result["diagnostics"]
    leg = result["setup" if setup else "legs"][0]
    assert leg["oom_killed"] == 2
    assert leg["diagnostics"].startswith(oom.OOM_DIAGNOSTIC)
    assert own_error in leg["diagnostics"]
    assert "not a code failure" not in result["diagnostics"]
    if expected_code != "test_oom":
        assert "fix it, re-run the same focused tests" in result["remediation_guidance"]
        assert not result["remediation_guidance"].startswith("Hold publication")


@pytest.mark.asyncio
async def test_repo_test_oom_delta_mutation_killed(tmp_path, monkeypatch, memory_events):
    # Delete the observation: the public regression must fail, not just the parser.
    monkeypatch.setattr(repository.RepoProjectTests, "_execute_prepared", _compile_repo_test_mutant(
        repository.RepoProjectTests._execute_prepared,
        "leg_oom_killed = oom_kill_delta(oom_before)", "leg_oom_killed = 0",
    ))
    with pytest.raises(KeyError, match="oom_killed"):
        await test_repo_test_oom_diagnostic(
            tmp_path, monkeypatch, memory_events, "increased", 101,
        )


@pytest.mark.asyncio
async def test_repo_test_oom_cannot_become_pass_mutation(tmp_path, monkeypatch, memory_events):
    monkeypatch.setattr(repository.RepoProjectTests, "_execute_prepared", _compile_repo_test_mutant(
        repository.RepoProjectTests._execute_prepared,
        'False, "test_oom"', 'True, "test_oom"',
    ))
    with pytest.raises(AssertionError):
        await test_repo_test_oom_diagnostic(
            tmp_path, monkeypatch, memory_events, "increased", 101,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("failed_step", ["setup", "second"])
async def test_repo_test_oom_background_result(tmp_path, monkeypatch, memory_events, failed_step):
    from mimir import repo_test_jobs
    from mimir_cultivate import forge, oom
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    monkeypatch.setenv("HOME", str(tmp_path / "controller-home"))
    state = _sccache_compile_fixture(tmp_path, monkeypatch)
    scope = state.action_scope
    _configure_test_suites(tmp_path / "home", state, test_suites=[{
        "name": "focused", "default": True, "selector_suffixes": [".rs"],
        "setup": [{"name": "setup", "command": "/usr/bin/true"}],
        "legs": [{"name": name, "command": "/usr/bin/true"} for name in ("first", "second")],
    }])
    events = []

    async def complete(event):
        events.append(event)
        return True

    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", complete)
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    monkeypatch.setattr(repository, "_state", lambda *args: state)
    monkeypatch.setattr(forge, "_client", lambda scope: object())
    monkeypatch.setattr(forge, "_live_pr_head", lambda *args: scope.observed_head_sha)
    monkeypatch.setattr(repository, "was_superseded_by_own_push", lambda *args: False)
    calls = []

    async def runner(*args, **kwargs):
        step = ("setup", "first", "second")[len(calls)]
        calls.append(step)
        if step == failed_step:
            memory_events.write_text("oom_kill 6\n")
        return CollectedExecutionResult(
            101 if step == failed_step else 0, b"",
            _lease_start(kwargs["identifier"], repository.time.monotonic()),
            False, False, 0, 0,
        )

    real = repository.RepoProjectTests
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    runtime = SimpleNamespace(context=replace(
        _untainted_ifc_auth(), principal=scope.principal, channel_id="oom-background",
        repo_review_state=state,
    ))
    queued = await repository.repo_test.coroutine(
        scope.canonical_repo, scope.pr_number, ("tests/core.rs",), runtime=runtime,
    )
    assert queued["status"] == "queued"
    job = registry.jobs[queued["job_id"]]
    await job.task
    [event] = events
    result = json.loads(event.content)["result"]
    assert result["oom_killed"] == job.record["result"]["oom_killed"] == 3
    assert result["diagnostics"] == result["summary"] == oom.OOM_DIAGNOSTIC
    assert result["code"] == "test_oom" and not result["ok"]
    assert not result["full_suite_evidence"] and state.full_tested_head is None
    assert oom.OOM_REMEDIATION in result["remediation_guidance"]
    assert result["failed_setup" if failed_step == "setup" else "failed_leg"] == failed_step
    assert (result["setup"] if failed_step == "setup" else result["legs"])[-1]["oom_killed"] == 3
    assert calls == (["setup"] if failed_step == "setup" else ["setup", "first", "second"])


def _deployment_sccache_fixture(tmp_path, monkeypatch):
    """Stand in for setup's fixed image path, not a PATH-discovered executable."""
    from mimir_cultivate.setup import toolchain_test_env

    wrapper = tmp_path / "setup-bin" / "sccache"
    wrapper.parent.mkdir()
    wrapper.write_text("#!/bin/sh\nexit 0\n")
    wrapper.chmod(0o755)
    monkeypatch.setattr(repository, "_SCCACHE_WRAPPER", str(wrapper))
    if repository._deployment_sccache_env.__globals__ is not vars(repository):
        monkeypatch.setitem(repository._deployment_sccache_env.__globals__, "_SCCACHE_WRAPPER", str(wrapper))
    deployment_env = toolchain_test_env("rust", sccache_cache_size="30G")
    monkeypatch.setenv("RUSTC_WRAPPER", str(wrapper))
    for key in ("SCCACHE_DIR", "SCCACHE_CACHE_SIZE"):
        monkeypatch.setenv(key, deployment_env[key])
    monkeypatch.setenv("HOME", str(tmp_path / "controller-home"))
    return wrapper


def _sccache_compile_fixture(tmp_path, monkeypatch):
    _fake_compile_scheduler(monkeypatch)
    return _focused_compile_fixture(tmp_path, monkeypatch)


@pytest.mark.asyncio
@pytest.mark.parametrize("rust_kind", ["cargo", "cargo_home", "rustup_home", "non_rust"])
async def test_repo_test_deployment_sccache_leg_env(tmp_path, monkeypatch, rust_kind):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _sccache_compile_fixture(tmp_path, monkeypatch)
    wrapper = _deployment_sccache_fixture(tmp_path, monkeypatch)
    env = {
        "cargo_home": {"CARGO_HOME": "/opt/rust/cargo"},
        "rustup_home": {"RUSTUP_HOME": "/opt/rust/rustup"},
    }.get(rust_kind, {})
    monkeypatch.setattr(repository, "_PATH", str(tmp_path / "bin") + ":" + repository._PATH)
    if repository._resolve_test_leg.__globals__ is not vars(repository):
        monkeypatch.setitem(repository._resolve_test_leg.__globals__, "_PATH", repository._PATH)
    command = ("cargo nextest run --locked"
               if rust_kind == "cargo" else "/usr/bin/true")
    _configure_test_suites(tmp_path / "home", state, test_suites=[{
        "name": "focused", "default": True,
        "setup": [{"name": "prepare", "command": command, "env": env}],
        "legs": [
            {"name": "default", "command": command, "env": env},
            {"name": "override", "command": command,
             "env": {**env, "SCCACHE_DIR": "/explicit-cache", "SCCACHE_CACHE_SIZE": "512M"}},
        ],
    }])
    calls = []

    async def runner(argv, capability, environment, projections, **kwargs):
        calls.append(dict(environment))
        stderr = (_lease_start(kwargs["identifier"], repository.time.monotonic())
                  if argv[0] == "sh" else b"")
        if argv[1:3] == ("nextest", "run"):
            stderr += b"        PASS [   0.001s] fixture::core works\n"
        return CollectedExecutionResult(0, b"", stderr, False, False, 0, 0)

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ).execute(("tests/core.rs",), suite="focused")
    assert result.ok and len(calls) == 3
    for index, environment in enumerate(calls):
        assert "CARGO_TARGET_DIR" not in environment
        if rust_kind != "non_rust":
            assert environment["RUSTC_WRAPPER"] == str(wrapper)
            assert environment["SCCACHE_DIR"] == ("/explicit-cache" if index == 2 else "/var/cache/mimir-sccache")
            assert environment["SCCACHE_CACHE_SIZE"] == ("512M" if index == 2 else "30G")
        else:
            assert "RUSTC_WRAPPER" not in environment
            assert environment.get("SCCACHE_DIR") == ("/explicit-cache" if index == 2 else None)
            assert environment.get("SCCACHE_CACHE_SIZE") == ("512M" if index == 2 else None)


@pytest.mark.asyncio
@pytest.mark.parametrize("configured", [False, True])
async def test_repo_test_playwright_cache_reaches_browser_leg(tmp_path, monkeypatch, configured):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    _, _, _, state = _repo_scope_and_state(tmp_path)
    home = tmp_path / "home"
    name, path = "PLAYWRIGHT_BROWSERS_PATH", "/var/cache/mimir-playwright"
    _configure_test_suites(home, state, test_suites=[{
        "name": "browser", "default": True,
        "legs": [{"name": "chromium", "command": "/usr/bin/true"}],
    }])
    if configured:
        (home / "worklink.yaml").write_text(
            f"backends:\n  opencode:\n    test_env:\n      {name}: {path}\n",
        )
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE", raising=False)
    monkeypatch.setenv(name, "/unrelated-ambient-cache")
    seen = []

    async def runner(argv, capability, environment, projections, **kwargs):
        seen.append(environment.get(name))
        return CollectedExecutionResult(0, b"", b"", False, False, 0, 0)

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ).execute((), suite="browser")
    assert result.ok, result
    assert seen == [path if configured else None]


@pytest.mark.asyncio
@pytest.mark.parametrize("override", [None, "matching", "RUSTUP_HOME", "CARGO_HOME", "unset"])
async def test_repo_test_verify_uses_deployment_rust_homes(tmp_path, monkeypatch, override):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    _, _, _, state = _repo_scope_and_state(tmp_path)
    project = state.checkout_lease.path
    verify = project / "tools/verify"
    verify.parent.mkdir()
    verify.write_text('#!/bin/sh\nprintf "%s|%s\\n" "$RUSTUP_HOME" "$CARGO_HOME"\n')
    verify.chmod(0o755)
    leg = {"name": "verify", "command": "./tools/verify"}
    if override == "unset":
        leg["command"] = "env -u RUSTUP_HOME ./tools/verify"
    elif override == "matching":
        leg["env"] = {"RUSTUP_HOME": "/opt/rustup", "CARGO_HOME": "/var/cache/mimir-cargo"}
    elif override:
        leg["env"] = {override: "/alternate-toolchain"}
    home = tmp_path / "home"
    _configure_test_suites(home, state, test_suites=[
        {"name": "rust", "default": True, "legs": [leg]},
    ])
    (home / "worklink.yaml").write_text(
        "backends:\n  opencode:\n    test_env:\n"
        "      RUSTUP_HOME: /opt/rustup\n      CARGO_HOME: /var/cache/mimir-cargo\n",
    )
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE", raising=False)
    seen = []

    async def runner(argv, capability, environment, projections, **kwargs):
        seen.append(dict(environment))
        process = subprocess.run(argv, cwd=capability.path, env=environment, capture_output=True, check=False)
        return CollectedExecutionResult(process.returncode, process.stdout, process.stderr,
                                        False, False, 0, 0)

    tests = repository.RepoProjectTests(state, runner=runner, checkout_factory=_test_checkout_factory)
    if override in {"RUSTUP_HOME", "CARGO_HOME", "unset"}:
        with pytest.raises(repository.ProjectTestRefusal, match=r"cannot (override|unset) deployment"):
            await tests.execute()
        assert not seen
    else:
        result = await tests.execute()
        assert result.ok and result.stdout == "/opt/rustup|/var/cache/mimir-cargo\n"
        assert len(seen) == 1 and "HOME" not in seen[0]  # Assigned by the executor.


@pytest.mark.parametrize("name,path", [
    ("PLAYWRIGHT_BROWSERS_PATH", "/var/cache/mimir-playwright"),
    ("PLAYWRIGHT_BROWSERS_PATH", "/another/cache"),
    ("TRELLIS_RUN_CACHE", "/var/cache/mimir-playwright"),
])
def test_repo_test_suite_cannot_set_playwright_cache(tmp_path, monkeypatch, name, path):
    monkeypatch.setattr(repository, "read_project_tool_env", lambda repo: {})
    inventory = tmp_path / "repositories.yaml"
    inventory.write_text(
        "repositories:\n"
        "  - slug: org/repo\n"
        f"    root: {tmp_path / 'repo'}\n"
        "    origin: https://github.com/org/repo.git\n"
        "    base_branch: main\n"
        "    mode: rw\n"
        "    test_suites:\n"
        "      - name: browser\n"
        "        legs:\n"
        "          - name: chromium\n"
        "            command: /usr/bin/true\n"
        "            env:\n"
        f"              {name}: {path}\n",
    )
    with pytest.raises(ValueError, match=r"\.env contains a disallowed name or value"):
        repository.RepositoryInventory.load(inventory)


@pytest.mark.asyncio
async def test_repo_test_project_tool_export_reaches_every_leg_env(tmp_path, monkeypatch):
    from mimir_cultivate import project_tools
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _sccache_compile_fixture(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path / "controller-home"))
    name, path = "EXAMPLE_DRIVER_BIN", "/usr/local/bin/example-driver"
    image_record = tmp_path / "project-tool-env.json"
    image_record.write_text(json.dumps({"repository": state.repo, "env": {name: path}}))
    monkeypatch.setattr(project_tools, "PROJECT_TOOL_ENV_FILE", image_record)
    monkeypatch.setenv(name, "/wrong")
    suite = {
        "name": "focused", "default": True,
        "setup": [{"name": "prepare", "command": "/usr/bin/true"}],
        "legs": [
            {"name": "implicit", "command": "/usr/bin/true"},
            {"name": "explicit", "command": "/usr/bin/true", "env": {name: path}},
        ],
    }
    _configure_test_suites(tmp_path / "home", state, test_suites=[suite])
    seen = []

    async def runner(argv, capability, environment, projections, **kwargs):
        seen.append(environment[name])
        stderr = _lease_start(kwargs["identifier"], repository.time.monotonic()) if argv[0] == "sh" else b""
        return CollectedExecutionResult(0, b"", stderr, False, False, 0, 0)

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ).execute(("tests/core.rs",), suite="focused")
    assert result.ok
    assert seen == [path, path, path]

    for forged in [{name: "/usr/local/bin/wrong"}, {"UNKNOWN_BIN": path}, {"SSH_DRIVER_BIN": path}]:
        suite["legs"][1]["env"] = forged
        _configure_test_suites(tmp_path / "home", state, test_suites=[suite])
        with pytest.raises(ValueError, match="disallowed"):
            repository.RepositoryInventory.load(tmp_path / "home" / "repositories.yaml")


@pytest.mark.parametrize("invalid", [
    "relative", "other_executable", "missing", "directory", "not_executable", "symlink", "cache_dir",
])
def test_repo_test_bogus_deployment_sccache_ignored(tmp_path, monkeypatch, invalid):
    from mimir import event_logger

    wrapper = _deployment_sccache_fixture(tmp_path, monkeypatch)
    if invalid == "relative":
        monkeypatch.setenv("RUSTC_WRAPPER", "sccache")
    elif invalid == "other_executable":
        monkeypatch.setenv("RUSTC_WRAPPER", "/usr/bin/true")
    elif invalid == "missing":
        wrapper.unlink()
    elif invalid == "directory":
        wrapper.unlink()
        wrapper.mkdir()
    elif invalid == "not_executable":
        wrapper.chmod(0o644)
    elif invalid == "symlink":
        wrapper.unlink()
        wrapper.symlink_to("/usr/bin/true")
    else:
        monkeypatch.setenv("SCCACHE_DIR", "/cache/../checkout")
    events = []
    monkeypatch.setattr(event_logger, "log_event_sync", lambda name, **kw: events.append((name, kw)))
    resolved = repository._resolve_test_leg(
        repository.RepositoryTestLeg("rust", "/usr/bin/true", (("CARGO_HOME", "/opt/cargo"),)),
        tmp_path, {}, (), False, "repository",
    )
    assert "RUSTC_WRAPPER" not in dict(resolved.env)
    assert "SCCACHE_DIR" not in dict(resolved.env)
    assert events == [("repo_test_sccache_ignored", {
        "reason_code": "invalid_cache_dir" if invalid == "cache_dir" else "invalid_wrapper",
        "level": "warning",
    })]


@pytest.mark.parametrize("missing", ["RUSTC_WRAPPER", "SCCACHE_DIR", "both"])
def test_repo_test_without_deployment_sccache_unchanged(tmp_path, monkeypatch, missing):
    _deployment_sccache_fixture(tmp_path, monkeypatch)
    for name in (("RUSTC_WRAPPER", "SCCACHE_DIR") if missing == "both" else (missing,)):
        monkeypatch.delenv(name)
    resolved = repository._resolve_test_leg(
        repository.RepositoryTestLeg("rust", "/usr/bin/true", (("RUSTUP_HOME", "/opt/rustup"),)),
        tmp_path, {}, (), False, "repository",
    )
    assert dict(resolved.env) == {"RUSTUP_HOME": "/opt/rustup"}


def test_repo_test_ignores_invalid_deployment_sccache_size(tmp_path, monkeypatch):
    wrapper = _deployment_sccache_fixture(tmp_path, monkeypatch)
    monkeypatch.setenv("SCCACHE_CACHE_SIZE", "invalid")

    assert repository._deployment_sccache_env() == {
        "RUSTC_WRAPPER": str(wrapper), "SCCACHE_DIR": "/var/cache/mimir-sccache",
    }


def test_repo_test_sccache_explicit_env_and_wrapper_allowlist(tmp_path, monkeypatch):
    monkeypatch.setenv("RUSTC_WRAPPER", "/usr/bin/true")
    monkeypatch.setenv("SCCACHE_DIR", "/deployment-cache")
    explicit = repository._parse_command_env({
        "CARGO_HOME": "/opt/cargo", "RUSTC_WRAPPER": "/usr/local/bin/sccache",
        "SCCACHE_DIR": "/explicit-cache",
    }, "leg.env")
    resolved = repository._resolve_test_leg(
        repository.RepositoryTestLeg("rust", "/usr/bin/true", explicit),
        tmp_path, {}, (), False, "repository",
    )
    assert resolved.env == explicit
    with pytest.raises(ValueError, match="RUSTC_WRAPPER"):
        repository._parse_command_env({"RUSTC_WRAPPER": str(tmp_path / "sccache")}, "leg.env")
    with pytest.raises(ValueError, match="disallowed"):
        repository._parse_command_env({"CARGO_TARGET_DIR": "/shared-target"}, "leg.env")


def test_repo_test_sccache_path_matches_setup():
    from mimir_cultivate.setup import toolchain_test_env

    assert repository._SCCACHE_WRAPPER == "/usr/local/bin/sccache"
    assert toolchain_test_env("rust")["RUSTC_WRAPPER"] == repository._SCCACHE_WRAPPER


@pytest.mark.parametrize("command,env,selected,output,compile_phase", [
    (("cargo", "test"), (), ("src/lib.rs",), b"\x1b[32m   Compiling fixture v1\x1b[0m\n", True),
    (("/usr/bin/true",), (("CARGO_HOME", "/opt/cargo"),), ("src/lib.rs",), b" Compiling fixture v1\n", True),
    (("/usr/bin/true",), (), ("src/lib.rs",), b" Compiling fixture v1\n", False),
    (("cargo", "test"), (), (), b" Compiling fixture v1\n", False),
    (("cargo", "test"), (), ("src/lib.rs",), b"waiting for cargo lock\n", False),
    (("cargo", "test"), (), ("src/lib.rs",), b" Compiling fixture v1\n Running unittests src/lib.rs\n", False),
    (("cargo", "test"), (), ("src/lib.rs",), b" Compiling fixture v1\n PASS fixture::test\n", False),
])
def test_repo_test_rust_compile_timeout_phase_boundaries(command, env, selected, output, compile_phase):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    leg = repository._ResolvedTestLeg("test", command, env)
    result = CollectedExecutionResult(None, b"", output, True, False, 0, 0)
    assert repository._rust_compile_timeout(selected, leg, result) is compile_phase


@pytest.mark.asyncio
@pytest.mark.parametrize("cache", ["active", "inactive", "fallback"])
@pytest.mark.parametrize("test_output", [b"", b"running 2 tests\n", b"Starting 2 tests across 1 binary\n",
                                       b"    Finished `test` profile\n"])
async def test_repo_test_rust_compile_timeout_diagnosis(tmp_path, monkeypatch, cache, test_output):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _sccache_compile_fixture(tmp_path, monkeypatch)
    _deployment_sccache_fixture(tmp_path, monkeypatch)
    if cache == "inactive":
        monkeypatch.delenv("RUSTC_WRAPPER")

    async def runner(*args, **kwargs):
        stderr = b"   Compiling candle-core v0.9.1\n"
        if cache == "fallback":
            stderr += b' {"event": "worklink_sccache_fallback", "cause": "private cache unavailable"}\n'
        return CollectedExecutionResult(None, test_output, stderr, True, False, 0, 0)

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ).execute(("tests/core.rs",))
    assert not result.ok and result.code == "test_timeout"
    assert state.full_tested_head is None
    [leg] = result.legs
    if cache == "fallback":
        assert leg["cache"] == "fallback"
        assert leg["cache_cause"] == "private cache unavailable"
    else:
        assert "cache" not in leg
    if test_output:
        assert result.timeout_phase == "test"
        assert "a test may hang; investigate before relying on CI" in result.hint
        assert "not a failed check" not in result.hint
    else:
        assert result.timeout_phase == "compile"
        assert "compile phase" in result.hint and "before any test output" in result.hint
        assert f"sccache {'active' if cache == 'active' else 'inactive'}" in result.hint
        assert "Re-run" in result.hint and "not a test failure" in result.hint
        guidance = repository._project_test_result_guidance(repository._project_test_payload(result), scoped=True)
        assert "Re-run the same focused repo_test" in guidance
        assert "warm the persistent cache" in guidance
        assert "scoped tests must pass before pushing" in guidance
        assert not guidance.startswith("Hold publication")


@pytest.mark.asyncio
async def test_repo_test_sccache_fallback_reaches_background_result(tmp_path, monkeypatch):
    from mimir import repo_test_jobs
    from mimir_cultivate import forge
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _sccache_compile_fixture(tmp_path, monkeypatch)
    wrapper = _deployment_sccache_fixture(tmp_path, monkeypatch)
    scope = state.action_scope
    _configure_test_suites(tmp_path / "home", state, test_suites=[{
        "name": "focused", "default": True, "selector_suffixes": [".rs"],
        "legs": [
            {"name": name, "command": "/usr/bin/true", "env": {"CARGO_HOME": "/opt/cargo"}}
            for name in ("with_fallback", "healthy")
        ],
    }])
    events = []

    async def complete(event):
        events.append(event)
        return True

    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", complete)
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    monkeypatch.setattr(repository, "_state", lambda *args: state)
    monkeypatch.setattr(forge, "_client", lambda scope: object())
    monkeypatch.setattr(forge, "_live_pr_head", lambda *args: scope.observed_head_sha)
    monkeypatch.setattr(repository, "was_superseded_by_own_push", lambda *args: False)
    calls = []

    async def runner(argv, capability, env, projections, **kwargs):
        assert env["RUSTC_WRAPPER"] == str(wrapper)
        stderr = _lease_start(kwargs["identifier"], repository.time.monotonic())
        if not calls:
            warning = b' {"event": "worklink_sccache_fallback", "cause": "cache unavailable at '
            warning += str(tmp_path / "controller-home").encode() + b'"}\n'
            noise = b"ordinary compiler progress\n" * 300
            stderr += noise + warning + noise
        else:
            stderr += b'ordinary output mentioning "worklink_sccache_fallback"\n'
        calls.append(argv)
        return CollectedExecutionResult(0, b"", stderr, False, False, 0, 0)

    real = repository.RepoProjectTests
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    runtime = SimpleNamespace(context=replace(
        _untainted_ifc_auth(), principal=scope.principal, channel_id="cache-background",
        repo_review_state=state,
    ))
    queued = await repository.repo_test.coroutine(
        scope.canonical_repo, scope.pr_number, ("tests/core.rs",), runtime=runtime,
    )
    assert queued["status"] == "queued"
    job = registry.jobs[queued["job_id"]]
    await job.task
    [event] = events
    for result in (job.record["result"], json.loads(event.content)["result"]):
        assert result["ok"] and result["code"] == "tests_passed"
        fallback, healthy = result["legs"]
        assert fallback["cache"] == "fallback"
        assert fallback["cache_cause"] == "cache unavailable at <redacted>"
        assert "worklink_sccache_fallback" not in fallback["stderr"]
        assert "cache" not in healthy


@pytest.mark.asyncio
async def test_repo_test_compact_failure_repair_guidance_preserves_sccache_fallback(monkeypatch):
    from unittest.mock import AsyncMock

    cache = {"cache": "fallback", "cache_cause": "private cache unavailable"}
    test_result = repository.ProjectTestResult(
        False, "tests_failed", 1, stderr="raw output",
        failure_summary={"failed": 1, "failing": ["tests/test_fix.py::test_repair"]},
        setup=({"name": "build", "stderr": "raw output", **cache},),
        legs=({"name": "test", "stderr": "raw output", **cache},),
    )
    state = SimpleNamespace(action_scope=SimpleNamespace(observed_head_sha="a" * 40))
    monkeypatch.setattr(repository, "_state", lambda *_: state)
    monkeypatch.setattr(repository, "_publish_attested_lease_result", lambda *_: None)
    monkeypatch.setattr(repository, "RepoProjectTests", lambda _: SimpleNamespace(
        execute=AsyncMock(return_value=test_result),
    ))

    result = await repository._repo_test_unlocked("owner/repo", 7, ("tests/test_fix.py::test_repair",))
    assert result["summary"]["failed"] == 1
    assert result["summary"]["failing"] == ["tests/test_fix.py::test_repair"]
    assert "stderr" not in result
    assert result["setup"] == ({"name": "build", **cache},)
    assert result["legs"] == ({"name": "test", **cache},)
    guidance = result["remediation_guidance"]
    assert "fix it, re-run the same focused tests, and continue" in guidance
    assert "Without a supported class, keep diagnosing and fixing" in guidance
    assert not guidance.startswith("Hold publication")


@pytest.mark.asyncio
@pytest.mark.parametrize("background", [False, True])
@pytest.mark.parametrize("outcome", ["compile_timeout", "own_failure"])
async def test_repo_test_focused_repair_guidance(tmp_path, monkeypatch, background, outcome):
    from mimir import repo_test_jobs
    from mimir_cultivate import forge
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _sccache_compile_fixture(tmp_path, monkeypatch)
    scope = state.action_scope
    _deployment_sccache_fixture(tmp_path, monkeypatch)
    events = []

    async def complete(event):
        events.append(event)
        return True

    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", complete)
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    monkeypatch.setattr(repository, "_state", lambda *args: state)
    monkeypatch.setattr(forge, "_client", lambda scope: object())
    monkeypatch.setattr(forge, "_live_pr_head", lambda *args: scope.observed_head_sha)
    monkeypatch.setattr(repository, "was_superseded_by_own_push", lambda *args: False)

    async def runner(*args, **kwargs):
        if outcome == "own_failure":
            return CollectedExecutionResult(
                1, b"FAIL fixture::core works\n", b"assertion failed\n", False, False, 0, 0,
            )
        return CollectedExecutionResult(None, b"", b"   Compiling git2 v0.20.0\n", True, False, 0, 0)

    real = repository.RepoProjectTests
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    runtime = SimpleNamespace(context=replace(
        _untainted_ifc_auth(), principal=scope.principal, channel_id="compile-timeout",
        repo_review_state=state,
    ))
    if not background:
        monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE")
    result = await repository.repo_test.coroutine(
        scope.canonical_repo, scope.pr_number, ("tests/core.rs",),
        runtime=runtime, include_output=True,
    )
    if background:
        assert result["status"] == "queued"
        await registry.jobs[result["job_id"]].task
        [event] = events
        result = json.loads(event.content)["result"]
    guidance = result["remediation_guidance"]
    if outcome == "own_failure":
        assert result["code"] == "tests_failed"
        assert "fix it, re-run the same focused tests, and continue" in guidance
    else:
        assert result["code"] == "test_timeout" and result["timeout_phase"] == "compile"
        assert "sccache active" in result["hint"]
        assert "Re-run the same focused repo_test" in guidance
        assert "not a test failure" in guidance
    assert not guidance.startswith("Hold publication")
    assert not result["full_suite_evidence"] and state.full_tested_head is None


@pytest.mark.asyncio
async def test_repo_test_sccache_inheritance_mutation_killed(tmp_path, monkeypatch):
    monkeypatch.setattr(repository, "_resolve_test_leg", _compile_repo_test_mutant(
        repository._resolve_test_leg,
        "leg_env.update(_deployment_sccache_env())", "pass",
    ))
    with pytest.raises(KeyError, match="RUSTC_WRAPPER"):
        await test_repo_test_deployment_sccache_leg_env(tmp_path, monkeypatch, "cargo")


@pytest.mark.parametrize("before,after,invalid", [
    ("wrapper == _SCCACHE_WRAPPER", "True", "other_executable"),
    ("if not valid:", "if False:", "other_executable"),
    ("and path.resolve(strict=True) == path", "", "symlink"),
    ("and path.is_file()", "", "directory"),
    ("and os.access(path, os.X_OK)", "", "not_executable"),
    ("valid = False", "valid = True", "missing"),
    ('_report_sccache_ignored("invalid_cache_dir")\n        return {}',
     "pass", "cache_dir"),
])
def test_repo_test_sccache_security_mutations_killed(tmp_path, monkeypatch, before, after, invalid):
    monkeypatch.setattr(repository, "_deployment_sccache_env", _compile_repo_test_mutant(
        repository._deployment_sccache_env, before, after,
    ))
    with pytest.raises(AssertionError):
        test_repo_test_bogus_deployment_sccache_ignored(tmp_path, monkeypatch, invalid)


@pytest.mark.asyncio
async def test_repo_test_sccache_rust_classification_mutation_killed(tmp_path, monkeypatch):
    monkeypatch.setattr(repository, "_rust_test_leg", _compile_repo_test_mutant(
        repository._rust_test_leg,
        'return Path(command[0]).name == "cargo" or bool({"CARGO_HOME", "RUSTUP_HOME"} & env.keys())',
        "return True",
    ))
    with pytest.raises(AssertionError):
        await test_repo_test_deployment_sccache_leg_env(tmp_path, monkeypatch, "non_rust")


@pytest.mark.asyncio
@pytest.mark.parametrize("mutation", ["bypass_bound", "ordinary_failure"])
async def test_repo_test_compile_and_kill_mutations_killed(tmp_path, monkeypatch, mutation):
    method = repository.RepoProjectTests._execute_prepared
    before, after = (
        ("await prepared.local_slot.acquire(job_checkpoint)", "pass")
        if mutation == "bypass_bound" else
        ("if killed_signal is not None:", "if False:")
    )
    monkeypatch.setattr(repository.RepoProjectTests, "_execute_prepared",
                        _compile_repo_test_mutant(method, before, after))
    if mutation == "bypass_bound":
        with pytest.raises(AssertionError, match="acquire the medium slot before execution"):
            await test_repo_test_rust_focused_selectors_argv_and_lease(tmp_path, monkeypatch, "paths", False)
    else:
        with pytest.raises(AssertionError):
            await test_repo_test_killed_leg(tmp_path, monkeypatch, -9, b"", False, "test_killed", "SIGKILL")


def test_repo_test_suite_tier_mutation_killed(monkeypatch):
    monkeypatch.setattr(repository, "_parse_test_suites", _compile_repo_test_mutant(
        repository._parse_test_suites,
        'if not isinstance(tier, str) or tier not in {"medium", "large"}:', "if False:",
    ))
    with pytest.raises(pytest.fail.Exception):
        test_repo_test_suite_tier_fails_closed("unknown")


@pytest.mark.asyncio
@pytest.mark.parametrize("selection", ["paths", "node", "explicit", "default", "full_focused"])
@pytest.mark.parametrize("sccache", [True, False])
async def test_repo_test_rust_focused_selectors_argv_and_lease(tmp_path, monkeypatch, selection, sccache):
    from mimir_cultivate.contained_execution import CollectedExecutionResult
    from mimir_cultivate.setup import rust_focused_test_suites, toolchain_test_env

    slots = _fake_compile_scheduler(monkeypatch)
    # Keep the synthetic worker paths outside the controller home, and exercise
    # the suite's own sccache setting without a deployment wrapper to inherit.
    monkeypatch.setenv('HOME', str(tmp_path / 'controller-home'))
    monkeypatch.delenv('RUSTC_WRAPPER', raising=False)
    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    installed_wrapper = _copy_lease_helpers(Path(repository.PYTEST_GUARD_ROOT))
    root = state.checkout_lease.path
    (root / 'Cargo.toml').write_text('[package]\nname = "fixture"\nversion = "0.1.0"\nedition = "2021"\n')
    (root / 'tests/native_records.rs').write_text('#[test] fn native_records() {}\n')
    (root / 'tests/other.rs').write_text('#[test] fn other() {}\n')
    (root / 'tools').mkdir()
    verify = root / 'tools/verify'
    verify.write_text('#!/bin/sh\nexit 0\n')
    verify.chmod(0o755)
    # Match the deployment's rustup symlink layout, without running host cargo.
    binaries = tmp_path / 'bin'
    binaries.mkdir()
    rustup = binaries / 'rustup'
    rustup.write_text('#!/bin/sh\nexit 0\n')
    rustup.chmod(0o755)
    cargo = binaries / 'cargo'
    cargo.symlink_to(rustup)
    monkeypatch.setattr(repository, '_PATH', str(binaries) + ':' + repository._PATH)
    _configure_test_suites(
        tmp_path / 'home', state, test_command='./tools/verify',
        test_suites=rust_focused_test_suites(sccache=sccache),
    )
    selectors = {
        'paths': ('tests/native_records.rs', 'tests/other.rs'),
        'node': ('tests/native_records.rs::native_records',),
        'explicit': ('tests/native_records.rs',),
    }.get(selection, ())
    suite = 'focused' if selection in {'explicit', 'full_focused'} else None
    calls = []

    async def runner(argv, capability, env, projections, **kwargs):
        if selectors:
            assert [(slot.tier, slot.acquisitions, slot.closed) for slot in slots] == [('medium', 1, False)], (
                'focused Rust must acquire the medium slot before execution'
            )
        calls.append((argv, env))
        leased = argv[0] == 'sh'
        stderr = (
            _lease_start(kwargs['identifier'], repository.time.monotonic()) if leased else
            b'        PASS [   0.001s] fixture::native_records native_records\n'
            b'        PASS [   0.001s] fixture::other other\n'
        )
        return CollectedExecutionResult(
            0, b'ok', stderr, False, False, 0, 0,
        )

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ).execute(selectors, suite=suite)
    assert result.ok and len(calls) == 1
    argv, env = calls[0]
    if selectors:
        expected_filter = '(package(=fixture) & kind(test) & binary(=native_records)'
        expected_filter += ' & test(=native_records))' if selection == 'node' else ')'
        if selection == 'paths':
            expected_filter += ' | (package(=fixture) & kind(test) & binary(=other))'
        assert argv == (str(cargo), 'nextest', 'run', '--locked', '-p', 'fixture', '-E', expected_filter)
        assert not any(key.startswith('MIMIR_HEAVY_') for key in env)
        assert env['NEXTEST_STATUS_LEVEL'] == 'pass'
        assert slots[0].closed
    else:
        assert not slots
        assert argv[:2] == ('sh', str(installed_wrapper))
        expected = ('./tools/verify',) if selection == 'default' else (
            str(cargo), 'nextest', 'run', '--locked')
        assert argv[10:] == expected
        assert env['MIMIR_HEAVY_LOCK_FILE'] == str(tmp_path / 'heavy.lock')
    if selection != 'default':
        for key, value in toolchain_test_env('rust', sccache=sccache).items():
            assert env[key] == value
        assert ('RUSTC_WRAPPER' in env) is sccache
        assert result.suite == 'focused'
    else:
        assert result.suite == 'default'


@pytest.mark.parametrize('selector,expected', [
    ('tests/native_records.rs', '(package(=fixture) & kind(test) & binary(=native_records))'),
    ('tests/native_records.rs::native_records', '(package(=fixture) & kind(test) & binary(=native_records) & test(=native_records))'),
    ('src/records.rs', '(package(=fixture) & kind(lib) & test(/^records::/))'),
    ('src/records.rs::tests::works', '(package(=fixture) & kind(lib) & test(=records::tests::works))'),
    ('src/records.rs::records::tests::works', '(package(=fixture) & kind(lib) & test(=records::tests::works))'),
    ('src/records/mod.rs', '(package(=fixture) & kind(lib) & test(/^records::/))'),
    ('src/lib.rs', '(package(=fixture) & kind(lib))'),
    ('src/lib.rs::native_records::borrowed_witness_tests::checksum', '(package(=fixture) & kind(lib) & test(=native_records::borrowed_witness_tests::checksum))'),
    ('tests/core/main.rs', '(package(=fixture) & kind(test) & binary(=core))'),
    ('tests/core/architecture_view.rs', '(package(=fixture) & kind(test) & binary(=core))'),
    ('tests/core/nested/deep.rs', '(package(=fixture) & kind(test) & binary(=core))'),
    ('tests/core/main.rs::works', '(package(=fixture) & kind(test) & binary(=core) & test(=works))'),
    ('tests/core/architecture_view.rs::works', '(package(=fixture) & kind(test) & binary(=core) & test(=architecture_view::works))'),
    ('tests/core/architecture_view.rs::architecture_view::works', '(package(=fixture) & kind(test) & binary(=core) & test(=architecture_view::works))'),
    ('tests/core/nested/mod.rs::works', '(package(=fixture) & kind(test) & binary(=core) & test(=nested::works))'),
    ('tests/core/nested/deep.rs::works', '(package(=fixture) & kind(test) & binary(=core) & test(=nested::deep::works))'),
    ('tests/core/nested/deep.rs::nested::deep::works', '(package(=fixture) & kind(test) & binary(=core) & test(=nested::deep::works))'),
    ('tests/core/nested/deep.rs::inner::works', '(package(=fixture) & kind(test) & binary(=core) & test(=nested::deep::inner::works))'),
    ('src/main.rs', '(package(=fixture) & kind(bin) & binary(=fixture))'),
    ('src/main.rs::tests::works', '(package(=fixture) & kind(bin) & binary(=fixture) & test(=tests::works))'),
    ('src/bin/tool.rs', '(package(=fixture) & kind(bin) & binary(=tool))'),
    ('src/bin/tool.rs::works', '(package(=fixture) & kind(bin) & binary(=tool) & test(=works))'),
    ('src/bin/worker/main.rs', '(package(=fixture) & kind(bin) & binary(=worker))'),
    ('src/bin/worker/main.rs::works', '(package(=fixture) & kind(bin) & binary(=worker) & test(=works))'),
    ('src/bin/worker/nested.rs::works', '(package(=fixture) & kind(bin) & binary(=worker) & test(=nested::works))'),
    ('src/bin/worker/nested.rs::nested::works', '(package(=fixture) & kind(bin) & binary(=worker) & test(=nested::works))'),
    ('crates/dir-name/tests/native_records.rs', '(package(=actual-package) & kind(test) & binary(=native_records))'),
    ('crates/dir-name/src/records.rs::works', '(package(=actual-package) & kind(lib) & test(=records::works))'),
    ('crates/dir-name/src/main.rs', '(package(=actual-package) & kind(bin) & binary(=actual-package))'),
])
def test_nextest_selector_mapping(tmp_path, selector, expected):
    for directory, name in [(tmp_path, 'fixture'), (tmp_path / 'crates/dir-name', 'actual-package')]:
        _nextest_fixture(directory, name=name)
    package = 'actual-package' if selector.startswith('crates/') else 'fixture'
    assert repository._nextest_selector_arguments(tmp_path, (selector,)) == ('-p', package, '-E', expected)


def _nextest_fixture(directory, *, name="fixture", declaration=""):
    (directory / 'Cargo.toml').parent.mkdir(parents=True, exist_ok=True)
    (directory / 'Cargo.toml').write_text(
        f'[package]\nname = "{name}"\nversion = "0.1.0"\n' + declaration)
    for path in (
        'src/lib.rs', 'src/main.rs', 'src/records.rs', 'src/bin/tool.rs',
        'src/bin/worker/main.rs', 'src/bin/worker/nested.rs',
        'tests/native_records.rs', 'tests/core/main.rs', 'tests/core/architecture_view.rs',
        'tests/core/nested/mod.rs', 'tests/core/nested/deep.rs',
    ):
        source = directory / path
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_text('')


@pytest.mark.parametrize('selector', ['src/main.rs', 'src/bin/tool.rs', 'src/bin/worker/main.rs'])
def test_nextest_binary_only_package(tmp_path, selector):
    _nextest_fixture(tmp_path)
    (tmp_path / 'src/lib.rs').unlink()
    name = {'src/main.rs': 'fixture', 'src/bin/tool.rs': 'tool',
            'src/bin/worker/main.rs': 'worker'}[selector]
    assert repository._nextest_selector_arguments(tmp_path, (selector,)) == (
        '-p', 'fixture', '-E', f'(package(=fixture) & kind(bin) & binary(={name}))')


@pytest.mark.parametrize('member_first', [False, True])
def test_nextest_mixed_workspace_packages_are_built_once(tmp_path, member_first):
    for directory, name in [(tmp_path, 'fixture'), (tmp_path / 'crates/member', 'actual-member')]:
        (directory / 'src').mkdir(parents=True)
        (directory / 'src/lib.rs').write_text('')
        (directory / 'Cargo.toml').write_text(f'[package]\nname = "{name}"\nversion = "0.1.0"\n')
    selectors = ['tests/native.rs', 'crates/member/tests/native.rs', 'crates/member/src/records.rs::selected']
    expressions = [
        '(package(=fixture) & kind(test) & binary(=native))',
        '(package(=actual-member) & kind(test) & binary(=native))',
        '(package(=actual-member) & kind(lib) & test(=records::selected))',
    ]
    if member_first:
        selectors.reverse()
        expressions.reverse()
    packages = ('actual-member', 'fixture') if member_first else ('fixture', 'actual-member')
    arguments = repository._nextest_selector_arguments(tmp_path, tuple(selectors))
    assert arguments == ('-p', packages[0], '-p', packages[1], '-E', ' | '.join(expressions))
    assert repository._nextest_selector_arguments(tmp_path, ()) == ()


@pytest.mark.parametrize('declaration,tests_allowed,lib_allowed', [
    ('[[bin]]\nname = "tool"\npath = "src/bin/tool.rs"\n', True, True),
    ('[[example]]\nname = "demo"\npath = "examples/demo.rs"\n', True, True),
    ('[lib]\nname = "renamed"\n', True, False),
    ('[lib]\npath = "other.rs"\n', True, False),
    ('[lib]\ndoctest = false\n', True, True),
    ('[[test]]\nname = "other"\npath = "tests/other.rs"\n', True, True),
    ('[[test]]\nname = "x"\npath = "custom.rs"\n', False, True),
    ('[[test]]\nname = "renamed"\npath = "tests/x.rs"\n', False, True),
    ('[[test]]\nname = "renamed"\npath = "./tests/x.rs"\n', False, True),
    ('autotests = false\n', False, True),
])
def test_nextest_target_declarations_only_affect_selected_kind(
    tmp_path, declaration, tests_allowed, lib_allowed,
):
    (tmp_path / 'src').mkdir()
    (tmp_path / 'src/lib.rs').write_text('')
    (tmp_path / 'Cargo.toml').write_text(
        '[package]\nname = "fixture"\nversion = "0.1.0"\n' + declaration)
    for selector, allowed, expression in (
        ('tests/x.rs::f', tests_allowed,
         '(package(=fixture) & kind(test) & binary(=x) & test(=f))'),
        ('src/lib.rs::m::f', lib_allowed,
         '(package(=fixture) & kind(lib) & test(=m::f))'),
    ):
        if allowed:
            assert repository._nextest_selector_arguments(tmp_path, (selector,)) == ('-p', 'fixture', '-E', expression)
        else:
            with pytest.raises(repository.ProjectTestRefusal, match=re.escape(selector)):
                repository._nextest_selector_arguments(tmp_path, (selector,))


@pytest.mark.parametrize('selector', [
    'tests/nested/helpers.rs', 'src/bin/missing/helpers.rs', 'examples/demo.rs',
    'src/bad-name.rs', 'src/nested/lib.rs', 'src/nested/main.rs',
    'src/nested/bin/mod.rs', 'README.md',
    'tests/bad-name.rs', 'tests/core/bad-name.rs',
    'tests/bad-name/main.rs', 'src/bin/bad+name.rs',
])
def test_nextest_unmappable_selector_widens(tmp_path, selector):
    _nextest_fixture(tmp_path)
    widened = []
    assert repository._nextest_selector_arguments(
        tmp_path, (selector,), widened_files=widened,
    ) == ('-p', 'fixture')
    assert widened == [selector.partition('::')[0]]


@pytest.mark.parametrize('selector', [
    'tests/native.rs::bad-name', 'tests/native.rs::foo)|all(',
    'src/lib.rs::', 'tests/core/bad-name.rs::works', 'custom.rs::works',
])
def test_nextest_unmappable_node_selector_is_named_and_refused(tmp_path, selector):
    _nextest_fixture(tmp_path)
    with pytest.raises(repository.ProjectTestRefusal, match=re.escape(selector)) as refusal:
        repository._nextest_selector_arguments(tmp_path, (selector,))
    assert refusal.value.code == 'test_selector_invalid'
    assert not refusal.value.execution_started


@pytest.mark.parametrize('declaration,selector', [
    ('autotests = false\n', 'tests/core/main.rs'),
    ('[[test]]\nname = "core"\npath = "custom.rs"\n', 'tests/core/architecture_view.rs'),
    ('[[test]]\nname = "renamed"\npath = "tests/core/main.rs"\n', 'tests/core/main.rs'),
    ('[[test]]\nname = "renamed"\npath = "./tests/core/main.rs"\n', 'tests/core/nested/deep.rs'),
    ('[[test]]\nname = "renamed"\npath = "tests/core/../core/main.rs"\n', 'tests/core/main.rs'),
    ('[[test]]\nname = "renamed"\npath = "tests/core/../core/main.rs"\n', 'tests/core/nested/deep.rs'),
    ('[[test]]\nname = "renamed"\npath = "tests/core/architecture_view.rs"\n', 'tests/core/architecture_view.rs'),
    ('autobins = false\n', 'src/main.rs'),
    ('[[bin]]\nname = "fixture"\npath = "custom.rs"\n', 'src/main.rs'),
    ('[[bin]]\nname = "renamed"\npath = "./src/main.rs"\n', 'src/main.rs'),
    ('[[bin]]\nname = "tool"\npath = "custom.rs"\n', 'src/bin/tool.rs'),
    ('[[bin]]\nname = "renamed"\npath = "src/bin/tool.rs"\n', 'src/bin/tool.rs'),
    ('[[bin]]\nname = "worker"\npath = "custom.rs"\n', 'src/bin/worker/main.rs'),
    ('[[bin]]\nname = "renamed"\npath = "src/bin/worker/main.rs"\n', 'src/bin/worker/nested.rs'),
    ('test = {}\n', 'tests/core/main.rs'),
    ('test = [42]\n', 'tests/core/main.rs'),
    ('bin = {}\n', 'src/main.rs'),
    ('bin = [42]\n', 'src/main.rs'),
    ('[[test]]\nname = "custom"\npath = "src/records.rs"\n', 'src/records.rs'),
    ('[[bin]]\nname = "custom"\npath = "src/records.rs"\n', 'src/records.rs'),
    ('[[example]]\nname = "custom"\npath = "src/records.rs"\n', 'src/records.rs'),
    ('[[bench]]\nname = "custom"\npath = "src/records.rs"\n', 'src/records.rs'),
    ('[lib]\npath = "src/main.rs"\n', 'src/main.rs'),
    ('[lib]\npath = "tests/core/main.rs"\n', 'tests/core/main.rs'),
])
def test_nextest_custom_targets_widen(tmp_path, declaration, selector):
    _nextest_fixture(tmp_path, declaration=declaration)
    # Malformed target arrays need to live at TOML's top level.
    if declaration.startswith(('test =', 'bin =')):
        manifest = tmp_path / 'Cargo.toml'
        manifest.write_text(declaration + '[package]\nname = "fixture"\nversion = "0.1.0"\n')
    widened = []
    assert repository._nextest_selector_arguments(
        tmp_path, (selector,), widened_files=widened,
    ) == ('-p', 'fixture')
    assert widened == [selector.partition('::')[0]]


@pytest.mark.parametrize('declaration,selector,target', [
    ('[[test]]\nname = "other"\npath = "custom.rs"\n', 'tests/core/main.rs', 'kind(test) & binary(=core)'),
    ('[[bin]]\nname = "other"\npath = "custom.rs"\n', 'src/main.rs', 'kind(bin) & binary(=fixture)'),
    ('[[test]]\nname = "fixture"\npath = "custom.rs"\n', 'src/main.rs', 'kind(bin) & binary(=fixture)'),
    ('[[bin]]\nname = "core"\npath = "custom.rs"\n', 'tests/core/main.rs', 'kind(test) & binary(=core)'),
    ('default-run = "other"\n', 'src/main.rs', 'kind(bin) & binary(=fixture)'),
])
def test_nextest_unrelated_target_declarations(tmp_path, declaration, selector, target):
    _nextest_fixture(tmp_path, declaration=declaration)
    assert repository._nextest_selector_arguments(tmp_path, (selector,)) == (
        '-p', 'fixture', '-E', f'(package(=fixture) & {target})')


@pytest.mark.parametrize('member_first', [False, True])
@pytest.mark.parametrize('same_package', [False, True])
def test_nextest_mixed_unmappable_selections_widen(tmp_path, member_first, same_package):
    _nextest_fixture(tmp_path)
    # Members need not be under crates/, nor in workspace default-members.
    _nextest_fixture(tmp_path / 'components/member', name='member')
    selectors = ['tests/core/main.rs::works',
                 'src/unknown.txt' if same_package else 'components/member/custom.rs']
    if member_first:
        selectors.reverse()
    widened = []
    arguments = repository._nextest_selector_arguments(tmp_path, tuple(selectors), widened_files=widened)
    if same_package:
        assert arguments == ('-p', 'fixture')
    else:
        packages = ('member', 'fixture') if member_first else ('fixture', 'member')
        assert arguments == (
            '-p', packages[0], '-p', packages[1], '-E',
            '(package(=fixture) & kind(test) & binary(=core) & test(=works)) | (package(=member))')
    assert widened == ['src/unknown.txt' if same_package else 'components/member/custom.rs']


def test_nextest_multiple_widened_packages_list_each_file_once(tmp_path):
    _nextest_fixture(tmp_path)
    _nextest_fixture(tmp_path / 'components/member', name='member')
    widened = []
    assert repository._nextest_selector_arguments(
        tmp_path, ('custom.rs', 'components/member/custom.rs', 'other.rs',
                   'custom.rs', 'tests/core/main.rs'), widened_files=widened,
    ) == ('-p', 'fixture', '-p', 'member')
    assert widened == ['custom.rs', 'components/member/custom.rs', 'other.rs']


@pytest.mark.parametrize('manifest', [
    None, 'invalid toml', '[workspace]\nmembers = []\n',
    '[package]\nname = "bad) | all("\n', '[package]\nname = 42\n',
])
def test_nextest_unknown_package_refused(tmp_path, manifest):
    if manifest is not None:
        (tmp_path / 'Cargo.toml').write_text(manifest)
    with pytest.raises(repository.ProjectTestRefusal, match='cannot be mapped'):
        repository._nextest_selector_arguments(tmp_path, ('tests/core/main.rs',))


def test_nextest_symlink_manifest_refused(tmp_path):
    (tmp_path / 'actual.toml').write_text('[package]\nname = "fixture"\n')
    (tmp_path / 'Cargo.toml').symlink_to('actual.toml')
    with pytest.raises(repository.ProjectTestRefusal, match='cannot be mapped'):
        repository._nextest_selector_arguments(tmp_path, ('src/main.rs',))


@pytest.mark.parametrize('target,selector', [
    ('tests/core/main.rs', 'tests/core/architecture_view.rs'),
    ('src/bin/worker/main.rs', 'src/bin/worker/nested.rs'),
    ('src/lib.rs', 'src/records.rs'),
])
@pytest.mark.parametrize('replacement', ['missing', 'symlink'])
def test_nextest_target_root_must_be_conventional_file(tmp_path, target, selector, replacement):
    _nextest_fixture(tmp_path)
    (tmp_path / target).unlink()
    if replacement == 'symlink':
        (tmp_path / 'custom.rs').write_text('')
        (tmp_path / target).symlink_to(tmp_path / 'custom.rs')
    assert repository._nextest_selector_arguments(tmp_path, (selector,)) == ('-p', 'fixture')


@pytest.mark.asyncio
@pytest.mark.parametrize('outcome', ['pass', 'fail', 'timeout', 'missing'])
@pytest.mark.parametrize('same_package', [False, True])
async def test_nextest_widening_executes_and_lists_files(
    tmp_path, monkeypatch, outcome, same_package,
):
    from mimir_cultivate.contained_execution import CollectedExecutionResult
    from mimir_cultivate.setup import rust_focused_test_suites

    _fake_compile_scheduler(monkeypatch)
    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    root = state.checkout_lease.path
    _nextest_fixture(root)
    _nextest_fixture(root / 'components/member', name='member')
    custom = 'src/custom.rs' if same_package else 'components/member/custom.rs'
    (root / custom).write_text('')
    manifest = root / 'Cargo.toml' if same_package else root / 'components/member/Cargo.toml'
    with manifest.open('a') as stream:
        stream.write('[[test]]\nname = "custom"\npath = "' + ('src/custom.rs' if same_package else 'custom.rs') + '"\n')
    binaries = tmp_path / 'bin'
    binaries.mkdir()
    cargo = binaries / 'cargo'
    cargo.write_text('#!/bin/sh\nexit 0\n')
    cargo.chmod(0o755)
    monkeypatch.setattr(repository, '_PATH', str(binaries) + ':' + repository._PATH)
    _configure_test_suites(tmp_path / 'home', state, test_suites=rust_focused_test_suites())
    calls = []

    async def runner(argv, *args, **kwargs):
        calls.append(argv)
        name = b'different_test' if outcome == 'missing' else b'works'
        passed = b'        PASS [   0.001s] fixture::core ' + name + b'\n'
        if not same_package:
            passed += b'        PASS [   0.001s] member::custom works\n'
        return CollectedExecutionResult(
            None if outcome == 'timeout' else int(outcome == 'fail'),
            b'worker output', passed + b'worker error', outcome == 'timeout', False, 0, 0)

    started = time.monotonic()
    try:
        result = await repository.RepoProjectTests(
            state, runner=runner, checkout_factory=_test_checkout_factory,
        ).execute(('tests/core/main.rs::works', custom))
    except repository.ProjectTestRefusal as exc:
        exc.add_note(f"nextest refused after {time.monotonic() - started:.2f}s; worker calls={calls!r}")
        raise
    details = (
        f"after {time.monotonic() - started:.2f}s: worker calls={calls!r}, "
        f"code={result.code}, hint={result.hint!r}, tested head={state.full_tested_head!r}\n"
        f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    )
    assert len(calls) == 1, details
    assert calls[0][:4] == (str(cargo), 'nextest', 'run', '--locked'), details
    if same_package:
        assert calls[0][4:] == ('-p', 'fixture'), details
    else:
        assert calls[0][4:] == (
            '-p', 'fixture', '-p', 'member', '-E',
            '(package(=fixture) & kind(test) & binary(=core) & test(=works)) | (package(=member))'), details
    assert result.ok is (outcome == 'pass'), details
    if outcome == 'missing':
        assert result.code == 'test_selector_matched_nothing', details
        assert 'tests/core/main.rs::works' in result.hint, details
        assert custom not in result.hint, details
    assert f'Rust selectors widened to whole-package scope: {custom}\n' in result.stderr, details
    assert custom in result.legs[0]['stderr'], details
    assert 'worker error' in result.stderr, details
    assert not result.full_suite_evidence and state.full_tested_head is None, details


@pytest.mark.asyncio
@pytest.mark.parametrize('case', ['outside', 'symlink', 'symlink_directory'])
async def test_nextest_selector_boundaries_refused_before_execution(tmp_path, monkeypatch, case):
    from mimir_cultivate.setup import rust_focused_test_suites

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    root = state.checkout_lease.path
    _nextest_fixture(root)
    binaries = tmp_path / 'bin'
    binaries.mkdir()
    cargo = binaries / 'cargo'
    cargo.write_text('#!/bin/sh\nexit 0\n')
    cargo.chmod(0o755)
    monkeypatch.setattr(repository, '_PATH', str(binaries) + ':' + repository._PATH)
    _configure_test_suites(tmp_path / 'home', state, test_suites=rust_focused_test_suites())
    if case == 'outside':
        selector, code = '../src/main.rs', 'test_selector_outside_checkout'
    elif case == 'symlink':
        (root / 'src/link.rs').symlink_to('main.rs')
        selector, code = 'src/link.rs', 'test_selector_symlink'
    else:
        (root / 'tests/linked').symlink_to('core', target_is_directory=True)
        selector, code = 'tests/linked/main.rs', 'test_selector_symlink'
    calls = []

    async def runner(*args, **kwargs):
        calls.append(args)
        pytest.fail('invalid selectors must not launch a worker')

    with pytest.raises(repository.ProjectTestRefusal) as error:
        await repository.RepoProjectTests(
            state, runner=runner, checkout_factory=_test_checkout_factory,
        ).execute(('tests/core/main.rs', selector))
    assert error.value.code == code
    assert not calls


@pytest.mark.asyncio
@pytest.mark.parametrize('selector,derived', [
    ('tests/native.rs::missing', False),
    ('src/native_records_borrowed_witness_tests.rs', True),
    ('src/lib.rs::native_records::borrowed_witness_tests::missing', False),
    ('crates/member/src/flat_tests.rs', True),
])
async def test_nextest_zero_match_diagnostic(tmp_path, monkeypatch, selector, derived):
    from mimir_cultivate.contained_execution import CollectedExecutionResult
    from mimir_cultivate.setup import rust_focused_test_suites

    _fake_compile_scheduler(monkeypatch)
    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    root = state.checkout_lease.path
    (root / 'Cargo.toml').write_text('[package]\nname = "fixture"\nversion = "0.1.0"\n')
    (root / 'tests/native.rs').write_text('')
    for directory in (root, root / 'crates/member'):
        (directory / 'src').mkdir(parents=True)
        (directory / 'src/lib.rs').write_text('')
        (directory / 'Cargo.toml').write_text('[package]\nname = "fixture"\nversion = "0.1.0"\n')
    (root / selector.partition('::')[0]).write_text('')
    binaries = tmp_path / 'bin'
    binaries.mkdir()
    cargo = binaries / 'cargo'
    cargo.write_text('#!/bin/sh\nexit 4\n')
    cargo.chmod(0o755)
    monkeypatch.setattr(repository, '_PATH', str(binaries) + ':' + repository._PATH)
    _configure_test_suites(tmp_path / 'home', state, test_suites=rust_focused_test_suites())

    async def runner(argv, *args, **kwargs):
        return CollectedExecutionResult(4, b'', b'0 tests run', False, False, 0, 0)

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ).execute((selector,))
    assert not result.ok and result.returncode == 4
    assert result.code == 'test_selector_matched_nothing'
    assert 'No tests matched the selectors' in result.stderr
    assert selector in result.stderr
    assert ('derived module path matched no tests' in result.stderr) is derived
    if derived:
        assert 'src/lib.rs::<module::path::test_name>' in result.stderr
        assert 'failing test names CI reports' in result.stderr


@pytest.mark.asyncio
@pytest.mark.parametrize('integration_node,runs', [
    ('architecture_view::works', True),
    ('works', True),
    ('architecture_view::works', False),
])
async def test_nextest_checks_each_selector_in_the_union(tmp_path, monkeypatch, integration_node, runs):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    _fake_compile_scheduler(monkeypatch)
    state = _focused_compile_fixture(tmp_path, monkeypatch)
    library = 'src/lib.rs::architecture_view::works'
    integration = 'tests/core/architecture_view.rs::' + integration_node
    calls = []

    async def runner(argv, capability, env, projections, **kwargs):
        calls.append(argv)
        assert env['NEXTEST_STATUS_LEVEL'] == 'pass'
        assert argv[argv.index('-E') + 1] == (
            '(package(=fixture) & kind(lib) & test(=architecture_view::works)) | '
            '(package(=fixture) & kind(test) & binary(=core) & test(=architecture_view::works))'
        )
        # A matching lib test cannot stand in for a skipped integration test
        # with the same name in a different target.
        stderr = b'        PASS [   0.001s] fixture architecture_view::works\n'
        if runs:
            stderr += b'  TRY 2 PASS [   0.001s] (  2/2) fixture::core architecture_view::works\n'
        else:
            stderr += b'        SKIP [          ] fixture::core architecture_view::works\n'
        return CollectedExecutionResult(0, b'', stderr, False, False, 0, 0)

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ).execute((library, integration))
    assert result.returncode == 0
    assert result.ok is runs
    assert result.command == calls[-1]
    assert [leg['command'] for leg in result.legs] == calls
    if runs:
        assert result.code == 'tests_passed'
    else:
        assert result.code == 'test_selector_matched_nothing'
        assert result.failed_leg == 'first'
        assert integration in result.hint and library not in result.hint
        assert len(result.legs) == 1
    assert not result.full_suite_evidence


@pytest.fixture
def nextest_match_state(tmp_path, monkeypatch):
    _fake_compile_scheduler(monkeypatch)
    return _focused_compile_fixture(tmp_path, monkeypatch)


@pytest.mark.asyncio
async def test_nextest_widened_selector_requires_pass_from_its_package(nextest_match_state):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = nextest_match_state
    root = state.checkout_lease.path
    member = root / 'crates/member'
    _nextest_fixture(member, name='member', declaration='[[test]]\nname = "custom"\npath = "custom.rs"\n')
    with (root / 'Cargo.toml').open('a') as manifest:
        manifest.write('[workspace]\nmembers = ["crates/member"]\n')
    (member / 'custom.rs').write_text('')
    matched = 'tests/core.rs'
    unmatched = 'crates/member/custom.rs'

    async def runner(argv, *args, **kwargs):
        assert argv[4:] == (
            '-p', 'fixture', '-p', 'member', '-E',
            '(package(=fixture) & kind(test) & binary(=core)) | (package(=member))',
        )
        return CollectedExecutionResult(
            0, b'', b'        PASS [   0.001s] fixture::core works\n', False, False, 0, 0,
        )

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ).execute((matched, unmatched))
    assert result.returncode == 0 and not result.ok
    assert result.code == 'test_selector_matched_nothing'
    assert result.hint == f'No tests matched the selectors: {unmatched}'


@pytest.mark.asyncio
async def test_nextest_file_only_selector_requires_pass_from_its_module(nextest_match_state):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = nextest_match_state
    matched = 'src/lib.rs::foo::other::works'
    unmatched = 'src/foo/bar.rs'
    module = state.checkout_lease.path / unmatched
    module.parent.mkdir()
    module.write_text('')

    async def runner(argv, *args, **kwargs):
        assert argv[4:] == (
            '-p', 'fixture', '-E',
            '(package(=fixture) & kind(lib) & test(=foo::other::works)) | '
            '(package(=fixture) & kind(lib) & test(/^foo::bar::/))',
        )
        return CollectedExecutionResult(
            0, b'', b'        PASS [   0.001s] fixture foo::other::works\n', False, False, 0, 0,
        )

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ).execute((matched, unmatched))
    assert result.returncode == 0 and not result.ok
    assert result.code == 'test_selector_matched_nothing'
    assert result.hint == f'No tests matched the selectors: {unmatched}'


@pytest.mark.asyncio
async def test_nextest_real_selection_and_zero_match(tmp_path, monkeypatch):
    """Exercise production argv assembly, not just a helper's expected strings.

    Passing raw paths to nextest again must make the positive controls fail.
    """
    import asyncio
    import shutil
    from mimir_cultivate.contained_execution import CollectedExecutionResult
    from mimir_cultivate.setup import rust_focused_test_suites

    cargo = shutil.which('cargo')
    if cargo is None:
        pytest.skip('cargo nextest is not installed')
    probe = await asyncio.create_subprocess_exec(
        cargo, 'nextest', '--version', stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    await asyncio.wait_for(probe.communicate(), 20)
    if probe.returncode != 0:
        pytest.skip('cargo nextest is not installed')
    _fake_compile_scheduler(monkeypatch)
    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    root = state.checkout_lease.path
    (root / 'Cargo.toml').write_text(
        '[package]\nname = "fixture"\nversion = "0.1.0"\nedition = "2021"\n'
        '[workspace]\nmembers = ["crates/member"]\n'
        '[[bin]]\nname = "tool"\npath = "src/bin/tool.rs"\n'
        '[[example]]\nname = "demo"\npath = "examples/demo.rs"\n')
    (root / 'src/bin').mkdir(parents=True)
    (root / 'src/bin/tool.rs').write_text('fn main() {}\n')
    (root / 'src/main.rs').write_text('fn main() {}\n#[test] fn selected() {}\n')
    (root / 'src/bin/plain.rs').write_text('fn main() {}\n#[test] fn selected() {}\n')
    (root / 'src/bin/worker').mkdir()
    (root / 'src/bin/worker/main.rs').write_text('fn main() {}\nmod nested;\n#[test] fn selected() {}\n')
    (root / 'src/bin/worker/nested.rs').write_text('#[test] fn selected() {}\n')
    (root / 'examples').mkdir()
    (root / 'examples/demo.rs').write_text('fn main() {}\n')
    (root / 'src/lib.rs').write_text(
        'mod records;\n#[path = "native_records_borrowed_witness_tests.rs"] mod native_records;\n')
    (root / 'src/native_records_borrowed_witness_tests.rs').write_text(
        'mod borrowed_witness_tests { #[test] fn checksum() {} }\n')
    (root / 'src/records.rs').write_text('#[test] fn selected() {}\n')
    (root / 'tests/native_records.rs').write_text('#[test] fn selected() {}\n')
    (root / 'tests/other.rs').write_text('#[test] fn unselected() { panic!("must not run"); }\n')
    (root / 'tests/core/nested').mkdir(parents=True)
    (root / 'tests/core/main.rs').write_text(
        'mod architecture_view;\nmod nested;\n#[test] fn selected() {}\n')
    (root / 'tests/core/architecture_view.rs').write_text('#[test] fn selected() {}\n')
    (root / 'tests/core/nested/mod.rs').write_text('mod deep;\n')
    (root / 'tests/core/nested/deep.rs').write_text('#[test] fn selected() {}\n')
    member = root / 'crates/member'
    (member / 'src').mkdir(parents=True)
    (member / 'Cargo.toml').write_text('[package]\nname = "actual-member"\nversion = "0.1.0"\n')
    (member / 'src/lib.rs').write_text('mod records;\n')
    (member / 'src/records.rs').write_text('#[test] fn selected() {}\n')
    (member / 'tests').mkdir()
    (member / 'tests/native_records.rs').write_text('#[test] fn selected() {}\n')
    # No external dependencies: a complete deterministic offline lockfile.
    (root / 'Cargo.lock').write_text(
        'version = 3\n[[package]]\nname = "fixture"\nversion = "0.1.0"\n'
        '[[package]]\nname = "actual-member"\nversion = "0.1.0"\n')
    suites = rust_focused_test_suites(sccache=False)
    suites[0]['legs'][0]['command'] = f'{cargo} nextest run --locked --offline --color never'
    suites[0]['legs'][0]['env'] = {}
    monkeypatch.setattr(repository, '_PATH', str(Path(cargo).parent) + ':' + repository._PATH)
    _configure_test_suites(tmp_path / 'home', state, test_suites=suites)

    async def runner(argv, capability, env, projections, **kwargs):
        process = await asyncio.create_subprocess_exec(
            *argv, cwd=capability.path, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(process.communicate(), 120)
        return CollectedExecutionResult(process.returncode, stdout, stderr, False, False, 0, 0)

    executor = repository.RepoProjectTests(state, runner=runner, checkout_factory=_test_checkout_factory)
    for selector in (
        'tests/native_records.rs', 'tests/native_records.rs::selected',
        'src/records.rs', 'src/records.rs::selected',
        'src/lib.rs::native_records::borrowed_witness_tests::checksum',
        'crates/member/tests/native_records.rs', 'crates/member/src/records.rs::selected',
        'tests/core/main.rs::selected', 'tests/core/architecture_view.rs::selected',
        'tests/core/architecture_view.rs::architecture_view::selected',
        'tests/core/nested/deep.rs::selected', 'src/main.rs', 'src/bin/plain.rs',
        'src/bin/worker/main.rs::selected', 'src/bin/worker/nested.rs::selected',
    ):
        result = await executor.execute((selector,), suite='focused')
        output = result.stdout + result.stderr
        assert result.ok, output
        assert '1 test run: 1 passed' in output, output
        assert 'unselected' not in output, output
    for selector in ('tests/core/main.rs', 'tests/core/architecture_view.rs', 'tests/core/nested/deep.rs'):
        result = await executor.execute((selector,), suite='focused')
        output = result.stdout + result.stderr
        assert result.ok and '3 tests run: 3 passed' in output, output
        assert 'unselected' not in output, output
    # Building only member packages must not drop the root in a mixed union;
    # selecting one package twice must still build it only once.
    for selectors in (
        ('tests/native_records.rs', 'crates/member/tests/native_records.rs',
         'crates/member/src/records.rs::selected'),
        ('crates/member/src/records.rs::selected', 'crates/member/tests/native_records.rs',
         'tests/native_records.rs'),
    ):
        result = await executor.execute(selectors, suite='focused')
        output = result.stdout + result.stderr
        assert result.ok, output
        assert '3 tests run: 3 passed' in output, output
        assert 'unselected' not in output, output
    result = await executor.execute(('tests/native_records.rs::missing',), suite='focused')
    assert not result.ok and result.returncode == 4 and result.code == 'test_selector_matched_nothing'
    assert 'No tests matched the selectors' in result.stderr
    matched = 'src/lib.rs::native_records::borrowed_witness_tests::checksum'
    missing = 'tests/core/architecture_view.rs::architecture_view::missing'
    result = await executor.execute((matched, missing), suite='focused')
    assert not result.ok and result.returncode == 0 and result.code == 'test_selector_matched_nothing'
    assert '1 test run: 1 passed' in result.stderr
    assert missing in result.hint and matched not in result.hint
    result = await executor.execute(('src/native_records_borrowed_witness_tests.rs',), suite='focused')
    assert not result.ok and result.returncode == 4
    assert 'derived module path matched no tests' in result.stderr
    assert 'src/lib.rs::<module::path::test_name>' in result.stderr
    # The explicit tool target cannot be guessed. Its whole package must run,
    # including the deliberately failing test outside the mappable selection.
    result = await executor.execute(
        ('crates/member/tests/native_records.rs::selected', 'src/bin/tool.rs'), suite='focused')
    assert not result.ok and result.code == 'tests_failed'
    assert 'unselected' in result.stdout + result.stderr
    assert 'Rust selectors widened to whole-package scope: src/bin/tool.rs' in result.stderr


@pytest.mark.parametrize("key,value", [
    ('GITHUB_TOKEN', 'credential'),
    ('RUSTUP_HOME', '../rustup'),
    ('CARGO_HOME', '/cache/../controller'),
    ('RUSTC_WRAPPER', '/arbitrary/wrapper'),
    ('SCCACHE_DIR', '/cache\ninjection'),
    ('SCCACHE_CACHE_SIZE', 'unbounded'),
])
def test_repo_test_rust_suite_environment_fails_closed(key, value):
    from mimir_cultivate.setup import rust_focused_test_suites

    suites = rust_focused_test_suites()
    suites[0]['legs'][0]['env'][key] = value
    with pytest.raises(ValueError):
        repository._parse_test_suites(suites, 'test_suites', './tools/verify')


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["create", "acquire", "recover", "rebind", "queue", "checkout"])
@pytest.mark.parametrize("fresh_scope", [False, True])
async def test_repo_test_pending_blocks_lease_lifecycle_without_mutation(
    tmp_path, monkeypatch, operation, fresh_scope,
):
    from mimir import repo_test_jobs
    from mimir_cultivate import forge
    from unittest.mock import AsyncMock

    _, _, _, state = _repo_scope_and_state(tmp_path)
    scope, lease = state.action_scope, state.checkout_lease
    auth = replace(_untainted_ifc_auth(), repo_review_state=state)
    home = tmp_path / "home"
    _configure_test_suites(home, state)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=False))
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    binding = SimpleNamespace(
        scope=scope, lease_identity=(str(lease.path), lease.recovery_id),
        queue_grants=object(),
    )
    queued = await registry.enqueue(
        repository=scope.canonical_repo, pull_request=scope.pr_number,
        head_sha=scope.observed_head_sha, suite="unit", selectors=(),
        channel_id=auth.channel_id, starting_turn_id="queue-turn", auth=auth,
        labels=auth.ifc_labels, run=AsyncMock(return_value={"ok": True}), grant_binding=binding,
    )
    job = registry.jobs[queued["job_id"]]
    candidate_scope = replace(scope, event_type="pr_synchronize") if fresh_scope else scope
    candidate_state = RepoReviewState(candidate_scope)
    preflight = AsyncMock()
    monkeypatch.setattr(forge, "remediation_checkout_preflight", preflight)
    before = (lease.path / repository._METADATA).read_bytes()
    try:
        with pytest.raises(repository.RepoTestPendingRefusal, match=job.job_id):
            if operation == "create":
                repository.create_pr_checkout_lease(
                    candidate_scope, owner=scope.principal, lease_root=lease.lease_root,
                )
            elif operation == "acquire":
                repository.acquire_pr_checkout_lease(
                    candidate_scope, owner=scope.principal, lease_root=lease.lease_root,
                )
            elif operation == "recover":
                repository.recover_pr_checkout_lease(
                    lease.path, candidate_scope, owner=scope.principal, lease_root=lease.lease_root,
                )
            elif operation == "rebind":
                repository._rebind_foreign_candidate(
                    lease, candidate_scope, head=scope.observed_head_sha, ttl=timedelta(hours=2),
                    review_state=candidate_state, runner=repository._default_runner,
                )
            elif operation == "queue":
                await repository._queue_repo_test(
                    registry, SimpleNamespace(context=auth), state, (), None,
                )
            else:
                repository.repo_checkout.func(
                    scope.canonical_repo, scope.pr_number, runtime=SimpleNamespace(context=auth),
                )
        assert (lease.path / repository._METADATA).read_bytes() == before
        assert state.checkout_lease is lease and not lease.revoked
        assert candidate_state.checkout_lease is None
        preflight.assert_not_called()
        # Non-lease reads retain their usual behavior during the reservation.
        monkeypatch.setattr(repository, "_state", lambda *_: state)
        from mimir.plugins.core import policy_scope

        with policy_scope(load_plugins(enable="cultivate").policy):
            assert repository.repo_status.func(
                scope.canonical_repo, scope.pr_number, runtime=SimpleNamespace(context=auth),
            )["ok"]
        with pytest.raises(repository.RepoTestPendingRefusal):
            repository._assert_pr_checkout_unreserved(
                scope.canonical_repo, scope.pr_number,
                continuation=SimpleNamespace(**vars(binding)),
            )
    finally:
        await job.task


@pytest.mark.asyncio
@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.parametrize("case", [
    "same", "other_grants", "other_turn", "other_selectors", "other_suite", "other_head",
    "local_same", "local_other_head",
])
async def test_repo_test_pending_dedup_requires_same_turn_and_request(tmp_path, monkeypatch, case):
    from mimir import repo_test_jobs
    from unittest.mock import AsyncMock

    # Checkout validation can yield to the job; keep it pending for this assertion.
    finish_job = asyncio.Event()

    async def run(_job):
        await finish_job.wait()
        return {"ok": True}

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    scope, lease = state.action_scope, state.checkout_lease
    queued_head = scope.observed_head_sha
    if case in {"local_same", "local_other_head"}:
        tools = repository.RepoGitTools(state)
        (lease.path / "tracked.txt").write_text("first local repair\n")
        assert tools.execute(repository.GitCommit(("tracked.txt",), "first local repair")).ok
        queued_head = _git(lease.path, "rev-parse", "HEAD")
        assert queued_head != scope.observed_head_sha
        if case == "local_other_head":
            (lease.path / "tracked.txt").write_text("second local repair\n")
            assert tools.execute(repository.GitCommit(("tracked.txt",), "second local repair")).ok
            assert _git(lease.path, "rev-parse", "HEAD") != queued_head
        # Local commits must not change the immutable forge-observed PR head.
        assert _git(lease.path, "ls-remote", "origin", scope.destination_ref).split()[0] == scope.observed_head_sha
    grants = object()
    auth = replace(_untainted_ifc_auth(), repo_review_state=state, scoped_pr_grants=grants)
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=False))
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    queued = await registry.enqueue(
        repository=scope.canonical_repo, pull_request=scope.pr_number,
        head_sha="b" * 40 if case == "other_head" else queued_head,
        suite="other" if case == "other_suite" else "python", selectors=(),
        channel_id=auth.channel_id, starting_turn_id="queue-turn", auth=auth,
        labels=auth.ifc_labels, run=run,
        grant_binding=SimpleNamespace(
            queue_grants=grants, lease_identity=(str(lease.path), lease.recovery_id),
        ),
    )
    turn = _ifc_turn(auth)
    turn.turn_id = "another-turn" if case == "other_turn" else "queue-turn"
    token = set_current_turn(turn)
    before = (lease.path / repository._METADATA).read_bytes()
    try:
        runtime = SimpleNamespace(context=replace(
            auth, scoped_pr_grants=object() if case == "other_grants" else grants,
        ))
        selectors = ("tests/test_changed.py",) if case == "other_selectors" else ()
        if case in {"same", "local_same"}:
            assert await repository._queue_repo_test(registry, runtime, state, selectors, None) == queued
        else:
            with pytest.raises(repository.RepoTestPendingRefusal, match=queued["job_id"]):
                await repository._queue_repo_test(registry, runtime, state, selectors, None)
        assert (lease.path / repository._METADATA).read_bytes() == before
        assert len(registry.jobs) == 1
    finally:
        reset_current_turn(token)
        finish_job.set()
        await registry.jobs[queued["job_id"]].task


@pytest.mark.asyncio
@pytest.mark.parametrize("reclamation", ["cleanup", "expired"])
async def test_repo_test_reservation_released_on_checkout_reclamation(tmp_path, monkeypatch, reclamation):
    from mimir import repo_test_jobs
    from unittest.mock import AsyncMock

    _, _, _, state = _repo_scope_and_state(tmp_path)
    scope, lease = state.action_scope, state.checkout_lease
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=False))
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    queued = await registry.enqueue(
        repository=scope.canonical_repo, pull_request=scope.pr_number,
        head_sha=scope.observed_head_sha, suite="unit", selectors=(),
        channel_id="jobs", starting_turn_id="queue-turn", auth=_untainted_ifc_auth(),
        labels=_untainted_ifc_auth().ifc_labels, run=AsyncMock(return_value={"ok": True}),
        grant_binding=SimpleNamespace(lease_identity=(str(lease.path), lease.recovery_id)),
    )
    job = registry.jobs[queued["job_id"]]
    await job.task
    assert registry.pending_for_scope(scope.canonical_repo, scope.pr_number) is job
    # A different PR can acquire while the original reservation is still live.
    other = replace(scope, pr_number=scope.pr_number + 1)
    other_lease = repository.create_pr_checkout_lease(
        other, owner=scope.principal, lease_root=lease.lease_root, ttl=timedelta(hours=4),
    )
    assert other_lease.is_active
    if reclamation == "cleanup":
        assert repository.cleanup_pr_checkout_lease(lease, review_state=state)
    else:
        [result] = repository.reclaim_expired_pr_checkout_leases(
            lease.lease_root, active_paths=set(), now=lease.expires_at + timedelta(seconds=1),
            event_logger=lambda *_args, **_kwargs: None,
        )
        assert result.reclaimed
    assert job.grant_binding is None
    assert registry.pending_for_scope(scope.canonical_repo, scope.pr_number) is None
    # The reclaimed PR can acquire again after release.
    assert other_lease.is_active
    replacement = repository.create_pr_checkout_lease(
        scope, owner=scope.principal, lease_root=lease.lease_root,
    )
    assert replacement.is_active


@pytest.mark.asyncio
@pytest.mark.parametrize("retained", [False, True], ids=["pr", "retained"])
@pytest.mark.parametrize("refusal", [
    "unknown_selector", "unavailable_suite", "ambiguous_suite", "missing_configuration",
])
async def test_repo_test_async_admission_refusal_continues_turn(
    tmp_path, monkeypatch, retained, refusal,
):
    from langchain_core.messages import AIMessage
    from langgraph.graph import END, START, MessagesState, StateGraph
    from langgraph.prebuilt import ToolNode
    from mimir import repo_test_jobs
    from mimir.access_control import begin_protected_result_capture, end_protected_result_capture
    from mimir.models import AuthContext
    from mimir_cultivate.policy import RetainedFactoryScope
    from unittest.mock import AsyncMock

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    scope = state.action_scope
    home = tmp_path / "home"
    _configure_test_suites(
        home, state, test_suites=_suite_declarations("python", "unit"),
    )
    monkeypatch.setattr(repository, "_state", lambda *args: state)
    retained_scope = None
    if retained:
        retained_scope = RetainedFactoryScope(
            issue_id=scope.pr_number, signature="signature", occurrence_id="occurrence",
            run_id="run", attempt=1, session="session", repository=scope.canonical_repo,
            branch="worklink/fix", sandbox=str(state.checkout_lease.path),
        )
        # Retained checkout validation normally crosses the executor boundary.
        # Keep command/selector validation real, without a live Worklink executor.
        monkeypatch.setattr(repository, "RepoGitTools", lambda **kwargs: SimpleNamespace(
            validated_checkout_root=lambda: state.checkout_lease.path.resolve(),
            _command=lambda args: SimpleNamespace(stdout=scope.observed_head_sha),
        ))
    auth = replace(
        _untainted_ifc_auth(), channel_id="repo-test-refusal",
        repo_review_state=state, retained_factory_scope=retained_scope,
    )
    delivered = AsyncMock(return_value=True)
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", delivered)
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    selectors = ("tests/test_missing.py",) if refusal == "unknown_selector" else ()
    suite = "missing" if refusal == "unavailable_suite" else "python"
    code = "test_selector_not_found"
    detail = "test selector was not found in checkout: tests/test_missing.py"
    if refusal in {"unavailable_suite", "ambiguous_suite"}:
        code = "test_suite_unavailable" if refusal == "unavailable_suite" else "test_suite_selection_refused"
        detail = "select exactly one declared test suite: python, unit"
        if refusal == "ambiguous_suite":
            suite = None
    elif refusal == "missing_configuration":
        monkeypatch.delenv("MIMIR_HOME")
        code, detail = "test_not_configured", "MIMIR_HOME is not configured"
    arguments = {
        "repository": scope.canonical_repo, "pull_request": scope.pr_number,
        "selectors": selectors, "suite": suite,
    }
    continued = []
    refusals = []

    def tool_error(exc: repository.ToolException) -> str:
        refusals.append(exc)
        return str(exc)

    def continue_turn(messages):
        continued.append(True)
        assert messages["messages"][-1].status == "error"
        return {"messages": [AIMessage(content="Recovered from tool refusal")]}

    graph = StateGraph(MessagesState, context_schema=AuthContext)
    # Match the production middleware's ToolException boundary. In particular,
    # raw ProjectTestRefusal/RuntimeError must escape and fail this regression.
    graph.add_node("tools", ToolNode([repository.repo_test], handle_tool_errors=tool_error))
    graph.add_node("continue", continue_turn)
    graph.add_edge(START, "tools")
    graph.add_edge("tools", "continue")
    graph.add_edge("continue", END)
    capture = begin_protected_result_capture()
    try:
        result = await graph.compile().ainvoke({"messages": [AIMessage(
            content="", tool_calls=[{"name": "repo_test", "args": arguments, "id": "refused"}],
        )]}, context=auth)
    finally:
        provenance = end_protected_result_capture(capture)
    message = result["messages"][-2]
    expected = (
        f"project test rejected ({code}): {detail}\n"
        + repository._remediation_test_guidance(code, scoped=bool(selectors))
    )
    assert message.status == "error"
    if refusal == "unavailable_suite":
        assert message.content.startswith(f"project test rejected ({code}): {detail};")
        assert "missing suite for requested lane 'missing'" in message.content
        assert "Not run locally (no suite)" in message.content
        assert "PR CI remains the validation surface" in message.content
        assert "repositories.yaml" in message.content
        assert "python, unit" in message.content
    else:
        assert message.content == expected
    assert len(refusals) == 1
    assert type(refusals[0]) is repository.ToolPolicyRefusal
    assert isinstance(refusals[0].__cause__, repository.ProjectTestRefusal)
    assert refusals[0].__cause__.execution_started is False
    assert continued == [True]
    assert provenance is None
    assert registry.jobs == {}
    assert not list(registry.directory.glob("*.json"))
    delivered.assert_not_called()
    assert state.full_tested_head is None


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["sync", "async_pr", "async_retained"])
@pytest.mark.parametrize("failure, policy_refusal", [
    ("pre_execution", True), ("post_execution", False),
    ("runtime", False), ("value", False),
    ("fixed", True), ("unrecognized_message", False),
    ("unrecognized_code", False), ("not_fixed", False), ("untyped_fixed", False),
])
async def test_repo_test_refusal_conversion_parity(
    tmp_path, monkeypatch, path, failure, policy_refusal,
):
    from langchain_core.tools import ToolException
    from mimir import repo_test_jobs
    from mimir.access_control import begin_protected_result_capture, end_protected_result_capture
    from mimir_cultivate.policy import RetainedFactoryScope
    from unittest.mock import AsyncMock, Mock

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    scope = state.action_scope
    if failure == "runtime":
        exc = RuntimeError("checkout unavailable")
    elif failure == "value":
        exc = ValueError("invalid checkout")
    elif failure == "untyped_fixed":
        exc = RuntimeError("project test command is invalid")
        exc.code = "test_config_invalid"
        exc.fixed_message = True
    else:
        exc = repository.ProjectTestRefusal(
            "other_code" if failure == "unrecognized_code" else "test_config_invalid",
            "unrecognized detail" if failure == "unrecognized_message"
            else "project test command is invalid",
            execution_started=failure != "pre_execution",
            fixed_message=failure in {"fixed", "unrecognized_message", "unrecognized_code"},
        )
    monkeypatch.setattr(repository, "_state", lambda *args: state)
    monkeypatch.setattr(repository, "RepoProjectTests", lambda *args: SimpleNamespace(
        execute=AsyncMock(side_effect=exc),
    ))
    queue = AsyncMock(side_effect=exc)
    monkeypatch.setattr(repository, "_queue_repo_test", queue)
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    publish = Mock()
    monkeypatch.setattr(repository, "_publish_attested_lease_result", publish)
    retained = None
    if path == "async_retained":
        retained = RetainedFactoryScope(
            issue_id=scope.pr_number, signature="signature", occurrence_id="occurrence",
            run_id="run", attempt=1, session="session", repository=scope.canonical_repo,
            branch="worklink/fix", sandbox=str(state.checkout_lease.path),
        )
    runtime = SimpleNamespace(context=replace(
        _untainted_ifc_auth(), channel_id=None if path == "sync" else "refusal-parity",
        retained_factory_scope=retained,
    ))
    selectors = ("tests/test_changed.py",)
    capture = begin_protected_result_capture()
    try:
        with pytest.raises(ToolException) as raised:
            await repository.repo_test.coroutine(
                scope.canonical_repo, scope.pr_number, selectors, runtime=runtime,
            )
    finally:
        provenance = end_protected_result_capture(capture)
    expected_type = repository.ToolPolicyRefusal if policy_refusal else ToolException
    assert type(raised.value) is expected_type
    assert raised.value.__cause__ is exc
    code = getattr(exc, "code", "project_test_failed")
    assert str(raised.value) == (
        f"project test rejected ({code}): {exc}\n"
        + repository._remediation_test_guidance(code, scoped=True)
    )
    assert provenance is None
    if path == "sync" and failure not in {"pre_execution", "fixed"}:
        publish.assert_called_once_with(runtime, state)
    else:
        publish.assert_not_called()
    assert queue.await_count == (0 if path == "sync" else 1)
    assert registry.jobs == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("head_move", [
    "none", "remote", "scope", "local", "superseded", "snapshot", "unanswered", "answered_later",
])
async def test_repo_test_async_head_binding(tmp_path, monkeypatch, head_move):
    from mimir import github_checks, repo_test_jobs
    from mimir.models import AuthContext
    from mimir_cultivate import forge
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    scope = state.action_scope
    initial_expiry = state.checkout_lease.expires_at
    head = scope.observed_head_sha
    events = []
    started, release = asyncio.Event(), asyncio.Event()

    async def complete(event):
        events.append(event)
        return True

    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", complete)
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    monkeypatch.setattr(repository, "_state", lambda *args: state)
    monkeypatch.setattr(forge, "_client", lambda scope: object())
    waits = []
    if head_move in {"unanswered", "answered_later"}:
        def request(method, url, **_):
            answered = head_move == "answered_later" and waits
            payload = {"number": scope.pr_number, "user": {"login": "author"}, "head": {
                "sha": head, "ref": scope.head_ref, "repo": {"full_name": scope.head_repo},
            }, "base": {"sha": "b" * 40, "ref": "main", "repo": {"full_name": scope.canonical_repo}}, "state": "open"}
            return SimpleNamespace(
                status_code=200 if answered else 503, headers={"Content-Type": "application/json"},
                close=lambda: None, iter_content=lambda chunk_size: [json.dumps(payload).encode()],
            )

        client = forge.GitHubForgeClient(token="token", session=SimpleNamespace(request=request))
        monkeypatch.setattr(forge, "_client", lambda scope: client)
        monkeypatch.setattr(github_checks, "_sleep", waits.append)
    else:
        monkeypatch.setattr(forge, "_live_pr_head", lambda *args: "b" * 40 if head_move == "remote" else head)
    monkeypatch.setattr(repository, "was_superseded_by_own_push", lambda *args: head_move == "superseded")
    real = repository.RepoProjectTests
    calls = []

    async def runner(argv, capability, env, projections, **kwargs):
        calls.append(argv)
        started.set()
        await release.wait()
        return CollectedExecutionResult(
            0, b"1 passed in 0.01s\n",
            _lease_start(kwargs["identifier"], repository.time.monotonic()),
            False, False, 0, 0,
        )

    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    runtime = SimpleNamespace(context=replace(
        _untainted_ifc_auth(), principal=scope.principal, channel_id="repo-test-async",
        repo_review_state=state,
    ))
    queued = await repository.repo_test.coroutine(scope.canonical_repo, scope.pr_number, runtime=runtime)
    assert queued["status"] == "queued" and queued["head_sha"] == head
    await started.wait()
    assert state.full_tested_head is None
    assert await repository.repo_test.coroutine(scope.canonical_repo, scope.pr_number, runtime=runtime) == queued
    job = registry.jobs[queued["job_id"]]
    assert job.record["snapshot"]["head_sha"] == head
    assert job.record["workers"]
    if head_move == "scope":
        object.__setattr__(scope, "observed_head_sha", "b" * 40)
    elif head_move == "local":
        object.__setattr__(state, "git_expected_head", "b" * 40)
    elif head_move == "snapshot":
        registry.save(job, snapshot={**job.record["snapshot"], "head_sha": "b" * 40})
    release.set()
    await job.task
    # This fixture has no scoped grant binding: test completion alone must not
    # renew checkout authority.
    assert job.grant_binding is None
    assert state.checkout_lease.expires_at == initial_expiry
    assert len(calls) == 2
    [event] = events
    data = json.loads(event.content)
    result = data["result"]
    assert event.trigger == "repo_test_complete"
    assert event.continuation_auth_context.repo_review_state is state
    assert event.channel_id == "repo-test-async"
    assert event.ifc_labels.sources[-1].resource_id == f"{scope.canonical_repo}#pull/{scope.pr_number}@{head}"
    assert "path" not in data["snapshot"]
    assert [leg["returncode"] for leg in result["legs"]] == [0, 0]
    if head_move in {"none", "answered_later"}:
        assert state.full_tested_head == head
        assert result["evidence"] is True
    else:
        assert state.full_tested_head is None
        assert result["evidence"] is False
        assert ("stale: head not confirmed by GitHub" if head_move == "unanswered" else
                "stale: head moved") in event.content
    unanswered = {(scope.canonical_repo, scope.pr_number): "http_503"} if head_move == "unanswered" else {}
    assert runtime.context.ifc_state.pr_trust_unanswered == unanswered
    assert waits == {"unanswered": [1.0, 3.0], "answered_later": [1.0]}.get(head_move, [])


@pytest.mark.asyncio
@pytest.mark.parametrize("mutation", ["commit", "cleanup", "reclaim", "cancel", "shutdown"])
async def test_repo_test_freezes_snapshot_before_queue_returns(tmp_path, monkeypatch, mutation):
    from unittest.mock import AsyncMock
    from mimir import repo_test_jobs
    from mimir.contained_snapshot import create_git_snapshot
    from mimir_cultivate import forge
    from mimir_cultivate.contained_execution import CollectedExecutionResult
    import shutil

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    lease, scope = state.checkout_lease, state.action_scope
    root = lease.path
    queued_head = _git(root, "rev-parse", "HEAD")
    (root / "tracked.txt").write_text("queue-time draft\n")
    frozen = tmp_path / "snapshot"
    calls, closed = [], []
    loop_thread = threading.get_ident()

    def checkout(source, **kwargs):
        assert threading.get_ident() != loop_thread
        # Snapshot copying must be protected from checkout reclamation.
        with ExitStack() as stack:
            fd = os.open(lease.lease_root, os.O_RDONLY)
            stack.callback(os.close, fd)
            with pytest.raises(BlockingIOError):
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        create_git_snapshot(source, frozen, scan_tracked_credentials=False)

        def close():
            assert threading.get_ident() != loop_thread
            closed.append(True)
            shutil.rmtree(frozen)

        return SimpleNamespace(path=frozen, capability=SimpleNamespace(path=frozen), close=close)

    async def runner(argv, capability, env, projections, **kwargs):
        calls.append(argv)
        assert capability.path == frozen
        assert _git(frozen, "rev-parse", "HEAD") == queued_head
        assert (frozen / "tracked.txt").read_text() == "queue-time draft\n"
        return CollectedExecutionResult(
            0, b"1 passed in 0.01s\n",
            _lease_start(kwargs["identifier"], repository.time.monotonic()),
            False, False, 0, 0,
        )

    real = repository.RepoProjectTests
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=checkout,
    ))
    monkeypatch.setattr(repository, "_state", lambda *args: state)
    monkeypatch.setattr(forge, "_client", lambda scope: object())
    monkeypatch.setattr(forge, "_live_pr_head", lambda *args: scope.observed_head_sha)
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    runtime = SimpleNamespace(context=replace(_untainted_ifc_auth(), channel_id="frozen-test"))
    if mutation == "reclaim":
        from mimir import access_control

        binding = access_control.RepoTestGrantBinding(
            scope, frozenset(), (str(root), lease.recovery_id),
            queued_head, scope.observed_head_sha, None, None,
        )
        monkeypatch.setattr(access_control, "bind_repo_test_grant", lambda *args, **kwargs: binding)
    queued = await repository.repo_test.coroutine(state.repo, state.pr_number, runtime=runtime)
    job = registry.jobs[queued["job_id"]]
    # No yield: mutation happens before the job's first instruction, not just
    # after a delayed worker has already copied the mutable checkout.
    assert not calls
    assert job.record["snapshot"]["head_sha"] == queued_head
    assert frozen.is_dir()
    # The root flock must not survive into the heavy-lease wait.
    fd = os.open(lease.lease_root, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        os.close(fd)
    if mutation == "commit":
        (root / "tracked.txt").write_text("later committed content\n")
        _git(root, "add", "tracked.txt")
        _git(root, "-c", "user.name=test", "-c", "user.email=test@example.test",
             "commit", "-m", "change after queue")
        object.__setattr__(state, "git_expected_head", _git(root, "rev-parse", "HEAD"))
        assert state.git_expected_head != queued_head
    elif mutation == "cleanup":
        result = repository.repo_cleanup.func(state.repo, state.pr_number, runtime=runtime)
        assert result["status"] == "cleaned" and not root.exists()
    elif mutation == "reclaim":
        shutil.rmtree(root)
        lease.revoke()
    elif mutation == "cancel":
        await registry.cancel(job.job_id)
    else:
        await registry.close()
    await asyncio.gather(job.task, return_exceptions=True)
    assert closed == [True] and not frozen.exists()
    if mutation in {"cancel", "shutdown"}:
        assert not calls
    else:
        assert job.record["status"] == "completed"
        assert job.record["result"]["code"] == "tests_passed"
        assert len(calls) == 2
        if mutation == "reclaim":
            assert job.grant_binding is None


@pytest.mark.asyncio
@pytest.mark.parametrize("head_changes_during_status", [False, True])
async def test_repo_test_queue_and_conflict_git_run_off_event_loop(tmp_path, monkeypatch, head_changes_during_status):
    from unittest.mock import AsyncMock
    from mimir import repo_test_jobs
    from mimir_cultivate import forge
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    _, _, scope, state = _repo_scope_and_state(tmp_path, event_type="pr_mergeability_conflicting")
    home = tmp_path / "home"
    _configure_worklink_test(home, "/usr/bin/true")
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_HEAVY_LOCK_FILE", _repo_test_lock_file(tmp_path))
    wrapper = _copy_lease_helpers(tmp_path / "pytest-guard")
    monkeypatch.setattr(repository, "PYTEST_GUARD_ROOT", str(wrapper.parent))
    monkeypatch.setattr(repository, "_state", lambda *_: state)
    monkeypatch.setattr(forge, "_client", lambda _: object())
    monkeypatch.setattr(forge, "_live_pr_head", lambda *_: scope.observed_head_sha)
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    runtime = SimpleNamespace(context=replace(_untainted_ifc_auth(), channel_id="conflict-git-thread"))
    turn = _ifc_turn(runtime.context)
    loop = asyncio.get_running_loop()
    loop_thread = threading.get_ident()
    status_checked = asyncio.Event()
    finish_status = threading.Event()
    status = ("status", "--porcelain", "--untracked-files=all")
    calls = []
    phase = "before_copy"
    command = repository.RepoGitTools._command
    executor = repository.RepoProjectTests

    def observe(git, args, **kwargs):
        calls.append((phase, args, threading.get_ident(), get_current_turn()))
        result = command(git, args, **kwargs)
        if head_changes_during_status and phase == "after_launch" and args == status:
            loop.call_soon_threadsafe(status_checked.set)
            assert finish_status.wait(HANG_GUARD_SECONDS)
        return result

    def checkout(source, **kwargs):
        nonlocal phase
        result = _test_checkout_factory(source, **kwargs)
        phase = "after_copy"
        return result

    async def runner(*args, **kwargs):
        nonlocal phase
        phase = "after_launch"
        return CollectedExecutionResult(
            0, b"1 passed\n", _lease_start(kwargs["identifier"], repository.time.monotonic()),
            False, False, 0, 0,
        )

    monkeypatch.setattr(repository.RepoGitTools, "_command", observe)
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: executor(
        state, runner=runner, checkout_factory=checkout,
    ))
    token = set_current_turn(turn)
    try:
        queued = await repository.repo_test.coroutine(state.repo, state.pr_number, runtime=runtime)
        job = registry.jobs[queued["job_id"]]
        if head_changes_during_status:
            try:
                await asyncio.wait_for(status_checked.wait(), HANG_GUARD_SECONDS)
                object.__setattr__(state, "git_expected_head", "b" * 40)
            finally:
                finish_status.set()
        await job.task
    finally:
        reset_current_turn(token)
    assert job.record["result"]["full_suite_evidence"] is not head_changes_during_status
    assert all(thread != loop_thread and ctx is turn for _, _, thread, ctx in calls)
    phases = {(stage, args) for stage, args, _, _ in calls}
    head = ("rev-parse", "--verify", "HEAD")
    assert {
        ("before_copy", ("rev-parse", "--absolute-git-dir")),
        ("before_copy", head), ("before_copy", status),
        ("after_copy", head), ("after_launch", head), ("after_launch", status),
    } <= phases


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["enqueue", "publication"])
@pytest.mark.parametrize("ending", ["completed", "turn_cancel", "operator_cancel"])
async def test_repo_test_receipt_fsync_off_event_loop_before_job_starts(tmp_path, monkeypatch, stage, ending):
    import shutil
    from unittest.mock import AsyncMock
    from mimir import access_control, repo_test_jobs
    from mimir.contained_snapshot import create_git_snapshot
    from mimir_cultivate import forge

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    scope, lease = state.action_scope, state.checkout_lease
    before = (lease.path / repository._METADATA).read_bytes()
    binding = access_control.RepoTestGrantBinding(
        scope, frozenset(), (str(lease.path), lease.recovery_id),
        state.git_expected_head, scope.observed_head_sha, None, None,
    )
    monkeypatch.setattr(access_control, "bind_repo_test_grant", lambda *_args, **_kwargs: binding)
    monkeypatch.setattr(repository, "_state", lambda *_: state)
    monkeypatch.setattr(forge, "_client", lambda _: object())
    monkeypatch.setattr(forge, "_live_pr_head", lambda *_: scope.observed_head_sha)
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    runtime = SimpleNamespace(context=replace(_untainted_ifc_auth(), channel_id="receipt-fsync"))
    snapshots = []
    executor = repository.RepoProjectTests
    entered_fsync = asyncio.Event()
    allow_fsync = threading.Event()
    loop = asyncio.get_running_loop()
    loop_thread = threading.get_ident()
    registry_dir = registry.directory.stat()
    fsync = os.fsync
    syncing = 0
    synced = []

    def hold_fsync(fd):
        nonlocal syncing
        if not os.path.samestat(os.fstat(fd), registry_dir):
            return fsync(fd)
        syncing += 1
        assert threading.get_ident() != loop_thread
        if syncing == (1 if stage == "enqueue" else 2):
            loop.call_soon_threadsafe(entered_fsync.set)
            assert allow_fsync.wait(HANG_GUARD_SECONDS)
        fsync(fd)
        synced.append(syncing)

    def checkout(source, **kwargs):
        path = tmp_path / "snapshot"
        create_git_snapshot(source, path, scan_tracked_credentials=False)
        snapshots.append(path)
        return SimpleNamespace(path=path, capability=SimpleNamespace(path=path), close=lambda: shutil.rmtree(path))

    async def execute(prepared, **kwargs):
        [job] = registry.jobs.values()
        receipt = json.loads((registry.directory / f"{job.job_id}.json").read_text())
        assert synced == [1, 2]
        assert receipt["status"] == "queued" and receipt["publication_pending"] is False
        return repository.ProjectTestResult(True, "tests_passed", 0)

    run = AsyncMock(side_effect=execute)
    monkeypatch.setattr(os, "fsync", hold_fsync)
    monkeypatch.setattr(executor, "execute_prepared", run)
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: executor(state, checkout_factory=checkout))
    call = asyncio.create_task(repository.repo_test.coroutine(state.repo, state.pr_number, runtime=runtime))
    stop = None
    try:
        await asyncio.wait_for(entered_fsync.wait(), HANG_GUARD_SECONDS)
        [job] = registry.jobs.values()
        assert registry.pending_for_scope(state.repo, state.pr_number) is job
        assert not call.done()
        run.assert_not_awaited()
        with pytest.raises(repository.ToolPolicyRefusal, match="has not published its queue receipt"):
            await repository.repo_test.coroutine(state.repo, state.pr_number, runtime=runtime)
        if ending == "turn_cancel":
            call.cancel()
            await asyncio.sleep(0)
            assert not call.done()
        elif ending == "operator_cancel":
            stop = asyncio.create_task(registry.cancel(job.job_id))
            await asyncio.sleep(0)
            assert not stop.done() and not call.done()
    finally:
        allow_fsync.set()
        await asyncio.gather(call, return_exceptions=True)
        if stop is not None:
            await stop

    if ending != "completed":
        if ending == "turn_cancel":
            assert call.cancelled()
        else:
            with pytest.raises(repository.ToolPolicyRefusal, match="cancelled before its queue receipt"):
                call.result()
        assert registry.pending_for_scope(state.repo, state.pr_number) is None
        run.assert_not_awaited()
        registry.on_complete.assert_not_awaited()
        if stage == "enqueue":
            assert not registry.jobs and not list(registry.directory.iterdir())
            assert (lease.path / repository._METADATA).read_bytes() == before
        else:
            assert job.task.done() and job.record["status"] == "cancelled"
            receipt = json.loads((registry.directory / f"{job.job_id}.json").read_text())
            assert receipt["publication_pending"] is True
    else:
        assert call.result()["job_id"] == job.job_id
        await job.task
        assert job.record["status"] == "completed", job.record["result"]
        run.assert_awaited_once()
    assert len(snapshots) == 1 and not snapshots[0].exists()
    fd = os.open(lease.lease_root, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        os.close(fd)


@pytest.mark.asyncio
async def test_cancelled_snapshot_cleanup_still_closes_the_local_slot():
    loop, closing, resume = asyncio.get_running_loop(), asyncio.Event(), threading.Event()
    slot = SimpleNamespace(close=Mock())

    def close():
        loop.call_soon_threadsafe(closing.set)
        assert resume.wait(HANG_GUARD_SECONDS)

    prepared = SimpleNamespace(
        checkout=SimpleNamespace(close=close), local_slot=slot, repository="o/r", issue=7,
    )
    task = asyncio.create_task(repository.RepoProjectTests.close_prepared(None, prepared))
    try:
        await asyncio.wait_for(closing.wait(), HANG_GUARD_SECONDS)
        task.cancel()
        await asyncio.sleep(0)
        slot.close.assert_not_called()
    finally:
        resume.set()
        await asyncio.gather(task, return_exceptions=True)
    assert task.cancelled()
    slot.close.assert_called_once_with()


@pytest.mark.asyncio
async def test_repo_test_rechecks_pending_jobs_after_the_grant_binding(tmp_path, monkeypatch):
    import shutil
    from unittest.mock import AsyncMock
    from mimir import access_control, repo_test_jobs
    from mimir.contained_snapshot import create_git_snapshot
    from mimir_cultivate import forge

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    scope, lease = state.action_scope, state.checkout_lease
    binding = access_control.RepoTestGrantBinding(
        scope, frozenset(), (str(lease.path), lease.recovery_id),
        state.git_expected_head, scope.observed_head_sha, None, None,
    )
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    other = SimpleNamespace(job_id="other-job", grant_binding=binding, completion_pending=False, record={
        "repository": state.repo, "pull_request": state.pr_number, "starting_turn_id": "another-turn",
        "key": ["another"], "status": "queued",
    })

    def bind(*_args, **_kwargs):
        # Another call queues its job while this one validates its grant.
        registry.jobs["other-job"] = other
        return binding

    def checkout(source, **_kwargs):
        path = tmp_path / "snapshot"
        create_git_snapshot(source, path, scan_tracked_credentials=False)
        return SimpleNamespace(path=path, capability=SimpleNamespace(path=path), close=lambda: shutil.rmtree(path))

    executor = repository.RepoProjectTests
    monkeypatch.setattr(access_control, "bind_repo_test_grant", bind)
    monkeypatch.setattr(repository, "_state", lambda *_: state)
    monkeypatch.setattr(forge, "_client", lambda _: object())
    monkeypatch.setattr(forge, "_live_pr_head", lambda *_: scope.observed_head_sha)
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: executor(state, checkout_factory=checkout))
    runtime = SimpleNamespace(context=replace(_untainted_ifc_auth(), channel_id="recheck-pending"))
    with pytest.raises(repository.RepoTestPendingRefusal):
        await repository.repo_test.coroutine(state.repo, state.pr_number, runtime=runtime)
    assert list(registry.jobs) == ["other-job"]
    assert not (tmp_path / "snapshot").exists()


@pytest.mark.asyncio
async def test_repo_test_cancelling_queue_publication_does_not_run_job(tmp_path, monkeypatch):
    from unittest.mock import AsyncMock

    from mimir import access_control, repo_test_jobs

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    lease, scope = state.checkout_lease, state.action_scope
    binding = access_control.RepoTestGrantBinding(
        scope, frozenset(), (str(lease.path), lease.recovery_id),
        state.git_expected_head, scope.observed_head_sha, None, None,
    )
    monkeypatch.setattr(access_control, "bind_repo_test_grant", lambda *args, **kwargs: binding)
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    monkeypatch.setattr(repository, "_state", lambda *_: state)
    runtime = SimpleNamespace(context=replace(_untainted_ifc_auth(), channel_id="cancel-publication"))
    runner = AsyncMock(side_effect=AssertionError("test execution started before queue publication"))
    real = repository.RepoProjectTests
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))

    publishing = asyncio.Event()
    release = threading.Event()
    loop = asyncio.get_running_loop()

    def publish(*_args):
        loop.call_soon_threadsafe(publishing.set)
        assert release.wait(timeout=10)

    monkeypatch.setattr(repository, "_publish_attested_lease_result", publish)
    call = asyncio.create_task(repository.repo_test.coroutine(state.repo, state.pr_number, runtime=runtime))
    try:
        await asyncio.wait_for(publishing.wait(), timeout=5)
        [job] = registry.jobs.values()
        assert job.record["status"] == "queued"
        assert registry.pending_for_scope(state.repo, state.pr_number) is job
        assert job.grant_binding is binding
        runner.assert_not_awaited()
        with pytest.raises(
            repository.ToolPolicyRefusal, match="a matching background test has not published its queue receipt",
        ):
            await asyncio.wait_for(
                repository.repo_test.coroutine(state.repo, state.pr_number, runtime=runtime), timeout=5,
            )
        assert not job.publication.done() and list(registry.jobs.values()) == [job]
    finally:
        call.cancel()
        release.set()
        await asyncio.gather(call, return_exceptions=True)
        await asyncio.gather(*(job.task for job in registry.jobs.values()))
    assert call.cancelled()
    assert job.record["status"] == "cancelled"
    runner.assert_not_awaited()
    registry.on_complete.assert_not_awaited()
    assert job.grant_binding is None
    assert registry.pending_for_scope(state.repo, state.pr_number, include_completions=True) is None
    recovered = repo_test_jobs.RepoTestJobRegistry(registry.directory, AsyncMock())
    await recovered.recover(AsyncMock())
    recovered.on_complete.assert_not_awaited()


@pytest.mark.asyncio
async def test_writable_repo_test_completion_waits_for_another_turn_off_loop(tmp_path, monkeypatch):
    from unittest.mock import AsyncMock

    from mimir import access_control, repo_test_jobs
    from mimir_cultivate import forge

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    lease, scope = state.checkout_lease, state.action_scope
    binding = access_control.RepoTestGrantBinding(
        scope, frozenset(), (str(lease.path), lease.recovery_id),
        state.git_expected_head, scope.observed_head_sha, None, None,
    )
    monkeypatch.setattr(access_control, "bind_repo_test_grant", lambda *args, **kwargs: binding)
    monkeypatch.setattr(repository, "_state", lambda *_: state)
    monkeypatch.setattr(forge, "_client", lambda scope: object())
    monkeypatch.setattr(forge, "_live_pr_head", lambda *args: state.git_expected_head)
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    runtime = SimpleNamespace(context=replace(_untainted_ifc_auth(), channel_id="completion-lock"))
    real = repository.RepoProjectTests
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, checkout_factory=_test_checkout_factory,
    ))
    finish = asyncio.Event()

    async def execute(*args, **kwargs):
        await finish.wait()
        return repository.ProjectTestResult(True, "tests_passed", 0)

    monkeypatch.setattr(real, "execute_prepared", execute)
    queued = await repository.repo_test.coroutine(state.repo, state.pr_number, runtime=runtime)
    job = registry.jobs[queued["job_id"]]

    loop = asyncio.get_running_loop()
    loop_thread = threading.get_ident()
    waiting_for_lock = asyncio.Event()
    flock = fcntl.flock

    def observe_lock(fd, operation):
        if operation == fcntl.LOCK_SH:
            assert threading.get_ident() != loop_thread, "completion blocked the loop acquiring the root lock"
            loop.call_soon_threadsafe(waiting_for_lock.set)
        return flock(fd, operation)

    fd = os.open(lease.lease_root, os.O_RDONLY)
    try:
        flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        monkeypatch.setattr(fcntl, "flock", observe_lock)
        finish.set()
        await asyncio.wait_for(waiting_for_lock.wait(), timeout=5)
        assert not job.task.done()
    finally:
        os.close(fd)  # The other turn would release the lock on this same loop.
        finish.set()
        await asyncio.wait_for(job.task, timeout=5)
    assert job.record["result"]["evidence"] is True
    registry.on_complete.assert_awaited_once()


@pytest.mark.asyncio
async def test_repo_test_background_failure_detail_reaches_event_and_record(tmp_path, monkeypatch):
    from unittest.mock import AsyncMock
    from mimir import repo_test_jobs

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    events = AsyncMock()
    monkeypatch.setattr(repository, "safe_log_event", events)
    real = repository.RepoProjectTests

    async def runner(*args, **kwargs):
        raise RuntimeError("/private/controller: repository output must not escape")

    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    queued = await repository._queue_repo_test(
        registry, SimpleNamespace(context=_untainted_ifc_auth()), state, (), None,
    )
    job = registry.jobs[queued["job_id"]]
    await job.task
    assert job.record["status"] == "failed"
    assert job.record["result"]["detail"] == "other:RuntimeError"
    assert job.record["result"]["code"] == "test_containment_unavailable"
    assert events.call_args.kwargs["detail"] == "other:RuntimeError"
    assert "/private" not in str(events.call_args)
    assert "/private" not in registry.on_complete.call_args.args[0].content


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel", [False, True])
async def test_repo_test_focused_background_queue_position_and_retirement(
    tmp_path, monkeypatch, cancel,
):
    from unittest.mock import AsyncMock
    from mimir import repo_test_jobs
    from mimir_cultivate.worklink import jobs
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    _fake_compile_scheduler(monkeypatch)
    state = _focused_compile_fixture(tmp_path, monkeypatch)
    entered = []

    async def runner(*args, **kwargs):
        entered.append(True)
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-c", "import os, signal; os.kill(os.getpid(), signal.SIGKILL)",
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await process.communicate()
        return CollectedExecutionResult(process.returncode, stdout, stderr, False, False, 0, 0)

    real = repository.RepoProjectTests
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    started = time.monotonic()
    occupying = queued = job = None
    step = "occupying the scheduler"
    try:
        occupying = jobs.LocalJobSlot(jobs.local_job_key(), "large")
        assert occupying.poll()
        step = "queuing the background job"
        queued = await repository._queue_repo_test(
            registry, SimpleNamespace(context=_untainted_ifc_auth()), state, ("tests/core.rs",), None,
        )
        assert queued["status"] == "queued"
        assert queued["queue_position"] == 1 and queued["tier"] == "medium"
        job = registry.jobs[queued["job_id"]]
        assert not entered
        assert job.record["queue_position"] == 1
        if cancel:
            step = "cancelling the queued job"
            async with asyncio.timeout(HANG_GUARD_SECONDS):
                await registry.cancel(job.job_id)
            assert not entered
            assert job.record["status"] == "cancelled"
        else:
            step = "waiting for the job to report SIGKILL"
            occupying.close()
            await asyncio.wait_for(job.task, HANG_GUARD_SECONDS)
            assert entered == [True]
            assert job.record["result"]["code"] == "test_killed"
            assert job.record["result"]["signal"] == "SIGKILL"
            assert not job.record["result"]["evidence"]
            assert "memory pressure" in registry.on_complete.call_args.args[0].content
        occupying.close()
        step = "reacquiring both slots after retirement"
        probe = jobs.LocalJobSlot(jobs.local_job_key(), "large")
        try:
            await asyncio.wait_for(probe.acquire(), HANG_GUARD_SECONDS)
        finally:
            probe.close()
    except (AssertionError, OSError, ValueError, repository.ProjectTestRefusal) as exc:
        exc.add_note(
            f"{step} after {time.monotonic() - started:.2f}s; worker entered={entered!r}, "
            f"queue response={queued!r}, job record={job.record if job else None!r}"
        )
        raise
    finally:
        if occupying is not None:
            occupying.close()
        await registry.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("host_held", [False, True])
async def test_repo_test_retained_freezes_under_effect_lease(tmp_path, monkeypatch, host_held):
    from contextlib import contextmanager, nullcontext
    from unittest.mock import AsyncMock
    from mimir import access_control, repo_test_jobs
    from mimir_cultivate.policy import RetainedFactoryScope
    from mimir_cultivate.worklink import retained_scope
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch, wrapper=False)
    installed_wrapper = _copy_lease_helpers(Path(repository.PYTEST_GUARD_ROOT))
    root = state.checkout_lease.path
    scope = RetainedFactoryScope(
        issue_id=state.pr_number, signature="signature", occurrence_id="occurrence",
        run_id="run", attempt=1, session="session", repository=state.repo,
        branch="worklink/fix", sandbox=str(root),
    )
    held = []
    closed = []

    @contextmanager
    def effect_lease(*args):
        held.append(True)
        try:
            yield SimpleNamespace(scope=scope)
        finally:
            held.pop()

    monkeypatch.setattr(retained_scope, "retained_factory_effect_lease", effect_lease)
    monkeypatch.setattr(access_control, "retained_invocation_lease_active", lambda *args: host_held)
    monkeypatch.setattr(repository, "RepoGitTools", lambda **kwargs: SimpleNamespace(
        validated_checkout_root=lambda: root,
        _current_head=lambda: state.git_expected_head,
    ))

    def checkout(source, **kwargs):
        assert held == [True]
        assert kwargs["excluded_prefixes"] == (b".factory",)
        assert kwargs["source_git_runner"] is repository.retained_factory_subprocess_runner
        assert kwargs["bundle_provider"] is repository.retained_factory_snapshot_bundle
        return SimpleNamespace(
            path=source, capability=SimpleNamespace(path=source), close=lambda: closed.append(True),
        )

    async def runner(argv, *args, **kwargs):
        assert not held
        assert argv[:2] == ("sh", str(installed_wrapper))
        return CollectedExecutionResult(
            0, b"", _lease_start(kwargs["identifier"], time.monotonic()), False, False, 0, 0,
        )

    real = repository.RepoProjectTests
    monkeypatch.setattr(repository, "RepoProjectTests", lambda **kwargs: real(
        **kwargs, runner=runner, checkout_factory=checkout,
    ))
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    with effect_lease() if host_held else nullcontext():
        queued = await repository._queue_repo_test(
            registry, SimpleNamespace(context=_untainted_ifc_auth()), scope, (), None,
        )
    assert not held
    job = registry.jobs[queued["job_id"]]
    assert job.record["snapshot"]["head_sha"] == state.git_expected_head
    await job.task
    assert job.record["result"]["code"] == "tests_passed"
    assert job.record["result"]["evidence"] is False
    assert closed == [True]


@pytest.mark.asyncio
@pytest.mark.parametrize("failure, detail, code", [
    (FileNotFoundError("/private/checkout"), "checkout_missing", "test_snapshot_unavailable"),
    (repository.ContainedSnapshotError("/private/checkout"), "other:ContainedSnapshotError",
     "test_snapshot_unavailable"),
    (SnapshotSourceChanged("/private/checkout"), "tree_changed_during_copy",
     "test_snapshot_unavailable"),
    (SnapshotUnreadableEntry(), "snapshot_unreadable_entry", "test_snapshot_unavailable"),
    (PermissionError(13, "denied", "/private/checkout"), "snapshot_unreadable_entry",
     "test_snapshot_unavailable"),
    (PermissionError(1, "denied", "/private/checkout"), "snapshot_unreadable_entry",
     "test_snapshot_unavailable"),
    (repository.SnapshotCredentialsRefused(), "other:SnapshotCredentialsRefused",
     "test_snapshot_credentials_refused"),
    (repository.SnapshotEmbeddedRepository(), "other:SnapshotEmbeddedRepository",
     "test_snapshot_embedded_repository"),
])
async def test_repo_test_queue_snapshot_refusal_is_immediate(
    tmp_path, monkeypatch, failure, detail, code,
):
    from unittest.mock import AsyncMock
    from mimir import repo_test_jobs

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    events = AsyncMock()
    monkeypatch.setattr(repository, "safe_log_event", events)
    monkeypatch.setattr(repository, "_state", lambda *args: state)
    real = repository.RepoProjectTests

    def checkout(*args, **kwargs):
        raise failure

    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, checkout_factory=checkout,
    ))
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock())
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    runtime = SimpleNamespace(context=replace(_untainted_ifc_auth(), channel_id="frozen-test"))
    with pytest.raises(repository.ToolPolicyRefusal, match=code) as refusal:
        await repository.repo_test.coroutine(state.repo, state.pr_number, runtime=runtime)
    cause = refusal.value.__cause__
    assert isinstance(cause, repository.ProjectTestRefusal)
    assert not cause.execution_started
    assert cause.detail == detail
    assert registry.jobs == {} and not list(registry.directory.glob("rt_*.json"))
    events.assert_awaited_once()
    assert events.call_args.args == ("repo_test_containment_refused",)
    assert events.call_args.kwargs["detail"] == detail
    assert "/private" not in str(events.call_args)
    assert "/private" not in str(refusal.value)


@pytest.mark.asyncio
async def test_repo_test_runs_with_ignored_venv_in_lease(tmp_path, monkeypatch):
    from mimir_cultivate.contained_execution import CollectedExecutionResult
    from mimir_cultivate.worklink.worker_client import WorkerClient
    from tests.test_contained_checkout import _roots

    _origin, _source, _scope, state = _repo_scope_and_state(tmp_path)
    lease = state.checkout_lease.path
    (lease / ".gitignore").write_text(".venv/\n")
    python = lease / ".venv/bin/python"
    python.parent.mkdir(parents=True)
    python.symlink_to("/usr/local/bin/python3")
    (python.parent / "activate").write_text("# activation script\n")
    home = tmp_path / "home"
    _configure_worklink_test(home)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    _roots(tmp_path, monkeypatch)
    monkeypatch.setattr(WorkerClient, "close_repo_test", lambda *args, **kwargs: None)

    async def runner(argv, capability, *args, **kwargs):
        assert not (capability.path / ".venv").exists()
        assert (capability.path / "tracked.txt").is_file()
        return CollectedExecutionResult(0, b"ok", b"", False, False, 0, 0)

    result = await repository.RepoProjectTests(state, runner=runner).execute()

    assert result.ok and result.stdout == "ok"
    assert os.readlink(python) == "/usr/local/bin/python3"


@pytest.mark.asyncio
async def test_repo_test_snapshot_uses_configured_build_output_dirs(tmp_path, monkeypatch):
    import yaml
    from mimir.contained_snapshot import create_git_snapshot

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    root = state.checkout_lease.path
    inventory_path = tmp_path / "home" / "repositories.yaml"
    inventory = yaml.safe_load(inventory_path.read_text())
    inventory["repositories"][0]["build_output_dirs"] = ["dist"]
    inventory_path.write_text(yaml.safe_dump(inventory))
    (root / ".gitignore").write_text("/dist/\n")
    (root / "dist").mkdir()
    (root / "dist/credentials.json").write_text("SERVICE_TOKEN=compiled-artifact\n")
    destination = tmp_path / "snapshot"

    def checkout(source, **kwargs):
        assert kwargs.pop("build_output_dirs") == (b"dist",)
        assert kwargs.pop("shared_execution") is True
        kwargs.pop("scope_id")
        kwargs.pop("pr_number")
        create_git_snapshot(
            source, destination, build_output_dirs=(b"dist",), scan_tracked_credentials=False, **kwargs,
        )
        return SimpleNamespace(path=destination, close=lambda: None)

    prepared = await repository.RepoProjectTests(state, checkout_factory=checkout).prepare()
    try:
        assert not (prepared.checkout.path / "dist").exists()
        assert (prepared.checkout.path / "tracked.txt").exists()
    finally:
        prepared.checkout.close()


@pytest.mark.asyncio
async def test_repo_test_queue_refuses_head_moved_during_snapshot(tmp_path, monkeypatch):
    from unittest.mock import AsyncMock
    from mimir import repo_test_jobs

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    root = state.checkout_lease.path
    closed = []
    real = repository.RepoProjectTests

    def checkout(source, **kwargs):
        # A broken/non-cooperating source mutator must not mislabel evidence.
        (root / "tracked.txt").write_text("concurrent commit\n")
        _git(root, "add", "tracked.txt")
        _git(root, "-c", "user.name=test", "-c", "user.email=test@example.test",
             "commit", "-m", "during copy")
        return SimpleNamespace(path=source, close=lambda: closed.append(True))

    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, checkout_factory=checkout,
    ))
    events = AsyncMock()
    monkeypatch.setattr(repository, "safe_log_event", events)
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock())
    with pytest.raises(repository.ProjectTestRefusal) as refusal:
        await repository._queue_repo_test(
            registry, SimpleNamespace(context=_untainted_ifc_auth()), state, (), None,
        )
    assert refusal.value.detail == "head_moved"
    assert not refusal.value.execution_started
    assert events.call_args.kwargs["detail"] == "head_moved"
    assert registry.jobs == {} and closed == [True]


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["selectors", "grants", "turn", "identical"])
async def test_repo_test_snapshot_io_rechecks_pending_reservation(tmp_path, monkeypatch, case):
    from unittest.mock import AsyncMock
    from mimir import access_control, repo_test_jobs

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    scope, lease = state.action_scope, state.checkout_lease
    auth = _untainted_ifc_auth()
    binding = access_control.RepoTestGrantBinding(
        scope, frozenset(), (str(lease.path), lease.recovery_id),
        state.git_expected_head, scope.observed_head_sha, None, auth.scoped_pr_grants,
    )
    monkeypatch.setattr(access_control, "bind_repo_test_grant", lambda *args, **kwargs: binding)
    entered = [asyncio.Event(), asyncio.Event()]
    release = [threading.Event(), threading.Event()]
    copies, closed = [], []
    loop = asyncio.get_running_loop()

    def checkout(source, **kwargs):
        index = len(copies)
        copies.append(index)
        loop.call_soon_threadsafe(entered[index].set)
        assert release[index].wait(5)
        return SimpleNamespace(path=source, close=lambda: closed.append(index))

    real = repository.RepoProjectTests
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, checkout_factory=checkout,
    ))
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock())
    # Keep the published job pending without launching a real contained worker.
    run_job = registry._run
    async def wait_for_cancel(job, run):
        await asyncio.Event().wait()
    monkeypatch.setattr(registry, "_run", wait_for_cancel)
    runtime = SimpleNamespace(context=auth)
    turn = _ifc_turn(auth)
    turn.turn_id = "first"
    token = set_current_turn(turn)
    try:
        first = asyncio.create_task(repository._queue_repo_test(registry, runtime, state, (), None))
    finally:
        reset_current_turn(token)
    second = None
    try:
        await asyncio.wait_for(entered[0].wait(), 5)
        second_auth = replace(auth, scoped_pr_grants=object()) if case == "grants" else auth
        second_turn = _ifc_turn(second_auth)
        second_turn.turn_id = "second" if case == "turn" else "first"
        token = set_current_turn(second_turn)
        try:
            second = asyncio.create_task(repository._queue_repo_test(
                registry, SimpleNamespace(context=second_auth), state,
                ("tests/test_changed.py",) if case == "selectors" else (), None,
            ))
        finally:
            reset_current_turn(token)
        await asyncio.wait_for(entered[1].wait(), 5)
        release[0].set()
        queued = await first
        release[1].set()
        if case == "identical":
            assert await second == queued
        else:
            with pytest.raises(repository.RepoTestPendingRefusal, match=queued["job_id"]):
                await second
        assert len(registry.jobs) == 1
        assert closed == [1]
    finally:
        for signal in release:
            signal.set()
        await asyncio.gather(*(task for task in (first, second) if task), return_exceptions=True)
        monkeypatch.setattr(registry, "_run", run_job)
        await registry.close()
    assert sorted(closed) == [0, 1]


@pytest.mark.asyncio
async def test_repo_test_missing_live_conflict_tree_is_not_publication_evidence(tmp_path, monkeypatch):
    import shutil
    from mimir.contained_snapshot import create_git_snapshot
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    _, _, _, state = _repo_scope_and_state(tmp_path, event_type="pr_mergeability_conflicting")
    root = state.checkout_lease.path
    home = tmp_path / "home"
    _configure_worklink_test(home, "/usr/bin/true")
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE", raising=False)
    frozen = tmp_path / "snapshot"

    def checkout(source, **kwargs):
        create_git_snapshot(source, frozen)
        return SimpleNamespace(
            path=frozen, capability=SimpleNamespace(path=frozen), close=lambda: shutil.rmtree(frozen),
        )

    async def runner(*args, **kwargs):
        shutil.rmtree(root)
        return CollectedExecutionResult(0, b"", b"", False, False, 0, 0)

    executor = repository.RepoProjectTests(state, runner=runner, checkout_factory=checkout)
    prepared = await executor.prepare()
    assert prepared.clean_snapshot  # Isolate the post-run live-tree refusal.
    result = await executor.execute_prepared(prepared, record_evidence=False)
    assert result.code == "tests_passed" and not result.full_suite_evidence
    assert state.full_tested_head is None


@pytest.mark.asyncio
@pytest.mark.parametrize("case", [
    "green", "single_leg", "head_moved", "selectors", "non_default", "dirty",
    "dirty_then_clean", "dirty_after", "git_head", "missing_leg", "failed_leg",
    "remerge_green", "remerge_stale",
])
@pytest.mark.usefixtures("repository_git_policy")
async def test_repo_test_completion_followup_push_gate(tmp_path, monkeypatch, case):
    """Real job -> completion routing -> turn auth -> registry -> repo_push gate.

    Prove the full-suite gate for conflict resolution and the focused-test gate
    after a clean re-merge, including a stale focused result.
    Neither state resolution, evidence recording nor the push gate is mocked.
    """
    from mimir import agent as agent_module, repo_test_jobs
    from mimir.agent import Agent, _create_turn_auth_context
    from mimir_cultivate import forge
    from mimir_cultivate.contained_execution import CollectedExecutionResult
    from unittest.mock import AsyncMock

    from tests.test_repo_tools import (
        _advance_main, _two_sided_conflict_tools, _conflict_commit_evidence,
    )

    remerged = case.startswith("remerge_")
    if remerged:
        _, source, scope, state = _repo_scope_and_state(tmp_path)
        tip = _advance_main(source, "during-repair.txt")
        assert repository.RepoGitTools(state).execute(repository.GitPush()).code == "base_remerged"
        assert _git(state.checkout_lease.path, "rev-parse", "HEAD^2") == tip
    else:
        _, scope, state, tools = _two_sided_conflict_tools(tmp_path)
        with pytest.raises(repository.GitRefusal, match="merge conflict"):
            tools.execute(repository.GitMerge())
        root = state.checkout_lease.path
        (root / "tracked.txt").write_text("base property\nhead property\n")
        tools.execute(repository.GitStage(("tracked.txt",)))
        tools.execute(repository.GitCommit(
            ("tracked.txt", "base-test", "head-test", "suite"), "resolve merge",
            _conflict_commit_evidence(),
        ))
    root = state.checkout_lease.path
    head = state.git_expected_head
    assert head != scope.observed_head_sha
    home = tmp_path / "home"
    legs = [{"name": "primary", "command": "/usr/bin/true"}]
    if case != "single_leg":
        legs.append({"name": "other-environment", "command": "/usr/bin/true",
                     "env": {"MIMIR_PLUGINS": "other"}})
    _configure_test_suites(home, state, test_suites=[
        {"name": "python", "default": True, "legs": legs},
        {"name": "other", "command": "/usr/bin/true"},
    ])
    # Keep the fake host lock outside the controller home even when pytest's
    # base temp directory lives under the Worklink session's inherited HOME.
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_HEAVY_LOCK_FILE", str(tmp_path / "heavy.lock"))
    installed_wrapper = _copy_lease_helpers(tmp_path.resolve() / "pytest-guard")
    monkeypatch.setattr(repository, "PYTEST_GUARD_ROOT", str(installed_wrapper.parent))
    clean = (root / "tracked.txt").read_text()
    if case in {"dirty", "dirty_then_clean"}:
        (root / "tracked.txt").write_text(clean + "untested edit\n")
    auth = replace(
        _untainted_ifc_auth(), principal=scope.principal,
        channel_id="repo-test-push-gate", enforcement_enabled=False,
        repo_pr_scope_registry=RepoPRScopeRegistry((state,)),
    )
    owner = SimpleNamespace(
        _shell_jobs=SimpleNamespace(get=lambda _: None),
        _dispatcher=SimpleNamespace(enqueue=AsyncMock(return_value=True)),
        _shell_completion_batch_seconds=0,
    )
    monkeypatch.setattr(agent_module, "log_event", AsyncMock())

    async def complete(event):
        return await Agent._on_repo_test_complete(owner, event)

    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", complete)
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    monkeypatch.setattr(forge, "_client", lambda scope: object())
    # The verified-push ledger is process-global: another case's successful
    # push of this same fixture head would mark it superseded and refuse every
    # later push for that reason instead of the guard each case exercises.
    monkeypatch.setattr(repository, "_ancestral_verified_pushes", type(repository._ancestral_verified_pushes)())
    live = {"head": scope.observed_head_sha}
    monkeypatch.setattr(forge, "_live_pr_head", lambda *args: live["head"])
    started, release = asyncio.Event(), asyncio.Event()
    real = repository.RepoProjectTests
    calls = []

    async def runner(*args, **kwargs):
        calls.append(args)
        started.set()
        await release.wait()
        if case == "dirty_then_clean":
            (root / "tracked.txt").write_text(clean)
        elif case == "dirty_after":
            (root / "tracked.txt").write_text(clean + "new edit\n")
        elif case == "git_head" and len(calls) == 1:
            tree = _git(root, "rev-parse", "HEAD^{tree}")
            advanced = _git(root, "-c", "user.name=test", "-c", "user.email=test@example.test",
                            "commit-tree", tree, "-p", "HEAD", "-m", "concurrent commit")
            _git(root, "update-ref", scope.destination_ref, advanced)
        return CollectedExecutionResult(
            1 if case == "failed_leg" and len(calls) == 2 else 0,
            b"1 passed in 0.01s\n", _lease_start(kwargs["identifier"], time.monotonic()),
            False, False, 0, 0,
        )

    if case == "missing_leg":
        # Simulate an executor skipping a configured leg; all commands actually
        # launched still succeed. Qualification must check complete coverage.
        real_zip = zip
        def skip_leg(*items):
            rows = real_zip(*items)
            # The execution loop includes each leg's widening diagnostics.
            return iter(list(rows)[:1]) if len(items) == 4 else rows
        monkeypatch.setattr(repository, "zip", skip_leg, raising=False)
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    # This is a gate test, not a passing-tests-with-stale-marker test.
    with pytest.raises(repository.ToolPolicyRefusal, match="test_suite_unavailable"):
        await repository.repo_test.coroutine(
            scope.canonical_repo, scope.pr_number, suite="browser",
            runtime=SimpleNamespace(context=auth),
        )
    if remerged:
        assert repository.repo_push.func(
            scope.canonical_repo, scope.pr_number, runtime=SimpleNamespace(context=auth),
        )["code"] == "base_remerge_tests_required"
    else:
        with pytest.raises(repository.ToolException, match=r"\[full_test_required\]"):
            repository.repo_push.func(scope.canonical_repo, scope.pr_number,
                                      runtime=SimpleNamespace(context=auth))
    queued = await repository.repo_test.coroutine(
        scope.canonical_repo, scope.pr_number,
        selectors=("tracked.txt",) if remerged or case == "selectors" else (),
        suite="other" if case == "non_default" else "python",
        runtime=SimpleNamespace(context=auth),
    )
    job = registry.jobs[queued["job_id"]]
    start_waiter = asyncio.create_task(started.wait())
    await asyncio.wait((start_waiter, job.task), return_when=asyncio.FIRST_COMPLETED)
    if not started.is_set():
        start_waiter.cancel()
        await asyncio.gather(start_waiter, return_exceptions=True)
        assert started.is_set(), job.record["result"]
    stale = case in {"head_moved", "remerge_stale"}
    if stale:
        live["head"] = "b" * 40
    release.set()
    await job.task
    owner._dispatcher.enqueue.assert_awaited_once()
    event = owner._dispatcher.enqueue.call_args.args[0]
    assert event.trigger == "repo_test_complete"
    result = job.record["result"]
    assert result["ok"] is (case != "failed_leg")
    qualifies = case in {"green", "single_leg"}
    assert result["full_suite_evidence"] is (qualifies or case == "head_moved")
    assert result["remerge_test_evidence"] is remerged
    if case == "git_head":
        # Restore the independent checkout identity after proving qualification
        # refused the changed real HEAD, so the push reaches the full-test gate.
        _git(root, "update-ref", scope.destination_ref, head)
    assert len(result["legs"]) == (1 if case in {"single_leg", "missing_leg", "non_default"} else 2)
    # Each refusal must come from its own guard: a moved head is stale, while
    # selected or non-default runs are current evidence that is not full-suite.
    assert result["evidence"] is (not stale)
    assert result.get("stale", False) is stale
    followup = _create_turn_auth_context(
        event, None, policy_version=None, enforce=False, ifc_labels=event.ifc_labels,
    )
    assert followup.trigger == "repo_test_complete"
    runtime = SimpleNamespace(context=followup)
    assert repository._state(runtime, scope.canonical_repo, scope.pr_number) is state
    if remerged:
        assert state.remerge_tested_head == (head if not stale else None)
        pushed = repository.repo_push.func(scope.canonical_repo, scope.pr_number, runtime=runtime)
        assert pushed["code"] == ("base_remerge_tests_required" if stale else "ok")
    elif qualifies:
        # Removing record_full_test in _queue_repo_test must fail here.
        assert repository.repo_push.func(
            scope.canonical_repo, scope.pr_number, runtime=runtime,
        )["ok"]
    else:
        with pytest.raises(repository.ToolException, match=r"\[full_test_required\]"):
            repository.repo_push.func(scope.canonical_repo, scope.pr_number, runtime=runtime)
    assert state.full_tested_head == (head if qualifies else None)


async def _check_repo_test_deadline_retry(tmp_path, monkeypatch, case, *, mutation=None):
    from mimir import repo_test_jobs
    from mimir.agent import _create_turn_auth_context
    from mimir_cultivate import forge
    from mimir_cultivate.contained_execution import CollectedExecutionResult
    from tests.test_repo_tools import _conflict_commit_evidence, _two_sided_conflict_tools

    origin, scope, state, tools = _two_sided_conflict_tools(tmp_path)
    with pytest.raises(repository.GitRefusal, match="merge conflict"):
        tools.execute(repository.GitMerge())
    path = state.checkout_lease.path / "tracked.txt"
    clean = "base property\nhead property\n"
    path.write_text(clean)
    tools.execute(repository.GitStage(("tracked.txt",)))
    tools.execute(repository.GitCommit(
        ("tracked.txt", "base-test", "head-test", "suite"), "resolve merge",
        _conflict_commit_evidence(),
    ))
    original_head = state.git_expected_head
    lease_expiry = state.checkout_lease.expires_at
    home = tmp_path / "home"
    suite = {
        "name": "python", "default": True,
        "setup": [{"name": "prepare", "command": "/usr/bin/true prepare"}],
        "legs": [
            {"name": "core", "command": "/usr/bin/true core"},
            {"name": "cultivate", "command": "/usr/bin/true cultivate"},
        ],
    }
    _configure_test_suites(home, state, test_suites=[suite])
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("MIMIR_HEAVY_LOCK_FILE", str(tmp_path / "heavy.lock"))
    installed_wrapper = _copy_lease_helpers(tmp_path.resolve() / "pytest-guard")
    monkeypatch.setattr(repository, "PYTEST_GUARD_ROOT", str(installed_wrapper.parent))
    events, attempts = [], []
    monkeypatch.setattr(repository, "read_oom_kill", lambda: None)
    if case == "oom_during_core":
        monkeypatch.setattr(repository, "oom_kill_delta", lambda _: int(attempts == [["prepare", "core"]]))
    monkeypatch.setattr(repository, "_ancestral_verified_pushes", type(repository._ancestral_verified_pushes)())
    monkeypatch.setattr(forge, "_client", lambda scope: object())
    live_head = None if case == "stale_first" else scope.observed_head_sha
    monkeypatch.setattr(forge, "_live_pr_head", lambda *args: live_head)
    auth = replace(
        _untainted_ifc_auth(), principal=scope.principal,
        channel_id="repo-test-deadline", enforcement_enabled=False,
        repo_pr_scope_registry=RepoPRScopeRegistry((state,)),
    )
    async def complete(event):
        events.append(event)

    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", complete)
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    real_executor = repository.RepoProjectTests
    if case in {"failed_origin_audit", "failed_audit_write"}:
        real_save = registry.save

        def save(job, **updates):
            result = updates.get("result", {})
            writing_proof = (
                result.get("deadline_only") if case == "failed_origin_audit" else result.get("reused_legs")
            )
            if "status" not in updates and writing_proof:
                raise OSError("fixture audit write failure")
            real_save(job, **updates)

        monkeypatch.setattr(registry, "save", save)

    async def runner(argv, *args, **kwargs):
        assert argv[:2] == ("sh", str(installed_wrapper))
        leg = argv[11]
        lease_start = _lease_start(kwargs["identifier"], time.monotonic())
        attempts[-1].append(leg)
        if len(attempts) == 1 and leg == "cultivate":
            marker = b"...F" if case == "visible_failure" else b"...."
            return CollectedExecutionResult(
                1 if case == "failure_exit" else None,
                b"..... [ 67%]\n" + marker + b" \x1b[32m[ 68%]\x1b[0m\n", lease_start,
                True, False, int(case == "lost_output"), 0,
            )
        if len(attempts) == 2 and leg == "cultivate" and case == "rebound_in_flight":
            object.__setattr__(state, "checkout_lease", replace(state.checkout_lease))
        if len(attempts) == 2 and leg == "cultivate" and case == "expired_in_flight":
            object.__setattr__(state.checkout_lease, "expires_at", datetime.now(UTC) - timedelta(seconds=1))
        # If core must be rerun, make it fail on the retry. A green Cultivate
        # alone must never grant publication at another head.
        failed = len(attempts) == 2 and (
            leg in {"core", "new-core"} or (leg == "cultivate" and case == "failed_retry")
        )
        return CollectedExecutionResult(
            int(failed), b"1 failed in 0.01s\n" if failed else b"1 passed in 0.01s\n",
            lease_start, False, False, 0, 0,
        )

    def checkout(source, **kwargs):
        snapshot = _test_checkout_factory(source, **kwargs)
        if case == "failed_cleanup" and len(attempts) == 2:
            def fail_cleanup():
                raise OSError("fixture cleanup failure")

            snapshot.close = fail_cleanup
        return snapshot

    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real_executor(
        state, runner=runner, checkout_factory=checkout,
    ))
    if mutation is not None:
        function, before, after = mutation
        owner = real_executor if function == "_execute_prepared" else repository
        mutant = _compile_repo_test_mutant(getattr(owner, function), before, after)
        monkeypatch.setattr(owner, function, mutant)

    async def submit(turn_auth, selectors=()):
        attempts.append([])
        queued = await repository.repo_test.coroutine(
            scope.canonical_repo, scope.pr_number, selectors,
            runtime=SimpleNamespace(context=turn_auth), suite=suite["name"],
        )
        job_id = queued["job_id"]
        await registry.jobs[job_id].task
        registry.release_completion(job_id)
        record = json.loads((registry.directory / f"{job_id}.json").read_text())
        event = events[-1]
        assert json.loads(event.content)["result"] == record["result"]
        followup = _create_turn_auth_context(
            event, None, policy_version=None, enforce=False, ifc_labels=event.ifc_labels,
        )
        return record, followup

    if case == "dirty_first":
        path.write_text(clean + "uncommitted\n")
    first, followup = await submit(auth)
    result = first["result"]
    assert attempts[0] == ["prepare", "core", "cultivate"]
    assert first["head_sha"] == original_head
    if case == "failed_origin_audit":
        assert first["status"] == "failed", "retry source was accepted without a durable result"
    else:
        assert first["status"] == "completed"
        assert result["code"] == "leg_deadline_exceeded" and result["failed_leg"] == "cultivate"
        assert result["progress_percent"] == 68 and "68%" in result["hint"]
        assert result["deadline_only"] is (case not in {
            "visible_failure", "lost_output", "failure_exit", "oom_during_core",
        }), "mixed failure reported as deadline-only"
        assert [leg["returncode"] for leg in result["legs"]] == [0, 1 if case == "failure_exit" else None]
        assert not result["ok"] and not result["full_suite_evidence"]
    assert state.full_tested_head is None
    if case == "different_commit":
        # A new merge commit with identical parents and tree must still miss.
        root = path.parent
        first_parent, second_parent = _git(root, "show", "-s", "--format=%P", "HEAD").split()
        tree = _git(root, "rev-parse", "HEAD^{tree}")
        head = _git(root, "-c", "user.name=test", "-c", "user.email=test@example.test",
                    "commit-tree", tree, "-p", first_parent, "-p", second_parent, "-m", "new commit")
        _git(root, "update-ref", scope.destination_ref, head)
        tools._refresh_expected_head()
        state.record_conflict_evidence(scope.scope_id, head)
    elif case == "changed_plan":
        suite["legs"][0]["command"] = "/usr/bin/true new-core"
        _configure_test_suites(home, state, test_suites=[suite])
    elif case == "renamed_suite":
        suite["name"] = "new-python"
        _configure_test_suites(home, state, test_suites=[suite])
    elif case == "non_default":
        suite["default"] = False
        _configure_test_suites(home, state, test_suites=[suite, {
            "name": "other", "default": True, "command": "/usr/bin/true",
        }])
    elif case == "replaced_lease":
        object.__setattr__(state, "checkout_lease", replace(state.checkout_lease))
    elif case == "dirty_first":
        path.write_text(clean)
    elif case == "dirty_retry":
        path.write_text(clean + "uncommitted\n")
    elif case == "pruned_audit":
        with monkeypatch.context() as patch:
            patch.setattr(repo_test_jobs, "_MAX_DELIVERED_RECORDS", 0)
            registry.prune()
        assert first["job_id"] not in registry.jobs
    live_head = scope.observed_head_sha

    selectors = ("tracked.txt",) if case == "focused_retry" else ()
    second, followup = await submit(followup, selectors)
    result = second["result"]
    reused = case in {
        "same_commit", "failed_retry", "failed_cleanup", "failed_audit_write",
        "rebound_in_flight", "expired_in_flight",
    }
    assert attempts[1] == [
        "prepare", "cultivate" if reused else "new-core" if case == "changed_plan" else "core",
    ], "retry launched the wrong legs"
    assert second["head_sha"] == state.git_expected_head
    assert (second["head_sha"] == original_head) is (case != "different_commit")
    if case != "same_commit":
        assert state.full_tested_head is None, "retry incorrectly granted publication evidence"
    assert result.get("reused_legs") == (
        {"core": first["job_id"]} if reused and case not in {"failed_cleanup", "failed_audit_write"} else None
    )
    runtime = SimpleNamespace(context=followup)
    if case == "dirty_retry":
        path.write_text(clean)
    if case == "expired_in_flight":
        object.__setattr__(state.checkout_lease, "expires_at", lease_expiry)
    if case == "same_commit":
        assert result["ok"] and result["full_suite_evidence"]
        assert [leg["name"] for leg in result["legs"]] == ["cultivate"]
        assert repository.repo_push.func(scope.canonical_repo, scope.pr_number, runtime=runtime)["ok"]
        assert _git(origin, "rev-parse", scope.destination_ref) == original_head
    else:
        assert not result.get("full_suite_evidence"), "retry incorrectly granted publication evidence"
        with pytest.raises(repository.ToolException, match=r"\[full_test_required\]"):
            repository.repo_push.func(scope.canonical_repo, scope.pr_number, runtime=runtime)
    if case == "failed_retry":
        assert result["code"] == "tests_failed"
        third, _ = await submit(followup)
        assert attempts[2] == ["prepare", "core", "cultivate"]
        assert "reused_legs" not in third["result"]


@pytest.mark.asyncio
@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.parametrize("case", [
    "same_commit", "different_commit", "failed_retry", "visible_failure", "lost_output",
    "failure_exit", "dirty_first", "dirty_retry", "stale_first", "changed_plan",
    "renamed_suite", "non_default", "focused_retry", "pruned_audit", "failed_cleanup",
    "failed_origin_audit", "failed_audit_write",
    "replaced_lease", "rebound_in_flight", "expired_in_flight", "oom_during_core",
])
async def test_repo_test_conflict_deadline_retry(tmp_path, monkeypatch, case):
    await _check_repo_test_deadline_retry(tmp_path, monkeypatch, case)


@pytest.mark.asyncio
@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.parametrize("case,function,before,after", [
    ("different_commit", "_reusable_repo_test_legs", "and retry.head == head", ""),
    ("replaced_lease", "_reusable_repo_test_legs", "and retry.lease is lease", ""),
    ("dirty_retry", "_reusable_repo_test_legs", "and prepared.clean_snapshot", ""),
    ("renamed_suite", "_reusable_repo_test_legs", "and retry.suite == prepared.suite_name", ""),
    ("changed_plan", "_reusable_repo_test_legs", "and retry.plan == _repo_test_retry_plan(prepared)", ""),
    ("pruned_audit", "_reusable_repo_test_legs",
     'source in registry.jobs and registry.jobs[source].record["status"] == "completed"', "True"),
    ("visible_failure", "_execute_prepared", "and not observed_failure", ""),
    ("lost_output", "_execute_prepared",
     "and not (result.output_overflow or result.stdout_dropped_bytes or result.stderr_dropped_bytes)", ""),
    ("failure_exit", "_execute_prepared",
     "result.exit_code in {None, 124, 137, 143, -signal.SIGKILL, -signal.SIGTERM}", "True"),
    ("oom_during_core", "_execute_prepared", "and not total_oom_killed", ""),
    ("dirty_first", "_queue_repo_test_locked", "or not await _conflict_test_snapshot_matches(prepared, state)", ""),
    ("stale_first", "_queue_repo_test_locked",
     "if not _repo_test_head_matches(state, head, live_head, snapshot_head, observed_head):", "if False:"),
    ("focused_retry", "_queue_repo_test_locked", "and not selected and prepared.is_default",
     "and prepared.is_default"),
    ("non_default", "_queue_repo_test_locked", "and not selected and prepared.is_default", "and not selected"),
    ("failed_retry", "_queue_repo_test_locked", 'publishable = result["ok"] and result["full_suite_evidence"]',
     'publishable = reused_legs or (result["ok"] and result["full_suite_evidence"])'),
    # The pinned-review disposal (#2379) also awaits registry cleanup; anchor the retry's.
    ("failed_cleanup", "_queue_repo_test_locked",
     "survive snapshot cleanup.\n                await registry._cleanup(job)", "survive snapshot cleanup.\n                pass"),
    ("failed_origin_audit", "_queue_repo_test_locked", "registry.save(job, result=result)", "pass"),
    ("failed_audit_write", "_queue_repo_test_locked", "registry.save(job, result=result)", "pass"),
    ("rebound_in_flight", "_queue_repo_test_locked",
     "state.checkout_lease is not checkout_lease\n                    or ", ""),
    ("expired_in_flight", "_queue_repo_test_locked", "or not checkout_lease.is_active", ""),
])
async def test_repo_test_conflict_deadline_retry_guard_mutations(tmp_path, monkeypatch, case, function, before, after):
    if function == "_execute_prepared":
        diagnosis = "mixed failure reported as deadline-only"
    elif case == "failed_origin_audit":
        diagnosis = "retry source was accepted without a durable result"
    elif case in {"failed_retry", "failed_cleanup", "failed_audit_write", "rebound_in_flight", "expired_in_flight"}:
        diagnosis = "retry incorrectly granted publication evidence"
    else:
        diagnosis = "retry launched the wrong legs"
    with pytest.raises(AssertionError, match=diagnosis):
        await _check_repo_test_deadline_retry(tmp_path, monkeypatch, case, mutation=(function, before, after))


@pytest.mark.asyncio
@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.parametrize("case", [
    "green", "evidence_false", "head_moved", "no_carrier", "wrong_channel",
    "http", "inherited_http", "tainted", "unheld_scope", "interrupted",
    "missing_binding", "stale", "result_repository", "result_pr", "result_head",
    "superseded_scope", "local_head", "no_queue_grants", "expired_queue",
    "reduced_actions", "expired_after_queue", "different_carrier", "different_principal",
    "lease_scope", "lease_identity", "lease_turn", "lease_unattested", "lease_missing",
    "missing_completion", "tainted_preload", "restart", "shell", "discovered_scope",
    "wrong_carrier_type", "wrong_completion_type",
    "lease_metadata", "lease_metadata_symlink",
    "pending_second_turn", "undelivered_second_turn", "delivered_second_turn",
    "local_merge", "local_commit", "forge_moved_after_merge", "tested_head_after_merge",
    "changed_lease", "missing_lease_before_mint", "failed",
    "uncommitted_merge", "uncommitted_rebase", "resolved_merge",
    "dirty_draft_resumed_not_archived",
])
async def test_repo_test_completion_bound_grants(tmp_path, monkeypatch, case):
    """Real mint -> queue -> route -> fresh mint -> enforced grant validation."""
    from mimir import access_control as ac, agent as agent_module, repo_test_jobs
    from mimir.agent import Agent, _create_turn_auth_context, _initialize_ifc_labels
    from mimir.models import AgentEvent, InformationFlowLabels, SourceLabel
    from mimir.plugins.core import selected_policy_registry
    from mimir_cultivate import forge
    from mimir_cultivate.contained_execution import CollectedExecutionResult
    from unittest.mock import AsyncMock

    # Keep the fixture's shared lock outside the controller home, even if
    # pytest's temporary directory is inside the ambient HOME.
    monkeypatch.setenv("HOME", str(tmp_path / "controller-home"))
    local_merge = case in {"local_merge", "forge_moved_after_merge", "tested_head_after_merge"}
    conflicting = case in {"uncommitted_merge", "uncommitted_rebase", "resolved_merge"}
    # These cases call public checkout after adding fixture-owned untracked
    # test/wrapper files. Create them in the queueing turn, not as an abandoned
    # prior-turn draft: ordinary recovery must not archive/reset this setup.
    fixture_turn_token = None
    if conflicting:
        fixture_turn = _ifc_turn(_untainted_ifc_auth())
        fixture_turn.turn_id = "queue-turn"
        fixture_turn_token = set_current_turn(fixture_turn)
    try:
        state = _repo_test_lease_fixture(
            tmp_path, monkeypatch, advance_base=local_merge, conflicting=conflicting,
        )
    finally:
        if fixture_turn_token is not None:
            reset_current_turn(fixture_turn_token)
    scope = state.action_scope
    lease = state.checkout_lease
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(lease.lease_root))
    policy = selected_policy_registry()
    protocol = policy.scoped_actions["cultivate"]
    # Production ingress mint, followed by host scope/checkout observations.
    # No fabricated ScopedPRGrants or patched validator.
    authority = ac.build_trigger_service_principal(
        canonical="poller:github-activity", trigger="poller", profile="github",
        tier=ac.CapabilityTier.SCOPED_WITH_PROVENANCE,
        capabilities=tuple(policy.authority_profiles["github"]),
        creation_path="mimir.pollers.run_poller", policy=policy, poller_owner="cultivate",
    )
    auth = ac.create_auth_context(
        AgentEvent(trigger="poller", channel_id="poller:github-activity", source="poller",
                   service_principal=authority.canonical, service_authority=authority,
                   extra={"poller_name": "github-activity", "items": []}),
        enforce=True, ifc_labels=InformationFlowLabels(), policy=policy,
    )
    auth = replace(auth, repo_pr_scope_registry=RepoPRScopeRegistry((state,)))
    auth.ifc_state.pr_checkout_author_trust[scope.scope_id] = True
    auth.scoped_pr_grants.issue(scope)
    token = ac.consume_scoped_pr_checkout(auth, scope, "cultivate")
    if not conflicting:
        assert ac.observe_scoped_pr_checkout(auth, scope, state, token, "cultivate", protocol)
    if local_merge:
        # The fixture advanced main independently of the PR; merge only locally.
        repository.RepoGitTools(state, auth_context=auth).execute(repository.GitMerge())
        assert len(_git(lease.path, "rev-list", "--parents", "-n", "1", "HEAD").split()) == 3
        assert state.git_expected_head != scope.observed_head_sha
        assert _git(Path(scope.canonical_origin), "rev-parse", scope.destination_ref) == scope.observed_head_sha
    elif case == "local_commit":
        (lease.path / "tracked.txt").write_text("local committed work\n")
        repository.RepoGitTools(state, auth_context=auth).execute(
            repository.GitCommit(("tracked.txt",), "local fix"),
        )
        assert state.git_expected_head != scope.observed_head_sha
    queue_grants = auth.scoped_pr_grants
    if case == "unheld_scope":
        # Same PR/head is insufficient: scope_id must also have been held.
        queue_grants._follow.clear()
    elif case == "no_queue_grants":
        auth = replace(auth, scoped_pr_grants=None)
    elif case == "expired_queue":
        queue_grants._follow[("cultivate", scope.scope_id)] = {
            action: replace(grant, expires_at=0)
            for action, grant in queue_grants._follow[("cultivate", scope.scope_id)].items()
        }
    elif case == "reduced_actions":
        del queue_grants._follow[("cultivate", scope.scope_id)]["pr.edit"]
    owner = SimpleNamespace(
        _shell_jobs=SimpleNamespace(get=lambda _: None),
        _dispatcher=SimpleNamespace(enqueue=AsyncMock(return_value=True)),
        _shell_completion_batch_seconds=0,
    )
    monkeypatch.setattr(agent_module, "log_event", AsyncMock())
    from mimir import event_logger

    handoffs = []
    monkeypatch.setattr(event_logger, "log_event_sync", lambda kind, **fields: handoffs.append((kind, fields)))
    async def complete(event):
        accepted = await Agent._on_repo_test_complete(owner, event)
        return False if case == "undelivered_second_turn" else accepted

    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", complete)
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    monkeypatch.setattr(forge, "_client", lambda _: object())
    monkeypatch.setattr(forge, "_live_pr_head", lambda *_: scope.observed_head_sha)
    monkeypatch.setattr(forge, "pr_trust_verdict", lambda *_: True)
    monkeypatch.setattr(forge, "remediation_checkout_preflight", lambda *_: (state, None))
    monkeypatch.setattr(ac, "_github_repo_from_remote", lambda _: scope.canonical_repo)
    monkeypatch.setattr(repository, "_ancestral_verified_pushes", type(repository._ancestral_verified_pushes)())
    real = repository.RepoProjectTests
    started, release = asyncio.Event(), asyncio.Event()

    async def runner(*args, **kwargs):
        started.set()
        if case == "pending_second_turn":
            await release.wait()
        return CollectedExecutionResult(
            0, b"1 passed in 0.01s\n",
            _lease_start(kwargs["identifier"], repository.time.monotonic()),
            False, False, 0, 0,
        )

    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    draft = lease.path / "tracked.txt"
    queue_turn = _ifc_turn(auth)
    queue_turn.turn_id = "queue-turn"
    turn_token = set_current_turn(queue_turn)
    try:
        runtime = SimpleNamespace(context=auth)
        if conflicting:
            # Real public checkout -> conflict -> resolution -> stage. Do not
            # mock admission or interrupted-operation authority.
            assert lease.last_turn_id == queue_turn.turn_id
            checkout = repository.repo_checkout.func(
                scope.canonical_repo, scope.pr_number, runtime=runtime,
            )
            assert checkout["status"] in {"checked_out", "resumed"}, checkout
            assert not checkout.get("preserved_prior_work")
            lease = state.checkout_lease
            assert (lease.path / "tests/test_changed.py").is_file()
            assert (lease.path / "scripts/heavy_run.sh").is_file()
            assert ac.observe_scoped_pr_checkout(auth, scope, state, token, "cultivate", protocol)
            operation = "rebase" if case == "uncommitted_rebase" else "merge"
            with pytest.raises(repository.ToolException, match="conflict"):
                getattr(repository, f"repo_{operation}").func(
                    scope.canonical_repo, scope.pr_number, runtime=runtime,
                )
            assert state.interrupted_operation is not None
            assert "<<<<<<<" in draft.read_text()
            draft.write_text("base property\nhead property\n")
            assert repository.repo_stage.func(
                scope.canonical_repo, scope.pr_number, paths=("tracked.txt",), runtime=runtime,
            )["ok"]
            assert not _git(lease.path, "ls-files", "-u")
            assert "tracked.txt" in _git(lease.path, "diff", "--cached", "--name-only")
            if case != "resolved_merge":
                from mimir.access_control import (
                    begin_protected_result_capture, end_protected_result_capture,
                )

                capture = begin_protected_result_capture()
                try:
                    with pytest.raises(repository.ToolPolicyRefusal) as refused:
                        await repository.repo_test.coroutine(
                            scope.canonical_repo, scope.pr_number, runtime=runtime,
                        )
                finally:
                    provenance = end_protected_result_capture(capture)
                    # Also reap a wrongly queued job during mutation testing.
                    await registry.close()
                assert "commit the merge with repo_commit before queuing repo_test" in str(refused.value)
                assert "a completion turn cannot resume an in-progress merge" in str(refused.value)
                assert refused.value.__cause__.execution_started is False
                assert provenance is None
                assert registry.jobs == {}
                assert not list(registry.directory.glob("*.json"))
                owner._dispatcher.enqueue.assert_not_called()
                assert state.full_tested_head is None
                return
            assert repository.repo_commit.func(
                scope.canonical_repo, scope.pr_number,
                paths=("tracked.txt", "base-test", "head-test", "suite"),
                message="resolve merge before queuing tests", runtime=runtime,
            )["ok"]
            assert not (lease.path / ".git/MERGE_HEAD").exists()
            assert state.interrupted_operation is None
            assert len(_git(lease.path, "rev-list", "--parents", "-n", "1", "HEAD").split()) == 3
        draft.write_text("queueing turn's uncommitted draft\n")
        queued = await repository.repo_test.coroutine(
            scope.canonical_repo, scope.pr_number, runtime=runtime,
        )
    finally:
        reset_current_turn(turn_token)
    job = registry.jobs[queued["job_id"]]
    if case == "pending_second_turn":
        await started.wait()
        metadata_before = (lease.path / repository._METADATA).read_bytes()
        second_state = RepoReviewState(replace(scope, event_type="pr_synchronize"))
        second_auth = replace(auth, repo_pr_scope_registry=RepoPRScopeRegistry((second_state,)))
        second_turn = _ifc_turn(second_auth)
        second_turn.turn_id = "second-turn"
        second_token = set_current_turn(second_turn)
        try:
            with pytest.raises(repository.RepoTestPendingRefusal, match=job.job_id) as refused:
                repository.repo_checkout.func(
                    scope.canonical_repo, scope.pr_number, runtime=SimpleNamespace(context=second_auth),
                )
            assert refused.value.code == "repo_test_pending"
            assert "completion turn will continue the work" in str(refused.value)
            stopped = repository.checkout_scoped_pr(
                scope.canonical_repo, scope.pr_number,
                SimpleNamespace(context=second_auth, pre_turn_checkout=True),
            )
            assert stopped["status"] == "stopped"
            assert stopped["code"] == "repo_test_pending"
            assert stopped["job_id"] == job.job_id
            assert second_state.checkout_lease is None
            assert state.checkout_lease is lease and not lease.revoked
            assert lease.last_turn_id == "queue-turn"
            assert (lease.path / repository._METADATA).read_bytes() == metadata_before
        finally:
            reset_current_turn(second_token)
            release.set()
    await job.task
    assert job.record["result"]["evidence"] is True
    if case in {"undelivered_second_turn", "delivered_second_turn"}:
        assert job.record["delivered"] is (case == "delivered_second_turn")
        assert registry.pending_for_scope(scope.canonical_repo, scope.pr_number) is job
        before = (lease.path / repository._METADATA).read_bytes()
        with pytest.raises(repository.RepoTestPendingRefusal, match=job.job_id):
            repository.repo_checkout.func(
                scope.canonical_repo, scope.pr_number, runtime=SimpleNamespace(context=auth),
            )
        assert (lease.path / repository._METADATA).read_bytes() == before
    event = owner._dispatcher.enqueue.call_args.args[0]
    if case == "shell":
        event.trigger = "shell_job_complete"
        assert ac.remint_repo_test_grants(event, replace(auth, ifc_labels=job.labels)) is None
        shell_auth = _create_turn_auth_context(
            event, None, policy_version=None, enforce=True, ifc_labels=job.labels, policy=policy,
        )
        assert shell_auth.scoped_pr_grants is queue_grants  # no new shell authority
        return
    if case == "restart":
        registry.save(job, delivered=False)
        recovered = repo_test_jobs.RepoTestJobRegistry(registry.directory, registry.on_complete)
        await recovered.recover(AsyncMock())
        event = owner._dispatcher.enqueue.call_args.args[0]
        assert event.continuation_auth_context is None
    completion = event.extra["_repo_test_completion"]
    if case in {"local_merge", "local_commit", "forge_moved_after_merge", "tested_head_after_merge", "resolved_merge"}:
        assert completion.head == state.git_expected_head != scope.observed_head_sha
        assert completion.binding.tested_head == completion.head
        assert completion.binding.observed_head_sha == scope.observed_head_sha
    if case == "expired_after_queue":
        # Expiry after queueing is precisely why this completion needs renewal.
        queue_grants.expires_at = 0
        queue_grants._follow[("cultivate", scope.scope_id)] = {
            action: replace(grant, expires_at=0)
            for action, grant in queue_grants._follow[("cultivate", scope.scope_id)].items()
        }
        assert not ac._valid_scoped_pr_grant(
            auth, "cultivate", protocol.action_type.COMMIT, protocol, scope, state,
            tool_name="repo_commit",
        )
    elif case == "different_carrier":
        event.continuation_auth_context = replace(
            event.continuation_auth_context,
            scoped_pr_grants=ac.ScopedPRGrants(
                auth.canonical_principal, (), protocols=policy.scoped_actions,
                _issuer=ac._SCOPED_PR_ISSUER,
            ),
        )
    elif case == "different_principal":
        event.continuation_auth_context = replace(
            event.continuation_auth_context, canonical_principal="other",
        )
    if case == "evidence_false":
        completion = replace(completion, evidence=False)
    elif case == "interrupted":
        completion = replace(completion, status="interrupted")
    elif case == "failed":
        completion = replace(completion, status="failed")
    elif case == "missing_binding":
        completion = replace(completion, binding=None)
    elif case == "result_repository":
        completion = replace(completion, repository="other/repo")
    elif case == "result_pr":
        completion = replace(completion, pull_request=99)
    elif case == "result_head":
        completion = replace(completion, head="b" * 40)
    elif case == "head_moved":
        object.__setattr__(scope, "observed_head_sha", "b" * 40)
    elif case == "local_head":
        object.__setattr__(state, "git_expected_head", "b" * 40)
    elif case == "forge_moved_after_merge":
        # The completed job still has evidence; the forge observation advances
        # while it waits for its continuation turn.
        moved = _git(
            lease.path, "-c", "user.name=test", "-c", "user.email=test@example.com",
            "commit-tree", "HEAD^{tree}", "-p", scope.observed_head_sha, "-m", "someone else pushed",
        )
        _git(lease.path, "push", "origin", f"{moved}:{scope.destination_ref}")
        object.__setattr__(scope, "observed_head_sha", moved)
    elif case == "tested_head_after_merge":
        # Changing both the completion and mutable local state must not bypass
        # the immutable queue-time tested-head binding.
        completion = replace(completion, head="b" * 40)
        object.__setattr__(state, "git_expected_head", completion.head)
    elif case == "changed_lease":
        object.__setattr__(lease, "recovery_id", "different-lease")
    elif case == "missing_lease_before_mint":
        # Isolate the missing-lease guard from the independent local-head guard.
        object.__setattr__(state, "checkout_lease", None)
    elif case in {"superseded_scope", "discovered_scope"}:
        replacement_state = RepoReviewState(replace(scope, event_type="pr_synchronize"))
        object.__setattr__(replacement_state, "git_expected_head", scope.observed_head_sha)
        if case == "superseded_scope":
            event.continuation_auth_context = replace(
                event.continuation_auth_context,
                repo_pr_scope_registry=RepoPRScopeRegistry((replacement_state,)),
            )
        else:
            from mimir_cultivate.policy import ServerDiscoveredPRStates

            discovered = ServerDiscoveredPRStates()
            discovered.remember(replacement_state)
            event.continuation_auth_context = replace(
                event.continuation_auth_context, server_discovered_pr_states=discovered,
            )
    elif case == "no_carrier":
        event.continuation_auth_context = None
    elif case == "wrong_carrier_type":
        event.continuation_auth_context = SimpleNamespace(
            channel_id=event.channel_id, scoped_pr_grants=queue_grants,
        )
    elif case == "wrong_channel":
        event.channel_id = "another-channel"
    elif case == "http":
        event.extra[ac.HTTP_EVENT_INGRESS_EXTRA_KEY] = None
    elif case == "inherited_http":
        event.continuation_auth_context = replace(event.continuation_auth_context, event_ingress="http")
    elif case == "tainted":
        event.ifc_labels = event.ifc_labels.with_source(SourceLabel(
            principal="outside", domain="web", resource_id="tainted",
            bridge_instance="web", sensitivity="public",
            integrity="untrusted", integrity_effect="active_ingest",
        ))
    elif case == "stale":
        registry.save(job, result={**job.record["result"], "stale": True})
        await registry.deliver(job)
        event = owner._dispatcher.enqueue.call_args.args[0]
        completion = event.extra["_repo_test_completion"]
    event.extra["_repo_test_completion"] = completion
    if case == "missing_completion":
        event.extra.pop("_repo_test_completion")
    elif case == "wrong_completion_type":
        event.extra["_repo_test_completion"] = SimpleNamespace(**vars(completion))
    labels = _initialize_ifc_labels(event, policy=policy)
    if case == "tainted_preload":
        labels = labels.with_source(SourceLabel(
            principal="outside", domain="web", resource_id="preloaded-taint",
            bridge_instance="web", sensitivity="public", integrity="untrusted",
            integrity_effect="active_ingest",
        ))
    followup = _create_turn_auth_context(
        event, None, policy_version=None, enforce=True,
        ifc_labels=labels, policy=policy,
    )
    has_grant = case in {
        "green", "reduced_actions", "expired_after_queue", "pending_second_turn",
        "undelivered_second_turn", "delivered_second_turn", "local_merge", "local_commit",
        "resolved_merge", "dirty_draft_resumed_not_archived",
    } or case.startswith("lease_")
    if not has_grant:
        # Isolate mint admission from the independent ingress IFC classifier:
        # HTTP/channel violations must refuse even with clean supplied labels.
        from mimir.models import AuthContext

        direct_auth = replace(
            event.continuation_auth_context
            if isinstance(event.continuation_auth_context, AuthContext) else auth,
            ifc_labels=job.labels if case in {"http", "wrong_channel", "wrong_carrier_type"} else labels,
        )
        assert ac.remint_repo_test_grants(event, direct_auth) is None, case
        assert followup.scoped_pr_grants is None, case
        assert not ac._valid_scoped_pr_grant(
            followup, "cultivate", protocol.checkout_action, protocol, scope, state,
            tool_name="repo_checkout",
        )
        checkout = ac.get_tool_registry().authorize_tool(
            "repo_checkout", followup, enforce=True,
            arguments={"repository": scope.canonical_repo, "pull_request": scope.pr_number},
            policy=policy,
        )
        assert not checkout.allowed
        refused = ac.get_tool_registry().authorize_tool(
            "repo_commit", followup, enforce=True,
            arguments={"repository": scope.canonical_repo, "pull_request": scope.pr_number,
                       "paths": ("tracked.txt",), "message": "must refuse"}, policy=policy,
        )
        assert not refused.allowed
        return
    grants = followup.scoped_pr_grants
    assert grants is not None
    assert grants is not queue_grants and grants.nonce != queue_grants.nonce
    assert grants.expires_at > repository.time.monotonic() + 3500
    assert set(grants._prelease) == {("cultivate", scope.scope_id)}
    other_scope = replace(scope, pr_number=99)
    grants.issue(other_scope)
    assert grants.get("cultivate", other_scope, "repo.checkout") is None
    assert ac._valid_scoped_pr_grant(
        followup, "cultivate", protocol.checkout_action, protocol, scope, state,
        tool_name="repo_checkout",
    )
    checkout = ac.get_tool_registry().authorize_tool(
        "repo_checkout", followup, enforce=True,
        arguments={"repository": scope.canonical_repo, "pull_request": scope.pr_number},
        policy=policy,
    )
    assert checkout.allowed, checkout.as_log_fields()
    turn = _ifc_turn(followup)
    turn.turn_id = "completion-turn"
    turn_token = set_current_turn(turn)
    try:
        checkout_token = ac.consume_scoped_pr_checkout(followup, scope, "cultivate")
        if case.startswith("lease_"):
            if case == "lease_scope":
                grants.repo_test_continuation = replace(grants.repo_test_continuation, scope=other_scope)
            elif case == "lease_identity":
                grants.repo_test_continuation = replace(grants.repo_test_continuation, lease_identity=("other", "other"))
            elif case == "lease_turn":
                object.__setattr__(lease, "last_turn_id", "unrelated-turn")
            elif case == "lease_missing":
                state.revoke_checkout_lease(lease)
            elif case == "lease_metadata":
                metadata = lease.path / repository._METADATA
                metadata.write_text(json.dumps({**json.loads(metadata.read_text()), "recovery_id": "other"}))
            elif case == "lease_metadata_symlink":
                metadata = lease.path / repository._METADATA
                target = tmp_path / "not-lease-metadata"
                target.write_text("must not be overwritten\n")
                metadata.unlink()
                metadata.symlink_to(target)
            else:
                monkeypatch.setattr(forge, "pr_trust_verdict", lambda *_: False)
            with pytest.raises(repository.ToolPolicyRefusal):
                repository.repo_checkout.func(
                    scope.canonical_repo, scope.pr_number, runtime=SimpleNamespace(context=followup),
                )
            assert draft.read_text() == "queueing turn's uncommitted draft\n"
            if case == "lease_metadata_symlink":
                assert target.read_text() == "must not be overwritten\n"
            assert not grants._follow
            return
        if case == "dirty_draft_resumed_not_archived":
            # Observe the real destructive boundary, not a replacement refusal.
            # The completion route must return before normal acquisition can
            # mistake the queueing turn's dirty draft for abandoned work.
            from unittest.mock import Mock

            disposal = Mock(wraps=repository._dispose_prior_turn_draft)
            archival = Mock(wraps=repository._archive_prior_turn_draft)
            monkeypatch.setattr(repository, "_dispose_prior_turn_draft", disposal)
            monkeypatch.setattr(repository, "_archive_prior_turn_draft", archival)
            dirty_before = _git(lease.path, "status", "--porcelain=v1")
            assert dirty_before
            draft_before = draft.read_bytes()
            artifact_root = Path(repository.os.environ["MIMIR_HOME"]) / "state" / "pr-lease-drafts"
            artifacts_before = set(artifact_root.glob("draft-*"))
        result = repository.repo_checkout.func(
            scope.canonical_repo, scope.pr_number, runtime=SimpleNamespace(context=followup),
        )
        if case == "dirty_draft_resumed_not_archived":
            disposal.assert_not_called()
            archival.assert_not_called()
            assert _git(lease.path, "status", "--porcelain=v1") == dirty_before
            assert draft.read_bytes() == draft_before
            assert set(artifact_root.glob("draft-*")) == artifacts_before
            assert not any(kind in {
                "pr_checkout_prior_turn_draft_archived", "pr_checkout_prior_turn_draft_disposed",
            } for kind, _ in handoffs)
            assert "preserved_prior_work" not in result
        assert result["status"] == "resumed"
        assert registry.pending_for_scope(scope.canonical_repo, scope.pr_number) is None
        assert job.grant_binding is None
        assert state.checkout_lease is lease
        assert draft.read_text() == "queueing turn's uncommitted draft\n"
        assert lease.last_turn_id == "completion-turn"
        assert ("pr_checkout_lease_completion_handoff", {
            "scope_id": scope.scope_id, "previous_turn_id": "queue-turn",
            "last_turn_id": "completion-turn",
        }) in handoffs
        assert json.loads((lease.path / repository._METADATA).read_text())["last_turn_id"] == "completion-turn"
        assert not state.checkout_recovery_notices
        assert ac.observe_scoped_pr_checkout(
            followup, scope, state, checkout_token, "cultivate", protocol,
        )
        if case == "reduced_actions":
            assert grants.get("cultivate", scope, "pr.edit", checkout=False) is None
            assert set(grants._follow[("cultivate", scope.scope_id)]) == scope.allowed_operations - {"pr.edit"}
        for tool_name, arguments in (
            ("repo_commit", {"paths": ("tracked.txt",), "message": "complete queued draft"}),
            ("repo_push", {}),
        ):
            allowed = ac.get_tool_registry().authorize_tool(
                tool_name, followup, enforce=True,
                arguments={"repository": scope.canonical_repo, "pull_request": scope.pr_number,
                           **arguments}, policy=policy,
            )
            assert allowed.allowed, allowed.as_log_fields()
            assert getattr(repository, tool_name).func(
                scope.canonical_repo, scope.pr_number, **arguments,
                runtime=SimpleNamespace(context=followup),
            )["ok"]
        assert _git(Path(scope.canonical_origin), "rev-parse", scope.destination_ref) != job.record["head_sha"]
    finally:
        reset_current_turn(turn_token)


@pytest.mark.asyncio
@pytest.mark.usefixtures("repository_git_policy")
@pytest.mark.parametrize("other_prs", [0, 1, 2])
async def test_repo_test_completion_resumes_named_pr_after_other_pr_turns(
    tmp_path, monkeypatch, other_prs,
):
    """Queue A, finish same-channel B turns, then resume A's CI-only repair."""
    from unittest.mock import AsyncMock

    from mimir import access_control as ac, agent as agent_module, repo_test_jobs
    from mimir.agent import Agent, _create_turn_auth_context, _initialize_ifc_labels
    from mimir.models import AgentEvent, InformationFlowLabels
    from mimir.plugins.core import selected_policy_registry
    from mimir_cultivate import forge, policy as cultivate_policy
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    scope, lease = state.action_scope, state.checkout_lease
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(lease.lease_root))
    policy = selected_policy_registry()
    protocol = policy.scoped_actions["cultivate"]
    authority = ac.build_trigger_service_principal(
        canonical="poller:github-activity", trigger="poller", profile="github",
        tier=ac.CapabilityTier.SCOPED_WITH_PROVENANCE,
        capabilities=tuple(policy.authority_profiles["github"]),
        creation_path="mimir.pollers.run_poller", policy=policy, poller_owner="cultivate",
    )
    poller_event = AgentEvent(
        trigger="poller", channel_id="poller:github-activity", source="poller",
        service_principal=authority.canonical, service_authority=authority,
        extra={"poller_name": "github-activity", "items": []},
    )

    def turn_auth(review):
        auth = ac.create_auth_context(
            poller_event, enforce=True, ifc_labels=InformationFlowLabels(), policy=policy,
        )
        auth = replace(auth, repo_pr_scope_registry=RepoPRScopeRegistry((review,)))
        auth.scoped_pr_grants.issue(review.action_scope)
        return auth

    auth = turn_auth(state)
    auth.ifc_state.pr_checkout_author_trust[scope.scope_id] = True
    token = ac.consume_scoped_pr_checkout(auth, scope, "cultivate")
    assert ac.observe_scoped_pr_checkout(auth, scope, state, token, "cultivate", protocol)
    (lease.path / "tracked.txt").write_text("tested local fix for A\n")
    repository.RepoGitTools(state, auth_context=auth).execute(
        repository.GitCommit(
            ("tracked.txt", "tests/test_changed.py", "scripts/heavy_run.sh", "scripts/heavy_run.py"),
            "fix A",
        ),
    )
    tested_head = state.git_expected_head
    assert tested_head != scope.observed_head_sha
    owner = SimpleNamespace(
        _shell_jobs=SimpleNamespace(get=lambda _: None),
        _dispatcher=SimpleNamespace(enqueue=AsyncMock(return_value=True)),
        _shell_completion_batch_seconds=0,
    )
    monkeypatch.setattr(agent_module, "log_event", AsyncMock())
    from mimir import event_logger

    monkeypatch.setattr(event_logger, "log_event_sync", lambda *_a, **_kw: None)
    registry = repo_test_jobs.RepoTestJobRegistry(
        tmp_path / "jobs", lambda event: Agent._on_repo_test_complete(owner, event),
    )
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    monkeypatch.setattr(forge, "_client", lambda _: object())
    monkeypatch.setattr(forge, "_client_for_repository", lambda _: SimpleNamespace(
        get_pull_request_snapshot=lambda *_: SimpleNamespace(
            state="open", head_sha=scope.observed_head_sha,
        ),
    ))
    monkeypatch.setattr(forge, "_live_pr_head", lambda *_: scope.observed_head_sha)
    monkeypatch.setattr(forge, "pr_trust_verdict", lambda *_: True)
    monkeypatch.setattr(ac, "_github_repo_from_remote", lambda _: scope.canonical_repo)
    # Fixture commits may have identical SHAs to sibling tests' agent pushes.
    # Own the push-history cache used by evidence qualification.
    monkeypatch.setattr(repository, "_ancestral_verified_pushes", type(repository._ancestral_verified_pushes)())
    started, release = asyncio.Event(), asyncio.Event()
    real_tests = repository.RepoProjectTests

    async def runner(*args, **kwargs):
        started.set()
        await release.wait()
        return CollectedExecutionResult(
            0, b"1 passed in 0.01s\n",
            _lease_start(kwargs["identifier"], repository.time.monotonic()), False, False, 0, 0,
        )

    monkeypatch.setattr(repository, "RepoProjectTests", lambda review: real_tests(
        review, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    queue_turn = _ifc_turn(auth)
    queue_turn.turn_id = "queue-A"
    queue_turn.autonomous_priority = "high"
    turn_token = set_current_turn(queue_turn)
    try:
        with pytest.raises(repository.ToolPolicyRefusal, match="test_suite_unavailable"):
            await repository.repo_test.coroutine(
                scope.canonical_repo, scope.pr_number,
                suite="browser", runtime=SimpleNamespace(context=auth),
            )
        queued = await repository.repo_test.coroutine(
            scope.canonical_repo, scope.pr_number, runtime=SimpleNamespace(context=auth),
        )
    finally:
        reset_current_turn(turn_token)
    job = registry.jobs[queued["job_id"]]
    start_waiter = asyncio.create_task(started.wait())
    await asyncio.wait((start_waiter, job.task), return_when=asyncio.FIRST_COMPLETED)
    if not started.is_set():
        start_waiter.cancel()
        await asyncio.gather(start_waiter, return_exceptions=True)
        pytest.fail(f"queued test failed to start: {job.record['result']}")
    try:
        for number in range(other_prs):
            pr = 20 + number
            ref = f"refs/heads/worklink/{pr}"
            _git(Path(scope.canonical_origin), "update-ref", ref, scope.observed_head_sha)
            other = RepoReviewState(replace(scope, pr_number=pr, destination_ref=ref))
            other_auth = turn_auth(other)
            assert other_auth.server_discovered_pr_states is not auth.server_discovered_pr_states
            other_turn = _ifc_turn(other_auth)
            other_turn.turn_id = f"other-{pr}"
            turn_token = set_current_turn(other_turn)
            try:
                token = ac.consume_scoped_pr_checkout(other_auth, other.action_scope, "cultivate")
                result = repository.repo_checkout.func(
                    scope.canonical_repo, pr, runtime=SimpleNamespace(context=other_auth),
                )
                assert result["status"] in {"checked_out", "resumed"}
                assert ac.observe_scoped_pr_checkout(
                    other_auth, other.action_scope, other, token, "cultivate", protocol,
                )
            finally:
                repository.cleanup_deferred_pr_checkouts(other_auth)
                reset_current_turn(turn_token)
            assert registry.pending_for_scope(scope.canonical_repo, scope.pr_number) is job
            assert auth.repo_pr_scope_registry.resolve(scope.canonical_repo, scope.pr_number) is state
            assert state.checkout_lease is lease and lease.last_turn_id == "queue-A"

        # Both grant expiry (monotonic) and lease age (wall clock), without sleeping.
        monotonic = repository.time.monotonic
        later = datetime.now(UTC) + timedelta(minutes=70)

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return later

        monkeypatch.setattr(ac.time, "monotonic", lambda: monotonic() + 70 * 60)
        monkeypatch.setattr(repository, "datetime", Clock)
        monkeypatch.setattr(cultivate_policy, "datetime", Clock)
        assert auth.scoped_pr_grants.expires_at < ac.time.monotonic()
    finally:
        release.set()
        await job.task
    assert job.record["result"]["evidence"] is True, json.dumps(job.record["result"])
    event = owner._dispatcher.enqueue.call_args.args[0]
    assert event.autonomous_priority == "high"
    # Like the model, recover the target from the queued follow-up, not extra,
    # turn history, channel state, or the test's remembered scope.
    content = json.loads(event.content.split("\n\n", 1)[1])
    arguments = {name: content[name] for name in ("repository", "pull_request")}
    assert arguments == {"repository": scope.canonical_repo, "pull_request": scope.pr_number}
    assert "path" not in content["snapshot"]
    followup = _create_turn_auth_context(
        event, None, policy_version=None, enforce=True,
        ifc_labels=_initialize_ifc_labels(event, policy=policy), policy=policy,
    )
    checkout = ac.get_tool_registry().authorize_tool(
        "repo_checkout", followup, enforce=True, arguments=arguments, policy=policy,
    )
    assert checkout.allowed, checkout.as_log_fields()
    turn = _ifc_turn(followup)
    turn.turn_id = "resume-A"
    turn_token = set_current_turn(turn)
    try:
        token = ac.consume_scoped_pr_checkout(followup, scope, "cultivate")
        result = repository.repo_checkout.func(**arguments, runtime=SimpleNamespace(context=followup))
        assert result["status"] == "resumed"
        assert state.git_expected_head == tested_head
        assert ac.observe_scoped_pr_checkout(followup, scope, state, token, "cultivate", protocol)
        for tool_name in ("repo_commit", "repo_push"):
            decision = ac.get_tool_registry().authorize_tool(
                tool_name, followup, enforce=True, arguments=arguments, policy=policy,
            )
            assert decision.allowed, decision.as_log_fields()
        pushed = repository.repo_push.func(**arguments, runtime=SimpleNamespace(context=followup))
        assert pushed["ok"]
        assert pushed["test_evidence"] == {
            "head_sha": tested_head,
            "passed_locally": [queued["suite"]],
            "not_run_locally_no_suite": ["browser"],
        }
        assert _git(Path(scope.canonical_origin), "rev-parse", scope.destination_ref) == tested_head
    finally:
        reset_current_turn(turn_token)


@pytest.mark.asyncio
@pytest.mark.usefixtures("repository_git_policy")
async def test_repo_test_checkout_ttl_chain_excludes_heavy_queue(tmp_path, monkeypatch):
    """Three real queue/handoff cycles; queue, run and delivery exceed the TTL."""
    from datetime import UTC, datetime, timedelta
    from unittest.mock import AsyncMock

    from mimir import access_control as ac, event_logger, repo_test_jobs
    from mimir.agent import _create_turn_auth_context
    from mimir.models import AgentEvent, InformationFlowLabels
    from mimir.plugins.core import selected_policy_registry
    from mimir_cultivate import forge, policy as cultivate_policy
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    scope, lease = state.action_scope, state.checkout_lease
    identity = (str(lease.path), lease.recovery_id)
    initial_metadata = repository._metadata(lease)
    clock = [datetime.now(UTC)]

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock[0]

    monkeypatch.setattr(repository, "datetime", Clock)
    monkeypatch.setattr(cultivate_policy, "datetime", Clock)
    monkeypatch.setattr(event_logger, "log_event_sync", lambda *_a, **_kw: None)
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(lease.lease_root))
    policy = selected_policy_registry()
    protocol = policy.scoped_actions["cultivate"]
    authority = ac.build_trigger_service_principal(
        canonical="poller:github-activity", trigger="poller", profile="github",
        tier=ac.CapabilityTier.SCOPED_WITH_PROVENANCE,
        capabilities=tuple(policy.authority_profiles["github"]),
        creation_path="mimir.pollers.run_poller", policy=policy, poller_owner="cultivate",
    )
    auth = ac.create_auth_context(
        AgentEvent(trigger="poller", channel_id="poller:github-activity", source="poller",
                   service_principal=authority.canonical, service_authority=authority,
                   extra={"poller_name": "github-activity", "items": []}),
        enforce=True, ifc_labels=InformationFlowLabels(), policy=policy,
    )
    auth = replace(auth, repo_pr_scope_registry=RepoPRScopeRegistry((state,)))
    auth.ifc_state.pr_checkout_author_trust[scope.scope_id] = True
    auth.scoped_pr_grants.issue(scope)
    token = ac.consume_scoped_pr_checkout(auth, scope, "cultivate")
    assert ac.observe_scoped_pr_checkout(auth, scope, state, token, "cultivate", protocol)
    delivered = AsyncMock(return_value=True)
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", delivered)
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    monkeypatch.setattr(forge, "_client", lambda _: object())
    monkeypatch.setattr(forge, "_live_pr_head", lambda *_: scope.observed_head_sha)
    monkeypatch.setattr(forge, "pr_trust_verdict", lambda *_: True)
    monkeypatch.setattr(forge, "remediation_checkout_preflight", lambda *_: (state, None))
    monkeypatch.setattr(ac, "_github_repo_from_remote", lambda _: scope.canonical_repo)
    real = repository.RepoProjectTests
    runs = []

    def assert_pending_survives():
        def no_reclamation_commands(_argv):
            pytest.fail("pending checkout reached reclamation proof")

        assert registry.has_pending_checkout(lease)
        assert lease.is_active
        assert repository.active_pr_checkout_lease_for_path(lease.path) is not None
        assert repository.reclaim_expired_pr_checkout_leases(
            lease.lease_root, now=clock[0], runner=no_reclamation_commands,
            event_logger=lambda *_a, **_kw: None,
        ) == []
        assert lease.path.is_dir()

    async def runner(*args, **kwargs):
        # No lease-start marker yet: model waiting behind a heavy holder for
        # longer than the checkout's entire TTL. The snapshot root flock has
        # already been released, so the real reaper can run here.
        clock[0] += timedelta(hours=3)
        assert_pending_survives()
        started = _lease_start(kwargs["identifier"], repository.time.monotonic())
        clock[0] += timedelta(minutes=20)
        assert_pending_survives()
        runs.append(kwargs["identifier"])
        return CollectedExecutionResult(0, b"1 passed in 0.01s\n", started, False, False, 0, 0)

    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    for index in range(3):
        turn = _ifc_turn(auth)
        turn.turn_id = f"queue-{index}"
        turn_token = set_current_turn(turn)
        try:
            queued = await repository.repo_test.coroutine(
                scope.canonical_repo, scope.pr_number, runtime=SimpleNamespace(context=auth),
            )
        finally:
            reset_current_turn(turn_token)
        job = registry.jobs[queued["job_id"]]
        assert job.grant_binding.lease_identity == identity
        # Even scheduling the worker may take longer than the original TTL.
        clock[0] += timedelta(hours=3)
        assert_pending_survives()
        await job.task
        assert job.record["status"] == "completed", job.record
        assert job.record["result"]["evidence"] is True
        assert lease.expires_at == clock[0] + timedelta(hours=2)
        assert job.record["delivered"]
        # Delivery to the dispatcher is NOT consumption of the reservation.
        clock[0] += timedelta(minutes=90)
        assert_pending_survives()
        event = delivered.call_args.args[0]
        followup = _create_turn_auth_context(
            event, None, policy_version=None, enforce=True,
            ifc_labels=job.labels, policy=policy,
        )
        assert followup.scoped_pr_grants is not None
        turn = _ifc_turn(followup)
        turn.turn_id = f"completion-{index}"
        turn_token = set_current_turn(turn)
        try:
            token = ac.consume_scoped_pr_checkout(followup, scope, "cultivate")
            result = repository.checkout_scoped_pr(
                scope.canonical_repo, scope.pr_number, SimpleNamespace(context=followup),
            )
            assert result["status"] == "resumed"
            assert ac.observe_scoped_pr_checkout(
                followup, scope, state, token, "cultivate", protocol,
            )
        finally:
            reset_current_turn(turn_token)
        assert lease.expires_at == clock[0] + timedelta(hours=2)
        assert not registry.has_pending_checkout(lease)
        assert state.checkout_lease is lease
        metadata = repository._metadata(lease)
        assert json.loads((lease.path / repository._METADATA).read_text()) == metadata
        for key in initial_metadata.keys() - {"expires_at", "last_turn_id"}:
            assert metadata[key] == initial_metadata[key]
        clock[0] += timedelta(minutes=90)
        assert lease.is_active
        auth = followup
    assert len(runs) == 6  # both legs of all three queued jobs
    # Historical delivered jobs must not exempt an unattended lease.
    clock[0] += timedelta(minutes=31)
    assert not lease.is_active
    [reclaimed] = repository.reclaim_expired_pr_checkout_leases(
        lease.lease_root, now=clock[0], event_logger=lambda *_a, **_kw: None,
    )
    assert reclaimed.reclaimed
    assert not lease.path.exists()


def test_checkout_reaper_rechecks_job_before_rename(tmp_path, monkeypatch):
    from unittest.mock import AsyncMock

    from mimir import repo_test_jobs
    from mimir.access_control import RepoTestGrantBinding

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    scope, lease = state.action_scope, state.checkout_lease
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock())
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    binding = RepoTestGrantBinding(
        scope, frozenset(), (str(lease.path), lease.recovery_id),
        scope.observed_head_sha, scope.observed_head_sha, lease.last_turn_id, None,
    )
    steps = []

    def on_step(step):
        steps.append(step)
        if step == "rename":
            registry.jobs["pending"] = repo_test_jobs.RepoTestJob({}, grant_binding=binding)

    with pytest.raises(repository._LeaseBecameActive):
        repository._reclaim_tombstone(lease, lambda: set(), on_step)
    assert steps == ["rename"]
    assert lease.path.is_dir()


@pytest.mark.parametrize("symlink", ["metadata", "git_directory"])
def test_checkout_ttl_renewal_refuses_symlink_write(tmp_path, monkeypatch, symlink):
    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    lease = state.checkout_lease
    before = repository._metadata(lease)
    metadata = lease.path / repository._METADATA
    target = tmp_path / "renewal-target"
    if symlink == "metadata":
        metadata.rename(target)
        metadata.symlink_to(target)
    else:
        metadata.parent.rename(target)
        metadata.parent.symlink_to(target, target_is_directory=True)
        target = target / metadata.name
    contents = target.read_bytes()
    with pytest.raises(RuntimeError, match="symlink"):
        repository._renew_pr_checkout_handoff(lease, last_turn_id="completion")
    assert target.read_bytes() == contents
    assert repository._metadata(lease) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("channel,leased", [(False, True), (True, False)])
async def test_repo_test_synchronous_fallback_unchanged(tmp_path, monkeypatch, channel, leased):
    from mimir.models import AuthContext
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    if not leased:
        monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE")
    monkeypatch.setattr(repository, "_state", lambda *args: state)
    real = repository.RepoProjectTests

    async def runner(*args, **kwargs):
        return CollectedExecutionResult(0, b"", (
            _lease_start(kwargs["identifier"], repository.time.monotonic()) if leased else b""
        ), False, False, 0, 0)

    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    runtime = SimpleNamespace(context=replace(_untainted_ifc_auth(), channel_id="async-test" if channel else None))
    result = await repository.repo_test.coroutine(state.repo, state.pr_number, runtime=runtime)
    assert result["ok"] and result["code"] == "tests_passed"
    assert state.full_tested_head == state.action_scope.observed_head_sha


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["queue_timeout", "failure"])
async def test_repo_test_async_completion_preserves_refusal_and_failure_nodes(tmp_path, monkeypatch, outcome):
    from mimir import repo_test_jobs
    from mimir.models import AuthContext
    from mimir_cultivate.contained_execution import CollectedExecutionResult
    from unittest.mock import AsyncMock

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    delivered = AsyncMock(return_value=True)
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", delivered)
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    monkeypatch.setattr(repository, "_state", lambda *args: state)
    real = repository.RepoProjectTests

    async def runner(*args, **kwargs):
        if outcome == "queue_timeout":
            return CollectedExecutionResult(124, b"", b"", False, False, 0, 0)
        return CollectedExecutionResult(
            1, (
                b"================ short test summary info ================\n"
                b"FAILED tests/test_changed.py::test_changed - AssertionError\n"
                b"================ 1 failed in 0.01s ================\n"
            ), _lease_start(kwargs["identifier"], repository.time.monotonic()),
            False, False, 0, 0,
        )

    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    queued = await repository.repo_test.coroutine(
        state.repo, state.pr_number, ("tests/test_changed.py",),
        runtime=SimpleNamespace(context=replace(_untainted_ifc_auth(), channel_id="repo-test-outcome")),
    )
    await registry.jobs[queued["job_id"]].task
    event = delivered.call_args.args[0]
    result = json.loads(event.content)["result"]
    assert state.full_tested_head is None
    if outcome == "queue_timeout":
        assert result["code"] == "repo_test_lease_wait_timeout"
    else:
        assert result["code"] == "tests_failed"
        assert result["command"] == result["legs"][0]["command"] == [
            "/usr/bin/true", "tests/test_changed.py",
        ]
        assert result["legs"][0]["failing_node_ids"] == ["tests/test_changed.py::test_changed"]
        assert result["failing_node_ids"] == ["tests/test_changed.py::test_changed"]


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["queued", "class-blocked", "running"])
async def test_repo_test_async_cancel_reaps_heavy_helper_and_ticket(tmp_path, monkeypatch, phase):
    import signal
    import time
    from mimir import repo_test_jobs
    from mimir.models import AuthContext
    from mimir_cultivate.contained_execution import CollectedExecutionResult
    from tests.test_heavy_run_script import _wait
    from unittest.mock import AsyncMock

    state = _repo_test_lease_fixture(tmp_path, monkeypatch, command="/bin/sleep 60")
    if phase == "queued":
        intent = tmp_path / "heavy.lock.intent"
        intent.mkdir()
        (intent / "owner").write_text('{"tier":"large"}')
        (intent / "heartbeat").write_text("1\n")
    elif phase == "class-blocked":
        monkeypatch.setenv("MIMIR_HEAVY_EXCLUSIVE_CLASS", "rust-lib")
        class_holder = tmp_path / "heavy.lock.lease"
        class_holder.mkdir()
        (class_holder / "owner").write_text('{"tier":"medium","exclusive_class":"rust-lib"}')
        (class_holder / "heartbeat").write_text("1\n")
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    monkeypatch.setattr(repo_test_jobs, "_REGISTRY", registry)
    monkeypatch.setattr(repository, "_state", lambda *args: state)
    real = repository.RepoProjectTests
    processes = []

    async def runner(argv, capability, env, projections, **kwargs):
        process = await asyncio.create_subprocess_exec(
            *argv, cwd=capability.path, env=env,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        processes.append(process)
        try:
            out, err = await process.communicate()
            return CollectedExecutionResult(process.returncode, out, err, False, False, 0, 0)
        except asyncio.CancelledError:
            os.killpg(process.pid, signal.SIGTERM)
            await asyncio.shield(process.wait())
            raise

    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    queued = await repository.repo_test.coroutine(
        state.repo, state.pr_number, runtime=SimpleNamespace(context=replace(_untainted_ifc_auth(), channel_id="cancel-repo-test")),
    )
    if phase == "class-blocked":
        await asyncio.to_thread(
            _wait, lambda: any((tmp_path / "heavy.lock.queue").glob("*/wait_reason")), 5,
        )
        marker, = (tmp_path / "heavy.lock.queue").glob("*/wait_reason")
        assert marker.read_text().strip() == "exclusive_class:rust-lib"
        assert not (tmp_path / "heavy.lock.lease2").exists()
    else:
        marker = tmp_path / ("heavy.lock.queue" if phase == "queued" else "heavy.lock.lease")
        await asyncio.to_thread(_wait, lambda: (
            any(marker.glob("[0-9]*")) if phase == "queued" else (marker / "heartbeat").exists()
        ))
    await registry.cancel(queued["job_id"])
    assert processes and processes[0].returncode is not None
    assert not list((tmp_path / "heavy.lock.queue").glob("[0-9]*"))
    assert (tmp_path / "heavy.lock.lease").exists() is (phase == "class-blocked")
    assert not (tmp_path / "heavy.lock.lease2").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("attested", [False, True])
async def test_repo_test_async_attestation_integrity_fails_closed(tmp_path, monkeypatch, attested):
    from mimir import repo_test_jobs, access_control
    from unittest.mock import AsyncMock

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(access_control, "pr_checkout_lease_attestation",
                        lambda *args: SimpleNamespace(ok=attested))
    real = repository.RepoProjectTests
    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real(
        state, checkout_factory=_test_checkout_factory,
    ))
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    queued = await repository._queue_repo_test(
        registry, SimpleNamespace(context=_untainted_ifc_auth()), state, (), None,
    )
    job = registry.jobs[queued["job_id"]]
    assert job.labels.sources[-1].integrity == ("trusted" if attested else "untrusted")
    await registry.cancel(job.job_id)


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", [None, "unknown worker id", "cleanup unverified"])
async def test_repo_test_recovery_requires_confirmed_worker_retirement(monkeypatch, reason):
    from mimir_cultivate.worklink import worker_client
    from unittest.mock import AsyncMock

    cancel = AsyncMock(side_effect=RuntimeError(reason) if reason else None)
    monkeypatch.setattr(worker_client, "WorkerClient", lambda _: SimpleNamespace(cancel=cancel))
    if reason == "cleanup unverified":
        with pytest.raises(RuntimeError, match="cleanup unverified"):
            await repository.recover_repo_test_job({"workers": ["identity"]})
    else:
        await repository.recover_repo_test_job({"workers": ["identity"]})
    cancel.assert_awaited_once_with("identity")


@pytest.mark.asyncio
async def test_repo_test_retained_async_refuses_expired_effect_scope(tmp_path, monkeypatch):
    from contextlib import contextmanager
    from mimir import repo_test_jobs
    from mimir_cultivate.policy import RetainedFactoryScope
    from mimir_cultivate.worklink import retained_scope
    from unittest.mock import AsyncMock

    scope = RetainedFactoryScope(
        issue_id=9, signature="signature", occurrence_id="occurrence", run_id="run",
        attempt=1, session="session", repository="o/r", branch="worklink/fix",
        sandbox=str(tmp_path),
    )
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setattr(repository, "RepoGitTools", lambda **kwargs: SimpleNamespace(
        validated_checkout_root=lambda: tmp_path,
        _command=lambda args: SimpleNamespace(stdout="a" * 40),
    ))
    monkeypatch.setattr(repository, "_configured_command",
                        lambda *args: (("/usr/bin/true",), {}, "fixture", "unit", True))

    @contextmanager
    def expired(*args):
        yield SimpleNamespace(scope=None)

    monkeypatch.setattr(retained_scope, "retained_factory_effect_lease", expired)
    executor = AsyncMock(return_value=repository.ProjectTestResult(True, "tests_passed", 0))
    prepare = AsyncMock(return_value=SimpleNamespace(
        checkout=SimpleNamespace(path=tmp_path),
    ))
    monkeypatch.setattr(repository, "RepoProjectTests",
                        lambda **kwargs: SimpleNamespace(
                            prepare=prepare, execute_prepared=executor, close_prepared=AsyncMock(),
                        ))
    registry = repo_test_jobs.RepoTestJobRegistry(tmp_path / "jobs", AsyncMock(return_value=True))
    with pytest.raises(repository.ProjectTestRefusal) as refusal:
        await repository._queue_repo_test(
            registry, SimpleNamespace(context=_untainted_ifc_auth()), scope, (), None,
        )
    assert refusal.value.detail == "lease_expired"
    assert not refusal.value.execution_started
    assert registry.jobs == {}
    executor.assert_not_called()
    prepare.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("wrapper,mode,main_slots", [
    ("checkout", "medium", "3"),
    ("deployment", "medium", "3"),
    ("deployment", "large", "3"),
    ("both", "medium", None),
    ("deployment", "no_lease", "3"),
])
@pytest.mark.parametrize("selectors", [(), ("tests/test_changed.py",)])
async def test_repo_test_lease_wraps_every_leg(tmp_path, monkeypatch, wrapper, mode, main_slots, selectors):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch, wrapper=wrapper != "deployment")
    monkeypatch.setenv("MIMIR_HEAVY_EXCLUSIVE_CLASS", "rust-lib")
    if main_slots is not None:
        monkeypatch.setenv("MIMIR_HEAVY_MAIN_SLOTS", main_slots)
    expected_wrapper = (
        "./scripts/heavy_run.sh" if wrapper == "checkout" else
        str(_copy_lease_helpers(Path(repository.PYTEST_GUARD_ROOT)))
    )
    if mode == "large":
        monkeypatch.setenv("MIMIR_HEAVY_TIER", "large")
        monkeypatch.setenv("MIMIR_HEAVY_LOCK_TIMEOUT", "20000")
    if mode == "no_lease":
        monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE")
    calls, events, closed = [], [], []

    async def log_event(name, **fields):
        events.append((name, fields))

    monkeypatch.setattr(repository, "safe_log_event", log_event)

    async def runner(argv, capability, env, projections, **kwargs):
        calls.append((argv, env, kwargs))
        stderr = (
            _lease_start(kwargs["identifier"], repository.time.monotonic(), b"leg stderr")
            if argv[0] == "sh" else b"leg stderr"
        )
        return CollectedExecutionResult(0, b"ok", stderr, False, False, 0, 0)

    def checkout(source, **kwargs):
        return SimpleNamespace(path=source, capability=SimpleNamespace(path=source),
                               close=lambda: closed.append(True))

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=checkout,
    ).execute(selectors)
    assert result.ok and len(calls) == 2 and closed == [True]
    for index, (argv, env, kwargs) in enumerate(calls):
        paths = selectors or (() if index == 0 else ("tests", "plugins/cultivate/tests"))
        if mode in {"medium", "large"}:
            assert argv[:5] == ("sh", expected_wrapper, "timeout", "-k", "10s")
            budget = float(argv[5][:-1])
            if selectors:
                assert 0 < budget <= 1800
            else:
                assert budget == (3000, 4200)[index]
            assert argv[6:9] == ("python3", "-c", repository._LEASE_RUN_START)
            assert argv[10:] == ("/usr/bin/true", *paths)
            assert env["MIMIR_HEAVY_TIER"] == mode
            assert env["MIMIR_HEAVY_EXCLUSIVE_CLASS"] == "rust-lib"
            assert env.get("MIMIR_HEAVY_MAIN_SLOTS") == main_slots
            lease_timeout = 20000 if mode == "large" else 14400
            assert env["MIMIR_HEAVY_LOCK_TIMEOUT"] == str(lease_timeout)
            assert kwargs["timeout_s"] == float(argv[5][:-1]) + lease_timeout + 20
        else:
            assert argv == ("/usr/bin/true", *paths)
            assert "MIMIR_HEAVY_EXCLUSIVE_CLASS" not in env
            assert "MIMIR_HEAVY_MAIN_SLOTS" not in env
            if selectors:
                assert 0 < kwargs["timeout_s"] <= 1800
            else:
                assert kwargs["timeout_s"] == (3000, 4200)[index]
        assert env.get("MIMIR_PLUGINS") == (None if index == 0 else "cultivate")
    assert result.stderr == "leg stderr"
    assert all(leg["stderr"] == "leg stderr" for leg in result.legs)
    assert not events


@pytest.mark.asyncio
@pytest.mark.parametrize("unavailable", ["both", "heavy_run.sh", "heavy_run.py", "redirected"])
async def test_repo_test_missing_lease_helper_refuses_and_notifies(
    tmp_path, monkeypatch, caplog, unavailable,
):
    import importlib
    from unittest.mock import AsyncMock

    state = _repo_test_lease_fixture(tmp_path, monkeypatch, wrapper=False)
    guard_root = Path(repository.PYTEST_GUARD_ROOT)
    if unavailable == "both":
        missing_paths = [guard_root / name for name in ("heavy_run.sh", "heavy_run.py")]
    else:
        _copy_lease_helpers(guard_root)
        missing = guard_root / ("heavy_run.py" if unavailable == "redirected" else unavailable)
        missing.unlink()
        missing_paths = [missing]
        if unavailable == "redirected":
            checkout_helper = state.checkout_lease.path / "heavy_run.py"
            checkout_helper.write_text("raise SystemExit(0)\n")
            missing.symlink_to(checkout_helper)
    events = AsyncMock()
    monkeypatch.setattr(repository, "safe_log_event", events)
    notice = AsyncMock(return_value=True)
    monkeypatch.setattr(importlib.import_module("mimir.tools.operator_alert"), "send_operator_notice", notice)
    calls, closed = [], []

    async def runner(*args, **kwargs):
        calls.append(args)
        pytest.fail("a configured lease must not start a worker without a helper")

    def checkout(source, **kwargs):
        snapshot = _test_checkout_factory(source)
        snapshot.close = lambda: closed.append(True)
        return snapshot

    with pytest.raises(repository.ProjectTestRefusal) as error:
        await repository.RepoProjectTests(state, runner=runner, checkout_factory=checkout).execute()
    assert error.value.code == "repo_test_lease_helper_missing"
    assert not error.value.execution_started
    for path in missing_paths:
        assert str(path) in str(error.value)
        assert str(path) in caplog.text
    events.assert_awaited_once_with(
        "repo_test_lease_warning", reason_code="wrapper_missing", level="warning",
        missing_helpers=[str(path) for path in missing_paths],
        repository=state.repo, pull_request=state.pr_number,
    )
    notice.assert_awaited_once_with(str(error.value))
    assert "Restore the executor image's lease helper" in notice.call_args.args[0]
    assert not calls and closed == [True]
    assert state.full_tested_head is None


@pytest.mark.asyncio
async def test_repo_test_wrapped_uv_keeps_config_and_cache_protections(tmp_path, monkeypatch):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    root = state.checkout_lease.path
    (root / "tools").mkdir()
    uv = root / "tools/uv"
    uv.write_text("#!/bin/sh\nexit 0\n")
    uv.chmod(0o755)
    _configure_test_suites(
        tmp_path / "home", state, test_suites=_two_leg_suites("env -u MIMIR_PLUGINS ./tools/uv run pytest -q"),
    )

    async def runner(argv, capability, env, projections, **kwargs):
        assert argv[0:2] == ("sh", "./scripts/heavy_run.sh")
        assert argv[10:14] == ("./tools/uv", "run", "pytest", "-q")
        assert env["UV_NO_CONFIG"] == "1"
        assert env["UV_CACHE_DIR"] == env["XDG_CACHE_HOME"] + "/uv"
        assert "HOME" not in env
        return CollectedExecutionResult(
            0, b"", _lease_start(kwargs["identifier"], repository.time.monotonic()), False, False, 0, 0,
        )

    assert (await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ).execute()).ok


@pytest.mark.asyncio
async def test_repo_test_lease_queue_does_not_spend_multileg_run_budget(tmp_path, monkeypatch):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    now, budgets = [100.0], []
    monkeypatch.setattr(repository, "time", SimpleNamespace(monotonic=lambda: now[0]))

    async def runner(argv, capability, env, projections, **kwargs):
        budgets.append(float(argv[5][:-1]))
        # Queue for longer than the entire repo_test run budget, on BOTH legs.
        now[0] += 5000
        started = now[0]
        now[0] += 6 if len(budgets) == 1 else 4
        return CollectedExecutionResult(
            0 if len(budgets) == 1 else 124, b"",
            _lease_start(kwargs["identifier"], started), False, False, 0, 0,
        )

    result = await repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory, timeout=10,
    ).execute(("tests/test_changed.py",))
    assert budgets == [10, 4]
    assert result.code == "test_timeout" and result.failed_leg == "cultivate"
    assert result.legs[-1]["timed_out"]
    assert state.full_tested_head is None


@pytest.mark.asyncio
@pytest.mark.parametrize("started", [False, True])
@pytest.mark.parametrize("outcome", ["exit124", "exit137", "controller_timeout"])
async def test_repo_test_lease_wait_timeout_is_not_test_failure(tmp_path, monkeypatch, started, outcome):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    closed = []

    async def runner(argv, capability, env, projections, **kwargs):
        return CollectedExecutionResult(
            {"exit124": 124, "exit137": 137, "controller_timeout": None}[outcome], b"",
            _lease_start(kwargs["identifier"], repository.time.monotonic()) if started else b"",
            outcome == "controller_timeout", False, 0, 0,
        )

    def checkout(source, **kwargs):
        return SimpleNamespace(path=source, capability=SimpleNamespace(path=source),
                               close=lambda: closed.append(True))

    executor = repository.RepoProjectTests(state, runner=runner, checkout_factory=checkout)
    if started:
        expected = "test_killed" if outcome == "exit137" else "leg_deadline_exceeded"
        assert (await executor.execute()).code == expected
    else:
        with pytest.raises(repository.ProjectTestRefusal) as error:
            await executor.execute()
        assert error.value.code == "repo_test_lease_wait_timeout"
        assert error.value.execution_started is False
    assert closed == [True] and state.full_tested_head is None


@pytest.mark.asyncio
async def test_repo_test_lease_wait_refusal_reaches_tool_without_failure_guidance(tmp_path, monkeypatch):
    from mimir.tools.refusals import ToolPolicyRefusal
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    # Worklink's inherited HOME can contain tmp_path; the fake lock must
    # stay outside the controller home so the test reaches the lease wait.
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setattr(repository, "_state", lambda *args: state)
    real_runner = repository.RepoProjectTests

    async def runner(*args, **kwargs):
        return CollectedExecutionResult(124, b"", b"", False, False, 0, 0)

    monkeypatch.setattr(repository, "RepoProjectTests", lambda state: real_runner(
        state, runner=runner, checkout_factory=_test_checkout_factory,
    ))
    scope = state.action_scope
    with pytest.raises(ToolPolicyRefusal, match="repo_test_lease_wait_timeout") as error:
        await repository.repo_test.coroutine(
            scope.canonical_repo, scope.pr_number, ("tests/test_changed.py",),
        )
    assert not error.value.__cause__.execution_started
    assert "No tests ran" in str(error.value)
    assert "Hold publication" not in str(error.value)
    assert state.full_tested_head is None


@pytest.mark.asyncio
@pytest.mark.parametrize("override", ["controller_path", "./tools/timeout", "../timeout"])
async def test_repo_test_lease_timeout_override_cannot_run_untrusted_paths(tmp_path, monkeypatch, override):
    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    _copy_lease_helpers(Path(repository.PYTEST_GUARD_ROOT))
    if override == "controller_path":
        override = str(tmp_path / "home" / "timeout")
    monkeypatch.setenv("MIMIR_HEAVY_TIMEOUT_TOOL", override)
    closed = []

    async def forbidden(*args, **kwargs):
        pytest.fail("an unsafe override must not reach the worker")

    def checkout(source, **kwargs):
        return SimpleNamespace(path=source, capability=SimpleNamespace(path=source),
                               close=lambda: closed.append(True))

    with pytest.raises(repository.ProjectTestRefusal) as error:
        await repository.RepoProjectTests(state, runner=forbidden, checkout_factory=checkout).execute()
    assert error.value.code == "test_config_invalid"
    assert closed == [True]


@pytest.mark.asyncio
@pytest.mark.parametrize("telemetry", ["missing", "nan", "before_launch", "future", "no_newline"])
async def test_repo_test_lease_invalid_start_fails_closed(tmp_path, monkeypatch, telemetry):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(repository, "time", SimpleNamespace(monotonic=lambda: 100.0))
    closed = []

    async def runner(argv, capability, env, projections, **kwargs):
        stderr = b"" if telemetry == "missing" else _lease_start(
            kwargs["identifier"], {"nan": "nan", "before_launch": 99, "future": 101, "no_newline": 100}[telemetry],
        )
        if telemetry == "no_newline":
            stderr = stderr.rstrip(b"\n")
        return CollectedExecutionResult(0, b"", stderr, False, False, 0, 0)

    def checkout(source, **kwargs):
        return SimpleNamespace(path=source, capability=SimpleNamespace(path=source),
                               close=lambda: closed.append(True))

    with pytest.raises(repository.ProjectTestRefusal) as error:
        await repository.RepoProjectTests(state, runner=runner, checkout_factory=checkout).execute()
    assert error.value.code == "test_containment_unavailable"
    assert closed == [True] and state.full_tested_head is None


@pytest.mark.parametrize("platform,available,override,expected", [
    ("linux", {"timeout", "gtimeout"}, None, "timeout"),
    ("darwin", {"timeout", "gtimeout"}, None, "gtimeout"),
    ("linux", {"gtimeout"}, None, "gtimeout"),
    ("darwin", {"timeout"}, None, "timeout"),
    ("linux", set(), "/custom/timeout", "/custom/timeout"),
])
def test_repo_test_lease_timeout_tool_selection(monkeypatch, platform, available, override, expected):
    monkeypatch.setattr(repository, "sys", SimpleNamespace(platform=platform))
    monkeypatch.setattr(repository.shutil, "which", lambda name, **kwargs: name if name in available else None)
    env = {"PATH": "/fixed/path"}
    if override:
        env["MIMIR_HEAVY_TIMEOUT_TOOL"] = override
    argv = repository._lease_test_command(("test",), env, "id", 12, wrapper="./scripts/heavy_run.sh")
    assert argv[2:6] == (expected, "-k", "10s", "12s")


@pytest.mark.asyncio
@pytest.mark.parametrize("deployment", [False, True], ids=["checkout", "deployment"])
@pytest.mark.parametrize("outcome", ["pass", "run_timeout", "queue_timeout"])
async def test_repo_test_real_lease_and_run_timeout(tmp_path, monkeypatch, outcome, deployment):
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    state = _repo_test_lease_fixture(tmp_path, monkeypatch, wrapper=not deployment)
    root = state.checkout_lease.path
    wrapper = (_copy_lease_helpers(Path(repository.PYTEST_GUARD_ROOT)) if deployment
               else root / "scripts/heavy_run.sh")
    command = "/usr/bin/true" if outcome != "run_timeout" else "/bin/sleep 5"
    if outcome == "pass":
        payload = root / "check-lease.sh"
        payload.write_text(
            '#!/bin/sh\n'
            'test "$MIMIR_HEAVY_LOCK_HELD" = 1 && test -d "$MIMIR_HEAVY_LOCK_FILE.lease"\n'
        )
        payload.chmod(0o755)
        command = "./check-lease.sh"
    _configure_test_suites(tmp_path / "home", state, test_suites=[{
        "name": "lint", "default": True, "command": command,
    }])
    if outcome == "queue_timeout":
        # Scale only the fixture copy's outer timeout to keep the test fast.
        wrapper.write_text(wrapper.read_text().replace(
            '${MIMIR_HEAVY_LOCK_TIMEOUT:-7200}', "0.3",
        ))
        intent = tmp_path / "heavy.lock.intent"
        intent.mkdir()
        (intent / "owner").write_text('{"tier":"large"}')
        (intent / "heartbeat").write_text("1\n")
    calls = []

    async def runner(argv, capability, env, projections, **kwargs):
        calls.append(argv)
        process = await asyncio.to_thread(
            subprocess.run, argv, cwd=capability.path, env=env, capture_output=True, check=False,
            timeout=5,
        )
        return CollectedExecutionResult(
            process.returncode, process.stdout, process.stderr, False, False, 0, 0,
        )

    executor = repository.RepoProjectTests(
        state, runner=runner, checkout_factory=_test_checkout_factory,
        timeout=0.3 if outcome == "run_timeout" else 10,
    )
    if outcome == "queue_timeout":
        with pytest.raises(repository.ProjectTestRefusal) as error:
            await executor.execute(suite="lint")
        assert error.value.code == "repo_test_lease_wait_timeout"
        assert not error.value.execution_started
    else:
        result = await executor.execute(suite="lint")
        assert result.code == ("tests_passed" if outcome == "pass" else "test_timeout")
        assert "\x1erepo-test-" not in result.stderr
    assert calls[0][:2] == ("sh", str(wrapper) if deployment else "./scripts/heavy_run.sh")
    assert not (tmp_path / "heavy.lock.lease").exists()
    assert not (tmp_path / "heavy.lock.lease2").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("leg_count", [4, 5])
async def test_repo_test_legs_count_bound(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, leg_count: int,
) -> None:
    from mimir_cultivate.contained_execution import CollectedExecutionResult

    _origin, _source, _scope, state = _repo_scope_and_state(tmp_path)
    home = tmp_path / "home"
    suites = [{"name": "python", "default": True, "legs": [
        {"name": f"leg-{index}", "command": "/usr/bin/true"}
        for index in range(leg_count)
    ]}]
    _configure_test_suites(home, state, test_suites=suites)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    calls = []

    async def runner(*args, **kwargs):
        calls.append(args)
        return CollectedExecutionResult(0, b"", b"", False, False, 0, 0)

    def checkout(*args, **kwargs):
        assert leg_count == 4, "over-limit suites must refuse before creating a checkout"
        return _test_checkout_factory(*args, **kwargs)

    executor = repository.RepoProjectTests(state, runner=runner, checkout_factory=checkout)
    if leg_count == 5:
        with pytest.raises(repository.ProjectTestRefusal) as error:
            await executor.execute()
        assert error.value.code == "test_config_invalid" and not error.value.execution_started
        assert calls == [] and state.full_tested_head is None
    else:
        result = await executor.execute()
        assert result.ok and len(result.legs) == len(calls) == 4
        assert result.failed_leg is None


@pytest.mark.asyncio
@pytest.mark.parametrize("env", [
    {"UNLISTED": "cultivate"}, {"PATH": "safe"},
    {"MIMIR_PLUGINS": "cultivate;id"}, {"MIMIR_PLUGINS": "a" * 65},
    {"MIMIR_ACCESS_CONTROL_ENFORCED": 1},
])
async def test_repo_test_legs_reject_env_before_execution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, env: dict,
) -> None:
    _origin, _source, _scope, state = _repo_scope_and_state(tmp_path)
    home = tmp_path / "home"
    suites = _two_leg_suites("/usr/bin/true")
    suites[0]["legs"][1]["env"] = env
    _configure_test_suites(home, state, test_suites=suites)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    (state.checkout_lease.path / "tests").mkdir()
    (state.checkout_lease.path / "plugins/cultivate/tests").mkdir(parents=True)

    def forbidden(*args, **kwargs):
        pytest.fail("invalid leg configuration must not create a checkout")

    with pytest.raises(repository.ProjectTestRefusal) as error:
        await repository.RepoProjectTests(state, checkout_factory=forbidden).execute()
    assert error.value.code == "test_config_invalid" and not error.value.execution_started


@pytest.mark.asyncio
@pytest.mark.parametrize("paths", [["../outside"], ["missing"]])
async def test_repo_test_legs_reject_bad_default_paths_before_execution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, paths: list[str],
) -> None:
    _origin, _source, _scope, state = _repo_scope_and_state(tmp_path)
    home = tmp_path / "home"
    suites = _two_leg_suites("/usr/bin/true")
    suites[0]["legs"][1]["default_paths"] = paths
    _configure_test_suites(home, state, test_suites=suites)
    monkeypatch.setenv("MIMIR_HOME", str(home))

    def forbidden(*args, **kwargs):
        pytest.fail("invalid fallback must not create a checkout")

    with pytest.raises(repository.ProjectTestRefusal) as error:
        await repository.RepoProjectTests(state, checkout_factory=forbidden).execute()
    assert error.value.code in {"test_selector_outside_checkout", "test_selector_not_found"}
    assert not error.value.execution_started
