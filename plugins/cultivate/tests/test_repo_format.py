"""Formatter edits stay inside published PR paths and the attested lease's drafts."""

from __future__ import annotations

import asyncio
from dataclasses import replace
import json
import os
from pathlib import Path
import shlex
import shutil
import stat
import subprocess
import sys
import threading
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest
import yaml

from mimir import access_control
from mimir.plugins.core import policy_scope, selected_policy_registry
from mimir.plugins.manager import load_plugins
from mimir.tools.refusals import ToolPolicyRefusal
from mimir_cultivate import repository
from mimir_cultivate.contained_execution import CollectedExecutionResult
from mimir_cultivate.policy import RepoPRAction
from mimir_cultivate.worklink import format_worker, worker_client, worker_exec
from tests.test_repo_tools import _fixture_git_env, _git, _history_runtime, _repo_scope_and_state


@pytest.fixture(autouse=True)
def selected_policy(monkeypatch):
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_FILE", raising=False)
    monkeypatch.delenv("MIMIR_HEAVY_LOCK_HELD", raising=False)
    with policy_scope(load_plugins(enable="cultivate").policy):
        yield


def configure(tmp_path, monkeypatch, scope, *, command="/usr/bin/true", env=None):
    home = tmp_path / "home"
    home.mkdir(exist_ok=True)
    declaration = {
        "slug": scope.canonical_repo, "root": scope.canonical_root, "mode": "rw",
        "origin": "https://github.com/owner/repo.git", "base_branch": "main",
        "format_command": command,
    }
    if env is not None:
        declaration["format_env"] = env
    (home / "repositories.yaml").write_text(yaml.safe_dump({"repositories": [declaration]}))
    monkeypatch.setenv("MIMIR_HOME", str(home))
    return home


def python_command(code):
    # Resolve through the worker's fixed PATH, not the private controller venv.
    return shlex.join(["python3", "-c", code])


def format_runtime(scope, state, monkeypatch, *, tainted=False):
    runtime = _history_runtime(scope, state, tainted=tainted)
    policy = selected_policy_registry()
    grants = access_control.ScopedPRGrants(
        scope.principal, (scope,), protocols=policy.scoped_actions,
        _issuer=access_control._SCOPED_PR_ISSUER,
    )
    token = grants.consume_checkout("cultivate", scope)
    assert grants.observe_checkout("cultivate", scope, state.checkout_lease, token)
    runtime.context = replace(runtime.context, scoped_pr_grants=grants, _plugin_slot_policy=policy)
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(state.checkout_lease.lease_root))
    return runtime


async def local_runner(argv, capability, environment, projections, **options):
    """Only replace the uid/socket transport; execute the actual declared argv."""
    capability.verify(capability.path)
    assert capability._pr_formatter
    assert worker_client.WorkerClient(capability)._launch_op == "launch_format"
    assert projections == ()
    assert options["retirement"] == "contained_process_tree"
    assert options["timeout_s"] == repository._TIMEOUT_SECONDS
    assert environment["CARGO_NET_OFFLINE"] == "true"
    assert "HOME" not in environment and "GH_TOKEN" not in environment
    completed = await asyncio.to_thread(
        subprocess.run, argv, cwd=capability.path, env=environment, capture_output=True,
    )
    return CollectedExecutionResult(completed.returncode, completed.stdout, completed.stderr, False, False, 0, 0)


@pytest.mark.parametrize("interpreter_under_home", [False, True])
@pytest.mark.asyncio
async def test_repo_format_applies_in_lease_without_staging_or_committing(
    tmp_path, monkeypatch, interpreter_under_home,
):
    _, source, scope, state = _repo_scope_and_state(tmp_path)
    interpreter = None
    if interpreter_under_home:
        # CI installs the controller's venv under HOME. Its absolute executable
        # is private controller material, not a valid worker formatter command.
        home = tmp_path / "home"
        home.mkdir()
        interpreter = home / "controller-python"
        shutil.copy2(Path(sys.executable).resolve(), interpreter)
        monkeypatch.setenv("HOME", str(home))
    # Only command construction observes the synthetic controller executable.
    # The real admission broker must retain the installed interpreter/venv:
    # copying its binary alone does not copy the installed mimir_cultivate.
    with monkeypatch.context() as command_context:
        if interpreter is not None:
            command_context.setattr(sys, "executable", str(interpreter))
        command = python_command(
            "from pathlib import Path; Path('tracked.txt').write_text('formatted\\n')")
    assert shlex.split(command)[0] == "python3"
    configure(tmp_path, monkeypatch, scope, command=command)
    runtime = format_runtime(scope, state, monkeypatch)
    monkeypatch.setattr(repository, "execute_contained", local_runner)
    before_index = _git(state.root, "write-tree")
    result = await repository.repo_format.coroutine("owner/repo", 7, runtime=runtime)
    assert result["ok"] and result["code"] == "formatted"
    assert result["changed_paths"] == ["tracked.txt"]
    assert "tracked.txt" in result["diff_stat"] and len(result["diff_stat"]) <= 4096
    assert (Path(state.root) / "tracked.txt").read_text() == "formatted\n"
    assert (source / "tracked.txt").read_text() == "pull request\n"
    assert _git(state.root, "write-tree") == before_index
    assert _git(state.root, "rev-parse", "HEAD") == scope.observed_head_sha
    assert _git(state.root, "status", "--porcelain") == "M tracked.txt"


@pytest.mark.parametrize("draft", ["unstaged", "staged", "committed", "committed_then_merge"])
@pytest.mark.parametrize("added", [True, False], ids=["added", "modified"])
@pytest.mark.asyncio
async def test_repo_format_admits_local_paths_outside_published_diff(
    tmp_path, monkeypatch, draft, added,
):
    path = "tests/regression\ncase.txt"
    _, _, scope, state = _repo_scope_and_state(
        tmp_path, base_files={} if added else {path: b"existing\n"},
        advance_base=draft == "committed_then_merge",
    )
    root = Path(state.root)
    target = root / path
    target.parent.mkdir(exist_ok=True)
    target.write_text("agent draft\n")
    if draft != "unstaged":
        _git(root, "add", "--", path)
    if draft.startswith("committed"):
        _git(root, "-c", "user.name=test", "-c", "user.email=test@example.com",
             "-c", "commit.gpgsign=false", "commit", "-qm", "local regression")
    if draft == "committed_then_merge":
        _git(root, "-c", "user.name=test", "-c", "user.email=test@example.com",
             "-c", "commit.gpgsign=false", "merge", "--no-ff", "-m", "merge base",
             scope.observed_base_sha)
    head = _git(root, "rev-parse", "HEAD")
    state.record_git_head(scope.scope_id, head)
    before_index = _git(root, "write-tree")
    published_paths = _git(
        root, "diff", "--name-only", "-z",
        f"{scope.observed_base_sha}...{scope.observed_head_sha}",
    ).split("\x00")
    assert path not in published_paths
    configure(tmp_path, monkeypatch, scope, command=python_command(
        f"from pathlib import Path; Path({path!r}).write_text('formatted\\n')"))

    result = await repository._format_in_lease(state, auth_context=None, runner=local_runner)

    assert result["ok"] and result["code"] == "formatted"
    assert result["changed_paths"] == [path]
    assert target.read_text() == "formatted\n"
    assert _git(root, "write-tree") == before_index
    assert _git(root, "rev-parse", "HEAD") == head


@pytest.mark.asyncio
async def test_repo_format_admits_index_draft_even_when_worktree_matches_head(tmp_path, monkeypatch):
    _, _, scope, state = _repo_scope_and_state(tmp_path, base_files={"existing.txt": b"original\n"})
    root = Path(state.root)
    (root / "existing.txt").write_text("staged draft\n")
    _git(root, "add", "existing.txt")
    (root / "existing.txt").write_text("original\n")
    assert _git(root, "diff", "--name-only", "HEAD") == ""
    before_index = _git(root, "write-tree")
    configure(tmp_path, monkeypatch, scope, command=python_command(
        "from pathlib import Path; Path('existing.txt').write_text('formatted\\n')"))

    result = await repository._format_in_lease(state, auth_context=None, runner=local_runner)

    assert result["ok"] and result["changed_paths"] == ["existing.txt"]
    assert (root / "existing.txt").read_text() == "formatted\n"
    assert _git(root, "write-tree") == before_index
    assert _git(root, "rev-parse", "HEAD") == scope.observed_head_sha


@pytest.mark.parametrize("agent_change", [None, "unstaged", "staged", "committed"])
@pytest.mark.asyncio
async def test_repo_format_excludes_base_merge_paths_unless_agent_modified(
    tmp_path, monkeypatch, agent_change,
):
    _, _, scope, state = _repo_scope_and_state(tmp_path, advance_base=True)
    root = Path(state.root)
    _git(root, "-c", "user.name=test", "-c", "user.email=test@example.com",
         "-c", "commit.gpgsign=false", "merge", "--no-ff", "-m", "merge base",
         scope.observed_base_sha)
    assert (root / "main.txt").read_text() == "new main work\n"
    if agent_change is not None:
        (root / "main.txt").write_text("agent draft\n")
        if agent_change != "unstaged":
            _git(root, "add", "main.txt")
        if agent_change == "committed":
            _git(root, "-c", "user.name=test", "-c", "user.email=test@example.com",
                 "-c", "commit.gpgsign=false", "commit", "-qm", "local edit after merge")
    head = _git(root, "rev-parse", "HEAD")
    state.record_git_head(scope.scope_id, head)
    before_index = _git(root, "write-tree")
    before = repository._format_tree(root)
    configure(tmp_path, monkeypatch, scope, command=python_command(
        "from pathlib import Path; Path('tracked.txt').write_text('formatted\\n'); "
        "Path('main.txt').write_text('formatted\\n')"))

    result = await repository._format_in_lease(state, auth_context=None, runner=local_runner)

    if agent_change is None:
        assert not result["ok"] and result["code"] == "format_outside_pr_paths"
        assert result["offending_paths"] == ["main.txt"]
        assert result["reverted"] and result["changed_paths"] == []
        assert repository._format_tree(root) == before
    else:
        assert result["ok"] and result["code"] == "formatted"
        assert result["changed_paths"] == ["main.txt", "tracked.txt"]
        assert (root / "main.txt").read_text() == "formatted\n"
    assert _git(root, "write-tree") == before_index
    assert _git(root, "rev-parse", "HEAD") == head


@pytest.mark.parametrize("outside", ["unrelated.txt", "new.txt", "ignored.txt", "link", "fifo"])
@pytest.mark.asyncio
async def test_repo_format_outside_paths_rolls_back_every_edit_and_preserves_drafts(
    tmp_path, monkeypatch, outside,
):
    _, _, scope, state = _repo_scope_and_state(
        tmp_path, base_files={
            "unrelated.txt": b"old\n", ".gitignore": b"ignored.txt\n", "link": b"untouched\n",
        },
    )
    root = Path(state.root)
    (root / "tracked.txt").write_bytes(b"staged\0draft")
    _git(root, "add", "tracked.txt")
    (root / "tracked.txt").write_bytes(b"unstaged\0draft")
    (root / "ignored.txt").write_text("ignored draft\n")
    before_index = _git(root, "write-tree")
    before = repository._format_tree(root)
    configure(tmp_path, monkeypatch, scope, command=python_command(
        "from pathlib import Path; import os; Path('tracked.txt').write_text('formatted\\n'); "
        + ("Path('link').unlink(); Path('link').symlink_to('tracked.txt')" if outside == "link" else
           "os.mkfifo('fifo')" if outside == "fifo" else f"Path({outside!r}).write_text('outside\\n')")))
    result = await repository._format_in_lease(state, auth_context=None, runner=local_runner)
    assert result["code"] == "format_outside_pr_paths" and not result["ok"]
    assert result["offending_paths"] == [outside]
    assert result["reverted"] and result["changed_paths"] == []
    assert repository._format_tree(root) == before
    assert _git(root, "write-tree") == before_index
    assert _git(root, "rev-parse", "HEAD") == scope.observed_head_sha


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="requires FIFO support")
@pytest.mark.asyncio
async def test_repo_format_fifo_inside_pr_paths_raises_and_restores_all_drafts(
    tmp_path, monkeypatch,
):
    _, _, scope, state = _repo_scope_and_state(
        tmp_path, base_files={"unrelated.txt": b"old\n", ".gitignore": b"ignored.txt\n"},
    )
    root = Path(state.root)
    (root / "tracked.txt").write_bytes(b"staged\0draft")
    _git(root, "add", "tracked.txt")
    (root / "tracked.txt").write_bytes(b"unstaged\0draft")
    (root / "tracked.txt").chmod(0o755)
    (root / "ignored.txt").write_text("ignored draft\n")
    (root / "untracked.txt").write_bytes(b"untracked\0draft")
    (root / "link").symlink_to("unrelated.txt")
    before_index = _git(root, "write-tree")
    before_status = _git(root, "status", "--porcelain")
    before = repository._format_tree(root)
    configure(tmp_path, monkeypatch, scope, command=python_command(
        "from pathlib import Path; import os; "
        "Path('tracked.txt').unlink(); os.mkfifo('tracked.txt')"))
    restore = Mock(wraps=repository._restore_format_tree)
    monkeypatch.setattr(repository, "_restore_format_tree", restore)

    # Only the PR-changed path is touched, so outside-path rollback cannot
    # mask the special-entry guard. Its exception must reach the outer restore.
    with pytest.raises(repository.GitRefusal) as refused:
        await repository._format_in_lease(state, auth_context=None, runner=local_runner)

    assert refused.value.code == "format_tree_unsafe"
    restore.assert_called_once()
    assert repository._format_tree(root) == before
    assert _git(root, "write-tree") == before_index
    assert _git(root, "status", "--porcelain") == before_status
    assert _git(root, "rev-parse", "HEAD") == scope.observed_head_sha


@pytest.mark.parametrize("kind", ["failure", "timeout", "overflow", "cancel"])
@pytest.mark.asyncio
async def test_repo_format_unsuccessful_execution_restores_draft(tmp_path, monkeypatch, kind):
    _, _, scope, state = _repo_scope_and_state(tmp_path)
    configure(tmp_path, monkeypatch, scope)
    root = Path(state.root)
    before = repository._format_tree(root)

    async def failed(*args, **kwargs):
        (root / "tracked.txt").write_text("partial formatting\n")
        if kind == "cancel":
            raise asyncio.CancelledError
        return CollectedExecutionResult(1 if kind == "failure" else 0, b"", b"failed", kind == "timeout",
                                        kind == "overflow", 0, 0)

    if kind == "cancel":
        with pytest.raises(asyncio.CancelledError):
            await repository._format_in_lease(state, auth_context=None, runner=failed)
    else:
        result = await repository._format_in_lease(state, auth_context=None, runner=failed)
        assert result["code"] == "format_failed" and result["reverted"]
    assert repository._format_tree(root) == before


@pytest.mark.parametrize("guard", ["review", "untrusted", "undeclared", "attestation"])
@pytest.mark.asyncio
async def test_repo_format_refuses_before_execution(tmp_path, monkeypatch, guard):
    actions = frozenset(action.value for action in RepoPRAction if action != RepoPRAction.COMMIT)
    _, _, scope, state = _repo_scope_and_state(
        tmp_path, allowed_operations=actions if guard == "review" else None,
    )
    home = configure(tmp_path, monkeypatch, scope)
    if guard == "undeclared":
        data = yaml.safe_load((home / "repositories.yaml").read_text())
        del data["repositories"][0]["format_command"]
        (home / "repositories.yaml").write_text(yaml.safe_dump(data))
    runtime = format_runtime(scope, state, monkeypatch, tainted=guard == "untrusted")
    if guard == "attestation":
        runtime.context.ifc_state.pr_checkout_author_trust.clear()
    invoked = []

    async def unexpected(*args, **kwargs):
        invoked.append(True)
        return CollectedExecutionResult(0, b"", b"", False, False, 0, 0)

    monkeypatch.setattr(repository, "execute_contained", unexpected)
    expected = {
        "review": "scope_action_denied", "untrusted": "untrusted active ingest",
        "undeclared": "format_not_configured.*repositories.yaml", "attestation": "no_author_trust",
    }[guard]
    # Enforcement disabled must not make this write-capable tool review-safe.
    runtime.context = replace(runtime.context, enforcement_enabled=False)
    with pytest.raises(ToolPolicyRefusal, match=expected):
        await repository.repo_format.coroutine("owner/repo", 7, runtime=runtime)
    assert invoked == []


def test_repo_format_policy_does_not_expand_grants_or_read_only_shell():
    policy = load_plugins(enable="cultivate").policy
    tool = policy.tools["repo_format"]
    assert tool.typed_action == RepoPRAction.COMMIT
    assert {"repo_actions", "tainted_writes"} <= tool.memberships
    assert "standing_review" not in tool.memberships
    assert "retained_repo_tools" not in tool.memberships
    assert tool.writes_code_or_state
    assert tool.flow == policy.tools["repo_test"].flow
    assert tool.tier == policy.tools["repo_test"].tier
    assert tool.profiles == policy.tools["repo_commit"].profiles
    assert "repo_format" not in load_plugins(enable="").policy.tools
    for skill in ("github-poller", "github-ci-watch"):
        manifest = json.loads((Path(repository.__file__).parent / "defaults/skills" / skill / "pollers.json").read_text())
        assert "repo_format" in manifest["pollers"][0]["authority"]["capabilities"]
    assert "repo_format" in {item.name for item in repository.REPO_TOOLS}
    argv, reason, _ = access_control.parse_service_shell_argv_with_diagnostics("cargo fmt --all", "repo_review")
    assert argv is None and reason


@pytest.mark.parametrize("field,value", [
    ("format_command", ""), ("format_command", 123), ("format_command", ["cargo", "fmt"]),
    ("format_command", "'unterminated"), ("format_command", "cargo\0fmt"),
    ("format_env", {"HOME": "/tmp"}), ("format_env", {"MIMIR_PLUGINS": "cultivate;evil"}),
    ("format_env", {"RUSTC_WRAPPER": "/tmp/evil"}),
])
def test_repo_format_configuration_validates_like_test_legs(tmp_path, monkeypatch, field, value):
    scope = SimpleNamespace(canonical_repo="owner/repo", canonical_root=str(tmp_path))
    home = configure(tmp_path, monkeypatch, scope)
    data = yaml.safe_load((home / "repositories.yaml").read_text())
    data["repositories"][0][field] = value
    (home / "repositories.yaml").write_text(yaml.safe_dump(data))
    with pytest.raises(ValueError):
        repository.RepositoryInventory.load(home / "repositories.yaml")


def test_repo_format_configuration_accepts_cargo_and_leg_environment(tmp_path, monkeypatch):
    scope = SimpleNamespace(canonical_repo="owner/repo", canonical_root=str(tmp_path))
    home = configure(tmp_path, monkeypatch, scope, command="cargo fmt --all",
                     env={"MIMIR_PLUGINS": "cultivate", "CARGO_HOME": "/opt/mimir-rust/cargo"})
    record = repository.RepositoryInventory.load(home / "repositories.yaml").repository("owner/repo")
    assert record.format_command == "cargo fmt --all"
    assert dict(record.format_env)["MIMIR_PLUGINS"] == "cultivate"


@pytest.mark.parametrize("transition", ["resume", "rebind"])
@pytest.mark.parametrize("operation", ["launch_format", "launch_repo_exec"])
def test_repo_format_worker_accepts_resumed_or_rebound_lease(
    tmp_path, monkeypatch, transition, operation,
):
    _, _, scope, state = _repo_scope_and_state(tmp_path)
    original = state.checkout_lease
    identity = (original.path.stat().st_dev, original.path.stat().st_ino)
    runner = lambda args: subprocess.run(
        args, capture_output=True, text=True, env=_fixture_git_env(),
    )
    if transition == "resume":
        lease = repository.recover_pr_checkout_lease(
            original.path, scope, owner=scope.principal, lease_root=original.lease_root,
            review_state=state, runner=runner,
        )
        assert lease.scope_id == original.scope_id
    else:
        # Clean retained leases are reclaimed into a fresh directory. Preserve
        # an unpublished repair so this exercises the actual in-place rebind.
        # Clone-local config does not inherit the source repository's identity.
        _git(original.path, "config", "user.name", "test")
        _git(original.path, "config", "user.email", "test@example.com")
        _git(original.path, "commit", "--allow-empty", "-qm", "unpublished repair")
        repair_head = _git(original.path, "rev-parse", "HEAD")
        assert repair_head != scope.observed_head_sha
        scope = replace(scope, event_type="pr_ci_failure")
        assert scope.scope_id != original.scope_id
        monkeypatch.setattr(repository, "_observe_current_pr_head", lambda _: scope.observed_head_sha)
        lease, _ = repository.acquire_pr_checkout_lease(
            scope, owner=scope.principal, lease_root=original.lease_root,
            review_state=repository.RepoReviewState(scope), runner=runner,
        )
        assert lease.scope_id == scope.scope_id
        assert _git(lease.path, "rev-parse", "HEAD") == repair_head
    assert lease.path == original.path
    assert lease.recovery_id != original.recovery_id
    assert (lease.path.stat().st_dev, lease.path.stat().st_ino) == identity
    record = json.loads((lease.path / repository._METADATA).read_text())
    assert record["scope_id"] == lease.scope_id
    assert record["recovery_id"] == lease.recovery_id
    assert lease.path.name != f'{record["scope_id"][:16]}-{record["recovery_id"]}'
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(lease.lease_root))
    monkeypatch.setattr(format_worker, "get_identities", lambda: SimpleNamespace(
        mimir_uid=os.getuid(), worklink_gid=os.getgid(),
    ))
    (lease.path / ".git").chmod(0o700)
    (lease.path / repository._METADATA).chmod(0o600)
    fd = os.open(lease.path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        assert format_worker.validate_format_checkout(fd, dict(
            device=identity[0], inode=identity[1], issue=7, attempt=1, op=operation,
        )) == lease.lease_root
        assert stat.S_IMODE((lease.path / ".git").stat().st_mode) == (
            0o755 if operation == "launch_repo_exec" else 0o700
        )
    finally:
        os.close(fd)


@pytest.mark.parametrize("bad", [
    "root_missing", "root_relative", "directory_type", "device", "inode", "directory_owner",
    "parent", "name", "attempt", "issue_type", "issue_zero", "issue",
    "git_owner", "git_group_writable", "git_world_writable",
    "metadata_type", "metadata_size", "metadata_owner",
    "metadata_group_writable", "metadata_world_writable",
    "path", "lease_root", "expiry",
])
@pytest.mark.parametrize("operation", ["launch_format", "launch_repo_exec"])
def test_repo_format_worker_rejects_wrong_lease_fd(tmp_path, monkeypatch, bad, operation):
    _, _, scope, state = _repo_scope_and_state(tmp_path)
    lease = state.checkout_lease
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(lease.lease_root))
    monkeypatch.setattr(format_worker, "get_identities", lambda: SimpleNamespace(
        mimir_uid=os.getuid(), worklink_gid=os.getgid(),
    ))
    (lease.path / ".git").chmod(0o700)
    (lease.path / repository._METADATA).chmod(0o600)
    path = lease.path
    record = json.loads((path / repository._METADATA).read_text())
    expected = "formatter checkout is not the exact PR lease"
    if bad.startswith("root_"):
        # Without the configuration guard, either value resolves to the valid
        # root: later path checks must not mask removal of this guard.
        if bad == "root_missing":
            monkeypatch.chdir(lease.lease_root)
        monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", (
            "" if bad == "root_missing" else os.path.relpath(lease.lease_root)
        ))
        expected = "formatter PR lease root is not configured"
    elif bad == "parent":
        monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(tmp_path))
        record["lease_root"] = str(tmp_path)
    elif bad == "name":
        path = lease.path.with_name("not-a-lease")
        lease.path.rename(path)
        record["path"] = str(path)
    elif bad in {"path", "lease_root"}:
        record[bad] = str(tmp_path / "other")
        expected = "formatter lease identity is mismatched"
    elif bad == "expiry":
        record["expires_at"] = "2000-01-01T00:00:00+00:00"
        expected = "formatter lease expired at 2000-01-01T00:00:00\\+00:00"
    (path / repository._METADATA).write_text(json.dumps(record))
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        observed = os.fstat(fd)
        request = dict(device=observed.st_dev, inode=observed.st_ino, issue=7, attempt=1, op=operation)
        if bad in {"device", "inode", "attempt", "issue"}:
            request[bad] += 1
            if bad == "issue":
                expected = "formatter lease identity is mismatched"
        elif bad == "issue_type":
            # bool compares equal to int: keep the metadata equal so that only
            # the request's strict type guard rejects this otherwise-valid pair.
            request["issue"] = True
            record["pr_number"] = True
            (path / repository._METADATA).write_text(json.dumps(record))
        elif bad == "issue_zero":
            request["issue"] = 0
            record["pr_number"] = 0
            (path / repository._METADATA).write_text(json.dumps(record))
        if bad.startswith("git_"):
            expected = "formatter Git directory is not controller-owned"
        elif bad.startswith("metadata_"):
            expected = "formatter lease metadata is not controller-owned"
        if bad.endswith("_writable"):
            target = path / (".git" if bad.startswith("git_") else repository._METADATA)
            target.chmod(target.stat().st_mode | (0o020 if "_group_" in bad else 0o002))
        if bad in {"directory_type", "directory_owner", "git_owner",
                   "metadata_type", "metadata_size", "metadata_owner"}:
            target = path if bad.startswith("directory_") else path / (
                ".git" if bad.startswith("git_") else repository._METADATA
            )
            target_stat = target.stat()
            original_fstat = os.fstat

            def altered_fstat(received_fd):
                result = original_fstat(received_fd)
                if (result.st_dev, result.st_ino) != (target_stat.st_dev, target_stat.st_ino):
                    return result
                fields = {name: getattr(result, name) for name in dir(result) if name.startswith("st_")}
                if bad.endswith("_owner"):
                    fields["st_uid"] += 1
                elif bad.endswith("_type"):
                    fields["st_mode"] = (
                        stat.S_IFREG if bad == "directory_type" else stat.S_IFDIR
                    ) | stat.S_IMODE(result.st_mode)
                else:
                    fields["st_size"] = 65537
                return SimpleNamespace(**fields)

            monkeypatch.setattr(format_worker.os, "fstat", altered_fstat)
        with pytest.raises(RuntimeError, match=expected):
            format_worker.validate_format_checkout(fd, request)
    finally:
        os.close(fd)


@pytest.mark.parametrize("denied", ["outside", "metadata", "git_directory", "ipv4", "ipv6", "unix"])
def test_repo_format_worker_sandbox_blocks_network_metadata_and_external_writes(tmp_path, denied):
    if denied == "metadata" and os.getuid() == 0:
        pytest.skip("metadata DAC assertion requires the non-root formatter identity")
    root = tmp_path / "lease"
    root.mkdir()
    home = tmp_path / "worker-home"
    home.mkdir()
    (root / ".git").mkdir(mode=0o000)
    outside = tmp_path / "outside"
    outside.write_text("unchanged")
    code = """
import ctypes, os, socket, sys
from pathlib import Path
from mimir_cultivate.worklink.format_worker import restrict_formatter
root, home, outside = map(Path, sys.argv[1:4])
assert ctypes.CDLL(None).prctl(38, 1, 0, 0, 0) == 0
fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
restrict_formatter(fd, home, {})
assert not (root / 'target').exists()
assert not (root / 'node_modules').exists()
assert not (home / 'tmp').exists()
(root / 'formatted').write_text('formatted')
(home / 'cache').write_text('cache')
actions = {
    'outside': lambda: outside.write_text('escaped'),
    'metadata': lambda: (root / '.git' / 'HEAD').write_text('commit'),
    'git_directory': lambda: (root / '.git').rename(root / 'git-moved'),
    'ipv4': lambda: socket.socket(socket.AF_INET),
    'ipv6': lambda: socket.socket(socket.AF_INET6),
    'unix': lambda: socket.socket(socket.AF_UNIX),
}
try:
    actions[sys.argv[4]]()
except PermissionError:
    pass
else:
    raise AssertionError('formatter sandbox allowed forbidden operation')
"""
    try:
        completed = subprocess.run([sys.executable, "-c", code, str(root), str(home), str(outside), denied],
                                   capture_output=True, text=True)
        assert completed.returncode == 0, completed.stderr
        assert (root / "formatted").read_text() == "formatted"
        assert outside.read_text() == "unchanged"
    finally:
        git_dir = root / ".git" if (root / ".git").exists() else root / "git-moved"
        git_dir.chmod(0o700)


def test_repo_format_executor_applies_sandbox_after_identity_drop(monkeypatch, tmp_path):
    calls = []
    monkeypatch.setattr(worker_exec, "_drop_worker", lambda fd: calls.append(("drop", fd)))
    monkeypatch.setattr(format_worker, "restrict_formatter", lambda *args: calls.append(("sandbox", *args)))
    worker_exec._drop_launch_worker(42, tmp_path, "launch_format", {})
    assert calls == [("drop", 42), ("sandbox", 42, tmp_path, {})]


def test_repo_format_worker_validates_and_reclaims_live_tree(tmp_path, monkeypatch):
    _, _, scope, state = _repo_scope_and_state(tmp_path)
    root = Path(state.root)
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(state.checkout_lease.lease_root))
    monkeypatch.setattr(format_worker, "get_identities", lambda: SimpleNamespace(
        mimir_uid=os.getuid(), worklink_gid=os.getgid(),
    ))
    capability = repository._PRFormatterCheckout(state)
    mode = root.stat().st_mode
    (root / ".git").chmod(0o755)
    (root / repository._METADATA).chmod(0o600)
    try:
        request = dict(device=capability.device, inode=capability.inode, issue=7, attempt=1)
        assert format_worker.validate_format_checkout(capability._fd, request) == root.parent
        assert (root / ".git").stat().st_mode & 0o777 == 0o700
        assert (root / repository._METADATA).stat().st_mode & 0o022 == 0
        (root / "worker-created").mkdir(mode=0o700)
        os.mkfifo(root / "worker-created/fifo")
        format_worker.reclaim_format_checkout(capability._fd, mode)
        assert root.stat().st_mode == mode
        assert (root / "worker-created").stat().st_mode & 0o070 == 0o070
        with pytest.raises(repository.GitRefusal, match="special file"):
            repository._format_tree(root)
    finally:
        capability.close()


@pytest.mark.parametrize("operation", ["launch_format", "launch_repo_exec", "launch_review_exec"])
@pytest.mark.parametrize("profile,retirement,projections", [
    ("claude_leaf", "contained_process_tree", []), ("none", "process", []),
    ("none", "contained_process_tree", [{"target": "credential"}]),
])
def test_repo_format_executor_refuses_credential_or_unretired_launch(tmp_path, monkeypatch, profile, retirement, projections, operation):
    fd = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
    request = {name: None for name in worker_exec._LAUNCH_FIELDS}
    request.update(op=operation, id="00000000-0000-4000-8000-000000000001",
                   executor_identity=worker_exec.EXECUTOR_PROTOCOL_IDENTITY,
                   home_projection_profile=profile, projections=projections, retirement=retirement,
                   issue=7, attempt=1, device=os.fstat(fd).st_dev, inode=os.fstat(fd).st_ino)
    monkeypatch.setattr(worker_exec, "_validate_executor_identity", lambda _: None)
    admitted = []

    def unsafe_boundary(*args):
        admitted.append(True)
        raise AssertionError("unsafe formatter launch reached checkout admission")

    monkeypatch.setattr(format_worker, "validate_format_checkout", unsafe_boundary)
    monkeypatch.setattr(worker_exec, "_validate_checkout", unsafe_boundary)
    try:
        with pytest.raises(RuntimeError, match="credential-free process-tree containment"):
            worker_exec._handle_launch(Mock(), request, [fd, -1, -1])
    finally:
        os.close(fd)
    assert admitted == []


def test_repo_format_image_declares_network_filter_dependency():
    script = Path(repository.__file__).parent / "docker/base.sh"
    assert "libseccomp2" in script.read_text()


def test_repo_format_diff_stat_includes_untracked_recreated_paths(tmp_path):
    _, _, _, state = _repo_scope_and_state(tmp_path)
    backup = tmp_path / "before"
    backup.mkdir()
    root = Path(state.root)
    (root / "recreated").write_text("new content\n")
    stat = repository._format_diff_stat(repository.RepoGitTools(state), root, backup, ["recreated"])
    assert "recreated" in stat and "1 insertion" in stat


def test_repo_format_new_replacements_do_not_retain_worker_write_permissions(tmp_path):
    root, backup = tmp_path / "lease", tmp_path / "before"
    root.mkdir()
    backup.mkdir()
    (root / "new").write_text("recreated PR file")
    (root / "new").chmod(0o660)
    repository._restore_format_modes(root, backup, repository._format_tree(root))
    assert (root / "new").stat().st_mode & 0o777 == 0o644


@pytest.mark.parametrize("operation", ["launch_format", "launch_repo_exec", "launch_review_exec"])
@pytest.mark.parametrize("credentials", [None, "GH_TOKEN", "GITHUB_TOKEN", "MIMIR_HOME", "WORKLINK_LEASE_AUTH"])
@pytest.mark.parametrize("failure", [None, "prepare", "launch", "wait"])
def test_repo_format_executor_never_uses_execution_copy_even_for_uv(tmp_path, monkeypatch, operation, credentials, failure):
    if failure == "prepare" and operation != "launch_review_exec":
        failure = None
    root = tmp_path / "checkout"
    root.mkdir()
    homes = tmp_path / "homes"
    homes.mkdir()
    calls = []
    monkeypatch.setattr(worker_exec, "HOME_ROOT", homes)
    monkeypatch.setattr(worker_exec, "_validate_executor_identity", lambda _: None)
    monkeypatch.setattr(format_worker, "validate_format_checkout",
                        lambda fd, request: calls.append("validate") or root.parent)
    monkeypatch.setattr(worker_exec, "_validate_checkout",
                        lambda fd, request: calls.append("validate") or worker_exec.REPO_TEST_CHECKOUT_ROOT)
    def prepare(fd):
        calls.append("prepare")
        if failure == "prepare":
            raise RuntimeError("fixture prepare failed")
    monkeypatch.setattr(format_worker, "prepare_review_exec_checkout", prepare)
    monkeypatch.setattr(format_worker, "reclaim_format_checkout", lambda *args: calls.append("reclaim"))
    monkeypatch.setattr(worker_exec, "_execution_checkout_fd", Mock(side_effect=AssertionError("snapshot")))
    monkeypatch.setattr(worker_exec, "_project_home", lambda *args: None)
    monkeypatch.setattr(worker_exec.os, "chown", lambda *args: None)
    def launch(*args, **kwargs):
        if operation in {"launch_repo_exec", "launch_review_exec"}:
            home = Path(kwargs["env"]["HOME"])
            format_worker._prepare_project_directories(kwargs["pass_fds"][0], home)
            assert kwargs["env"]["TMPDIR"] == kwargs["env"]["TMP"] == kwargs["env"]["TEMP"] == str(home / "tmp")
            (home / "tmp/linker-scratch").write_text("removed with HOME after retirement")
        if failure == "launch":
            raise RuntimeError("fixture launch failed")
        return SimpleNamespace(pid=1234)
    monkeypatch.setattr(worker_exec.subprocess, "Popen", launch)
    class Supervisor:
        def __init__(self, *args, **kwargs):
            self.pid = 1234
            self.done = threading.Event()
            self.done.set()

    monkeypatch.setattr(worker_exec, "_FactoryProcess", Supervisor)
    def wait(*args):
        if failure == "wait":
            raise RuntimeError("fixture wait failed")
        return (0, False, False, 0, 0)
    monkeypatch.setattr(worker_exec, "_wait_with_output_limits", wait)
    monkeypatch.setattr(worker_exec, "process_start_ticks", lambda _: "123")
    monkeypatch.setattr(worker_exec, "_executor_process_epoch", lambda: "fixture")
    monkeypatch.setattr(worker_exec, "_send", lambda *args, **kwargs: None)
    # A completed launch leaves an executor tombstone shared with other tests.
    identifier = str(uuid4())
    request = dict(version=1, op=operation, id=identifier, issue=7, attempt=1,
                   device=root.stat().st_dev, inode=root.stat().st_ino,
                   argv=["uv", "run", "formatter"], env={}, projections=[], timeout_s=30,
                   stdout_limit=1024, stderr_limit=1024,
                   executor_identity=worker_exec.EXECUTOR_PROTOCOL_IDENTITY,
                   home_projection_profile="none", retirement="contained_process_tree")
    if operation in {"launch_repo_exec", "launch_review_exec"}:
        temporary = str(homes / identifier / "tmp")
        request["env"].update(TMPDIR=temporary, TMP=temporary, TEMP=temporary)
    fds = [os.open(root, os.O_RDONLY | os.O_DIRECTORY),
           os.open(tmp_path / "stdout", os.O_RDWR | os.O_CREAT, 0o600),
           os.open(tmp_path / "stderr", os.O_RDWR | os.O_CREAT, 0o600)]
    try:
        if credentials is not None and operation in {"launch_repo_exec", "launch_review_exec"}:
            request["env"][credentials] = "fixture-secret"
            with pytest.raises(RuntimeError, match="refuses controller credentials"):
                worker_exec._handle_launch(Mock(), request, fds)
        elif failure is not None:
            with pytest.raises(RuntimeError, match=f"fixture {failure} failed"):
                worker_exec._handle_launch(Mock(), request, fds)
        else:
            worker_exec._handle_launch(Mock(), request, fds)
    finally:
        for fd in fds:
            os.close(fd)
    expected = ["validate"]
    if credentials is None or operation == "launch_format":
        if operation == "launch_review_exec":
            expected.append("prepare")
        expected.append("reclaim")
    assert calls == expected
    assert not (homes / identifier).exists()


@pytest.mark.asyncio
async def test_repo_format_does_not_follow_formatter_parent_symlink_during_rollback(tmp_path, monkeypatch):
    _, _, scope, state = _repo_scope_and_state(tmp_path, base_files={"dir/file": b"untouched"})
    root = Path(state.root)
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "file").write_text("outside")
    (outside / "file").chmod(0o600)
    configure(tmp_path, monkeypatch, scope, command=python_command(
        "from pathlib import Path; Path('dir/file').unlink(); Path('dir').rmdir(); "
        f"Path('dir').symlink_to({os.path.relpath(outside, root)!r}, target_is_directory=True)"))
    result = await repository._format_in_lease(state, auth_context=None, runner=local_runner)
    assert result["code"] == "format_outside_pr_paths"
    assert (root / "dir/file").read_text() == "untouched"
    assert (outside / "file").stat().st_mode & 0o777 == 0o600
    assert (outside / "file").read_text() == "outside"


@pytest.mark.parametrize("guard", ["entries", "bytes", "special", "controller_path", "git_operation"])
@pytest.mark.asyncio
async def test_repo_format_pre_execution_safety_guards(tmp_path, monkeypatch, guard):
    _, _, scope, state = _repo_scope_and_state(tmp_path)
    home = configure(tmp_path, monkeypatch, scope)
    expected = "format_tree_limit"
    if guard == "entries":
        monkeypatch.setattr(repository, "_FORMAT_MAX_ENTRIES", 0)
    elif guard == "bytes":
        monkeypatch.setattr(repository, "_FORMAT_MAX_BYTES", 0)
    elif guard == "special":
        os.mkfifo(Path(state.root) / "fifo")
        expected = "format_tree_unsafe"
    elif guard == "controller_path":
        configure(tmp_path, monkeypatch, scope, command=python_command(f"print({str(home)!r})"))
        expected = "format_config_invalid"
    else:
        monkeypatch.setattr(repository.RepoGitTools, "_has_in_progress_merge_or_rebase", lambda _: True)
        expected = "format_git_operation_pending"
    invoked = []

    async def unexpected(*args, **kwargs):
        invoked.append(True)
        return CollectedExecutionResult(0, b"", b"", False, False, 0, 0)

    with pytest.raises(repository.GitRefusal) as raised:
        await repository._format_in_lease(state, auth_context=None, runner=unexpected)
    assert raised.value.code == expected
    assert invoked == []
