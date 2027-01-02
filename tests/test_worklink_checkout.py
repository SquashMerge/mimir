from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
import errno
import hashlib
import inspect
import json
import multiprocessing
import os
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from typing import Sequence

import pytest

pytest.importorskip("mimir_cultivate", reason="Worklink checkouts belong to Cultivate")

import mimir_cultivate.worklink.checkout as checkout_module
from mimir_cultivate.worklink.backends.feature_factory import DEFAULT_FACTORY_ENTRYPOINT
from mimir_cultivate.worklink.checkout import (
    CheckoutAuthorization,
    CheckoutLease,
    _assert_self_contained_checkout,
    cleanup_checkout,
    create_isolated_checkout,
    create_pr_gate_checkout,
    create_worktree,
    prune_attempt_checkouts,
)


@pytest.fixture(autouse=True)
def attempt_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(tmp_path / ".worklink"))
    # Setup, production calls and assertions must resolve the same fixture-owned
    # identity, including when the invoking controller supplies command config.
    for key in tuple(os.environ):
        if key.startswith("GIT_"):
            monkeypatch.delenv(key)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    previous = os.umask(0o022)
    try:
        yield
    finally:
        os.umask(previous)


def completed(args: Sequence[str], returncode: int = 0) -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess(list(args), returncode, stdout="", stderr="")


def test_create_worktree_uses_attempt_scoped_branch_and_path(tmp_path: Path) -> None:
    (tmp_path / ".git").mkdir()
    calls: list[list[str]] = []

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        if args[-2:] == ["--verify", "origin/main"]:
            return subprocess.CompletedProcess(list(args), 0, stdout="main123\n", stderr="")
        if args[-1] == "refs/remotes/origin/main":
            return completed(args, returncode=1)
        return completed(args)

    lease = create_worktree(tmp_path, issue_id=439, attempt=2, runner=runner)

    assert lease.path == tmp_path / ".worklink" / "439-2"
    assert lease.branch == "issue/439-a2"
    assert lease.base_ref == "main"
    assert lease.local_base == "main"
    assert calls == [
        [
            "git", "-C", str(tmp_path), "status", "--porcelain=v1", "-z",
            "--untracked-files=all", "--ignored=no",
        ],
        ["git", "-C", str(tmp_path), "ls-files", "-z"],
        [
            "git", "-C", str(tmp_path), "-c", "maintenance.autoDetach=false", "-c", "gc.autoDetach=false",
            "fetch", "origin", "main",
        ],
        ["git", "-C", str(tmp_path), "rev-parse", "--verify", "origin/main"],
        [
            "git",
            "-C",
            str(tmp_path),
            "rev-parse",
            "--verify",
            "--quiet",
            "refs/remotes/origin/main",
        ],
        ["git", "-C", str(tmp_path), "rev-parse", "--verify", "--quiet", "refs/heads/main"],
        ["git", "-C", str(tmp_path), "merge-base", "--is-ancestor", "main123", "main"],
        [
            "git",
            "-C",
            str(tmp_path),
            "worktree",
            "add",
            "--no-track",
            "-b",
            "issue/439-a2",
            str(lease.path),
            "main",
        ],
    ]


def test_cleanup_removes_only_successful_worktrees(tmp_path: Path) -> None:
    calls: list[list[str]] = []

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        return completed(args)

    lease = CheckoutLease(439, 1, tmp_path, tmp_path / ".worklink" / "439-1", "issue/439-a1", "main")

    assert cleanup_checkout(lease, outcome="failed", runner=runner) is False
    assert calls == []
    assert cleanup_checkout(lease, outcome="completed", runner=runner) is True
    assert calls == [["git", "-C", str(tmp_path), "worktree", "remove", "--force", str(lease.path)]]


def test_prune_attempt_checkouts_is_conservative(tmp_path: Path) -> None:
    root = tmp_path / ".worklink"
    old = root / "439-1"
    young = root / "439-2"
    ignored = root / "notes"
    old.mkdir(parents=True)
    young.mkdir()
    ignored.mkdir()
    calls: list[list[str]] = []

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        return completed(args)

    now = datetime.now(UTC)
    old_mtime = (now - timedelta(days=10)).timestamp()
    young_mtime = now.timestamp()
    for path, mtime in [(old, old_mtime), (young, young_mtime), (ignored, old_mtime)]:
        path.touch()
        import os

        os.utime(path, (mtime, mtime))

    pruned = prune_attempt_checkouts(tmp_path, older_than=timedelta(days=3), now=now, runner=runner)

    assert pruned == [old]
    assert old.exists()  # fake git runner did not remove it; real git would
    assert calls == [
        ["git", "-C", str(tmp_path), "worktree", "remove", "--force", str(old)],
        ["git", "-C", str(tmp_path), "branch", "-D", "issue/439-a1"],
    ]


def test_prune_attempt_checkouts_skips_active(tmp_path: Path) -> None:
    # An over-TTL attempt whose is_active() reports True is NEVER reaped — this
    # guards a live detached-factory run whose top-level attempt-dir mtime froze
    # while it works in deep subdirs (the #840 worktree-loss race).
    import os

    # Nest under a parent whose name contains the live attempt's name, so every
    # path (including the dead one) carries "840-1"; CI's run-id evidence root
    # did this by accident (...-38597961840-1). Only whole-path checks pass here.
    root = tmp_path / "evidence-38597961840-1" / ".worklink"
    live = root / "840-1"
    dead = root / "841-1"
    live.mkdir(parents=True)
    dead.mkdir()
    calls: list[list[str]] = []

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        return completed(args)

    now = datetime.now(UTC)
    old_mtime = (now - timedelta(days=10)).timestamp()
    for path in (live, dead):
        os.utime(path, (old_mtime, old_mtime))

    pruned = prune_attempt_checkouts(
        root.parent,
        older_than=timedelta(days=3),
        now=now,
        runner=runner,
        is_active=lambda child: child.name == "840-1",
    )

    assert pruned == [dead]  # only the inactive attempt is reaped
    # Live attempt untouched. Compare whole paths, not the bare "840-1" name:
    # tmp_path can itself contain that substring (CI's evidence root embeds the
    # run id, e.g. ...-38597961840-1), which also appears in the dead path.
    assert calls, "the inactive attempt should have been removed through git"
    live_prefix = str(live) + os.sep
    assert all(
        arg != str(live) and not arg.startswith(live_prefix)
        for call in calls for arg in call
    )


def test_prune_attempt_checkouts_covers_relocated_isolated_checkouts(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    root = tmp_path / ".worklink" / repo.name
    old = root / "613-1"
    young = root / "613-2"
    ignored = root / "notes"
    old.mkdir(parents=True)
    young.mkdir()
    ignored.mkdir()
    calls: list[list[str]] = []

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        return completed(args)

    now = datetime.now(UTC)
    old_mtime = (now - timedelta(days=10)).timestamp()
    young_mtime = now.timestamp()
    for path, mtime in [(old, old_mtime), (young, young_mtime), (ignored, old_mtime)]:
        path.touch()
        import os

        os.utime(path, (mtime, mtime))

    pruned = prune_attempt_checkouts(repo, older_than=timedelta(days=3), now=now, runner=runner)

    assert pruned == [old]
    assert not old.exists()
    assert young.exists()
    assert ignored.exists()
    assert calls == [["git", "-C", str(repo), "branch", "-D", "issue/613-a1"]]


def _git(cwd: Path, *args: str) -> str:
    # attempt_root removes the suite's own setting. Background maintenance could
    # change a repository while a test lists or compares it.
    if args[0] == "push":  # Git doesn't pass -c settings on to the target repository.
        args = ("push", "--receive-pack=git -c maintenance.auto=false -c gc.auto=0 receive-pack", *args[1:])
    out = subprocess.run(
        ["git", "-c", "maintenance.auto=false", "-c", "gc.auto=0", "-C", str(cwd), *args],
        capture_output=True, text=True, check=True,
    )
    return out.stdout.strip()


def _repo_with_main(tmp_path: Path) -> Path:
    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "-q", "--bare", str(origin)], check=True)
    repo = tmp_path / "repo"
    subprocess.run(["git", "clone", "-q", str(origin), str(repo)], check=True)
    _git(repo, "config", "user.email", "t@e.com")
    _git(repo, "config", "user.name", "t")
    _git(repo, "checkout", "-q", "-b", "main")
    (repo / "shared.txt").write_text("base\n")
    _git(repo, "add", "shared.txt")
    _git(repo, "commit", "-q", "-m", "base")
    _git(repo, "push", "-q", "origin", "HEAD:main")
    _git(origin, "symbolic-ref", "HEAD", "refs/heads/main")
    exclude = repo / ".git" / "info" / "exclude"
    exclude.write_text(exclude.read_text(encoding="utf-8") + "\n.worklink/\n", encoding="utf-8")
    # Own the permission baseline; callers selectively make entries unsafe.
    for entry in [repo, *repo.rglob("*")]:
        entry.chmod(entry.stat().st_mode & ~0o022)
    return repo


@pytest.fixture
def exact_pr_root(monkeypatch):
    from mimir_cultivate.worklink import worker_exec
    from mimir_cultivate.worklink.identities import WorklinkIdentities

    # pytest's basetemp is deliberately private. Use a fixture-owned namespace
    # with real traversal modes and distinct logical controller/worker UIDs.
    uid, gid = os.geteuid(), os.getegid()
    identities = WorklinkIdentities(uid, uid + 10_000, gid)
    monkeypatch.setattr(checkout_module, "get_identities", lambda: identities)
    monkeypatch.setattr(worker_exec, "get_identities", lambda: identities)
    with tempfile.TemporaryDirectory(prefix="wl-pr-", dir="/tmp") as directory:
        parent = Path(directory)
        parent.chmod(0o755)
        root = parent / "checkouts"
        monkeypatch.setenv("WORKLINK_CHECKOUT_ROOT", str(root))
        yield SimpleNamespace(root=root, identities=identities)


def test_pr_remediation_gate_allocates_exact_finalized_local_candidate(tmp_path, exact_pr_root):
    from mimir_cultivate.worklink import worker_exec

    identities = exact_pr_root.identities
    repo = _repo_with_main(tmp_path)
    (repo / "shared.txt").write_text("finalized locally\n")
    _git(repo, "commit", "-qam", "local candidate")
    oid, tree = (_git(repo, "rev-parse", ref) for ref in ("HEAD", "HEAD^{tree}"))
    _git(repo, "reset", "--hard", "origin/main")
    assert subprocess.run(
        ["git", "-C", str(tmp_path / "origin.git"), "cat-file", "-e", oid], capture_output=True,
    ).returncode != 0

    lease = create_pr_gate_checkout(
        repo, repo_slug="Acme/Widget", pr_number=85, gate_sequence=6,
        candidate_oid=oid, candidate_tree=tree,
    )
    root = exact_pr_root.root
    namespace = "pr-gate-" + hashlib.sha256(b"acme/widget").hexdigest()
    assert lease.path == root / namespace / "85-6"
    assert (lease.issue_id, lease.attempt) == (85, 6)
    observed = lease.path.stat()
    assert (observed.st_uid, observed.st_gid) == (identities.mimir_uid, identities.worklink_gid)
    assert stat.S_IMODE(observed.st_mode) == 0o2770
    request = {"path": str(lease.path), "issue": 85, "attempt": 6, "run_uid": identities.worklink_uid}
    fd = worker_exec._open_path_checkout(request)
    os.close(fd)
    with pytest.raises(RuntimeError, match="shape"):
        worker_exec._open_path_checkout({**request, "attempt": 7})
    assert _git(lease.path, "rev-parse", "HEAD") == oid
    assert _git(lease.path, "rev-parse", "HEAD^{tree}") == tree
    assert _git(lease.path, "--no-optional-locks", "status", "--porcelain") == ""
    assert (lease.path / ".git").is_dir()
    assert not (lease.path / ".git/objects/info/alternates").exists()

    ordinary = create_isolated_checkout(repo, issue_id=85, attempt=6)
    assert ordinary.path == root / repo.name / "85-6"
    assert ordinary.branch == "issue/85-a6"
    assert ordinary.base_ref == "main"
    assert ordinary.local_base == _git(repo, "rev-parse", "main")
    shutil.rmtree(repo)
    lease.verify()
    assert (lease.path / "shared.txt").read_text() == "finalized locally\n"


def test_pr_remediation_gate_refuses_wrong_tree_and_never_reuses_path(tmp_path, exact_pr_root):
    repo = _repo_with_main(tmp_path)
    oid, tree = (_git(repo, "rev-parse", ref) for ref in ("HEAD", "HEAD^{tree}"))
    args = dict(repo_slug="acme/widget", pr_number=85, gate_sequence=6, candidate_oid=oid)
    with pytest.raises(RuntimeError, match="tree does not match"):
        create_pr_gate_checkout(repo, candidate_tree=oid, **args)
    lease = create_pr_gate_checkout(repo, candidate_tree=tree, **args)
    with pytest.raises(FileExistsError):
        create_pr_gate_checkout(repo, candidate_tree=tree, **args)
    lease.verify()
    with pytest.raises(ValueError, match="positive"):
        create_pr_gate_checkout(repo, candidate_tree=tree, **{**args, "gate_sequence": 0})


@pytest.mark.parametrize("kind", ["remediation", "gate"])
def test_pr_checkout_owner_scopes_reused_sequences(tmp_path, exact_pr_root, kind):
    repo = _repo_with_main(tmp_path)
    oid, tree = (_git(repo, "rev-parse", ref) for ref in ("HEAD", "HEAD^{tree}"))
    args = dict(repo_slug="acme/widget", pr_number=85)
    if kind == "remediation":
        allocate = checkout_module.create_pr_remediation_checkout
        args.update(launch_sequence=11, reviewed_head=oid, head_ref="refs/heads/fix")
    else:
        allocate = create_pr_gate_checkout
        args.update(gate_sequence=11, candidate_oid=oid, candidate_tree=tree)

    # A stale legacy allocation and an earlier owner's allocation remain intact.
    legacy = allocate(repo, **args)
    first = allocate(repo, owner_id="delivery/first", **args)
    second = allocate(repo, owner_id="delivery/second", **args)
    leases = (legacy, first, second)
    assert len({lease.path for lease in leases}) == 3
    for lease in leases:
        assert (lease.issue_id, lease.attempt, lease.path.name) == (85, 11, "85-11")
        assert len(lease.path.relative_to(exact_pr_root.root).parts) == 2
        lease.verify()
        lease.retire()


def test_pr_remediation_gate_refuses_nontraversable_root_before_effects(tmp_path, exact_pr_root):
    # Other users can traverse; the worker's matching group cannot.
    root = exact_pr_root.root
    root.mkdir(mode=0o701)
    repo = _repo_with_main(tmp_path)
    oid, tree = (_git(repo, "rev-parse", ref) for ref in ("HEAD", "HEAD^{tree}"))
    with pytest.raises(RuntimeError, match="not traversable by worklink"):
        create_pr_gate_checkout(
            repo, repo_slug="acme/widget", pr_number=85, gate_sequence=6,
            candidate_oid=oid, candidate_tree=tree,
        )
    assert list(root.iterdir()) == [] and stat.S_IMODE(root.stat().st_mode) == 0o701


@pytest.mark.parametrize("boundary", ["root_alias", "namespace_alias", "replaceable_parent"])
def test_pr_remediation_gate_refuses_unsafe_boundaries(tmp_path, exact_pr_root, boundary):
    root = exact_pr_root.root
    peer = root.parent / "untouched"
    peer.mkdir()
    if boundary == "root_alias":
        root.symlink_to(peer, target_is_directory=True)
    elif boundary == "namespace_alias":
        root.mkdir()
        namespace = "pr-gate-" + hashlib.sha256(b"acme/widget").hexdigest()
        (root / namespace).symlink_to(peer, target_is_directory=True)
    else:
        root.parent.chmod(0o775)
    repo = _repo_with_main(tmp_path)
    oid, tree = (_git(repo, "rev-parse", ref) for ref in ("HEAD", "HEAD^{tree}"))
    with pytest.raises((NotADirectoryError, RuntimeError), match="Not a directory|replaceable ancestor"):
        create_pr_gate_checkout(
            repo, repo_slug="acme/widget", pr_number=85, gate_sequence=6,
            candidate_oid=oid, candidate_tree=tree,
        )
    assert list(peer.iterdir()) == []
    if boundary == "replaceable_parent":
        assert not root.exists() and stat.S_IMODE(root.parent.stat().st_mode) == 0o775


@pytest.fixture
def pr_remediation_checkout(tmp_path, exact_pr_root):
    repo = _repo_with_main(tmp_path)
    return checkout_module.create_pr_remediation_checkout(
        repo, repo_slug="acme/widget", pr_number=31, launch_sequence=2,
        reviewed_head=_git(repo, "rev-parse", "HEAD"), head_ref="refs/heads/fix",
    )


def test_pr_remediation_boundary_accepts_changed_ancestors_above_root(pr_remediation_checkout):
    lease = pr_remediation_checkout
    assert len(lease.boundary) == len(lease.path.parent.parts)
    # Every saved identity above the checkout root can change on a recreate.
    above_root = tuple((device, inode + 1) for device, inode in lease.boundary[:-2])
    recreated = replace(lease, boundary=above_root + lease.boundary[-2:])
    destination = lease.path / checkout_module.PR_REMEDIATION_EVIDENCE_DIR
    destination.mkdir()
    (destination / "build.log").write_text("retained build evidence\n")
    observed = destination.stat()
    projection = checkout_module.PREvidenceProjection(recreated, observed.st_dev, observed.st_ino, seal="")

    os.close(recreated.open())
    assert not recreated.retired()
    recreated.remove_evidence(projection)
    assert not destination.exists()
    recreated.retire()
    assert recreated.retired()


@pytest.mark.parametrize("change", ["root", "namespace", "checkout", "shorter", "longer", "empty"])
def test_pr_remediation_boundary_refuses_changed_checkout_identity(pr_remediation_checkout, change):
    lease = pr_remediation_checkout
    message = "ancestor identity changed"
    if change == "checkout":
        lease = replace(lease, inode=lease.inode + 1)
        message = "checkout identity, ownership or mode changed"
    else:
        boundary = list(lease.boundary)
        if change in {"root", "namespace"}:
            index = -2 if change == "root" else -1
            device, inode = boundary[index]
            boundary[index] = (device, inode + 1)
        elif change == "shorter":
            boundary.pop()
        elif change == "longer":
            boundary.append(boundary[-1])
        else:
            boundary.clear()
        lease = replace(lease, boundary=tuple(boundary))
    with pytest.raises(RuntimeError, match=message):
        os.close(lease.open())


@pytest.mark.parametrize("change", ["worker_owned", "writable", "nontraversable", "symlink"])
def test_pr_remediation_boundary_rechecks_ancestors_above_root(
    pr_remediation_checkout, exact_pr_root, monkeypatch, change,
):
    lease = pr_remediation_checkout
    parent = exact_pr_root.root.parent
    if change == "worker_owned":
        # Simulate worker ownership without requiring chown in the test runner.
        parent_stat = parent.stat()
        fstat = os.fstat

        def worker_owned(fd):
            info = fstat(fd)
            if (info.st_dev, info.st_ino) == (parent_stat.st_dev, parent_stat.st_ino):
                fields = list(info)
                fields[stat.ST_UID] = exact_pr_root.identities.worklink_uid
                return os.stat_result(fields)
            return info

        monkeypatch.setattr(os, "fstat", worker_owned)
        with pytest.raises(RuntimeError, match="replaceable ancestor"):
            os.close(lease.open())
    elif change == "symlink":
        moved = parent.with_suffix(".retained")
        parent.rename(moved)
        parent.symlink_to(moved, target_is_directory=True)
        try:
            with pytest.raises(NotADirectoryError):
                os.close(lease.open())
        finally:
            parent.unlink()
            moved.rename(parent)
    else:
        parent.chmod(0o775 if change == "writable" else 0o701)
        message = "replaceable ancestor" if change == "writable" else "not traversable by worklink"
        try:
            with pytest.raises(RuntimeError, match=message):
                os.close(lease.open())
        finally:
            parent.chmod(0o755)


def test_pr_remediation_retirement_does_not_delete_source_ref(tmp_path, exact_pr_root):
    repo = _repo_with_main(tmp_path)
    branch = "issue/31-a2"
    head = _git(repo, "rev-parse", "HEAD")
    _git(repo, "branch", branch, head)
    lease = checkout_module.create_pr_remediation_checkout(
        repo, repo_slug="acme/widget", pr_number=31, launch_sequence=2,
        reviewed_head=head, head_ref=f"refs/heads/{branch}",
    )
    assert cleanup_checkout(lease, outcome="failed") is False
    namespace = lease.path.parent
    retained = namespace.with_suffix(".retained")
    namespace.rename(retained)
    lease.path.mkdir(parents=True)
    marker = lease.path / "other-allocation"
    marker.touch()
    with pytest.raises(RuntimeError, match="ancestor identity changed"):
        cleanup_checkout(lease, outcome="completed")
    assert marker.is_file()
    shutil.rmtree(namespace)
    retained.rename(namespace)
    assert cleanup_checkout(lease, outcome="completed")
    assert not lease.path.exists()
    assert _git(repo, "rev-parse", f"refs/heads/{branch}") == head


@pytest.mark.parametrize("keep_creating", [False, True], ids=["one_late_file", "retry_limit"])
def test_pr_checkout_retirement_retries_nonempty_directory(tmp_path, monkeypatch, keep_creating):
    parent = tmp_path / "parent"
    pinned = tmp_path / "pinned"
    work = parent / "checkout"
    (work / "objects").mkdir(parents=True)
    outside = tmp_path / "outside"
    outside.mkdir()
    marker = outside / "keep"
    marker.touch()
    (work / "link").symlink_to(outside, target_is_directory=True)

    rmdir = os.rmdir
    attempts = 0

    def rmdir_with_late_entry(name, *, dir_fd=None):
        nonlocal attempts
        if name == "objects" and dir_fd is not None:
            attempts += 1
            if keep_creating or attempts == 1:
                (pinned / work.name / "objects" / "late.lock").touch()
        rmdir(name, dir_fd=dir_fd)

    fd = os.open(parent, getattr(os, "O_PATH", os.O_RDONLY) | os.O_DIRECTORY)
    try:
        parent.rename(pinned)
        work.mkdir(parents=True)
        with monkeypatch.context() as retirement:
            retirement.setattr(os, "rmdir", rmdir_with_late_entry)
            if keep_creating:
                with pytest.raises(OSError) as failure:
                    checkout_module._pr_rmtree(fd, work.name)
                assert failure.value.errno == errno.ENOTEMPTY
                assert attempts == 3
            else:
                checkout_module._pr_rmtree(fd, work.name)
                assert attempts == 2
        assert (pinned / work.name).exists() == keep_creating
        assert work.is_dir()
        assert marker.is_file()
    finally:
        os.close(fd)


def test_pr_checkout_retirement_refuses_missing_root(tmp_path):
    fd = os.open(tmp_path, getattr(os, "O_PATH", os.O_RDONLY) | os.O_DIRECTORY)
    try:
        with pytest.raises(FileNotFoundError):
            checkout_module._pr_rmtree(fd, "missing")
    finally:
        os.close(fd)


def test_pr_checkout_retirement_requires_symlink_safe_rmtree(tmp_path, monkeypatch):
    work = tmp_path / "checkout"
    work.mkdir()
    fd = os.open(tmp_path, getattr(os, "O_PATH", os.O_RDONLY) | os.O_DIRECTORY)
    try:
        monkeypatch.setattr(shutil.rmtree, "avoids_symlink_attacks", False)
        with pytest.raises(RuntimeError, match="no-follow directory removal"):
            checkout_module._pr_rmtree(fd, work.name)
        assert work.is_dir()
    finally:
        os.close(fd)


def test_pr_gate_retire_does_not_request_remediation_fallback(tmp_path, exact_pr_root, monkeypatch):
    from mimir_cultivate.worklink.worker_client import WorkerClient

    repo = _repo_with_main(tmp_path)
    lease = create_pr_gate_checkout(
        repo, repo_slug="acme/widget", pr_number=31, gate_sequence=2,
        candidate_oid=_git(repo, "rev-parse", "HEAD"), candidate_tree=_git(repo, "rev-parse", "HEAD^{tree}"),
    )

    def deny_retire(parent, name):
        raise PermissionError("local cleanup failed")

    def deny_rpc(*args, **kwargs):
        pytest.fail("gate checkout must not request privileged remediation retirement")

    monkeypatch.setattr(checkout_module, "_pr_rmtree", deny_retire)
    monkeypatch.setattr(WorkerClient, "delete_attempt", deny_rpc)
    with pytest.raises(PermissionError, match="local cleanup failed"):
        lease.retire()
    assert lease.path.is_dir()


def test_pr_remediation_evidence_collision_and_no_follow_cleanup(tmp_path, exact_pr_root, monkeypatch):
    from mimir_cultivate.worklink.backends.opencode import OpenCodeBackend
    from mimir_cultivate.worklink.compute import (
        PRRemediationCI, PRRemediationOrder, cleanup_pr_remediation_evidence, prepare_pr_remediation_leaf,
    )

    monkeypatch.setenv("MIMIR_MODEL_SPEC", "openai:gpt-5")
    repo = _repo_with_main(tmp_path)
    reviewed = _git(repo, "rev-parse", "HEAD")
    reserved = checkout_module.PR_REMEDIATION_EVIDENCE_DIR
    protected = tmp_path / "outside"
    protected.mkdir()
    outside_log = protected / "5-6.log"
    outside_log.write_text("outside sentinel")
    (repo / reserved).symlink_to(protected)
    _git(repo, "add", reserved)
    _git(repo, "commit", "-qm", "PR tracks the reserved path")
    collision = _git(repo, "rev-parse", "HEAD")
    args = dict(repo_slug="acme/widget", pr_number=31, launch_sequence=2, head_ref="refs/heads/fix")
    with pytest.raises(RuntimeError, match="tracked path collides"):
        checkout_module.create_pr_remediation_checkout(repo, reviewed_head=collision, **args)
    _git(repo, "reset", "--hard", reviewed)
    (repo / ".gitignore").write_text(f"!/{reserved}/\n")
    _git(repo, "add", ".gitignore")
    _git(repo, "commit", "-qm", "Reviewed ignore negation")
    conflict = _git(repo, "rev-parse", "HEAD")
    with pytest.raises(RuntimeError, match="ignore rules do not exclude"):
        checkout_module.create_pr_remediation_checkout(repo, reviewed_head=conflict, **args)
    lease = checkout_module.create_pr_remediation_checkout(repo, reviewed_head=reviewed, **args)
    order = PRRemediationOrder(
        "order-1", "acme/widget", 31, "author", "acme/widget", args["head_ref"], reviewed,
        "acme/widget", "refs/heads/main", reviewed, "bot_author", "Fix the regression.",
        ci=(PRRemediationCI("acme/widget", reviewed, 4, 5, 6, "available", "test failure"),),
    )
    destination = lease.path / reserved
    destination.symlink_to(protected)
    backend = OpenCodeBackend()
    with pytest.raises(RuntimeError, match="files or Git metadata changed"):
        prepare_pr_remediation_leaf(order, lease, backend=backend, home=tmp_path, timeout_s=30)
    assert destination.is_symlink() and outside_log.read_text() == "outside sentinel"
    with pytest.raises(RuntimeError, match="unissued PR evidence"):
        cleanup_pr_remediation_evidence(lease, None)
    destination.unlink()
    (lease.path / "shared.txt").write_text("unreviewed local text\n")
    with pytest.raises(RuntimeError, match="files or Git metadata changed"):
        prepare_pr_remediation_leaf(order, lease, backend=backend, home=tmp_path, timeout_s=30)
    assert not destination.exists()
    (lease.path / "shared.txt").write_text("base\n")

    prepared = prepare_pr_remediation_leaf(order, lease, backend=backend, home=tmp_path, timeout_s=30)
    projected = destination / "5-6.log"
    assert stat.S_ISREG(projected.lstat().st_mode) and projected.read_text() == "test failure"
    _git(lease.path, "add", ".")
    assert _git(lease.path, "ls-files", "--", reserved) == ""
    original = destination.with_name("retained")
    destination.rename(original)
    destination.mkdir()
    (destination / "sentinel").touch()
    with pytest.raises(RuntimeError, match="projection identity changed"):
        cleanup_pr_remediation_evidence(lease, prepared.projection)
    assert (destination / "sentinel").is_file()
    shutil.rmtree(destination)
    original.rename(destination)
    (destination / "worker-link").symlink_to(protected, target_is_directory=True)
    cleanup_pr_remediation_evidence(lease, prepared.projection)
    cleanup_pr_remediation_evidence(lease, prepared.projection)  # Idempotent after retirement.
    assert not destination.exists() and outside_log.read_text() == "outside sentinel"


def _base_refusal(repo: Path) -> tuple[str, dict[str, object]]:
    events: list[tuple[str, dict[str, object]]] = []
    with pytest.raises(RuntimeError) as raised:
        create_worktree(
            repo,
            issue_id=1459,
            attempt=1,
            event_logger=lambda name, **payload: events.append((name, payload)),
        )
    assert len(events) == 1
    return str(raised.value), events[0]


def test_clean_base_is_accepted_without_an_event(tmp_path: Path) -> None:
    repo = _repo_with_main(tmp_path)
    events: list[tuple[str, dict[str, object]]] = []

    lease = create_worktree(
        repo,
        issue_id=1459,
        attempt=1,
        event_logger=lambda name, **payload: events.append((name, payload)),
    )

    assert lease.path.exists()
    assert events == []


@pytest.mark.parametrize("path,mode", [
    ("shared.txt", 0o666), (".git/HEAD", 0o666),
    (".git/refs/heads", 0o777), ("shared.txt", 0o664),
])
@pytest.mark.parametrize("isolated", [False, True])
def test_worker_writable_base_is_refused_before_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, path: str, mode: int, isolated: bool,
) -> None:
    repo = _repo_with_main(tmp_path)
    target = repo / path
    target.chmod(mode)
    groups = [checkout_module.get_identities().worklink_gid]
    if mode == 0o664:
        groups.append(target.stat().st_gid)  # a worker-held supplementary group
    monkeypatch.setattr(checkout_module.os, "getgrouplist", lambda user, gid: groups)
    events = []
    create = create_isolated_checkout if isolated else create_worktree
    with pytest.raises(RuntimeError, match=r"base repo refused \(worker_writable\)") as raised:
        create(repo, issue_id=2140, attempt=1,
               event_logger=lambda name, **payload: events.append((name, payload)))
    assert f"1 worker-writable path(s): {path!r}" in str(raised.value)
    assert checkout_module.BASE_PERMISSIONS_REMEDIATION in str(raised.value)
    assert events[0][1]["writable_count"] == 1
    assert events[0][1]["writable_paths"] == [path]
    assert "issue/2140-a1" not in _git(repo, "branch", "--list")
    assert not (tmp_path / ".worklink" / repo.name / "2140-1").exists()


def test_worker_owned_read_only_base_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _repo_with_main(tmp_path)
    (repo / "shared.txt").chmod(0o444)
    monkeypatch.setattr(checkout_module, "get_identities", lambda: SimpleNamespace(
        worklink_uid=repo.stat().st_uid, worklink_gid=repo.stat().st_gid,
    ))
    message, (_, payload) = _base_refusal(repo)
    assert "worker_writable" in message
    assert payload["writable_count"] > 5
    assert len(payload["writable_paths"]) == 5
    assert "restore controller ownership" in message


def test_writable_base_count_and_examples_are_bounded(tmp_path: Path) -> None:
    repo = _repo_with_main(tmp_path)
    for i in range(7):
        (repo / f"file-{i}").write_text("tracked\n")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "more files")
    for i in range(7):
        (repo / f"file-{i}").chmod(0o666)
    message, (_, payload) = _base_refusal(repo)
    assert "7 worker-writable path(s)" in message
    assert payload["writable_count"] == 7
    assert payload["writable_paths"] == [f"file-{i}" for i in range(5)]
    assert "file-5" not in message and "file-6" not in message


def test_unheld_group_write_is_admitted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo = _repo_with_main(tmp_path)
    (repo / "shared.txt").chmod(0o664)
    monkeypatch.setattr(checkout_module.os, "getgrouplist", lambda user, gid: [repo.stat().st_gid + 1])
    checkout_module.assert_base_repo_not_worker_writable(repo)


def _repo_with_tracked_dir(tmp_path: Path) -> Path:
    repo = _repo_with_main(tmp_path)
    (repo / "pkg" / "sub").mkdir(parents=True)
    (repo / "pkg" / "sub" / "mod.py").write_text("x = 1\n")
    _git(repo, "add", "pkg")
    _git(repo, "commit", "-qm", "track a nested directory")
    return repo


@pytest.mark.parametrize("directory,expected", [(".", "."), ("pkg", "pkg"), ("pkg/sub", "pkg/sub")])
def test_writable_repo_root_or_tracked_directory_is_refused(
    tmp_path: Path, directory: str, expected: str,
) -> None:
    """A writable directory lets the worker rename or replace the tracked files in it."""
    repo = _repo_with_tracked_dir(tmp_path)
    (repo / directory).chmod(0o777)
    message, (_, payload) = _base_refusal(repo)
    assert "1 worker-writable path(s)" in message
    assert payload["writable_paths"] == [expected]


@pytest.mark.parametrize("ancestor", ["parent", "grandparent"])
def test_writable_directory_above_the_repository_is_refused(tmp_path: Path, ancestor: str) -> None:
    base = tmp_path / "workspace"
    base.mkdir()
    repo = _repo_with_main(base)
    target = base if ancestor == "parent" else tmp_path
    target.chmod(0o777)
    try:
        message, (_, payload) = _base_refusal(repo)
    finally:
        target.chmod(0o755)
    assert payload["writable_paths"] == [str(target.resolve())]
    assert "by hand" in message


def test_sticky_directory_above_the_repository_is_admitted(tmp_path: Path) -> None:
    repo = _repo_with_main(tmp_path)
    tmp_path.chmod(0o1777)
    try:
        checkout_module.assert_base_repo_not_worker_writable(repo)
    finally:
        tmp_path.chmod(0o755)


@pytest.mark.skipif(not hasattr(os, "geteuid") or os.geteuid() != 0, reason="chown needs root")
def test_worker_owned_sticky_ancestor_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo = _repo_with_main(tmp_path)
    os.chown(tmp_path, 4242, -1)
    tmp_path.chmod(0o1755)
    monkeypatch.setattr(checkout_module, "get_identities", lambda: SimpleNamespace(
        worklink_uid=4242, worklink_gid=4242))
    monkeypatch.setattr(checkout_module.os, "getgrouplist", lambda user, gid: [4242])
    with pytest.raises(RuntimeError, match="worker_writable") as raised:
        checkout_module.assert_base_repo_not_worker_writable(repo)
    assert repr(str(tmp_path.resolve())) in str(raised.value)


@pytest.mark.parametrize("link", ["base", "dot-git"])
def test_symlinked_base_or_git_dir_checks_the_resolved_directory(tmp_path: Path, link: str) -> None:
    repo = _repo_with_main(tmp_path / "real")
    if link == "base":
        checked = tmp_path / "base"
        checked.symlink_to(repo)
        target = repo
    else:
        store = tmp_path / "git-store"
        (repo / ".git").rename(store)
        (repo / ".git").symlink_to(store)
        checked, target = repo, store
    checkout_module.assert_base_repo_not_worker_writable(checked)
    target.chmod(0o777)
    try:
        with pytest.raises(RuntimeError, match="worker_writable") as raised:
            checkout_module.assert_base_repo_not_worker_writable(checked)
    finally:
        target.chmod(0o755)
    assert repr(os.path.relpath(target.resolve(), checked)) in str(raised.value)


def test_symlinked_base_checks_the_links_own_parent(tmp_path: Path) -> None:
    repo = _repo_with_main(tmp_path / "real")
    links = tmp_path / "links"
    links.mkdir()
    (links / "base").symlink_to(repo)
    checkout_module.assert_base_repo_not_worker_writable(links / "base")
    links.chmod(0o777)
    try:
        with pytest.raises(RuntimeError, match="worker_writable") as raised:
            checkout_module.assert_base_repo_not_worker_writable(links / "base")
    finally:
        links.chmod(0o755)
    assert repr(str(links)) in str(raised.value)


def test_remediation_repairs_root_and_tracked_directories(tmp_path: Path) -> None:
    repo = _repo_with_tracked_dir(tmp_path)
    for directory in (".", "pkg", "pkg/sub"):
        (repo / directory).chmod(0o777)
    subprocess.run(["sh", "-c", checkout_module.BASE_PERMISSIONS_REMEDIATION],
                   env={**os.environ, "WORKLINK_REPO": str(repo)}, check=True)
    for directory in (".", "pkg", "pkg/sub"):
        assert stat.S_IMODE((repo / directory).stat().st_mode) == 0o755
    checkout_module.assert_base_repo_not_worker_writable(repo)


@pytest.mark.parametrize("unsafe", ["marker", "common-head", "worktree-head"])
def test_linked_base_git_metadata_is_inspected(tmp_path: Path, unsafe: str) -> None:
    repo = _repo_with_main(tmp_path)
    linked = tmp_path / "linked"
    _git(repo, "worktree", "add", "-qb", "linked", str(linked))
    dot_git = linked / ".git"
    git_dir = Path(dot_git.read_text().removeprefix("gitdir:").strip())
    if unsafe == "marker":
        dot_git.chmod(0o666)
        expected = ".git"
    else:
        path = repo / ".git/HEAD" if unsafe == "common-head" else git_dir / "HEAD"
        path.chmod(0o666)
        expected = os.path.relpath(path, linked)
    with pytest.raises(RuntimeError, match="worker_writable") as raised:
        checkout_module.assert_base_repo_not_worker_writable(linked)
    assert repr(expected) in str(raised.value)


@pytest.mark.parametrize("failure", ["listing", "stat", "walk", "identity", "groups"])
def test_base_permission_inspection_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str,
) -> None:
    repo = _repo_with_main(tmp_path)
    def broken(*args, **kwargs):
        raise OSError("inspection unavailable")
    if failure == "listing":
        runner = lambda args: subprocess.CompletedProcess(args, 1, "", "listing unavailable")
    else:
        runner = checkout_module._default_runner
        if failure == "stat":
            monkeypatch.setattr(Path, "lstat", broken)
        elif failure == "walk":
            def walk(*args, **kwargs):
                kwargs["onerror"](OSError("walk unavailable"))
            monkeypatch.setattr(checkout_module.os, "walk", walk)
        elif failure == "identity":
            monkeypatch.setattr(checkout_module, "get_identities", broken)
        else:
            monkeypatch.setattr(checkout_module.os, "getgrouplist", broken)
    with pytest.raises(RuntimeError, match="permissions_check_failed.*unavailable"):
        checkout_module.assert_base_repo_not_worker_writable(repo, runner=runner)


def _install_remediation_chmod(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, portable_chmod: bool,
    refused_path: str | None = None,
) -> None:
    real_chmod = shutil.which("chmod")
    assert real_chmod is not None
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    script = '#!/bin/sh\n'
    if portable_chmod:
        # Model BSD chmod's missing '--' support even on GNU hosts, but still
        # execute the real chmod to verify modes and symlink-target preservation.
        script += (
            '[ "$#" -eq 2 ] && [ "$1" = go-w ] || exit 2\n'
            'case "$2" in ./*) ;; *) exit 2 ;; esac\n'
        )
    if refused_path is not None:
        script += (
            f'if [ "$2" = {shlex.quote("./" + refused_path)} ]; then\n'
            '  printf "chmod: %s: Operation not permitted\\n" "$2" >&2\n'
            '  exit 1\n'
            'fi\n'
        )
    wrapper = bin_dir / "chmod"
    wrapper.write_text(script + f'exec {shlex.quote(real_chmod)} "$@"\n')
    wrapper.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")


@pytest.mark.parametrize("portable_chmod", [False, True])
def test_base_permissions_remediation_tolerates_non_owned_safe_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, portable_chmod: bool,
) -> None:
    repo = _repo_with_main(tmp_path)
    foreign = repo / "a-foreign file\nname"
    foreign.write_text("safe but not owned\n")
    writable = repo / "z-writable.txt"
    writable.write_text("writable\n")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "track foreign and writable files")
    foreign.chmod(0o644)
    for path in (repo / "shared.txt", writable):
        path.chmod(0o666)
    _install_remediation_chmod(
        tmp_path, monkeypatch, portable_chmod=portable_chmod, refused_path=foreign.name,
    )

    result = subprocess.run(
        ["sh", "-c", checkout_module.BASE_PERMISSIONS_REMEDIATION],
        env={**os.environ, "WORKLINK_REPO": str(repo)}, capture_output=True, text=True,
    )

    assert result.returncode == 0, result.stderr
    assert f"chmod: ./{foreign.name}: Operation not permitted" in result.stderr
    for path in (foreign, repo / "shared.txt", writable):
        assert stat.S_IMODE(path.stat().st_mode) == 0o644


@pytest.mark.parametrize("portable_chmod", [False, True])
@pytest.mark.parametrize("mode", [0o664, 0o646, 0o666])
def test_base_permissions_remediation_refuses_non_owned_writable_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, portable_chmod: bool, mode: int,
) -> None:
    repo = _repo_with_main(tmp_path)
    foreign = repo / "shared.txt"
    foreign.chmod(mode)
    _install_remediation_chmod(
        tmp_path, monkeypatch, portable_chmod=portable_chmod, refused_path=foreign.name,
    )

    result = subprocess.run(
        ["sh", "-c", checkout_module.BASE_PERMISSIONS_REMEDIATION],
        env={**os.environ, "WORKLINK_REPO": str(repo)}, capture_output=True, text=True,
    )

    assert result.returncode != 0
    assert f"chmod: ./{foreign.name}: Operation not permitted" in result.stderr
    assert stat.S_IMODE(foreign.stat().st_mode) == mode


def test_base_permissions_remediation_fails_closed_on_inspection_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _repo_with_main(tmp_path)
    (repo / "shared.txt").chmod(0o666)
    real_find = shutil.which("find")
    assert real_find is not None
    _install_remediation_chmod(
        tmp_path, monkeypatch, portable_chmod=True, refused_path="shared.txt",
    )
    wrapper = tmp_path / "bin/find"
    wrapper.write_text(
        '#!/bin/sh\n'
        '[ "$1" != ./shared.txt ] || { echo "inspection unavailable" >&2; exit 1; }\n'
        f'exec {shlex.quote(real_find)} "$@"\n'
    )
    wrapper.chmod(0o755)

    result = subprocess.run(
        ["sh", "-c", checkout_module.BASE_PERMISSIONS_REMEDIATION],
        env={**os.environ, "WORKLINK_REPO": str(repo)}, capture_output=True, text=True,
    )

    assert result.returncode != 0
    assert "inspection unavailable" in result.stderr


@pytest.mark.parametrize("portable_chmod", [False, True])
def test_base_permissions_remediation_leaves_ignored_data_untouched(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, portable_chmod: bool,
) -> None:
    if portable_chmod:
        _install_remediation_chmod(tmp_path, monkeypatch, portable_chmod=True)
    repo = _repo_with_main(tmp_path)
    _git(repo, "config", "core.filemode", "false")
    (repo / "shared.txt").chmod(0o666)
    (repo / ".git/HEAD").chmod(0o666)
    (repo / ".git/refs").chmod(0o777)
    ignored = repo / ".venv" / "python"
    ignored.parent.mkdir()
    ignored.write_text("ignored\n")
    ignored.chmod(0o666)
    (repo / "tracked-link").symlink_to(".venv/python")
    executable = repo / "-executable script\nname"
    executable.write_text("#!/bin/sh\nexit 0\n")
    _git(repo, "add", "--", "tracked-link", executable.name)
    _git(repo, "commit", "-qm", "track a symlink and an option-like executable path")
    executable.chmod(0o777)
    exclude = repo / ".git/info/exclude"
    exclude.write_text(exclude.read_text() + "\n.venv/\n")
    subprocess.run(["sh", "-c", checkout_module.BASE_PERMISSIONS_REMEDIATION],
                   env={**os.environ, "WORKLINK_REPO": str(repo)}, check=True)
    assert stat.S_IMODE(ignored.stat().st_mode) == 0o666
    assert stat.S_IMODE(executable.stat().st_mode) == 0o755
    docs = Path(__file__).resolve().parents[1] / "docs/internal/WORKLINK.md"
    assert checkout_module.BASE_PERMISSIONS_REMEDIATION in docs.read_text()
    assert stat.S_IMODE((repo / "shared.txt").stat().st_mode) == 0o644
    assert stat.S_IMODE((repo / ".git/HEAD").stat().st_mode) == 0o644
    assert stat.S_IMODE((repo / ".git/refs").stat().st_mode) == 0o755
    assert create_worktree(repo, issue_id=2140, attempt=1).path.exists()


def test_controller_source_overlap_guard_refuses_same_tree(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _repo_with_main(tmp_path)
    monkeypatch.setenv("MIMIR_SOURCE_DIR", str(repo))

    with pytest.raises(RuntimeError, match="overlaps the running controller source"):
        create_isolated_checkout(repo, issue_id=1465, attempt=1)


def test_dirty_worklink_base_cannot_contaminate_controller_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    controller_root = tmp_path / "controller-tree"
    controller_root.mkdir()
    controller = _repo_with_main(controller_root)
    base = tmp_path / "worklink-base"
    subprocess.run(["git", "clone", "-q", _git(controller, "remote", "get-url", "origin"), str(base)], check=True)
    monkeypatch.setenv("MIMIR_SOURCE_DIR", str(controller))
    (base / "foreign.txt").write_text("build contamination\n", encoding="utf-8")

    with pytest.raises(RuntimeError, match=r"base repo refused \(dirty\)"):
        create_isolated_checkout(base, issue_id=1465, attempt=2)

    assert _git(controller, "status", "--porcelain") == ""
    assert not (controller / "foreign.txt").exists()


def test_staged_addition_refuses_base_and_names_path(tmp_path: Path) -> None:
    repo = _repo_with_main(tmp_path)
    (repo / "staged.txt").write_text("foreign\n", encoding="utf-8")
    _git(repo, "add", "staged.txt")

    message, event = _base_refusal(repo)

    assert "staged (1): 'staged.txt'" in message
    assert event == (
        "worklink_base_repo_refused",
        {
            "repo": str(repo),
            "reason": "dirty",
            "detail": "1 dirty path(s); staged (1): 'staged.txt'",
            "dirty_count": 1,
            "staged_count": 1,
            "staged_paths": ["staged.txt"],
            "unstaged_count": 0,
            "unstaged_paths": [],
            "untracked_count": 0,
            "untracked_paths": [],
            "sample_limit": 20,
        },
    )


def test_unstaged_modification_refuses_base_and_names_path(tmp_path: Path) -> None:
    repo = _repo_with_main(tmp_path)
    (repo / "shared.txt").write_text("foreign\n", encoding="utf-8")

    message, event = _base_refusal(repo)

    assert "unstaged (1): 'shared.txt'" in message
    assert event[1]["unstaged_paths"] == ["shared.txt"]


def test_ignored_only_untracked_content_is_accepted(tmp_path: Path) -> None:
    repo = _repo_with_main(tmp_path)
    (repo / ".gitignore").write_text(".venv/\n.worktrees/\n", encoding="utf-8")
    _git(repo, "add", ".gitignore")
    _git(repo, "commit", "-q", "-m", "ignore local directories")
    (repo / ".venv").mkdir()
    (repo / ".venv" / "python").write_text("ignored\n", encoding="utf-8")
    (repo / ".venv" / "python").chmod(0o666)
    (repo / ".worktrees").mkdir()
    (repo / ".worktrees" / "attempt").write_text("ignored\n", encoding="utf-8")
    events: list[tuple[str, dict[str, object]]] = []

    lease = create_worktree(
        repo,
        issue_id=1459,
        attempt=1,
        event_logger=lambda name, **payload: events.append((name, payload)),
    )

    assert lease.path.exists()
    assert events == []


def test_base_repo_owner_mismatch_refuses_before_git_runs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A base repo owned by another account is refused without consulting git.

    Running ``git status`` as a non-owner yields "dubious ownership" and an EMPTY
    porcelain result, which reads as clean. The sibling test covers that reactive
    path; this one covers the proactive uid comparison that avoids it entirely.
    """
    events: list[tuple[str, dict[str, object]]] = []
    owner_uid = tmp_path.stat().st_uid

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        raise AssertionError(f"git must not run when the base owner differs: {list(args)}")

    monkeypatch.setattr(checkout_module.os, "geteuid", lambda: owner_uid + 1)

    with pytest.raises(RuntimeError, match="owner_mismatch.*status account uid"):
        create_worktree(
            tmp_path,
            issue_id=1459,
            attempt=1,
            runner=runner,
            event_logger=lambda name, **payload: events.append((name, payload)),
        )

    assert events[0][0] == "worklink_base_repo_refused"
    payload = events[0][1]
    assert payload["reason"] == "owner_mismatch"
    assert payload["owner_uid"] == owner_uid
    assert payload["effective_uid"] == owner_uid + 1


def test_git_status_ownership_failure_refuses_instead_of_reading_empty_stdout(
    tmp_path: Path,
) -> None:
    events: list[tuple[str, dict[str, object]]] = []

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        assert args[3] == "status"
        return subprocess.CompletedProcess(
            list(args),
            128,
            stdout="",
            stderr="fatal: detected dubious ownership in repository\n",
        )

    with pytest.raises(RuntimeError, match="status_failed.*dubious ownership"):
        create_worktree(
            tmp_path,
            issue_id=1459,
            attempt=1,
            runner=runner,
            event_logger=lambda name, **payload: events.append((name, payload)),
        )

    assert events[0][0] == "worklink_base_repo_refused"
    assert events[0][1]["reason"] == "status_failed"


def test_default_factory_entrypoint_resolves_outside_allocated_checkout(
    tmp_path: Path,
) -> None:
    lease = create_worktree(_repo_with_main(tmp_path), issue_id=1606, attempt=1)

    entrypoint = Path(DEFAULT_FACTORY_ENTRYPOINT).resolve()
    assert not entrypoint.is_relative_to(lease.path.resolve())


def _repo_with_stale_local_main(tmp_path: Path) -> tuple[Path, Path, str, str]:
    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "-q", "--bare", str(origin)], check=True)
    repo = tmp_path / "repo"
    subprocess.run(["git", "clone", "-q", str(origin), str(repo)], check=True)
    _git(repo, "config", "user.email", "t@e.com")
    _git(repo, "config", "user.name", "t")
    _git(repo, "checkout", "-q", "-b", "main")
    (repo / "a.txt").write_text("base\n")
    _git(repo, "add", "a.txt")
    _git(repo, "commit", "-q", "-m", "base")
    _git(repo, "push", "-q", "origin", "HEAD:main")
    _git(origin, "symbolic-ref", "HEAD", "refs/heads/main")
    exclude = repo / ".git" / "info" / "exclude"
    exclude.write_text(exclude.read_text(encoding="utf-8") + "\n.worklink/\n", encoding="utf-8")
    stale_sha = _git(repo, "rev-parse", "HEAD")

    updater = tmp_path / "updater"
    subprocess.run(["git", "clone", "-q", str(origin), str(updater)], check=True)
    _git(updater, "config", "user.email", "t@e.com")
    _git(updater, "config", "user.name", "t")
    _git(updater, "checkout", "-q", "main")
    (updater / "a.txt").write_text("base\nfresh\n")
    _git(updater, "commit", "-q", "-am", "fresh")
    _git(updater, "push", "-q", "origin", "HEAD:main")
    fresh_sha = _git(updater, "rev-parse", "HEAD")
    assert fresh_sha != stale_sha
    return origin, repo, stale_sha, fresh_sha


@pytest.mark.parametrize("isolated", [False, True])
def test_attempt_base_fetch_uses_fresh_origin_without_mutating_source(
    tmp_path: Path, isolated: bool
) -> None:
    _origin, repo, stale_sha, fresh_sha = _repo_with_stale_local_main(tmp_path)
    head_before = _git(repo, "rev-parse", "HEAD")
    branch_before = _git(repo, "branch", "--show-current")
    status_before = _git(repo, "status", "--short")

    if isolated:
        lease = create_isolated_checkout(repo, issue_id=521, attempt=1, base="main")
    else:
        lease = create_worktree(repo, issue_id=521, attempt=1, base="main")

    assert head_before == stale_sha
    assert _git(repo, "rev-parse", "HEAD") == head_before
    assert _git(repo, "branch", "--show-current") == branch_before
    assert _git(repo, "rev-parse", "refs/heads/main") == stale_sha
    assert _git(repo, "status", "--short") == status_before
    assert _git(repo, "rev-parse", "origin/main") == fresh_sha
    assert _git(lease.path, "rev-parse", "HEAD") == fresh_sha
    assert lease.local_base in ("origin/main", fresh_sha)


def test_base_fetch_failure_gates_build_and_logs_real_reason(tmp_path: Path) -> None:
    (tmp_path / ".git").mkdir()
    calls: list[list[str]] = []
    events: list[tuple[str, dict[str, object]]] = []

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        if args[-3:-1] == ["fetch", "origin"]:
            return subprocess.CompletedProcess(list(args), 128, stdout="", stderr="network down\n")
        return completed(args)

    def event_logger(event_type: str, **payload: object) -> None:
        events.append((event_type, payload))

    with pytest.raises(RuntimeError, match="base repo fetch failed for origin/main"):
        create_worktree(
            tmp_path,
            issue_id=521,
            attempt=2,
            base="main",
            runner=runner,
            event_logger=event_logger,
        )

    # A failed fetch now also probes for refs left dangling by a reclaimed
    # alternate, because that residue makes every fetch fail until it is pruned
    # (2026-07-28: a leftover refs/remotes/origin/pr/1188 cost six worklink
    # attempts). Here the probe finds nothing, so the fetch must NOT be retried —
    # an unclassified diagnostic must fail closed, not double up.
    assert calls == [
        [
            "git", "-C", str(tmp_path), "status", "--porcelain=v1", "-z",
            "--untracked-files=all", "--ignored=no",
        ],
        ["git", "-C", str(tmp_path), "ls-files", "-z"],
        [
            "git", "-C", str(tmp_path), "-c", "maintenance.autoDetach=false", "-c", "gc.autoDetach=false",
            "fetch", "origin", "main",
        ],
        ["git", "-C", str(tmp_path), "for-each-ref", "--format=%(refname) %(objectname)"],
    ]
    assert events == [
        (
            "worklink_base_fetch_failed",
            {
                "repo": str(tmp_path),
                "base": "main",
                "returncode": 128,
                "stdout": "",
                "stderr": "network down",
            },
        )
    ]


@pytest.mark.parametrize("hardlink_failure", [False, True])
def test_isolated_checkout_holds_the_base_lock_until_the_clone_is_complete(
    tmp_path: Path, hardlink_failure: bool,
) -> None:
    """Another build's fetch may run maintenance on the objects being cloned."""
    _origin, repo, _stale_sha, fresh_sha = _repo_with_stale_local_main(tmp_path)
    lock = repo / ".git" / "worklink-base-fetch.lock"
    held: list[tuple[str, bool]] = []

    def lock_is_held() -> bool:
        with lock.open() as handle:
            try:
                checkout_module.fcntl.flock(
                    handle.fileno(), checkout_module.fcntl.LOCK_EX | checkout_module.fcntl.LOCK_NB,
                )
            except BlockingIOError:
                return True
            return False

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if args[:2] == ["git", "clone"]:
            held.append(("copy" if "--no-hardlinks" in args else "link", lock_is_held()))
            if hardlink_failure and "--no-hardlinks" not in args:
                return subprocess.CompletedProcess(args, 128, "", "fatal: failed to create link 'x'")
        if args[3:5] == ["checkout", "-B"]:
            held.append(("checkout", lock_is_held()))
        return subprocess.run(args, capture_output=True, text=True, check=False)

    lease = create_isolated_checkout(repo, issue_id=2588, attempt=1, runner=runner)

    assert _git(lease.path, "rev-parse", "HEAD") == fresh_sha
    clones = [("link", True), ("copy", True)] if hardlink_failure else [("link", True)]
    # Work inside the new checkout no longer needs the base repository.
    assert held == [*clones, ("checkout", False)]


def test_failed_isolated_clone_releases_the_base_lock(tmp_path: Path) -> None:
    _origin, repo, _stale_sha, _fresh_sha = _repo_with_stale_local_main(tmp_path)

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if args[:2] == ["git", "clone"]:
            return subprocess.CompletedProcess(args, 128, "", "fatal: clone broke")
        return subprocess.run(args, capture_output=True, text=True, check=False)

    with pytest.raises(RuntimeError, match="clone broke"):
        create_isolated_checkout(repo, issue_id=2588, attempt=1, runner=runner)

    with (repo / ".git" / "worklink-base-fetch.lock").open() as handle:
        checkout_module.fcntl.flock(
            handle.fileno(), checkout_module.fcntl.LOCK_EX | checkout_module.fcntl.LOCK_NB,
        )


@pytest.mark.parametrize("shared_repo", [True, False])
def test_fresh_base_fetch_serialized_across_processes(tmp_path: Path, shared_repo: bool) -> None:
    """Force overlap without sleeping: the second fetch must wait on the real flock."""
    _origin, repo, stale_sha, fresh_sha = _repo_with_stale_local_main(tmp_path)
    if shared_repo:
        other_repo = tmp_path / "alias"
        other_repo.symlink_to(repo, target_is_directory=True)
        other_tip = fresh_sha
    else:
        other_root = tmp_path / "independent"
        other_root.mkdir()
        _, other_repo, _, other_tip = _repo_with_stale_local_main(other_root)
    context = multiprocessing.get_context("fork")
    events = context.Queue()
    release_fetch = context.Event()
    release_verify = context.Event()

    def prepare(number: int, path: Path) -> None:
        real_flock = checkout_module.fcntl.flock

        def observed_flock(fd: int, operation: int) -> None:
            if operation == checkout_module.fcntl.LOCK_EX:
                try:
                    real_flock(fd, operation | checkout_module.fcntl.LOCK_NB)
                    return
                except BlockingIOError:
                    events.put(("waiting", number))
            real_flock(fd, operation)

        checkout_module.fcntl.flock = observed_flock

        def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
            if args[-3:-1] == ["fetch", "origin"]:
                events.put(("fetch", number))
                if number == 1:
                    assert release_fetch.wait(20)
            if number == 1 and args[3:] == ["rev-parse", "--verify", "origin/main"]:
                events.put(("verify", number))
                assert release_verify.wait(20)
            return subprocess.run(args, capture_output=True, text=True, check=False)

        try:
            start = checkout_module._prepare_fresh_base(
                path, "main", base_fetch=True, runner=runner, event_logger=None,
            )
            events.put(("done", number, start, _git(path, "rev-parse", start)))
        except BaseException as exc:
            events.put(("error", number, repr(exc)))
            raise

    first = context.Process(target=prepare, args=(1, repo))
    second = context.Process(target=prepare, args=(2, other_repo))
    first.start()
    try:
        assert events.get(timeout=20) == ("fetch", 1)
        second.start()
        if shared_repo:
            # Deleting the production lock deterministically yields ("fetch", 2)
            # here instead, even if Git itself happens not to lose the ref race.
            assert events.get(timeout=20) == ("waiting", 2)
        else:
            assert events.get(timeout=20) == ("fetch", 2)
            assert events.get(timeout=20) == ("done", 2, "origin/main", other_tip)
        release_fetch.set()
        assert events.get(timeout=20) == ("verify", 1)
        lock = repo / ".git" / "worklink-base-fetch.lock"
        with lock.open() as handle:
            with pytest.raises(BlockingIOError):
                checkout_module.fcntl.flock(
                    handle.fileno(), checkout_module.fcntl.LOCK_EX | checkout_module.fcntl.LOCK_NB,
                )
        release_verify.set()
        remaining = [events.get(timeout=20) for _ in range(3 if shared_repo else 1)]
        assert ("done", 1, "origin/main", fresh_sha) in remaining
        if shared_repo:
            assert ("fetch", 2) in remaining
            assert ("done", 2, "origin/main", fresh_sha) in remaining
    finally:
        release_fetch.set()
        release_verify.set()
        first.join(timeout=20)
        if second.pid is not None:
            second.join(timeout=20)
        for process in (first, second):
            if process.is_alive():
                process.terminate()
                process.join(timeout=20)
        events.close()
    assert first.exitcode == second.exitcode == 0
    assert _git(repo, "rev-parse", "HEAD") == stale_sha
    assert _git(repo, "status", "--porcelain") == ""
    # The persistent lock is released, not removed, when preparation returns.
    with lock.open() as handle:
        checkout_module.fcntl.flock(handle.fileno(), checkout_module.fcntl.LOCK_EX | checkout_module.fcntl.LOCK_NB)


@pytest.mark.parametrize("failures", [1, 2, 3])
def test_base_fetch_ref_lock_retries_are_bounded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failures: int,
) -> None:
    _, repo, _, fresh_sha = _repo_with_stale_local_main(tmp_path)
    fetches = []
    delays = []
    monkeypatch.setattr(checkout_module.time, "sleep", delays.append)

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if args[-3:-1] == ["fetch", "origin"]:
            fetches.append(list(args))
            if len(fetches) <= failures:
                return subprocess.CompletedProcess(args, 1, "", "error: cannot lock ref 'refs/remotes/origin/main'")
        return subprocess.run(args, capture_output=True, text=True, check=False)

    def prepare() -> str:
        return checkout_module._prepare_fresh_base(
            repo, "main", base_fetch=True, runner=runner, event_logger=None,
        )

    if failures == 3:
        with pytest.raises(checkout_module.BaseFetchContentionError, match="after 3 attempts"):
            prepare()
        # An exhausted fetch must release its lock, too.
        lock = repo / ".git" / "worklink-base-fetch.lock"
        with lock.open() as handle:
            checkout_module.fcntl.flock(handle.fileno(), checkout_module.fcntl.LOCK_EX | checkout_module.fcntl.LOCK_NB)
    else:
        assert _git(repo, "rev-parse", prepare()) == fresh_sha
    assert len(fetches) == min(failures + 1, 3)
    assert delays == [0.1, 0.2][:min(failures, 2)]


@pytest.mark.parametrize("stderr", [
    "fatal: Could not resolve host: github.com",
    "fatal: Couldn't connect to server",
    "fatal: Connection timed out",
    "fatal: Operation timed out after 30000 milliseconds",
    "fatal: Recv failure: Connection reset by peer",
    "fatal: Failed to connect to github.com port 443",
    "fatal: The requested URL returned error: 500",
    "fatal: The requested URL returned error: 503",
    "fatal: HTTP 502",
    "fatal: HTTP/2 504",
])
@pytest.mark.parametrize("recover", [True, False])
def test_base_fetch_network_retries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stderr: str, recover: bool,
) -> None:
    _, repo, _, fresh_sha = _repo_with_stale_local_main(tmp_path)
    fetches = []
    delays = []
    events = []
    monkeypatch.setattr(checkout_module.time, "sleep", delays.append)

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if args[-3:-1] == ["fetch", "origin"]:
            fetches.append(list(args))
            if not recover or len(fetches) == 1:
                return subprocess.CompletedProcess(args, 128, "", stderr)
        return subprocess.run(args, capture_output=True, text=True, check=False)

    def prepare() -> str:
        return checkout_module._prepare_fresh_base(
            repo, "main", base_fetch=True, runner=runner,
            event_logger=lambda name, **fields: events.append((name, fields)),
        )

    if recover:
        assert _git(repo, "rev-parse", prepare()) == fresh_sha
        assert len(fetches) == 2
        assert delays == [10]
        assert events == []
    else:
        with pytest.raises(checkout_module.BaseFetchTransientError, match="after 4 attempts"):
            prepare()
        assert len(fetches) == 4
        assert delays == [10, 20, 30]
        assert events == [("worklink_base_fetch_transient", {
            "repo": str(repo), "base": "main", "returncode": 128, "stderr": stderr,
        })]
        with (repo / ".git" / "worklink-base-fetch.lock").open() as handle:
            checkout_module.fcntl.flock(handle.fileno(), checkout_module.fcntl.LOCK_EX | checkout_module.fcntl.LOCK_NB)


@pytest.mark.parametrize("stderr", [
    "fatal: The requested URL returned error: 401",
    "fatal: The requested URL returned error: 403",
    "fatal: HTTP/2 403",
    "fatal: Authentication failed",
    "fatal: Repository not found",
    "fatal: couldn't find remote ref main",
    "fatal: bad object refs/heads/main",
    "network down",
    "",
    # Never trust stdout, unknown messages, or mixed permanent/transient errors.
    "fatal: Authentication failed\nCould not resolve host: github.com",
    "fatal: HTTP 403\nConnection reset by peer",
    "fatal: permission denied\nFailed to connect",
    "fatal: couldn't find remote ref main\nConnection timed out",
    "fatal: bad object refs/heads/main\nHTTP 502",
])
def test_base_fetch_real_faults_are_not_retried(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stderr: str,
) -> None:
    fetches = []
    delays = []
    monkeypatch.setattr(checkout_module.time, "sleep", delays.append)

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if args[-3:-1] == ["fetch", "origin"]:
            fetches.append(list(args))
            return subprocess.CompletedProcess(args, 128, "Could not resolve host", stderr)
        return completed(args)

    with pytest.raises(RuntimeError, match="base repo fetch failed"):
        checkout_module._fetch_and_verify_base(tmp_path, "main", runner=runner, event_logger=None)
    assert len(fetches) == 1
    assert delays == []


def test_base_fetch_transient_event_redacts_credentials(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    events = []
    monkeypatch.setattr(checkout_module.time, "sleep", lambda _: None)
    secret = "ghp_" + "a" * 36
    stderr = f"fatal: unable to access 'https://builder:private-password@github.com/repo/': Could not resolve host: github.com token={secret}"
    with pytest.raises(checkout_module.BaseFetchTransientError):
        checkout_module._fetch_base_from_origin(
            tmp_path, "main",
            runner=lambda args: subprocess.CompletedProcess(args, 128, "", stderr),
            event_logger=lambda name, **fields: events.append((name, fields)),
        )
    assert len(events) == 1
    assert events[0][0] == "worklink_base_fetch_transient"
    assert secret not in events[0][1]["stderr"]
    assert "private-password" not in events[0][1]["stderr"]
    assert "builder" not in events[0][1]["stderr"]
    assert "Could not resolve host" in events[0][1]["stderr"]


def test_base_fetch_network_retry_stops_on_auth_fault(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    errors = iter(["Could not resolve host: github.com", "The requested URL returned error: 403"])
    delays = []
    events = []
    monkeypatch.setattr(checkout_module.time, "sleep", delays.append)

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if args[-3:-1] == ["fetch", "origin"]:
            return subprocess.CompletedProcess(args, 128, "", next(errors))
        return completed(args)

    with pytest.raises(RuntimeError, match="base repo fetch failed"):
        checkout_module._fetch_and_verify_base(
            tmp_path, "main", runner=runner,
            event_logger=lambda name, **fields: events.append((name, fields)),
        )
    assert delays == [10]
    assert [name for name, _ in events] == ["worklink_base_fetch_failed"]
    assert events[0][1]["stderr"] == "The requested URL returned error: 403"


@pytest.mark.parametrize("age", [1, 599, 600, 601])
def test_real_git_ref_lock_age_controls_deferral(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, age: int,
) -> None:
    _, repo, _, _ = _repo_with_stale_local_main(tmp_path)
    lock = repo / ".git" / "refs" / "remotes" / "origin" / "main.lock"
    lock.write_text("external process")
    os.utime(lock, (2000 - age, 2000 - age))
    monkeypatch.setattr(checkout_module.time, "time", lambda: 2000.0)
    monkeypatch.setattr(checkout_module.time, "sleep", lambda _: None)
    expected = RuntimeError if age >= 600 else checkout_module.BaseFetchContentionError
    with pytest.raises(expected) as caught:
        checkout_module._prepare_fresh_base(
            repo, "main", base_fetch=True, runner=checkout_module._default_runner, event_logger=None,
        )
    if age >= 600:
        assert not isinstance(caught.value, checkout_module.BaseFetchContentionError)
        assert f"stale base fetch ref lock: {lock}" in str(caught.value)
    else:
        assert "after 3 attempts" in str(caught.value)
    assert lock.read_text() == "external process"


def test_base_with_no_origin_counterpart_fails_closed(tmp_path: Path) -> None:
    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "-q", "--bare", str(origin)], check=True)
    repo = tmp_path / "repo"
    subprocess.run(["git", "clone", "-q", str(origin), str(repo)], check=True)
    _git(repo, "config", "user.email", "t@e.com")
    _git(repo, "config", "user.name", "t")
    _git(repo, "checkout", "-q", "-b", "main")
    (repo / "a.txt").write_text("base\n")
    _git(repo, "add", "a.txt")
    _git(repo, "commit", "-q", "-m", "base")
    _git(repo, "checkout", "-q", "-b", "local-only")
    (repo / "a.txt").write_text("local\n")
    _git(repo, "commit", "-q", "-am", "local")
    local_sha = _git(repo, "rev-parse", "local-only")

    with pytest.raises(RuntimeError, match="base repo fetch failed for origin/local-only"):
        create_worktree(repo, issue_id=521, attempt=3, base="local-only")

    assert _git(repo, "rev-parse", "local-only") == local_sha
    missing = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "--verify", "--quiet", "origin/local-only"],
        capture_output=True,
        text=True,
    )
    assert missing.returncode != 0


def test_all_alternates_are_backed_up_and_pruned_before_fetch(tmp_path: Path) -> None:
    repo = _repo_with_main(tmp_path)
    alternates = repo / ".git" / "objects" / "info" / "alternates"
    live = tmp_path / "live-objects"
    live.mkdir()
    dead = tmp_path / "deleted-objects"
    original = f"{live}\n{dead}\n"
    alternates.write_text(original, encoding="utf-8")
    calls: list[list[str]] = []

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        return subprocess.run(list(args), capture_output=True, text=True, check=False)

    lease = create_worktree(repo, issue_id=967, attempt=1, runner=runner)

    fetches = [call for call in calls if call[:3] == ["git", "-C", str(repo)] and call[-3:-1] == ["fetch", "origin"]]
    assert len(fetches) == 1
    assert not alternates.exists()
    backups = list(alternates.parent.glob("alternates.worklink-backup*"))
    assert len(backups) == 1
    assert backups[0].read_text(encoding="utf-8") == original
    assert _git(lease.path, "rev-parse", "HEAD") == _git(repo, "rev-parse", "origin/main")


def test_valid_alternate_is_repaired_before_isolated_clone(tmp_path: Path) -> None:
    repo = _repo_with_main(tmp_path)
    donor = tmp_path / "donor"
    subprocess.run(["git", "init", "-q", str(donor)], check=True)
    alternates = repo / ".git" / "objects" / "info" / "alternates"
    alternates.write_text(f"{donor / '.git' / 'objects'}\n", encoding="utf-8")
    events: list[tuple[str, dict[str, object]]] = []
    calls: list[list[str]] = []

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        return subprocess.run(list(args), capture_output=True, text=True, check=False)

    lease = create_isolated_checkout(
        repo,
        issue_id=1033,
        attempt=1,
        event_logger=lambda name, **payload: events.append((name, payload)),
        runner=runner,
    )

    assert not alternates.exists()
    assert _git(lease.path, "rev-parse", "HEAD") == _git(repo, "rev-parse", "origin/main")
    repaired = next(payload for name, payload in events if name == "worklink_base_alternates_repaired")
    assert repaired["pruned"] == [str(donor / ".git" / "objects")]
    assert repaired["retained"] == []
    fsck_index = next(i for i, call in enumerate(calls) if "fsck" in call)
    prune_index = next(
        i for i, call in enumerate(calls) if call[-3:] == ["worktree", "prune", "--verbose"]
    )
    assert fsck_index < prune_index


def test_alternate_repair_recovers_probe_file_left_by_sigkill(tmp_path: Path) -> None:
    repo = _repo_with_main(tmp_path)
    donor = tmp_path / "donor"
    subprocess.run(["git", "init", "-q", str(donor)], check=True)
    alternates = repo / ".git" / "objects" / "info" / "alternates"
    original = f"{donor / '.git' / 'objects'}\n"
    alternates.write_text(original, encoding="utf-8")
    interrupted = alternates.with_name("alternates.worklink-check")
    alternates.replace(interrupted)
    events: list[tuple[str, dict[str, object]]] = []

    lease = create_isolated_checkout(
        repo,
        issue_id=1033,
        attempt=3,
        event_logger=lambda name, **payload: events.append((name, payload)),
    )

    assert not alternates.exists()
    assert not interrupted.exists()
    backups = list(alternates.parent.glob("alternates.worklink-backup*"))
    assert len(backups) == 1
    assert backups[0].read_text(encoding="utf-8") == original
    assert _git(lease.path, "rev-parse", "HEAD") == _git(repo, "rev-parse", "origin/main")
    recovered_index = next(
        i for i, (name, _payload) in enumerate(events)
        if name == "worklink_base_alternates_probe_recovered"
    )
    repaired_index = next(
        i for i, (name, _payload) in enumerate(events)
        if name == "worklink_base_alternates_repaired"
    )
    assert recovered_index < repaired_index
    recovered = events[recovered_index][1]
    assert recovered["restored_from"] == str(interrupted)
    assert recovered["restored_to"] == str(alternates)


def test_alternate_repair_refuses_ambiguous_interrupted_probe_files(tmp_path: Path) -> None:
    repo = _repo_with_main(tmp_path)
    alternates = repo / ".git" / "objects" / "info" / "alternates"
    first = alternates.with_name("alternates.worklink-check")
    second = alternates.with_name("alternates.worklink-check.1")
    first.write_text("/first/objects\n", encoding="utf-8")
    second.write_text("/second/objects\n", encoding="utf-8")

    with pytest.raises(RuntimeError, match="multiple interrupted probe files"):
        create_isolated_checkout(repo, issue_id=1033, attempt=4)

    assert not alternates.exists()
    assert first.read_text(encoding="utf-8") == "/first/objects\n"
    assert second.read_text(encoding="utf-8") == "/second/objects\n"


def test_alternate_repair_refuses_objects_available_only_from_alternate(tmp_path: Path) -> None:
    repo = _repo_with_main(tmp_path)
    donor = tmp_path / "donor"
    subprocess.run(["git", "init", "-q", str(donor)], check=True)
    _git(donor, "config", "user.email", "t@e.com")
    _git(donor, "config", "user.name", "t")
    _git(donor, "commit", "-q", "--allow-empty", "-m", "alternate only")
    unique_sha = _git(donor, "rev-parse", "HEAD")
    alternates = repo / ".git" / "objects" / "info" / "alternates"
    alternate_objects = donor / ".git" / "objects"
    alternates.write_text(f"{alternate_objects}\n", encoding="utf-8")
    _git(repo, "update-ref", "refs/heads/rescue-alternate", unique_sha)
    events: list[tuple[str, dict[str, object]]] = []

    with pytest.raises(RuntimeError, match=unique_sha):
        create_isolated_checkout(
            repo,
            issue_id=1033,
            attempt=2,
            event_logger=lambda name, **payload: events.append((name, payload)),
        )

    assert alternates.read_text(encoding="utf-8") == f"{alternate_objects}\n"
    assert _git(repo, "rev-parse", "refs/heads/rescue-alternate") == unique_sha
    refused = next(
        payload for name, payload in events
        if name == "worklink_base_alternates_repair_refused"
    )
    assert unique_sha in refused["at_risk_objects"]
    assert refused["retained"] == [str(alternate_objects)]
    assert refused["retained_refs"] == [f"refs/heads/rescue-alternate@{unique_sha}"]


def test_requested_base_ignores_first_fetch_head_entry_when_current(tmp_path: Path) -> None:
    fetch_head = tmp_path / ".git" / "FETCH_HEAD"
    fetch_head.parent.mkdir()
    fetch_head.write_text(
        "main123\t\tbranch 'main' of example.invalid/repo\n"
        "feature123\t\tbranch 'feature/acp' of example.invalid/repo\n",
        encoding="utf-8",
    )
    calls: list[list[str]] = []

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        if args[-2:] == ["--verify", "origin/feature/acp"]:
            return subprocess.CompletedProcess(list(args), 0, stdout="feature123\n", stderr="")
        return completed(args)

    lease = create_worktree(
        tmp_path,
        issue_id=1458,
        attempt=1,
        base="feature/acp",
        runner=runner,
    )

    assert lease.local_base == "origin/feature/acp"
    assert [
        "git", "-C", str(tmp_path), "merge-base", "--is-ancestor",
        "feature123", "origin/feature/acp",
    ] in calls
    assert not any("FETCH_HEAD" in call for call in calls)


@pytest.mark.parametrize("base,first_base", [("main", "feature/acp"), ("feature/acp", "main")])
def test_stale_remote_tracking_base_fails_with_named_ref_and_behind_count(
    tmp_path: Path,
    base: str,
    first_base: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    remote_ref = f"origin/{base}"
    fetch_head = tmp_path / ".git" / "FETCH_HEAD"
    fetch_head.parent.mkdir()
    fetch_head.write_text(
        f"other456\t\tbranch '{first_base}' of example.invalid/repo\n"
        f"origin456\t\tbranch '{base}' of example.invalid/repo\n",
        encoding="utf-8",
    )
    calls: list[list[str]] = []
    monkeypatch.setattr(checkout_module, "_resolve_local_base", lambda *_args, **_kwargs: base)

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        if args[-3:] == ["--is-ancestor", "origin456", base]:
            return completed(args, returncode=1)
        if args[-2:] == ["--verify", remote_ref]:
            return subprocess.CompletedProcess(list(args), 0, stdout="origin456\n", stderr="")
        if args[-2:] == ["--verify", base]:
            return subprocess.CompletedProcess(list(args), 0, stdout="local123\n", stderr="")
        if args[-2:] == ["--count", f"{base}..origin456"]:
            return subprocess.CompletedProcess(list(args), 0, stdout="3\n", stderr="")
        return completed(args)

    with pytest.raises(
        RuntimeError,
        match=rf"stale base local123, {remote_ref} origin456, 3 commits behind",
    ):
        create_worktree(tmp_path, issue_id=967, attempt=2, base=base, runner=runner)

    assert not any(call[3:5] == ["worktree", "add"] for call in calls)
    assert not any("FETCH_HEAD" in call for call in calls)


def test_create_worktree_real_git_feature_acp_remote_base(tmp_path: Path) -> None:
    # Regression for #467: a feature base that exists only as a remote-tracking
    # branch (origin/feature/acp) must still yield the attempt-scoped
    # branch. With a bare `worktree add -b ... <base>`, git's DWIM ignores -b and
    # checks out the base branch instead. Verified here with real git.
    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "-q", "--bare", str(origin)], check=True)
    work = tmp_path / "work"
    subprocess.run(["git", "clone", "-q", str(origin), str(work)], check=True)
    _git(work, "config", "user.email", "t@e.com")
    _git(work, "config", "user.name", "t")
    _git(work, "commit", "-q", "--allow-empty", "-m", "main commit")
    _git(work, "push", "-q", "origin", "HEAD:main")
    _git(work, "checkout", "-q", "-b", "feature/acp")
    _git(work, "commit", "-q", "--allow-empty", "-m", "feature commit")
    _git(work, "push", "-q", "origin", "feature/acp")
    feature_sha = _git(work, "rev-parse", "HEAD")

    # Fresh clone: feature/acp exists only as origin/feature/acp.
    repo = tmp_path / "fresh"
    subprocess.run(["git", "clone", "-q", str(origin), str(repo)], check=True)
    _git(repo, "config", "user.email", "t@e.com")
    _git(repo, "config", "user.name", "t")

    lease = create_worktree(repo, issue_id=441, attempt=1, base="feature/acp")

    assert lease.branch == "issue/441-a1"
    assert lease.base_ref == "feature/acp"
    assert lease.local_base == "origin/feature/acp"
    # The worktree must be on the attempt branch, NOT the base branch (the DWIM bug).
    assert _git(lease.path, "branch", "--show-current") == "issue/441-a1"
    assert _git(lease.path, "rev-parse", "HEAD") == feature_sha
    # No stray local branch named after the base was created by DWIM.
    local_branches = _git(repo, "branch", "--format=%(refname:short)").split()
    assert "feature/acp" not in local_branches


def test_create_isolated_checkout_has_real_git_dir_and_preserves_origin(tmp_path: Path) -> None:
    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "-q", "--bare", str(origin)], check=True)
    repo = tmp_path / "repo"
    subprocess.run(["git", "clone", "-q", str(origin), str(repo)], check=True)
    _git(repo, "config", "user.email", "t@e.com")
    _git(repo, "config", "user.name", "t")
    (repo / "a.txt").write_text("base\n")
    _git(repo, "add", "a.txt")
    _git(repo, "commit", "-q", "-m", "base")
    _git(repo, "push", "-q", "origin", "HEAD:main")

    lease = create_isolated_checkout(repo, issue_id=517, attempt=1, base="main")

    # #517: the isolated clone lives OUTSIDE the parent repo (a sibling), never
    # nested under repo/.worklink, so codex cannot walk up into the repo it was
    # cloned from and there is no clone-into-self.
    assert lease.path == repo.parent / ".worklink" / repo.name / "517-1"
    assert not lease.path.is_relative_to(repo)
    assert lease.branch == "issue/517-a1"
    assert lease.base_ref == "main"
    assert lease.isolated_checkout is True
    assert (lease.path / ".git").is_dir()
    assert _git(lease.path, "rev-parse", "--show-toplevel") == str(lease.path)
    assert _git(lease.path, "branch", "--show-current") == "issue/517-a1"
    assert _git(lease.path, "remote", "get-url", "origin") == str(origin)
    assert _git(lease.path, "rev-parse", "HEAD") == lease.local_base


def test_isolated_checkout_uses_explicit_effective_pushurl(tmp_path: Path) -> None:
    repo = _repo_with_main(tmp_path)
    push_target = tmp_path / "push-target.git"
    subprocess.run(["git", "init", "-q", "--bare", str(push_target)], check=True)
    _git(repo, "config", "remote.origin.pushurl", str(push_target))
    calls: list[list[str]] = []

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        return subprocess.run(list(args), capture_output=True, text=True, check=False)

    lease = create_isolated_checkout(repo, issue_id=1125, attempt=1, runner=runner)

    assert _git(repo, "remote", "get-url", "--push", "origin") == str(push_target)
    assert _git(lease.path, "remote", "get-url", "--push", "origin") == str(push_target)
    parent_resolve = ["git", "-C", str(repo), "remote", "get-url", "--push", "origin"]
    checkout_resolve = [
        "git", "-C", str(lease.path), "remote", "get-url", "--push", "origin",
    ]
    branch_checkout = [
        "git", "-C", str(lease.path), "checkout", "-B", lease.branch, lease.local_base,
    ]
    assert calls.index(parent_resolve) < calls.index(checkout_resolve) < calls.index(branch_checkout)


def test_builder_lease_resume_seeds_isolated_checkout_from_issue_ref(tmp_path: Path) -> None:
    repo = _repo_with_main(tmp_path)
    first = create_isolated_checkout(repo, issue_id=441, attempt=1)
    (first.path / "unfinished.txt").write_text("preserved work\n")
    _git(first.path, "add", "unfinished.txt")
    _git(first.path, "commit", "-m", "preserved snapshot")
    _git(first.path, "push", str(repo), "HEAD:refs/worklink/441/1")

    (repo / "new-base.txt").write_text("current base\n")
    _git(repo, "add", "new-base.txt")
    _git(repo, "commit", "-m", "base advances")
    _git(repo, "push", "origin", "HEAD:main")

    resumed = create_isolated_checkout(repo, issue_id=441, attempt=2, resume_from_attempt=1)
    assert (resumed.path / "unfinished.txt").read_text() == "preserved work\n"
    assert (resumed.path / "new-base.txt").read_text() == "current base\n"
    assert _git(resumed.path, "rev-parse", "HEAD") == resumed.local_base
    assert _git(resumed.path, "diff", "--cached", "--name-only") == "unfinished.txt"
    with pytest.raises(RuntimeError, match="preserved ref refs/worklink/442/1 is unavailable"):
        create_isolated_checkout(repo, issue_id=442, attempt=2, resume_from_attempt=1)


def test_isolated_checkout_uses_push_instead_of_effective_target(tmp_path: Path) -> None:
    repo = _repo_with_main(tmp_path)
    fetch_target = _git(repo, "remote", "get-url", "origin")
    push_target = tmp_path / "rewritten-push.git"
    subprocess.run(["git", "init", "-q", "--bare", str(push_target)], check=True)
    _git(repo, "config", f"url.{push_target}.pushInsteadOf", fetch_target)

    effective_target = _git(repo, "remote", "get-url", "--push", "origin")
    assert effective_target == str(push_target)

    lease = create_isolated_checkout(repo, issue_id=1125, attempt=2)

    assert _git(lease.path, "remote", "get-url", "--push", "origin") == effective_target


@pytest.mark.parametrize(
    ("failure", "message"),
    [
        ("set", "remote set denied"),
        ("verify", "push target lookup exploded"),
        ("mismatch", "wanted 'wanted-target', observed 'wrong-target'"),
    ],
)
def test_isolated_checkout_push_target_failures_clean_up_before_branch_creation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
    message: str,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / ".git").mkdir()
    path = tmp_path / ".worklink" / repo.name / "1125-3"
    calls: list[list[str]] = []

    def fake_clone(
        _repo: Path,
        clone_path: Path,
        **_kwargs: object,
    ) -> None:
        clone_path.mkdir(parents=True)

    monkeypatch.setattr(checkout_module, "_clone_attempt_checkout", fake_clone)

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        call = list(args)
        calls.append(call)
        if call[-2:] == ["--verify", "origin/main"]:
            return subprocess.CompletedProcess(call, 0, stdout="base-sha\n", stderr="")
        if call == ["git", "-C", str(repo), "remote", "get-url", "--push", "origin"]:
            return subprocess.CompletedProcess(call, 0, stdout="wanted-target\n", stderr="")
        if call[2] == str(path) and call[3:5] == ["remote", "set-url"] and failure == "set":
            return subprocess.CompletedProcess(call, 1, stdout="", stderr="remote set denied\n")
        if call[2] == str(path) and call[3:] == ["remote", "get-url", "--push", "origin"]:
            if failure == "verify":
                return subprocess.CompletedProcess(
                    call, 2, stdout="push target lookup exploded\n", stderr="",
                )
            return subprocess.CompletedProcess(
                call, 0, stdout=("wrong-target\n" if failure == "mismatch" else "wanted-target\n"), stderr="",
            )
        return completed(call)

    with pytest.raises(RuntimeError, match=message):
        create_isolated_checkout(repo, issue_id=1125, attempt=3, runner=runner)

    assert not path.exists()
    assert not any(call[3:5] == ["checkout", "-B"] for call in calls)


def test_cleanup_removes_successful_isolated_checkout(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    attempt = repo / ".worklink" / "517-1"
    attempt.mkdir(parents=True)
    calls: list[list[str]] = []

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        return completed(args, returncode=1 if args[-2:] == ["-D", "issue/517-a1"] else 0)

    lease = CheckoutLease(517, 1, repo, attempt, "issue/517-a1", "main", isolated_checkout=True)

    assert cleanup_checkout(lease, outcome="completed", runner=runner) is True
    assert not attempt.exists()
    assert calls == [["git", "-C", str(repo), "branch", "-D", "issue/517-a1"]]


@pytest.mark.parametrize("worker_authorized", [False, True])
def test_isolated_cleanup_tolerates_checkout_removed_concurrently(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    worker_authorized: bool,
) -> None:
    repo = tmp_path / "repo"
    attempt = repo / ".worklink" / "517-1" / "checkout"
    attempt.mkdir(parents=True)
    victim = attempt / "maintenance.lock"
    victim.write_text("lock\n")
    real_unlink = os.unlink
    raced = False

    def unlink(path: str | bytes, *, dir_fd: int | None = None) -> None:
        nonlocal raced
        if not raced and os.fsdecode(path) == victim.name:
            raced = True
            real_unlink(path, dir_fd=dir_fd)
        real_unlink(path, dir_fd=dir_fd)

    class SafeGit:
        def run(self, *_args: object, **_kwargs: object) -> None:
            return None

    monkeypatch.setattr(checkout_module.os, "unlink", unlink)
    lease = CheckoutLease(
        517,
        1,
        repo,
        attempt,
        "issue/517-a1",
        "main",
        isolated_checkout=True,
        worker_authorized=worker_authorized,
    )

    assert cleanup_checkout(
        lease,
        outcome="completed",
        runner=lambda args: completed(args, returncode=1),
        safe_git=SafeGit() if worker_authorized else None,
    ) is True
    assert raced
    assert not (attempt.parent if worker_authorized else attempt).exists()


def test_isolated_checkout_branch_pushes_from_checkout_not_parent(tmp_path: Path) -> None:
    # #518: the attempt branch + its commit live ONLY inside the isolated checkout
    # (own .git, origin already set). The PR push must run from the checkout, not
    # the parent repo — a parent-repo push fails "src refspec ... does not match any".
    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "-q", "--bare", str(origin)], check=True)
    repo = tmp_path / "repo"
    subprocess.run(["git", "clone", "-q", str(origin), str(repo)], check=True)
    _git(repo, "config", "user.email", "t@e.com")
    _git(repo, "config", "user.name", "t")
    (repo / "a.txt").write_text("base\n")
    _git(repo, "add", "a.txt")
    _git(repo, "commit", "-q", "-m", "base")
    _git(repo, "push", "-q", "origin", "HEAD:main")

    lease = create_isolated_checkout(repo, issue_id=518, attempt=1, base="main")
    # Backend work + the worklink commit land inside the isolated checkout.
    (lease.path / "b.txt").write_text("work\n")
    _git(lease.path, "config", "user.email", "t@e.com")
    _git(lease.path, "config", "user.name", "t")
    _git(lease.path, "add", "b.txt")
    _git(lease.path, "commit", "-q", "-m", "work")

    # The bug: pushing the branch from the PARENT repo fails — it has no such ref.
    parent_push = subprocess.run(
        ["git", "-C", str(repo), "push", "-u", "origin", lease.branch],
        capture_output=True, text=True,
    )
    assert parent_push.returncode != 0
    assert "does not match any" in (parent_push.stderr + parent_push.stdout)

    # The fix: pushing from the checkout that owns the branch succeeds, and the
    # branch lands on the remote for the PR.
    checkout_push = subprocess.run(
        ["git", "-C", str(lease.path), "push", "-u", "origin", lease.branch],
        capture_output=True, text=True,
    )
    assert checkout_push.returncode == 0, checkout_push.stderr
    assert lease.branch in _git(repo, "ls-remote", "--heads", "origin")


def test_self_containment_assert_rejects_parent_pointing_checkout(tmp_path: Path) -> None:
    # A checkout whose git toplevel resolves to the PARENT (the #517 escape shape)
    # must be refused, not silently used.
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    parent = str(tmp_path / "repo")

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        proc = completed(args)
        if args[-1] == "--show-toplevel":
            proc.stdout = parent
        elif args[-1] == "--absolute-git-dir":
            proc.stdout = f"{parent}/.git"
        return proc

    with pytest.raises(RuntimeError, match="self-containment"):
        _assert_self_contained_checkout(attempt, runner=runner)


def test_self_containment_assert_accepts_sound_clone(tmp_path: Path) -> None:
    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "-q", "--bare", str(origin)], check=True)
    repo = tmp_path / "repo"
    subprocess.run(["git", "clone", "-q", str(origin), str(repo)], check=True)
    _git(repo, "config", "user.email", "t@e.com")
    _git(repo, "config", "user.name", "t")
    (repo / "a.txt").write_text("base\n")
    _git(repo, "add", "a.txt")
    _git(repo, "commit", "-q", "-m", "base")
    _git(repo, "push", "-q", "origin", "HEAD:main")

    lease = create_isolated_checkout(repo, issue_id=517, attempt=2, base="main")
    # A real clone passes the cheap assert and is rooted at itself, not the parent.
    _assert_self_contained_checkout(lease.path, runner=lambda a: subprocess.run(
        list(a), capture_output=True, text=True, check=False))
    assert _git(lease.path, "rev-parse", "--show-toplevel") == str(lease.path)


def test_self_containment_assert_rejects_alternates_dependency(tmp_path: Path) -> None:
    repo = _repo_with_main(tmp_path)
    checkout = tmp_path / "referenced-checkout"
    subprocess.run(["git", "clone", "-q", "--shared", str(repo), str(checkout)], check=True)

    with pytest.raises(RuntimeError, match="alternates=True"):
        _assert_self_contained_checkout(
            checkout,
            runner=lambda args: subprocess.run(
                list(args), capture_output=True, text=True, check=False
            ),
        )


def _hardlink_failure(path: Path) -> subprocess.CompletedProcess[str]:
    """git's exact wording when it cannot hardlink an object into the clone."""
    return subprocess.CompletedProcess(
        args=[],
        returncode=128,
        stdout="",
        stderr=(
            f"fatal: failed to create link '{path}/.git/objects/dd/bb88b6dd951d45"
            "8666c3eab73a71648924ccdb': Operation not permitted\n"
        ),
    )


def test_clone_falls_back_to_object_copy_when_hardlinks_are_refused() -> None:
    """#1245 regression: one unlinkable object killed every build.

    A root-owned mode-444 object under ``fs.protected_hardlinks=1`` makes
    ``clone --local`` fail outright. The attempt must degrade to an object copy
    rather than dying, and must say so.
    """
    from mimir_cultivate.worklink.checkout import _clone_attempt_checkout

    calls: list[Sequence[str]] = []
    events: list[tuple[str, dict]] = []
    target = Path("/tmp/attempt-1029-3")

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        if "--no-hardlinks" in args:
            return subprocess.CompletedProcess(args=[], returncode=0, stdout="", stderr="")
        return _hardlink_failure(target)

    _clone_attempt_checkout(
        Path("/tmp/repo"), target,
        runner=runner,
        event_logger=lambda name, **fields: events.append((name, fields)),
    )

    assert len(calls) == 2
    assert "--no-hardlinks" not in calls[0]
    assert "--no-hardlinks" in calls[1]
    assert [name for name, _ in events] == ["worklink_checkout_hardlink_fallback"]
    assert "Operation not permitted" in events[0][1]["detail"]


def test_clone_does_not_retry_an_unrelated_failure() -> None:
    """A fallback that fires on any error would turn a real fault into 179 MB
    of copying and a confusing success. Only the hardlink error retries."""
    from mimir_cultivate.worklink.checkout import _clone_attempt_checkout

    calls: list[Sequence[str]] = []

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        return subprocess.CompletedProcess(
            args=[], returncode=128, stdout="",
            stderr="fatal: repository '/tmp/repo' does not exist\n",
        )

    with pytest.raises(RuntimeError, match="does not exist"):
        _clone_attempt_checkout(
            Path("/tmp/repo"), Path("/tmp/attempt"), runner=runner, event_logger=None,
        )

    assert len(calls) == 1


def test_clone_raises_when_the_object_copy_also_fails() -> None:
    """The fallback is a degradation, not a guarantee; it must still fail loud."""
    from mimir_cultivate.worklink.checkout import _clone_attempt_checkout

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if "--no-hardlinks" in args:
            return subprocess.CompletedProcess(
                args=[], returncode=128, stdout="", stderr="fatal: out of disk\n",
            )
        return _hardlink_failure(Path("/tmp/attempt"))

    with pytest.raises(RuntimeError, match="out of disk"):
        _clone_attempt_checkout(
            Path("/tmp/repo"), Path("/tmp/attempt"), runner=runner, event_logger=None,
        )


def test_foreign_owned_git_objects_are_reported_with_path_uid_and_mode(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    object_path = repo / ".git" / "objects" / "aa" / "object"
    object_path.parent.mkdir(parents=True)
    object_path.write_bytes(b"object")
    object_path.chmod(0o444)
    events: list[tuple[str, dict]] = []

    foreign = checkout_module.report_foreign_owned_git_objects(
        repo,
        expected_uid=object_path.stat().st_uid + 1,
        event_logger=lambda name, **fields: events.append((name, fields)),
    )

    assert foreign == [object_path]
    assert events == [
        (
            "worklink_foreign_owned_git_object",
            {
                "repo": str(repo),
                "object_path": str(object_path),
                "owner_uid": object_path.stat().st_uid,
                "expected_owner_uid": object_path.stat().st_uid + 1,
                "mode": "0o444",
            },
        )
    ]


def test_git_object_ownership_check_stays_quiet_when_every_object_matches(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    object_path = repo / ".git" / "objects" / "bb" / "object"
    object_path.parent.mkdir(parents=True)
    object_path.write_bytes(b"object")
    events: list[tuple[str, dict]] = []

    foreign = checkout_module.report_foreign_owned_git_objects(
        repo,
        expected_uid=object_path.stat().st_uid,
        event_logger=lambda name, **fields: events.append((name, fields)),
    )

    assert foreign == []
    assert events == []


def test_git_object_ownership_check_is_not_reachable_from_clone_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scanner_name = checkout_module.report_foreign_owned_git_objects.__name__

    monkeypatch.setattr(
        checkout_module,
        scanner_name,
        lambda *args, **kwargs: (_ for _ in ()).throw(
            AssertionError("ownership check reached from clone path")
        ),
    )
    checkout_module._clone_attempt_checkout(
        Path("/repo"),
        Path("/checkout"),
        runner=lambda args: completed(args),
        event_logger=None,
    )

    assert scanner_name not in inspect.getsource(checkout_module._clone_attempt_checkout)
    assert scanner_name not in inspect.getsource(checkout_module.create_isolated_checkout)


@pytest.mark.parametrize("value", [None, "", "0", "false", "off"])
def test_disabled_coding_keeps_legacy_checkout_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, value: str | None
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("MIMIR_PLUGINS", "")

    assert checkout_module._isolated_checkout_path(repo, ".worklink", 1410, 2) == (
        tmp_path / ".worklink" / "repo" / "1410-2"
    )


def test_enabled_coding_uses_bounded_hashed_checkout_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    root = tmp_path / "enabled"
    pytest.importorskip("mimir_cultivate")
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    monkeypatch.setattr(checkout_module, "_ENABLED_CHECKOUT_ROOT", root)

    path = checkout_module._isolated_checkout_path(repo, ".worklink", 1410, 2)

    assert path.parent.parent.parent == root
    assert len(path.parent.parent.name) == 64
    assert path.parent.name == "1410-2"
    assert path.name == "checkout"


def test_enabled_clone_uses_no_hardlinks() -> None:
    calls: list[list[str]] = []

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        return completed(args)

    checkout_module._clone_attempt_checkout(
        Path("/controller/repo"),
        Path("/var/lib/mimir-worklink/checkouts/repo/1410-1"),
        runner=runner,
        event_logger=None,
        no_hardlinks=True,
    )

    assert calls == [[
        "git", "clone", "--local", "--no-hardlinks", "--quiet",
        "/controller/repo", "/var/lib/mimir-worklink/checkouts/repo/1410-1",
    ]]


@pytest.mark.parametrize(
    "hardlinked_executable", [False, True], ids=["single-link", "hardlinked"]
)
def test_fd_normalization_breaks_hardlinks_and_sets_shared_modes(
    tmp_path: Path, hardlinked_executable: bool
) -> None:
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    source = tmp_path / "source"
    source.write_text("shared", encoding="utf-8")
    linked = checkout / "linked"
    linked.hardlink_to(source)
    executable_source = (
        tmp_path / "run-source" if hardlinked_executable else checkout / "run"
    )
    executable_source.write_text("#!/bin/sh\n", encoding="utf-8")
    executable_source.chmod(0o700)
    executable = checkout / "run"
    if hardlinked_executable:
        executable.hardlink_to(executable_source)
    external = tmp_path / "external"
    external.write_text("external", encoding="utf-8")
    (checkout / "link").symlink_to(external)
    original_inode = source.stat().st_ino
    executable_inode = executable.stat().st_ino
    assert executable.stat().st_nlink == (2 if hardlinked_executable else 1)
    checkout_fd = os.open(checkout, os.O_RDONLY | os.O_DIRECTORY)

    try:
        checkout_module._normalize_checkout_fd(
            checkout_fd, owner_uid=os.getuid(), group_gid=os.getgid()
        )
    finally:
        os.close(checkout_fd)

    assert linked.stat().st_ino != original_inode
    assert (executable.stat().st_ino != executable_inode) is hardlinked_executable
    assert stat.S_IMODE(checkout.stat().st_mode) == 0o2770
    assert stat.S_IMODE(linked.stat().st_mode) == 0o660
    assert stat.S_IMODE(executable.stat().st_mode) == 0o770
    assert all(
        stat.S_IMODE(path.stat(follow_symlinks=False).st_mode) & 0o007 == 0
        for path in (checkout, linked, executable)
    )
    assert external.read_text(encoding="utf-8") == "external"


def test_fd_normalization_rejects_special_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        checkout_module,
        "get_identities",
        lambda: (_ for _ in ()).throw(AssertionError("explicit identities ignored")),
    )
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    os.mkfifo(checkout / "fifo")
    checkout_fd = os.open(checkout, os.O_RDONLY | os.O_DIRECTORY)

    try:
        with pytest.raises(RuntimeError, match="special checkout entry refused"):
            checkout_module._normalize_checkout_fd(
                checkout_fd, owner_uid=os.getuid(), group_gid=os.getgid()
            )
    finally:
        os.close(checkout_fd)


def test_enabled_eligible_checkout_is_a_worker_group_path_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _repo_with_main(tmp_path)
    calls: list[list[str]] = []
    pytest.importorskip("mimir_cultivate")
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    monkeypatch.setattr(
        checkout_module,
        "get_identities",
        lambda: SimpleNamespace(mimir_uid=os.getuid(), worklink_gid=os.getgid(), worklink_uid=os.getuid() + 1),
    )

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        return subprocess.run(list(args), capture_output=True, text=True, check=False)

    source_before = repo.stat()
    lease = create_isolated_checkout(
        repo,
        issue_id=1410,
        attempt=1,
        runner=runner,
        worker_eligible=True,
    )
    try:
        # Leaf builds use base's path-addressed checkout: the worklink uid
        # reaches it through the shared, worklink-group parent, and no
        # FD-anchored authorization is minted.
        assert lease.path == repo.parent / ".worklink" / repo.name / "1410-1"
        assert lease.worker_authorized is False
        assert lease.authorization is None
        assert stat.S_IMODE(lease.path.stat().st_mode) == 0o2770
        assert lease.path.stat().st_gid == os.getgid()
        assert stat.S_IMODE((lease.path / ".git").stat().st_mode) == 0o2770
        clone = next(call for call in calls if call[:3] == ["git", "clone", "--local"])
        assert "--no-hardlinks" in clone
        source_after = repo.stat()
        assert (source_after.st_uid, source_after.st_gid, source_after.st_mode) == (
            source_before.st_uid,
            source_before.st_gid,
            source_before.st_mode,
        )
    finally:
        if lease.authorization is not None:
            lease.authorization.close()


def test_enabled_controller_only_checkout_preserves_legacy_behavior(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _repo_with_main(tmp_path)
    calls: list[list[str]] = []
    pytest.importorskip("mimir_cultivate")
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    monkeypatch.setattr(checkout_module, "_ENABLED_CHECKOUT_ROOT", tmp_path / "enabled")

    def runner(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        return subprocess.run(list(args), capture_output=True, text=True, check=False)

    lease = create_isolated_checkout(
        repo,
        issue_id=1410,
        attempt=2,
        runner=runner,
        worker_eligible=False,
    )

    assert lease.path == tmp_path / ".worklink" / repo.name / "1410-2"
    assert lease.worker_authorized is False
    assert lease.authorization is None
    clone = next(call for call in calls if call[:3] == ["git", "clone", "--local"])
    assert "--no-hardlinks" not in clone


def test_normalization_preflight_leaves_valid_entries_unchanged_on_special_file(
    tmp_path: Path,
) -> None:
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    valid = checkout / "valid"
    valid.write_text("unchanged", encoding="utf-8")
    valid.chmod(0o600)
    before = valid.stat()
    os.mkfifo(checkout / "fifo")
    checkout_fd = os.open(checkout, os.O_RDONLY | os.O_DIRECTORY)

    try:
        with pytest.raises(RuntimeError, match="special checkout entry refused"):
            checkout_module._normalize_checkout_fd(
                checkout_fd, owner_uid=os.getuid(), group_gid=os.getgid()
            )
    finally:
        os.close(checkout_fd)

    after = valid.stat()
    assert (after.st_dev, after.st_ino, after.st_mode, after.st_nlink) == (
        before.st_dev,
        before.st_ino,
        before.st_mode,
        before.st_nlink,
    )
    assert valid.read_text(encoding="utf-8") == "unchanged"


def test_authorized_cleanup_git_sink_inventory_is_closed() -> None:
    source = inspect.getsource(cleanup_checkout)
    authorized = source.split("if lease.worker_authorized:", 1)[1].split(
        "rmtree_missing_ok(lease.path.parent)", 1
    )[0]

    assert 'safe_git.run("update-ref"' in authorized
    assert "runner(" not in authorized
    assert "subprocess." not in authorized



def test_issued_checkout_open_is_root_relative_and_rejects_intermediate_symlink(
    tmp_path: Path,
) -> None:
    root = tmp_path / "root"
    issued = root / "repo-id" / "1410-1"
    issued.mkdir(parents=True)
    retained = checkout_module._open_issued_checkout(root, Path("repo-id/1410-1"))
    try:
        assert (os.fstat(retained).st_dev, os.fstat(retained).st_ino) == (
            issued.stat().st_dev,
            issued.stat().st_ino,
        )
    finally:
        os.close(retained)
    (root / "alias").symlink_to(root / "repo-id", target_is_directory=True)

    with pytest.raises((OSError, RuntimeError)):
        checkout_module._open_issued_checkout(root, Path("alias/1410-1"))

    source = inspect.getsource(checkout_module._open_issued_checkout)
    assert "libc.syscall" in source
    assert "0x02 | 0x04 | 0x08" in source


def test_linux_issued_checkout_fails_closed_without_openat2(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "root"
    (root / "repo-id" / "1410-1").mkdir(parents=True)

    class MissingOpenAt2:
        @staticmethod
        def syscall(*args: object) -> int:
            return -1

    monkeypatch.setattr(checkout_module.sys, "platform", "linux")
    monkeypatch.setattr(
        checkout_module.ctypes, "CDLL", lambda *args, **kwargs: MissingOpenAt2()
    )
    monkeypatch.setattr(checkout_module.ctypes, "get_errno", lambda: errno.ENOSYS)

    with pytest.raises(RuntimeError, match="unavailable or unsafe"):
        checkout_module._open_issued_checkout(root, Path("repo-id/1410-1"))


@pytest.mark.parametrize("relative_path", [Path("../outside"), Path("/outside")])
def test_non_linux_issued_checkout_rejects_paths_outside_root(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    relative_path: Path,
) -> None:
    root = tmp_path / "root"
    root.mkdir()
    monkeypatch.setattr(checkout_module.sys, "platform", "darwin")

    with pytest.raises(ValueError, match="beneath its trusted root"):
        checkout_module._open_issued_checkout(root, relative_path)


def test_factory_checkout_is_private_inner_clone(tmp_path, monkeypatch):
    repo = _repo_with_main(tmp_path)
    monkeypatch.setattr(checkout_module, "get_identities", lambda: SimpleNamespace(
        mimir_uid=os.getuid(), worklink_gid=os.getgid(), worklink_uid=os.getuid() + 1,
    ))
    calls = []

    def runner(args):
        calls.append(list(args))
        return subprocess.run(args, capture_output=True, text=True)

    lease = create_isolated_checkout(
        repo, issue_id=1618, attempt=1, runner=runner, factory_worker=True,
    )
    assert lease.path == tmp_path / ".worklink" / repo.name / "1618-1" / "checkout"
    assert lease.path.parent.stat().st_uid == os.getuid()
    assert stat.S_IMODE(lease.path.parent.stat().st_mode) == 0o2700
    assert lease.path.stat().st_uid == os.getuid()
    assert stat.S_IMODE(lease.path.stat().st_mode) == 0o2770
    # opencode's XDG_DATA_HOME lives beside the checkout, not inside it: a data
    # dir within the snapshotted tree makes each `git add --all` index the
    # previous snapshot's objects (chainlink #1610 attempt 6). The controller
    # must pre-create it group-writable, because the attempt boundary is
    # tightened to 0o2750 when the executor transfers the checkout, leaving the
    # worker group r-x and unable to create it.
    runtime = lease.path.parent / ".factory-runtime"
    assert runtime.is_dir(), "controller must pre-create the opencode data dir"
    assert runtime.stat().st_gid == os.getgid()
    assert stat.S_IMODE(runtime.stat().st_mode) == 0o2770, (
        "worker group needs write here or opencode cannot create its data dir"
    )
    assert runtime.parent == lease.path.parent and runtime != lease.path
    assert "--no-hardlinks" in next(call for call in calls if call[:3] == ["git", "clone", "--local"])
    for source in (repo / ".git/objects").rglob("*"):
        if source.is_file():
            target = lease.path / source.relative_to(repo)
            assert source.stat().st_ino != target.stat().st_ino
    assert cleanup_checkout(lease, outcome="failed") is False
    assert lease.path.exists()
    assert cleanup_checkout(lease, outcome="completed") is True
    assert not lease.path.parent.exists()


def test_prune_does_not_report_worker_permission_failure(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    repo.mkdir()
    attempt = tmp_path / ".worklink" / repo.name / "1618-1"
    (attempt / "checkout").mkdir(parents=True)
    os.utime(attempt, (0, 0))
    calls = []

    def denied(path, **kwargs):
        assert path == attempt
        assert not kwargs.get("ignore_errors", False)
        raise PermissionError("worker revoked group access")

    monkeypatch.setattr(checkout_module.shutil, "rmtree", denied)
    assert prune_attempt_checkouts(
        repo, older_than=timedelta(seconds=1), now=datetime.now(UTC),
        runner=lambda args: calls.append(args),
    ) == []
    assert attempt.exists()
    assert calls == []


def test_prune_rejects_symlink_before_policy_callbacks(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    root = tmp_path / ".worklink" / repo.name
    root.mkdir(parents=True)
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "retained").write_text("keep")
    os.utime(outside, (0, 0))
    (root / "1618-1").symlink_to(outside, target_is_directory=True)
    callbacks = []
    assert prune_attempt_checkouts(
        repo, older_than=timedelta(seconds=1), now=datetime.now(UTC),
        is_active=lambda path: callbacks.append(path) or False,
        can_prune=lambda path: callbacks.append(path) or True,
        runner=lambda args: completed(args),
    ) == []
    assert callbacks == []
    assert (outside / "retained").read_text() == "keep"


@pytest.mark.parametrize("mismatch", ["attempt", "checkout"])
def test_factory_cleanup_boundary_requires_exact_lease_shape(tmp_path, mismatch):
    parent = tmp_path / ("other-attempt" if mismatch == "attempt" else "1618-1")
    path = parent / ("other-checkout" if mismatch == "checkout" else "checkout")
    path.mkdir(parents=True)
    canary = parent / "must-retain"
    canary.write_text("keep")
    lease = CheckoutLease(
        issue_id=1618, attempt=1, repo=tmp_path, path=path,
        branch="main", base_ref="main", isolated_checkout=True,
    )
    assert cleanup_checkout(lease, outcome="completed") is True
    assert not path.exists()
    assert canary.read_text() == "keep"


def _clean_git_env() -> dict[str, str]:
    """An environment with no ambient identity, like the worklink uid's."""
    env = {
        key: value for key, value in os.environ.items()
        if not key.startswith("GIT_") and key not in {"HOME", "XDG_CONFIG_HOME"}
    }
    env["HOME"] = "/nonexistent"
    env["GIT_CONFIG_NOSYSTEM"] = "1"
    return env


@pytest.mark.parametrize("injection", ["count", "parameters", "legacy-parameters", "both"])
def test_subscription_verification_isolates_only_inherited_git_identity(tmp_path: Path, injection: str) -> None:
    script = Path(__file__).resolve().parents[1] / "scripts/verify_claude_subscription.sh"
    repo = tmp_path / "operator's repo"
    repo.mkdir()
    env = _clean_git_env()
    url_key = ("credential.https://example.test/repo.helper" if injection == "legacy-parameters"
               else "credential.https://example.test/repo?scope=fixture.helper")
    entries = [
        ("user.name", "Controller Name"),
        ("credential.helper", "!fixture-helper --scope=test"),
        ("safe.directory", str(repo)),
        ("USER.email", "controller@example.test"),
        ("credential.helper", ""),
        (url_key, "!fixture-url-helper --label=operator's"),
        ("fixture.enabled", "true"),
    ]
    if injection in {"count", "both"}:
        env["GIT_CONFIG_COUNT"] = str(len(entries))
        for index, (key, value) in enumerate(entries):
            env[f"GIT_CONFIG_KEY_{index}"] = key
            env[f"GIT_CONFIG_VALUE_{index}"] = value
    if injection != "count":
        def quoted(value: str) -> str:
            return "'" + value.replace("'", "'\\''") + "'"
        env["GIT_CONFIG_PARAMETERS"] = " ".join(
            quoted(key + "=" + value) if injection == "legacy-parameters"
            else quoted(key) + "=" + quoted(value)
            for key, value in entries[:-1]
        ) + " 'fixture.enabled'"
    child = r'''
import json
import subprocess
import sys

repo = sys.argv[1]
copies = int(sys.argv[2])
def git(*args):
    return subprocess.run(["git", "-C", repo, *args], capture_output=True, text=True)

git("init", "-q")
checks = {
    "inherited_identity_removed": all(git("config", "--get", key).returncode == 1
                                      for key in ("user.name", "user.email")),
    "credential_helpers_preserved": git("config", "--get-all", "credential.helper").stdout
                                    == "!fixture-helper --scope=test\n\n" * copies,
    "safe_directory_preserved": git("config", "--get-all", "safe.directory").stdout == (repo + "\n") * copies,
    "boolean_config_preserved": git("config", "--bool", "--get", "fixture.enabled").stdout == "true\n",
    "url_helper_preserved": git("config", "--get", sys.argv[3]).stdout
                            == "!fixture-url-helper --label=operator's\n",
}
git("config", "user.name", "Fixture Name")
git("config", "user.email", "fixture@example.test")
checks["fixture_identity_observed"] = (
    git("config", "--get", "user.name").stdout == "Fixture Name\n"
    and git("config", "--get", "user.email").stdout == "fixture@example.test\n"
)
checks["fixture_can_commit"] = git("commit", "-q", "--allow-empty", "-m", "fixture").returncode == 0
print(json.dumps(checks))
'''
    observed = subprocess.run(
        ["sh", str(script), "--test-env", sys.executable, "-c", child, str(repo),
         "2" if injection == "both" else "1", url_key],
        env=env, capture_output=True, text=True, check=True,
    )
    checks = json.loads(observed.stdout)
    assert checks["inherited_identity_removed"]
    assert checks["credential_helpers_preserved"]
    assert checks["safe_directory_preserved"]
    assert checks["boolean_config_preserved"]
    assert checks["url_helper_preserved"]
    assert checks["fixture_identity_observed"]
    assert checks["fixture_can_commit"]


def test_subscription_verification_filters_identity_before_every_pytest(tmp_path: Path) -> None:
    script = Path(__file__).resolve().parents[1] / "scripts/verify_claude_subscription.sh"
    package = tmp_path / "package"
    package.mkdir()
    (package / "package.json").write_text("{}")
    repo = tmp_path / "repo"
    env = _clean_git_env()
    subprocess.run(["git", "init", "-q", str(repo)], env=env, check=True)
    report = tmp_path / "report.jsonl"
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    uv = bin_dir / "uv"
    uv.write_text(f"#!{sys.executable}\n" + r'''
import json
import os
import subprocess
import sys

if "pytest" in sys.argv:
    def config(key):
        return subprocess.run(["git", "-C", os.environ["TEST_GIT_REPO"], "config", "--get", key],
                              capture_output=True, text=True)
    checks = {
        "identity_removed": all(config(key).returncode == 1 for key in ("user.name", "user.email")),
        "helper_preserved": config("credential.helper").stdout == "!fixture-helper\n",
        "safe_directory_preserved": config("safe.directory").stdout == os.environ["TEST_GIT_REPO"] + "\n",
        "full_suite": "tests" in sys.argv,
        "cultivate": os.environ.get("MIMIR_PLUGINS") == "cultivate",
        "acl": os.environ.get("MIMIR_ACCESS_CONTROL_ENFORCED") == "1",
    }
    with open(os.environ["TEST_VERIFICATION_REPORT"], "a") as output:
        output.write(json.dumps(checks) + "\n")
''')
    uv.chmod(0o755)
    entries = [("user.name", "Controller Name"), ("credential.helper", "!fixture-helper"),
               ("user.email", "controller@example.test"), ("safe.directory", str(repo))]
    env.update({
        "PATH": str(bin_dir) + os.pathsep + env["PATH"],
        "GIT_CONFIG_COUNT": str(len(entries)),
        "TEST_GIT_REPO": str(repo),
        "TEST_VERIFICATION_REPORT": str(report),
        # The fixture uv does not run heavy work or acquire a host lease.
        "MIMIR_HEAVY_LOCK_FILE": "",
    })
    for index, (key, value) in enumerate(entries):
        env[f"GIT_CONFIG_KEY_{index}"] = key
        env[f"GIT_CONFIG_VALUE_{index}"] = value
    subprocess.run(["sh", str(script), "leaf", str(package)], env=env,
                   capture_output=True, text=True, check=True)
    checks = [json.loads(line) for line in report.read_text().splitlines()]
    assert len(checks) == 22
    assert all(item["identity_removed"] for item in checks)
    assert all(item["helper_preserved"] and item["safe_directory_preserved"] for item in checks)
    assert [(item["cultivate"], item["acl"]) for item in checks if item["full_suite"]] == [
        (False, False), (False, True), (True, False), (True, True),
    ]


def test_isolated_checkout_can_commit_without_an_ambient_identity(tmp_path: Path) -> None:
    """``git clone`` never copies ``user.*`` and the worklink uid has no HOME.

    Without a local identity the backend CLI invents one -- opencode commits as
    ``OpenCode <opencode@localhost>`` and GitHub credits an unrelated account.
    """
    repo = _repo_with_main(tmp_path)
    events: list[tuple[str, dict]] = []

    lease = create_isolated_checkout(
        repo, issue_id=9101, attempt=1,
        event_logger=lambda name, **payload: events.append((name, payload)),
    )

    assert _git(lease.path, "config", "--get", "user.name") == "t"
    assert _git(lease.path, "config", "--get", "user.email") == "t@e.com"

    (lease.path / "built.txt").write_text("work\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(lease.path), "add", "built.txt"], check=True)
    commit = subprocess.run(
        ["git", "-C", str(lease.path), "commit", "-q", "-m", "build"],
        env=_clean_git_env(), capture_output=True, text=True,
    )
    assert commit.returncode == 0, commit.stderr
    author = subprocess.run(
        ["git", "-C", str(lease.path), "log", "-1", "--format=%an <%ae>"],
        env=_clean_git_env(), capture_output=True, text=True, check=True,
    )
    assert author.stdout.strip() == "t <t@e.com>"

    [identity] = [payload for name, payload in events if name.endswith("identity_configured")]
    assert identity["user_name"] == "t"
    assert identity["user_email"] == "t@e.com"
    assert identity["inherited"] is True


def test_isolated_checkout_falls_back_when_the_parent_lends_no_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GH_USER_NAME", "trellisbot-squashmerge")
    monkeypatch.setenv("GH_USER_EMAIL", "trellisbot@example.com")
    repo = _repo_with_main(tmp_path)
    _git(repo, "config", "--unset", "user.name")
    _git(repo, "config", "--unset", "user.email")
    events: list[tuple[str, dict]] = []

    # Unsetting the repo's own config is not enough: the developer running this
    # has a global identity that ``git config --get`` would still resolve. Run
    # every git call the way the worklink uid does, with no ambient identity.
    def runner(args):
        return subprocess.run(
            list(args), capture_output=True, text=True, env=_clean_git_env(),
        )

    lease = create_isolated_checkout(
        repo, issue_id=9102, attempt=1, runner=runner,
        event_logger=lambda name, **payload: events.append((name, payload)),
    )

    name, email = "trellisbot-squashmerge", "trellisbot@example.com"
    assert _git(lease.path, "config", "--get", "user.name") == name
    assert _git(lease.path, "config", "--get", "user.email") == email

    [identity] = [p for n, p in events if n.endswith("identity_configured")]
    assert (identity["user_name"], identity["user_email"]) == (name, email)
    assert identity["inherited"] is False


@pytest.mark.parametrize("lent", ["user.name", "user.email"])
def test_isolated_checkout_reports_a_partial_identity_as_not_inherited(
    tmp_path: Path, lent: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One field inherited and one fallen back is NOT ``inherited``.

    ``inherited`` is ``len(resolved) == 2``, so a parent that lends only half an
    identity reports False exactly like a parent that lends none. Pin that, and
    pin that the lent field is still the one used.
    """
    monkeypatch.setenv("GH_USER_NAME", "trellisbot-squashmerge")
    monkeypatch.setenv("GH_USER_EMAIL", "trellisbot@example.com")
    repo = _repo_with_main(tmp_path)
    dropped = "user.email" if lent == "user.name" else "user.name"
    _git(repo, "config", "--unset", dropped)
    events: list[tuple[str, dict]] = []

    def runner(args):
        return subprocess.run(
            list(args), capture_output=True, text=True, env=_clean_git_env(),
        )

    lease = create_isolated_checkout(
        repo, issue_id=9103, attempt=1, runner=runner,
        event_logger=lambda name, **payload: events.append((name, payload)),
    )

    expected = {"user.name": "t", "user.email": "t@e.com"}[lent]
    fallback = {"user.name": "trellisbot-squashmerge", "user.email": "trellisbot@example.com"}[dropped]
    assert _git(lease.path, "config", "--get", lent) == expected
    assert _git(lease.path, "config", "--get", dropped) == fallback

    [identity] = [p for n, p in events if n.endswith("identity_configured")]
    assert identity["inherited"] is False


def test_isolated_checkout_refuses_unconfigured_identity(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo = _repo_with_main(tmp_path)
    _git(repo, "config", "--unset", "user.name")
    _git(repo, "config", "--unset", "user.email")
    monkeypatch.delenv("GH_USER_NAME", raising=False)
    monkeypatch.delenv("GH_USER_EMAIL", raising=False)
    events = []

    def runner(args):
        return subprocess.run(list(args), capture_output=True, text=True, env=_clean_git_env())

    with pytest.raises(ValueError, match="^build_identity_unconfigured$"):
        create_isolated_checkout(repo, issue_id=9105, attempt=1, runner=runner,
                                 event_logger=lambda name, **payload: events.append(name))
    assert "worklink_checkout_identity_configured" not in events
    assert not (tmp_path / ".worklink" / repo.name / "9105-1").exists()


def test_mimirbot_shaped_parent_identity_stays_inherited(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo = _repo_with_main(tmp_path)
    _git(repo, "config", "user.name", "mimir-carreira")
    _git(repo, "config", "user.email", "mimir@muninnai.ai")
    monkeypatch.setenv("GH_USER_NAME", "trellisbot-squashmerge")
    monkeypatch.setenv("GH_USER_EMAIL", "trellisbot@example.com")
    events = []
    lease = create_isolated_checkout(repo, issue_id=9106, attempt=1,
        event_logger=lambda name, **payload: events.append((name, payload)))
    assert _git(lease.path, "config", "--local", "--get", "user.name") == "mimir-carreira"
    assert _git(lease.path, "config", "--local", "--get", "user.email") == "mimir@muninnai.ai"
    [identity] = [p for n, p in events if n == "worklink_checkout_identity_configured"]
    assert identity["inherited"] is True


def test_isolated_checkout_is_removed_when_the_identity_write_fails(
    tmp_path: Path,
) -> None:
    """The fail-closed cleanup path: a failed config write must not leave a checkout.

    Without this the caller would receive a checkout whose committer identity the
    backend cannot read, which is the defect this helper exists to prevent.
    """
    repo = _repo_with_main(tmp_path)
    seen: list[Path] = []

    def runner(args):
        argv = list(args)
        if argv[3:5] == ["config", "user.email"]:
            seen.append(Path(argv[2]))
            return subprocess.CompletedProcess(argv, 1, stdout="", stderr="disk full\n")
        return subprocess.run(argv, capture_output=True, text=True)

    with pytest.raises(RuntimeError, match="disk full"):
        create_isolated_checkout(repo, issue_id=9104, attempt=1, runner=runner)

    assert seen, "the identity write was never attempted"
    assert not seen[0].exists(), "a half-made checkout survived a failed identity write"
