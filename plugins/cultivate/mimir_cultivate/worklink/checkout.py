"""Issue and PR checkout lifecycle for Worklink."""

from __future__ import annotations

from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
import ctypes
import errno
import fcntl
import hashlib
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import time
from typing import Any, Callable, Iterator, Sequence

from mimir._rmtree import rmtree_missing_ok
from mimir.plugins.discovery import enabled_plugins
from mimir.redaction import redact_text, redact_url_userinfo
from .identities import get_identities
from .safe_git import GIT_WITHOUT_AUTO_MAINTENANCE
from .worker_client import WORKLINK_CHECKOUT_ROOT, worklink_checkout_root

Runner = Callable[[Sequence[str]], subprocess.CompletedProcess[str]]
EventLogger = Callable[..., None]

_ENABLED_CHECKOUT_ROOT = Path("/var/lib/mimir-worklink/checkouts")
_REPO_TEST_CHECKOUT_ROOT = Path("/var/lib/mimir-worklink/repo-test-checkouts")
_OPENCODE_CHECKOUT_ROOT = Path("/var/lib/mimir-worklink/opencode-checkouts")
_AUTHORIZATION_FACTORY = object()
_DIRTY_PATH_SAMPLE_LIMIT = 20
_WRITABLE_PATH_SAMPLE_LIMIT = 5
_PR_RMTREE_ATTEMPTS = 3
_BASE_FETCH_ATTEMPTS = 3
_BASE_FETCH_NETWORK_BACKOFF = (10, 20, 30)
# Only known git/curl stderr diagnostics qualify, never an arbitrary exit code 128.
_BASE_FETCH_NETWORK_PATTERNS = tuple(re.compile(pattern, re.IGNORECASE) for pattern in (
    r"\bcould not resolve host\b",
    r"\bcouldn't connect to server\b",
    r"\b(?:connection|operation) timed out\b",
    r"\bconnection reset\b",
    r"\bfailed to connect\b",
    r"\bthe requested URL returned error: 5\d{2}\b",
    r"\bHTTP(?:/\d(?:\.\d)?)?\s+5\d{2}\b",
))
_BASE_FETCH_PERMANENT_PATTERN = re.compile(
    r"authentication failed|permission denied|access denied|repository not found|couldn't find remote ref|"
    r"fatal: bad object|cannot lock ref|"
    r"the requested URL returned error: 4\d{2}\b|"
    r"\bHTTP(?:/\d(?:\.\d)?)?\s+4\d{2}\b",
    re.IGNORECASE,
)
_BASE_FETCH_STALE_LOCK_SECONDS = 10 * 60
_EXACT_OID = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
_REPOSITORY_SLUG = re.compile(r"[a-z0-9_.-]+/[a-z0-9_.-]+")
_PR_REMEDIATION_NAMESPACE = re.compile(r"pr-remediation-[0-9a-f]{64}")
_PR_ATTEMPT_NAME = re.compile(r"([1-9][0-9]{0,18})-([1-9][0-9]{0,18})")
_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
PR_REMEDIATION_EVIDENCE_DIR = ".worklink-remediation-evidence"
BASE_PERMISSIONS_REMEDIATION = (
    '(cd "$WORKLINK_REPO" && { printf \'.\\0\'; git ls-files -z; '
    'git ls-tree -r -d -z --name-only HEAD; find .git -print0; } | '
    'xargs -0 -r sh -c \'for p do [ -L "$p" ] || chmod go-w "./$p" || { '
    'writable=$(find "./$p" -prune \\( -perm -020 -o -perm -002 \\) -print) && '
    '[ -z "$writable" ]; } || exit 1; done\' sh)'
)


def _cultivate_selected() -> bool:
    """Use the installed, process-selected provider rather than the retired coding flag."""
    return any(candidate.name == "cultivate" for candidate in enabled_plugins())


def _default_runner(args: Sequence[str], *, pass_fds: tuple[int, ...] = ()) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, capture_output=True, text=True, check=False, pass_fds=pass_fds)


def _assert_base_separate_from_controller(repo: Path) -> None:
    """Refuse a build base that overlaps an explicitly declared source checkout."""
    source_raw = os.environ.get("MIMIR_SOURCE_DIR", "").strip()
    if not source_raw:
        return
    base = repo.resolve()
    source = Path(source_raw).resolve()
    if base == source or base.is_relative_to(source) or source.is_relative_to(base):
        raise RuntimeError(
            "Worklink base repository overlaps the running controller source: "
            f"WORKLINK_REPO={base}, MIMIR_SOURCE_DIR={source}; provision a dedicated base clone"
        )


@dataclass(frozen=True)
class CheckoutLease:
    issue_id: int
    attempt: int
    repo: Path
    path: Path
    branch: str
    base_ref: str
    # ``base_ref`` is the operator-facing base name (PR target, worker fetch).
    # ``local_base`` is the locally-resolvable start point / diff floor it
    # resolved to (a local branch, ``origin/<base>``, a SHA, or the name as-is) —
    # see ``_resolve_local_base`` and ``create_isolated_checkout``.
    local_base: str = ""
    # Codex can resolve linked git worktrees back to the parent checkout because
    # their .git file points at ``<repo>/.git/worktrees/...``. Isolated checkouts
    # have their own .git directory and are removed with ``shutil.rmtree`` rather
    # than ``git worktree remove``.
    isolated_checkout: bool = False
    worker_authorized: bool = False
    authorization: Any | None = None


@dataclass(frozen=True)
class ExactPRCheckout(CheckoutLease):
    """A path-addressed checkout; issue_id/attempt are executor correlations."""

    repo_slug: str = ""
    tree_oid: str = ""
    device: int = 0
    inode: int = 0
    boundary: tuple[tuple[int, int], ...] = ()
    seal: str = ""
    remediation: bool = False

    def open(self) -> int:
        """Return an owned FD for the original worker-eligible directory."""
        with _pr_parent(self.path, expected=self.boundary) as (parent, _):
            return self._open_at(parent)

    def _open_at(self, parent: int) -> int:
        return _open_pr_allocation(parent, self.path.name, (self.device, self.inode))

    def verify(self, *, projection: PREvidenceProjection | None = None) -> None:
        """Compare with the clean, exact tree sealed before granting worker access.

        After worker execution, the controller must observe evidence with its
        own Git metadata; this is not an attestation of worker-writable state.
        """
        fd = self.open()
        try:
            if _seal_pr_tree(fd, skip=PR_REMEDIATION_EVIDENCE_DIR if projection else None) != self.seal:
                raise RuntimeError("exact PR checkout files or Git metadata changed")
            if projection is not None:
                with projection.open_at(self, fd) as projected:
                    if _seal_pr_tree(projected) != projection.seal:
                        raise RuntimeError("PR evidence projection changed")
        finally:
            os.close(fd)

    def retire(self) -> None:
        """Remove only the original allocation, never a branch in its source."""
        with _pr_parent(self.path, expected=self.boundary) as (parent, _):
            fd = self._open_at(parent)
            try:
                _pr_rmtree(parent, self.path.name)
            except PermissionError:
                if not self.remediation:
                    raise
                # The controller cannot unlink inside worker-private directories.
                # Keep the original parent and checkout pinned for the executor.
                from .worker_client import WorkerClient

                WorkerClient.for_path_checkout(
                    self.path, issue_id=self.issue_id, attempt=self.attempt, run_uid=get_identities().worklink_uid,
                ).delete_attempt(exact_pr_fds=(parent, fd))
            finally:
                os.close(fd)

    def retired(self) -> bool:
        """Whether nothing is left at this path, observed under its original parent."""
        with _pr_parent(self.path, expected=self.boundary) as (parent, _):
            try:
                os.stat(self.path.name, dir_fd=parent, follow_symlinks=False)
            except FileNotFoundError:
                return True
            return False

    def remove_evidence(self, projection: PREvidenceProjection | None) -> None:
        if not self.remediation:
            raise ValueError("evidence cleanup requires a PR remediation checkout")
        with _pr_parent(self.path, expected=self.boundary) as (parent, _):
            fd = self._open_at(parent)
            try:
                try:
                    os.stat(PR_REMEDIATION_EVIDENCE_DIR, dir_fd=fd, follow_symlinks=False)
                except FileNotFoundError:
                    return
                if projection is None:
                    raise RuntimeError("refusing to remove unissued PR evidence")
                with projection.open_at(self, fd) as projected:
                    _retire_pr_projection(parent, fd, projected)
            finally:
                os.close(fd)


@dataclass(frozen=True)
class PREvidenceProjection:
    checkout: ExactPRCheckout
    device: int
    inode: int
    seal: str

    @contextmanager
    def open_at(self, checkout: ExactPRCheckout, parent: int) -> Iterator[int]:
        if self.checkout != checkout:
            raise ValueError("PR evidence belongs to another allocation")
        fd = os.open(PR_REMEDIATION_EVIDENCE_DIR, _DIRECTORY_FLAGS, dir_fd=parent)
        try:
            observed = os.fstat(fd)
            if (observed.st_dev, observed.st_ino) != (self.device, self.inode):
                raise RuntimeError("PR evidence projection identity changed")
            yield fd
        finally:
            os.close(fd)


def _pr_root() -> Path:
    raw = os.environ.get("WORKLINK_CHECKOUT_ROOT", str(WORKLINK_CHECKOUT_ROOT))
    root = Path(raw)
    if root.anchor != "/" or str(root) != raw or ".." in root.parts or root == Path("/"):
        raise ValueError("exact PR checkout root must be a canonical absolute path")
    return root


def _pr_worker_access(value: os.stat_result) -> int:
    identities = get_identities()
    # The native worker clears supplemental groups, retaining only worklink.
    if value.st_uid == identities.worklink_uid:
        return (value.st_mode >> 6) & 0o7
    if value.st_gid == identities.worklink_gid:
        return (value.st_mode >> 3) & 0o7
    return value.st_mode & 0o7


def _assert_pr_worker_access(fd: int, *, required: int) -> None:
    # Do not misinterpret group mode bits as effective access on an ACL entry.
    try:
        os.getxattr(f"/proc/self/fd/{fd}", "system.posix_acl_access")
    except OSError as exc:
        if exc.errno not in {errno.ENODATA, errno.ENOTSUP}:
            raise
    else:
        raise RuntimeError("exact PR checkout boundary does not support extended access ACLs")
    value = os.fstat(fd)
    if _pr_worker_access(value) & required != required:
        raise RuntimeError("exact PR checkout boundary is not traversable by worklink")


@contextmanager
def _pr_parent(
    path: Path, *, create: bool = False, expected: tuple[tuple[int, int], ...] | None = None,
) -> Iterator[tuple[int, tuple[tuple[int, int], ...]]]:
    if len(path.relative_to(_pr_root()).parts) != 2:
        raise ValueError("exact PR checkout requires two components under the configured root")
    with _pr_directory(path.parent, create=create, expected=expected) as directory:
        yield directory


@contextmanager
def _pr_directory(
    path: Path, *, create: bool = False, expected: tuple[tuple[int, int], ...] | None = None,
) -> Iterator[tuple[int, tuple[tuple[int, int], ...]]]:
    root = _pr_root()
    if len(path.relative_to(root).parts) > 1 or ".." in path.parts:
        raise ValueError("exact PR directory must be the configured root or an immediate namespace")
    if expected is not None and len(expected) != len(path.parts):
        raise RuntimeError("exact PR checkout ancestor identity changed")
    identities = get_identities()
    owners = {0, os.geteuid(), identities.mimir_uid} - {identities.worklink_uid}
    fd = os.open("/", os.O_PATH | os.O_DIRECTORY | os.O_CLOEXEC)
    chain: list[tuple[int, int]] = []
    try:
        directory = Path("/")
        for component in (*path.parts[1:], None):
            info = os.fstat(fd)
            identity = (info.st_dev, info.st_ino)
            # Keep the full saved chain, but pin identities starting at the
            # checkout root: a container recreate can replace its ancestors.
            within_root = directory.is_relative_to(root)
            if expected is not None and within_root and expected[len(chain)] != identity:
                raise RuntimeError("exact PR checkout ancestor identity changed")
            chain.append(identity)
            _assert_pr_worker_access(fd, required=0o1)
            # A sticky ancestor cannot replace a child owned by the controller.
            # The configured root and its namespace are never writable by others.
            sticky = not within_root and info.st_mode & stat.S_ISVTX
            if info.st_uid not in owners or (info.st_mode & 0o022 and not sticky):
                raise RuntimeError("exact PR checkout has an unsafe or replaceable ancestor")
            if component is None:
                break
            try:
                child = os.open(component, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=fd)
            except FileNotFoundError:
                # Provision only the dedicated root and namespace, never
                # intervening deployment directories or aliases.
                if not create or not (directory / component).is_relative_to(root):
                    raise
                try:
                    os.mkdir(component, mode=0o700, dir_fd=fd)
                except FileExistsError:
                    # Another controller provisioned it; apply the same checks
                    # and never change its mode.
                    child = os.open(component, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=fd)
                else:
                    child = os.open(component, _DIRECTORY_FLAGS, dir_fd=fd)
                    os.fchmod(child, 0o711)
            os.close(fd)
            fd = child
            directory /= component
        yield fd, tuple(chain)
    finally:
        os.close(fd)


def _open_pr_allocation(parent: int, name: str, expected: tuple[int, int]) -> int:
    identities = get_identities()
    fd = os.open(name, _DIRECTORY_FLAGS, dir_fd=parent)
    try:
        observed = os.fstat(fd)
        if (
            (observed.st_dev, observed.st_ino) != expected
            or (observed.st_uid, observed.st_gid) != (identities.mimir_uid, identities.worklink_gid)
            or stat.S_IMODE(observed.st_mode) != 0o2770
        ):
            raise RuntimeError("exact PR checkout identity, ownership or mode changed")
        _assert_pr_worker_access(fd, required=0o7)
    except BaseException:
        os.close(fd)
        raise
    return fd


def _pr_rmtree(parent: int, name: str) -> None:
    if not shutil.rmtree.avoids_symlink_attacks:
        raise RuntimeError("exact PR cleanup requires no-follow directory removal")

    def onerror(
        _operation: Callable[..., object],
        path: str,
        exc_info: tuple[type[BaseException], BaseException, object],
    ) -> None:
        # Python 3.11/3.12 report disappearing descendants through onerror.
        # A missing allocation itself still fails retirement.
        error = exc_info[1]
        if path == name or not isinstance(error, FileNotFoundError):
            raise error

    for attempt in range(_PR_RMTREE_ATTEMPTS):
        try:
            shutil.rmtree(name, dir_fd=parent, onerror=onerror)
            return
        except OSError as exc:
            # An entry created after enumeration can leave a directory nonempty.
            # Scan again under the same pinned parent, with a bounded budget.
            if exc.errno != errno.ENOTEMPTY or attempt == _PR_RMTREE_ATTEMPTS - 1:
                raise


def disk_usage_bytes(directory_fd: int) -> int:
    """Estimate allocated space under a pinned directory without following links."""
    total = 0
    for _, directories, files, fd in os.fwalk(".", dir_fd=directory_fd, follow_symlinks=False):
        total += os.fstat(fd).st_blocks * 512
        for name in (*directories, *files):
            try:
                info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            except OSError:
                continue
            if not stat.S_ISDIR(info.st_mode) and info.st_nlink == 1:
                total += info.st_blocks * 512
    return total


def _retire_pr_projection(boundary: int, checkout: int, projection: int) -> None:
    # The workspace parent is group-writable. Move the entry into a private
    # directory and recheck what moved before performing recursive removal.
    # A concurrent replacement is retained, never recursively removed.
    name = f".evidence-retire-{os.urandom(16).hex()}"
    os.mkdir(name, mode=0o700, dir_fd=boundary)
    directory = os.open(name, _DIRECTORY_FLAGS, dir_fd=boundary)
    moved = False
    try:
        os.rename(PR_REMEDIATION_EVIDENCE_DIR, "projection", src_dir_fd=checkout, dst_dir_fd=directory)
        moved = True
        expected = os.fstat(projection)
        observed = os.stat("projection", dir_fd=directory, follow_symlinks=False)
        if (observed.st_dev, observed.st_ino) != (expected.st_dev, expected.st_ino):
            raise RuntimeError("PR evidence projection changed during cleanup; retained for inspection")
        _pr_rmtree(directory, "projection")
        moved = False
    finally:
        os.close(directory)
        if not moved:
            os.rmdir(name, dir_fd=boundary)


def _seal_pr_tree(fd: int, *, skip: str | None = None) -> str:
    """Hash names, modes, contents and non-followed symlink targets using directory FDs."""
    seal = hashlib.sha256()

    def feed(value: bytes) -> None:
        seal.update(len(value).to_bytes(8, "big"))
        seal.update(value)

    def walk(parent: int, prefix: bytes) -> None:
        for name in sorted(os.listdir(parent)):
            if not prefix and name == skip:
                continue
            info = os.stat(name, dir_fd=parent, follow_symlinks=False)
            relative = prefix + os.fsencode(name)
            feed(relative)
            feed(str(info.st_mode).encode("ascii"))
            if stat.S_ISLNK(info.st_mode):
                feed(os.fsencode(os.readlink(name, dir_fd=parent)))
            elif stat.S_ISDIR(info.st_mode) or stat.S_ISREG(info.st_mode):
                flags = _DIRECTORY_FLAGS if stat.S_ISDIR(info.st_mode) else (
                    os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
                )
                child = os.open(name, flags, dir_fd=parent)
                try:
                    if os.fstat(child) != info:
                        raise RuntimeError("exact PR checkout changed while validating")
                    if stat.S_ISDIR(info.st_mode):
                        walk(child, relative + b"/")
                    else:
                        with os.fdopen(os.dup(child), "rb") as stream:
                            feed(hashlib.file_digest(stream, "sha256").digest())
                finally:
                    os.close(child)
            else:
                raise RuntimeError("exact PR checkout contains a special file")
            after = os.stat(name, dir_fd=parent, follow_symlinks=False)
            if (info.st_dev, info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns, info.st_ctime_ns) != (
                after.st_dev, after.st_ino, after.st_mode, after.st_size, after.st_mtime_ns, after.st_ctime_ns,
            ):
                raise RuntimeError("exact PR checkout changed while validating")

    # Reopen the pinned directory for a fresh enumeration, including on overlay
    # filesystems that cache a directory view on its open file description.
    scan = os.open(".", _DIRECTORY_FLAGS, dir_fd=fd)
    try:
        walk(scan, b"")
    finally:
        os.close(scan)
    return seal.hexdigest()


def canonical_pr_repository(repo_slug: str) -> str:
    if not isinstance(repo_slug, str) or len(repo_slug) > 255 or not repo_slug.isascii():
        raise ValueError("invalid PR repository slug")
    slug = repo_slug.lower()
    if not _REPOSITORY_SLUG.fullmatch(slug) or any(part in {".", ".."} for part in slug.split("/")):
        raise ValueError("invalid PR repository slug")
    return slug


def _pr_namespace(namespace: str, slug: str, owner_id: str | None) -> str:
    scope = slug if owner_id is None else f"{slug}\0{owner_id}"
    return f"{namespace}-{hashlib.sha256(scope.encode()).hexdigest()}"


def pr_remediation_namespace(slug: str, owner_id: str | None) -> str:
    return _pr_namespace("pr-remediation", slug, owner_id)


def checkout_session_key(path: Path | str, issue: int, attempt: int) -> str:
    return hashlib.sha256(f"{path}:{issue}:{attempt}".encode()).hexdigest()


def _run_exact_git(
    path: Path, *args: str, fd: int | None = None, mirror_lock_fd: int | None = None,
) -> subprocess.CompletedProcess[str]:
    # Do not inherit a checkout override, object alternates, hooks, or remote
    # configuration when materializing a controller-verified object.
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull,
               GIT_NO_REPLACE_OBJECTS="1", GIT_TERMINAL_PROMPT="0", GIT_OPTIONAL_LOCKS="0",
               GIT_ALLOW_PROTOCOL="file")
    directory = str(path) if fd is None else f"/proc/self/fd/{fd}"
    return subprocess.run(
        [*GIT_WITHOUT_AUTO_MAINTENANCE, "--no-pager", "-C", directory, "-c", "core.hooksPath=/dev/null",
         "-c", "core.fsmonitor=false", *args],
        env=env, capture_output=True, text=True, errors="surrogateescape", check=False,
        pass_fds=tuple(value for value in (fd, mirror_lock_fd) if value is not None),
    )


def _exact_git(path: Path, *args: str, fd: int | None = None, mirror_lock_fd: int | None = None) -> str:
    result = _run_exact_git(path, *args, fd=fd, mirror_lock_fd=mirror_lock_fd)
    if result.returncode != 0:
        detail = redact_text(result.stderr.strip())[:1024]
        raise RuntimeError(f"exact PR checkout: git {args[0]} failed: {detail}")
    return result.stdout


def _verify_exact_pr_tree(path: Path, branch: str, oid: str, tree: str, fd: int) -> None:
    observed = _exact_git(path, "rev-parse", "--verify", "HEAD^{commit}", fd=fd).strip()
    if observed != oid:
        raise RuntimeError("exact PR checkout HEAD does not match the expected commit")
    if _exact_git(path, "rev-parse", "--verify", "HEAD^{tree}", fd=fd).strip() != tree:
        raise RuntimeError("exact PR checkout tree does not match the expected tree")
    if _exact_git(path, "symbolic-ref", "HEAD", fd=fd).strip() != f"refs/heads/{branch}":
        raise RuntimeError("exact PR checkout branch changed")
    if _exact_git(path, "status", "--porcelain=v1", "-z", "--untracked-files=all", "--ignore-submodules=none", fd=fd):
        raise RuntimeError("exact PR checkout is not clean")


def create_pr_gate_checkout(
    source: Path, *, repo_slug: str, pr_number: int, gate_sequence: int,
    candidate_oid: str, candidate_tree: str, owner_id: str | None = None, mirror_lock_fd: int | None = None,
) -> ExactPRCheckout:
    """Materialize a finalized local candidate, without needing a remote ref.

    The caller owns the protected sequence, candidate verification and checkout
    retirement. ``source`` is a controller-owned local Git repository (bare is OK).
    Worklink orders pass ``owner_id`` because each owner has its own sequence.
    For a shared PR mirror, the caller holds ``mirror_lock_fd`` during allocation.
    """
    if not isinstance(candidate_tree, str) or not _EXACT_OID.fullmatch(candidate_tree):
        raise ValueError("expected a full candidate tree ID")
    return _create_exact_pr_checkout(
        source, repo_slug=repo_slug, pr_number=pr_number, sequence=gate_sequence,
        oid=candidate_oid, expected_tree=candidate_tree, branch="worklink/pr-gate",
        namespace="pr-gate", owner_id=owner_id, mirror_lock_fd=mirror_lock_fd,
    )


def create_pr_remediation_checkout(
    source: Path, *, repo_slug: str, pr_number: int, launch_sequence: int,
    reviewed_head: str, head_ref: str, identity_repo: Path | None = None,
    extra_oids: tuple[str, ...] = (), owner_id: str | None = None, mirror_lock_fd: int | None = None,
) -> ExactPRCheckout:
    """Make a fresh builder checkout from the controller's verified reviewed object.

    ``extra_oids`` are additional verified commits (a moved PR head or the
    order's verified base to merge) made reachable in the self-contained
    checkout; HEAD stays at the reviewed head. ``owner_id`` scopes the checkout
    to the order when its launch sequence can be reused by another order.
    For a shared PR mirror, the caller holds ``mirror_lock_fd`` during allocation.
    """
    if not isinstance(head_ref, str) or not head_ref.startswith("refs/heads/"):
        raise ValueError("expected a full PR head ref")
    return _create_exact_pr_checkout(
        source, repo_slug=repo_slug, pr_number=pr_number, sequence=launch_sequence,
        oid=reviewed_head, expected_tree=None, branch=head_ref.removeprefix("refs/heads/"),
        namespace="pr-remediation", identity_repo=identity_repo or source, extra_oids=extra_oids,
        owner_id=owner_id, mirror_lock_fd=mirror_lock_fd,
    )


def _create_exact_pr_checkout(
    source: Path, *, repo_slug: str, pr_number: int, sequence: int, oid: str,
    expected_tree: str | None, branch: str, namespace: str, identity_repo: Path | None = None,
    extra_oids: tuple[str, ...] = (), owner_id: str | None = None, mirror_lock_fd: int | None = None,
) -> ExactPRCheckout:
    if any(type(value) is not int or not 0 < value < 2**63 for value in (pr_number, sequence)):
        raise ValueError("PR and checkout sequence must be positive integers")
    if not isinstance(oid, str) or not _EXACT_OID.fullmatch(oid) or not all(
        isinstance(extra, str) and _EXACT_OID.fullmatch(extra) and len(extra) == len(oid) for extra in extra_oids
    ):
        raise ValueError("expected full Git object IDs")
    source = source.resolve(strict=True)
    _assert_base_separate_from_controller(source)
    if not branch or branch.startswith("-"):
        raise ValueError("invalid PR checkout branch")
    _exact_git(source, "check-ref-format", f"refs/heads/{branch}", mirror_lock_fd=mirror_lock_fd)
    slug = canonical_pr_repository(repo_slug)
    # Include the owner without changing the executor's namespace or PR-sequence shape.
    root = _pr_root()
    path = root / _pr_namespace(namespace, slug, owner_id) / f"{pr_number}-{sequence}"
    if path.is_relative_to(source):
        raise ValueError("exact PR checkout cannot be inside its source repository")
    identities = get_identities()
    with _pr_parent(path, create=True) as (parent_fd, boundary):
        os.mkdir(path.name, mode=0o700, dir_fd=parent_fd)
        try:
            fd = os.open(path.name, _DIRECTORY_FLAGS, dir_fd=parent_fd)
            try:
                # Local upload-pack transfers the exact reachable object graph
                # even from a private object store with alternates. A local
                # hardlink clone could retain those dependencies or copy config.
                git_dir = Path(f"/proc/self/fd/{fd}") / ".git"
                _exact_git(path, "init", "--quiet", "--template=",
                           f"--object-format={'sha1' if len(oid) == 40 else 'sha256'}", fd=fd)
                _exact_git(path, "fetch", "--no-tags", "--no-write-fetch-head", "--no-recurse-submodules",
                           "--", str(source), oid, *extra_oids, fd=fd, mirror_lock_fd=mirror_lock_fd)
                _exact_git(path, "checkout", "--quiet", "--no-track", "-b", branch, oid, fd=fd)
                tree = _exact_git(path, "rev-parse", "--verify", "HEAD^{tree}", fd=fd).strip()
                _verify_exact_pr_tree(path, branch, oid, expected_tree if expected_tree is not None else tree, fd)
                if (_exact_git(path, "rev-parse", "--show-toplevel", fd=fd).rstrip("\n") != str(path)
                        or _exact_git(path, "rev-parse", "--absolute-git-dir", fd=fd).rstrip("\n") != str(path / ".git")
                        or (git_dir / "objects/info/alternates").exists()):
                    raise RuntimeError("exact PR checkout is not self-contained")
                if identity_repo is not None:
                    if _exact_git(path, "ls-files", "-z", "--", PR_REMEDIATION_EVIDENCE_DIR, fd=fd):
                        raise RuntimeError("tracked path collides with reserved PR remediation evidence")
                    # Avoid incidental staging by ordinary Git (e.g. git add .).
                    # Publication still must reject any force-added evidence.
                    info = git_dir / "info"
                    info.mkdir(exist_ok=True)
                    (info / "exclude").write_text(f"/{PR_REMEDIATION_EVIDENCE_DIR}\n", encoding="utf-8")
                    # Git never re-includes a descendant of an excluded
                    # directory. Check that the reviewed ignore rules did not
                    # override the directory exclusion before opening to workers.
                    if _run_exact_git(path, "check-ignore", "--quiet", "--",
                                      PR_REMEDIATION_EVIDENCE_DIR + "/", fd=fd).returncode:
                        raise RuntimeError("reviewed ignore rules do not exclude the reserved PR evidence directory")
                    _configure_build_identity(
                        identity_repo, path,
                        runner=lambda argv: _default_runner(
                            [*GIT_WITHOUT_AUTO_MAINTENANCE, *argv[1:]],
                            pass_fds=() if mirror_lock_fd is None else (mirror_lock_fd,),
                        ),
                        write_config=lambda key, value: _exact_git(path, "config", "--local", "--", key, value, fd=fd),
                    )
                value = os.fstat(fd)
                _preflight_directory_fd(fd)
                _normalize_directory_fd(fd, identities.mimir_uid, identities.worklink_gid)
                seal = _seal_pr_tree(fd)
                os.fchown(fd, identities.mimir_uid, identities.worklink_gid)
                os.fchmod(fd, 0o2770)
                _assert_pr_worker_access(fd, required=0o7)
            finally:
                os.close(fd)
        except BaseException:
            _pr_rmtree(parent_fd, path.name)
            raise
    return ExactPRCheckout(
        issue_id=pr_number, attempt=sequence, repo=source, path=path, branch=branch,
        base_ref=oid, local_base=oid, isolated_checkout=True, repo_slug=slug, tree_oid=tree,
        device=value.st_dev, inode=value.st_ino, boundary=boundary, seal=seal,
        remediation=identity_repo is not None,
    )


def create_worktree(
    repo: Path,
    *,
    issue_id: int,
    attempt: int,
    base: str = "main",
    worklink_dir: str = ".worklink",
    base_fetch: bool = True,
    event_logger: EventLogger | None = None,
    runner: Runner = _default_runner,
) -> CheckoutLease:
    """Create an attempt-scoped branch/worktree from a fresh base ref."""
    _assert_base_separate_from_controller(repo)
    path = repo / worklink_dir / f"{issue_id}-{attempt}"
    branch = f"issue/{issue_id}-a{attempt}"
    path.parent.mkdir(parents=True, exist_ok=True)
    start_point = _prepare_fresh_base(
        repo,
        base,
        base_fetch=base_fetch,
        runner=runner,
        event_logger=event_logger,
    )
    # ``--no-track`` + an explicit, locally-resolvable start point: without them
    # ``git worktree add -b <branch> <path> <base>`` DWIMs a remote-only base
    # name (e.g. a slash-named feature branch that exists only as
    # ``origin/<base>``) into a tracking checkout — silently ignoring ``-b`` and
    # leaving the worktree on the base branch instead of the attempt branch.
    result = runner(
        [
            "git",
            "-C",
            str(repo),
            "worktree",
            "add",
            "--no-track",
            "-b",
            branch,
            str(path),
            start_point,
        ]
    )
    if result.returncode != 0:
        raise RuntimeError((result.stderr or result.stdout).strip() or "git worktree add failed")
    return CheckoutLease(
        issue_id=issue_id,
        attempt=attempt,
        repo=repo,
        path=path,
        branch=branch,
        base_ref=base,
        local_base=start_point,
    )


#: git's wording when ``clone --local`` cannot hardlink an object. Covers both
#: hardlink failure modes: EPERM, when an object is owned by another uid and is
#: not writable under ``fs.protected_hardlinks=1``, and EXDEV, when source and
#: destination sit on different filesystems.
_HARDLINK_FAILURE_MARKER = "failed to create link"


def _clone_attempt_checkout(
    repo: Path,
    path: Path,
    *,
    runner: Runner,
    event_logger: EventLogger | None,
    no_hardlinks: bool = False,
) -> None:
    """Clone ``repo`` into ``path``, degrading to an object copy if it must.

    ``--local`` hardlinks the object store and so costs essentially no disk
    (measured: ~0 MB against 179 MB for the same clone with ``--no-hardlinks``).
    It fails outright when even one object cannot be linked, which is not
    hypothetical: a root-owned mode-444 object in a repo checked out by another
    user is enough, and any process writing objects as a different uid creates
    one. Every Worklink build on 2026-07-28 died one second after claiming on
    exactly that, taking three attempts each off two leaves.

    The retry is keyed on git's own error rather than a pre-flight scan of the
    object store. A scan would have to guess which uid performs the clone --
    the caller and the cloning subprocess need not share one -- and would be
    wrong whenever that guess is wrong. Reacting to the failure cannot be wrong
    about it, needs no stat of ~5k objects, and pays the copy only in the broken
    case. An unrelated clone failure is re-raised untouched, so this never
    silently converts a real error into a slow success.
    """
    clone_args = ["git", "clone", "--local"]
    if no_hardlinks:
        clone_args.append("--no-hardlinks")
    clone_args.extend(["--quiet", str(repo), str(path)])
    clone = runner(clone_args)
    if clone.returncode == 0:
        return
    detail = (clone.stderr or clone.stdout).strip()
    if no_hardlinks or _HARDLINK_FAILURE_MARKER not in detail:
        raise RuntimeError(detail or "git clone failed")

    # The failed clone leaves a partial directory; --no-hardlinks needs a clean
    # target, and create_isolated_checkout already refused a pre-existing path.
    shutil.rmtree(path, ignore_errors=True)
    if event_logger is not None:
        event_logger(
            "worklink_checkout_hardlink_fallback",
            repo=str(repo),
            path=str(path),
            # Named rather than swallowed: a fallback that stays invisible turns
            # a fixable ownership problem into a permanent disk cost nobody
            # investigates.
            detail=detail[:300],
        )
    copied = runner(
        ["git", "clone", "--local", "--no-hardlinks", "--quiet", str(repo), str(path)],
    )
    if copied.returncode != 0:
        raise RuntimeError(
            (copied.stderr or copied.stdout).strip() or "git clone failed",
        )


class CheckoutAuthorization:
    __slots__ = ("path", "issue_id", "attempt", "device", "inode", "_fd")

    def __init__(
        self,
        path: Path,
        issue_id: int,
        attempt: int,
        fd: int,
        *,
        _factory: object | None = None,
    ) -> None:
        if _factory is not _AUTHORIZATION_FACTORY:
            raise TypeError("checkout authorizations are issued by the checkout factory")
        observed = os.fstat(fd)
        if not stat.S_ISDIR(observed.st_mode):
            raise RuntimeError("authorized checkout is not a directory")
        self.path = Path(os.path.abspath(path))
        self.issue_id = issue_id
        self.attempt = attempt
        self.device = observed.st_dev
        self.inode = observed.st_ino
        self._fd = fd

    def verify(self, local_checkout: Path | None) -> None:
        if self._fd < 0:
            raise ValueError("authorized checkout is closed")
        if local_checkout is None or Path(os.path.abspath(local_checkout)) != self.path:
            raise ValueError("work spec checkout does not match authorized checkout")
        observed = os.stat(local_checkout, follow_symlinks=False)
        if not stat.S_ISDIR(observed.st_mode) or (observed.st_dev, observed.st_ino) != (
            self.device,
            self.inode,
        ):
            raise ValueError("work spec checkout does not match authorized checkout")

    def duplicate_fd(self) -> int:
        if self._fd < 0:
            raise ValueError("authorized checkout is closed")
        return os.dup(self._fd)

    def close(self) -> None:
        if self._fd >= 0:
            os.close(self._fd)
            self._fd = -1

    def __enter__(self) -> CheckoutAuthorization:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


def _mint_checkout_authorization(
    path: Path, issue_id: int, attempt: int, fd: int
) -> CheckoutAuthorization:
    return CheckoutAuthorization(
        path, issue_id, attempt, fd, _factory=_AUTHORIZATION_FACTORY
    )


def _open_issued_checkout(root: Path, relative_path: Path) -> int:
    if (
        relative_path.is_absolute()
        or not relative_path.parts
        or any(component in {".", ".."} for component in relative_path.parts)
    ):
        raise ValueError("issued checkout path must remain beneath its trusted root")
    root_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC
    try:
        if sys.platform.startswith("linux"):
            class OpenHow(ctypes.Structure):
                _fields_ = (
                    ("flags", ctypes.c_uint64),
                    ("mode", ctypes.c_uint64),
                    ("resolve", ctypes.c_uint64),
                )

            how = OpenHow(flags=flags, mode=0, resolve=0x02 | 0x04 | 0x08)
            libc = ctypes.CDLL(None, use_errno=True)
            result = libc.syscall(
                437,
                root_fd,
                os.fsencode(relative_path),
                ctypes.byref(how),
                ctypes.sizeof(how),
            )
            if result >= 0:
                return int(result)
            error = ctypes.get_errno()
            raise RuntimeError("issued checkout is unavailable or unsafe") from OSError(
                error, os.strerror(error)
            )
        current_fd = os.dup(root_fd)
        try:
            for component in relative_path.parts:
                next_fd = os.open(
                    component,
                    flags | os.O_NOFOLLOW,
                    dir_fd=current_fd,
                )
                os.close(current_fd)
                current_fd = next_fd
            retained_fd = current_fd
            current_fd = -1
            return retained_fd
        finally:
            if current_fd >= 0:
                os.close(current_fd)
    finally:
        os.close(root_fd)


def _open_worklink_checkout(relative_path: Path) -> int:
    return _open_issued_checkout(_ENABLED_CHECKOUT_ROOT, relative_path)


def _open_repo_test_checkout(relative_path: Path) -> int:
    return _open_issued_checkout(_REPO_TEST_CHECKOUT_ROOT, relative_path)


def _open_opencode_checkout(relative_path: Path) -> int:
    return _open_issued_checkout(_OPENCODE_CHECKOUT_ROOT, relative_path)


def _preflight_directory_fd(directory_fd: int) -> None:
    for name in os.listdir(directory_fd):
        value = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
        if stat.S_ISDIR(value.st_mode):
            child_fd = os.open(
                name,
                os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                dir_fd=directory_fd,
            )
            try:
                observed = os.fstat(child_fd)
                if (observed.st_dev, observed.st_ino) != (value.st_dev, value.st_ino):
                    raise RuntimeError("checkout entry changed during normalization")
                _preflight_directory_fd(child_fd)
            finally:
                os.close(child_fd)
        elif not (stat.S_ISREG(value.st_mode) or stat.S_ISLNK(value.st_mode)):
            raise RuntimeError(f"special checkout entry refused: {name}")


def _preflight_controller_tree(directory_fd: int, controller_uid: int, worker_gid: int) -> None:
    """Only re-transfer a private tree wholly reclaimed by the controller.

    Deployment init can re-own a retained tree. This is NOT permission to walk
    an exposed worker tree as root. Pin directories and refuse mixed ownership
    before changing anything; normalization separately breaks file hardlinks.
    """
    root = os.fstat(directory_fd)
    if (root.st_uid != controller_uid or root.st_mode & 0o002
            or root.st_gid == worker_gid and root.st_mode & 0o020):
        raise RuntimeError("retained_checkout_access_invalid: checkout_owner")
    for name in os.listdir(directory_fd):
        value = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
        if (value.st_uid != controller_uid or not stat.S_ISLNK(value.st_mode) and (
                value.st_mode & 0o002 or value.st_gid == worker_gid and value.st_mode & 0o020)):
            raise RuntimeError("retained_checkout_access_invalid: checkout_owner")
        if stat.S_ISDIR(value.st_mode):
            child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory_fd)
            try:
                observed = os.fstat(child)
                if (observed.st_dev, observed.st_ino) != (value.st_dev, value.st_ino):
                    raise RuntimeError("retained_checkout_access_invalid: checkout_identity")
                _preflight_controller_tree(child, controller_uid, worker_gid)
            finally:
                os.close(child)
        elif not (stat.S_ISREG(value.st_mode) or stat.S_ISLNK(value.st_mode)):
            raise RuntimeError("retained_checkout_access_invalid: checkout_entry")


def _copy_unlinked_file(directory_fd: int, name: str, value: os.stat_result) -> None:
    source_fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=directory_fd)
    temporary = f".mimir-normalize-{os.urandom(12).hex()}"
    target_fd = -1
    try:
        observed = os.fstat(source_fd)
        if not stat.S_ISREG(observed.st_mode) or (observed.st_dev, observed.st_ino) != (
            value.st_dev, value.st_ino
        ):
            raise RuntimeError("checkout entry changed during normalization")
        target_fd = os.open(
            temporary,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600,
            dir_fd=directory_fd,
        )
        while data := os.read(source_fd, 1024 * 1024):
            view = memoryview(data)
            while view:
                view = view[os.write(target_fd, view):]
        os.fsync(target_fd)
        os.close(target_fd)
        target_fd = -1
        os.replace(temporary, name, src_dir_fd=directory_fd, dst_dir_fd=directory_fd)
    finally:
        os.close(source_fd)
        if target_fd >= 0:
            os.close(target_fd)
        try:
            os.unlink(temporary, dir_fd=directory_fd)
        except FileNotFoundError:
            pass


def _normalize_directory_fd(
    directory_fd: int, owner_uid: int, group_gid: int, *, excluded: tuple[str, ...] = (),
    reclaim_special: bool = False,
    failed_paths: list[str] | None = None, prefix: str = "",
) -> None:
    entries = os.listdir(directory_fd)
    for name in entries:
        if name in excluded:
            continue
        try:
            _normalize_entry_fd(
                directory_fd, name, owner_uid, group_gid,
                reclaim_special=reclaim_special, failed_paths=failed_paths, prefix=prefix,
            )
        except OSError:
            if failed_paths is None:
                raise
            failed_paths.append(prefix + name)


def _normalize_entry_fd(
    directory_fd: int, name: str, owner_uid: int, group_gid: int, *,
    reclaim_special: bool, failed_paths: list[str] | None, prefix: str,
) -> None:
    value = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
    if stat.S_ISDIR(value.st_mode):
        child_fd = os.open(
            name,
            os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
            dir_fd=directory_fd,
        )
        try:
            observed = os.fstat(child_fd)
            if (observed.st_dev, observed.st_ino) != (value.st_dev, value.st_ino):
                raise RuntimeError("checkout entry changed during normalization")
            _normalize_directory_fd(
                child_fd, owner_uid, group_gid, reclaim_special=reclaim_special,
                failed_paths=failed_paths, prefix=prefix + name + "/",
            )
            os.fchown(child_fd, owner_uid, group_gid)
            os.fchmod(child_fd, 0o2770)
        finally:
            os.close(child_fd)
    elif stat.S_ISREG(value.st_mode):
        execute_bits = 0o110 if value.st_mode & 0o111 else 0
        if value.st_nlink > 1:
            _copy_unlinked_file(directory_fd, name, value)
            value = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
        entry_fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=directory_fd)
        try:
            observed = os.fstat(entry_fd)
            if not stat.S_ISREG(observed.st_mode) or (
                observed.st_dev, observed.st_ino
            ) != (value.st_dev, value.st_ino):
                raise RuntimeError("checkout entry changed during normalization")
            os.fchown(entry_fd, owner_uid, group_gid)
            os.fchmod(entry_fd, 0o660 | execute_bits)
        finally:
            os.close(entry_fd)
    elif stat.S_ISLNK(value.st_mode):
        observed = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
        if not stat.S_ISLNK(observed.st_mode) or (
            observed.st_dev, observed.st_ino
        ) != (value.st_dev, value.st_ino):
            raise RuntimeError("checkout entry changed during normalization")
        os.chown(name, owner_uid, group_gid, dir_fd=directory_fd, follow_symlinks=False)
    else:
        if not reclaim_special:
            raise RuntimeError(f"special checkout entry refused: {name}")
        # Reclaim metadata without opening devices/FIFOs, so callers can refuse
        # or omit unsupported entries without blocking.
        os.chown(name, owner_uid, group_gid, dir_fd=directory_fd, follow_symlinks=False)


def _normalize_checkout_fd(
    checkout_fd: int, *, owner_uid: int | None = None, group_gid: int | None = None
) -> None:
    if owner_uid is None or group_gid is None:
        identities = get_identities()
        if owner_uid is None:
            owner_uid = identities.mimir_uid
        if group_gid is None:
            group_gid = identities.worklink_gid
    root = os.fstat(checkout_fd)
    if not stat.S_ISDIR(root.st_mode):
        raise RuntimeError("authorized checkout is not a directory")
    _preflight_directory_fd(checkout_fd)
    _normalize_directory_fd(checkout_fd, owner_uid, group_gid)
    os.fchown(checkout_fd, owner_uid, group_gid)
    os.fchmod(checkout_fd, 0o2770)


def normalize_checkout(
    authorization: Any,
    *,
    safe_git: Any,
    owner_uid: int | None = None,
    group_gid: int | None = None,
) -> None:
    authorization.verify(authorization.path)
    safe_git.run("rev-parse", "--git-dir", check=True)
    checkout_fd = authorization.duplicate_fd()
    try:
        _normalize_checkout_fd(checkout_fd, owner_uid=owner_uid, group_gid=group_gid)
    finally:
        os.close(checkout_fd)



def _configure_build_identity(
    repo: Path,
    path: Path,
    *,
    runner: Runner,
    event_logger: EventLogger | None = None,
    write_config: Callable[[str, str], str] | None = None,
) -> tuple[str, str]:
    """Give the attempt checkout its own committer identity, in LOCAL config.

    Local config is the only scope both uids can read: the controller resolves
    the parent's identity through its own global/local config, while the worklink
    uid has no HOME and is refused the parent repo outright on dubious ownership.
    Writing the resolved value into the clone closes that gap for every backend.
    """
    resolved: dict[str, str] = {}
    for key in ("user.name", "user.email"):
        probe = runner(["git", "-C", str(repo), "config", "--get", key])
        value = probe.stdout.strip() if probe.returncode == 0 else ""
        if value:
            resolved[key] = value
    # A local clone never copies user.*, and the worker has no HOME. Use the
    # agent's configured commit identity only for fields the parent cannot lend.
    # Never let the backend invent an author when neither source supplies one:
    # OpenCode <opencode@localhost> can credit an unrelated real GitHub account
    # on squash-merge, so an unconfigured identity must fail closed instead.
    name = resolved.get("user.name") or os.environ.get("GH_USER_NAME", "").strip()
    email = resolved.get("user.email") or os.environ.get("GH_USER_EMAIL", "").strip()
    if not name or not email:
        raise ValueError("build_identity_unconfigured")
    inherited = len(resolved) == 2
    for key, value in (("user.name", name), ("user.email", email)):
        if write_config is not None:
            write_config(key, value)
            continue
        applied = runner(["git", "-C", str(path), "config", key, value])
        if applied.returncode != 0:
            raise RuntimeError(
                (applied.stderr or applied.stdout).strip()
                or f"git config {key} failed for the attempt checkout"
            )
    if event_logger is not None:
        event_logger(
            "worklink_checkout_identity_configured",
            checkout=str(path),
            # NOT ``name``: the event logger takes the event name as its first
            # positional parameter, so a ``name`` payload key collides with it.
            user_name=name,
            user_email=email,
            # False means NOT FULLY inherited: either the parent lent nothing,
            # or it lent one field and the other fell back. Commits stay
            # attributable either way, but a partial identity is still the
            # operator's to fix rather than something to rely on.
            inherited=inherited,
        )
    return name, email


def create_isolated_checkout(
    repo: Path,
    *,
    issue_id: int,
    attempt: int,
    base: str = "main",
    checkout_branch: str | None = None,
    worklink_dir: str = ".worklink",
    base_fetch: bool = True,
    event_logger: EventLogger | None = None,
    runner: Runner = _default_runner,
    worker_eligible: bool = False,
    factory_worker: bool = False,
    resume_from_attempt: int | None = None,
) -> CheckoutLease:
    """Create an attempt-scoped local clone with its own ``.git`` directory.

    Some coding CLIs inspect git metadata instead of honoring their process cwd.
    A normal ``git worktree`` stores a ``.git`` file that points back into the
    parent checkout's common git dir. Codex has treated that parent as the active
    repository, and OpenCode has exposed sibling worktrees through the resulting
    shared project identity. This checkout shape keeps the
    same branch/diff contract while giving the backend a real repository rooted
    at the attempt path. ``git clone --local`` uses self-contained hardlinks, not
    alternates; the post-clone assertion enforces that no factory checkout can
    depend on an object directory under the scratch janitor's swept roots.
    """

    _assert_base_separate_from_controller(repo)

    worker_accessible = factory_worker or (_cultivate_selected() and worker_eligible)
    identities = get_identities() if worker_accessible else None
    path = _isolated_checkout_path(
        repo, worklink_dir, issue_id, attempt, worker_authorized=False
    )
    branch = checkout_branch or f"issue/{issue_id}-a{attempt}"
    if factory_worker:
        path.parent.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
        path.parent.mkdir(mode=0o755, exist_ok=True)
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        raise RuntimeError(f"attempt checkout already exists: {path}")
    if factory_worker:
        # Never expose the tree while the executor transfers ownership. The
        # enclosing attempt remains controller-owned after the worker starts.
        path.mkdir(mode=0o700)
        assert identities is not None
        os.chown(path, -1, identities.worklink_gid)
        os.chmod(path, 0o2700)
        # opencode's data dir (XDG_DATA_HOME) lives HERE, beside the checkout
        # rather than inside it, because opencode snapshots its working tree and
        # a data dir within that tree makes each snapshot index the previous
        # one's objects (chainlink #1610 attempt 6). Pre-created by the
        # controller because the boundary stays controller-owned at 0o2750 once
        # the executor transfers the checkout, which leaves the worker group
        # r-x and unable to create this itself. 0o2770 grants the worklink group
        # write without widening the boundary, and setgid keeps everything the
        # worker writes here group-owned. It is swept with the attempt.
        runtime = path / ".factory-runtime"
        runtime.mkdir(mode=0o700)
        os.chown(runtime, -1, identities.worklink_gid)
        os.chmod(runtime, 0o2770)
        path = path / "checkout"

    # Keep the lock until the clone is complete: another build's base fetch may
    # run maintenance, which rewrites the objects that this clone copies or links.
    with _locked_fresh_base(
        repo,
        base,
        base_fetch=base_fetch,
        runner=runner,
        event_logger=event_logger,
    ) as start_point:
        start_sha = runner(["git", "-C", str(repo), "rev-parse", "--verify", start_point])
        if start_sha.returncode != 0:
            raise RuntimeError((start_sha.stderr or start_sha.stdout).strip() or "git rev-parse failed")
        local_base = start_sha.stdout.strip()

        parent_push = runner(["git", "-C", str(repo), "remote", "get-url", "--push", "origin"])
        if parent_push.returncode != 0 or not parent_push.stdout.strip():
            raise RuntimeError(
                (parent_push.stderr or parent_push.stdout).strip()
                or "git remote get-url --push origin failed"
            )
        wanted_push_target = parent_push.stdout.strip()

        previous_umask = os.umask(0o007) if worker_accessible else None
        try:
            _clone_attempt_checkout(
                repo, path, runner=runner, event_logger=event_logger, no_hardlinks=worker_accessible
            )
        finally:
            if previous_umask is not None:
                os.umask(previous_umask)

    try:
        set_remote = runner(
            ["git", "-C", str(path), "remote", "set-url", "origin", wanted_push_target]
        )
        if set_remote.returncode != 0:
            raise RuntimeError((set_remote.stderr or set_remote.stdout).strip() or "git remote set-url failed")

        checkout_push = runner(
            ["git", "-C", str(path), "remote", "get-url", "--push", "origin"]
        )
        if checkout_push.returncode != 0:
            raise RuntimeError(
                (checkout_push.stderr or checkout_push.stdout).strip()
                or "isolated checkout push-target verification failed"
            )
        observed_push_target = checkout_push.stdout.strip()
        if observed_push_target != wanted_push_target:
            raise RuntimeError(
                "isolated checkout push-target mismatch: "
                f"wanted {wanted_push_target!r}, observed {observed_push_target!r}"
            )
    except RuntimeError:
        shutil.rmtree(path, ignore_errors=True)
        raise

    checkout = runner(["git", "-C", str(path), "checkout", "-B", branch, local_base])
    if checkout.returncode != 0:
        raise RuntimeError((checkout.stderr or checkout.stdout).strip() or "git checkout failed")

    try:
        _configure_build_identity(repo, path, runner=runner, event_logger=event_logger)
        if resume_from_attempt is not None:
            from .preserved import preserved_ref

            ref = preserved_ref(issue_id, resume_from_attempt)
            source = runner(["git", "-C", str(repo), "rev-parse", "--verify", f"{ref}^{{commit}}"])
            if source.returncode != 0:
                raise RuntimeError(f"cannot resume: preserved ref {ref} is unavailable")
            # The fresh clone already has the local objects. Squash the prior
            # work into the new base and leave it for the new builder and gate.
            resume = runner(["git", "-C", str(path), "-c", "core.hooksPath=/dev/null",
                             "merge", "--squash", "--", source.stdout.strip()])
            if resume.returncode != 0:
                raise RuntimeError(f"cannot resume {ref} onto {base}: {(resume.stderr or resume.stdout).strip()}")
    except (RuntimeError, ValueError):
        shutil.rmtree(path, ignore_errors=True)
        raise

    # #517: verify the clone is a real, self-contained repo rooted at ``path`` and
    # does not resolve back to the parent before any backend inspects its git
    # metadata. Fail loud (and clean up the half-made checkout) rather than handing
    # codex a checkout that would walk up into the repo root.
    authorization = None
    try:
        _assert_self_contained_checkout(path, runner=runner)
        if worker_accessible:
            checkout_fd = os.open(
                path,
                os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0),
            )
            try:
                assert identities is not None
                _normalize_checkout_fd(
                    checkout_fd,
                    owner_uid=identities.mimir_uid,
                    group_gid=identities.worklink_gid,
                )
            finally:
                os.close(checkout_fd)
    except (OSError, RuntimeError):
        shutil.rmtree(path, ignore_errors=True)
        raise

    return CheckoutLease(
        issue_id=issue_id,
        attempt=attempt,
        repo=repo,
        path=path,
        branch=branch,
        base_ref=base,
        local_base=local_base,
        isolated_checkout=True,
        worker_authorized=False,
        authorization=authorization,
    )


class BaseFetchContentionError(RuntimeError):
    """Base fetch exhausted its bounded ref-lock retries before checkout creation."""


class BaseFetchTransientError(RuntimeError):
    """Base fetch exhausted its bounded network retries before checkout creation."""


def _base_fetch_network_error(stderr: str) -> bool:
    """Fail closed for unknown diagnostics and any explicit permanent fault."""
    if _BASE_FETCH_PERMANENT_PATTERN.search(stderr):
        return False
    return any(pattern.search(stderr) for pattern in _BASE_FETCH_NETWORK_PATTERNS)


def _fetch_base_from_origin(
    repo: Path,
    base: str,
    *,
    runner: Runner,
    event_logger: EventLogger | None = None,
) -> bool:
    """Refresh the base, repairing reconstructible dangling refs once on failure."""
    remote_base = base.removeprefix("origin/")

    def fetch() -> subprocess.CompletedProcess[str]:
        lock_failures = 0
        network_failures = 0
        while True:
            # The local clone copies or links object files. Let automatic
            # maintenance finish before the fetch returns and the clone starts.
            result = runner([
                "git", "-C", str(repo), "-c", "maintenance.autoDetach=false", "-c", "gc.autoDetach=false",
                "fetch", "origin", remote_base,
            ])
            if result.returncode == 0:
                return result
            if ref_locked(result):
                lock_failures += 1
                if lock_failures >= _BASE_FETCH_ATTEMPTS:
                    return result
                time.sleep(0.1 * (2 ** (lock_failures - 1)))
            elif _base_fetch_network_error(result.stderr):
                if network_failures >= len(_BASE_FETCH_NETWORK_BACKOFF):
                    if event_logger is not None:
                        event_logger(
                            "worklink_base_fetch_transient",
                            repo=str(repo),
                            base=remote_base,
                            returncode=result.returncode,
                            stderr=redact_text(redact_url_userinfo(_strip_for_event(result.stderr)))[:4000],
                        )
                    raise BaseFetchTransientError(
                        f"base repo fetch transient network failure for origin/{remote_base} "
                        f"after {network_failures + 1} attempts"
                    )
                time.sleep(_BASE_FETCH_NETWORK_BACKOFF[network_failures])
                network_failures += 1
            else:
                return result

    def ref_locked(result: subprocess.CompletedProcess[str]) -> bool:
        return "cannot lock ref" in (result.stderr + result.stdout).casefold()

    result = fetch()
    # A reclaimed alternate leaves refs behind. Pruning the alternates file removes
    # the pointer but not the refs that resolved only through it, and git refuses
    # the whole fetch on the first such ref ("fatal: bad object <ref>"). Repair that
    # residue once too, otherwise a single stale remote-tracking ref permanently
    # fails every base fetch — which consumed six worklink attempts across three
    # leaves before it was diagnosed by hand.
    if result.returncode != 0 and not ref_locked(result):
        repaired_refs, retained_refs = _prune_dangling_refs(repo, runner=runner)
        if repaired_refs or retained_refs:
            if event_logger is not None:
                event_logger(
                    "worklink_base_refs_repaired",
                    repo=str(repo),
                    base=remote_base,
                    pruned=[f"{name}@{sha}" for name, sha in repaired_refs],
                    # Named, not silently skipped: a dangling refs/heads or
                    # refs/tags keeps the fetch failing, and the operator needs to
                    # know which name is holding it rather than re-deriving it.
                    retained=[f"{name}@{sha}" for name, sha in retained_refs],
                )
        if repaired_refs:
            result = fetch()
    if result.returncode == 0 and not _dangling_alternates(repo):
        return True
    if event_logger is not None:
        event_logger(
            "worklink_base_fetch_failed",
            repo=str(repo),
            base=remote_base,
            returncode=result.returncode,
            stdout=_strip_for_event(result.stdout),
            stderr=_strip_for_event(result.stderr),
        )
    if result.returncode != 0 and ref_locked(result):
        # Resolve only Git's reported ref, never a pathname from error text.
        # --git-path handles linked worktrees and nonstandard Git directories.
        refs = re.findall(r"cannot lock ref ['\"](refs/[^'\"]+)['\"]", result.stderr + result.stdout)
        for ref in dict.fromkeys(refs):
            if any(part in {"", ".", ".."} for part in ref.split("/")):
                continue
            resolved = runner(["git", "-C", str(repo), "rev-parse", "--git-path", ref + ".lock"])
            if resolved.returncode != 0 or not resolved.stdout.strip():
                raise RuntimeError(f"cannot inspect base fetch lock for {ref}")
            lock = Path(resolved.stdout.strip())
            if not lock.is_absolute():
                lock = repo / lock
            try:
                metadata = lock.lstat()
            except FileNotFoundError:
                continue
            if time.time() - metadata.st_mtime >= _BASE_FETCH_STALE_LOCK_SECONDS:
                # Observation only: a non-Worklink Git process may own it.
                raise RuntimeError(
                    f"stale base fetch ref lock: {lock} (at least {_BASE_FETCH_STALE_LOCK_SECONDS}s old); "
                    "operator inspection required; lock was not deleted"
                )
        raise BaseFetchContentionError(
            f"base repo fetch contention for origin/{remote_base} after {_BASE_FETCH_ATTEMPTS} attempts"
        )
    return False


def _prepare_fresh_base(
    repo: Path,
    base: str,
    *,
    base_fetch: bool,
    runner: Runner,
    event_logger: EventLogger | None,
) -> str:
    """Return a fetched, locally resolvable base that contains origin's fetched tip."""
    with _locked_fresh_base(
        repo, base, base_fetch=base_fetch, runner=runner, event_logger=event_logger,
    ) as start_point:
        return start_point


@contextmanager
def _locked_fresh_base(
    repo: Path,
    base: str,
    *,
    base_fetch: bool,
    runner: Runner,
    event_logger: EventLogger | None,
) -> Iterator[str]:
    """Yield the fetched base while no other build can fetch into ``repo``."""
    if not base_fetch:
        raise RuntimeError("base repo fetch is disabled; refusing to build on an unverified base")
    _assert_base_repo_clean(repo, runner=runner, event_logger=event_logger)
    assert_base_repo_not_worker_writable(repo, runner=runner, event_logger=event_logger)
    # Keep the persistent inode in permission-checked Git metadata, not beside
    # the repo: a sticky parent (e.g. /tmp) may allow a worker to plant a sibling
    # lock. Resolving the metadata directory also canonicalizes repository aliases.
    # Never unlink the lock, which would let waiters lock different inodes.
    objects = _git_objects_dir(repo)
    lock_dir = (objects.parent if objects is not None else repo / ".git").resolve()
    lock = lock_dir / "worklink-base-fetch.lock"
    with _FileLock(lock):
        yield _fetch_and_verify_base(repo, base, runner=runner, event_logger=event_logger)


def _fetch_and_verify_base(
    repo: Path,
    base: str,
    *,
    runner: Runner,
    event_logger: EventLogger | None,
) -> str:
    """Repair, fetch and verify while holding the repository's base-fetch lock."""
    _repair_base_alternates(repo, base=base, runner=runner, event_logger=event_logger)
    if not _fetch_base_from_origin(repo, base, runner=runner, event_logger=event_logger):
        raise RuntimeError(f"base repo fetch failed for origin/{base.removeprefix('origin/')}")

    remote_base = base.removeprefix("origin/")
    fetched_ref = f"origin/{remote_base}"
    fetched = runner(["git", "-C", str(repo), "rev-parse", "--verify", fetched_ref])
    if fetched.returncode != 0 or not fetched.stdout.strip():
        raise RuntimeError(f"fetched base tip is not resolvable as {fetched_ref}")
    fetched_tip = fetched.stdout.strip()
    start_point = _resolve_local_base(repo, remote_base, prefer_origin=True, runner=runner)
    fresh = runner(
        ["git", "-C", str(repo), "merge-base", "--is-ancestor", fetched_tip, start_point]
    )
    if fresh.returncode == 0:
        return start_point

    local_sha = _rev_parse_for_error(repo, start_point, runner=runner)
    behind = runner(
        ["git", "-C", str(repo), "rev-list", "--count", f"{start_point}..{fetched_tip}"]
    )
    count = behind.stdout.strip() if behind.returncode == 0 and behind.stdout.strip() else "unknown"
    raise RuntimeError(
        f"stale base {local_sha}, {fetched_ref} {fetched_tip}, {count} commits behind"
    )


def _assert_base_repo_clean(
    repo: Path,
    *,
    runner: Runner,
    event_logger: EventLogger | None,
) -> None:
    """Refuse a base with foreign content, without changing any of it."""
    try:
        owner_uid = repo.stat().st_uid
    except OSError as exc:
        _refuse_base_repo(repo, event_logger, reason="owner_check_failed", detail=str(exc))
    effective_uid = os.geteuid()
    if effective_uid != owner_uid:
        _refuse_base_repo(
            repo,
            event_logger,
            reason="owner_mismatch",
            detail=f"base owner uid {owner_uid}, status account uid {effective_uid}",
            owner_uid=owner_uid,
            effective_uid=effective_uid,
        )

    status = runner([
        "git", "-C", str(repo), "status", "--porcelain=v1", "-z",
        "--untracked-files=all", "--ignored=no",
    ])
    if status.returncode != 0:
        detail = (status.stderr or status.stdout).strip() or "git status failed"
        _refuse_base_repo(
            repo,
            event_logger,
            reason="status_failed",
            detail=detail,
            returncode=status.returncode,
        )

    staged: list[str] = []
    unstaged: list[str] = []
    untracked: list[str] = []
    records = (status.stdout or "").split("\0")
    index = 0
    while index < len(records):
        record = records[index]
        index += 1
        if not record:
            continue
        if len(record) < 4 or record[2] != " ":
            _refuse_base_repo(
                repo,
                event_logger,
                reason="status_malformed",
                detail="git status returned malformed porcelain output",
            )
        index_state, worktree_state = record[0], record[1]
        path = record[3:]
        if index_state == "?" and worktree_state == "?":
            untracked.append(path)
        else:
            if index_state != " ":
                staged.append(path)
            if worktree_state != " ":
                unstaged.append(path)
        if index_state in {"R", "C"}:
            index += 1  # porcelain -z follows a renamed/copied path with its source path

    if not (staged or unstaged or untracked):
        return
    dirty_count = len(set(staged) | set(unstaged) | set(untracked))
    payload = {
        "dirty_count": dirty_count,
        "staged_count": len(staged),
        "staged_paths": staged[:_DIRTY_PATH_SAMPLE_LIMIT],
        "unstaged_count": len(unstaged),
        "unstaged_paths": unstaged[:_DIRTY_PATH_SAMPLE_LIMIT],
        "untracked_count": len(untracked),
        "untracked_paths": untracked[:_DIRTY_PATH_SAMPLE_LIMIT],
        "sample_limit": _DIRTY_PATH_SAMPLE_LIMIT,
    }
    detail = "; ".join(
        f"{label} ({len(paths)}): {', '.join(repr(path) for path in paths[:_DIRTY_PATH_SAMPLE_LIMIT])}"
        for label, paths in (
            ("staged", staged),
            ("unstaged", unstaged),
            ("untracked-and-not-ignored", untracked),
        )
        if paths
    )
    _refuse_base_repo(
        repo,
        event_logger,
        reason="dirty",
        detail=f"{dirty_count} dirty path(s); {detail}",
        **payload,
    )


def assert_base_repo_not_worker_writable(
    repo: Path,
    *,
    runner: Runner = _default_runner,
    event_logger: EventLogger | None = None,
) -> None:
    """Inspect tracked paths, their directories and Git metadata, plus every ancestor.

    Ignored/untracked worktree data is never inspected. A writable directory lets the
    worker rename or replace the entries in it, so the repository root, every
    directory holding a tracked path, and each directory above the repository (and
    above a linked worktree's Git directories) are checked too. A symlinked
    repository or ``.git`` is checked at its resolved directory and above both the
    link and its target. Above the
    repository a sticky directory such as /tmp is safe unless the worker owns it:
    it cannot rename an entry it does not own there.

    Use the worker's identity, not os.access() as the controller (or root).
    Ownership alone is unsafe: an owner can chmod a read-only entry back to writable.
    """
    try:
        tracked = runner(["git", "-C", str(repo), "ls-files", "-z"])
        if tracked.returncode != 0:
            raise ValueError((tracked.stderr or tracked.stdout).strip() or "git ls-files failed")
        identities = get_identities()
        groups = set(os.getgrouplist("worklink", identities.worklink_gid))
        paths = {repo / name for name in tracked.stdout.split("\0") if name}
        paths.update(parent for path in list(paths) for parent in path.parents
                     if parent == repo or repo in parent.parents)
        paths.add(repo)
        dot_git = repo / ".git"
        # A linked base worktree has a .git marker and a separate common store.
        git_dirs = [dot_git]
        if dot_git.is_file():
            marker = dot_git.read_text().strip()
            # The successful Git listing above already validated this marker.
            git_dir = (repo / marker.removeprefix("gitdir:").strip()).resolve()
            git_dirs.append(git_dir)
            common = git_dir / "commondir"
            if common.exists():
                git_dirs.append((git_dir / common.read_text().strip()).resolve())

        def walk_error(exc: OSError) -> None:
            raise exc

        for git_dir in git_dirs:
            paths.add(git_dir)
            if git_dir.is_dir():
                for root, dirs, files in os.walk(git_dir, onerror=walk_error):
                    paths.update(Path(root) / name for name in dirs + files)
        # A symlinked base or .git has mode-less link bits: check the directory it
        # resolves to as strictly as the repository itself, and walk the ancestors
        # of both the lexical path (the link's own parents) and the resolved one.
        roots = [repo, *git_dirs]
        paths.update(root.resolve() for root in roots)
        ancestors = {parent for root in roots
                     for candidate in (Path(os.path.abspath(root)), root.resolve())
                     for parent in candidate.parents}
        ancestors -= {path.resolve() for path in paths if not path.is_symlink()}

        def worker_writable(path: Path, *, sticky_ok: bool) -> bool:
            metadata = path.lstat()
            if metadata.st_uid == identities.worklink_uid:
                return True
            # Symlink mode bits are not access permissions on POSIX. Their
            # containing directory is checked, as is their ownership.
            mode = 0 if stat.S_ISLNK(metadata.st_mode) else metadata.st_mode
            if sticky_ok and mode & stat.S_ISVTX:
                return False
            return bool(mode & stat.S_IWOTH or (mode & stat.S_IWGRP and metadata.st_gid in groups))

        writable: list[str] = [os.path.relpath(path, repo) for path in sorted(paths)
                               if worker_writable(path, sticky_ok=False)]
        writable += [str(path) for path in sorted(ancestors) if worker_writable(path, sticky_ok=True)]
    except (OSError, RuntimeError, ValueError) as exc:
        _refuse_base_repo(
            repo, event_logger, reason="permissions_check_failed", detail=str(exc),
        )
    if writable:
        examples = writable[:_WRITABLE_PATH_SAMPLE_LIMIT]
        _refuse_base_repo(
            repo, event_logger, reason="worker_writable",
            detail=(
                f"{len(writable)} worker-writable path(s): {', '.join(map(repr, examples))}; "
                "operator: restore controller ownership for worker-owned paths, then "
                f"strip group/other write bits as the base owner: {BASE_PERMISSIONS_REMEDIATION}; "
                "fix any absolute path listed (a directory above the repository) by hand"
            ),
            writable_count=len(writable), writable_paths=examples,
            sample_limit=_WRITABLE_PATH_SAMPLE_LIMIT,
        )


def _refuse_base_repo(
    repo: Path,
    event_logger: EventLogger | None,
    *,
    reason: str,
    detail: str,
    **payload: Any,
) -> None:
    if event_logger is not None:
        event_logger(
            "worklink_base_repo_refused",
            repo=str(repo),
            reason=reason,
            detail=detail[:1000],
            **payload,
        )
    raise RuntimeError(f"base repo refused ({reason}): {detail}")


def _rev_parse_for_error(repo: Path, ref: str, *, runner: Runner) -> str:
    result = runner(["git", "-C", str(repo), "rev-parse", "--verify", ref])
    return result.stdout.strip() if result.returncode == 0 and result.stdout.strip() else ref


def _git_objects_dir(repo: Path) -> Path | None:
    dot_git = repo / ".git"
    if dot_git.is_dir():
        return dot_git / "objects"
    if dot_git.is_file():
        try:
            marker = dot_git.read_text(encoding="utf-8").strip()
        except OSError:
            return None
        if marker.startswith("gitdir:"):
            git_dir = Path(marker.removeprefix("gitdir:").strip())
            if not git_dir.is_absolute():
                git_dir = repo / git_dir
            return git_dir.resolve() / "objects"
    if (repo / "objects").is_dir():
        return repo / "objects"
    return None


def report_foreign_owned_git_objects(
    repo: Path,
    *,
    expected_uid: int,
    event_logger: EventLogger,
) -> list[Path]:
    """Report regular files in ``repo``'s object store owned by another uid."""
    objects = _git_objects_dir(repo)
    if objects is None:
        return []

    foreign: list[Path] = []
    for object_path in sorted(objects.rglob("*")):
        try:
            metadata = object_path.stat(follow_symlinks=False)
        except OSError:
            continue
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_uid == expected_uid:
            continue
        foreign.append(object_path)
        event_logger(
            "worklink_foreign_owned_git_object",
            repo=str(repo),
            object_path=str(object_path),
            owner_uid=metadata.st_uid,
            expected_owner_uid=expected_uid,
            mode=oct(stat.S_IMODE(metadata.st_mode)),
        )
    return foreign


def _alternate_entries(repo: Path) -> tuple[Path | None, list[tuple[str, Path]]]:
    objects = _git_objects_dir(repo)
    if objects is None:
        return None, []
    alternates = objects / "info" / "alternates"
    if not alternates.is_file():
        return alternates, []
    try:
        lines = alternates.read_text(encoding="utf-8").splitlines(keepends=True)
    except OSError:
        return alternates, []
    entries: list[tuple[str, Path]] = []
    for line in lines:
        raw = line.strip()
        if not raw:
            continue
        path = Path(raw)
        if not path.is_absolute():
            path = objects / path
        entries.append((line, path.resolve()))
    return alternates, entries


def _dangling_alternates(repo: Path) -> list[Path]:
    _alternates, entries = _alternate_entries(repo)
    return [path for _line, path in entries if not path.is_dir()]


def _dangling_refs(repo: Path, *, runner: Runner) -> list[tuple[str, str]]:
    """Refs whose target object is not present in this repository.

    This is the residue an alternate leaves behind. Pruning a reclaimed alternate
    removes the *pointer* to the vanished object store, but any ref that resolved
    only through it still names an object that is now absent, and ``git fetch``
    then refuses the whole operation with ``fatal: bad object <ref>``.

    Observed on 2026-07-28: the janitor reclaimed
    ``<home>/scratch/pr1188-object-db``, ``_prune_dangling_alternates`` had already
    dropped that entry on an earlier run, and the leftover
    ``refs/remotes/origin/pr/1188`` made every base fetch fail. Six worklink
    attempts across three leaves were consumed and demoted before anyone looked.
    """
    listing = runner([
        "git", "-C", str(repo), "for-each-ref", "--format=%(refname) %(objectname)",
    ])
    if listing.returncode != 0:
        return []
    dangling: list[tuple[str, str]] = []
    for line in (listing.stdout or "").splitlines():
        name, _, sha = line.strip().partition(" ")
        if not name or not sha:
            continue
        if runner(["git", "-C", str(repo), "cat-file", "-e", sha]).returncode != 0:
            dangling.append((name, sha))
    return dangling


#: The only namespace this module will prune automatically. A remote-tracking ref
#: under ``origin`` is reconstructible: the next fetch that can see the remote
#: re-creates it, so deleting one destroys no name for any history.
_DISPOSABLE_REF_PREFIX = "refs/remotes/origin/"


def _prune_dangling_refs(repo: Path, *, runner: Runner) -> tuple[
    list[tuple[str, str]], list[tuple[str, str]]
]:
    """Delete only reconstructible refs whose objects are gone.

    Returns ``(pruned, retained)``.

    Scoped to ``refs/remotes/origin/*`` on purpose. An earlier version deleted
    every unresolvable ref, reasoning that a local branch whose tip object is
    absent "was unusable anyway". That is wrong when the alternate holding those
    objects is only *temporarily* unavailable — an unmounted volume, or a store
    that can be restored. The objects come back; the branch name does not, and it
    may be the only local name for that history. So a ``refs/heads/*`` or
    ``refs/tags/*`` casualty is reported and left alone, and the fetch fails closed
    with the retained refs named so an operator can decide.

    Objects and history are never touched here in any case — only refs.
    """
    pruned: list[tuple[str, str]] = []
    retained: list[tuple[str, str]] = []
    for name, sha in _dangling_refs(repo, runner=runner):
        if not name.startswith(_DISPOSABLE_REF_PREFIX):
            retained.append((name, sha))
            continue
        if runner(["git", "-C", str(repo), "update-ref", "-d", name]).returncode == 0:
            pruned.append((name, sha))
    return pruned, retained


def _alternates_backup_path(alternates: Path) -> Path:
    backup = alternates.with_name(f"{alternates.name}.worklink-backup")
    suffix = 1
    while backup.exists():
        backup = alternates.with_name(f"{alternates.name}.worklink-backup.{suffix}")
        suffix += 1
    return backup


def _recover_interrupted_alternates_probe(
    repo: Path,
    *,
    base: str,
    event_logger: EventLogger | None,
) -> None:
    """Restore an alternates file hidden by a probe that was killed mid-flight."""
    objects = _git_objects_dir(repo)
    if objects is None:
        return
    alternates = objects / "info" / "alternates"
    if alternates.exists():
        return

    interrupted = sorted(
        path
        for path in alternates.parent.glob(f"{alternates.name}.worklink-check*")
        if path.is_file()
    )
    if not interrupted:
        return
    if len(interrupted) > 1:
        candidates = ", ".join(str(path) for path in interrupted)
        raise RuntimeError(
            "base repo alternates probe recovery refused; multiple interrupted "
            f"probe files require operator review: {candidates}"
        )

    hidden = interrupted[0]
    hidden.replace(alternates)
    if event_logger is not None:
        event_logger(
            "worklink_base_alternates_probe_recovered",
            repo=str(repo),
            base=base.removeprefix("origin/"),
            restored_from=str(hidden),
            restored_to=str(alternates),
        )


def _check_without_alternates(
    repo: Path,
    alternates: Path,
    *,
    runner: Runner,
) -> tuple[bool, list[tuple[str, str]], list[str], str]:
    hidden = alternates.with_name(f"{alternates.name}.worklink-check")
    suffix = 1
    while hidden.exists():
        hidden = alternates.with_name(f"{alternates.name}.worklink-check.{suffix}")
        suffix += 1
    alternates.replace(hidden)
    try:
        head = runner(["git", "-C", str(repo), "rev-parse", "--verify", "HEAD^{object}"])
        fsck = runner(["git", "-C", str(repo), "fsck", "--connectivity-only"])
        dangling_refs = _dangling_refs(repo, runner=runner)
    finally:
        hidden.replace(alternates)

    details = "\n".join(
        value.strip()
        for value in (head.stdout, head.stderr, fsck.stdout, fsck.stderr)
        if value and value.strip()
    )
    object_ids = sorted({
        *re.findall(r"(?<![0-9a-f])[0-9a-f]{40,64}(?![0-9a-f])", details.lower()),
        *(sha for _name, sha in dangling_refs),
    })
    return head.returncode == 0 and fsck.returncode == 0, dangling_refs, object_ids, details


def _repair_base_alternates(
    repo: Path,
    *,
    base: str,
    runner: Runner,
    event_logger: EventLogger | None,
) -> None:
    """Remove every base-repo alternate, but only after proving it is unnecessary."""
    objects = _git_objects_dir(repo)
    if objects is None:
        return
    alternates = objects / "info" / "alternates"
    if not alternates.is_file() and not any(
        alternates.parent.glob(f"{alternates.name}.worklink-check*")
    ):
        return

    # A missing alternates file plus a check file means "interrupted" only after
    # every live probe has released this lock.  Without the lock, a concurrent
    # Worklink attempt could mistake an active probe for a crashed one and restore
    # the alternate while the first attempt is trying to verify its absence.
    lock = alternates.with_name(f"{alternates.name}.worklink-probe.lock")
    with _FileLock(lock):
        _repair_base_alternates_locked(
            repo, base=base, runner=runner, event_logger=event_logger
        )


def _repair_base_alternates_locked(
    repo: Path,
    *,
    base: str,
    runner: Runner,
    event_logger: EventLogger | None,
) -> None:
    _recover_interrupted_alternates_probe(repo, base=base, event_logger=event_logger)
    alternates, entries = _alternate_entries(repo)
    if alternates is None or not alternates.is_file():
        return

    # This probe is deliberately first. No ref, worktree registration, or alternate
    # is pruned until Git has shown what becomes unreachable without the file.
    safe, dangling_refs, object_ids, details = _check_without_alternates(
        repo, alternates, runner=runner
    )

    worktree_prune = runner(["git", "-C", str(repo), "worktree", "prune", "--verbose"])
    pruned_refs: list[tuple[str, str]] = []
    retained_refs: list[tuple[str, str]] = []
    for name, sha in dangling_refs:
        if not name.startswith(_DISPOSABLE_REF_PREFIX):
            retained_refs.append((name, sha))
        elif runner(["git", "-C", str(repo), "update-ref", "-d", name]).returncode == 0:
            pruned_refs.append((name, sha))

    # Stale worktree reflogs and reconstructible remote refs can be the only failed
    # roots. Recheck after those narrow repairs; local branches and tags remain.
    if not safe or pruned_refs or _strip_for_event(worktree_prune.stdout + worktree_prune.stderr):
        safe, dangling_refs_after, object_ids, details = _check_without_alternates(
            repo, alternates, runner=runner
        )
        retained_refs = [
            item for item in dangling_refs_after if not item[0].startswith(_DISPOSABLE_REF_PREFIX)
        ]

    retained = [str(path) for _line, path in entries]
    if not safe:
        if event_logger is not None:
            event_logger(
                "worklink_base_alternates_repair_refused",
                repo=str(repo),
                base=base.removeprefix("origin/"),
                pruned=[f"{name}@{sha}" for name, sha in pruned_refs],
                retained=retained,
                retained_refs=[f"{name}@{sha}" for name, sha in retained_refs],
                at_risk_objects=object_ids,
                worktree_prune=_strip_for_event(worktree_prune.stdout + worktree_prune.stderr),
            )
        risks = ", ".join(object_ids) or _strip_for_event(details) or "unknown objects"
        raise RuntimeError(
            "base repo alternates repair refused; objects are reachable only through "
            f"the retained alternate: {risks}"
        )

    backup = _alternates_backup_path(alternates)
    shutil.copy2(alternates, backup)
    alternates.unlink()
    if event_logger is not None:
        event_logger(
            "worklink_base_alternates_repaired",
            repo=str(repo),
            base=base.removeprefix("origin/"),
            pruned=retained,
            retained=[],
            pruned_refs=[f"{name}@{sha}" for name, sha in pruned_refs],
            retained_refs=[],
            backup=str(backup),
            worktree_prune=_strip_for_event(worktree_prune.stdout + worktree_prune.stderr),
        )


def _resolve_local_base(repo: Path, base: str, *, prefer_origin: bool = False, runner: Runner) -> str:
    """Resolve ``base`` to a locally-resolvable start point / diff floor.

    After a successful base fetch, prefer the freshly-updated remote-tracking
    ``origin/<base>``. Returning an explicit ref defeats ``git worktree add``'s
    DWIM for remote-only base names.
    """
    if base.startswith("origin/"):
        return base
    local = (f"refs/heads/{base}", base)
    remote = (f"refs/remotes/origin/{base}", f"origin/{base}")
    candidates = (remote, local) if prefer_origin else (local, remote)
    for ref, resolved in candidates:
        check = runner(["git", "-C", str(repo), "rev-parse", "--verify", "--quiet", ref])
        if check.returncode == 0:
            return resolved
    return base


def _strip_for_event(value: Any) -> str:
    return str(value or "").strip()


class _FileLock:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._handle: Any = None

    def __enter__(self) -> None:
        self._handle = self.path.open("w", encoding="utf-8")
        fcntl.flock(self._handle.fileno(), fcntl.LOCK_EX)

    def __exit__(self, *_: object) -> None:
        if self._handle is None:
            return
        fcntl.flock(self._handle.fileno(), fcntl.LOCK_UN)
        self._handle.close()


def _isolated_checkout_path(
    repo: Path,
    worklink_dir: str,
    issue_id: int,
    attempt: int,
    *,
    worker_authorized: bool | None = None,
) -> Path:
    """Location for an isolated attempt checkout, OUTSIDE the parent repo (#517).

    Codex resolves the active git repository from the filesystem, so the clone
    must not live inside the repo it was cloned from: nesting invites both the
    parent-resolution walk-up and a ``git clone --local`` into the repo's own
    working tree under concurrent load. Placing it at
    ``<WORKLINK_CHECKOUT_ROOT>/<repo.name>/<issue>-<attempt>`` keeps the
    independent clone fully detached, and the ``<repo.name>`` segment keeps
    attempts for repos that share a parent directory from colliding. Worker
    checkouts add ``<issue>-<attempt>/checkout``: the attempt directory is a
    controller-owned mode-0700 pathname barrier, while the worker enters the
    writable checkout through its issued directory FD.
    """
    if worker_authorized is None:
        worker_authorized = _cultivate_selected()
    if worker_authorized:
        repo_id = hashlib.sha256(str(repo.resolve()).encode("utf-8")).hexdigest()
        return (
            _ENABLED_CHECKOUT_ROOT
            / repo_id
            / f"{issue_id}-{attempt}"
            / "checkout"
        )
    return worklink_checkout_root() / repo.name / f"{issue_id}-{attempt}"


def _assert_self_contained_checkout(path: Path, *, runner: Runner) -> None:
    """Assert the checkout is a real repo rooted at ``path`` (cheap, deterministic).

    A sound ``git clone --local`` resolves its own toplevel, keeps its git dir
    inside the checkout, and has no alternates file. If any condition fails, a
    backend could operate on the wrong repository or depend on janitor-swept
    objects; refuse the checkout instead (#517, #967).
    """
    resolved = path.resolve()
    top = runner(["git", "-C", str(path), "rev-parse", "--show-toplevel"])
    gitdir = runner(["git", "-C", str(path), "rev-parse", "--absolute-git-dir"])
    top_ok = top.returncode == 0 and Path(top.stdout.strip()).resolve() == resolved
    gitdir_ok = (
        gitdir.returncode == 0
        and Path(gitdir.stdout.strip()).resolve().is_relative_to(resolved)
    )
    alternates = _git_objects_dir(path)
    has_alternates = alternates is not None and (alternates / "info" / "alternates").exists()
    if not (top_ok and gitdir_ok) or has_alternates:
        raise RuntimeError(
            "isolated checkout failed self-containment check (#517): "
            f"toplevel={top.stdout.strip()!r} git-dir={gitdir.stdout.strip()!r} "
            f"expected rooted at {resolved}; alternates={has_alternates}"
        )


def cleanup_checkout(
    lease: CheckoutLease,
    *,
    outcome: str,
    runner: Runner = _default_runner,
    safe_git: Any | None = None,
) -> bool:
    """Remove successful attempt checkouts; retain failed/blocked attempts for autopsy."""
    if outcome != "completed":
        return False
    if isinstance(lease, ExactPRCheckout):
        lease.retire()
        return True
    if lease.isolated_checkout:
        if lease.worker_authorized:
            if safe_git is None:
                raise RuntimeError("authorized checkout cleanup requires safe Git")
            safe_git.run("update-ref", "-d", f"refs/heads/{lease.branch}", check=True)
            if lease.authorization is not None:
                lease.authorization.close()
            rmtree_missing_ok(lease.path.parent)
            return True
        inner = lease.path.name == "checkout" and lease.path.parent.name == f"{lease.issue_id}-{lease.attempt}"
        target = lease.path.parent if inner else lease.path
        rmtree_missing_ok(target)
        attempt_branch = f"issue/{lease.issue_id}-a{lease.attempt}"
        if lease.branch == attempt_branch:
            delete = runner(["git", "-C", str(lease.repo), "branch", "-D", lease.branch])
            # Isolated-checkout attempt branches usually exist only inside the clone
            # that was just removed. A factory checkout instead uses the target
            # branch, which must never be deleted from the parent repository.
            if delete.returncode not in (0, 1):
                raise RuntimeError(
                    (delete.stderr or delete.stdout).strip() or "git branch delete failed"
                )
        return True
    result = runner(["git", "-C", str(lease.repo), "worktree", "remove", "--force", str(lease.path)])
    if result.returncode != 0:
        raise RuntimeError((result.stderr or result.stdout).strip() or "git worktree remove failed")
    return True


def prune_attempt_checkouts(
    repo: Path,
    *,
    older_than: timedelta,
    now: datetime,
    worklink_dir: str = ".worklink",
    runner: Runner = _default_runner,
    is_active: Callable[[Path], bool] | None = None,
    can_prune: Callable[[Path], bool] | None = None,
    prepare_prune: Callable[[Path], bool] | None = None,
) -> list[Path]:
    """Prune retained attempt checkouts older than ``older_than``.

    This is intentionally conservative: only directories with ``<issue>-<attempt>``
    numeric names under known Worklink attempt roots are eligible.  Legacy git
    worktrees live at ``repo/<worklink_dir>/<issue>-<attempt>``; isolated Codex
    checkouts (#517) live outside the repo at
    ``<WORKLINK_CHECKOUT_ROOT>/<repo.name>/<issue>-<attempt>``.  Both shapes
    retain failed/blocked attempts for autopsy, so both must be covered by the
    TTL prune path (#613).

    ``is_active`` (optional) is consulted for each over-TTL attempt; when it
    returns True the attempt is skipped and never reaped.

    ``can_prune`` is a second fail-closed policy hook for retained data whose
    publication status is known outside this filesystem-only helper.
    """
    pruned: list[Path] = []
    for root, isolated in _attempt_roots(repo, worklink_dir):
        if not root.exists():
            continue
        for child in root.iterdir():
            if child.is_symlink() or not child.is_dir() or not _attempt_dir_name(child.name):
                continue
            mtime = datetime.fromtimestamp(child.stat().st_mtime, tz=now.tzinfo)
            if now - mtime <= older_than:
                continue
            if is_active is not None and is_active(child):
                continue
            if can_prune is not None and not can_prune(child):
                continue
            if prepare_prune is not None and not prepare_prune(child):
                continue
            if isolated:
                try:
                    shutil.rmtree(child)
                except OSError:
                    # A retained worker tree can revoke group access. Do not
                    # claim successful pruning or clear its recovery records.
                    continue
            else:
                result = runner(["git", "-C", str(repo), "worktree", "remove", "--force", str(child)])
                if result.returncode != 0:
                    # If git no longer knows about it, remove the stale directory
                    # so the next attempt will not collide forever.
                    shutil.rmtree(child, ignore_errors=True)
            branch = _attempt_branch_name(child.name)
            if branch:
                runner(["git", "-C", str(repo), "branch", "-D", branch])
            pruned.append(child)
    return pruned


def prune_pr_remediation_checkouts(
    *,
    cutoff: float,
    unowned: Callable[[Path, int], AbstractContextManager[bool]],
) -> tuple[int, int]:
    """Prune expired repair allocations under the caller's ownership interlock."""
    from .worker_client import WorkerClient

    count = freed_bytes = 0
    root = _pr_root()
    try:
        with _pr_directory(root) as (root_fd, _):
            scan = os.open(".", _DIRECTORY_FLAGS, dir_fd=root_fd)
            try:
                namespaces = os.listdir(scan)
            finally:
                os.close(scan)
    except (OSError, RuntimeError):
        return count, freed_bytes

    for namespace in namespaces:
        if not _PR_REMEDIATION_NAMESPACE.fullmatch(namespace):
            continue
        try:
            with _pr_directory(root / namespace) as (parent, _):
                scan = os.open(".", _DIRECTORY_FLAGS, dir_fd=parent)
                try:
                    names = os.listdir(scan)
                finally:
                    os.close(scan)
                for name in names:
                    match = _PR_ATTEMPT_NAME.fullmatch(name)
                    if match is None:
                        continue
                    number, attempt = map(int, match.groups())
                    path = root / namespace / name
                    try:
                        info = os.stat(name, dir_fd=parent, follow_symlinks=False)
                        if not stat.S_ISDIR(info.st_mode) or info.st_mtime >= cutoff:
                            continue
                        with unowned(path, number) as allowed:
                            if not allowed:
                                continue
                            fd = _open_pr_allocation(parent, name, (info.st_dev, info.st_ino))
                            try:
                                freed = WorkerClient.for_path_checkout(
                                    path, issue_id=number, attempt=attempt,
                                    run_uid=get_identities().worklink_uid,
                                ).prune_pr_checkout(parent, fd, cutoff=cutoff)
                            finally:
                                os.close(fd)
                    except (OSError, RuntimeError, ValueError):
                        continue  # A failed retirement leaves the name for the next sweep.
                    count += 1
                    freed_bytes += freed
        except (OSError, RuntimeError):
            continue
    return count, freed_bytes


def _attempt_roots(repo: Path, worklink_dir: str) -> list[tuple[Path, bool]]:
    """Return ``(root, isolated_checkout)`` attempt roots for ``repo`` (#613)."""
    legacy_root = repo / worklink_dir
    relocated_root = repo.parent / worklink_dir / repo.name
    configured_root = worklink_checkout_root() / repo.name
    roots = [(legacy_root, False)]
    if relocated_root != legacy_root:
        roots.append((relocated_root, True))
    if configured_root not in {legacy_root, relocated_root}:
        roots.append((configured_root, True))
    if _cultivate_selected():
        enabled_root = _isolated_checkout_path(
            repo, worklink_dir, 0, 0, worker_authorized=True
        ).parent.parent
        if enabled_root not in {legacy_root, relocated_root}:
            roots.append((enabled_root, True))
    return roots


def _attempt_dir_name(name: str) -> bool:
    return _attempt_branch_name(name) is not None


def _attempt_branch_name(name: str) -> str | None:
    left, sep, right = name.partition("-")
    if not (sep and left.isdigit() and right.isdigit()):
        return None
    return f"issue/{left}-a{right}"
